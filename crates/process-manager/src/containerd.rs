/*
   Copyright The containerd Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

//! The containerd shim binding.
//!
//! A *containerd shim* is a managed process that hosts containers and serves
//! the task API. It is one thing a [`Process`] can turn out to be, and nothing
//! in the process manager knows about it: [`Shim::bind`] is how a caller says
//! "I believe this process is a shim, give me the task API for it".
//!
//! Binding is fallible on purpose. A process that reports a protocol the
//! manager does not speak, or a bootstrap version with no task service, is a
//! perfectly good managed process and simply is not a shim.

use containerd_shim_protos::{
    api_v3,
    bootstrap_api::BootstrapResult,
    protobuf::{well_known_types::any::Any, Message},
};

use crate::{
    error::{Error, ErrorKind, Result},
    process::Process,
    stdio::Stdio,
    types::{ExitStatus, MountCapabilities, Signal, TaskState},
};

/// The type URL a shim uses to advertise [`MountCapabilities`].
const MOUNT_CAPABILITIES_TYPE_URL: &str = "type.googleapis.com/containerd.types.MountCapabilities";

/// A mount descriptor handed to a shim.
///
/// Deliberately not the protobuf type: a caller building a rootfs should not
/// have to depend on `containerd-shim-protos` to do it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Mount {
    pub r#type: String,
    pub source: String,
    pub target: String,
    pub options: Vec<String>,
}

impl Mount {
    pub fn new(
        r#type: impl Into<String>,
        source: impl Into<String>,
        options: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Mount {
            r#type: r#type.into(),
            source: source.into(),
            target: String::new(),
            options: options.into_iter().map(Into::into).collect(),
        }
    }

    /// The mount type with any transform prefixes removed.
    pub fn base_type(&self) -> &str {
        self.r#type.rsplit('/').next().unwrap_or(&self.r#type)
    }

    pub(crate) fn to_wire(&self) -> api_v3::Mount {
        let mut m = api_v3::Mount::new();
        m.type_ = self.r#type.clone();
        m.source = self.source.clone();
        m.target = self.target.clone();
        m.options = self.options.clone();
        m
    }
}

/// A containerd shim: a managed process hosting containers.
#[derive(Clone)]
pub struct Shim {
    process: Process,
}

impl std::fmt::Debug for Shim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shim").field("id", &self.process.id()).finish()
    }
}

impl Shim {
    /// Binds the task API to a process believed to be a containerd shim.
    ///
    /// Fails with [`ErrorKind::Unimplemented`] if the process serves no task
    /// service — which is not an error about the process, only about what the
    /// caller expected it to be.
    pub fn bind(process: Process) -> Result<Self> {
        if !process.serves_tasks() {
            return Err(Error::new(
                ErrorKind::Unimplemented,
                format!(
                    "process {} speaks {:?}, which has no task service",
                    process.id(),
                    process.endpoint().protocol
                ),
            ));
        }
        Ok(Shim { process })
    }

    /// The process underneath.
    pub fn process(&self) -> &Process {
        &self.process
    }

    pub fn id(&self) -> &str {
        self.process.id()
    }

    /// The bundle this shim was started with.
    pub fn bundle(&self) -> &crate::bundle::Bundle {
        self.process.dir()
    }

    /// The mount types and transforms this shim performs itself, if it said.
    ///
    /// Mounts it claims must be passed through unresolved. A caller that
    /// realises them anyway hands the shim a rootfs it was going to build for
    /// itself.
    pub fn mount_capabilities(&self) -> Option<&MountCapabilities> {
        self.process.mount_capabilities()
    }

    /// Creates a task on this shim.
    pub async fn create_task(&self, req: CreateTask) -> Result<Task> {
        if req.id.is_empty() {
            return Err(Error::invalid("task id must not be empty"));
        }
        let rootfs: Vec<api_v3::Mount> = req.rootfs.iter().map(Mount::to_wire).collect();
        self.process
            .track(
                self.process
                    .launched()
                    .create(&req.id, self.process.dir(), rootfs, &req.stdio, req.options)
                    .await,
            )?;
        self.process.remember_task(&req.id);
        Ok(Task { shim: self.clone(), id: req.id })
    }

    /// Asks the shim whether it hosts this task, and tracks it if so.
    ///
    /// [`Shim::task`] answers from local bookkeeping, which a process that did
    /// not create the task does not have. After recovery a shim is reattached
    /// to but its task set is empty, so every later `kill` or `state` would
    /// report the task missing when it is running perfectly well.
    pub async fn attach_task(&self, id: &str) -> Result<Option<Task>> {
        match self.process.launched().state(id).await {
            Ok(_) => {
                self.process.remember_task(id);
                Ok(Some(Task { shim: self.clone(), id: id.to_string() }))
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(self.process.track::<()>(Err(e)).unwrap_err()),
        }
    }

    /// A handle to a task this shim is known to host.
    ///
    /// Local bookkeeping only. Use [`Shim::attach_task`] to ask the shim
    /// itself, which is what a process that did not create the task must do.
    pub fn task(&self, id: &str) -> Option<Task> {
        self.process
            .knows_task(id)
            .then(|| Task { shim: self.clone(), id: id.to_string() })
    }

    /// Every task this shim is known to host.
    pub fn tasks(&self) -> Vec<Task> {
        self.process
            .known_tasks()
            .into_iter()
            .map(|id| Task { shim: self.clone(), id })
            .collect()
    }
}

/// What to create a task from.
pub struct CreateTask {
    pub id: String,
    /// Passed through as given. A shim that declares the matching types and
    /// transforms realises them itself.
    pub rootfs: Vec<Mount>,
    pub stdio: Stdio,
    pub options: Option<Any>,
}

impl CreateTask {
    pub fn new(id: impl Into<String>) -> Self {
        CreateTask {
            id: id.into(),
            rootfs: Vec::new(),
            stdio: Stdio::default(),
            options: None,
        }
    }
}

/// A task hosted by a shim.
#[derive(Clone)]
pub struct Task {
    shim: Shim,
    id: String,
}

impl std::fmt::Debug for Task {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Task")
            .field("id", &self.id)
            .field("shim", &self.shim.id())
            .finish()
    }
}

impl Task {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn shim(&self) -> &Shim {
        &self.shim
    }

    /// Starts the task, returning the pid of its init process.
    pub async fn start(&self) -> Result<u32> {
        self.shim.process.track(self.shim.process.launched().start(&self.id).await)
    }

    pub async fn state(&self) -> Result<TaskState> {
        self.shim.process.track(self.shim.process.launched().state(&self.id).await)
    }

    /// Blocks until the task exits.
    ///
    /// No timeout: a container may legitimately run forever, and imposing one
    /// would abandon a healthy task. If the shim dies while waiting this
    /// reports [`ErrorKind::Unavailable`] rather than a fabricated exit
    /// status, because a real container can exit 255.
    pub async fn wait(&self) -> Result<ExitStatus> {
        self.shim.process.track(self.shim.process.launched().wait(&self.id).await)
    }

    pub async fn kill(&self, signal: Signal, all: bool) -> Result<()> {
        self.shim.process
            .track(self.shim.process.launched().kill(&self.id, signal, all).await)
    }

    /// Releases the task and reports its exit status.
    pub async fn delete(&self) -> Result<ExitStatus> {
        let status = self.shim.process.track(self.shim.process.launched().delete(&self.id).await)?;
        self.shim.process.forget_task(&self.id);
        Ok(status)
    }

    /// Delivers EOF on stdin. Closing the writer is not enough.
    pub async fn close_stdin(&self) -> Result<()> {
        self.shim.process
            .track(self.shim.process.launched().close_stdin(&self.id).await)
    }

    pub async fn resize_pty(&self, width: u32, height: u32) -> Result<()> {
        self.shim.process
            .track(self.shim.process.launched().resize_pty(&self.id, width, height).await)
    }

    /// Blocks until the task exits, then deletes it.
    ///
    /// The common shape for a foreground run, and worth having because doing
    /// it by hand invites deleting a task that is still running.
    pub async fn wait_and_delete(&self) -> Result<ExitStatus> {
        let status = self.wait().await?;
        match self.delete().await {
            Ok(deleted) => Ok(deleted),
            // The shim may have reaped it already, in which case the status
            // from `wait` is the answer and the delete is redundant.
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(status),
            Err(e) => Err(e),
        }
    }
}

/// Reads the mount capabilities a shim advertised in its bootstrap result.
pub(crate) fn mount_capabilities(result: &BootstrapResult) -> Option<MountCapabilities> {
    for extension in &result.extensions {
        let any = extension.value.as_ref()?;
        if any.type_url != MOUNT_CAPABILITIES_TYPE_URL {
            continue;
        }
        match api_v3::MountCapabilities::parse_from_bytes(&any.value) {
            Ok(caps) => {
                return Some(MountCapabilities {
                    types: caps.types,
                    transforms: caps.transforms,
                })
            }
            Err(e) => {
                log::warn!("ignoring undecodable MountCapabilities extension: {e}");
                return None;
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use containerd_shim_protos::{bootstrap_api::Extension, protobuf::MessageField};

    #[test]
    fn mounts_convert_to_the_wire_type() {
        let m = Mount::new("overlay", "overlay", ["lowerdir=/a", "upperdir=/b"]);
        let wire = m.to_wire();
        assert_eq!(wire.type_, "overlay");
        assert_eq!(wire.source, "overlay");
        assert_eq!(wire.options, vec!["lowerdir=/a", "upperdir=/b"]);
    }

    #[test]
    fn base_type_strips_transforms() {
        assert_eq!(Mount::new("erofs", "", [""; 0]).base_type(), "erofs");
        assert_eq!(
            Mount::new("format/mkdir/overlay", "", [""; 0]).base_type(),
            "overlay"
        );
    }

    #[test]
    fn mount_capabilities_are_read_from_the_bootstrap_result() {
        let mut caps = api_v3::MountCapabilities::new();
        caps.types = vec!["erofs".into(), "ext4".into()];
        caps.transforms = vec!["format".into(), "mkdir".into()];

        let mut result = BootstrapResult::new();
        result.extensions.push(Extension {
            value: MessageField::some(Any {
                type_url: MOUNT_CAPABILITIES_TYPE_URL.to_string(),
                value: caps.write_to_bytes().unwrap(),
                ..Default::default()
            }),
            ..Default::default()
        });

        let read = mount_capabilities(&result).unwrap();
        assert_eq!(read.types, vec!["erofs", "ext4"]);
        assert!(read.handles("format/mkdir/erofs"));
    }

    #[test]
    fn a_shim_that_advertises_nothing_reports_none() {
        // Distinct from advertising an empty set: "did not say" means the
        // caller cannot assume anything, and must resolve mounts itself.
        assert!(mount_capabilities(&BootstrapResult::new()).is_none());
    }

}
