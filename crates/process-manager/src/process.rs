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

//! A managed process: the one thing the manager deals in.
//!
//! Every process the manager starts comes back as this type, whatever it turns
//! out to be. A containerd shim, a supervised daemon, a plugin and a driver are
//! all the same to it: a program that daemonised itself, said where it listens
//! and what it can do, and can be probed and shut down.
//!
//! What a process *is* lives one layer up. [`crate::Shim::bind`] takes one of
//! these and gives back the task API; another binding would do the same for
//! another kind. Nothing in this module knows about containers.

use std::{
    collections::BTreeSet,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

use containerd_shim_protos::bootstrap_api::BootstrapResult;

use crate::{
    bundle::Bundle,
    error::{Error, ErrorKind, Result},
    info::{self, ProcessInfo},
    launch::{LaunchConfig, Launched},
    types::{ConnectInfo, MountCapabilities, ProtocolVersion},
};

/// Where a process listens, and how to speak to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endpoint {
    pub address: String,
    /// `ttrpc`, `grpc`, or anything else a process cares to report. The
    /// manager passes through a protocol it does not implement rather than
    /// refusing it: supervising a service whose API you do not speak is the
    /// point of the mechanism, not a degenerate case.
    pub protocol: String,
}

impl Endpoint {
    /// Whether this crate can make calls on this endpoint itself.
    pub fn is_speakable(&self) -> bool {
        self.protocol.eq_ignore_ascii_case("ttrpc")
    }
}

/// What a process reported about itself at start-up.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Capabilities {
    /// Free-form key/value pairs from the bootstrap result.
    pub metadata: std::collections::HashMap<String, String>,
    /// Mount types and transforms the process performs itself, if it said.
    pub mounts: Option<MountCapabilities>,
    /// Liveness and version detail, for a process the manager cannot call.
    pub info: Option<ProcessInfo>,
}

/// Liveness, and whatever the process was willing to say about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Liveness {
    pub pid: u32,
    pub version: String,
    /// Present when the process serves something the manager can call.
    pub detail: Option<ConnectInfo>,
}

/// Everything the manager tracks for one started id.
///
/// `launched` is an `Arc` because programs may group work: when one reports an
/// address that is already in use, the second id shares the first's connection
/// while keeping its own directory. containerd's shims do this by annotation
/// and by sandbox id, and the manager observes it rather than deciding it.
pub(crate) struct ProcessEntry {
    pub(crate) id: String,
    pub(crate) program: String,
    pub(crate) store: String,
    pub(crate) dir: Bundle,
    pub(crate) launched: Arc<Launched>,
    pub(crate) version: ProtocolVersion,
    pub(crate) config: LaunchConfig,
    pub(crate) caps: Capabilities,
    /// Task ids created through a shim bound to this process. Kept here rather
    /// than in the binding so two bindings to the same process agree.
    /// `BTreeSet` so listing is deterministic, which matters for anything that
    /// prints it.
    pub(crate) tasks: Mutex<BTreeSet<String>>,
    /// Set when a call reports the process unreachable. Shared with any
    /// sibling entry that grouped onto the same program.
    pub(crate) dead: Arc<AtomicBool>,
}

/// A managed process.
///
/// A cheap, cloneable handle. Dropping one does not stop anything; the manager
/// owns the lifetime.
#[derive(Clone)]
pub struct Process(pub(crate) Arc<ProcessEntry>);

impl std::fmt::Debug for Process {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Process")
            .field("id", &self.0.id)
            .field("store", &self.0.store)
            .field("endpoint", &self.endpoint())
            .field("dead", &self.is_dead())
            .finish()
    }
}

impl Process {
    /// The id it was started with, which is also its directory name.
    pub fn id(&self) -> &str {
        &self.0.id
    }

    /// The program, as the caller named it.
    pub fn program(&self) -> &str {
        &self.0.program
    }

    /// The store it was placed in.
    pub fn store(&self) -> &str {
        &self.0.store
    }

    /// Where it listens, and how.
    pub fn endpoint(&self) -> Endpoint {
        Endpoint {
            address: self.0.launched.address().to_string(),
            protocol: self.0.launched.protocol().to_string(),
        }
    }

    /// What it said about itself at start-up.
    pub fn capabilities(&self) -> &Capabilities {
        &self.0.caps
    }

    /// The bootstrap protocol version it answered with.
    pub fn version(&self) -> ProtocolVersion {
        self.0.version
    }

    /// The directory the manager created for it.
    pub fn dir(&self) -> &Bundle {
        &self.0.dir
    }

    /// What the process reported at start-up, in full.
    pub fn bootstrap(&self) -> &BootstrapResult {
        self.0.launched.bootstrap()
    }

    /// Whether the process has been observed unreachable.
    ///
    /// Set by any call that fails with [`ErrorKind::Unavailable`]. The manager
    /// reaps entries marked this way on its next walk.
    pub fn is_dead(&self) -> bool {
        self.0.dead.load(Ordering::Acquire)
    }

    /// Liveness.
    ///
    /// Uniform across every kind of process, which is why it prefers the pid
    /// from the bootstrap extension: any process can report one, whereas an
    /// RPC probe only works where the manager speaks the protocol. Falls back
    /// to that RPC when there is no pid to check.
    pub async fn probe(&self) -> Result<Liveness> {
        if let Some(reported) = self.0.caps.info.as_ref().filter(|i| i.pid != 0) {
            if !pid_alive(reported.pid) {
                self.0.dead.store(true, Ordering::Release);
                return Err(Error::unavailable(format!(
                    "process {} is gone",
                    reported.pid
                )));
            }
            return Ok(Liveness {
                pid: reported.pid,
                version: reported.version.clone(),
                detail: None,
            });
        }

        let detail = self.track(self.0.launched.connect(&self.0.id).await)?;
        Ok(Liveness {
            pid: detail.shim_pid,
            version: detail.version.clone(),
            detail: Some(detail),
        })
    }

    /// Asks the process to exit.
    ///
    /// Whether it obeys is its own business: a containerd shim ignores this
    /// while it still owns containers, and a supervised service refuses while
    /// something is still using it. Safe to call unconditionally.
    pub async fn shutdown(&self) -> Result<()> {
        if !self.endpoint().is_speakable() {
            // Nothing to ask over, so the request goes through the binary
            // lifecycle, which every managed program implements.
            return crate::launch::binary_shutdown(&self.0.dir, &self.0.id, &self.0.config).await;
        }
        self.track(self.0.launched.shutdown(&self.0.id).await)
    }

    /// Whether this process serves a task API the manager can call.
    ///
    /// Feature detection for [`crate::Shim::bind`], not a kind: a process that
    /// answers `false` is a perfectly good managed process.
    pub fn serves_tasks(&self) -> bool {
        self.0.launched.hosts_tasks()
    }

    /// Mount capabilities, if the process advertised any.
    pub fn mount_capabilities(&self) -> Option<&MountCapabilities> {
        self.0.caps.mounts.as_ref()
    }

    /// Liveness and version detail a process reported for itself.
    pub fn info(&self) -> Option<&ProcessInfo> {
        self.0.caps.info.as_ref()
    }

    pub(crate) fn launched(&self) -> &Launched {
        &self.0.launched
    }

    pub(crate) fn remember_task(&self, id: &str) {
        self.0
            .tasks
            .lock()
            .expect("task set poisoned")
            .insert(id.to_string());
    }

    pub(crate) fn forget_task(&self, id: &str) {
        self.0.tasks.lock().expect("task set poisoned").remove(id);
    }

    pub(crate) fn knows_task(&self, id: &str) -> bool {
        self.0.tasks.lock().expect("task set poisoned").contains(id)
    }

    pub(crate) fn known_tasks(&self) -> Vec<String> {
        self.0
            .tasks
            .lock()
            .expect("task set poisoned")
            .iter()
            .cloned()
            .collect()
    }

    /// Records unreachability so the manager can reap the entry later.
    ///
    /// ttrpc-rust has no equivalent of Go's `ttrpc.WithOnClose`, so a dead
    /// process is noticed when something asks it a question rather than the
    /// moment its connection drops.
    pub(crate) fn track<T>(&self, result: Result<T>) -> Result<T> {
        if result.as_ref().err().map(Error::kind) == Some(ErrorKind::Unavailable) {
            self.0.dead.store(true, Ordering::Release);
        }
        result
    }
}

/// Reads what a process said about itself out of its bootstrap result.
pub(crate) fn capabilities_from(result: &BootstrapResult) -> Capabilities {
    Capabilities {
        metadata: result.metadata.clone(),
        mounts: crate::containerd::mount_capabilities(result),
        info: info::process_info(result),
    }
}

#[cfg(unix)]
pub(crate) fn pid_alive(pid: u32) -> bool {
    use nix::{sys::signal::kill, unistd::Pid};

    // kill(2) reads non-positive pids as process groups: 0 is the caller's own
    // group and -1 is every process it may signal. A u32 that does not fit in
    // a positive i32 wraps into that range, so it must be rejected here rather
    // than asked about.
    let Ok(pid) = i32::try_from(pid) else {
        return false;
    };
    if pid <= 0 {
        return false;
    }

    // Signal 0 performs the permission and existence checks without
    // delivering anything. EPERM means it exists and is not ours, which is
    // still alive.
    match kill(Pid::from_raw(pid), None) {
        Ok(()) => true,
        Err(nix::errno::Errno::EPERM) => true,
        Err(_) => false,
    }
}

#[cfg(not(unix))]
pub(crate) fn pid_alive(_pid: u32) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn our_own_pid_is_alive() {
        assert!(pid_alive(std::process::id()));
        // kill(2) reads these as process groups, not processes: 0 is the
        // caller's own group and u32::MAX wraps to -1, meaning every process
        // it may signal. Either would report a dead process as alive.
        assert!(!pid_alive(0));
        assert!(!pid_alive(u32::MAX));
        assert!(!pid_alive(1 << 31));
    }

    #[test]
    fn only_ttrpc_is_speakable() {
        // A protocol the manager does not implement is passed through, not
        // refused: that is the whole point of supervising a service whose API
        // you do not speak.
        assert!(Endpoint { address: "unix:///s".into(), protocol: "ttrpc".into() }.is_speakable());
        assert!(Endpoint { address: "unix:///s".into(), protocol: "TTRPC".into() }.is_speakable());
        assert!(!Endpoint { address: "unix:///s".into(), protocol: "grpc".into() }.is_speakable());
    }
}
