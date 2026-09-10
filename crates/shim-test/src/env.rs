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

//! The world one scenario runs in.
//!
//! Every scenario gets its own [`Env`]: its own temporary directory, its own
//! stores, and its own manager. Nothing is shared, because a conformance
//! failure that only happens after some other scenario ran is a bug report
//! nobody can act on.

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use containerd_oci_bundle::SpecBuilder;
use containerd_process_manager::{
    bootstrap_api::LogLevel, Attached, CreateTask, ManagerConfig, Process, ProcessManager, Shim,
    Signal, StartRequest, Stdio, Store, Task, DEFAULT_STORE,
};
use protobuf::{well_known_types::any::Any, Message};

use crate::{rootfs::Rootfs, Check};

/// How long to wait for a stream to go idle before deciding it is done.
pub const DRAIN: Duration = Duration::from_millis(500);

/// A spec that runs the helper and exits cleanly.
///
/// Used by scenarios that only need a shim to exist: a shim reads config.json
/// during `start`, so there has to be a valid one even when no container will
/// ever run.
pub const HELPER_ARGS: &[&str] = &[crate::rootfs::HELPER_PATH, "0"];

/// Shared, immutable configuration for a whole run.
#[derive(Clone, Debug)]
pub struct Config {
    /// The shim under test: `io.containerd.runc.v2`, a path, or a bare binary
    /// name.
    pub runtime: String,
    /// A rootfs to run containers from. Built on demand when absent.
    pub rootfs: Option<PathBuf>,
    /// Namespace to run under.
    pub namespace: String,
}

impl Config {
    pub fn new(runtime: impl Into<String>) -> Self {
        Config {
            runtime: runtime.into(),
            rootfs: None,
            namespace: "shim-test".to_string(),
        }
    }
}

/// One scenario's private world.
pub struct Env {
    config: Config,
    tmp: tempfile::TempDir,
    rootfs: Option<Rootfs>,
    /// Unique per scenario, per process, and per run within a process.
    ///
    /// The first two because a shim derives its socket name by hashing the
    /// address and the id, so a leaked shim from an earlier run would be
    /// reused instead of a fresh one being started. The third because the
    /// low-level runtime keeps its own state keyed by container id in a
    /// directory shared by every suite on the host: two runs testing
    /// different shims would otherwise collide there, which is invisible
    /// until they are run together.
    id: String,
    /// Every manager this scenario made, so the harness can shut down what
    /// the scenario left behind.
    ///
    /// A failing scenario returns early, so it cannot be trusted to clean up
    /// after itself -- and a conformance tool that leaks a daemon per failure
    /// is worse than useless, because the leaked ones go on to interfere with
    /// later runs.
    managers: std::sync::Mutex<Vec<std::sync::Arc<ProcessManager>>>,
}

/// The signal teardown uses. Not a request: cleanup runs after a scenario
/// has already failed, so anything a container could decline is no use here.
pub(crate) const KILL: Signal = Signal::KILL;

/// Distinguishes concurrent runs in one process, such as one suite per shim.
static RUN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Env {
    pub(crate) fn new(config: Config, scenario: &str, rootfs: Option<Rootfs>) -> Self {
        let slug: String = scenario
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect();
        let run = RUN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Env {
            id: format!("{slug}-{}-{run}", std::process::id()),
            tmp: tempfile::tempdir().expect("a temporary directory"),
            rootfs,
            config,
            managers: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// The container id this scenario should use.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// A distinct id, for a scenario that needs a second container.
    pub fn other_id(&self) -> String {
        format!("{}-b", self.id)
    }

    pub fn runtime(&self) -> &str {
        &self.config.runtime
    }

    pub fn path(&self) -> &Path {
        self.tmp.path()
    }

    /// A manager over this scenario's directories.
    ///
    /// Calling it twice gives two managers over the same state, which is how
    /// a restart is simulated.
    pub fn manager(&self) -> std::sync::Arc<ProcessManager> {
        let tmp = self.tmp.path();
        let mut config = ManagerConfig::new(&self.config.namespace);
        config.stores = vec![
            Store::instances(DEFAULT_STORE, tmp.join("state")),
            Store::shared("system", tmp.join("system")),
        ];
        config.root_dir = tmp.join("root");
        // Never a real listener. It only has to be stable, because the shim
        // hashes it into its socket name. Deliberately not containerd's own
        // address: sharing that collides on socket names, and would have
        // containerd try to reattach to these shims on restart.
        config.address = format!("{}/shim-test.sock", tmp.display());
        config.ttrpc_address = format!("{}/shim-test.sock.ttrpc", tmp.display());
        // The shim socket lives here and its path is capped at 106 bytes, of
        // which 64 are a hash, so the directory has to be short.
        config.socket_dir = Some(PathBuf::from("/tmp"));
        config.log_level = LogLevel::LOG_LEVEL_DEBUG;

        let manager = std::sync::Arc::new(ProcessManager::new(config));
        self.managers
            .lock()
            .expect("the manager list is never poisoned")
            .push(manager.clone());
        manager
    }

    /// Shuts down everything this scenario started.
    ///
    /// Run by the harness whatever the scenario did, including when it
    /// panicked or timed out.
    pub(crate) async fn cleanup(&self) {
        let managers: Vec<_> = {
            let mut held = self
                .managers
                .lock()
                .expect("the manager list is never poisoned");
            std::mem::take(&mut *held)
        };
        for manager in managers {
            let processes = manager.list().await.unwrap_or_default();
            for process in processes {
                let id = process.id().to_string();
                // Learn the pid before anything else, so there is still a way
                // to insist if the polite route does not work.
                let pid = process.probe().await.ok().map(|l| l.pid);
                // Kill and delete the tasks first. A shim ignores shutdown
                // while it still owns containers -- which is correct of it,
                // and means removing the process is not enough on its own.
                if let Ok(shim) = Shim::bind(process.clone()) {
                    let mut tasks = shim.tasks();
                    if let Ok(Some(task)) = shim.attach_task(&id).await
                        && !tasks.iter().any(|t| t.id() == task.id())
                    {
                        tasks.push(task);
                    }
                    for task in tasks {
                        let _ = task.kill(crate::env::KILL, true).await;
                        let _ = task.delete().await;
                    }
                }
                if let Err(e) = manager.remove(&id).await {
                    eprintln!("could not remove {id}: {e}");
                }

                // Insist. Asking nicely fails whenever the shim believes it
                // still owns a container, and a conformance run that leaves
                // a daemon per scenario behind poisons every run after it --
                // which is exactly how a single real failure once presented
                // as six.
                if let Some(pid) = pid {
                    force_exit(&id, pid).await;
                }
            }
        }
    }

    /// An OCI spec that runs `args`.
    pub fn spec(&self, args: &[&str]) -> Check<Vec<u8>> {
        let spec = SpecBuilder::new()
            // runc's rootless mode needs a user namespace mapping the current
            // user to container root.
            .rootless(uid(), gid())
            .args(args.iter().copied())
            .build()
            .map_err(|e| format!("could not build an OCI spec: {e}"))?;
        serde_json::to_vec(&spec).map_err(|e| format!("could not encode a spec: {e}"))
    }

    /// Starts the shim under test, without saying what it is.
    ///
    /// Separate from [`Env::start`] because "it started" and "it is a shim"
    /// are two different things to be wrong about, and a scenario asserting
    /// the second needs to be able to see the first succeed.
    pub async fn start_process(
        &self,
        manager: &ProcessManager,
        id: &str,
        args: &[&str],
    ) -> Check<Process> {
        manager
            .start(
                StartRequest::new(id, &self.config.runtime)
                    .config(self.spec(args)?)
                    .options(runc_options()),
            )
            .await
            .map_err(|e| format!("the shim did not start: {e}"))
    }

    /// Starts the shim and binds it as a containerd shim, laying down a
    /// rootfs if this scenario has one.
    pub async fn start(&self, manager: &ProcessManager, id: &str, args: &[&str]) -> Check<Shim> {
        let process = self.start_process(manager, id, args).await?;
        let shim = Shim::bind(process)
            .map_err(|e| format!("the shim does not serve the task API: {e}"))?;

        if let Some(rootfs) = &self.rootfs {
            rootfs
                .populate(&shim.bundle().rootfs())
                .map_err(|e| format!("could not lay down the rootfs: {e}"))?;
        }
        Ok(shim)
    }

    /// Creates a task, with its streams already attached.
    ///
    /// Attaching first is required rather than merely tidy: the shim opens
    /// every FIFO named in the request for writing, and that blocks until
    /// this end is open.
    pub async fn create(&self, shim: &Shim, id: &str) -> Check<(Task, Attached)> {
        let io = Stdio::output_fifos(&self.tmp.path().join(format!("io-{id}")))
            .map_err(|e| format!("could not make the stdio FIFOs: {e}"))?;
        let attached = io
            .attach()
            .map_err(|e| format!("could not attach to the stdio FIFOs: {e}"))?;

        let task = shim
            .create_task(CreateTask {
                id: id.to_string(),
                // The rootfs is handed over already populated. Passing
                // descriptors instead needs a shim that realises them, which
                // runc-v2 is not, so it cannot be a baseline requirement.
                rootfs: Vec::new(),
                stdio: io,
                options: Some(runc_options()),
            })
            .await
            .map_err(|e| format!("create failed: {e}"))?;
        Ok((task, attached))
    }
}

/// The real uid, read from `/proc` to avoid a libc dependency for one value.
///
/// `/proc/self/uid_map` is the wrong source: outside a user namespace it
/// reports the identity mapping starting at 0, so it would claim every
/// process runs as root.
pub fn uid() -> u32 {
    proc_status_id("Uid:")
}

pub fn gid() -> u32 {
    proc_status_id("Gid:")
}

fn proc_status_id(field: &str) -> u32 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with(field))
                .and_then(|l| l.split_whitespace().nth(1).and_then(|v| v.parse().ok()))
        })
        .unwrap_or(0)
}

/// Options for a rootless runc.
///
/// Sent to every shim, not only runc's. A shim that does not understand this
/// type is expected to ignore it, which is itself worth exercising.
pub fn runc_options() -> Any {
    let mut opts = containerd_shim_protos::shim::oci::Options::new();
    let uid = uid();
    if uid != 0 {
        // runc keeps its state under /run/runc by default, which an
        // unprivileged user cannot write to.
        let root = std::env::temp_dir().join(format!("shim-test-runc-{uid}"));
        let _ = std::fs::create_dir_all(&root);
        opts.root = root.to_string_lossy().into_owned();
        opts.io_uid = uid;
        opts.io_gid = gid();
    }
    Any {
        type_url: "type.googleapis.com/containerd.runc.v1.Options".to_string(),
        value: opts.write_to_bytes().unwrap_or_default(),
        ..Default::default()
    }
}

/// Makes sure a shim we started is gone, after asking has not worked.
async fn force_exit(id: &str, pid: u32) {
    for _ in 0..20 {
        if !alive(pid) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    eprintln!("{id} (pid {pid}) ignored shutdown; killing it");
    #[cfg(unix)]
    {
        let _ = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid as i32),
            nix::sys::signal::Signal::SIGKILL,
        );
    }
}

/// Whether a process is still there.
pub fn alive(pid: u32) -> bool {
    Path::new(&format!("/proc/{pid}")).exists()
}

/// Looks a binary up on `PATH`.
pub fn which(binary: &str) -> Option<PathBuf> {
    if binary.contains('/') {
        let p = PathBuf::from(binary);
        return p.is_file().then_some(p);
    }
    std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths)
            .map(|d| d.join(binary))
            .find(|p| p.is_file())
    })
}
