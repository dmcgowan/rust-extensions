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

//! Starting, probing and stopping the supervised containerd.

use std::{
    io,
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};

use containerd_client::{services::v1::version_client::VersionClient, tonic::Request, Client};

use crate::options::{ContainerdOptions, Resolved};

/// Filenames inside the bundle.
const LOCK_FILE: &str = "containerd.lock";
const PID_FILE: &str = "containerd.pid";
const LOG_FILE: &str = "containerd.log";

/// How long to give containerd to exit on SIGTERM before escalating.
const TERM_GRACE: Duration = Duration::from_secs(10);

/// How often to re-probe while waiting for readiness or exit.
const POLL: Duration = Duration::from_millis(100);

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: io::Error,
    },

    #[error("containerd did not become ready within {0:?}")]
    NotReady(Duration),

    #[error("containerd exited during startup: {0}")]
    ExitedEarly(String),

    #[error("containerd is still in use: {0}")]
    InUse(String),

    #[error("containerd is not running")]
    NotRunning,

    #[error("talking to containerd: {0}")]
    Rpc(String),
}

impl Error {
    fn io(context: impl Into<String>, source: io::Error) -> Self {
        Error::Io {
            context: context.into(),
            source,
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// A running containerd, as observed by the shim.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Instance {
    pub pid: u32,
    pub address: String,
    pub version: String,
    pub config_id: String,
    pub ready: bool,
}

/// Supervises one containerd instance, identified by its bundle.
pub struct Supervisor {
    bundle: PathBuf,
    options: Resolved,
}

impl Supervisor {
    pub fn new(bundle: impl Into<PathBuf>, options: &ContainerdOptions) -> Self {
        let bundle = bundle.into();
        let options = Resolved::from_options(&bundle, options);
        Supervisor { bundle, options }
    }

    pub fn address(&self) -> &str {
        &self.options.address
    }

    /// Starts containerd, or reports the instance already running.
    ///
    /// Two callers can reach this at the same moment, in separate processes,
    /// so the decision has to be atomic and both have to come away with the
    /// winner's address. An exclusive lock on the bundle provides that: the
    /// loser blocks, then finds the instance the winner started and reports
    /// it. The manager cannot arbitrate this, because the racing callers are
    /// separate processes.
    pub async fn start(&self) -> Result<Instance> {
        let _lock = Lock::acquire(&self.bundle.join(LOCK_FILE))?;

        if let Some(instance) = self.running().await? {
            log::debug!("joining containerd already running as pid {}", instance.pid);
            return Ok(instance);
        }

        let pid = self.spawn().await?;
        self.write_pid(pid)?;

        match self.await_ready(pid).await {
            Ok(version) => Ok(Instance {
                pid,
                address: self.options.address.clone(),
                version,
                config_id: self.options.config_id(),
                ready: true,
            }),
            Err(e) => {
                // A containerd that never became ready is not something a
                // second caller should find and join. Take it away and report
                // what its log said.
                let log = self.tail_log();
                let _ = stop(pid, TERM_GRACE).await;
                let _ = std::fs::remove_file(self.bundle.join(PID_FILE));
                Err(match log {
                    Some(log) => Error::ExitedEarly(format!("{e}: {log}")),
                    None => e,
                })
            }
        }
    }

    /// The instance currently running for this bundle, if any.
    pub async fn running(&self) -> Result<Option<Instance>> {
        let Some(pid) = self.read_pid()? else {
            return Ok(None);
        };
        if !pid_alive(pid) {
            // A stale pidfile after a crash. Not an error: it is exactly what
            // recovery is for.
            log::debug!("pid {pid} from the pidfile is gone");
            let _ = std::fs::remove_file(self.bundle.join(PID_FILE));
            return Ok(None);
        }

        // The process being alive is not the same as it serving. Report it
        // either way, with `ready` saying which.
        let version = self.version().await.ok();
        Ok(Some(Instance {
            pid,
            address: self.options.address.clone(),
            ready: version.is_some(),
            version: version.unwrap_or_default(),
            config_id: self.options.config_id(),
        }))
    }

    /// Stops containerd, refusing while it is still in use.
    ///
    /// Only the supervised service knows whether it is still needed, and only
    /// it can see clients in other processes, so the decision belongs here
    /// rather than to the manager.
    pub async fn shutdown(&self) -> Result<()> {
        let _lock = Lock::acquire(&self.bundle.join(LOCK_FILE))?;

        let Some(instance) = self.running().await? else {
            return Err(Error::NotRunning);
        };

        if let Some(reason) = self.in_use().await? {
            return Err(Error::InUse(reason));
        }

        log::info!("stopping containerd pid {}", instance.pid);
        stop(instance.pid, TERM_GRACE).await?;
        let _ = std::fs::remove_file(self.bundle.join(PID_FILE));
        Ok(())
    }

    /// Stops containerd unconditionally.
    ///
    /// This is the forced path, for an upgrade or a caller that wants the
    /// service gone. Safe in a way that is worth stating: stopping containerd
    /// does not stop containers. Runtime v2 shims are independent processes
    /// and containerd reattaches to them when it comes back.
    pub async fn delete(&self) -> Result<()> {
        let _lock = Lock::acquire(&self.bundle.join(LOCK_FILE))?;

        if let Some(pid) = self.read_pid()?
            && pid_alive(pid) {
                log::info!("forcing containerd pid {pid} down");
                stop(pid, TERM_GRACE).await?;
            }
        let _ = std::fs::remove_file(self.bundle.join(PID_FILE));
        Ok(())
    }

    /// Why containerd is still needed, or `None` if it is idle.
    ///
    /// **This is a partial answer, and deliberately so.** It reports running
    /// containers, which containerd does track. It cannot report connected
    /// clients, which containerd does not track for this purpose: a caller
    /// holding a lazy gRPC channel keeps a connection open without using it,
    /// so connection count is the wrong signal and counting it here would be
    /// worse than not answering. Closing that half is upstream design work.
    async fn in_use(&self) -> Result<Option<String>> {
        use containerd_client::services::v1::{
            namespaces_client::NamespacesClient, tasks_client::TasksClient,
            ListNamespacesRequest, ListTasksRequest,
        };

        let channel = containerd_client::connect(&self.options.address)
            .await
            .map_err(|e| Error::Rpc(e.to_string()))?;

        let namespaces = NamespacesClient::new(channel.clone())
            .list(ListNamespacesRequest::default())
            .await
            .map_err(|e| Error::Rpc(e.to_string()))?
            .into_inner()
            .namespaces;

        for namespace in namespaces {
            // Tasks are per-namespace and there is no cross-namespace list, so
            // this is a walk by construction.
            let request = tonic_request(ListTasksRequest::default(), &namespace.name)?;
            let tasks = TasksClient::new(channel.clone())
                .list(request)
                .await
                .map_err(|e| Error::Rpc(e.to_string()))?
                .into_inner()
                .tasks;

            if let Some(task) = tasks.first() {
                return Ok(Some(format!(
                    "{} task(s) running, including {} in namespace {}",
                    tasks.len(),
                    task.id,
                    namespace.name
                )));
            }
        }

        Ok(None)
    }

    /// containerd's version, which doubles as the readiness probe.
    async fn version(&self) -> Result<String> {
        let client = Client::lazy(&self.options.address);
        let response = VersionClient::new(client.channel())
            .version(())
            .await
            .map_err(|e| Error::Rpc(e.to_string()))?
            .into_inner();
        Ok(response.version)
    }

    async fn await_ready(&self, pid: u32) -> Result<String> {
        let deadline = Instant::now() + self.options.ready_timeout;
        loop {
            if let Ok(version) = self.version().await {
                return Ok(version);
            }
            if !pid_alive(pid) {
                return Err(Error::ExitedEarly(format!("pid {pid} is gone")));
            }
            if Instant::now() >= deadline {
                return Err(Error::NotReady(self.options.ready_timeout));
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// Launches containerd detached from this process.
    ///
    /// It must outlive the shim binary, which exits as soon as it has printed
    /// the bootstrap result, so it goes into its own session and its standard
    /// streams are redirected to a log rather than inherited.
    async fn spawn(&self) -> Result<u32> {
        self.prepare_dirs()?;
        self.write_config()?;

        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.bundle.join(LOG_FILE))
            .map_err(|e| Error::io("opening the containerd log", e))?;

        let mut cmd = tokio::process::Command::new(&self.options.binary);
        cmd.arg("--address")
            .arg(&self.options.address)
            .arg("--root")
            .arg(&self.options.root)
            .arg("--state")
            .arg(&self.options.state)
            .arg("--config")
            .arg(&self.options.config_path)
            .args(&self.options.args);

        for (key, value) in &self.options.env {
            cmd.env(key, value);
        }

        cmd.stdin(Stdio::null())
            .stdout(Stdio::from(
                log.try_clone()
                    .map_err(|e| Error::io("duplicating the log handle", e))?,
            ))
            .stderr(Stdio::from(log));

        #[cfg(unix)]
        {
            // A new session, so a signal sent to the caller's process group --
            // Ctrl-C in the terminal that ran `ctrs` -- does not reach the
            // service other callers are sharing.
            cmd.process_group(0);
        }

        let child = cmd
            .spawn()
            .map_err(|e| Error::io(format!("executing {}", self.options.binary), e))?;

        child.id().ok_or_else(|| {
            Error::ExitedEarly("containerd exited before it could be identified".into())
        })
    }

    fn prepare_dirs(&self) -> Result<()> {
        for dir in [&self.options.root, &self.options.state] {
            std::fs::create_dir_all(dir)
                .map_err(|e| Error::io(format!("creating {}", dir.display()), e))?;
        }
        Ok(())
    }

    /// Writes a config.toml, unless the caller supplied one.
    ///
    /// The generated config exists to keep the instance self-contained: an
    /// unprivileged containerd cannot use the default plugin and cgroup paths,
    /// and a privileged one would collide with the host's.
    fn write_config(&self) -> Result<()> {
        if self.options.config_path.exists() {
            return Ok(());
        }
        // containerd chowns its sockets to `grpc.uid`/`grpc.gid`, which
        // default to 0. Running unprivileged, that fails with EPERM before it
        // ever serves a request, and the message names a chown rather than the
        // configuration that asked for it.
        let (uid, gid) = current_ids();

        let config = format!(
            "version = 3\n\
             root = {root:?}\n\
             state = {state:?}\n\
             \n\
             [grpc]\n\
             address = {address:?}\n\
             uid = {uid}\n\
             gid = {gid}\n\
             \n\
             [ttrpc]\n\
             address = \"\"\n\
             \n\
             [plugins.'io.containerd.cri.v1.runtime']\n\
             disable_apparmor = true\n\
             restrict_oom_score_adj = true\n\
             \n\
             {unpack}",
            root = self.options.root.to_string_lossy(),
            state = self.options.state.to_string_lossy(),
            address = self.options.address,
            unpack = unpack_config(),
        );
        std::fs::write(&self.options.config_path, config).map_err(|e| {
            Error::io(
                format!("writing {}", self.options.config_path.display()),
                e,
            )
        })
    }

    fn read_pid(&self) -> Result<Option<u32>> {
        let path = self.bundle.join(PID_FILE);
        match std::fs::read_to_string(&path) {
            Ok(contents) => Ok(contents.trim().parse().ok()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::io(format!("reading {}", path.display()), e)),
        }
    }

    fn write_pid(&self, pid: u32) -> Result<()> {
        let path = self.bundle.join(PID_FILE);
        std::fs::write(&path, pid.to_string())
            .map_err(|e| Error::io(format!("writing {}", path.display()), e))
    }

    /// The most useful part of containerd's log, for reporting a startup
    /// failure.
    ///
    /// containerd logs a line per plugin at startup, so the last few lines of
    /// a failed start are almost always "loading plugin" and the reason is
    /// further up. Lines that name a failure are preferred, and only the tail
    /// is used if there are none.
    fn tail_log(&self) -> Option<String> {
        let contents = std::fs::read_to_string(self.bundle.join(LOG_FILE)).ok()?;

        let interesting: Vec<&str> = contents
            .lines()
            .filter(|line| {
                let lower = line.to_ascii_lowercase();
                lower.contains("error") || lower.contains("failed") || lower.contains("fatal")
            })
            .collect();

        let chosen = if interesting.is_empty() {
            contents.lines().rev().take(3).collect::<Vec<_>>()
                .into_iter().rev().collect::<Vec<_>>()
        } else {
            interesting.into_iter().rev().take(3).collect::<Vec<_>>()
                .into_iter().rev().collect::<Vec<_>>()
        };

        let joined = chosen.join("; ").trim().to_string();
        (!joined.is_empty()).then_some(joined)
    }
}

/// Builds a request carrying containerd's namespace header.
fn tonic_request<T>(message: T, namespace: &str) -> Result<Request<T>> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "containerd-namespace",
        namespace
            .parse()
            .map_err(|_| Error::Rpc(format!("namespace {namespace:?} is not a valid header")))?,
    );
    Ok(request)
}

/// Sends SIGTERM, then SIGKILL if it does not exit in time.
#[cfg(unix)]
async fn stop(pid: u32, grace: Duration) -> Result<()> {
    use nix::{
        sys::signal::{kill, Signal},
        unistd::Pid,
    };

    let Ok(raw) = i32::try_from(pid) else {
        return Ok(());
    };
    let pid = Pid::from_raw(raw);

    if kill(pid, Signal::SIGTERM).is_err() {
        return Ok(());
    }

    let deadline = Instant::now() + grace;
    while Instant::now() < deadline {
        if kill(pid, None).is_err() {
            return Ok(());
        }
        tokio::time::sleep(POLL).await;
    }

    log::warn!("containerd pid {pid} did not exit on SIGTERM, escalating");
    let _ = kill(pid, Signal::SIGKILL);
    Ok(())
}

#[cfg(not(unix))]
async fn stop(_pid: u32, _grace: Duration) -> Result<()> {
    Err(Error::Rpc("stopping is only implemented on unix".into()))
}

/// Unpack configuration for the snapshotters a supervised instance can use.
///
/// containerd only unpacks for a platform and snapshotter it has been
/// configured for, and its default covers `overlayfs` alone. A pull for any
/// other snapshotter fails with "no unpack platforms defined", which names
/// neither the snapshotter nor the configuration that would allow it.
///
/// `erofs` comes first because it is the default: its differ converts a tar
/// stream straight to an EROFS blob, so there is no extraction step. `native`
/// and `overlayfs` are there for a caller that asks for them; `native` in
/// particular needs no privilege at all, which makes it the useful fallback
/// when EROFS cannot be mounted. Anything else means supplying a
/// `config_path`.
fn unpack_config() -> String {
    let platform = format!("linux/{}", oci_arch());
    // The differ has to match the snapshotter: the erofs snapshotter stores
    // EROFS blobs, which the walking differ does not produce.
    [("erofs", "erofs"), ("native", "walking"), ("overlayfs", "walking")]
        .iter()
        .map(|(snapshotter, differ)| {
            format!(
                "[[plugins.'io.containerd.transfer.v1.local'.unpack_config]]\n\
                 platform = {platform:?}\n\
                 snapshotter = {snapshotter:?}\n\
                 differ = {differ:?}\n\n"
            )
        })
        .collect()
}

/// Rust and OCI disagree on two architecture names.
fn oci_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    }
}

/// The uid and gid to give containerd's sockets.
#[cfg(unix)]
fn current_ids() -> (u32, u32) {
    (
        nix::unistd::Uid::current().as_raw(),
        nix::unistd::Gid::current().as_raw(),
    )
}

#[cfg(not(unix))]
fn current_ids() -> (u32, u32) {
    (0, 0)
}

#[cfg(unix)]
fn pid_alive(pid: u32) -> bool {
    use nix::{sys::signal::kill, unistd::Pid};

    // kill(2) reads non-positive pids as process groups, so a value that does
    // not fit in a positive i32 must be rejected rather than asked about.
    let Ok(raw) = i32::try_from(pid) else {
        return false;
    };
    if raw <= 0 {
        return false;
    }
    !matches!(
        kill(Pid::from_raw(raw), None),
        Err(nix::errno::Errno::ESRCH)
    )
}

#[cfg(not(unix))]
fn pid_alive(_pid: u32) -> bool {
    true
}

/// An exclusive lock held for the length of a start or stop.
///
/// `flock` rather than an `O_EXCL` pidfile: a process that dies holding it
/// releases it, where a pidfile would have to be cleaned up by whoever noticed,
/// which is the race this is meant to close.
struct Lock {
    #[cfg(unix)]
    _flock: nix::fcntl::Flock<std::fs::File>,
}

impl Lock {
    #[cfg(unix)]
    fn acquire(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| Error::io(format!("creating {}", parent.display()), e))?;
        }
        let file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(path)
            .map_err(|e| Error::io(format!("opening {}", path.display()), e))?;

        let flock = nix::fcntl::Flock::lock(file, nix::fcntl::FlockArg::LockExclusive)
            .map_err(|(_, e)| Error::io(format!("locking {}", path.display()), e.into()))?;

        Ok(Lock { _flock: flock })
    }

    #[cfg(not(unix))]
    fn acquire(_path: &Path) -> Result<Self> {
        Ok(Lock {})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn our_own_pid_is_alive() {
        assert!(pid_alive(std::process::id()));
        assert!(!pid_alive(0));
        assert!(!pid_alive(u32::MAX));
    }

    #[tokio::test]
    async fn a_bundle_with_no_pidfile_reports_nothing_running() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = Supervisor::new(dir.path(), &ContainerdOptions::new());
        assert_eq!(supervisor.running().await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_stale_pidfile_is_discarded() {
        let dir = tempfile::tempdir().unwrap();
        // A pid that cannot exist, standing in for one left by a crash.
        std::fs::write(dir.path().join(PID_FILE), "4294967295").unwrap();

        let supervisor = Supervisor::new(dir.path(), &ContainerdOptions::new());
        assert_eq!(supervisor.running().await.unwrap(), None);
        assert!(
            !dir.path().join(PID_FILE).exists(),
            "a stale pidfile must be removed, or every later start sees it again"
        );
    }

    #[tokio::test]
    async fn shutting_down_what_is_not_running_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = Supervisor::new(dir.path(), &ContainerdOptions::new());
        assert!(matches!(
            supervisor.shutdown().await,
            Err(Error::NotRunning)
        ));
        // Forced teardown of nothing is a no-op, not a failure: the manager
        // calls it during cleanup without knowing the state.
        assert!(supervisor.delete().await.is_ok());
    }

    #[tokio::test]
    async fn starting_a_missing_binary_reports_the_binary() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = Supervisor::new(
            dir.path(),
            &ContainerdOptions {
                binary: "definitely-not-containerd".into(),
                ready_timeout_secs: 1,
                ..Default::default()
            },
        );
        let err = supervisor.start().await.unwrap_err();
        assert!(
            err.to_string().contains("definitely-not-containerd"),
            "the binary name is the useful part: {err}"
        );
    }

    #[test]
    fn the_lock_is_exclusive_across_handles() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(LOCK_FILE);

        let first = Lock::acquire(&path).unwrap();
        // A second acquire in another *process* would block. In-process,
        // flock is per open file description, so a fresh open still blocks --
        // proving it from one process needs a thread.
        let path2 = path.clone();
        let handle = std::thread::spawn(move || {
            let _second = Lock::acquire(&path2).unwrap();
            std::time::Instant::now()
        });

        std::thread::sleep(Duration::from_millis(200));
        let released = std::time::Instant::now();
        drop(first);

        let acquired = handle.join().unwrap();
        assert!(
            acquired >= released,
            "the second lock must not be granted until the first is dropped"
        );
    }

    #[test]
    fn a_generated_config_keeps_the_instance_self_contained() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = Supervisor::new(dir.path(), &ContainerdOptions::new());
        supervisor.write_config().unwrap();

        let config = std::fs::read_to_string(dir.path().join("config.toml")).unwrap();
        // The default paths would fight a host containerd over the same state.
        assert!(!config.contains("/var/lib/containerd"), "{config}");
        assert!(config.contains(&dir.path().to_string_lossy().to_string()));
    }

    #[test]
    fn the_generated_config_owns_its_sockets() {
        // containerd chowns its sockets to grpc.uid/grpc.gid, which default to
        // 0. Unprivileged, that fails with EPERM before it serves anything,
        // and the message names a chown rather than the setting behind it.
        let dir = tempfile::tempdir().unwrap();
        let supervisor = Supervisor::new(dir.path(), &ContainerdOptions::new());
        supervisor.write_config().unwrap();

        let config = std::fs::read_to_string(dir.path().join("config.toml")).unwrap();
        let (uid, gid) = current_ids();
        assert!(config.contains(&format!("uid = {uid}")), "{config}");
        assert!(config.contains(&format!("gid = {gid}")), "{config}");
    }

    #[test]
    fn a_startup_failure_reports_the_reason_not_the_last_line() {
        // containerd logs a line per plugin at startup, so the tail of a
        // failed start is almost always "loading plugin" and the reason is
        // further up.
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(LOG_FILE),
            "msg=\"loading plugin\" id=a\n\
             containerd: failed to get listener: operation not permitted\n\
             msg=\"loading plugin\" id=b\n\
             msg=\"loading plugin\" id=c\n\
             msg=\"loading plugin\" id=d\n",
        )
        .unwrap();

        let supervisor = Supervisor::new(dir.path(), &ContainerdOptions::new());
        let tail = supervisor.tail_log().unwrap();
        assert!(tail.contains("operation not permitted"), "{tail}");
        assert!(!tail.contains("id=d"), "the plugin noise should be dropped: {tail}");
    }

    #[test]
    fn the_generated_config_allows_unprivileged_unpacking() {
        // containerd's default unpack configuration covers overlayfs alone,
        // and a pull for any other snapshotter fails with "no unpack
        // platforms defined" -- which names neither the snapshotter nor the
        // setting that would allow it.
        let dir = tempfile::tempdir().unwrap();
        let supervisor = Supervisor::new(dir.path(), &ContainerdOptions::new());
        supervisor.write_config().unwrap();

        let config = std::fs::read_to_string(dir.path().join("config.toml")).unwrap();
        assert!(config.contains("unpack_config"), "{config}");
        // erofs is the default snapshotter, so it must be configured or every
        // pull fails.
        assert!(config.contains("snapshotter = \"erofs\""), "{config}");
        assert!(config.contains("differ = \"erofs\""), "{config}");
        // native needs no privilege at all, which makes it the useful
        // fallback when EROFS cannot be mounted.
        assert!(config.contains("snapshotter = \"native\""), "{config}");
        // And the platform is this host's, not a hardcoded amd64.
        assert!(config.contains(&format!("linux/{}", oci_arch())), "{config}");
        assert!(!oci_arch().contains('_'), "{} is not an OCI arch", oci_arch());
    }

    #[test]
    fn a_log_with_no_failures_falls_back_to_the_tail() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(LOG_FILE), "one\ntwo\nthree\nfour\n").unwrap();
        let supervisor = Supervisor::new(dir.path(), &ContainerdOptions::new());
        assert_eq!(supervisor.tail_log().unwrap(), "two; three; four");
    }

    #[test]
    fn a_supplied_config_is_not_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mine.toml");
        std::fs::write(&path, "version = 3\n# mine\n").unwrap();

        let supervisor = Supervisor::new(
            dir.path(),
            &ContainerdOptions {
                config_path: path.to_string_lossy().into_owned(),
                ..Default::default()
            },
        );
        supervisor.write_config().unwrap();
        assert!(std::fs::read_to_string(&path).unwrap().contains("# mine"));
    }
}
