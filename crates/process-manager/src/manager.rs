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

//! Starting processes, tracking them, and recovering the ones that outlived
//! the caller.

use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
    sync::{atomic::AtomicBool, Arc, Mutex},
};

use containerd_shim_protos::{
    bootstrap_api::LogLevel,
    protobuf::well_known_types::any::Any,
};
use tokio::sync::OnceCell;

use crate::{
    bootstrap::{self, BootstrapProtocol},
    bundle::{Bundle, BundleOptions},
    error::{Error, ErrorKind, Result},
    info::VersionRequirement,
    launch::{self, LaunchConfig, Launched},
    process::{capabilities_from, Process, ProcessEntry},
    types::ProtocolVersion,
};

/// A directory the manager keeps process state in.
///
/// A manager may have several. Which one a process goes in is a placement
/// decision made per start; it does not change what the process is or how it
/// is managed afterwards.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Store {
    /// How a [`StartRequest`] refers to it.
    pub name: String,
    pub dir: PathBuf,
    /// Directories are `<dir>/<namespace>/<id>` rather than `<dir>/<id>`.
    pub namespaced: bool,
    /// Starting an id that is already running joins it rather than failing.
    ///
    /// This is how independent callers converge on one instance of something
    /// without coordinating: they use the same store and the same well-known
    /// id, and the second one finds the first.
    pub shared: bool,
}

/// The name of the store a [`StartRequest`] uses when it does not say.
pub const DEFAULT_STORE: &str = "default";

impl Store {
    /// A store for per-instance processes: namespaced, ids chosen by the
    /// caller, and starting the same id twice is an error.
    pub fn instances(name: impl Into<String>, dir: impl Into<PathBuf>) -> Self {
        Store {
            name: name.into(),
            dir: dir.into(),
            namespaced: true,
            shared: false,
        }
    }

    /// A store for processes shared across callers: not namespaced, ids well
    /// known, and starting one that is running joins it.
    pub fn shared(name: impl Into<String>, dir: impl Into<PathBuf>) -> Self {
        Store {
            name: name.into(),
            dir: dir.into(),
            namespaced: false,
            shared: true,
        }
    }

    fn dir_for(&self, namespace: &str) -> PathBuf {
        if self.namespaced {
            self.dir.join(namespace)
        } else {
            self.dir.clone()
        }
    }
}

/// How the manager finds and starts processes.
#[derive(Clone, Debug)]
pub struct ManagerConfig {
    /// Where process state lives. The one named [`DEFAULT_STORE`] is used by a
    /// request that does not choose.
    pub stores: Vec<Store>,
    /// Persistent state, conventionally under `/var/lib`. Holds work dirs.
    pub root_dir: PathBuf,
    pub namespace: String,

    /// Passed to processes as `-address`.
    ///
    /// A containerd shim hashes it into its socket name, so it must be stable
    /// across restarts even though nothing need listen on it. It must **not**
    /// be containerd's own address: sharing it collides on socket names, and
    /// containerd would try to reattach to these processes when it restarts.
    pub address: String,
    /// Exported as `TTRPC_ADDRESS`. Processes tolerate it pointing at nothing
    /// and drop their events after a few retries.
    pub ttrpc_address: String,

    /// Where processes should place sockets. `None` leaves the choice to them.
    pub socket_dir: Option<PathBuf>,

    /// Passed as `-publish-binary`.
    ///
    /// Left as `None` this defaults to the current executable, so a process
    /// re-executes the calling program to publish events. That is almost never
    /// wanted and has to be set deliberately.
    pub publish_binary: Option<PathBuf>,

    pub log_level: LogLevel,
    pub env: Vec<(String, String)>,
}

impl ManagerConfig {
    /// Conventional defaults: a per-instance store and a shared one.
    ///
    /// The addresses and directories are deliberately distinct from
    /// containerd's, because sharing them is a correctness problem rather than
    /// a convenience.
    pub fn new(namespace: impl Into<String>) -> Self {
        let base = default_run_dir();
        ManagerConfig {
            stores: vec![
                Store::instances(DEFAULT_STORE, base.join("state")),
                Store::shared("system", base.join("system")),
            ],
            root_dir: base.join("root"),
            namespace: namespace.into(),
            address: base.join("processes.sock").to_string_lossy().into_owned(),
            ttrpc_address: base.join("events.ttrpc").to_string_lossy().into_owned(),
            socket_dir: None,
            publish_binary: None,
            log_level: LogLevel::LOG_LEVEL_INFO,
            env: Vec::new(),
        }
    }

    /// The store with this name.
    pub fn store(&self, name: &str) -> Result<&Store> {
        self.stores.iter().find(|s| s.name == name).ok_or_else(|| {
            Error::invalid(format!(
                "no store named {name:?}; configured stores are {:?}",
                self.stores.iter().map(|s| &s.name).collect::<Vec<_>>()
            ))
        })
    }

    fn launch_config(&self, program: &str, protocol: BootstrapProtocol) -> LaunchConfig {
        LaunchConfig {
            runtime: program.to_string(),
            namespace: self.namespace.clone(),
            grpc_address: self.address.clone(),
            ttrpc_address: self.ttrpc_address.clone(),
            publish_binary: self.publish_binary.clone(),
            socket_dir: self.socket_dir.clone(),
            log_level: self.log_level,
            env: self.env.clone(),
            options: None,
            protocol,
        }
    }
}

/// A per-user run directory, so an unprivileged caller has somewhere to work.
fn default_run_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(dir).join("containerd-processes");
    }
    #[cfg(unix)]
    {
        let uid = nix::unistd::Uid::current().as_raw();
        if uid != 0 {
            return PathBuf::from(format!("/run/user/{uid}/containerd-processes"));
        }
    }
    PathBuf::from("/run/containerd-processes")
}

/// What to start.
///
/// One request shape for every kind of process. What the process turns out to
/// be — a containerd shim, a supervised daemon, a plugin, a driver — is not
/// something the manager needs to know, and nothing here says it.
pub struct StartRequest {
    /// The id, which becomes the directory name. Chosen by the caller for a
    /// per-instance store; well known for a shared one.
    pub id: String,
    /// The program, as a path, a bare binary name, or a runtime name such as
    /// `io.containerd.runc.v2`.
    pub program: String,
    /// Which [`Store`] to place it in.
    pub store: String,
    /// Written into the process directory as `config.json` when present.
    ///
    /// A containerd shim reads it during startup to decide which process a
    /// container belongs to, so for those it is effectively required. `None`
    /// means the process needs no configuration file.
    pub config: Option<Vec<u8>>,
    /// Typed configuration, delivered as a bootstrap extension.
    pub options: Option<Any>,
    /// Which bootstrap protocol to speak.
    pub protocol: BootstrapProtocol,
    /// Refuse to join an instance older than this, as reported in its
    /// [`crate::ProcessInfo`]. Only meaningful for a shared store, where there
    /// is something to join.
    pub require: Option<VersionRequirement>,
}

impl StartRequest {
    pub fn new(id: impl Into<String>, program: impl Into<String>) -> Self {
        StartRequest {
            id: id.into(),
            program: program.into(),
            store: DEFAULT_STORE.to_string(),
            config: None,
            options: None,
            protocol: BootstrapProtocol::Auto,
            require: None,
        }
    }

    pub fn store(mut self, name: impl Into<String>) -> Self {
        self.store = name.into();
        self
    }

    pub fn config(mut self, config: impl Into<Vec<u8>>) -> Self {
        self.config = Some(config.into());
        self
    }

    pub fn options(mut self, options: Any) -> Self {
        self.options = Some(options);
        self
    }

    pub fn protocol(mut self, protocol: BootstrapProtocol) -> Self {
        self.protocol = protocol;
        self
    }

    pub fn require(mut self, require: VersionRequirement) -> Self {
        self.require = Some(require);
        self
    }
}

/// What recovery found.
#[derive(Debug, Default)]
pub struct Recovery {
    /// Processes that answered and are now tracked.
    pub recovered: Vec<Process>,
    /// Directories whose process was gone. Already cleaned up.
    pub cleaned: Vec<String>,
    /// Directories that could not be recovered or cleaned, left in place for
    /// inspection rather than deleted.
    pub failed: Vec<(PathBuf, Error)>,
}

struct Inner {
    config: ManagerConfig,
    /// Keyed by id. Two ids can share a launched program when it groups them.
    processes: Mutex<BTreeMap<String, Process>>,
    recovery: OnceCell<Recovery>,
}

/// Starts processes, tracks them, and recovers the ones that outlived the
/// caller.
pub struct ProcessManager {
    inner: Arc<Inner>,
}

impl ProcessManager {
    /// Records the configuration.
    ///
    /// Performs no I/O: no directory walk, no state read, no connection.
    /// Infallible, so it cannot report a problem it has not looked for. A
    /// daemonless caller constructs one of these on every invocation,
    /// including for commands that never touch a process.
    pub fn new(config: ManagerConfig) -> Self {
        ProcessManager {
            inner: Arc::new(Inner {
                config,
                processes: Mutex::new(BTreeMap::new()),
                recovery: OnceCell::new(),
            }),
        }
    }

    pub fn config(&self) -> &ManagerConfig {
        &self.inner.config
    }

    /// The report from recovery, running it first if it has not run yet.
    ///
    /// The guard is a once-cell rather than a flag, so concurrent first calls
    /// do not both walk the directories and both reattach to the same process.
    pub async fn recovery(&self) -> Result<&Recovery> {
        Ok(self
            .inner
            .recovery
            .get_or_init(|| async { recover(&self.inner).await })
            .await)
    }

    /// Start a process, or join one already serving this id.
    ///
    /// Joining happens only in a [`Store`] marked shared. Elsewhere an id that
    /// is already running is an error, because two processes over the same
    /// state is a correctness problem rather than a convenience.
    pub async fn start(&self, req: StartRequest) -> Result<Process> {
        self.recovery().await?;
        let store = self.inner.config.store(&req.store)?.clone();

        if let Some(existing) = self.lookup(&req.id) {
            if !store.shared {
                return Err(Error::new(
                    ErrorKind::AlreadyExists,
                    format!("a process is already running for {}", req.id),
                ));
            }
            if let Some(require) = &req.require {
                let reported = existing
                    .info()
                    .map(|i| i.version.as_str())
                    .unwrap_or_default();
                require
                    .check(reported)
                    .map_err(|e| e.context(format!("joining the running {} instance", req.id)))?;
            }
            return Ok(existing);
        }

        let dir = Bundle::create(BundleOptions {
            state_dir: store.dir_for(&self.inner.config.namespace),
            root_dir: self.inner.config.root_dir.clone(),
            // The store already resolved the namespace into the path.
            namespace: String::new(),
            id: req.id.clone(),
            config_json: req.config.clone().unwrap_or_default(),
        })?;

        let mut config = self.inner.config.launch_config(&req.program, req.protocol);
        config.options = req.options.clone();

        let launched = match Launched::spawn(&dir, &req.id, &config).await {
            Ok(launched) => launched,
            Err(e) => {
                // A directory without a process is not useful, and leaving it
                // behind makes the next recovery walk clean up something the
                // caller already knows failed.
                let _ = dir.delete();
                return Err(e);
            }
        };

        if let Some(require) = &req.require {
            let info = crate::info::process_info(launched.bootstrap());
            let reported = info.as_ref().map(|i| i.version.as_str()).unwrap_or_default();
            if let Err(e) = require.check(reported) {
                // Two callers can race here and the loser gets the winner's
                // instance, which may not meet its requirement. Reporting that
                // is the whole point of the assertion, so do not tear the
                // instance down: another caller is using it.
                return Err(e.context(format!("process {}", req.id)));
            }
        }

        self.register(req.id, req.program, store.name, dir, launched, config)
    }

    pub async fn get(&self, id: &str) -> Result<Option<Process>> {
        self.recovery().await?;
        Ok(self.lookup(id))
    }

    pub async fn list(&self) -> Result<Vec<Process>> {
        self.recovery().await?;
        self.reap_dead();
        Ok(self
            .inner
            .processes
            .lock()
            .expect("process map poisoned")
            .values()
            .cloned()
            .collect())
    }

    /// Shut a process down and delete its directory.
    pub async fn remove(&self, id: &str) -> Result<()> {
        self.recovery().await?;
        let process = self
            .lookup(id)
            .ok_or_else(|| Error::not_found(format!("no process {id}")))?;

        // Ask nicely first. A process may ignore this while it is still in
        // use, which is why the result is not fatal here.
        if let Err(e) = process.shutdown().await {
            log::debug!("shutdown of {id} returned {e}, falling back to the binary delete");
        }

        let result = launch::cleanup(process.dir(), id, &process.0.config).await;
        self.inner
            .processes
            .lock()
            .expect("process map poisoned")
            .remove(id);
        result
    }

    /// Shut every tracked process down.
    ///
    /// Errors are collected, not short-circuited, so one wedged process cannot
    /// strand the rest.
    pub async fn shutdown_all(&self) -> Vec<(String, Error)> {
        let processes: Vec<Process> = match self.list().await {
            Ok(processes) => processes,
            Err(e) => return vec![(String::new(), e)],
        };

        let mut errors = Vec::new();
        for process in processes {
            if let Err(e) = self.remove(process.id()).await {
                errors.push((process.id().to_string(), e));
            }
        }
        errors
    }

    fn lookup(&self, id: &str) -> Option<Process> {
        self.inner
            .processes
            .lock()
            .expect("process map poisoned")
            .get(id)
            .filter(|p| !p.is_dead())
            .cloned()
    }

    /// Drops entries whose process has been observed unreachable.
    fn reap_dead(&self) {
        let mut processes = self.inner.processes.lock().expect("process map poisoned");
        let dead: Vec<String> = processes
            .iter()
            .filter(|(_, p)| p.is_dead())
            .map(|(id, _)| id.clone())
            .collect();
        for id in dead {
            if let Some(process) = processes.remove(&id) {
                log::debug!("dropping dead process {id}");
                // Cleanup is spawned rather than awaited: reaping happens
                // inside a synchronous lookup and must not block it.
                let dir = process.dir().clone();
                let config = process.0.config.clone();
                tokio::spawn(async move {
                    if let Err(e) = launch::cleanup(&dir, &id, &config).await {
                        log::warn!("cleanup after dead process {id} failed: {e}");
                    }
                });
            }
        }
    }

    /// Records a started process, joining an existing one when the program
    /// reported an address that is already in use.
    ///
    /// Grouping is observed, not decided. A program may group work itself —
    /// containerd's runc shim does it by annotation, nerdbox additionally by
    /// sandbox id — and it signals the outcome by returning an address that is
    /// already taken. The manager cannot choose it, which is why there is no
    /// grouping field in [`StartRequest`].
    fn register(
        &self,
        id: String,
        program: String,
        store: String,
        dir: Bundle,
        launched: Launched,
        config: LaunchConfig,
    ) -> Result<Process> {
        let mut processes = self.inner.processes.lock().expect("process map poisoned");

        let address = launched.address().to_string();
        let sibling = processes
            .values()
            .find(|p| p.endpoint().address == address && !p.is_dead())
            .cloned();

        let entry = match sibling {
            Some(sibling) => {
                log::debug!("{id} joined the program already serving {address}");
                build_entry(
                    id.clone(),
                    program,
                    store,
                    dir,
                    sibling.0.launched.clone(),
                    config,
                    sibling.0.dead.clone(),
                )?
            }
            None => build_entry(
                id.clone(),
                program,
                store,
                dir,
                Arc::new(launched),
                config,
                Arc::new(AtomicBool::new(false)),
            )?,
        };

        let process = Process(Arc::new(entry));
        processes.insert(id, process.clone());
        Ok(process)
    }
}

#[allow(clippy::too_many_arguments)]
fn build_entry(
    id: String,
    program: String,
    store: String,
    dir: Bundle,
    launched: Arc<Launched>,
    config: LaunchConfig,
    dead: Arc<AtomicBool>,
) -> Result<ProcessEntry> {
    let bootstrap = launched.bootstrap();
    let version = ProtocolVersion::from_wire(bootstrap.version)?;
    Ok(ProcessEntry {
        id,
        program,
        store,
        dir,
        version,
        caps: capabilities_from(bootstrap),
        config,
        launched,
        tasks: Mutex::new(Default::default()),
        dead,
    })
}

/// Walks every store, reattaching to live processes and cleaning up dead ones.
///
/// Failures are reported rather than thrown: one corrupt directory must not
/// prevent recovering the rest.
async fn recover(inner: &Inner) -> Recovery {
    let mut report = Recovery::default();
    // Programs that group work answer on one address from several directories.
    // Dialling each separately would work but would hold one connection per
    // directory to the same process.
    let mut by_address: HashMap<String, (Arc<Launched>, Arc<AtomicBool>)> = HashMap::new();

    for store in &inner.config.stores {
        let dir = store.dir_for(&inner.config.namespace);
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            // Nothing has run yet. Not a failure, and not worth reporting.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                report.failed.push((dir, Error::from(e)));
                continue;
            }
        };

        for entry in entries {
            let path = match entry {
                Ok(entry) => entry.path(),
                Err(e) => {
                    report.failed.push((dir.clone(), Error::from(e)));
                    continue;
                }
            };
            if !path.is_dir() {
                continue;
            }
            let Some(id) = path.file_name().and_then(|n| n.to_str()).map(String::from) else {
                continue;
            };

            match recover_one(inner, store, &path, &id, &mut by_address).await {
                Ok(Some(process)) => {
                    inner
                        .processes
                        .lock()
                        .expect("process map poisoned")
                        .insert(id, process.clone());
                    report.recovered.push(process);
                }
                Ok(None) => report.cleaned.push(id),
                Err(e) => report.failed.push((path, e)),
            }
        }
    }

    report
}

/// Recovers one directory, cleaning it up if its process is gone.
///
/// `Ok(None)` means the directory was cleaned up.
async fn recover_one(
    inner: &Inner,
    store: &Store,
    path: &std::path::Path,
    id: &str,
    by_address: &mut HashMap<String, (Arc<Launched>, Arc<AtomicBool>)>,
) -> Result<Option<Process>> {
    let dir = Bundle::load(path)?;
    let program = dir
        .shim_binary_path()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    let config = inner
        .config
        .launch_config(&program, BootstrapProtocol::Auto);

    let Some(result) = bootstrap::read_bootstrap(dir.path())? else {
        // A directory with no bootstrap information never got as far as
        // starting a process, so there is nothing to reattach to.
        log::debug!("{} has no bootstrap information", path.display());
        dir.delete()?;
        return Ok(None);
    };

    let address = result.address.clone();
    let (launched, dead) = match by_address.get(&address) {
        Some(pair) => pair.clone(),
        None => match Launched::load(&dir, &config).await {
            Ok(launched) => {
                let pair = (Arc::new(launched), Arc::new(AtomicBool::new(false)));
                by_address.insert(address, pair.clone());
                pair
            }
            Err(e) if e.kind() == ErrorKind::Unavailable => {
                // The socket is gone, so the process is gone. This is the
                // ordinary case after a crash, not an error.
                log::debug!("process for {id} is unreachable, cleaning up: {e}");
                launch::cleanup(&dir, id, &config).await?;
                return Ok(None);
            }
            Err(e) => return Err(e),
        },
    };

    let entry = build_entry(
        id.to_string(),
        program,
        store.name.clone(),
        dir,
        launched,
        config.clone(),
        dead,
    )?;
    let process = Process(Arc::new(entry));

    // Reaching the socket is not the same as the process being willing to
    // serve. Probe before claiming it was recovered.
    match process.probe().await {
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::Unavailable => {
            log::debug!("process for {id} did not answer, cleaning up: {e}");
            launch::cleanup(process.dir(), id, &config).await?;
            return Ok(None);
        }
        // Anything else means it answered, which is the question being asked.
        // `NotFound` in particular is what a containerd shim hosting other
        // containers says about an id it never had.
        Err(_) => {}
    }

    // Reattaching is not the same as knowing what it is running. For a shim
    // the directory name is the task id, so ask about that one; without this
    // every command after a restart reports the task missing when it is
    // running perfectly well.
    if let Ok(shim) = crate::Shim::bind(process.clone()) {
        // Errors are only worth a log line: a process that cannot answer about
        // one task is still recovered.
        let _ = shim
            .attach_task(id)
            .await
            .inspect_err(|e| log::debug!("process for {id} could not report its task: {e}"));
    }

    Ok(Some(process))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_in(dir: &std::path::Path) -> ManagerConfig {
        let mut config = ManagerConfig::new("default");
        config.stores = vec![
            Store::instances(DEFAULT_STORE, dir.join("state")),
            Store::shared("system", dir.join("system")),
        ];
        config.root_dir = dir.join("root");
        config
    }

    #[test]
    fn new_performs_no_io() {
        // The point of a lazy constructor is that pointing it at nothing is
        // fine until something asks a question.
        let manager = ProcessManager::new(config_in(std::path::Path::new("/nonexistent")));
        assert_eq!(manager.config().namespace, "default");
    }

    #[test]
    fn stores_are_addressed_by_name() {
        let config = config_in(std::path::Path::new("/tmp/x"));
        assert!(config.store(DEFAULT_STORE).unwrap().namespaced);
        assert!(config.store("system").unwrap().shared);
        // A typo should name the stores that do exist rather than just failing.
        let err = config.store("nope").unwrap_err();
        assert!(err.to_string().contains("system"), "{err}");
    }

    #[test]
    fn a_namespaced_store_puts_the_namespace_in_the_path() {
        let instances = Store::instances("default", "/run/state");
        assert_eq!(instances.dir_for("ns"), PathBuf::from("/run/state/ns"));
        // A shared process is shared across namespaces too, or callers in
        // different namespaces would not converge on it.
        let shared = Store::shared("system", "/run/system");
        assert_eq!(shared.dir_for("ns"), PathBuf::from("/run/system"));
    }

    #[test]
    fn a_request_defaults_to_the_default_store() {
        let req = StartRequest::new("c1", "io.containerd.runc.v2");
        assert_eq!(req.store, DEFAULT_STORE);
        assert_eq!(req.protocol, BootstrapProtocol::Auto);
        assert!(req.require.is_none());
    }

    #[tokio::test]
    async fn recovery_of_nothing_is_empty_and_not_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let manager = ProcessManager::new(config_in(dir.path()));
        let report = manager.recovery().await.unwrap();
        assert!(report.recovered.is_empty());
        assert!(report.cleaned.is_empty());
        // Directories that do not exist yet are the normal first run, not a
        // failure to report.
        assert!(report.failed.is_empty(), "{:?}", report.failed);
        assert!(manager.list().await.unwrap().is_empty());
        assert!(manager.get("anything").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn recovery_runs_once() {
        let dir = tempfile::tempdir().unwrap();
        let manager = ProcessManager::new(config_in(dir.path()));
        let first = manager.recovery().await.unwrap() as *const Recovery;
        let second = manager.recovery().await.unwrap() as *const Recovery;
        assert_eq!(first, second, "the report must be memoised, not recomputed");
    }

    #[tokio::test]
    async fn a_directory_without_bootstrap_is_cleaned_up() {
        let dir = tempfile::tempdir().unwrap();
        let config = config_in(dir.path());

        // A directory that was created but whose process never started.
        let created = Bundle::create(BundleOptions {
            state_dir: config.store(DEFAULT_STORE).unwrap().dir_for("default"),
            root_dir: config.root_dir.clone(),
            namespace: String::new(),
            id: "orphan".into(),
            config_json: b"{}".to_vec(),
        })
        .unwrap();
        let path = created.path().to_path_buf();
        assert!(path.exists());

        let manager = ProcessManager::new(config);
        let report = manager.recovery().await.unwrap();
        assert_eq!(report.cleaned, vec!["orphan".to_string()]);
        assert!(report.failed.is_empty(), "{:?}", report.failed);
        assert!(!path.exists(), "the directory should be gone");
    }

    #[test]
    fn defaults_do_not_collide_with_containerd() {
        let config = ManagerConfig::new("default");
        // Sharing containerd's address collides on socket names and makes
        // containerd try to reattach to these processes on restart.
        assert_ne!(config.address, "/run/containerd/containerd.sock");
        assert!(!config.root_dir.starts_with("/var/lib/containerd"));
    }
}
