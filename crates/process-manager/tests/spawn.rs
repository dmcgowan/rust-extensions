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

//! End-to-end tests of the shim startup path.
//!
//! A real shim forks a daemon and reports the socket it listens on. These
//! tests split those two halves: the ttrpc server runs in-process, and a shell
//! script stands in for the shim binary, printing a pre-built `BootstrapResult`
//! that points at that server. That covers everything the caller is
//! responsible for -- argv, environment, working directory, the protobuf
//! handshake on stdin, parsing the response, persisting `bootstrap.json` and
//! dispatching on the reported version -- without needing a container runtime
//! installed.

#![cfg(unix)]

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use containerd_process_manager::{
    api, bootstrap_api::BootstrapResult, read_bootstrap, ErrorKind, ManagerConfig, ProcessManager,
    ProtocolVersion, StartRequest, Store, DEFAULT_STORE,
};
use containerd_shim_protos::{protobuf::Message, shim_v3_async};
use ttrpc::asynchronous::{Server, TtrpcContext};

/// A task service that answers just enough to prove the connection works.
struct FakeTask {
    shutdown: tokio::sync::mpsc::UnboundedSender<String>,
}

#[async_trait::async_trait]
impl shim_v3_async::Task for FakeTask {
    async fn connect(
        &self,
        _ctx: &TtrpcContext,
        req: api::ConnectRequest,
    ) -> ttrpc::Result<api::ConnectResponse> {
        let mut resp = api::ConnectResponse::new();
        resp.shim_pid = 4242;
        resp.task_pid = if req.id.is_empty() { 0 } else { 1234 };
        resp.version = "fake".to_string();
        Ok(resp)
    }

    async fn shutdown(
        &self,
        _ctx: &TtrpcContext,
        req: api::ShutdownRequest,
    ) -> ttrpc::Result<api::Empty> {
        let _ = self.shutdown.send(req.id);
        Ok(api::Empty::new())
    }
}

/// The stand-in shim binary, written once for the whole test run.
///
/// Creating an executable and exec'ing it moments later races with `fork` on
/// other threads: the child inherits the still-open write descriptor and the
/// kernel refuses the exec with `ETXTBSY`. Writing the script exactly once, and
/// varying its behaviour through the environment instead, keeps that window to
/// a single occurrence rather than one per test.
static FAKE_SHIM: std::sync::LazyLock<(tempfile::TempDir, PathBuf)> =
    std::sync::LazyLock::new(|| {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("fake-shim");
        std::fs::write(
            &script,
            // Records how it was invoked, then replies. Only `start` gets a
            // bootstrap response.
            r#"#!/bin/sh
# Failure mode: report on stderr and give up without draining stdin, the way a
# shim does when its runtime is unusable.
if [ -n "$FAKE_SHIM_FAIL" ]; then
  echo "$FAKE_SHIM_FAIL" >&2
  exit 2
fi
printf '%s\n' "$@" > "$FAKE_SHIM_CAPTURE/argv"
env > "$FAKE_SHIM_CAPTURE/env"
pwd > "$FAKE_SHIM_CAPTURE/cwd"
for a in "$@"; do last="$a"; done
if [ "$last" = "start" ]; then
  cat > "$FAKE_SHIM_CAPTURE/stdin"
  cat "$FAKE_SHIM_RESPONSE"
fi
exit 0
"#,
        )
        .unwrap();
        set_executable(&script);
        (dir, script)
    });

struct FakeShim {
    _dir: tempfile::TempDir,
    script: PathBuf,
    capture: PathBuf,
    response: PathBuf,
    server: Server,
    shutdowns: tokio::sync::mpsc::UnboundedReceiver<String>,
}

impl FakeShim {
    /// Starts a ttrpc server and prepares a response pointing at it.
    async fn start(version: i32) -> Self {
        let dir = tempfile::tempdir().unwrap();
        // Keep the socket path short; a unix socket path is capped at ~108 bytes.
        let socket = dir.path().join("s");
        let address = format!("unix://{}", socket.display());

        let (tx, shutdowns) = tokio::sync::mpsc::unbounded_channel();
        let service = shim_v3_async::create_task(Arc::new(FakeTask { shutdown: tx }));
        // A v2 shim answers on the v2 service name, so register both and let
        // the client's dispatch decide which one is exercised.
        let mut services = containerd_shim_protos::shim_async::create_task(Arc::new(FakeTaskV2));
        services.extend(service);

        let mut server = Server::new().bind(&address).unwrap();
        for (name, svc) in services {
            server = server.register_service(std::iter::once((name, svc)).collect());
        }
        server.start().await.unwrap();

        let result = BootstrapResult {
            version,
            address,
            protocol: "ttrpc".to_string(),
            ..Default::default()
        };
        let response = dir.path().join("response.pb");
        std::fs::write(&response, result.write_to_bytes().unwrap()).unwrap();

        let capture = dir.path().join("capture");
        std::fs::create_dir(&capture).unwrap();

        FakeShim {
            _dir: dir,
            script: FAKE_SHIM.1.clone(),
            capture,
            response,
            server,
            shutdowns,
        }
    }

    /// A manager rooted under `state`, pointed at this fake shim.
    fn manager_config(&self, state: &Path, namespace: &str) -> ManagerConfig {
        let mut config = ManagerConfig::new(namespace);
        config.stores = vec![
            Store::instances(DEFAULT_STORE, state.join("state")),
            Store::shared("system", state.join("system")),
        ];
        config.root_dir = state.join("root");
        config.address = "/run/test/ctrs.sock".to_string();
        config.ttrpc_address = "/run/test/ctrs.sock.ttrpc".to_string();
        config.publish_binary = Some(PathBuf::from("/usr/local/bin/ctr-run"));
        config.env = vec![
            (
                "FAKE_SHIM_CAPTURE".to_string(),
                self.capture.to_string_lossy().into_owned(),
            ),
            (
                "FAKE_SHIM_RESPONSE".to_string(),
                self.response.to_string_lossy().into_owned(),
            ),
        ];
        config
    }

    /// The runtime name to start, which is the fake script's path.
    fn runtime(&self) -> String {
        self.script.to_string_lossy().into_owned()
    }

    fn captured(&self, name: &str) -> String {
        std::fs::read_to_string(self.capture.join(name))
            .unwrap_or_else(|e| panic!("reading capture/{name}: {e}"))
    }

    fn captured_bytes(&self, name: &str) -> Vec<u8> {
        std::fs::read(self.capture.join(name)).unwrap()
    }

    fn env_value(&self, key: &str) -> Option<String> {
        self.captured("env")
            .lines()
            .find_map(|l| l.strip_prefix(&format!("{key}=")).map(str::to_string))
    }

    async fn stop(mut self) {
        self.server.shutdown().await.unwrap();
    }
}

/// The v2 half of the fake shim, so a version-2 bootstrap has something to
/// talk to.
struct FakeTaskV2;

#[async_trait::async_trait]
impl containerd_shim_protos::shim_async::Task for FakeTaskV2 {
    async fn connect(
        &self,
        _ctx: &TtrpcContext,
        _req: containerd_shim_protos::api::ConnectRequest,
    ) -> ttrpc::Result<containerd_shim_protos::api::ConnectResponse> {
        let mut resp = containerd_shim_protos::api::ConnectResponse::new();
        resp.shim_pid = 2222;
        resp.task_pid = 1234;
        resp.version = "fake-v2".to_string();
        Ok(resp)
    }
}

fn set_executable(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let mut perms = std::fs::metadata(path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(path, perms).unwrap();
}

/// The spec a shim reads during startup to decide which process a container
/// belongs to.
const SPEC: &[u8] = br#"{"ociVersion":"1.0.0","root":{"path":"rootfs"}}"#;

fn start_request(fake: &FakeShim, id: &str) -> StartRequest {
    StartRequest::new(id, fake.runtime()).config(SPEC.to_vec())
}

#[tokio::test]
async fn starts_a_shim_and_connects() {
    let fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    let process = manager.start(start_request(&fake, "c1")).await.unwrap();

    assert_eq!(process.version(), ProtocolVersion::V3);
    assert_eq!(process.id(), "c1");
    assert!(process.serves_tasks());
    let live = process.probe().await.unwrap();
    assert_eq!(live.pid, 4242);
    assert_eq!(live.detail.as_ref().unwrap().task_pid, Some(1234));

    // The manager tracks what it started, which is what a caller asks after a
    // restart.
    assert_eq!(manager.get("c1").await.unwrap().unwrap().id(), "c1");
    assert_eq!(manager.list().await.unwrap().len(), 1);

    fake.stop().await;
}

#[tokio::test]
async fn binding_a_shim_to_a_process_that_serves_tasks() {
    // The manager hands back a process; saying "this is a shim" is a separate,
    // fallible step, so a caller finds out here rather than at the first task
    // call.
    let fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    let process = manager.start(start_request(&fake, "c1")).await.unwrap();
    assert!(process.serves_tasks());

    let shim = containerd_process_manager::Shim::bind(process.clone())
        .expect("a ttrpc task service is a shim");
    assert_eq!(shim.id(), "c1");
    // The binding is a view of the same process, not a copy of it.
    assert_eq!(shim.process().endpoint(), process.endpoint());

    fake.stop().await;
}

#[tokio::test]
async fn a_shared_store_joins_rather_than_refusing() {
    // Two callers converging on one instance is the whole point of a shared
    // store, and it is the only place a repeated id is not an error.
    let fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    let first = manager
        .start(start_request(&fake, "shared-one").store("system"))
        .await
        .unwrap();
    let second = manager
        .start(start_request(&fake, "shared-one").store("system"))
        .await
        .expect("a shared id should be joined, not refused");

    assert_eq!(first.id(), second.id());
    assert_eq!(first.endpoint(), second.endpoint());
    // And it lives outside the namespaced tree, so callers in different
    // namespaces find the same one.
    assert!(
        second.dir().path().starts_with(tmp.path().join("system")),
        "{:?}",
        second.dir().path()
    );

    fake.stop().await;
}

#[tokio::test]
async fn an_unknown_store_names_the_ones_that_exist() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = FakeShim::start(3).await;
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    let err = manager
        .start(start_request(&fake, "c1").store("nowhere"))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidArgument);
    assert!(err.to_string().contains("system"), "{err}");

    fake.stop().await;
}

#[tokio::test]
async fn starting_the_same_id_twice_is_refused() {
    let fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    manager.start(start_request(&fake, "c1")).await.unwrap();
    let err = manager.start(start_request(&fake, "c1")).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AlreadyExists, "{err}");

    fake.stop().await;
}

#[tokio::test]
async fn a_shim_that_groups_containers_is_joined_not_duplicated() {
    // Shims group containers themselves and signal it by reporting an address
    // that is already in use. The fake always reports the same address, so
    // this is exactly that case.
    let fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    let first = manager.start(start_request(&fake, "c1")).await.unwrap();
    let second = manager.start(start_request(&fake, "c2")).await.unwrap();

    assert_eq!(first.endpoint().address, second.endpoint().address);
    // Each id keeps its own bundle even when the process is shared: their
    // config.json files differ, and both need cleaning up separately.
    assert_ne!(first.dir().path(), second.dir().path());
    assert_eq!(manager.list().await.unwrap().len(), 2);

    fake.stop().await;
}

#[tokio::test]
async fn passes_the_flags_a_shim_expects() {
    let fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    let process = manager.start(start_request(&fake, "c1")).await.unwrap();

    let argv: Vec<String> = fake.captured("argv").lines().map(str::to_string).collect();
    let pos = |flag: &str| argv.iter().position(|a| a == flag);

    assert_eq!(argv.last().map(String::as_str), Some("start"));
    assert_eq!(argv[pos("-namespace").unwrap() + 1], "testns");
    assert_eq!(argv[pos("-id").unwrap() + 1], "c1");
    assert_eq!(argv[pos("-address").unwrap() + 1], "/run/test/ctrs.sock");
    assert_eq!(
        argv[pos("-publish-binary").unwrap() + 1],
        "/usr/local/bin/ctr-run"
    );
    // `start` conveys the bundle through the working directory, not a flag.
    assert!(pos("-bundle").is_none());

    assert_eq!(
        fake.env_value("TTRPC_ADDRESS").as_deref(),
        Some("/run/test/ctrs.sock.ttrpc")
    );
    assert_eq!(
        fake.env_value("GRPC_ADDRESS").as_deref(),
        Some("/run/test/ctrs.sock")
    );
    assert_eq!(fake.env_value("NAMESPACE").as_deref(), Some("testns"));

    // A shim resolves the bundle from its working directory.
    assert_eq!(
        std::fs::canonicalize(fake.captured("cwd").trim()).unwrap(),
        std::fs::canonicalize(process.dir().path()).unwrap()
    );

    fake.stop().await;
}

#[tokio::test]
async fn sends_bootstrap_params_matching_the_flags() {
    let fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    manager.start(start_request(&fake, "c1")).await.unwrap();

    // A shim compares these against -id and -namespace and refuses to start if
    // they disagree, treating the caller as one that predates the protocol.
    let params = containerd_process_manager::bootstrap_api::BootstrapParams::parse_from_bytes(
        &fake.captured_bytes("stdin"),
    )
    .expect("stdin must be a BootstrapParams protobuf");
    assert_eq!(params.instance_id, "c1");
    assert_eq!(params.namespace, "testns");
    assert_eq!(params.containerd_ttrpc_address, "/run/test/ctrs.sock.ttrpc");
    assert_eq!(params.containerd_grpc_address, "/run/test/ctrs.sock");

    fake.stop().await;
}

#[tokio::test]
async fn recovery_reattaches_without_respawning() {
    let fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = fake.manager_config(tmp.path(), "testns");

    let manager = ProcessManager::new(config.clone());
    let process = manager.start(start_request(&fake, "c1")).await.unwrap();
    let address = process.endpoint().address.clone();
    let bundle = process.dir().path().to_path_buf();

    // The bundle now carries everything needed to find the shim again.
    let stored = read_bootstrap(&bundle).unwrap().unwrap();
    assert_eq!(stored.address, address);
    assert_eq!(stored.version, 3);

    // A second process -- here, a second manager over the same directories --
    // joins by walking the state directory, not by being told.
    std::fs::remove_file(fake.capture.join("argv")).unwrap();
    let rejoined = ProcessManager::new(config);
    let report = rejoined.recovery().await.unwrap();
    assert_eq!(report.recovered.len(), 1, "{report:?}");
    assert!(report.cleaned.is_empty());
    assert!(report.failed.is_empty(), "{:?}", report.failed);

    let recovered = rejoined.get("c1").await.unwrap().unwrap();
    assert_eq!(recovered.endpoint().address, address);
    assert_eq!(recovered.probe().await.unwrap().pid, 4242);
    assert!(
        !fake.capture.join("argv").exists(),
        "recovery must not respawn the program"
    );

    fake.stop().await;
}

#[tokio::test]
async fn recovery_cleans_up_a_shim_that_is_gone() {
    let fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let config = fake.manager_config(tmp.path(), "testns");

    let manager = ProcessManager::new(config.clone());
    let process = manager.start(start_request(&fake, "c1")).await.unwrap();
    let bundle = process.dir().path().to_path_buf();

    // Take the shim away, the way a crash would.
    fake.stop().await;

    let rejoined = ProcessManager::new(config);
    let report = rejoined.recovery().await.unwrap();
    assert_eq!(report.cleaned, vec!["c1".to_string()], "{report:?}");
    assert!(report.recovered.is_empty());
    // A bundle left behind is a leak; the next run would try to recover it
    // again and fail the same way.
    assert!(!bundle.exists(), "the bundle should have been removed");
    assert!(rejoined.get("c1").await.unwrap().is_none());
}

#[tokio::test]
async fn shutdown_reaches_the_shim() {
    let mut fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    let process = manager.start(start_request(&fake, "c1")).await.unwrap();
    process.shutdown().await.unwrap();

    let got = tokio::time::timeout(Duration::from_secs(5), fake.shutdowns.recv())
        .await
        .expect("shutdown should arrive")
        .expect("channel open");
    assert_eq!(got, "c1");

    fake.stop().await;
}

#[tokio::test]
async fn remove_shuts_down_and_deletes_the_bundle() {
    let fake = FakeShim::start(3).await;
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    let process = manager.start(start_request(&fake, "c1")).await.unwrap();
    let bundle = process.dir().path().to_path_buf();

    manager.remove("c1").await.unwrap();
    assert!(!bundle.exists(), "remove must delete the bundle");
    assert!(manager.get("c1").await.unwrap().is_none());

    // Removing what is not there is a distinguishable failure, not a panic.
    let err = manager.remove("c1").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound, "{err}");

    fake.stop().await;
}

#[tokio::test]
async fn dispatches_a_version_2_shim_on_the_v2_service() {
    // A version-2 bootstrap must be dispatched on containerd.task.v2.Task.
    // The fake answers with a distinct pid per service, so the value proves
    // which name the request went to.
    let fake = FakeShim::start(2).await;
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new(fake.manager_config(tmp.path(), "testns"));

    let process = manager.start(start_request(&fake, "c1")).await.unwrap();

    assert_eq!(process.version(), ProtocolVersion::V2);
    assert_eq!(process.probe().await.unwrap().pid, 2222);

    fake.stop().await;
}

#[tokio::test]
async fn reports_a_failing_shim() {
    let tmp = tempfile::tempdir().unwrap();
    let fake = FakeShim::start(3).await;
    let mut config = fake.manager_config(tmp.path(), "testns");
    config.env = vec![("FAKE_SHIM_FAIL".to_string(), "runtime unavailable".into())];
    let manager = ProcessManager::new(config);

    let err = manager.start(start_request(&fake, "c1")).await.unwrap_err();

    // The shim's own diagnostic has to survive, or a misconfiguration is
    // indistinguishable from a protocol error.
    assert!(
        err.shim_message().is_some_and(|m| m.contains("runtime unavailable")),
        "stderr should be reported, got: {err:?}"
    );

    // A bundle without a shim is not useful, and leaving it behind makes the
    // next recovery walk clean up something the caller already knows failed.
    let bundle = tmp.path().join("state/testns/c1");
    assert!(!bundle.exists(), "a failed start must not leak its bundle");

    fake.stop().await;
}

#[tokio::test]
async fn reports_a_failing_shim_that_never_reads_stdin() {
    // A shim that gives up before draining stdin makes the caller's write fail
    // with EPIPE. The shim's own diagnostic is the useful one, so the broken
    // pipe must not displace it.
    //
    // Whether the write fails at all is a race unless the payload exceeds the
    // pipe buffer, so pad the options well past it to force the failure every
    // time.
    let tmp = tempfile::tempdir().unwrap();
    let fake = FakeShim::start(3).await;
    let mut config = fake.manager_config(tmp.path(), "testns");
    config.env = vec![("FAKE_SHIM_FAIL".to_string(), "no runtime here".into())];
    let manager = ProcessManager::new(config);

    let req = start_request(&fake, "c1").options(protobuf::well_known_types::any::Any {
        type_url: "type.googleapis.com/containerd.runc.v1.Options".to_string(),
        value: vec![0u8; 1024 * 1024],
        ..Default::default()
    });

    let err = manager.start(req).await.unwrap_err();
    assert!(
        err.shim_message().is_some_and(|m| m.contains("no runtime here")),
        "the shim's stderr must survive a broken pipe, got: {err:?}"
    );

    fake.stop().await;
}

#[tokio::test]
async fn reports_a_missing_shim_binary() {
    let tmp = tempfile::tempdir().unwrap();
    let manager = ProcessManager::new({
        let mut config = ManagerConfig::new("testns");
        config.stores = vec![Store::instances(
            DEFAULT_STORE,
            tmp.path().join("state"),
        )];
        config.root_dir = tmp.path().join("root");
        config
    });

    let err = manager
        .start(StartRequest::new(
            "c1",
            "io.containerd.definitely-not-installed.v1",
        ))
        .await
        .unwrap_err();

    // NotFound, not Internal: the runtime name was resolved and nothing is
    // there, which a caller can act on.
    assert_eq!(err.kind(), ErrorKind::NotFound, "{err:?}");
    assert!(
        err.to_string()
            .contains("containerd-shim-definitely-not-installed-v1"),
        "the mangled binary name is the useful part: {err}"
    );
}
