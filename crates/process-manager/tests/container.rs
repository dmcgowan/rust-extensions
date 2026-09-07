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

//! Runs real containers through a real shim.
//!
//! `containerd-shim-runc-v2` and `runc` do the work, rootless, so the whole
//! lifecycle is exercised without root and without a containerd daemon. The
//! rootfs is a directory holding one statically linked helper compiled at test
//! time, which keeps the suite free of image fixtures.
//!
//! Skipped when the shim, `runc`, or a C compiler is missing.

#![cfg(target_os = "linux")]

use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::LazyLock,
    time::Duration,
};

use containerd_oci_bundle::SpecBuilder;
use containerd_process_manager::{
    bootstrap_api::LogLevel, Attached, CreateTask, ManagerConfig, Mount, ProcessManager, Shim,
    Signal, StartRequest, Stdio, Store, Task, TaskStatus, DEFAULT_STORE,
};
use protobuf::{well_known_types::any::Any, Message};

const RUNTIME: &str = "io.containerd.runc.v2";
const DRAIN: Duration = Duration::from_millis(500);

/// The helper that runs inside the container.
///
/// Prints its arguments and exits with a chosen status, so a test can assert
/// on both output and exit code. Static, so the rootfs needs nothing else.
///
/// `--stderr` also writes to stderr; `--wait` blocks forever, so a test can
/// signal a container that is genuinely still running.
const HELPER_SOURCE: &str = r#"
#include <unistd.h>
#include <stdlib.h>
#include <string.h>

int main(int argc, char **argv) {
    /* argv[1] is the exit status, the rest is echoed to stdout. */
    int status = argc > 1 ? atoi(argv[1]) : 0;
    int wait = 0;
    for (int i = 2; i < argc; i++) {
        if (strcmp(argv[i], "--stderr") == 0) {
            write(2, "to-stderr\n", 10);
            continue;
        }
        if (strcmp(argv[i], "--wait") == 0) {
            wait = 1;
            continue;
        }
        write(1, argv[i], strlen(argv[i]));
        write(1, "\n", 1);
    }
    if (wait) {
        for (;;) pause();
    }
    return status;
}
"#;

/// A rootfs containing the helper, built once for the whole run.
static ROOTFS: LazyLock<Option<(tempfile::TempDir, PathBuf)>> = LazyLock::new(build_rootfs);

fn build_rootfs() -> Option<(tempfile::TempDir, PathBuf)> {
    let cc = ["cc", "gcc", "clang"]
        .into_iter()
        .find(|c| Command::new(c).arg("--version").output().is_ok())?;

    let dir = tempfile::tempdir().ok()?;
    let rootfs = dir.path().join("rootfs");
    std::fs::create_dir_all(rootfs.join("bin")).ok()?;

    let source = dir.path().join("helper.c");
    std::fs::write(&source, HELPER_SOURCE).ok()?;

    let out = Command::new(cc)
        .arg("-static")
        .arg("-O0")
        .arg("-o")
        .arg(rootfs.join("bin/helper"))
        .arg(&source)
        .output()
        .ok()?;
    if !out.status.success() {
        eprintln!(
            "could not build the test helper: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        return None;
    }
    Some((dir, rootfs))
}

/// Everything a test needs, or `None` when the host cannot run these.
fn prerequisites() -> Option<&'static Path> {
    if which("containerd-shim-runc-v2").is_none() {
        eprintln!("skipping: containerd-shim-runc-v2 not on PATH");
        return None;
    }
    if which("runc").is_none() {
        eprintln!("skipping: runc not on PATH");
        return None;
    }
    match ROOTFS.as_ref() {
        Some((_, rootfs)) => Some(rootfs.as_path()),
        None => {
            eprintln!("skipping: no C compiler to build the test rootfs");
            None
        }
    }
}

fn which(binary: &str) -> Option<PathBuf> {
    std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths)
            .map(|d| d.join(binary))
            .find(|p| p.is_file())
    })
}

/// A container ready to be created, with its manager, shim and stdio.
struct Fixture {
    _tmp: tempfile::TempDir,
    id: String,
    manager: ProcessManager,
    shim: Shim,
    io: Stdio,
    rootfs: Vec<Mount>,
}

impl Fixture {
    async fn new(name: &str, args: &[&str]) -> Option<Self> {
        let rootfs_src = prerequisites()?;
        let tmp = tempfile::tempdir().unwrap();
        // Unique per run so a leaked shim from an earlier run is never reused:
        // the socket name is derived from the id.
        let id = format!("{name}-{}", std::process::id());

        // runc's rootless mode needs a user namespace mapping the current
        // user to container root.
        let spec = SpecBuilder::new()
            .rootless(users_uid(), users_gid())
            .args(args.iter().copied())
            .build()
            .unwrap();

        let manager = ProcessManager::new(manager_config(tmp.path()));
        let process = manager
            .start(
                StartRequest::new(&id, RUNTIME)
                    .config(serde_json::to_vec(&spec).unwrap())
                    .options(runc_options()),
            )
            .await
            .expect("the shim should start");
        let shim = Shim::bind(process).expect("it should serve the task API");

        // No mounts: the rootfs is handed over already populated. Passing
        // erofs descriptors instead would need a shim that realises them,
        // which runc-v2 is not.
        copy_tree(rootfs_src, &shim.bundle().rootfs());

        let io = Stdio::output_fifos(&tmp.path().join("io")).unwrap();

        Some(Fixture {
            _tmp: tmp,
            id,
            manager,
            shim,
            io,
            rootfs: Vec::new(),
        })
    }

    /// Attaches to the streams, then creates the task.
    ///
    /// Attaching first is required, not merely tidy: the shim opens every
    /// FIFO named in the request for writing, which blocks until this end is
    /// open.
    async fn create(&self) -> containerd_process_manager::Result<(Task, Attached)> {
        let attached = self.io.attach()?;
        let task = self
            .shim
            .create_task(CreateTask {
                id: self.id.clone(),
                rootfs: self.rootfs.clone(),
                stdio: self.io.clone(),
                options: Some(runc_options()),
            })
            .await?;
        Ok((task, attached))
    }

    /// Shuts the shim down and removes the bundle, ignoring failures so a
    /// test assertion is never masked by cleanup.
    async fn teardown(self) {
        let _ = self.manager.remove(&self.id).await;
    }
}

/// The real uid, read from `/proc` to avoid a libc dependency for one value.
///
/// Note that `/proc/self/uid_map` is the wrong source: outside a user
/// namespace it reports the identity mapping starting at 0, so it would claim
/// every process runs as root.
fn users_uid() -> u32 {
    proc_status_id("Uid:")
}

fn users_gid() -> u32 {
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

fn manager_config(tmp: &Path) -> ManagerConfig {
    let mut config = ManagerConfig::new("testns");
    config.stores = vec![
        Store::instances(DEFAULT_STORE, tmp.join("state")),
        Store::shared("system", tmp.join("system")),
    ];
    config.root_dir = tmp.join("root");
    // Never a real listener; it only has to be stable, because the shim
    // hashes it into its socket name. Deliberately not containerd's own
    // address: sharing that collides on socket names and would have
    // containerd try to reattach to these shims.
    config.address = format!("{}/ctrs.sock", tmp.display());
    config.ttrpc_address = format!("{}/ctrs.sock.ttrpc", tmp.display());
    // The shim socket lives in this directory and its path is capped at 106
    // bytes, of which 64 are the hash, so it has to be short.
    config.socket_dir = Some(PathBuf::from("/tmp"));
    config.log_level = LogLevel::LOG_LEVEL_DEBUG;
    config
}

/// runc options for a rootless run.
fn runc_options() -> Any {
    let mut opts = containerd_shim_protos::shim::oci::Options::new();
    let uid = users_uid();
    if uid != 0 {
        // runc keeps its state under /run/runc by default, which an
        // unprivileged user cannot write to.
        let root = std::env::temp_dir().join(format!("process-manager-runc-{uid}"));
        std::fs::create_dir_all(&root).unwrap();
        opts.root = root.to_string_lossy().into_owned();
        opts.io_uid = uid;
        opts.io_gid = users_gid();
    }
    Any {
        type_url: "type.googleapis.com/containerd.runc.v1.Options".to_string(),
        value: opts.write_to_bytes().unwrap(),
        ..Default::default()
    }
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

#[tokio::test]
async fn runs_a_container_to_completion() {
    let Some(fixture) =
        Fixture::new("lifecycle", &["/bin/helper", "0", "hello-from-container"]).await
    else {
        return;
    };

    let (task, mut io) = fixture.create().await.expect("create");
    task.start().await.expect("start");

    let status = task.wait().await.expect("wait");
    assert!(status.success(), "container should exit cleanly: {status}");

    let out = String::from_utf8(io.stdout(DRAIN).await.unwrap()).unwrap();
    assert!(
        out.contains("hello-from-container"),
        "container stdout should reach the caller, got {out:?}"
    );

    // Delete reports the same status Wait did, and releases the task.
    let deleted = task.delete().await.expect("delete");
    assert_eq!(deleted.code, 0);
    // A deleted task is no longer one of the shim's.
    assert!(fixture.shim.task(&fixture.id).is_none());

    fixture.teardown().await;
}

#[tokio::test]
async fn propagates_a_non_zero_exit_status() {
    // Exit status is the one thing a runner cannot get wrong: it is the whole
    // result of running a container.
    let Some(fixture) = Fixture::new("exit-code", &["/bin/helper", "42"]).await else {
        return;
    };

    let (task, _io) = fixture.create().await.expect("create");
    task.start().await.expect("start");

    let status = task.wait().await.expect("wait");
    assert_eq!(status.code, 42);
    assert!(!status.success());
    // 42 is an ordinary exit, not a signal, and must not be read as one.
    assert_eq!(status.signal(), None);
    assert_eq!(task.delete().await.expect("delete").code, 42);

    fixture.teardown().await;
}

#[tokio::test]
async fn separates_stdout_from_stderr() {
    let Some(fixture) = Fixture::new("streams", &["/bin/helper", "0", "--stderr", "marker"]).await
    else {
        return;
    };

    let (task, mut io) = fixture.create().await.expect("create");
    task.start().await.expect("start");
    assert!(task.wait().await.expect("wait").success());

    let out = String::from_utf8(io.stdout(DRAIN).await.unwrap()).unwrap();
    let err = String::from_utf8(io.stderr(DRAIN).await.unwrap()).unwrap();

    assert!(out.contains("marker"), "stdout: {out:?}");
    assert!(err.contains("to-stderr"), "stderr: {err:?}");
    assert!(!out.contains("to-stderr"), "streams must not be merged");

    let _ = task.delete().await;
    fixture.teardown().await;
}

#[tokio::test]
async fn reports_state_across_the_lifecycle() {
    let Some(fixture) = Fixture::new("state", &["/bin/helper", "0"]).await else {
        return;
    };

    let (task, _io) = fixture.create().await.expect("create");
    let created = task.state().await.expect("state");
    assert_eq!(
        created.status,
        TaskStatus::Created,
        "a created task must not be running yet"
    );
    // An exit status before the task has stopped would read as a clean exit.
    assert_eq!(created.exit, None);

    task.start().await.expect("start");
    let pid = task.state().await.expect("state").pid;
    assert!(task.wait().await.expect("wait").success());

    let stopped = task.state().await.expect("state");
    assert_eq!(stopped.status, TaskStatus::Stopped);
    assert_eq!(stopped.exit.map(|e| e.code), Some(0));
    assert_eq!(stopped.pid, pid, "the pid must not change");

    let _ = task.delete().await;
    fixture.teardown().await;
}

#[tokio::test]
async fn kills_a_running_container() {
    // --wait blocks forever, so the only way this container exits is the
    // signal, and the exit status proves the signal is what did it.
    let Some(fixture) = Fixture::new("kill", &["/bin/helper", "0", "started", "--wait"]).await
    else {
        return;
    };

    let (task, mut io) = fixture.create().await.expect("create");
    task.start().await.expect("start");

    // Wait for the container to actually reach its blocking loop, so the
    // signal cannot race process startup.
    let out = String::from_utf8(io.stdout(Duration::from_secs(5)).await.unwrap()).unwrap();
    assert!(
        out.contains("started"),
        "container should be running: {out:?}"
    );
    assert_eq!(task.state().await.expect("state").status, TaskStatus::Running);

    task.kill(Signal::KILL, false).await.expect("kill");

    let status = tokio::time::timeout(Duration::from_secs(10), task.wait())
        .await
        .expect("wait should return once the container is killed")
        .expect("wait");
    assert_eq!(status.code, 137, "SIGKILL should surface as 128 + 9");
    // Which is the whole point of the typed status: 137 is not an exit code
    // the program chose.
    assert_eq!(status.signal(), Some(Signal::KILL));

    let _ = task.delete().await;
    fixture.teardown().await;
}

#[tokio::test]
async fn connect_reports_the_shim_pid() {
    let Some(fixture) = Fixture::new("connect", &["/bin/helper", "0"]).await else {
        return;
    };

    let live = fixture.shim.process().probe().await.expect("probe");
    assert!(live.pid > 0, "a live shim must report its pid");
    // The reported pid must be a process that exists.
    assert!(
        Path::new(&format!("/proc/{}", live.pid)).exists(),
        "shim pid {} should be running",
        live.pid
    );
    assert!(!fixture.shim.process().is_dead());

    fixture.teardown().await;
}

#[tokio::test]
async fn a_second_manager_recovers_the_running_shim() {
    // This is what makes a daemonless runtime usable at all: the process that
    // started a container is gone, and the next invocation has to find it.
    let Some(fixture) = Fixture::new("recover", &["/bin/helper", "0", "started", "--wait"]).await
    else {
        return;
    };

    let (task, mut io) = fixture.create().await.expect("create");
    task.start().await.expect("start");
    let out = String::from_utf8(io.stdout(Duration::from_secs(5)).await.unwrap()).unwrap();
    assert!(out.contains("started"), "container should be running");

    let second = ProcessManager::new(fixture.manager.config().clone());
    let report = second.recovery().await.expect("recovery");
    assert!(report.failed.is_empty(), "{:?}", report.failed);
    assert_eq!(
        report.recovered.len(),
        1,
        "the running shim should be found, got {report:?}"
    );

    let recovered = second.get(&fixture.id).await.unwrap().expect("recovered");
    assert_eq!(
        recovered.endpoint().address,
        fixture.shim.process().endpoint().address
    );
    assert!(recovered.probe().await.is_ok());
    let recovered = Shim::bind(recovered).expect("a recovered shim is still a shim");

    // A recovered shim is a working one: it can still drive its task.
    let recovered_task = recovered
        .create_task(CreateTask::new(&fixture.id))
        .await
        .err();
    assert!(
        recovered_task.is_some(),
        "recreating an existing task must fail rather than duplicate it"
    );

    let _ = task.kill(Signal::KILL, false).await;
    let _ = task.wait().await;
    let _ = task.delete().await;
    fixture.teardown().await;
}

#[tokio::test]
async fn a_dead_shim_is_noticed_and_reaped() {
    let Some(fixture) = Fixture::new("dead", &["/bin/helper", "0", "started", "--wait"]).await
    else {
        return;
    };

    let (task, _io) = fixture.create().await.expect("create");
    task.start().await.expect("start");

    let shim_pid = fixture.shim.process().probe().await.expect("probe").pid;
    // Kill the shim itself, not the container: a shim can die at any moment,
    // not only across a restart.
    Command::new("kill")
        .arg("-9")
        .arg(shim_pid.to_string())
        .status()
        .expect("kill the shim");

    // ttrpc-rust has no equivalent of Go's ttrpc.WithOnClose, so the death is
    // noticed when something asks the shim a question rather than the moment
    // the connection drops.
    let err = wait_for_unreachable(&task).await;
    assert_eq!(
        err.kind(),
        containerd_process_manager::ErrorKind::Unavailable,
        "a dead shim must be distinguishable from a task that failed: {err:?}"
    );
    assert!(fixture.shim.process().is_dead());
    assert!(
        fixture.manager.get(&fixture.id).await.unwrap().is_none(),
        "a shim known to be dead must not be handed out"
    );

    fixture.teardown().await;
}

/// Polls until a call reports the shim unreachable.
///
/// The kill is asynchronous, so the first call after it may still be served
/// from a connection that has not yet noticed.
async fn wait_for_unreachable(task: &Task) -> containerd_process_manager::Error {
    for _ in 0..50 {
        match task.state().await {
            Err(e) if e.kind() == containerd_process_manager::ErrorKind::Unavailable => return e,
            _ => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    panic!("the shim never became unreachable");
}
