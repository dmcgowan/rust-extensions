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

//! Running something, and reporting what happened to it.
//!
//! These need a low-level runtime and a rootfs, and are skipped without them.

use std::time::Duration;

use containerd_process_manager::{ErrorKind, Signal, TaskStatus};

use crate::{
    ensure,
    env::{DRAIN, HELPER_ARGS},
    rootfs::HELPER_PATH,
    Check, Env,
};

/// The whole point: it runs, it finishes, and the caller is told.
pub(crate) async fn runs_to_completion(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let shim = env
        .start(&manager, env.id(), &[HELPER_PATH, "0", "hello"])
        .await?;
    let (task, _io) = env.create(&shim, env.id()).await?;

    task.start()
        .await
        .map_err(|e| format!("start failed: {e}"))?;
    let status = task.wait().await.map_err(|e| format!("wait failed: {e}"))?;

    ensure(
        status.success(),
        format!("a container that exits 0 was reported as {status}"),
    )?;
    Ok(())
}

/// Exit status is the entire result of running a container, and the one
/// thing a runtime cannot be approximately right about.
pub(crate) async fn reports_the_exit_status(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let shim = env.start(&manager, env.id(), &[HELPER_PATH, "42"]).await?;
    let (task, _io) = env.create(&shim, env.id()).await?;

    task.start()
        .await
        .map_err(|e| format!("start failed: {e}"))?;
    let status = task.wait().await.map_err(|e| format!("wait failed: {e}"))?;

    ensure(
        status.code == 42,
        format!("expected exit 42, the shim reported {}", status.code),
    )?;
    // 42 is an ordinary exit, not a signal, and reading it as one would turn
    // a failed program into a killed one.
    ensure(!status.success(), "a non-zero exit was reported as success")?;
    Ok(())
}

/// Output reaches the caller, on the right stream.
pub(crate) async fn separates_stdout_from_stderr(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let shim = env
        .start(
            &manager,
            env.id(),
            &[HELPER_PATH, "0", "on-stdout", "--stderr"],
        )
        .await?;
    let (task, mut io) = env.create(&shim, env.id()).await?;

    task.start()
        .await
        .map_err(|e| format!("start failed: {e}"))?;
    task.wait().await.map_err(|e| format!("wait failed: {e}"))?;

    let out = read(io.stdout(DRAIN).await)?;
    let err = read(io.stderr(DRAIN).await)?;

    ensure(
        out.contains("on-stdout"),
        format!("what the container wrote to stdout did not arrive, got {out:?}"),
    )?;
    ensure(
        err.contains("to-stderr"),
        format!("what the container wrote to stderr did not arrive, got {err:?}"),
    )?;
    ensure(
        !out.contains("to-stderr"),
        "stderr was merged into stdout, so a caller cannot tell them apart",
    )?;
    Ok(())
}

/// State is reported, and moves in the right direction.
pub(crate) async fn reports_state_across_the_lifecycle(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let shim = env
        .start(&manager, env.id(), &[HELPER_PATH, "0", "--wait"])
        .await?;
    let (task, _io) = env.create(&shim, env.id()).await?;

    let created = task
        .state()
        .await
        .map_err(|e| format!("state before start failed: {e}"))?;
    ensure(
        created.status == TaskStatus::Created,
        format!("before start the task reported {:?}", created.status),
    )?;

    task.start()
        .await
        .map_err(|e| format!("start failed: {e}"))?;
    let running = task
        .state()
        .await
        .map_err(|e| format!("state after start failed: {e}"))?;
    ensure(
        running.status == TaskStatus::Running,
        format!("after start the task reported {:?}", running.status),
    )?;
    ensure(running.pid != 0, "a running task reported pid 0")?;

    task.kill(Signal::KILL, false)
        .await
        .map_err(|e| format!("kill failed: {e}"))?;
    task.wait().await.map_err(|e| format!("wait failed: {e}"))?;

    let stopped = task
        .state()
        .await
        .map_err(|e| format!("state after exit failed: {e}"))?;
    ensure(
        stopped.status == TaskStatus::Stopped,
        format!("after exiting the task reported {:?}", stopped.status),
    )?;
    Ok(())
}

/// A signal reaches the container, and the death is reported as one.
pub(crate) async fn kill_stops_a_running_task(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let shim = env
        .start(&manager, env.id(), &[HELPER_PATH, "0", "--wait"])
        .await?;
    let (task, _io) = env.create(&shim, env.id()).await?;

    task.start()
        .await
        .map_err(|e| format!("start failed: {e}"))?;
    // Confirm it is genuinely running before signalling it, or a shim that
    // never started anything would pass by reporting the exit of nothing.
    // Asked of `state` rather than read from stdout: draining a stream means
    // waiting out the idle timeout, and this needs an answer, not a pause.
    let running = await_running(&task).await?;
    ensure(
        running,
        "the container was not running a second after start",
    )?;

    task.kill(Signal::KILL, false)
        .await
        .map_err(|e| format!("kill failed: {e}"))?;
    let status = task
        .wait()
        .await
        .map_err(|e| format!("wait after kill failed: {e}"))?;

    // 128 + SIGKILL, the convention a shell reports and callers rely on.
    ensure(
        status.code == 137,
        format!("a SIGKILLed container was reported as exit {}", status.code),
    )?;
    Ok(())
}

/// Delete reports the same status wait did, and releases the task.
pub(crate) async fn delete_reports_the_status(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let shim = env.start(&manager, env.id(), &[HELPER_PATH, "7"]).await?;
    let (task, _io) = env.create(&shim, env.id()).await?;

    task.start()
        .await
        .map_err(|e| format!("start failed: {e}"))?;
    let waited = task.wait().await.map_err(|e| format!("wait failed: {e}"))?;
    let deleted = task
        .delete()
        .await
        .map_err(|e| format!("delete failed: {e}"))?;

    ensure(
        deleted.code == waited.code,
        format!(
            "delete reported exit {} where wait reported {}",
            deleted.code, waited.code
        ),
    )?;
    ensure(
        shim.task(env.id()).is_none(),
        "the task is still one of the shim's after being deleted",
    )?;
    Ok(())
}

/// Asking about something that is not there says so.
///
/// The distinction that matters is `NotFound` against anything else: a caller
/// retries an unreachable shim and does not retry a missing task, so
/// conflating them turns a typo into a hang.
pub(crate) async fn unknown_task_is_not_found(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let shim = env.start(&manager, env.id(), HELPER_ARGS).await?;

    match shim.attach_task("no-such-task").await {
        Ok(None) => {}
        Ok(Some(_)) => return Err("the shim claimed to have a task nobody created".to_string()),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => {
            return Err(format!(
                "asking for an unknown task reported {:?} rather than NotFound: {e}",
                e.kind()
            ));
        }
    }
    Ok(())
}

/// Waits briefly for a task to reach `Running`.
///
/// `start` returns once the runtime has been told to start, which is not the
/// same instant the process is up.
async fn await_running(task: &containerd_process_manager::Task) -> Check<bool> {
    for _ in 0..20 {
        let state = task
            .state()
            .await
            .map_err(|e| format!("state failed: {e}"))?;
        if state.status == TaskStatus::Running {
            return Ok(true);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(false)
}

fn read(r: containerd_process_manager::Result<Vec<u8>>) -> Check<String> {
    let bytes = r.map_err(|e| format!("could not read the container's output: {e}"))?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}
