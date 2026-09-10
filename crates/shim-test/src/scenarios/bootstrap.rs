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

//! The handshake, and being findable afterwards.
//!
//! These need only the shim binary. Nothing here runs a container, so a host
//! without a low-level runtime still gets a useful answer.

use containerd_process_manager::{ProcessManager, Shim};

use crate::{
    ensure,
    env::{alive, HELPER_ARGS},
    Check, Env,
};

/// The reply has to name somewhere to connect.
pub(crate) async fn reports_an_address(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let process = env.start_process(&manager, env.id(), HELPER_ARGS).await?;

    let endpoint = process.endpoint();
    ensure(
        !endpoint.address.is_empty(),
        "the bootstrap reply carried no address, so there is nothing to connect to",
    )?;
    Ok(())
}

/// And to say what is spoken there.
///
/// A shim that leaves this empty is relying on the caller assuming ttrpc.
/// containerd does assume it, which is exactly why an independent client has
/// to check: the assumption is invisible until something speaks gRPC.
pub(crate) async fn reports_a_protocol(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let process = env.start_process(&manager, env.id(), HELPER_ARGS).await?;

    let endpoint = process.endpoint();
    ensure(
        !endpoint.protocol.is_empty(),
        "the bootstrap reply named no protocol",
    )?;
    ensure(
        endpoint.protocol == "ttrpc" || endpoint.protocol == "grpc",
        format!(
            "unknown protocol {:?}: a caller cannot dial what it cannot name",
            endpoint.protocol
        ),
    )?;
    Ok(())
}

/// A shim that hosts containers serves the task API.
pub(crate) async fn serves_the_task_api(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let process = env.start_process(&manager, env.id(), HELPER_ARGS).await?;

    ensure(
        process.serves_tasks(),
        "the shim does not report a task service, so nothing can create a container on it",
    )?;
    Shim::bind(process).map_err(|e| format!("binding the task API failed: {e}"))?;
    Ok(())
}

/// Liveness has to be answerable.
pub(crate) async fn reports_a_live_pid(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let process = env.start_process(&manager, env.id(), HELPER_ARGS).await?;

    let liveness = process
        .probe()
        .await
        .map_err(|e| format!("the shim did not answer a liveness probe: {e}"))?;
    ensure(
        liveness.pid != 0,
        "the shim reported pid 0, so a caller cannot tell whether it is alive",
    )?;
    ensure(
        alive(liveness.pid),
        format!(
            "the shim reported pid {}, which does not exist",
            liveness.pid
        ),
    )?;
    Ok(())
}

/// Started once, found again by id.
pub(crate) async fn is_found_again_by_id(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let process = env.start_process(&manager, env.id(), HELPER_ARGS).await?;
    let address = process.endpoint().address;

    let found = manager
        .get(env.id())
        .await
        .map_err(|e| format!("get failed: {e}"))?
        .ok_or("the manager did not know the shim it had just started")?;
    ensure(
        found.endpoint().address == address,
        format!(
            "get returned a different address: started {address:?}, found {:?}",
            found.endpoint().address
        ),
    )?;

    let listed = manager
        .list()
        .await
        .map_err(|e| format!("list failed: {e}"))?;
    ensure(
        listed.iter().any(|p| p.id() == env.id()),
        "the shim was not in the list",
    )?;
    Ok(())
}

/// The daemonless requirement: the process that started it is gone, and the
/// next one has to find it.
///
/// This is the scenario that separates a shim from a child process. A shim
/// writes enough into its directory to be reattached to by something that
/// never spawned it, and if it does not, a daemonless caller cannot exist.
pub(crate) async fn survives_a_manager_restart(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let process = env.start_process(&manager, env.id(), HELPER_ARGS).await?;
    let address = process.endpoint().address;

    // A second manager over the same directories, as the next invocation of
    // a daemonless caller would be.
    let restarted = ProcessManager::new(manager.config().clone());
    let recovery = restarted
        .recovery()
        .await
        .map_err(|e| format!("recovery failed: {e}"))?;
    ensure(
        recovery.failed.is_empty(),
        format!("recovery reported failures: {:?}", recovery.failed),
    )?;

    let recovered = restarted
        .get(env.id())
        .await
        .map_err(|e| format!("get after recovery failed: {e}"))?
        .ok_or("a running shim was not recovered, so a later invocation cannot reach it")?;
    ensure(
        recovered.endpoint().address == address,
        "the recovered shim reported a different address",
    )?;
    recovered
        .probe()
        .await
        .map_err(|e| format!("the recovered shim did not answer: {e}"))?;

    Ok(())
}

/// An idle shim exits when asked, and really exits.
pub(crate) async fn shuts_down_when_idle(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let process = env.start_process(&manager, env.id(), HELPER_ARGS).await?;
    let pid = process
        .probe()
        .await
        .map_err(|e| format!("liveness probe failed: {e}"))?
        .pid;

    process
        .shutdown()
        .await
        .map_err(|e| format!("shutdown was refused by an idle shim: {e}"))?;

    ensure(
        gone(pid).await,
        format!("the shim (pid {pid}) was still running a second after shutdown"),
    )?;
    let _ = manager.remove(env.id()).await;
    Ok(())
}

/// Removing it leaves nothing behind.
pub(crate) async fn remove_cleans_up_the_directory(env: std::sync::Arc<Env>) -> Check {
    let manager = env.manager();
    let shim = env.start(&manager, env.id(), HELPER_ARGS).await?;
    let dir = shim.bundle().path().to_path_buf();
    ensure(dir.exists(), "the shim's directory was never created")?;

    manager
        .remove(env.id())
        .await
        .map_err(|e| format!("remove failed: {e}"))?;

    ensure(
        !dir.exists(),
        format!("{} was left behind after remove", dir.display()),
    )?;
    ensure(
        manager.get(env.id()).await.ok().flatten().is_none(),
        "the manager still knows a removed shim",
    )
}

/// Waits briefly for a process to disappear.
///
/// Shutdown is asynchronous -- the shim answers and then exits -- so checking
/// immediately would report a failure that is only a race.
async fn gone(pid: u32) -> bool {
    for _ in 0..20 {
        if !alive(pid) {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    false
}
