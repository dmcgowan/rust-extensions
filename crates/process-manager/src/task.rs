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

//! A task client that speaks whichever service version a shim reported.

use containerd_shim_protos::{api_v3, protobuf::Message, shim_async, shim_v3_async};
use ttrpc::{asynchronous::Client, context::Context};

use crate::error::Result;

/// The ttrpc metadata key carrying the namespace.
pub(crate) const NAMESPACE_HEADER: &str = "containerd-namespace-ttrpc";

/// A client for the shim's task service.
///
/// Requests and responses are always the `containerd.task.v3` types. When the
/// shim reported bootstrap version 2, messages are re-encoded on the way in and
/// out: the v2 and v3 definitions are wire-identical, so this is a no-op beyond
/// the round trip through bytes.
#[derive(Clone)]
pub enum TaskClient {
    V2(shim_async::TaskClient),
    V3(shim_v3_async::TaskClient),
}

impl std::fmt::Debug for TaskClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            TaskClient::V2(_) => "TaskClient(containerd.task.v2.Task)",
            TaskClient::V3(_) => "TaskClient(containerd.task.v3.Task)",
        })
    }
}

impl TaskClient {
    /// Builds a client for the given bootstrap version.
    ///
    /// Any version below 3 is treated as v2, which is what the legacy
    /// bare-address startup protocol implies.
    pub fn new(client: Client, version: i32) -> Self {
        if version >= 3 {
            TaskClient::V3(shim_v3_async::TaskClient::new(client))
        } else {
            TaskClient::V2(shim_async::TaskClient::new(client))
        }
    }

    /// Reports the shim's pid, and the task's pid once one exists.
    ///
    /// Also the cheapest way to verify a shim is alive and reachable.
    pub async fn connect(
        &self,
        ctx: Context,
        req: &api_v3::ConnectRequest,
    ) -> Result<api_v3::ConnectResponse> {
        Ok(match self {
            TaskClient::V3(c) => c.connect(ctx, req).await?,
            TaskClient::V2(c) => reencode(&c.connect(ctx, &reencode(req)?).await?)?,
        })
    }

    /// Asks the shim to exit.
    ///
    /// A shim ignores this while it still owns containers, so it is safe to
    /// call unconditionally during teardown.
    pub async fn shutdown(&self, ctx: Context, req: &api_v3::ShutdownRequest) -> Result<()> {
        match self {
            TaskClient::V3(c) => c.shutdown(ctx, req).await?,
            TaskClient::V2(c) => c.shutdown(ctx, &reencode(req)?).await?,
        };
        Ok(())
    }

    /// Creates the task: sets up its rootfs and stdio, without starting it.
    pub async fn create(
        &self,
        ctx: Context,
        req: &api_v3::CreateTaskRequest,
    ) -> Result<api_v3::CreateTaskResponse> {
        Ok(match self {
            TaskClient::V3(c) => c.create(ctx, req).await?,
            TaskClient::V2(c) => reencode(&c.create(ctx, &reencode(req)?).await?)?,
        })
    }

    /// Starts a created task, or an exec within it.
    pub async fn start(
        &self,
        ctx: Context,
        req: &api_v3::StartRequest,
    ) -> Result<api_v3::StartResponse> {
        Ok(match self {
            TaskClient::V3(c) => c.start(ctx, req).await?,
            TaskClient::V2(c) => reencode(&c.start(ctx, &reencode(req)?).await?)?,
        })
    }

    /// Blocks until the task exits, returning its status.
    ///
    /// This is the exit notification: there is no need to subscribe to events
    /// to learn that a container finished.
    pub async fn wait(
        &self,
        ctx: Context,
        req: &api_v3::WaitRequest,
    ) -> Result<api_v3::WaitResponse> {
        Ok(match self {
            TaskClient::V3(c) => c.wait(ctx, req).await?,
            TaskClient::V2(c) => reencode(&c.wait(ctx, &reencode(req)?).await?)?,
        })
    }

    /// Reports a task's or exec's current state.
    pub async fn state(
        &self,
        ctx: Context,
        req: &api_v3::StateRequest,
    ) -> Result<api_v3::StateResponse> {
        Ok(match self {
            TaskClient::V3(c) => c.state(ctx, req).await?,
            TaskClient::V2(c) => reencode(&c.state(ctx, &reencode(req)?).await?)?,
        })
    }

    /// Sends a signal.
    pub async fn kill(&self, ctx: Context, req: &api_v3::KillRequest) -> Result<()> {
        match self {
            TaskClient::V3(c) => c.kill(ctx, req).await?,
            TaskClient::V2(c) => c.kill(ctx, &reencode(req)?).await?,
        };
        Ok(())
    }

    /// Deletes the task, releasing its resources, and reports its exit status.
    pub async fn delete(
        &self,
        ctx: Context,
        req: &api_v3::DeleteRequest,
    ) -> Result<api_v3::DeleteResponse> {
        Ok(match self {
            TaskClient::V3(c) => c.delete(ctx, req).await?,
            TaskClient::V2(c) => reencode(&c.delete(ctx, &reencode(req)?).await?)?,
        })
    }

    /// Closes a stream, which is the only way to deliver EOF on stdin.
    pub async fn close_io(&self, ctx: Context, req: &api_v3::CloseIORequest) -> Result<()> {
        match self {
            TaskClient::V3(c) => c.close_io(ctx, req).await?,
            TaskClient::V2(c) => c.close_io(ctx, &reencode(req)?).await?,
        };
        Ok(())
    }

    /// Resizes the pty of a task or exec.
    pub async fn resize_pty(&self, ctx: Context, req: &api_v3::ResizePtyRequest) -> Result<()> {
        match self {
            TaskClient::V3(c) => c.resize_pty(ctx, req).await?,
            TaskClient::V2(c) => c.resize_pty(ctx, &reencode(req)?).await?,
        };
        Ok(())
    }
}

/// Converts between the v2 and v3 message types.
///
/// The two proto files differ only in their package declaration, so the
/// encodings are identical and this cannot lose information. Verified by
/// `task_v2_and_v3_are_wire_identical` in `containerd-shim-protos`.
fn reencode<A: Message, B: Message>(a: &A) -> Result<B> {
    Ok(B::parse_from_bytes(&a.write_to_bytes()?)?)
}

/// Builds a request context carrying the namespace and a timeout.
pub(crate) fn context(namespace: &str, timeout: std::time::Duration) -> Context {
    let mut ctx =
        ttrpc::context::with_timeout(i64::try_from(timeout.as_nanos()).unwrap_or(i64::MAX));
    ctx.add(NAMESPACE_HEADER.to_string(), namespace.to_string());
    ctx
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reencode_preserves_messages() {
        let mut v3 = api_v3::ShutdownRequest::new();
        v3.id = "abc".into();
        v3.now = true;

        let v2: containerd_shim_protos::api::ShutdownRequest = reencode(&v3).unwrap();
        assert_eq!(v2.id, "abc");
        assert!(v2.now);

        let back: api_v3::ShutdownRequest = reencode(&v2).unwrap();
        assert_eq!(back, v3);
    }

    #[test]
    fn context_carries_namespace() {
        let ctx = context("default", std::time::Duration::from_secs(5));
        assert_eq!(
            ctx.metadata.get(NAMESPACE_HEADER).map(Vec::as_slice),
            Some(["default".to_string()].as_slice())
        );
        assert_eq!(ctx.timeout_nano, 5_000_000_000);
    }
}
