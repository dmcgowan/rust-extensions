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

//! Serving the v3 task service from a v2 implementation.
//!
//! `containerd.task.v2.Task` and `containerd.task.v3.Task` differ only in
//! their proto package, and therefore in the ttrpc service name. The messages
//! are byte-identical, which `task_v2_and_v3_are_wire_identical` in
//! `containerd-shim-protos` verifies.
//!
//! A shim that reports bootstrap version 3 is dispatched on the v3 name, so it
//! has to answer there. Rather than making every shim implement the trait
//! twice, this adapts one implementation to both. The failure it prevents is
//! not subtle but is easy to arrive at: the shim starts, binds its socket,
//! reports version 3, and then answers every call with "service does not
//! exist".

use std::sync::Arc;

use async_trait::async_trait;
use containerd_shim_protos::{
    api_v3,
    protobuf::Message,
    shim_async::Task as TaskV2,
    shim_v3_async::{create_task as create_task_v3, Task as TaskV3},
    ttrpc::{self, r#async::TtrpcContext},
};

/// Wraps a v2 task service so it can also be served under the v3 name.
pub(crate) struct TaskV3Adapter(Arc<dyn TaskV2 + Send + Sync>);

/// Builds the v3 service from a v2 implementation.
pub(crate) fn create_task_service_v3(
    task: Arc<dyn TaskV2 + Send + Sync>,
) -> std::collections::HashMap<String, ttrpc::asynchronous::Service> {
    create_task_v3(Arc::new(TaskV3Adapter(task)))
}

/// Re-encodes a message between the two identical definitions.
///
/// Cannot lose information: the encodings are the same bytes. A failure here
/// would mean the two definitions had diverged, which is worth surfacing as an
/// error rather than papering over.
fn convert<A: Message, B: Message>(a: A) -> ttrpc::Result<B> {
    let bytes = a
        .write_to_bytes()
        .map_err(|e| ttrpc::Error::Others(format!("encoding a task message: {e}")))?;
    B::parse_from_bytes(&bytes)
        .map_err(|e| ttrpc::Error::Others(format!("decoding a task message: {e}")))
}

/// Generates the whole forwarding impl.
///
/// The impl block is produced as one unit because `#[async_trait]` is an
/// attribute macro: it runs before `macro_rules!` expands, so an attribute
/// written outside a per-method macro would never see the methods it is meant
/// to transform.
macro_rules! forward_task_v3 {
    ($( $name:ident($req:ident) -> $res:ident ),* $(,)?) => {
        #[async_trait]
        impl TaskV3 for TaskV3Adapter {
            $(
                async fn $name(
                    &self,
                    ctx: &TtrpcContext,
                    req: api_v3::$req,
                ) -> ttrpc::Result<api_v3::$res> {
                    let response = self.0.$name(ctx, convert(req)?).await?;
                    convert(response)
                }
            )*
        }
    };
}

forward_task_v3! {
    state(StateRequest) -> StateResponse,
    create(CreateTaskRequest) -> CreateTaskResponse,
    start(StartRequest) -> StartResponse,
    delete(DeleteRequest) -> DeleteResponse,
    pids(PidsRequest) -> PidsResponse,
    pause(PauseRequest) -> Empty,
    resume(ResumeRequest) -> Empty,
    checkpoint(CheckpointTaskRequest) -> Empty,
    kill(KillRequest) -> Empty,
    exec(ExecProcessRequest) -> Empty,
    resize_pty(ResizePtyRequest) -> Empty,
    close_io(CloseIORequest) -> Empty,
    update(UpdateTaskRequest) -> Empty,
    wait(WaitRequest) -> WaitResponse,
    stats(StatsRequest) -> StatsResponse,
    connect(ConnectRequest) -> ConnectResponse,
    shutdown(ShutdownRequest) -> Empty,
}

#[cfg(test)]
mod tests {
    use super::*;
    use containerd_shim_protos::api;

    #[test]
    fn conversion_preserves_every_field() {
        let mut v3 = api_v3::CreateTaskRequest::new();
        v3.id = "c1".into();
        v3.bundle = "/run/b".into();
        v3.terminal = true;
        v3.stdout = "/run/b/stdout".into();

        let v2: api::CreateTaskRequest = convert(v3.clone()).unwrap();
        assert_eq!(v2.id, "c1");
        assert_eq!(v2.bundle, "/run/b");
        assert!(v2.terminal);
        assert_eq!(v2.stdout, "/run/b/stdout");

        // And back, unchanged.
        let back: api_v3::CreateTaskRequest = convert(v2).unwrap();
        assert_eq!(back, v3);
    }

    #[test]
    fn the_adapter_serves_the_v3_service_name() {
        struct Nothing;
        #[async_trait]
        impl TaskV2 for Nothing {}

        let services = create_task_service_v3(Arc::new(Nothing));
        assert!(
            services.contains_key("containerd.task.v3.Task"),
            "expected the v3 service name, got {:?}",
            services.keys().collect::<Vec<_>>()
        );
    }
}
