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

//! The content and Admin services over TTRPC.
//!
//! TTRPC is containerd's protocol for RPC over unix sockets, without HTTP/2.
//! containerd's content proxy accepts a TTRPC client, so a process can serve
//! a store to containerd on one end of a socket pair.
//!
//! The services translate to the GRPC services' messages and call them, so
//! both protocols behave identically. Write and read data, the only large
//! fields, are moved between the two without copying; other messages are
//! re-encoded, as both are the same protobuf messages.

use std::{
    collections::HashMap,
    sync::{Arc, Weak},
};

use futures::StreamExt;
use tonic::Request;

use crate::{
    admin::{AdminService, Host},
    api::{admin::v1 as grpc_admin, content::v1 as grpc},
    store::HolderId,
    ContentStore, Wrapper,
};

/// Generated TTRPC bindings.
#[allow(warnings, clippy::all, missing_docs)]
pub mod api {
    /// `google.protobuf.Empty`, as the generated services name it.
    pub mod empty {
        pub use protobuf::well_known_types::empty::*;
    }
    pub mod content {
        include!(concat!(env!("OUT_DIR"), "/ttrpc/content.rs"));
    }
    pub mod content_ttrpc {
        include!(concat!(env!("OUT_DIR"), "/ttrpc/content_ttrpc.rs"));
    }
    pub mod admin {
        include!(concat!(env!("OUT_DIR"), "/ttrpc/admin.rs"));
    }
    pub mod admin_ttrpc {
        include!(concat!(env!("OUT_DIR"), "/ttrpc/admin_ttrpc.rs"));
    }
}

use api::{admin as pb_admin, admin_ttrpc, content as pb, content_ttrpc, empty::Empty};

type TtrpcResult<T> = ::ttrpc::Result<T>;

/// Converts a GRPC status to a TTRPC error with the same code.
fn to_ttrpc(status: tonic::Status) -> ::ttrpc::Error {
    let code = <::ttrpc::Code as protobuf::Enum>::from_i32(status.code() as i32)
        .unwrap_or(::ttrpc::Code::UNKNOWN);
    ::ttrpc::Error::RpcStatus(::ttrpc::get_status(code, status.message()))
}

fn rpc_error(code: ::ttrpc::Code, msg: String) -> ::ttrpc::Error {
    ::ttrpc::Error::RpcStatus(::ttrpc::get_status(code, msg))
}

/// Re-encodes a message from one binding to the other.
fn recode<A: prost::Message, B: protobuf::Message>(a: &A) -> TtrpcResult<B> {
    B::parse_from_bytes(&a.encode_to_vec())
        .map_err(|e| rpc_error(::ttrpc::Code::INTERNAL, format!("re-encoding: {e}")))
}

fn decode<A: protobuf::Message, B: prost::Message + Default>(a: &A) -> TtrpcResult<B> {
    let bytes = a
        .write_to_bytes()
        .map_err(|e| rpc_error(::ttrpc::Code::INTERNAL, format!("encoding: {e}")))?;
    B::decode(bytes.as_slice())
        .map_err(|e| rpc_error(::ttrpc::Code::INVALID_ARGUMENT, format!("decoding: {e}")))
}

/// The content service of a store over TTRPC.
pub struct TtrpcContent<S: ContentStore> {
    inner: Wrapper<S>,
}

#[tonic::async_trait]
impl<S: ContentStore> content_ttrpc::Content for TtrpcContent<S> {
    async fn info(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb::InfoRequest,
    ) -> TtrpcResult<pb::InfoResponse> {
        let req: grpc::InfoRequest = decode(&req)?;
        let resp = grpc::content_server::Content::info(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        recode(resp.get_ref())
    }

    async fn update(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb::UpdateRequest,
    ) -> TtrpcResult<pb::UpdateResponse> {
        let req: grpc::UpdateRequest = decode(&req)?;
        let resp = grpc::content_server::Content::update(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        recode(resp.get_ref())
    }

    async fn list(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb::ListContentRequest,
        sender: ::ttrpc::r#async::ServerStreamSender<pb::ListContentResponse>,
    ) -> TtrpcResult<()> {
        let req: grpc::ListContentRequest = decode(&req)?;
        let mut stream = grpc::content_server::Content::list(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?
            .into_inner();
        while let Some(resp) = stream.next().await {
            sender.send(&recode(&resp.map_err(to_ttrpc)?)?).await?;
        }
        Ok(())
    }

    async fn delete(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb::DeleteContentRequest,
    ) -> TtrpcResult<Empty> {
        let req: grpc::DeleteContentRequest = decode(&req)?;
        grpc::content_server::Content::delete(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        Ok(Empty::new())
    }

    async fn read(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb::ReadContentRequest,
        sender: ::ttrpc::r#async::ServerStreamSender<pb::ReadContentResponse>,
    ) -> TtrpcResult<()> {
        let req: grpc::ReadContentRequest = decode(&req)?;
        let mut stream = grpc::content_server::Content::read(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?
            .into_inner();
        while let Some(resp) = stream.next().await {
            let resp = resp.map_err(to_ttrpc)?;
            let mut out = pb::ReadContentResponse::new();
            out.offset = resp.offset;
            out.data = resp.data;
            sender.send(&out).await?;
        }
        Ok(())
    }

    async fn status(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb::StatusRequest,
    ) -> TtrpcResult<pb::StatusResponse> {
        let req: grpc::StatusRequest = decode(&req)?;
        let resp = grpc::content_server::Content::status(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        recode(resp.get_ref())
    }

    async fn list_statuses(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb::ListStatusesRequest,
    ) -> TtrpcResult<pb::ListStatusesResponse> {
        let req: grpc::ListStatusesRequest = decode(&req)?;
        let resp = grpc::content_server::Content::list_statuses(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        recode(resp.get_ref())
    }

    async fn write(
        &self,
        ctx: &::ttrpc::r#async::TtrpcContext,
        stream: ::ttrpc::r#async::ServerStream<pb::WriteContentResponse, pb::WriteContentRequest>,
    ) -> TtrpcResult<()> {
        // ttrpc-rust delivers the payload of the request opening a stream
        // as a first data message, unless the request has the no-data flag.
        // Go's TTRPC client opens a client stream with an empty payload and
        // without the flag, so an empty message arrives which the client
        // never sent, and it may arrive after the client's first message.
        // The client sends nothing more until that first message is
        // answered, so the first message is held until the empty one has
        // arrived and been dropped.
        const FLAG_NO_DATA: u8 = 0x4;
        let mut opening_pending = ctx.mh.flags & FLAG_NO_DATA == 0;
        let (sender, mut receiver) = stream.split();
        let requests = async_stream::stream! {
            let mut held = None;
            loop {
                match receiver.recv().await {
                    Ok(Some(req)) if opening_pending && req == pb::WriteContentRequest::new() => {
                        opening_pending = false;
                        if let Some(first) = held.take() {
                            yield Ok(write_request(first));
                        }
                    }
                    Ok(Some(req)) if opening_pending && held.is_none() => held = Some(req),
                    Ok(Some(req)) => yield Ok(write_request(req)),
                    Ok(None) => {
                        // Closed before the opening payload came: it never
                        // will.
                        if let Some(first) = held.take() {
                            yield Ok(write_request(first));
                        }
                        break;
                    }
                    Err(e) => {
                        yield Err(tonic::Status::unavailable(format!("receiving: {e}")));
                        break;
                    }
                }
            }
        };
        let mut responses = Box::pin(crate::wrap::write(self.inner.store.clone(), requests));
        while let Some(resp) = responses.next().await {
            sender.send(&recode(&resp.map_err(to_ttrpc)?)?).await?;
        }
        Ok(())
    }

    async fn abort(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb::AbortRequest,
    ) -> TtrpcResult<Empty> {
        let req: grpc::AbortRequest = decode(&req)?;
        grpc::content_server::Content::abort(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        Ok(Empty::new())
    }

    async fn cleanup(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        _req: pb::CleanupRequest,
    ) -> TtrpcResult<Empty> {
        grpc::content_server::Content::cleanup(&self.inner, Request::new(grpc::CleanupRequest {}))
            .await
            .map_err(to_ttrpc)?;
        Ok(Empty::new())
    }
}

/// Moves a write request to the GRPC message, keeping its data.
fn write_request(req: pb::WriteContentRequest) -> grpc::WriteContentRequest {
    grpc::WriteContentRequest {
        action: req.action.value(),
        r#ref: req.ref_,
        total: req.total,
        expected: req.expected,
        offset: req.offset,
        data: req.data,
        labels: req.labels.into_iter().collect(),
    }
}

/// The Admin service over TTRPC.
pub struct TtrpcAdmin<H: Host> {
    inner: AdminService<H>,
}

#[tonic::async_trait]
impl<H: Host> admin_ttrpc::Admin for TtrpcAdmin<H> {
    async fn create_endpoint(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb_admin::CreateEndpointRequest,
    ) -> TtrpcResult<pb_admin::Endpoint> {
        let req: grpc_admin::CreateEndpointRequest = decode(&req)?;
        let resp = grpc_admin::admin_server::Admin::create_endpoint(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        recode(resp.get_ref())
    }

    async fn delete_endpoint(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb_admin::DeleteEndpointRequest,
    ) -> TtrpcResult<pb_admin::DeleteEndpointResponse> {
        let req: grpc_admin::DeleteEndpointRequest = decode(&req)?;
        let resp = grpc_admin::admin_server::Admin::delete_endpoint(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        recode(resp.get_ref())
    }

    async fn get_endpoint(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb_admin::GetEndpointRequest,
    ) -> TtrpcResult<pb_admin::Endpoint> {
        let req: grpc_admin::GetEndpointRequest = decode(&req)?;
        let resp = grpc_admin::admin_server::Admin::get_endpoint(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        recode(resp.get_ref())
    }

    async fn update_endpoint(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb_admin::UpdateEndpointRequest,
    ) -> TtrpcResult<pb_admin::Endpoint> {
        let req: grpc_admin::UpdateEndpointRequest = decode(&req)?;
        let resp = grpc_admin::admin_server::Admin::update_endpoint(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        recode(resp.get_ref())
    }

    async fn list_endpoints(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb_admin::ListEndpointsRequest,
    ) -> TtrpcResult<pb_admin::ListEndpointsResponse> {
        let req: grpc_admin::ListEndpointsRequest = decode(&req)?;
        let resp = grpc_admin::admin_server::Admin::list_endpoints(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        recode(resp.get_ref())
    }

    async fn usage(
        &self,
        _ctx: &::ttrpc::r#async::TtrpcContext,
        req: pb_admin::UsageRequest,
    ) -> TtrpcResult<pb_admin::UsageResponse> {
        let req: grpc_admin::UsageRequest = decode(&req)?;
        let resp = grpc_admin::admin_server::Admin::usage(&self.inner, Request::new(req))
            .await
            .map_err(to_ttrpc)?;
        recode(resp.get_ref())
    }
}

/// The content service of `store`.
pub fn services<S: ContentStore>(store: Arc<S>) -> HashMap<String, ::ttrpc::r#async::Service> {
    let content = Arc::new(TtrpcContent {
        inner: Wrapper { store },
    });
    content_ttrpc::create_content(content)
}

/// The Admin service of endpoint `caller`, served by `host`.
pub fn admin_services<H: Host>(
    host: Weak<H>,
    caller: HolderId,
) -> HashMap<String, ::ttrpc::r#async::Service> {
    admin_ttrpc::create_admin(Arc::new(TtrpcAdmin {
        inner: AdminService::new(host, caller),
    }))
}

/// Serves `services` on one connected socket until the peer closes it or
/// `shutdown` completes.
pub async fn serve_connection(
    services: HashMap<String, ::ttrpc::r#async::Service>,
    conn: tokio::net::UnixStream,
    shutdown: impl std::future::Future<Output = ()>,
) -> TtrpcResult<()> {
    let (closed_tx, closed) = tokio::sync::oneshot::channel();
    let conn = Watched {
        inner: conn,
        closed: Some(closed_tx),
    };
    // A listener which yields the one connection, then never another.
    let incoming = futures::stream::once(async move { Ok(conn) }).chain(futures::stream::pending());
    let mut server = ::ttrpc::r#async::Server::new()
        .add_listener(::ttrpc::r#async::transport::Listener::new(incoming))
        .register_service(services);
    server.start().await?;
    tokio::select! {
        _ = shutdown => server.shutdown().await,
        // The connection is gone, and with it everything it served.
        _ = closed => Ok(()),
    }
}

/// A socket which reports when the server drops it, as it does once the
/// peer closes the connection.
struct Watched {
    inner: tokio::net::UnixStream,
    closed: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for Watched {
    fn drop(&mut self) {
        if let Some(closed) = self.closed.take() {
            let _ = closed.send(());
        }
    }
}

impl tokio::io::AsyncRead for Watched {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for Watched {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
