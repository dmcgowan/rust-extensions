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

#![cfg_attr(feature = "docs", doc = include_str!("../README.md"))]
// No way to derive Eq with tonic :(
// See https://github.com/hyperium/tonic/issues/1056
#![allow(clippy::derive_partial_eq_without_eq)]

pub use tonic;

/// Generated `containerd.types` types.
// Proto comments spell placeholders as <mount-type> and the like, which
// rustdoc reads as HTML.
#[allow(rustdoc::invalid_html_tags)]
pub mod types {
    tonic::include_proto!("containerd.types");

    pub mod v1 {
        tonic::include_proto!("containerd.v1.types");
    }
    pub mod transfer {
        tonic::include_proto!("containerd.types.transfer");
    }
}

/// Generated `google.rpc` types, containerd services typically use some of these types.
pub mod google {
    #[allow(rustdoc::broken_intra_doc_links)]
    pub mod rpc {
        tonic::include_proto!("google.rpc");
    }
}

/// Generated `containerd.services.*` services.
pub mod services {
    #[allow(clippy::tabs_in_doc_comments)]
    #[allow(rustdoc::invalid_rust_codeblocks)]
    #[allow(rustdoc::invalid_html_tags)]
    pub mod v1 {
        tonic::include_proto!("containerd.services.containers.v1");
        tonic::include_proto!("containerd.services.content.v1");
        tonic::include_proto!("containerd.services.diff.v1");
        tonic::include_proto!("containerd.services.events.v1");
        tonic::include_proto!("containerd.services.images.v1");
        tonic::include_proto!("containerd.services.introspection.v1");
        tonic::include_proto!("containerd.services.leases.v1");
        tonic::include_proto!("containerd.services.namespaces.v1");
        tonic::include_proto!("containerd.services.streaming.v1");
        tonic::include_proto!("containerd.services.tasks.v1");
        tonic::include_proto!("containerd.services.transfer.v1");

        // Sandbox services (Controller and Store) don't make it clear that they are for sandboxes.
        // Wrap these into a sub module to make the names more clear.
        pub mod sandbox {
            tonic::include_proto!("containerd.services.sandbox.v1");
        }

        // Snapshot's `Info` conflicts with Content's `Info`, so wrap it into a separate sub module.
        pub mod snapshots {
            tonic::include_proto!("containerd.services.snapshots.v1");
        }

        tonic::include_proto!("containerd.services.version.v1");
    }
}

/// Generated event types.
pub mod events {
    tonic::include_proto!("containerd.events");
}

/// The transport containerd is reached over.
#[cfg(all(feature = "connect", unix))]
type Stream = tokio::net::UnixStream;
#[cfg(all(feature = "connect", windows))]
type Stream = tokio::net::windows::named_pipe::NamedPipeClient;

/// A connector that dials containerd's socket.
///
/// Shared by [`connect`] and [`connect_lazy`] so the two cannot drift in how
/// they reach the daemon.
#[cfg(feature = "connect")]
fn connector(
    path: std::path::PathBuf,
) -> impl tower::Service<
    tonic::transport::Uri,
    Response = hyper_util::rt::TokioIo<Stream>,
    Error = std::io::Error,
    Future = impl Send,
> + Clone {
    tower::service_fn(move |_| {
        let path = path.clone();
        async move {
            #[cfg(unix)]
            {
                Ok(hyper_util::rt::TokioIo::new(
                    tokio::net::UnixStream::connect(path).await?,
                ))
            }

            #[cfg(windows)]
            {
                let client = tokio::net::windows::named_pipe::ClientOptions::new().open(&path)?;
                Ok(hyper_util::rt::TokioIo::new(client))
            }
        }
    })
}

/// The endpoint every connection uses.
///
/// containerd is reached over a unix socket or a named pipe, so the URI is
/// never dialled; tonic still requires a syntactically valid one.
#[cfg(feature = "connect")]
fn endpoint() -> tonic::transport::Endpoint {
    // Infallible: the string is a constant and is known to parse.
    tonic::transport::Endpoint::try_from("http://[::]").expect("the placeholder URI must parse")
}

/// Connect creates a unix channel to containerd GRPC socket.
///
/// This helper intended to be used in conjunction with [Tokio](https://tokio.rs) runtime.
///
/// This dials immediately, so it fails when containerd is not running. A
/// caller that may not need containerd at all should use [`connect_lazy`].
#[cfg(feature = "connect")]
pub async fn connect(
    path: impl AsRef<std::path::Path>,
) -> Result<tonic::transport::Channel, tonic::transport::Error> {
    endpoint()
        .connect_with_connector(connector(path.as_ref().to_path_buf()))
        .await
}

/// Creates a channel to containerd's socket without connecting to it.
///
/// The dial happens on the first RPC. Nothing here touches the filesystem or
/// the network, so this is infallible and cheap.
///
/// This is what a daemonless caller wants. Such a caller constructs its
/// clients on every invocation, including for `--help` and for commands that
/// never reach containerd, and an eager connect makes those pay for a daemon
/// they are not going to use. It also puts failure in the wrong place: a
/// client that cannot be built reports "containerd is not running" from a call
/// site that was never going to contact it.
#[cfg(feature = "connect")]
pub fn connect_lazy(path: impl AsRef<std::path::Path>) -> tonic::transport::Channel {
    endpoint().connect_with_connector_lazy(connector(path.as_ref().to_path_buf()))
}

use prost::{Message, Name};
use prost_types::Any;

// to_any provides a helper to match the current use of the protobuf "fullname" trait
// in the Go code on the gRPC server side in containerd when handling matching of Any
// types to registered types on the server. Further discussion on future direction
// of typeurl in this issue: https://github.com/containerd/rust-extensions/issues/362
pub fn to_any<T: Message + Name>(m: &T) -> Any {
    let mut anyt = Any::from_msg(m).unwrap();
    anyt.type_url = T::full_name();
    anyt
}

/// Help to inject namespace into request.
///
/// To use this macro, the `tonic::Request` is needed.
#[macro_export]
macro_rules! with_namespace {
    ($req:expr, $ns:expr) => {{
        let mut req = Request::new($req);
        let md = req.metadata_mut();
        // https://github.com/containerd/containerd/blob/main/pkg/namespaces/grpc.go#L27
        md.insert("containerd-namespace", $ns.parse().unwrap());
        req
    }};
}

use services::v1::{
    containers_client::ContainersClient,
    content_client::ContentClient,
    diff_client::DiffClient,
    events_client::EventsClient,
    images_client::ImagesClient,
    introspection_client::IntrospectionClient,
    leases_client::LeasesClient,
    namespaces_client::NamespacesClient,
    sandbox::{controller_client::ControllerClient, store_client::StoreClient},
    snapshots::snapshots_client::SnapshotsClient,
    streaming_client::StreamingClient,
    tasks_client::TasksClient,
    transfer_client::TransferClient,
    version_client::VersionClient,
};
use tonic::{
    metadata::{errors::InvalidMetadataValue, Ascii, MetadataValue},
    service::{interceptor::InterceptedService, Interceptor},
    transport::{Channel, Error},
    Request, Status,
};

/// Injects containerd's namespace header into every request.
///
/// containerd requires a namespace on all but a handful of calls, and getting
/// it wrong reports an empty result rather than an error, which reads as "the
/// container is not there" instead of "you asked the wrong namespace".
#[derive(Clone, Debug)]
pub struct Namespace(MetadataValue<Ascii>);

impl Namespace {
    /// Fails if the namespace is not a valid header value. containerd
    /// restricts namespaces to a conservative character set, so this rejects
    /// nothing a real one would use.
    pub fn new(namespace: &str) -> Result<Self, InvalidMetadataValue> {
        Ok(Namespace(namespace.parse()?))
    }
}

impl Interceptor for Namespace {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        // https://github.com/containerd/containerd/blob/main/pkg/namespaces/grpc.go
        req.metadata_mut()
            .insert("containerd-namespace", self.0.clone());
        Ok(req)
    }
}

/// A channel with the namespace header attached to every request.
pub type NamespacedChannel = InterceptedService<Channel, Namespace>;

/// Client to containerd's APIs.
///
/// Generic over the transport so a namespaced client is the same type with a
/// different `T`; `Client` on its own still means `Client<Channel>`.
pub struct Client<T = Channel> {
    channel: T,
}

impl From<Channel> for Client {
    fn from(value: Channel) -> Self {
        Self { channel: value }
    }
}

impl Client {
    /// Create a new client from UDS socket, connecting immediately.
    #[cfg(feature = "connect")]
    pub async fn from_path(path: impl AsRef<std::path::Path>) -> Result<Self, Error> {
        let channel = connect(path).await?;
        Ok(Self { channel })
    }

    /// Create a new client from a UDS socket without connecting to it.
    ///
    /// The dial happens on the first RPC. Infallible, because nothing has been
    /// attempted yet: see [`connect_lazy`].
    #[cfg(feature = "connect")]
    pub fn lazy(path: impl AsRef<std::path::Path>) -> Self {
        Self {
            channel: connect_lazy(path),
        }
    }

    /// A client that attaches `namespace` to every request.
    ///
    /// The alternative is [`with_namespace!`] at each call site, which is one
    /// place per request to forget.
    pub fn with_namespace(
        self,
        namespace: &str,
    ) -> Result<Client<NamespacedChannel>, InvalidMetadataValue> {
        Ok(Client {
            channel: InterceptedService::new(self.channel, Namespace::new(namespace)?),
        })
    }
}

impl<T: Clone> Client<T> {
    /// Access to the underlying transport.
    #[inline]
    pub fn channel(&self) -> T {
        self.channel.clone()
    }
}

/// Defines the service accessors once, for any transport.
macro_rules! services {
    ($( $(#[$meta:meta])* $name:ident -> $client:ident ),* $(,)?) => {
        impl<T> Client<T>
        where
            T: tonic::client::GrpcService<tonic::body::Body> + Clone,
            T::Error: Into<tonic::codegen::StdError>,
            T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + std::marker::Send + 'static,
            <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + std::marker::Send,
        {
            $(
                $(#[$meta])*
                #[inline]
                pub fn $name(&self) -> $client<T> {
                    $client::new(self.channel())
                }
            )*
        }
    };
}

services! {
    /// Version service.
    version -> VersionClient,
    /// Task service client.
    tasks -> TasksClient,
    /// Transfer service client.
    transfer -> TransferClient,
    /// Sandbox store client.
    sandbox_store -> StoreClient,
    /// Streaming services client.
    streaming -> StreamingClient,
    /// Sandbox controller client.
    sandbox_controller -> ControllerClient,
    /// Snapshots service.
    snapshots -> SnapshotsClient,
    /// Namespaces service.
    namespaces -> NamespacesClient,
    /// Leases service.
    leases -> LeasesClient,
    /// Introspection service.
    introspection -> IntrospectionClient,
    /// Image service.
    images -> ImagesClient,
    /// Event service.
    events -> EventsClient,
    /// Diff service.
    diff -> DiffClient,
    /// Content service.
    content -> ContentClient,
    /// Container service.
    containers -> ContainersClient,
}

#[cfg(test)]
mod tests {
    use prost_types::Any;

    use super::*;
    use crate::events::ContainerCreate;

    // A lazy channel still needs a reactor to register its background task
    // with, so this needs a runtime even though it makes no connection.
    #[tokio::test]
    async fn lazy_construction_touches_nothing() {
        // The whole point: a client for a socket that does not exist is fine
        // until something asks it a question. A CLI builds one of these for
        // `--help`.
        let client = Client::lazy("/nonexistent/containerd.sock");
        let _ = client.version();
        let _ = client.containers();
    }

    #[tokio::test]
    async fn a_namespaced_client_exposes_the_same_services() {
        let client = Client::lazy("/nonexistent/containerd.sock")
            .with_namespace("default")
            .unwrap();
        let _ = client.images();
        let _ = client.snapshots();
        let _ = client.leases();
    }

    #[test]
    fn the_namespace_header_matches_containerds() {
        let mut interceptor = Namespace::new("testns").unwrap();
        let req = interceptor.call(Request::new(())).unwrap();
        assert_eq!(
            req.metadata().get("containerd-namespace").unwrap(),
            "testns"
        );
    }

    #[test]
    fn a_namespace_that_cannot_be_a_header_is_rejected() {
        // Reported rather than silently dropped: a request with no namespace
        // returns an empty result, which reads as "not found".
        assert!(Namespace::new("bad\nvalue").is_err());
    }

    #[test]
    fn any_roundtrip() {
        let original = ContainerCreate {
            id: "test".to_string(),
            image: "test".to_string(),
            runtime: None,
        };

        let any = Any::from_msg(&original).expect("should not fail to encode");
        let decoded: ContainerCreate = any.to_msg().expect("should not fail to decode");

        assert_eq!(original, decoded)
    }
}
