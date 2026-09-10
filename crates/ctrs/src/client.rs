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

//! A containerd client carrying the namespace and, when one is held, a lease.

use std::sync::{Arc, Mutex};

use containerd_client::{
    services::v1::{
        containers_client::ContainersClient, content_client::ContentClient,
        images_client::ImagesClient, leases_client::LeasesClient,
        snapshots::snapshots_client::SnapshotsClient, tasks_client::TasksClient,
        transfer_client::TransferClient, version_client::VersionClient,
    },
    tonic::{
        metadata::{Ascii, MetadataValue},
        service::{interceptor::InterceptedService, Interceptor},
        transport::Channel,
        Request, Status,
    },
};
use prost_types::Any;

use crate::error::{Error, Result};

/// containerd's namespace and lease headers.
const NAMESPACE_HEADER: &str = "containerd-namespace";
const LEASE_HEADER: &str = "containerd-lease";

/// Attaches the namespace, and the lease if one is held, to every request.
#[derive(Clone)]
pub struct Headers {
    namespace: MetadataValue<Ascii>,
    lease: Arc<Mutex<Option<MetadataValue<Ascii>>>>,
}

impl Interceptor for Headers {
    fn call(&mut self, mut req: Request<()>) -> std::result::Result<Request<()>, Status> {
        let metadata = req.metadata_mut();
        metadata.insert(NAMESPACE_HEADER, self.namespace.clone());
        if let Some(lease) = self.lease.lock().expect("lease poisoned").clone() {
            metadata.insert(LEASE_HEADER, lease);
        }
        Ok(req)
    }
}

type Service = InterceptedService<Channel, Headers>;

/// A containerd client for one namespace.
#[derive(Clone)]
pub struct Client {
    channel: Channel,
    headers: Headers,
}

impl Client {
    /// Builds a client without connecting.
    ///
    /// The dial happens on the first RPC. A CLI constructs one of these on
    /// every invocation, including for commands that never reach containerd,
    /// so it must not fail here.
    pub fn lazy(address: &str, namespace: &str) -> Result<Self> {
        let namespace = namespace.parse().map_err(|_| {
            Error::invalid(format!("namespace {namespace:?} is not a valid header value"))
        })?;
        Ok(Client {
            channel: containerd_client::connect_lazy(address),
            headers: Headers {
                namespace,
                lease: Arc::new(Mutex::new(None)),
            },
        })
    }

    /// Attaches a lease to every subsequent request.
    ///
    /// A snapshot prepared over gRPC can be collected between preparing it and
    /// using it, unless a lease is held or a container record names it. The
    /// window is small and the failure looks like a snapshot that was never
    /// created, which is why it is worth closing explicitly.
    pub fn set_lease(&self, id: &str) -> Result<()> {
        let value = id
            .parse()
            .map_err(|_| Error::invalid(format!("lease id {id:?} is not a valid header value")))?;
        *self.headers.lease.lock().expect("lease poisoned") = Some(value);
        Ok(())
    }

    pub fn clear_lease(&self) {
        *self.headers.lease.lock().expect("lease poisoned") = None;
    }

    fn service(&self) -> Service {
        InterceptedService::new(self.channel.clone(), self.headers.clone())
    }

    /// Packs a message the way containerd's `typeurl` expects.
    ///
    /// containerd registers types by their bare protobuf full name, not the
    /// `type.googleapis.com/` form, and rejects anything else as an unknown
    /// type.
    pub fn any(&self, type_url: &str, value: Vec<u8>) -> Any {
        Any {
            type_url: type_url.to_string(),
            value,
        }
    }

    /// The same, for a protobuf message.
    pub fn any_message<T: prost::Message>(&self, type_url: &str, message: T) -> Any {
        self.any(type_url, message.encode_to_vec())
    }

    pub fn images(&self) -> ImagesClient<Service> {
        ImagesClient::new(self.service())
    }

    pub fn content(&self) -> ContentClient<Service> {
        ContentClient::new(self.service())
    }

    pub fn snapshots(&self) -> SnapshotsClient<Service> {
        SnapshotsClient::new(self.service())
    }

    pub fn containers(&self) -> ContainersClient<Service> {
        ContainersClient::new(self.service())
    }

    pub fn leases(&self) -> LeasesClient<Service> {
        LeasesClient::new(self.service())
    }

    pub fn transfer(&self) -> TransferClient<Service> {
        TransferClient::new(self.service())
    }

    /// containerd's Tasks service.
    ///
    /// Deliberately unused by `run`: a container started here is not a
    /// containerd task, which is the whole point. Kept so `ctrs` can report
    /// what a host containerd is running alongside it.
    #[allow(dead_code)]
    pub fn tasks(&self) -> TasksClient<Service> {
        TasksClient::new(self.service())
    }

    /// containerd's Version service, which doubles as a reachability probe.
    #[allow(dead_code)]
    pub fn version(&self) -> VersionClient<Service> {
        VersionClient::new(self.service())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn construction_makes_no_connection() {
        // A client for a socket that does not exist is fine until something
        // asks it a question.
        let client = Client::lazy("/nonexistent/containerd.sock", "default").unwrap();
        let _ = client.images();
        let _ = client.version();
    }

    #[tokio::test]
    async fn the_namespace_and_lease_headers_are_containerds() {
        let client = Client::lazy("/nonexistent/sock", "testns").unwrap();

        let mut headers = client.headers.clone();
        let req = headers.call(Request::new(())).unwrap();
        assert_eq!(req.metadata().get(NAMESPACE_HEADER).unwrap(), "testns");
        // No lease held yet, so no lease header: sending an empty one would
        // reference a lease that does not exist.
        assert!(req.metadata().get(LEASE_HEADER).is_none());

        client.set_lease("lease-1").unwrap();
        let req = headers.call(Request::new(())).unwrap();
        assert_eq!(req.metadata().get(LEASE_HEADER).unwrap(), "lease-1");

        client.clear_lease();
        let req = headers.call(Request::new(())).unwrap();
        assert!(req.metadata().get(LEASE_HEADER).is_none());
    }

    #[tokio::test]
    async fn a_namespace_that_cannot_be_a_header_is_refused() {
        assert!(Client::lazy("/nonexistent/sock", "bad\nvalue").is_err());
    }
}
