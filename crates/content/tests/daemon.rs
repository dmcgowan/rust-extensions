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

//! Drives the daemon through its sockets: the Admin API and the content
//! services of each endpoint.

#![cfg(unix)]

use std::{path::Path, sync::Arc};

use containerd_client::services::v1::{
    content_client::ContentClient, DeleteContentRequest, InfoRequest, ReadContentRequest,
    WriteAction, WriteContentRequest,
};
use containerd_content::{
    api::{
        admin::v1::{
            admin_client::AdminClient, CreateEndpointRequest, DeleteEndpointRequest,
            GetEndpointRequest, ListEndpointsRequest, Policy, UpdateEndpointRequest, UsageRequest,
        },
        content::v1::{content_client::ContentClient as CleanupClient, CleanupRequest},
    },
    daemon::{Daemon, DaemonConfig},
    store::{Config, Store},
    Digest, MAX_MESSAGE_SIZE,
};
use tonic::{transport::Channel, Code};

struct Harness {
    dir: tempfile::TempDir,
    daemon: Option<Arc<Daemon>>,
}

impl Harness {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness { dir, daemon: None };
        h.restart().await;
        h
    }

    async fn restart(&mut self) {
        if let Some(daemon) = self.daemon.take() {
            daemon.shutdown().await;
            drop(daemon);
        }
        let state = self.dir.path().join("state");
        let store = tokio::task::spawn_blocking(move || {
            // The previous store's last reference may still be closing.
            for _ in 0..100 {
                match Store::open(Config::new(&state)) {
                    Ok(store) => return store,
                    Err(_) => std::thread::sleep(std::time::Duration::from_millis(20)),
                }
            }
            Store::open(Config::new(&state)).unwrap()
        })
        .await
        .unwrap();
        let mut config = DaemonConfig::new(self.root());
        config.run_dir = self.dir.path().join("run");
        config.drain_timeout = std::time::Duration::from_millis(200);
        self.daemon = Some(Daemon::start(store, config).await.unwrap());
    }

    fn root(&self) -> std::path::PathBuf {
        self.dir.path().join("root.sock")
    }

    fn sock(&self, name: &str) -> String {
        self.dir
            .path()
            .join(format!("{name}.sock"))
            .display()
            .to_string()
    }

    async fn channel(&self, address: impl AsRef<Path>) -> Channel {
        containerd_client::connect(address.as_ref()).await.unwrap()
    }

    async fn admin(&self, address: impl AsRef<Path>) -> AdminClient<Channel> {
        AdminClient::new(self.channel(address).await)
    }

    async fn content(&self, address: impl AsRef<Path>) -> ContentClient<Channel> {
        ContentClient::new(self.channel(address).await)
            .max_decoding_message_size(MAX_MESSAGE_SIZE)
            .max_encoding_message_size(MAX_MESSAGE_SIZE)
    }

    /// Creates an endpoint with a socket in the test directory.
    async fn create(
        &self,
        admin: &mut AdminClient<Channel>,
        path: &str,
        req: CreateEndpointRequest,
    ) -> String {
        let address = self.sock(&path.replace('/', "-"));
        admin
            .create_endpoint(CreateEndpointRequest {
                path: path.into(),
                address: address.clone(),
                ..req
            })
            .await
            .unwrap();
        address
    }
}

async fn write(
    client: &mut ContentClient<Channel>,
    r#ref: &str,
    data: &[u8],
) -> Result<Digest, tonic::Status> {
    let digest = Digest::of(data);
    let requests = vec![
        WriteContentRequest {
            action: WriteAction::Stat.into(),
            r#ref: r#ref.into(),
            total: data.len() as i64,
            ..Default::default()
        },
        WriteContentRequest {
            action: WriteAction::Commit.into(),
            total: data.len() as i64,
            expected: digest.to_string(),
            data: data.to_vec(),
            ..Default::default()
        },
    ];
    let mut stream = client
        .write(futures::stream::iter(requests))
        .await?
        .into_inner();
    while stream.message().await?.is_some() {}
    Ok(digest)
}

async fn info(client: &mut ContentClient<Channel>, digest: &Digest) -> Result<i64, tonic::Status> {
    Ok(client
        .info(InfoRequest {
            digest: digest.to_string(),
        })
        .await?
        .into_inner()
        .info
        .unwrap()
        .size)
}

async fn read(client: &mut ContentClient<Channel>, digest: &Digest) -> Vec<u8> {
    let mut stream = client
        .read(ReadContentRequest {
            digest: digest.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let mut out = Vec::new();
    while let Some(resp) = stream.message().await.unwrap() {
        out.extend_from_slice(&resp.data);
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn creates_endpoints_which_share_down_and_up_one_level() {
    let h = Harness::start().await;
    let mut admin = h.admin(h.root()).await;
    let p = h
        .create(&mut admin, "p", CreateEndpointRequest::default())
        .await;
    let c1 = h
        .create(&mut admin, "p/c1", CreateEndpointRequest::default())
        .await;
    let c2 = h
        .create(&mut admin, "p/c2", CreateEndpointRequest::default())
        .await;

    let mut c1 = h.content(&c1).await;
    let mut c2 = h.content(&c2).await;
    let mut p = h.content(&p).await;
    let digest = write(&mut c1, "layer", b"layer data").await.unwrap();
    // Siblings do not share.
    assert_eq!(
        info(&mut c2, &digest).await.unwrap_err().code(),
        Code::NotFound
    );
    // The parent takes it from its subtree, and the other child then from
    // its parent.
    assert_eq!(info(&mut p, &digest).await.unwrap(), 10);
    assert_eq!(info(&mut c2, &digest).await.unwrap(), 10);
    assert_eq!(read(&mut c2, &digest).await, b"layer data");

    let listed = admin
        .list_endpoints(ListEndpointsRequest::default())
        .await
        .unwrap()
        .into_inner()
        .endpoints;
    let mut paths: Vec<String> = listed.iter().map(|e| e.path.clone()).collect();
    paths.sort();
    assert_eq!(paths, ["p", "p/c1", "p/c2"]);
    let c1 = listed.iter().find(|e| e.path == "p/c1").unwrap();
    assert!(Path::new(&c1.blobs)
        .join("sha256")
        .join(digest.hex())
        .exists());
    assert_eq!(c1.limit_ingests, 256);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_admin_endpoint_manages_only_its_subtree() {
    let h = Harness::start().await;
    let mut root = h.admin(h.root()).await;
    let tenant = h
        .create(
            &mut root,
            "tenant",
            CreateEndpointRequest {
                admin: true,
                ..Default::default()
            },
        )
        .await;
    h.create(&mut root, "other", CreateEndpointRequest::default())
        .await;

    let mut tenant = h.admin(&tenant).await;
    // Paths are relative to the tenant.
    h.create(&mut tenant, "child", CreateEndpointRequest::default())
        .await;
    let got = tenant
        .get_endpoint(GetEndpointRequest {
            path: "child".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(got.path, "child");
    let me = tenant
        .get_endpoint(GetEndpointRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(me.path, "");

    // Nothing outside the subtree can be named.
    let err = tenant
        .get_endpoint(GetEndpointRequest {
            path: "other".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    for path in ["..", "../other", "/other"] {
        let err = tenant
            .get_endpoint(GetEndpointRequest { path: path.into() })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{path}");
    }
    // An endpoint cannot delete itself or change its own limits.
    let err = tenant
        .delete_endpoint(DeleteEndpointRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = tenant
        .update_endpoint(UpdateEndpointRequest {
            limit_bytes: Some(0),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    // An endpoint without Admin does not serve it.
    let err = h
        .admin(h.sock("other"))
        .await
        .list_endpoints(ListEndpointsRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);
}

#[tokio::test(flavor = "multi_thread")]
async fn limits_what_an_endpoint_can_add() {
    let h = Harness::start().await;
    let mut admin = h.admin(h.root()).await;
    let c = h
        .create(
            &mut admin,
            "c",
            CreateEndpointRequest {
                limit_bytes: 8,
                ..Default::default()
            },
        )
        .await;
    let mut content = h.content(&c).await;
    write(&mut content, "a", b"12345").await.unwrap();
    let err = write(&mut content, "b", b"6789").await.unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);

    let usage = admin
        .usage(UsageRequest {
            path: "c".into(),
            subtree: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        (
            usage.blobs,
            usage.held_bytes,
            usage.exclusive_bytes,
            usage.subtree_used_bytes
        ),
        (1, 5, 5, 5)
    );
    assert_eq!((usage.limit_bytes, usage.available_bytes), (8, 3));

    admin
        .update_endpoint(UpdateEndpointRequest {
            path: "c".into(),
            limit_bytes: Some(0),
            ..Default::default()
        })
        .await
        .unwrap();
    write(&mut content, "b", b"6789").await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn tearing_down_frees_exactly_the_exclusive_bytes() {
    let h = Harness::start().await;
    let mut admin = h.admin(h.root()).await;
    let p = h
        .create(&mut admin, "p", CreateEndpointRequest::default())
        .await;
    let c = h
        .create(&mut admin, "p/c", CreateEndpointRequest::default())
        .await;
    let mut p_content = h.content(&p).await;
    let mut c_content = h.content(&c).await;
    let shared = write(&mut c_content, "a", b"shared").await.unwrap();
    info(&mut p_content, &shared).await.unwrap();
    write(&mut c_content, "b", b"only in c").await.unwrap();

    let exclusive = admin
        .usage(UsageRequest {
            path: "p/c".into(),
            subtree: true,
        })
        .await
        .unwrap()
        .into_inner()
        .exclusive_bytes;
    assert_eq!(exclusive, 9);
    let freed = admin
        .delete_endpoint(DeleteEndpointRequest {
            path: "p/c".into(),
            r#async: false,
        })
        .await
        .unwrap()
        .into_inner()
        .freed_bytes;
    assert_eq!(freed, exclusive);
    assert!(!Path::new(&c).exists());
    assert_eq!(info(&mut p_content, &shared).await.unwrap(), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn serves_endpoints_again_after_a_restart() {
    let mut h = Harness::start().await;
    let c = {
        let mut admin = h.admin(h.root()).await;
        h.create(
            &mut admin,
            "c",
            CreateEndpointRequest {
                policy: Policy::Isolated.into(),
                ..Default::default()
            },
        )
        .await
    };
    let digest = write(&mut h.content(&c).await, "a", b"persisted")
        .await
        .unwrap();
    h.restart().await;
    let mut content = h.content(&c).await;
    assert_eq!(read(&mut content, &digest).await, b"persisted");
    let got = h
        .admin(h.root())
        .await
        .get_endpoint(GetEndpointRequest { path: "c".into() })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(got.policy, i32::from(Policy::Isolated));
    CleanupClient::new(h.channel(&c).await)
        .cleanup(CleanupRequest {})
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn cleanup_releases_deleted_content() {
    let h = Harness::start().await;
    let mut content = h.content(h.root()).await;
    let digest = write(&mut content, "a", b"deleted").await.unwrap();
    let stored = h.dir.path().join("state/blobs/sha256").join(digest.hex());
    assert!(stored.exists());

    content
        .delete(DeleteContentRequest {
            digest: digest.to_string(),
        })
        .await
        .unwrap();
    let err = info(&mut content, &digest).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    // The drainer would release the blob a second after the delete; Cleanup
    // has released it when it returns.
    CleanupClient::new(h.channel(h.root()).await)
        .cleanup(CleanupRequest {})
        .await
        .unwrap();
    assert!(!stored.exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn rejects_invalid_endpoints() {
    let h = Harness::start().await;
    let mut admin = h.admin(h.root()).await;
    for path in ["", "a//b", "-x", "missing/child"] {
        let err = admin
            .create_endpoint(CreateEndpointRequest {
                path: path.into(),
                address: h.sock("x"),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err.code(), Code::InvalidArgument | Code::NotFound),
            "{path}: {err}"
        );
    }
    h.create(&mut admin, "dup", CreateEndpointRequest::default())
        .await;
    let err = admin
        .create_endpoint(CreateEndpointRequest {
            path: "dup".into(),
            address: h.sock("dup2"),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);
}
