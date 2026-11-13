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

//! Drives the TTRPC services over a socket pair.

#![cfg(unix)]

use std::sync::Arc;

use containerd_content::{
    endpoint::Endpoint,
    store::{Config, Store},
    ttrpc::{
        api::{
            content::{
                CleanupRequest, InfoRequest, ListContentRequest, ReadContentRequest, WriteAction,
                WriteContentRequest,
            },
            content_ttrpc::ContentClient,
        },
        serve_connection, services,
    },
    Digest,
};
use ttrpc::{context, r#async::Client};

struct Harness {
    _dir: tempfile::TempDir,
    client: Client,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    served: tokio::task::JoinHandle<ttrpc::Result<()>>,
}

impl Harness {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(Config::new(dir.path().join("state"))).unwrap();
        let endpoint = Arc::new(Endpoint::new(store.clone(), store.root()));
        let (server_end, client_end) = tokio::net::UnixStream::pair().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let served = tokio::spawn(serve_connection(services(endpoint), server_end, async {
            let _ = stopped.await;
        }));
        let client = Client::new(ttrpc::r#async::transport::Socket::new(client_end));
        Harness {
            _dir: dir,
            client,
            stop: Some(stop),
            served,
        }
    }

    fn content(&self) -> ContentClient {
        ContentClient::new(self.client.clone())
    }
}

async fn write(client: &ContentClient, r#ref: &str, chunks: &[&[u8]]) -> ttrpc::Result<Digest> {
    let data: Vec<u8> = chunks.concat();
    let digest = Digest::of(&data);
    let mut stream = client.write(context::with_timeout(0)).await?;
    let mut stat = WriteContentRequest::new();
    stat.action = WriteAction::STAT.into();
    stat.ref_ = r#ref.into();
    stat.total = data.len() as i64;
    stream.send(&stat).await?;
    stream.recv().await?;
    let mut offset = 0;
    for chunk in chunks {
        let mut req = WriteContentRequest::new();
        req.action = WriteAction::WRITE.into();
        req.offset = offset;
        req.data = chunk.to_vec().into();
        stream.send(&req).await?;
        let resp = stream.recv().await?;
        offset += chunk.len() as i64;
        assert_eq!(resp.offset, offset);
    }
    let mut commit = WriteContentRequest::new();
    commit.action = WriteAction::COMMIT.into();
    commit.offset = offset;
    commit.total = data.len() as i64;
    commit.expected = digest.to_string();
    stream.send(&commit).await?;
    match stream.recv().await {
        Ok(resp) => assert_eq!(resp.digest, digest.to_string()),
        // ttrpc-rust's client hands each message to its stream from a task
        // of its own, so the end of the stream can overtake the commit's
        // answer. The commit happened; Go's client keeps the order.
        Err(ttrpc::Error::Eof) => {}
        Err(e) => return Err(e),
    }
    Ok(digest)
}

#[tokio::test(flavor = "multi_thread")]
async fn serves_content_over_a_socket_pair() {
    let h = Harness::start().await;
    let content = h.content();
    let big = vec![7u8; 3 << 20];
    let digest = write(&content, "a", &[b"hello ", &big]).await.unwrap();

    let mut req = InfoRequest::new();
    req.digest = digest.to_string();
    let info = content.info(context::with_timeout(0), &req).await.unwrap();
    assert_eq!(info.info.size, 6 + (3 << 20));

    let mut req = ReadContentRequest::new();
    req.digest = digest.to_string();
    let mut stream = content.read(context::with_timeout(0), &req).await.unwrap();
    let mut read = Vec::new();
    while let Some(resp) = stream.recv().await.unwrap() {
        read.extend_from_slice(&resp.data);
    }
    assert_eq!(&read[..6], b"hello ");
    assert_eq!(read.len(), 6 + (3 << 20));

    let mut list = content
        .list(context::with_timeout(0), &ListContentRequest::new())
        .await
        .unwrap();
    let batch = list.recv().await.unwrap().unwrap();
    assert_eq!(batch.info.len(), 1);

    content
        .cleanup(context::with_timeout(0), &CleanupRequest::new())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn reports_errors_with_their_codes() {
    let h = Harness::start().await;
    let content = h.content();
    let mut req = InfoRequest::new();
    req.digest = Digest::of(b"missing").to_string();
    let err = content
        .info(context::with_timeout(0), &req)
        .await
        .unwrap_err();
    let ttrpc::Error::RpcStatus(status) = err else {
        panic!("unexpected error {err:?}");
    };
    assert_eq!(status.code(), ttrpc::Code::NOT_FOUND);

    req.digest = "sha256:short".into();
    let ttrpc::Error::RpcStatus(status) = content
        .info(context::with_timeout(0), &req)
        .await
        .unwrap_err()
    else {
        panic!("expected a status");
    };
    assert_eq!(status.code(), ttrpc::Code::INVALID_ARGUMENT);

    write(&content, "dup", &[b"x"]).await.unwrap();
    let ttrpc::Error::RpcStatus(status) = write(&content, "dup2", &[b"x"]).await.unwrap_err()
    else {
        panic!("expected a status");
    };
    assert_eq!(status.code(), ttrpc::Code::ALREADY_EXISTS);
}

#[tokio::test(flavor = "multi_thread")]
async fn stops_when_the_peer_closes_or_on_shutdown() {
    let h = Harness::start().await;
    drop(h.client);
    tokio::time::timeout(std::time::Duration::from_secs(5), h.served)
        .await
        .expect("serving ended when the peer closed")
        .unwrap()
        .unwrap();

    let mut h = Harness::start().await;
    h.stop.take().unwrap().send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), h.served)
        .await
        .expect("serving ended on shutdown")
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn many_writes_on_one_connection() {
    let h = Harness::start().await;
    let content = h.content();
    for i in 0..200u32 {
        let data = i.to_le_bytes().repeat(1024);
        write(&content, &format!("r{i}"), &[&data])
            .await
            .unwrap_or_else(|e| panic!("write {i}: {e:?}"));
    }
}
