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

//! Compares the content service over GRPC on a unix socket with TTRPC on a
//! socket pair: Info round trips and writes.

use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use containerd_client::services::v1::{
    content_client::ContentClient, InfoRequest, WriteAction, WriteContentRequest,
};
use containerd_content::{
    endpoint::Endpoint,
    server,
    store::{Config, Store},
    ttrpc::{
        api::{content as pb, content_ttrpc},
        serve_connection, services,
    },
    Digest, MAX_MESSAGE_SIZE,
};
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use tokio::runtime::Runtime;
use tonic::transport::Channel;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn unique(size: usize) -> Vec<u8> {
    let mut data = vec![0u8; size];
    data[..8].copy_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_le_bytes());
    data
}

/// containerd's proxy writes over TTRPC in chunks within its 4 MiB message
/// limit, and over GRPC in chunks of 8 MiB.
const TTRPC_CHUNK: usize = (4 << 20) - (64 << 10);
const GRPC_CHUNK: usize = MAX_MESSAGE_SIZE / 2;

struct Clients {
    _dir: tempfile::TempDir,
    grpc: ContentClient<Channel>,
    ttrpc: content_ttrpc::ContentClient,
    digest: Digest,
}

fn setup(rt: &Runtime) -> Clients {
    rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(Config::new(dir.path().join("state"))).unwrap();
        let endpoint = Arc::new(Endpoint::new(store.clone(), store.root()));

        let path = dir.path().join("content.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(server(endpoint.clone()))
                .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener)),
        );
        let grpc = ContentClient::new(containerd_client::connect(&path).await.unwrap())
            .max_decoding_message_size(MAX_MESSAGE_SIZE)
            .max_encoding_message_size(MAX_MESSAGE_SIZE);

        let (ours, theirs) = tokio::net::UnixStream::pair().unwrap();
        tokio::spawn(serve_connection(
            services(endpoint),
            theirs,
            futures::future::pending(),
        ));
        let ttrpc = content_ttrpc::ContentClient::new(ttrpc::r#async::Client::new(
            ttrpc::r#async::transport::Socket::new(ours),
        ));

        let held = unique(1024);
        let digest = Digest::of(&held);
        grpc_write(&grpc, &held).await;
        Clients {
            _dir: dir,
            grpc,
            ttrpc,
            digest,
        }
    })
}

/// Writes as containerd's proxy does: each message waits for its answer.
async fn grpc_write(client: &ContentClient<Channel>, data: &[u8]) {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let mut responses = client
        .clone()
        .write(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    let mut round_trip = async |req: WriteContentRequest| {
        tx.send(req).await.unwrap();
        responses.message().await.unwrap().unwrap();
    };
    round_trip(WriteContentRequest {
        action: WriteAction::Stat.into(),
        r#ref: format!("r{}", NEXT.fetch_add(1, Ordering::Relaxed)),
        total: data.len() as i64,
        ..Default::default()
    })
    .await;
    let mut offset = 0;
    for chunk in data.chunks(GRPC_CHUNK) {
        round_trip(WriteContentRequest {
            action: WriteAction::Write.into(),
            offset,
            data: chunk.to_vec(),
            ..Default::default()
        })
        .await;
        offset += chunk.len() as i64;
    }
    round_trip(WriteContentRequest {
        action: WriteAction::Commit.into(),
        offset,
        total: data.len() as i64,
        ..Default::default()
    })
    .await;
}

async fn ttrpc_write(client: &content_ttrpc::ContentClient, data: &[u8]) {
    let mut stream = client.write(ttrpc::context::with_timeout(0)).await.unwrap();
    let mut req = pb::WriteContentRequest::new();
    req.ref_ = format!("r{}", NEXT.fetch_add(1, Ordering::Relaxed));
    req.total = data.len() as i64;
    stream.send(&req).await.unwrap();
    stream.recv().await.unwrap();
    let mut offset = 0;
    for chunk in data.chunks(TTRPC_CHUNK) {
        let mut req = pb::WriteContentRequest::new();
        req.action = pb::WriteAction::WRITE.into();
        req.offset = offset;
        req.data = chunk.to_vec().into();
        stream.send(&req).await.unwrap();
        stream.recv().await.unwrap();
        offset += chunk.len() as i64;
    }
    let mut req = pb::WriteContentRequest::new();
    req.action = pb::WriteAction::COMMIT.into();
    req.offset = offset;
    req.total = data.len() as i64;
    stream.send(&req).await.unwrap();
    // ttrpc-rust's client can deliver the end of the stream before the
    // commit's answer.
    match stream.recv().await {
        Ok(_) | Err(ttrpc::Error::Eof) => {}
        Err(e) => panic!("commit: {e:?}"),
    }
}

fn timed<F: std::future::Future>(rt: &Runtime, iters: u64, mut f: impl FnMut() -> F) -> Duration {
    rt.block_on(async {
        let start = Instant::now();
        for _ in 0..iters {
            f().await;
        }
        start.elapsed()
    })
}

fn protocols(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let clients = setup(&rt);
    let digest = clients.digest.to_string();

    let mut group = c.benchmark_group("info");
    group.bench_function("grpc", |b| {
        b.iter_custom(|iters| {
            timed(&rt, iters, || {
                let mut client = clients.grpc.clone();
                let digest = digest.clone();
                async move {
                    client.info(InfoRequest { digest }).await.unwrap();
                }
            })
        })
    });
    group.bench_function("ttrpc", |b| {
        b.iter_custom(|iters| {
            timed(&rt, iters, || {
                let mut req = pb::InfoRequest::new();
                req.digest = digest.clone();
                let client = &clients.ttrpc;
                async move {
                    client
                        .info(ttrpc::context::with_timeout(0), &req)
                        .await
                        .unwrap();
                }
            })
        })
    });
    group.finish();

    for size in [4 << 10, 64 << 20] {
        let mut group = c.benchmark_group(format!("write/{size}"));
        group.throughput(Throughput::Bytes(size as u64));
        if size > 1 << 20 {
            group.sample_size(10);
        }
        group.bench_function("grpc", |b| {
            b.iter_custom(|iters| {
                timed(&rt, iters, || {
                    let data = unique(size);
                    let client = &clients.grpc;
                    async move { grpc_write(client, &data).await }
                })
            })
        });
        group.bench_function("ttrpc", |b| {
            b.iter_custom(|iters| {
                timed(&rt, iters, || {
                    let data = unique(size);
                    let client = &clients.ttrpc;
                    async move { ttrpc_write(client, &data).await }
                })
            })
        });
        group.finish();
    }
}

criterion_group!(benches, protocols);
criterion_main!(benches);
