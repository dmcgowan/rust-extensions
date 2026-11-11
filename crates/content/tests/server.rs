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

//! Drives the content services through containerd-client's independently
//! generated client, as containerd's proxy would.

#![cfg(unix)]

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::SystemTime,
};

use containerd_client::services::v1::{
    content_client::ContentClient, AbortRequest, DeleteContentRequest, InfoRequest,
    ListContentRequest, ListStatusesRequest, ReadContentRequest, StatusRequest, WriteAction,
    WriteContentRequest, WriteContentResponse,
};
use containerd_content::{
    api::content::v1::{content_client::ContentClient as CleanupClient, CleanupRequest},
    server, Bytes, ContentStore, ContentWriter, Digest, Digester, Info, Status, MAX_MESSAGE_SIZE,
    READ_CHUNK_SIZE,
};
use futures::{stream, StreamExt};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{transport::Channel, Code};

const MIB: usize = 1 << 20;

#[derive(Default)]
struct State {
    blobs: HashMap<Digest, (Bytes, SystemTime)>,
    ingests: HashMap<String, Ingest>,
    locked: HashSet<String>,
    cleanups: usize,
}

struct Ingest {
    data: Vec<u8>,
    total: u64,
    started_at: SystemTime,
    updated_at: SystemTime,
}

impl Ingest {
    fn status(&self, r#ref: &str) -> Status {
        Status {
            r#ref: r#ref.to_string(),
            offset: self.data.len() as u64,
            total: self.total,
            started_at: self.started_at,
            updated_at: self.updated_at,
            expected: None,
        }
    }
}

/// An in-memory content store.
#[derive(Default, Clone)]
struct MemStore {
    state: Arc<Mutex<State>>,
}

impl MemStore {
    fn insert(&self, data: &[u8]) -> Digest {
        let digest = Digest::of(data);
        self.state.lock().unwrap().blobs.insert(
            digest.clone(),
            (Bytes::copy_from_slice(data), SystemTime::now()),
        );
        digest
    }
}

struct MemWriter {
    state: Arc<Mutex<State>>,
    r#ref: String,
    digester: Digester,
}

impl Drop for MemWriter {
    fn drop(&mut self) {
        self.state.lock().unwrap().locked.remove(&self.r#ref);
    }
}

#[tonic::async_trait]
impl ContentWriter for MemWriter {
    type Error = tonic::Status;

    fn status(&self) -> Status {
        let state = self.state.lock().unwrap();
        state.ingests[&self.r#ref].status(&self.r#ref)
    }

    fn digest(&self) -> Digest {
        self.digester.clone().digest()
    }

    async fn write(&mut self, data: Bytes) -> Result<u64, Self::Error> {
        let mut state = self.state.lock().unwrap();
        let ingest = state.ingests.get_mut(&self.r#ref).unwrap();
        ingest.data.extend_from_slice(&data);
        ingest.updated_at = SystemTime::now();
        self.digester.update(&data);
        Ok(ingest.data.len() as u64)
    }

    async fn truncate(&mut self, size: u64) -> Result<(), Self::Error> {
        if size != 0 {
            return Err(tonic::Status::invalid_argument("only truncation to 0"));
        }
        let mut state = self.state.lock().unwrap();
        state.ingests.get_mut(&self.r#ref).unwrap().data.clear();
        self.digester = Digester::new();
        Ok(())
    }

    async fn set_total(&mut self, total: u64) -> Result<(), Self::Error> {
        let mut state = self.state.lock().unwrap();
        state.ingests.get_mut(&self.r#ref).unwrap().total = total;
        Ok(())
    }

    async fn commit(
        self,
        size: u64,
        expected: Option<Digest>,
        _labels: HashMap<String, String>,
    ) -> Result<Digest, Self::Error> {
        let digest = self.digester.clone().digest();
        let mut state = self.state.lock().unwrap();
        let len = state.ingests[&self.r#ref].data.len() as u64;
        if size != 0 && size != len {
            return Err(tonic::Status::failed_precondition(format!(
                "unexpected commit size {len}, expected {size}"
            )));
        }
        if let Some(expected) = expected
            && expected != digest
        {
            return Err(tonic::Status::failed_precondition(format!(
                "unexpected commit digest {digest}, expected {expected}"
            )));
        }
        let ingest = state.ingests.remove(&self.r#ref).unwrap();
        if state.blobs.contains_key(&digest) {
            return Err(tonic::Status::already_exists(format!("{digest} exists")));
        }
        state.blobs.insert(
            digest.clone(),
            (Bytes::from(ingest.data), SystemTime::now()),
        );
        Ok(digest)
    }
}

type BoxStream<T> = futures::stream::BoxStream<'static, Result<T, tonic::Status>>;

#[tonic::async_trait]
impl ContentStore for MemStore {
    type Error = tonic::Status;
    type Writer = MemWriter;
    type InfoStream = BoxStream<Info>;
    type ReadStream = BoxStream<Bytes>;

    async fn info(&self, digest: Digest) -> Result<Info, Self::Error> {
        let state = self.state.lock().unwrap();
        let (data, created) = state
            .blobs
            .get(&digest)
            .ok_or_else(|| tonic::Status::not_found(digest.to_string()))?;
        Ok(Info {
            digest,
            size: data.len() as u64,
            created_at: *created,
            updated_at: *created,
            labels: HashMap::new(),
        })
    }

    async fn update(
        &self,
        _info: Info,
        _fieldpaths: Option<Vec<String>>,
    ) -> Result<Info, Self::Error> {
        Err(tonic::Status::failed_precondition(
            "labels are not supported",
        ))
    }

    async fn list(&self, _filters: Vec<String>) -> Result<Self::InfoStream, Self::Error> {
        let digests: Vec<Digest> = self.state.lock().unwrap().blobs.keys().cloned().collect();
        let store = self.clone();
        Ok(stream::iter(digests)
            .then(move |d| {
                let store = store.clone();
                async move { store.info(d).await }
            })
            .boxed())
    }

    async fn delete(&self, digest: Digest) -> Result<(), Self::Error> {
        self.state
            .lock()
            .unwrap()
            .blobs
            .remove(&digest)
            .map(|_| ())
            .ok_or_else(|| tonic::Status::not_found(digest.to_string()))
    }

    async fn read(
        &self,
        digest: Digest,
        offset: u64,
        size: Option<u64>,
    ) -> Result<Self::ReadStream, Self::Error> {
        let data = self
            .state
            .lock()
            .unwrap()
            .blobs
            .get(&digest)
            .map(|(data, _)| data.clone())
            .ok_or_else(|| tonic::Status::not_found(digest.to_string()))?;
        let len = data.len() as u64;
        if offset > len {
            return Err(tonic::Status::out_of_range("read past the end"));
        }
        let end = size.map_or(len, |size| (offset + size).min(len));
        // One chunk larger than READ_CHUNK_SIZE, which the wrapper splits.
        let data = data.slice(offset as usize..end as usize);
        Ok(stream::iter([Ok(data)]).boxed())
    }

    async fn status(&self, r#ref: String) -> Result<Status, Self::Error> {
        let state = self.state.lock().unwrap();
        state
            .ingests
            .get(&r#ref)
            .map(|ingest| ingest.status(&r#ref))
            .ok_or_else(|| tonic::Status::not_found(r#ref))
    }

    async fn list_statuses(&self, _filters: Vec<String>) -> Result<Vec<Status>, Self::Error> {
        let state = self.state.lock().unwrap();
        Ok(state.ingests.iter().map(|(r, i)| i.status(r)).collect())
    }

    async fn writer(
        &self,
        r#ref: String,
        total: Option<u64>,
        expected: Option<Digest>,
    ) -> Result<Self::Writer, Self::Error> {
        let mut state = self.state.lock().unwrap();
        if let Some(expected) = &expected
            && state.blobs.contains_key(expected)
        {
            return Err(tonic::Status::already_exists(expected.to_string()));
        }
        if !state.locked.insert(r#ref.clone()) {
            return Err(tonic::Status::unavailable(format!("ref {} locked", r#ref)));
        }
        let now = SystemTime::now();
        let ingest = state.ingests.entry(r#ref.clone()).or_insert(Ingest {
            data: Vec::new(),
            total: 0,
            started_at: now,
            updated_at: now,
        });
        if let Some(total) = total {
            ingest.total = total;
        }
        let mut digester = Digester::new();
        digester.update(&ingest.data);
        Ok(MemWriter {
            state: self.state.clone(),
            r#ref,
            digester,
        })
    }

    async fn abort(&self, r#ref: String) -> Result<(), Self::Error> {
        self.state
            .lock()
            .unwrap()
            .ingests
            .remove(&r#ref)
            .map(|_| ())
            .ok_or_else(|| tonic::Status::not_found(r#ref))
    }

    async fn cleanup(&self) -> Result<(), Self::Error> {
        self.state.lock().unwrap().cleanups += 1;
        Ok(())
    }
}

struct Harness {
    store: MemStore,
    channel: Channel,
    _dir: tempfile::TempDir,
}

impl Harness {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("content.sock");
        let store = MemStore::default();
        let listener = UnixListener::bind(&path).unwrap();
        let shared = Arc::new(store.clone());
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(server(shared))
                .serve_with_incoming(UnixListenerStream::new(listener)),
        );
        let channel = containerd_client::connect(&path).await.unwrap();
        Harness {
            store,
            channel,
            _dir: dir,
        }
    }

    fn client(&self) -> ContentClient<Channel> {
        ContentClient::new(self.channel.clone())
            .max_decoding_message_size(MAX_MESSAGE_SIZE)
            .max_encoding_message_size(MAX_MESSAGE_SIZE)
    }

    /// Sends the requests over one Write stream and collects the responses
    /// until the stream ends or fails.
    async fn write(
        &self,
        requests: Vec<WriteContentRequest>,
    ) -> (Vec<WriteContentResponse>, Option<tonic::Status>) {
        let mut responses = Vec::new();
        let mut stream = match self.client().write(stream::iter(requests)).await {
            Ok(r) => r.into_inner(),
            Err(err) => return (responses, Some(err)),
        };
        loop {
            match stream.message().await {
                Ok(Some(resp)) => responses.push(resp),
                Ok(None) => return (responses, None),
                Err(err) => return (responses, Some(err)),
            }
        }
    }

    async fn read(
        &self,
        digest: &Digest,
        offset: i64,
        size: i64,
    ) -> Result<Vec<(i64, usize, u8)>, tonic::Status> {
        let mut stream = self
            .client()
            .read(ReadContentRequest {
                digest: digest.to_string(),
                offset,
                size,
            })
            .await?
            .into_inner();
        let mut chunks = Vec::new();
        while let Some(resp) = stream.message().await? {
            chunks.push((
                resp.offset,
                resp.data.len(),
                resp.data.first().copied().unwrap_or(0),
            ));
        }
        Ok(chunks)
    }
}

fn stat(r#ref: &str, total: usize, expected: &str) -> WriteContentRequest {
    WriteContentRequest {
        action: WriteAction::Stat.into(),
        r#ref: r#ref.to_string(),
        total: total as i64,
        expected: expected.to_string(),
        ..Default::default()
    }
}

fn write(offset: usize, data: &[u8]) -> WriteContentRequest {
    WriteContentRequest {
        action: WriteAction::Write.into(),
        offset: offset as i64,
        data: data.to_vec(),
        ..Default::default()
    }
}

fn commit(offset: usize, total: usize, expected: &Digest) -> WriteContentRequest {
    WriteContentRequest {
        action: WriteAction::Commit.into(),
        offset: offset as i64,
        total: total as i64,
        expected: expected.to_string(),
        ..Default::default()
    }
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i / MIB) as u8 + 1).collect()
}

#[tokio::test]
async fn writes_content_the_way_containerd_does() {
    let h = Harness::new().await;
    let data = pattern(20 * MIB + 3);
    let digest = Digest::of(&data);
    // containerd's proxy writes in chunks of half its message limit.
    let chunk = MAX_MESSAGE_SIZE / 2;

    let mut requests = vec![stat("layer", data.len(), "")];
    for (i, part) in data.chunks(chunk).enumerate() {
        requests.push(write(i * chunk, part));
    }
    requests.push(commit(data.len(), data.len(), &digest));
    let (responses, err) = h.write(requests).await;
    assert!(err.is_none(), "{err:?}");

    // Every response carries the absolute offset and the running digest,
    // which containerd reads back after committing.
    assert_eq!(responses.len(), 5);
    assert_eq!(responses[0].offset, 0);
    assert_eq!(responses[0].total, data.len() as i64);
    assert_eq!(responses[0].digest, Digest::of(b"").to_string());
    assert_eq!(responses[1].offset, chunk as i64);
    assert_eq!(responses[1].digest, Digest::of(&data[..chunk]).to_string());
    assert_eq!(responses[3].offset, data.len() as i64);
    assert_eq!(responses[4].action, i32::from(WriteAction::Commit));
    assert_eq!(responses[4].offset, data.len() as i64);
    assert_eq!(responses[4].digest, digest.to_string());

    let info = h
        .client()
        .info(InfoRequest {
            digest: digest.to_string(),
        })
        .await
        .unwrap()
        .into_inner()
        .info
        .unwrap();
    assert_eq!(info.size, data.len() as i64);
    assert!(h.store.state.lock().unwrap().ingests.is_empty());
}

#[tokio::test]
async fn reads_in_bounded_chunks_with_relative_offsets() {
    let h = Harness::new().await;
    let data = pattern(3 * MIB + 5);
    let digest = h.store.insert(&data);

    let chunks = h.read(&digest, 0, 0).await.unwrap();
    assert_eq!(
        chunks,
        vec![
            (0, READ_CHUNK_SIZE, 1),
            (MIB as i64, READ_CHUNK_SIZE, 2),
            (2 * MIB as i64, READ_CHUNK_SIZE, 3),
            (3 * MIB as i64, 5, 4),
        ]
    );

    // A range starting inside the content reports offsets from its start,
    // as containerd's content service does.
    let chunks = h.read(&digest, MIB as i64 + 10, 20).await.unwrap();
    assert_eq!(chunks, vec![(0, 20, 2)]);

    // A negative offset reads from the start and a size past the end is
    // clamped.
    let chunks = h.read(&digest, -1, 100 * MIB as i64).await.unwrap();
    assert_eq!(chunks.iter().map(|c| c.1).sum::<usize>(), data.len());

    let err = h.read(&digest, data.len() as i64 + 1, 0).await.unwrap_err();
    assert_eq!(err.code(), Code::OutOfRange);
}

#[tokio::test]
async fn resumes_an_ingest_after_the_stream_closes() {
    let h = Harness::new().await;
    let data = pattern(3 * MIB);
    let digest = Digest::of(&data);

    let (_, err) = h
        .write(vec![stat("resume", data.len(), ""), write(0, &data[..MIB])])
        .await;
    assert!(err.is_none(), "{err:?}");

    let status = h
        .client()
        .status(StatusRequest {
            r#ref: "resume".into(),
        })
        .await
        .unwrap()
        .into_inner()
        .status
        .unwrap();
    assert_eq!(status.offset, MIB as i64);
    assert_eq!(status.total, data.len() as i64);

    let (responses, err) = h
        .write(vec![
            stat("resume", data.len(), ""),
            write(MIB, &data[MIB..]),
            commit(data.len(), data.len(), &digest),
        ])
        .await;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(responses[0].offset, MIB as i64);
    assert_eq!(responses[0].digest, Digest::of(&data[..MIB]).to_string());
    assert_eq!(responses[2].digest, digest.to_string());
}

#[tokio::test]
async fn restarting_at_offset_zero_truncates() {
    let h = Harness::new().await;
    let (_, err) = h
        .write(vec![stat("restart", 0, ""), write(0, b"stale data")])
        .await;
    assert!(err.is_none(), "{err:?}");

    let digest = Digest::of(b"fresh");
    let (responses, err) = h
        .write(vec![
            stat("restart", 0, ""),
            write(0, b"fresh"),
            commit(5, 5, &digest),
        ])
        .await;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(responses[0].offset, 10);
    assert_eq!(responses[1].offset, 5);
    assert_eq!(responses[2].digest, digest.to_string());
}

#[tokio::test]
async fn rejects_a_write_at_the_wrong_offset() {
    let h = Harness::new().await;
    let (responses, err) = h
        .write(vec![
            stat("offset", 0, ""),
            write(0, b"abc"),
            write(7, b"def"),
        ])
        .await;
    assert_eq!(responses.len(), 2);
    assert_eq!(err.unwrap().code(), Code::OutOfRange);
}

#[tokio::test]
async fn reports_content_that_already_exists() {
    let h = Harness::new().await;
    let digest = h.store.insert(b"exists");

    // Expected content found when the writer opens.
    let (_, err) = h.write(vec![stat("exists", 6, &digest.to_string())]).await;
    assert_eq!(err.unwrap().code(), Code::AlreadyExists);

    // Expected content found on a later message aborts the ingest.
    let (responses, err) = h
        .write(vec![
            stat("late", 0, ""),
            write(0, b"exi"),
            WriteContentRequest {
                expected: digest.to_string(),
                ..write(3, b"sts")
            },
        ])
        .await;
    assert_eq!(responses.len(), 2);
    assert_eq!(err.unwrap().code(), Code::AlreadyExists);
    assert!(!h.store.state.lock().unwrap().ingests.contains_key("late"));

    // A commit of content which exists reports it as the store does.
    let (_, err) = h
        .write(vec![
            stat("again", 0, ""),
            write(0, b"exists"),
            commit(6, 6, &digest),
        ])
        .await;
    assert_eq!(err.unwrap().code(), Code::AlreadyExists);
}

#[tokio::test]
async fn rejects_a_commit_which_does_not_match() {
    let h = Harness::new().await;
    let (_, err) = h
        .write(vec![
            stat("mismatch", 0, ""),
            write(0, b"abc"),
            commit(3, 3, &Digest::of(b"abd")),
        ])
        .await;
    assert_eq!(err.unwrap().code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn requires_a_ref_and_valid_fields() {
    let h = Harness::new().await;
    let (_, err) = h.write(vec![stat("", 0, "")]).await;
    assert_eq!(err.unwrap().code(), Code::InvalidArgument);

    let (_, err) = h.write(vec![stat("bad", 0, "md5:00")]).await;
    assert_eq!(err.unwrap().code(), Code::InvalidArgument);

    let (_, err) = h
        .write(vec![WriteContentRequest {
            action: 7,
            ..stat("action", 0, "")
        }])
        .await;
    assert_eq!(err.unwrap().code(), Code::InvalidArgument);

    let err = h
        .client()
        .info(InfoRequest {
            digest: "sha256:short".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn a_second_writer_on_a_ref_is_unavailable() {
    let h = Harness::new().await;
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    tx.send(stat("busy", 0, "")).await.unwrap();
    let mut first = h
        .client()
        .write(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    first.message().await.unwrap().unwrap();

    let (_, err) = h.write(vec![stat("busy", 0, "")]).await;
    assert_eq!(err.unwrap().code(), Code::Unavailable);

    // Closing the first stream releases the ref.
    drop(tx);
    assert!(first.message().await.unwrap().is_none());
    let (_, err) = h.write(vec![stat("busy", 0, "")]).await;
    assert!(err.is_none(), "{err:?}");
}

#[tokio::test]
async fn lists_content_in_batches() {
    let h = Harness::new().await;
    for i in 0..250u32 {
        h.store.insert(&i.to_be_bytes());
    }
    let mut stream = h
        .client()
        .list(ListContentRequest::default())
        .await
        .unwrap()
        .into_inner();
    let mut batches = Vec::new();
    while let Some(resp) = stream.message().await.unwrap() {
        batches.push(resp.info.len());
    }
    assert_eq!(batches, vec![100, 100, 50]);
}

#[tokio::test]
async fn manages_ingests_and_content() {
    let h = Harness::new().await;
    let (_, err) = h.write(vec![stat("one", 0, ""), write(0, b"1")]).await;
    assert!(err.is_none(), "{err:?}");
    let (_, err) = h.write(vec![stat("two", 0, "")]).await;
    assert!(err.is_none(), "{err:?}");

    let mut refs: Vec<String> = h
        .client()
        .list_statuses(ListStatusesRequest::default())
        .await
        .unwrap()
        .into_inner()
        .statuses
        .into_iter()
        .map(|s| s.r#ref)
        .collect();
    refs.sort();
    assert_eq!(refs, ["one", "two"]);

    h.client()
        .abort(AbortRequest {
            r#ref: "one".into(),
        })
        .await
        .unwrap();
    let err = h
        .client()
        .abort(AbortRequest {
            r#ref: "one".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    let digest = h.store.insert(b"delete me");
    h.client()
        .delete(DeleteContentRequest {
            digest: digest.to_string(),
        })
        .await
        .unwrap();
    let err = h
        .client()
        .info(InfoRequest {
            digest: digest.to_string(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn serves_cleanup() {
    let h = Harness::new().await;
    // containerd-client's bindings predate Cleanup.
    CleanupClient::new(h.channel.clone())
        .cleanup(CleanupRequest {})
        .await
        .unwrap();
    assert_eq!(h.store.state.lock().unwrap().cleanups, 1);
}

#[test]
fn write_request_data_is_bytes() {
    // The generated request uses Bytes, so a received chunk reaches the
    // store without a copy.
    let req = containerd_content::api::content::v1::WriteContentRequest::default();
    let _: &Bytes = &req.data;
}
