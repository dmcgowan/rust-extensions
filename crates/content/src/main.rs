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

//! Serves a content store to containerd as a proxy plugin.
//!
//! ```text
//! containerd-content --address <socket> --state <dir>
//! ```
//!
//! Blobs are stored in containerd's local layout under `<dir>/root/blobs`, which
//! containerd can read directly when configured with `exports.blobs`. Ingests
//! are kept in memory and can be resumed until the process exits.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::SystemTime,
};

use containerd_content::{
    server, Bytes, ContentStore, ContentWriter, Digest, Digester, Info, Status, READ_CHUNK_SIZE,
};
use futures::{stream::BoxStream, StreamExt};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

fn io_status(err: std::io::Error) -> tonic::Status {
    if err.kind() == std::io::ErrorKind::NotFound {
        tonic::Status::not_found(err.to_string())
    } else {
        tonic::Status::internal(err.to_string())
    }
}

/// Committed blobs in containerd's local layout, and the files ingests are
/// staged in.
#[derive(Clone)]
struct Blobs {
    root: PathBuf,
    staging: PathBuf,
    next: Arc<AtomicU64>,
}

impl Blobs {
    async fn open(state: &Path) -> std::io::Result<Self> {
        let blobs = Blobs {
            root: state.join("root").join("blobs"),
            staging: state.join("staging"),
            next: Arc::default(),
        };
        tokio::fs::create_dir_all(blobs.root.join("sha256")).await?;
        // Staged files only live as long as the process.
        let _ = tokio::fs::remove_dir_all(&blobs.staging).await;
        tokio::fs::create_dir_all(&blobs.staging).await?;
        Ok(blobs)
    }

    fn path(&self, digest: &Digest) -> PathBuf {
        self.root.join(digest.algorithm()).join(digest.hex())
    }

    async fn stage(&self) -> std::io::Result<Staged> {
        let path = self
            .staging
            .join(self.next.fetch_add(1, Ordering::Relaxed).to_string());
        let file = tokio::fs::File::create(&path).await?;
        Ok(Staged { file, path })
    }
}

/// A file an ingest is written to, removed when dropped.
struct Staged {
    file: tokio::fs::File,
    path: PathBuf,
}

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// An ingest between writers.
struct Ingest {
    /// Taken by the writer while the ingest is open.
    staged: Option<Staged>,
    digester: Digester,
    total: u64,
    started_at: SystemTime,
    updated_at: SystemTime,
}

impl Ingest {
    fn status(&self, r#ref: &str) -> Status {
        Status {
            r#ref: r#ref.to_string(),
            offset: self.digester.len(),
            total: self.total,
            started_at: self.started_at,
            updated_at: self.updated_at,
            expected: None,
        }
    }
}

type Ingests = Arc<Mutex<HashMap<String, Ingest>>>;

#[derive(Clone)]
struct Store {
    blobs: Blobs,
    ingests: Ingests,
}

impl Store {
    /// Takes an existing ingest for a new writer.
    fn resume(&self, r#ref: &str, total: Option<u64>) -> Result<Option<Writer>, tonic::Status> {
        let mut ingests = self.ingests.lock().unwrap();
        let Some(ingest) = ingests.get_mut(r#ref) else {
            return Ok(None);
        };
        let staged = ingest
            .staged
            .take()
            .ok_or_else(|| tonic::Status::unavailable(format!("ref {} locked", r#ref)))?;
        Ok(Some(Writer {
            store: self.clone(),
            r#ref: r#ref.to_string(),
            staged: Some(staged),
            digester: ingest.digester.clone(),
            total: total.unwrap_or(ingest.total),
            started_at: ingest.started_at,
            updated_at: ingest.updated_at,
        }))
    }
}

struct Writer {
    store: Store,
    r#ref: String,
    staged: Option<Staged>,
    digester: Digester,
    total: u64,
    started_at: SystemTime,
    updated_at: SystemTime,
}

impl Drop for Writer {
    fn drop(&mut self) {
        // Hand the ingest back for a later writer, unless it was aborted.
        let mut ingests = self.store.ingests.lock().unwrap();
        if let Some(ingest) = ingests.get_mut(&self.r#ref) {
            ingest.staged = self.staged.take();
            ingest.digester = self.digester.clone();
            ingest.total = self.total;
            ingest.updated_at = self.updated_at;
        }
    }
}

#[tonic::async_trait]
impl ContentWriter for Writer {
    type Error = tonic::Status;

    fn status(&self) -> Status {
        Status {
            r#ref: self.r#ref.clone(),
            offset: self.digester.len(),
            total: self.total,
            started_at: self.started_at,
            updated_at: self.updated_at,
            expected: None,
        }
    }

    fn digest(&self) -> Digest {
        self.digester.clone().digest()
    }

    async fn write(&mut self, data: Bytes) -> Result<u64, Self::Error> {
        let staged = self
            .staged
            .as_mut()
            .expect("writer has a file until committed");
        staged.file.write_all(&data).await.map_err(io_status)?;
        self.digester.update(&data);
        self.updated_at = SystemTime::now();
        Ok(self.digester.len())
    }

    async fn truncate(&mut self, size: u64) -> Result<(), Self::Error> {
        if size != 0 {
            return Err(tonic::Status::invalid_argument("only truncation to 0"));
        }
        let staged = self
            .staged
            .as_mut()
            .expect("writer has a file until committed");
        staged.file.set_len(0).await.map_err(io_status)?;
        staged
            .file
            .seek(std::io::SeekFrom::Start(0))
            .await
            .map_err(io_status)?;
        self.digester = Digester::new();
        self.updated_at = SystemTime::now();
        Ok(())
    }

    async fn set_total(&mut self, total: u64) -> Result<(), Self::Error> {
        self.total = total;
        Ok(())
    }

    async fn commit(
        mut self,
        size: u64,
        expected: Option<Digest>,
        _labels: HashMap<String, String>,
    ) -> Result<Digest, Self::Error> {
        // A failed commit leaves the ingest to be resumed or aborted.
        if size != 0 && size != self.digester.len() {
            return Err(tonic::Status::failed_precondition(format!(
                "unexpected commit size {}, expected {size}",
                self.digester.len()
            )));
        }
        let digest = self.digester.clone().digest();
        if let Some(expected) = &expected
            && *expected != digest
        {
            return Err(tonic::Status::failed_precondition(format!(
                "unexpected commit digest {digest}, expected {expected}"
            )));
        }

        let mut staged = self
            .staged
            .take()
            .expect("writer has a file until committed");
        self.store.ingests.lock().unwrap().remove(&self.r#ref);
        let target = self.store.blobs.path(&digest);
        if tokio::fs::try_exists(&target).await.map_err(io_status)? {
            return Err(tonic::Status::already_exists(format!("{digest} exists")));
        }
        staged.file.sync_all().await.map_err(io_status)?;
        tokio::fs::rename(&staged.path, &target)
            .await
            .map_err(io_status)?;
        // The file is in place, so it must not be removed when dropped.
        staged.path = PathBuf::new();
        std::fs::File::open(&target)
            .and_then(|f| f.set_modified(SystemTime::now()))
            .map_err(io_status)?;
        Ok(digest)
    }
}

#[tonic::async_trait]
impl ContentStore for Store {
    type Error = tonic::Status;
    type Writer = Writer;
    type InfoStream = BoxStream<'static, Result<Info, tonic::Status>>;
    type ReadStream = BoxStream<'static, Result<Bytes, tonic::Status>>;

    async fn info(&self, digest: Digest) -> Result<Info, Self::Error> {
        let meta = tokio::fs::metadata(self.blobs.path(&digest))
            .await
            .map_err(io_status)?;
        let modified = meta.modified().map_err(io_status)?;
        Ok(Info {
            digest,
            size: meta.len(),
            created_at: modified,
            updated_at: modified,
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
        let mut digests = Vec::new();
        let mut dir = tokio::fs::read_dir(self.blobs.root.join("sha256"))
            .await
            .map_err(io_status)?;
        while let Some(entry) = dir.next_entry().await.map_err(io_status)? {
            if let Some(name) = entry.file_name().to_str()
                && let Ok(digest) = Digest::parse(&format!("sha256:{name}"))
            {
                digests.push(digest);
            }
        }
        let store = self.clone();
        Ok(futures::stream::iter(digests)
            .then(move |digest| {
                let store = store.clone();
                async move { store.info(digest).await }
            })
            .boxed())
    }

    async fn delete(&self, digest: Digest) -> Result<(), Self::Error> {
        tokio::fs::remove_file(self.blobs.path(&digest))
            .await
            .map_err(io_status)
    }

    async fn read(
        &self,
        digest: Digest,
        offset: u64,
        size: Option<u64>,
    ) -> Result<Self::ReadStream, Self::Error> {
        let mut file = tokio::fs::File::open(self.blobs.path(&digest))
            .await
            .map_err(io_status)?;
        let len = file.metadata().await.map_err(io_status)?.len();
        if offset > len {
            return Err(tonic::Status::out_of_range(format!(
                "read at {offset} past content length {len}"
            )));
        }
        let mut remaining = size.map_or(len - offset, |size| size.min(len - offset));
        file.seek(std::io::SeekFrom::Start(offset))
            .await
            .map_err(io_status)?;
        Ok(async_stream::try_stream! {
            while remaining > 0 {
                let mut buf = vec![0; READ_CHUNK_SIZE.min(remaining as usize)];
                let n = file.read(&mut buf).await.map_err(io_status)?;
                if n == 0 {
                    Err(tonic::Status::data_loss("content ended early"))?;
                }
                buf.truncate(n);
                remaining -= n as u64;
                yield Bytes::from(buf);
            }
        }
        .boxed())
    }

    async fn status(&self, r#ref: String) -> Result<Status, Self::Error> {
        let ingests = self.ingests.lock().unwrap();
        ingests
            .get(&r#ref)
            .map(|ingest| ingest.status(&r#ref))
            .ok_or_else(|| tonic::Status::not_found(r#ref))
    }

    async fn list_statuses(&self, _filters: Vec<String>) -> Result<Vec<Status>, Self::Error> {
        let ingests = self.ingests.lock().unwrap();
        Ok(ingests.iter().map(|(r, i)| i.status(r)).collect())
    }

    async fn writer(
        &self,
        r#ref: String,
        total: Option<u64>,
        expected: Option<Digest>,
    ) -> Result<Self::Writer, Self::Error> {
        if let Some(expected) = &expected
            && tokio::fs::try_exists(self.blobs.path(expected))
                .await
                .map_err(io_status)?
        {
            return Err(tonic::Status::already_exists(expected.to_string()));
        }
        if let Some(writer) = self.resume(&r#ref, total)? {
            return Ok(writer);
        }
        let staged = self.blobs.stage().await.map_err(io_status)?;
        let now = SystemTime::now();
        let mut ingests = self.ingests.lock().unwrap();
        if ingests.contains_key(&r#ref) {
            // Another writer opened the ref while the file was created.
            return Err(tonic::Status::unavailable(format!("ref {} locked", r#ref)));
        }
        ingests.insert(
            r#ref.clone(),
            Ingest {
                staged: None,
                digester: Digester::new(),
                total: total.unwrap_or(0),
                started_at: now,
                updated_at: now,
            },
        );
        Ok(Writer {
            store: self.clone(),
            r#ref,
            staged: Some(staged),
            digester: Digester::new(),
            total: total.unwrap_or(0),
            started_at: now,
            updated_at: now,
        })
    }

    async fn abort(&self, r#ref: String) -> Result<(), Self::Error> {
        self.ingests
            .lock()
            .unwrap()
            .remove(&r#ref)
            .map(|_| ())
            .ok_or_else(|| tonic::Status::not_found(r#ref))
    }
}

/// Parses `--address <socket> --state <dir>`.
fn parse_args() -> Result<(String, PathBuf), Box<dyn std::error::Error>> {
    let usage = "usage: containerd-content --address <socket> --state <dir>";
    let (mut address, mut state) = (None, None);
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--address" => address = args.next(),
            "--state" => state = args.next().map(PathBuf::from),
            _ => return Err(usage.into()),
        }
    }
    match (address, state) {
        (Some(address), Some(state)) => Ok((address, state)),
        _ => Err(usage.into()),
    }
}

#[cfg(unix)]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use tokio::net::UnixListener;
    use tokio_stream::wrappers::UnixListenerStream;

    simple_logger::SimpleLogger::new()
        .with_level(log::LevelFilter::Info)
        .init()?;

    let (socket, state) = parse_args()?;
    let store = Arc::new(Store {
        blobs: Blobs::open(&state).await?,
        ingests: Ingests::default(),
    });

    let _ = std::fs::remove_file(&socket);
    let listener = UnixListener::bind(&socket)?;
    log::info!(
        "serving content on {socket}, blobs in {}",
        store.blobs.root.display()
    );

    tonic::transport::Server::builder()
        .add_service(server(store))
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

#[cfg(not(unix))]
fn main() {
    panic!("containerd-content only runs on unix");
}
