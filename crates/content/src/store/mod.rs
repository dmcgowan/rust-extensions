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

//! The store: blobs stored once and linked into holders.
//!
//! ```text
//! <state>/
//!   lock                       flock, one process per state directory
//!   blobs/sha256/<hex>         every blob, read-only
//!   root/                      the root endpoint
//!     endpoint.json            its record
//!     blobs/sha256/<hex>       hardlinks: the content the endpoint holds
//!     ingest/<sha256(ref)>/    ingests
//!     endpoints/<id>/          child endpoints, the same layout
//!   trash/                     removed directories awaiting deletion
//! ```
//!
//! A blob's link count minus one is the number of holders linking it. Only
//! the filesystem decides whether a blob may be deleted.
//!
//! Every method blocks; async callers run them on a blocking thread.

use std::{
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
    time::SystemTime,
};

use nix::fcntl::{Flock, FlockArg};

pub mod error;
mod fsutil;
mod ingest;
mod locks;
pub mod tree;

pub use error::{Error, Result};
pub use ingest::{IngestStatus, IngestWriter};
pub use tree::{EndpointRecord, EndpointSpec, Node, Policy, Tree};

use self::{
    error::IoContext,
    locks::{DigestLocks, IngestLocks},
};
use crate::Digest;

/// Identifies a holder: an endpoint's view or a peer holding.
pub type HolderId = u64;

/// The holder id of the root endpoint.
pub const ROOT: HolderId = 0;

/// Information about a blob a holder links.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobInfo {
    pub digest: Digest,
    pub size: u64,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
}

/// Store configuration.
#[derive(Debug, Clone)]
pub struct Config {
    /// The state directory. Everything the store keeps is under it, on one
    /// filesystem.
    pub state: PathBuf,
    /// The sharing policy of the root endpoint when it is created.
    pub root_policy: Policy,
    /// How deep endpoints may be nested below the root.
    pub max_depth: usize,
}

impl Config {
    pub fn new(state: impl Into<PathBuf>) -> Self {
        Config {
            state: state.into(),
            root_policy: Policy::Shared,
            max_depth: 8,
        }
    }
}

/// A directory of links to blobs, with the ingests that write into it.
#[derive(Debug, Clone)]
pub struct Holder {
    pub id: HolderId,
    pub dir: PathBuf,
}

impl Holder {
    /// The holder's blobs directory, in containerd's local layout.
    pub fn blobs_dir(&self) -> PathBuf {
        self.dir.join("blobs")
    }

    fn blob_path(&self, digest: &Digest) -> PathBuf {
        self.dir
            .join("blobs")
            .join(digest.algorithm())
            .join(digest.hex())
    }
}

struct Inner {
    state: PathBuf,
    tree: RwLock<Tree>,
    digest_locks: DigestLocks,
    ingest_locks: IngestLocks,
    trash_seq: AtomicU64,
    _lock: Flock<fs::File>,
}

/// A content store. Cheap to clone.
#[derive(Clone)]
pub struct Store {
    inner: Arc<Inner>,
}

impl Store {
    /// Opens the store in `config.state`, creating it if needed.
    pub fn open(config: Config) -> Result<Store> {
        let state = &config.state;
        fs::create_dir_all(state).at(state)?;
        let lock_path = state.join("lock");
        let lock_file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)
            .at(&lock_path)?;
        let lock = Flock::lock(lock_file, FlockArg::LockExclusiveNonblock).map_err(|(_, e)| {
            Error::Unavailable(format!(
                "{} is in use by another process: {e}",
                state.display()
            ))
        })?;

        for dir in [
            state.join("blobs").join("sha256"),
            state.join("trash"),
            state.join("root").join("blobs").join("sha256"),
            state.join("root").join("ingest"),
        ] {
            fs::create_dir_all(&dir).at(&dir)?;
        }
        // Hardlinks and renames need one filesystem.
        let dev = fsutil::device(state)?;
        for dir in [state.join("blobs"), state.join("trash"), state.join("root")] {
            if fsutil::device(&dir)? != dev {
                return Err(Error::FailedPrecondition(format!(
                    "{} is not on the same filesystem as {}",
                    dir.display(),
                    state.display()
                )));
            }
        }

        let (tree, orphans) =
            Tree::load(&state.join("root"), config.root_policy, config.max_depth)?;
        let store = Store {
            inner: Arc::new(Inner {
                state: state.clone(),
                tree: RwLock::new(tree),
                digest_locks: DigestLocks::new(),
                ingest_locks: IngestLocks::default(),
                trash_seq: AtomicU64::new(0),
                _lock: lock,
            }),
        };
        for orphan in orphans {
            log::warn!("removing incomplete endpoint {}", orphan.display());
            let trash = store.trash_path();
            fs::rename(&orphan, &trash).at(&orphan)?;
        }
        store.empty_trash()?;
        Ok(store)
    }

    /// Runs `f` with the endpoint tree.
    pub fn with_tree<T>(&self, f: impl FnOnce(&Tree) -> T) -> T {
        f(&self.inner.tree.read().unwrap())
    }

    /// The holder of endpoint `id`.
    pub fn holder(&self, id: HolderId) -> Result<Holder> {
        self.with_tree(|tree| {
            tree.get(id).map(|node| Holder {
                id,
                dir: node.dir.clone(),
            })
        })
    }

    /// Creates the endpoint `id` under `parent`.
    pub fn create_endpoint(&self, parent: HolderId, id: &str, spec: EndpointSpec) -> Result<Node> {
        let mut tree = self.inner.tree.write().unwrap();
        tree.create(parent, id, spec).cloned()
    }

    pub fn state(&self) -> &Path {
        &self.inner.state
    }

    /// The root endpoint's holder.
    pub fn root(&self) -> Holder {
        self.holder(ROOT).expect("the root endpoint exists")
    }

    fn global_path(&self, digest: &Digest) -> PathBuf {
        self.inner
            .state
            .join("blobs")
            .join(digest.algorithm())
            .join(digest.hex())
    }

    /// Links a blob into `holder`, publishing `staged` as the blob first
    /// when the blob is not stored yet. Returns whether the holder already
    /// held the content. A stored blob the holder did not hold is new
    /// content to it, whether another holder links it or it was deleted and
    /// awaits cleanup.
    fn publish(
        &self,
        holder: &Holder,
        digest: &Digest,
        _size: u64,
        staged: Option<(&fs::File, &Path)>,
    ) -> Result<bool> {
        let global = self.global_path(digest);
        let view = holder.blob_path(digest);
        let _stripe = self.inner.digest_locks.lock(digest);

        let stored = match fs::symlink_metadata(&global) {
            Ok(_) => true,
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(e) => return Err(Error::io(&global, e)),
        };
        let mut held = false;
        if !stored {
            let Some((file, path)) = staged else {
                return Err(Error::NotFound(digest.to_string()));
            };
            ingest::seal(file, path)?;
            fs::rename(path, &global).at(&global)?;
            fsutil::sync_dir(global.parent().unwrap())?;
        }
        match fs::hard_link(&global, &view) {
            Ok(()) => fsutil::sync_dir(view.parent().unwrap())?,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => held = true,
            Err(e) => return Err(Error::io(&view, e)),
        }
        Ok(held)
    }

    /// Returns information about a blob `holder` links. Under the shared
    /// policy, a blob the holder does not link is linked from its scope when
    /// an endpoint there holds it (§8).
    pub fn info(&self, holder: &Holder, digest: &Digest) -> Result<BlobInfo> {
        match self.held_info(holder, digest) {
            Err(e) if e.is_not_found() => {
                if self.take_from_scope(holder, digest)? {
                    self.held_info(holder, digest)
                } else {
                    Err(e)
                }
            }
            result => result,
        }
    }

    /// Links `digest` into `holder` from the first endpoint in its scope
    /// holding it. Returns whether it did.
    fn take_from_scope(&self, holder: &Holder, digest: &Digest) -> Result<bool> {
        let scope = self.with_tree(|tree| {
            let node = tree.get(holder.id)?;
            Ok::<_, Error>(match node.record.policy {
                Policy::Isolated => Vec::new(),
                Policy::Shared => tree
                    .scope(holder.id)
                    .into_iter()
                    .filter_map(|id| tree.get(id).ok().map(|n| n.dir.clone()))
                    .collect(),
            })
        })?;
        for dir in scope {
            let other = Holder { id: 0, dir };
            if fs::symlink_metadata(other.blob_path(digest)).is_ok() {
                match self.publish(holder, digest, 0, None) {
                    Ok(_) => return Ok(true),
                    // Deleted from the store since.
                    Err(e) if e.is_not_found() => return Ok(false),
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(false)
    }

    /// Returns information about a blob `holder` links, without looking in
    /// its scope.
    fn held_info(&self, holder: &Holder, digest: &Digest) -> Result<BlobInfo> {
        let path = holder.blob_path(digest);
        let meta = fs::metadata(&path).map_err(|e| Error::io_or_not_found(&path, digest, e))?;
        Ok(BlobInfo {
            digest: digest.clone(),
            size: meta.len(),
            created_at: fsutil::mtime(&meta),
            updated_at: fsutil::mtime(&meta),
        })
    }

    /// Lists the blobs `holder` links.
    pub fn list(&self, holder: &Holder) -> Result<Vec<BlobInfo>> {
        let dir = holder.blobs_dir().join("sha256");
        let mut infos = Vec::new();
        for entry in fs::read_dir(&dir).at(&dir)? {
            let entry = entry.at(&dir)?;
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            let Ok(digest) = Digest::parse(&format!("sha256:{name}")) else {
                continue;
            };
            match self.info(holder, &digest) {
                Ok(info) => infos.push(info),
                // Deleted while listing.
                Err(e) if e.is_not_found() => {}
                Err(e) => return Err(e),
            }
        }
        Ok(infos)
    }

    /// Opens a blob `holder` links for reading.
    pub fn open_blob(&self, holder: &Holder, digest: &Digest) -> Result<(fs::File, u64)> {
        let path = holder.blob_path(digest);
        let file = fs::File::open(&path).map_err(|e| Error::io_or_not_found(&path, digest, e))?;
        let len = file.metadata().at(&path)?.len();
        Ok((file, len))
    }

    /// Removes a blob from `holder`, and deletes the blob when no holder
    /// links it any more.
    pub fn delete(&self, holder: &Holder, digest: &Digest) -> Result<()> {
        let view = holder.blob_path(digest);
        let global = self.global_path(digest);
        let _stripe = self.inner.digest_locks.lock(digest);
        fs::remove_file(&view).map_err(|e| Error::io_or_not_found(&view, digest, e))?;
        // Deleted content must not come back after a restart.
        fsutil::sync_dir(view.parent().unwrap())?;
        match fs::metadata(&global) {
            Ok(meta) if meta.nlink() == 1 => fs::remove_file(&global).at(&global),
            Ok(_) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::io(&global, e)),
        }
    }

    /// Opens or resumes the ingest `ref` of `holder`.
    ///
    /// Expected content the holder already links returns AlreadyExists, and
    /// an ingest open in another writer returns Unavailable.
    pub fn writer(
        &self,
        holder: &Holder,
        r#ref: &str,
        total: Option<u64>,
        expected: Option<&Digest>,
    ) -> Result<IngestWriter> {
        if r#ref.is_empty() {
            return Err(Error::InvalidArgument("ref must not be empty".into()));
        }
        if let Some(expected) = expected
            && fs::symlink_metadata(holder.blob_path(expected)).is_ok()
        {
            return Err(Error::AlreadyExists(expected.to_string()));
        }
        let guard = self.inner.ingest_locks.lock(holder.id, r#ref)?;
        IngestWriter::open(
            self.clone(),
            holder.clone(),
            r#ref.to_string(),
            total,
            guard,
        )
    }

    /// Returns the status of the ingest `ref` of `holder`.
    pub fn status(&self, holder: &Holder, r#ref: &str) -> Result<IngestStatus> {
        ingest::read_status(&ingest::ingest_dir(holder, r#ref))?
            .ok_or_else(|| Error::NotFound(format!("ingest {}", r#ref)))
    }

    /// Lists the ingests of `holder`.
    pub fn statuses(&self, holder: &Holder) -> Result<Vec<IngestStatus>> {
        let dir = holder.dir.join("ingest");
        let mut statuses = Vec::new();
        for entry in fs::read_dir(&dir).at(&dir)? {
            let entry = entry.at(&dir)?;
            match ingest::read_status(&entry.path()) {
                Ok(Some(status)) => statuses.push(status),
                // Incomplete, or removed while listing.
                Ok(None) => {}
                Err(Error::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        Ok(statuses)
    }

    /// Aborts the ingest `ref` of `holder`, discarding its data.
    pub fn abort(&self, holder: &Holder, r#ref: &str) -> Result<()> {
        let dir = ingest::ingest_dir(holder, r#ref);
        let trash = self.trash_path();
        fs::rename(&dir, &trash)
            .map_err(|e| Error::io_or_not_found(&dir, format!("ingest {}", r#ref), e))?;
        // An aborted ingest must not come back after a restart.
        fsutil::sync_dir(dir.parent().unwrap())?;
        fsutil::remove_tree(&trash)
    }

    fn trash_path(&self) -> PathBuf {
        let seq = self.inner.trash_seq.fetch_add(1, Ordering::Relaxed);
        self.inner
            .state
            .join("trash")
            .join(format!("{}-{seq}", fsutil::encode_time(SystemTime::now())))
    }

    fn empty_trash(&self) -> Result<()> {
        let trash = self.inner.state.join("trash");
        for entry in fs::read_dir(&trash).at(&trash)? {
            fsutil::remove_tree(&entry.at(&trash)?.path())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
