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
//!   index.redb                 the index (see index.rs)
//!   blobs/sha256/<hex>         every blob, read-only
//!   root/                      the root endpoint
//!     endpoint.json            its record
//!     blobs/sha256/<hex>       hardlinks: the content the endpoint holds
//!     labels/sha256/<hex>      its labels for a blob, when it has any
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
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex, RwLock, Weak,
    },
    time::{Duration, SystemTime},
};

use nix::fcntl::{Flock, FlockArg};

pub mod error;
mod fsutil;
mod gc;
mod index;
mod ingest;
mod labels;
mod locks;
mod quota;
pub mod tree;

pub use error::{Error, Result};
pub use gc::{Freed, GcConfig};
pub use index::HolderUsage;
pub use ingest::{IngestStatus, IngestWriter};
pub use labels::{Labels, MAX_LABELS, MAX_LABEL_SIZE};
pub use quota::SubtreeUsage;
pub use tree::{EndpointRecord, EndpointSpec, Node, Policy, Tree};

use self::{
    error::IoContext,
    index::{Index, Scanned},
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
    /// When the holder linked the blob or last changed its labels.
    pub updated_at: SystemTime,
    pub labels: Labels,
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
    pub gc: GcConfig,
    /// Additions fail when the filesystem has less free space than this.
    pub min_free_bytes: u64,
}

impl Config {
    pub fn new(state: impl Into<PathBuf>) -> Self {
        Config {
            state: state.into(),
            root_policy: Policy::Shared,
            max_depth: 8,
            gc: GcConfig::default(),
            min_free_bytes: 0,
        }
    }
}

/// An ingest's data being published as a blob.
pub(crate) struct Staged<'a> {
    pub file: &'a fs::File,
    pub path: &'a Path,
    /// The bytes charged to the ingest.
    pub len: u64,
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
    index: Index,
    /// Cleared when an index write fails. Lookups then use the filesystem
    /// until the index is rebuilt.
    index_trusted: AtomicBool,
    /// Set while the index is rebuilt after an unclean shutdown.
    rebuilding: AtomicBool,
    ready: (Mutex<bool>, std::sync::Condvar),
    digest_locks: DigestLocks,
    ingest_locks: IngestLocks,
    pending: Arc<gc::Pending>,
    gc: GcConfig,
    quota: Mutex<quota::Quota>,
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
        let index_path = state.join("index.redb");
        // A new store has nothing to rebuild.
        let fresh = !index_path.exists()
            && fs::read_dir(state.join("blobs").join("sha256"))
                .at(state)?
                .next()
                .is_none();
        let (index, clean) = Index::open(&index_path)?;
        let clean = clean || fresh;
        let store = Store {
            inner: Arc::new(Inner {
                state: state.clone(),
                tree: RwLock::new(tree),
                index,
                index_trusted: AtomicBool::new(true),
                rebuilding: AtomicBool::new(false),
                ready: (Mutex::new(clean), std::sync::Condvar::new()),
                digest_locks: DigestLocks::new(),
                ingest_locks: IngestLocks::default(),
                pending: Arc::default(),
                gc: config.gc.clone(),
                quota: Mutex::new(quota::Quota::new(state.clone(), config.min_free_bytes)),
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
        if clean {
            store.load_quota()?;
        } else {
            store.start_rebuild();
        }
        store.start_checkpoints();
        store.start_drainer();
        Ok(store)
    }

    /// Rebuilds the index in the background after an unclean shutdown
    /// (§12). Until it is done the store is degraded: lookups use the
    /// filesystem, and changes return Unavailable.
    fn start_rebuild(&self) {
        self.inner.index_trusted.store(false, Ordering::Relaxed);
        self.inner.rebuilding.store(true, Ordering::Relaxed);
        let store = self.clone();
        std::thread::Builder::new()
            .name("index-rebuild".into())
            .spawn(move || {
                let started = std::time::Instant::now();
                match store.rebuild().and_then(|()| store.load_quota()) {
                    Ok(()) => log::info!("index rebuilt in {:?}", started.elapsed()),
                    // Left degraded: the next start rebuilds again.
                    Err(e) => {
                        log::error!("rebuilding the index failed, the store stays read-only: {e}");
                        return;
                    }
                }
                store.inner.rebuilding.store(false, Ordering::Relaxed);
                let (lock, ready) = &store.inner.ready;
                *lock.lock().unwrap() = true;
                ready.notify_all();
            })
            .expect("spawning the rebuild");
    }

    /// Whether the store is rebuilding its index after an unclean shutdown.
    pub fn is_degraded(&self) -> bool {
        self.inner.rebuilding.load(Ordering::Relaxed)
    }

    /// Waits until a rebuild after an unclean shutdown has finished.
    pub fn wait_ready(&self) {
        let (lock, ready) = &self.inner.ready;
        let mut done = lock.lock().unwrap();
        while !*done && self.is_degraded() {
            done = ready.wait(done).unwrap();
        }
    }

    /// Fails changes while the index is being rebuilt: they could not be
    /// recorded or charged.
    fn changing(&self) -> Result<()> {
        if self.is_degraded() {
            return Err(Error::Unavailable(
                "the store is rebuilding its index after an unclean shutdown".into(),
            ));
        }
        Ok(())
    }

    /// Charges every endpoint with what it holds and writes.
    fn load_quota(&self) -> Result<()> {
        let nodes: Vec<(Holder, Option<HolderId>, u64, u64)> = self.with_tree(|tree| {
            tree.nodes()
                .map(|n| {
                    (
                        Holder {
                            id: n.id(),
                            dir: n.dir.clone(),
                        },
                        n.parent,
                        n.record.limit_bytes,
                        n.record.limit_ingests,
                    )
                })
                .collect()
        });
        let mut quota = self.inner.quota.lock().unwrap();
        for (holder, parent, bytes, ingests) in &nodes {
            quota.add(holder.id, *parent, *bytes, *ingests);
        }
        for (holder, ..) in &nodes {
            let held = self.inner.index.usage(holder.id)?.bytes;
            let statuses = self.statuses(holder)?;
            let writing: u64 = statuses.iter().map(|s| s.offset).sum();
            quota.charge(holder.id, held + writing, statuses.len() as u64, false)?;
        }
        Ok(())
    }

    /// Sets the limits of endpoint `id`. Unset limits are left as they are.
    pub fn set_limits(
        &self,
        id: HolderId,
        bytes: Option<u64>,
        ingests: Option<u64>,
    ) -> Result<Node> {
        self.changing()?;
        let mut tree = self.inner.tree.write().unwrap();
        let node = tree
            .update(id, |r| {
                if let Some(bytes) = bytes {
                    r.limit_bytes = bytes;
                }
                if let Some(ingests) = ingests {
                    r.limit_ingests = ingests;
                }
            })?
            .clone();
        self.inner
            .quota
            .lock()
            .unwrap()
            .set_limits(id, bytes, ingests);
        Ok(node)
    }

    pub(crate) fn quota(&self) -> std::sync::MutexGuard<'_, quota::Quota> {
        self.inner.quota.lock().unwrap()
    }

    /// The size accounting of endpoint `id` and its subtree.
    pub fn subtree_usage(&self, id: HolderId) -> Result<SubtreeUsage> {
        self.changing()?;
        self.inner.quota.lock().unwrap().usage(id)
    }

    /// Makes index writes durable every few seconds, until the store is
    /// dropped.
    fn start_checkpoints(&self) {
        let weak: Weak<Inner> = Arc::downgrade(&self.inner);
        std::thread::Builder::new()
            .name("index-checkpoint".into())
            .spawn(move || loop {
                std::thread::sleep(Duration::from_secs(5));
                let Some(inner) = weak.upgrade() else { return };
                if let Err(e) = inner.index.checkpoint() {
                    log::warn!("index checkpoint failed: {e}");
                }
            })
            .expect("spawning the checkpoint thread");
    }

    /// Rebuilds the index from the filesystem, and removes blobs no holder
    /// links.
    pub(crate) fn rebuild(&self) -> Result<()> {
        log::info!("rebuilding the index from {}", self.inner.state.display());
        let holders: Vec<Holder> = self.with_tree(|tree| {
            tree.nodes()
                .map(|n| Holder {
                    id: n.id(),
                    dir: n.dir.clone(),
                })
                .collect()
        });
        let mut scanned = Vec::new();
        for holder in &holders {
            self.remove_incomplete_ingests(holder)?;
            let first = scanned.len();
            for digest in self.scan_view(holder)? {
                let global = self.global_path(&digest);
                match fs::metadata(&global) {
                    Ok(meta) => scanned.push(Scanned {
                        holder: holder.id,
                        digest,
                        size: meta.len(),
                        created_at: fsutil::mtime(&meta),
                        updated_at: fsutil::mtime(&meta),
                        labels: Vec::new(),
                    }),
                    // A link whose blob is gone cannot be read.
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        let _ = fs::remove_file(holder.blob_path(&digest));
                    }
                    Err(e) => return Err(Error::io(&global, e)),
                }
            }
            self.scan_labels(holder, &mut scanned[first..])?;
        }
        let ids: Vec<HolderId> = holders.iter().map(|h| h.id).collect();
        self.inner.index.rebuild(&ids, scanned)?;
        self.remove_unheld()?;
        self.inner.index_trusted.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Reads `holder`'s label files into its scanned holdings, and removes
    /// label files without a holding: a crash left them, or a temporary file,
    /// behind.
    fn scan_labels(&self, holder: &Holder, scanned: &mut [Scanned]) -> Result<()> {
        let dir = labels::dir(holder);
        let held: std::collections::HashMap<String, usize> = scanned
            .iter()
            .enumerate()
            .map(|(i, s)| (s.digest.hex().to_string(), i))
            .collect();
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(Error::io(&dir, e)),
        };
        for entry in entries {
            let path = entry.at(&dir)?.path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            let Some(&i) = held.get(name) else {
                fs::remove_file(&path).at(&path)?;
                continue;
            };
            match labels::read(&path) {
                Ok(Some((found, written))) => {
                    scanned[i].labels = labels::encode(&found);
                    scanned[i].updated_at = written;
                }
                Ok(None) => {}
                // Kept for inspection; the next change of the labels
                // replaces it.
                Err(e) => log::error!("ignoring unreadable labels: {e}"),
            }
        }
        Ok(())
    }

    /// Removes ingests a crash interrupted before their ref was written, or
    /// whose ref was lost: the directory is named by the ref's sha256.
    fn remove_incomplete_ingests(&self, holder: &Holder) -> Result<()> {
        let dir = holder.dir.join("ingest");
        for entry in fs::read_dir(&dir).at(&dir)? {
            let entry = entry.at(&dir)?;
            let path = entry.path();
            let intact = fs::read(path.join("ref"))
                .is_ok_and(|r| Some(Digest::of(&r).hex()) == entry.file_name().to_str());
            if !intact {
                fsutil::remove_tree(&path)?;
            }
        }
        Ok(())
    }

    /// Removes stored blobs no holder links.
    fn remove_unheld(&self) -> Result<()> {
        let dir = self.inner.state.join("blobs").join("sha256");
        for digest in scan_digests(&dir)? {
            let _stripe = self.inner.digest_locks.lock(&digest);
            let path = self.global_path(&digest);
            if let Ok(meta) = fs::metadata(&path)
                && meta.nlink() == 1
            {
                fs::remove_file(&path).at(&path)?;
            }
        }
        Ok(())
    }

    /// The digests `holder` links, from its directory.
    fn scan_view(&self, holder: &Holder) -> Result<Vec<Digest>> {
        scan_digests(&holder.blobs_dir().join("sha256"))
    }

    fn index_trusted(&self) -> bool {
        self.inner.index_trusted.load(Ordering::Relaxed)
    }

    /// Applies an index write, distrusting the index when it fails. The
    /// filesystem change it records has already been made.
    fn record<T>(&self, result: Result<T>) {
        if let Err(e) = result {
            log::error!("index write failed, using the filesystem until it is rebuilt: {e}");
            self.inner.index_trusted.store(false, Ordering::Relaxed);
        }
    }

    /// What `holder` uses, from the index.
    pub fn usage(&self, holder: HolderId) -> Result<HolderUsage> {
        if !self.index_trusted() {
            return Err(Error::Unavailable(
                "usage is unavailable until the index is rebuilt".into(),
            ));
        }
        self.inner.index.usage(holder)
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
        self.changing()?;
        let mut tree = self.inner.tree.write().unwrap();
        let node = tree.create(parent, id, spec)?.clone();
        self.inner.quota.lock().unwrap().add(
            node.id(),
            Some(parent),
            node.record.limit_bytes,
            node.record.limit_ingests,
        );
        Ok(node)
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
    ///
    /// A staged ingest's charge becomes the holding's. Without one, the
    /// holding is charged and the link fails when it is over a limit.
    ///
    /// A new holding gets `labels`; one the holder had keeps its own. The
    /// labels are on disk before the link, so a crash never leaves a link
    /// whose labels were lost.
    fn publish(
        &self,
        holder: &Holder,
        digest: &Digest,
        staged: Option<Staged<'_>>,
        labels: &Labels,
    ) -> Result<bool> {
        let global = self.global_path(digest);
        let view = holder.blob_path(digest);
        let _stripe = self.inner.digest_locks.lock(digest);
        // A holding the holder already has keeps its labels.
        let write_labels = !labels.is_empty() && fs::symlink_metadata(&view).is_err();

        let stored = match fs::symlink_metadata(&global) {
            Ok(_) => true,
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(e) => return Err(Error::io(&global, e)),
        };
        let mut held = false;
        if !stored {
            let Some(staged) = &staged else {
                return Err(Error::NotFound(digest.to_string()));
            };
            ingest::seal(staged.file, staged.path)?;
            fs::rename(staged.path, &global).at(&global)?;
            fsutil::sync_dir(global.parent().unwrap())?;
        }
        let label_path = labels::path(holder, digest);
        if write_labels {
            labels::write(&label_path, labels)?;
        }
        let meta = fs::metadata(&global).at(&global)?;
        let size = meta.len();
        {
            let mut quota = self.inner.quota.lock().unwrap();
            match &staged {
                Some(staged) => {
                    quota.release(holder.id, staged.len, 1);
                    quota.charge(holder.id, size, 0, false)?;
                }
                None => quota.charge(holder.id, size, 0, true)?,
            }
        }
        match fs::hard_link(&global, &view) {
            Ok(()) => {
                fsutil::sync_dir(view.parent().unwrap())?;
                let encoded = if write_labels {
                    labels::encode(labels)
                } else {
                    Vec::new()
                };
                self.record(self.inner.index.link(
                    holder.id,
                    digest,
                    size,
                    fsutil::mtime(&meta),
                    &encoded,
                ));
            }
            Err(e) => {
                // Not linked, so not held, and the labels go too.
                self.inner.quota.lock().unwrap().release(holder.id, size, 0);
                if write_labels {
                    labels::write(&label_path, &Labels::new())?;
                }
                if e.kind() == io::ErrorKind::AlreadyExists {
                    held = true;
                } else if e.raw_os_error() == Some(nix::errno::Errno::EMLINK as i32) {
                    // ext4 allows 65,000 links to an inode.
                    return Err(Error::ResourceExhausted(format!(
                        "{digest} has as many holders as the filesystem allows"
                    )));
                } else {
                    return Err(Error::io(&view, e));
                }
            }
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
        if self.is_degraded() {
            // Taking content is a change; the client uploads it instead.
            return Ok(false);
        }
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
        if scope.is_empty() {
            return Ok(false);
        }
        let found = if self.index_trusted() {
            let holders = self.inner.index.holders_of(digest)?;
            self.with_tree(|tree| holders.iter().any(|h| tree.in_scope(holder.id, *h)))
        } else {
            scope
                .into_iter()
                .any(|dir| fs::symlink_metadata(Holder { id: 0, dir }.blob_path(digest)).is_ok())
        };
        if !found {
            return Ok(false);
        }
        match self.publish(holder, digest, None, &Labels::new()) {
            Ok(_) => Ok(true),
            // Deleted from the store since.
            Err(e) if e.is_not_found() => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Returns information about a blob `holder` links, from the index alone,
    /// or None when the index cannot answer: it is distrusted, or the holder
    /// does not link the blob. Fast enough to call without a blocking thread.
    pub fn indexed_info(&self, holder: &Holder, digest: &Digest) -> Option<BlobInfo> {
        if !self.index_trusted() {
            return None;
        }
        self.index_held(holder, digest).ok()?
    }

    fn index_held(&self, holder: &Holder, digest: &Digest) -> Result<Option<BlobInfo>> {
        self.inner
            .index
            .held(holder.id, digest)?
            .map(blob_info)
            .transpose()
    }

    /// Returns information about a blob `holder` links, without looking in
    /// its scope.
    fn held_info(&self, holder: &Holder, digest: &Digest) -> Result<BlobInfo> {
        if self.index_trusted() {
            return self
                .index_held(holder, digest)?
                .ok_or_else(|| Error::NotFound(digest.to_string()));
        }
        let path = holder.blob_path(digest);
        let meta = fs::metadata(&path).map_err(|e| Error::io_or_not_found(&path, digest, e))?;
        let (labels, updated_at) = labels::read(&labels::path(holder, digest))?
            .unwrap_or_else(|| (Labels::new(), fsutil::mtime(&meta)));
        Ok(BlobInfo {
            digest: digest.clone(),
            size: meta.len(),
            created_at: fsutil::mtime(&meta),
            updated_at,
            labels,
        })
    }

    /// Changes the labels `holder` has for a blob with `f`, and dates the
    /// holding now. Under the shared policy, a blob the holder does not link
    /// is taken from its scope first, as `info` does.
    pub fn update_labels(
        &self,
        holder: &Holder,
        digest: &Digest,
        f: impl FnOnce(&mut Labels) -> Result<()>,
    ) -> Result<BlobInfo> {
        self.changing()?;
        self.info(holder, digest)?;
        let _stripe = self.inner.digest_locks.lock(digest);
        // Deleted since, or changed by another update.
        let mut info = self.held_info(holder, digest)?;
        f(&mut info.labels)?;
        labels::validate(&info.labels)?;
        labels::write(&labels::path(holder, digest), &info.labels)?;
        info.updated_at = SystemTime::now();
        let encoded = if info.labels.is_empty() {
            Vec::new()
        } else {
            labels::encode(&info.labels)
        };
        self.record(
            self.inner
                .index
                .set_labels(holder.id, digest, &encoded, info.updated_at),
        );
        Ok(info)
    }

    /// Lists the blobs `holder` links.
    pub fn list(&self, holder: &Holder) -> Result<Vec<BlobInfo>> {
        if self.index_trusted() {
            return self
                .inner
                .index
                .holdings(holder.id)?
                .into_iter()
                .map(blob_info)
                .collect();
        }
        let mut infos = Vec::new();
        for digest in self.scan_view(holder)? {
            match self.held_info(holder, &digest) {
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

    /// Removes a blob from `holder`. The blob is removed from the store by
    /// the next cleanup once no holder links it.
    pub fn delete(&self, holder: &Holder, digest: &Digest) -> Result<()> {
        self.changing()?;
        // Deleted content must not come back after a restart.
        self.unlink(holder, digest, true, true).map(|_| ())
    }

    /// Removes `holder`'s link to `digest`, syncing the directory when
    /// `sync` is set and releasing the holding's charge when `release` is,
    /// and queues the blob when it lost its last holder. Returns whether it
    /// did.
    fn unlink(&self, holder: &Holder, digest: &Digest, sync: bool, release: bool) -> Result<bool> {
        let view = holder.blob_path(digest);
        let _stripe = self.inner.digest_locks.lock(digest);
        let size = fs::symlink_metadata(&view)
            .map_err(|e| Error::io_or_not_found(&view, digest, e))?
            .len();
        fs::remove_file(&view).map_err(|e| Error::io_or_not_found(&view, digest, e))?;
        if release {
            self.inner.quota.lock().unwrap().release(holder.id, size, 0);
        }
        if sync {
            fsutil::sync_dir(view.parent().unwrap())?;
        }
        // After the link, so a crash leaves labels without a link, which the
        // rebuild removes, and never a link without its labels.
        let label_path = labels::path(holder, digest);
        match fs::remove_file(&label_path) {
            Ok(()) if sync => fsutil::sync_dir(label_path.parent().unwrap())?,
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(Error::io(&label_path, e)),
        }
        let remaining = match self.inner.index.unlink(holder.id, digest) {
            Ok(remaining) => remaining,
            Err(e) => {
                self.record::<()>(Err(e));
                None
            }
        };
        let unheld = match remaining {
            Some(n) if self.index_trusted() => n == 0,
            _ => {
                let global = self.global_path(digest);
                match fs::metadata(&global) {
                    Ok(meta) => meta.nlink() == 1,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                    Err(e) => return Err(Error::io(&global, e)),
                }
            }
        };
        if unheld {
            self.inner.pending.blob(digest.clone());
        }
        Ok(unheld)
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
        self.changing()?;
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
        self.changing()?;
        let dir = ingest::ingest_dir(holder, r#ref);
        let written = ingest::read_status(&dir)?.map_or(0, |s| s.offset);
        let trash = self.trash_path();
        fs::rename(&dir, &trash)
            .map_err(|e| Error::io_or_not_found(&dir, format!("ingest {}", r#ref), e))?;
        // An aborted ingest must not come back after a restart.
        fsutil::sync_dir(dir.parent().unwrap())?;
        // The ingest stays charged until its data is removed.
        self.inner
            .pending
            .trash(trash, Some((holder.id, written, 1)));
        Ok(())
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

impl Drop for Inner {
    fn drop(&mut self) {
        self.pending.close();
        // Pending removals are kept in memory only.
        if let Err(e) = self.cleanup() {
            log::warn!("removing deleted content at shutdown failed: {e}");
        }
        if !self.index_trusted.load(Ordering::Relaxed) {
            // Left unclean, so the next start rebuilds it.
            return;
        }
        if let Err(e) = self.index.checkpoint().and_then(|()| self.index.close()) {
            log::warn!("closing the index failed: {e}");
        }
    }
}

fn blob_info(held: index::Held) -> Result<BlobInfo> {
    let labels = if held.labels.is_empty() {
        Labels::new()
    } else {
        labels::decode(&held.labels)?
    };
    Ok(BlobInfo {
        digest: held.digest,
        size: held.size,
        created_at: held.created_at,
        updated_at: held.updated_at,
        labels,
    })
}

/// The digests named by the entries of `dir`.
fn scan_digests(dir: &Path) -> Result<Vec<Digest>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir).at(dir)? {
        if let Some(digest) = entry
            .at(dir)?
            .file_name()
            .to_str()
            .and_then(|n| Digest::parse(&format!("sha256:{n}")).ok())
        {
            out.push(digest);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
