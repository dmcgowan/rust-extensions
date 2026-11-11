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

//! Deferred removal (§10).
//!
//! Deletes, aborts and teardowns only remove links and move directories to
//! the trash, which keeps them fast while containerd holds its content lock.
//! The space is released by [`Store::cleanup`], which containerd calls after
//! garbage collection, and by a background drainer for callers that never
//! call it.

use std::{
    collections::VecDeque,
    fs, io,
    os::unix::fs::MetadataExt,
    path::PathBuf,
    sync::{Arc, Condvar, Mutex, Weak},
    time::{Duration, Instant, SystemTime},
};

use super::{
    error::{Error, IoContext, Result},
    fsutil, Holder, HolderId, Inner, Store, ROOT,
};
use crate::Digest;

/// When the drainer runs, and how cleanup removes.
#[derive(Debug, Clone)]
pub struct GcConfig {
    /// The drainer runs once no removal has been queued for this long.
    pub debounce: Duration,
    /// The drainer runs at the latest this long after the oldest queued
    /// removal.
    pub max_delay: Duration,
    /// Threads removing blobs in parallel.
    pub workers: usize,
    /// Ingests not written for this long, and not open, are aborted.
    pub ingest_expiry: Duration,
}

impl Default for GcConfig {
    fn default() -> Self {
        GcConfig {
            debounce: Duration::from_secs(1),
            max_delay: Duration::from_secs(10),
            workers: 4,
            ingest_expiry: Duration::from_secs(24 * 60 * 60),
        }
    }
}

/// What a cleanup released.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Freed {
    /// Blobs removed from the store, with their sizes.
    pub blobs: Vec<(Digest, u64)>,
    /// Trash directories removed.
    pub trash: usize,
}

impl Freed {
    pub fn bytes(&self) -> u64 {
        self.blobs.iter().map(|(_, size)| size).sum()
    }
}

/// Bytes and ingests charged to a holder.
pub(crate) type Charge = (HolderId, u64, u64);

#[derive(Default)]
struct Queue {
    next_seq: u64,
    /// Blobs which may have lost their last holder.
    blobs: VecDeque<(u64, Digest)>,
    /// Directories moved to the trash, with the charge released once each
    /// is removed.
    trash: VecDeque<(u64, PathBuf, Option<Charge>)>,
    /// When a removal was last queued, and when the oldest still queued was.
    last: Option<Instant>,
    oldest: Option<Instant>,
    /// Set when the store is dropped, to stop the drainer.
    closed: bool,
}

/// The queue of removals awaiting cleanup.
#[derive(Default)]
pub(crate) struct Pending {
    queue: Mutex<Queue>,
    /// Signalled when a removal is queued.
    queued: Condvar,
    /// Held while draining, so a cleanup returns only once everything
    /// queued before it is released, including entries another drain took.
    drain: Mutex<()>,
}

impl Pending {
    fn push(&self, f: impl FnOnce(&mut Queue, u64)) {
        let mut q = self.queue.lock().unwrap();
        let seq = q.next_seq;
        q.next_seq += 1;
        f(&mut q, seq);
        let now = Instant::now();
        q.last = Some(now);
        q.oldest.get_or_insert(now);
        self.queued.notify_all();
    }

    pub(crate) fn blob(&self, digest: Digest) {
        self.push(|q, seq| q.blobs.push_back((seq, digest)));
    }

    pub(crate) fn trash(&self, dir: PathBuf, charge: Option<Charge>) {
        self.push(|q, seq| q.trash.push_back((seq, dir, charge)));
    }

    /// Stops the drainer.
    pub(crate) fn close(&self) {
        self.queue.lock().unwrap().closed = true;
        self.queued.notify_all();
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        let q = self.queue.lock().unwrap();
        q.blobs.len() + q.trash.len()
    }
}

impl Inner {
    fn global_path(&self, digest: &Digest) -> PathBuf {
        self.state
            .join("blobs")
            .join(digest.algorithm())
            .join(digest.hex())
    }

    /// Drains everything queued before the call.
    pub(crate) fn cleanup(&self) -> Result<Freed> {
        let barrier = self.pending.queue.lock().unwrap().next_seq;
        self.drain(barrier)
    }

    fn drain(&self, barrier: u64) -> Result<Freed> {
        let pending = &self.pending;
        let _drain = pending.drain.lock().unwrap();
        let (blobs, trash) = {
            let mut q = pending.queue.lock().unwrap();
            let mut blobs = Vec::new();
            while q.blobs.front().is_some_and(|(seq, _)| *seq < barrier) {
                blobs.push(q.blobs.pop_front().unwrap().1);
            }
            let mut trash = Vec::new();
            while q.trash.front().is_some_and(|(seq, ..)| *seq < barrier) {
                let (_, dir, charge) = q.trash.pop_front().unwrap();
                trash.push((dir, charge));
            }
            if q.blobs.is_empty() && q.trash.is_empty() {
                q.oldest = None;
                q.last = None;
            }
            (blobs, trash)
        };

        let mut freed = Freed::default();
        // Trash first: links in a torn-down view keep its blobs' link counts
        // up until they are gone.
        for (dir, charge) in &trash {
            fsutil::remove_tree(dir)?;
            freed.trash += 1;
            if let Some((holder, bytes, ingests)) = charge {
                self.quota
                    .lock()
                    .unwrap()
                    .release(*holder, *bytes, *ingests);
            }
        }

        let workers = self.gc.workers.max(1);
        let chunk = blobs.len().div_ceil(workers).max(1);
        let results: Vec<Result<Vec<(Digest, u64)>>> = std::thread::scope(|scope| {
            let handles: Vec<_> = blobs
                .chunks(chunk)
                .map(|part| scope.spawn(move || self.remove_blobs(part)))
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err(Error::Internal("cleanup worker panicked".into())))
                })
                .collect()
        });
        let mut failure = None;
        for result in results {
            match result {
                Ok(removed) => freed.blobs.extend(removed),
                Err(e) => failure = Some(e),
            }
        }
        match failure {
            Some(e) => Err(e),
            None => Ok(freed),
        }
    }

    /// Removes the blobs no holder links any more. A blob linked again since
    /// it was queued is kept.
    fn remove_blobs(&self, digests: &[Digest]) -> Result<Vec<(Digest, u64)>> {
        let mut removed = Vec::new();
        for digest in digests {
            let global = self.global_path(digest);
            let _stripe = self.digest_locks.lock(digest);
            match fs::metadata(&global) {
                Ok(meta) if meta.nlink() == 1 => {
                    fs::remove_file(&global).at(&global)?;
                    removed.push((digest.clone(), meta.len()));
                }
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(Error::io(&global, e)),
            }
        }
        Ok(removed)
    }
}

impl Store {
    /// Releases the resources of everything deleted, aborted or torn down
    /// before the call, returning once they are released.
    pub fn cleanup(&self) -> Result<Freed> {
        self.inner.cleanup()
    }

    /// Tears down endpoint `id` and its subtree, deepest first. The directory
    /// moves to the trash at once, so the endpoints are gone from the
    /// filesystem; their links are then removed, and blobs which lose their
    /// last holder are queued for cleanup. Returns the bytes the cleanup
    /// will free.
    pub fn remove_endpoint(&self, id: HolderId) -> Result<u64> {
        if id == ROOT {
            return Err(Error::InvalidArgument(
                "the root endpoint cannot be removed".into(),
            ));
        }
        self.changing()?;
        let mut tree = self.inner.tree.write().unwrap();
        let top = tree.get(id)?.dir.clone();
        let trash = self.trash_path();
        fs::rename(&top, &trash).at(&top)?;
        fsutil::sync_dir(top.parent().expect("endpoints have a parent"))?;
        let removed = tree.remove(id)?;
        drop(tree);
        let ids: Vec<HolderId> = removed.iter().map(|n| n.id()).collect();
        self.inner.quota.lock().unwrap().remove(id, &ids);

        let mut freed = 0;
        for node in removed {
            let relative = node
                .dir
                .strip_prefix(&top)
                .expect("subtree is under its top");
            let holder = Holder {
                id: node.id(),
                dir: trash.join(relative),
            };
            let held: Vec<(Digest, u64)> = if self.index_trusted() {
                self.inner
                    .index
                    .holdings(holder.id)?
                    .into_iter()
                    .map(|h| (h.digest, h.size))
                    .collect()
            } else {
                self.scan_view(&holder)?
                    .into_iter()
                    .map(|d| (d, 0))
                    .collect()
            };
            for (digest, size) in held {
                match self.unlink(&holder, &digest, false, false) {
                    Ok(true) => freed += size,
                    Ok(false) => {}
                    Err(e) if e.is_not_found() => {}
                    Err(e) => return Err(e),
                }
            }
            self.record(self.inner.index.remove_holder(holder.id));
        }
        self.inner.pending.trash(trash, None);
        Ok(freed)
    }

    /// Aborts ingests nobody has written for `ingest_expiry`.
    pub(crate) fn expire_ingests(&self) -> Result<usize> {
        if self.is_degraded() {
            return Ok(0);
        }
        let expiry = self.inner.gc.ingest_expiry;
        let holders: Vec<_> = self.with_tree(|tree| {
            tree.nodes()
                .map(|n| Holder {
                    id: n.id(),
                    dir: n.dir.clone(),
                })
                .collect()
        });
        let now = SystemTime::now();
        let mut expired = 0;
        for holder in holders {
            for status in self.statuses(&holder)? {
                let idle = now.duration_since(status.updated_at).unwrap_or_default();
                if idle >= expiry && !self.inner.ingest_locks.is_locked(holder.id, &status.r#ref) {
                    match self.abort(&holder, &status.r#ref) {
                        Ok(()) => expired += 1,
                        Err(e) if e.is_not_found() => {}
                        Err(e) => return Err(e),
                    }
                }
            }
        }
        Ok(expired)
    }

    /// Starts the drainer, which runs until the store is dropped.
    pub(crate) fn start_drainer(&self) {
        let weak: Weak<Inner> = Arc::downgrade(&self.inner);
        let pending = self.inner.pending.clone();
        std::thread::Builder::new()
            .name("content-drainer".into())
            .spawn(move || drainer(weak, pending))
            .expect("spawning the drainer");
    }
}

/// Waits for removals and drains them. The store is only held while
/// draining, so dropping it ends the loop.
fn drainer(weak: Weak<Inner>, pending: Arc<Pending>) {
    const EXPIRY_INTERVAL: Duration = Duration::from_secs(60);
    let mut last_expiry = Instant::now();
    let (debounce, max_delay) = match weak.upgrade() {
        Some(inner) => (inner.gc.debounce, inner.gc.max_delay),
        None => return,
    };
    loop {
        let due = {
            let q = pending.queue.lock().unwrap();
            if q.closed {
                return;
            }
            let wait = match (q.last, q.oldest) {
                (Some(last), Some(oldest)) => {
                    let by_debounce = (last + debounce).saturating_duration_since(Instant::now());
                    let by_delay = (oldest + max_delay).saturating_duration_since(Instant::now());
                    by_debounce.min(by_delay)
                }
                // Nothing queued: wake up for ingest expiry.
                _ => EXPIRY_INTERVAL,
            };
            let (q, _) = pending.queued.wait_timeout(q, wait).unwrap();
            if q.closed {
                return;
            }
            match (q.last, q.oldest) {
                (Some(last), Some(oldest)) => {
                    last.elapsed() >= debounce || oldest.elapsed() >= max_delay
                }
                _ => false,
            }
        };
        let Some(inner) = weak.upgrade() else { return };
        let store = Store { inner };
        if due && let Err(e) = store.cleanup() {
            log::warn!("removing deleted content failed: {e}");
        }
        if last_expiry.elapsed() >= EXPIRY_INTERVAL {
            last_expiry = Instant::now();
            match store.expire_ingests() {
                Ok(0) => {}
                Ok(n) => log::info!("aborted {n} expired ingests"),
                Err(e) => log::warn!("expiring ingests failed: {e}"),
            }
        }
    }
}
