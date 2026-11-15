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

//! Ingests: content being written, kept on disk so a writer can resume it.
//!
//! An ingest is a directory under its holder's `ingest/`, named by the
//! sha256 of its ref, holding `ref`, `data`, `startedat`, `total` and, once
//! a writer has closed it, `updatedat`. Filesystem timestamps are too coarse
//! to report the time of the last write.

use std::{
    fs,
    io::{self, Read},
    os::unix::fs::{FileExt, PermissionsExt},
    path::{Path, PathBuf},
    time::SystemTime,
};

use super::{
    error::{Error, IoContext, Result},
    fsutil, labels,
    locks::IngestGuard,
    Holder, Labels, Staged, Store,
};
use crate::{Digest, Digester};

/// The state of an ingest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestStatus {
    pub r#ref: String,
    pub offset: u64,
    pub total: u64,
    pub started_at: SystemTime,
    pub updated_at: SystemTime,
}

/// The directory of an ingest.
pub(crate) fn ingest_dir(holder: &Holder, r#ref: &str) -> PathBuf {
    holder
        .dir
        .join("ingest")
        .join(Digest::of(r#ref.as_bytes()).hex())
}

/// Reads the status of the ingest in `dir`, or None when it is incomplete.
pub(crate) fn read_status(dir: &Path) -> Result<Option<IngestStatus>> {
    let r#ref = match fs::read_to_string(dir.join("ref")) {
        Ok(r) => r,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(Error::io(&dir.join("ref"), e)),
    };
    let data = match fs::metadata(dir.join("data")) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(Error::io(&dir.join("data"), e)),
    };
    let read_time = |name: &str| {
        fs::read_to_string(dir.join(name))
            .ok()
            .and_then(|s| fsutil::decode_time(&s))
    };
    let started_at = read_time("startedat").unwrap_or_else(|| fsutil::mtime(&data));
    let updated_at = read_time("updatedat").unwrap_or(started_at);
    let total = fs::read_to_string(dir.join("total"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    Ok(Some(IngestStatus {
        r#ref,
        offset: data.len(),
        total,
        started_at,
        updated_at,
    }))
}

/// Writes one ingest. Every method blocks.
pub struct IngestWriter {
    store: Store,
    holder: Holder,
    r#ref: String,
    dir: PathBuf,
    file: fs::File,
    digester: Digester,
    total: u64,
    started_at: SystemTime,
    updated_at: SystemTime,
    _guard: IngestGuard,
}

impl std::fmt::Debug for IngestWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IngestWriter")
            .field("holder", &self.holder.id)
            .field("ref", &self.r#ref)
            .field("offset", &self.digester.len())
            .finish()
    }
}

impl Drop for IngestWriter {
    fn drop(&mut self) {
        // Record the last write for the next writer. A committed or
        // aborted ingest has no directory left to record it in.
        if self.dir.exists() {
            let _ = fs::write(
                self.dir.join("updatedat"),
                fsutil::encode_time(self.updated_at),
            );
        }
    }
}

impl IngestWriter {
    /// Opens or resumes the ingest `ref` of `holder`. The caller holds its
    /// lock.
    pub(crate) fn open(
        store: Store,
        holder: Holder,
        r#ref: String,
        total: Option<u64>,
        guard: IngestGuard,
    ) -> Result<Self> {
        let dir = ingest_dir(&holder, &r#ref);
        if let Some(status) = read_status(&dir)? {
            // A resume with a different total starts the content again.
            let conflicting = matches!(total, Some(t) if status.total != 0 && t != status.total);
            if !conflicting {
                // Content which cannot fit fails before any is accepted.
                if let Some(t) = total {
                    store
                        .quota()
                        .check(holder.id, t.saturating_sub(status.offset))?;
                }
                return Self::resume(store, holder, r#ref, dir, status, total, guard);
            }
            fsutil::remove_tree(&dir)?;
            store.quota().release(holder.id, status.offset, 1);
        }
        fsutil::remove_tree(&dir)?;
        {
            let mut quota = store.quota();
            quota.check(holder.id, total.unwrap_or(0))?;
            quota.charge(holder.id, 0, 1, true)?;
        }
        let id = holder.id;
        Self::create(store.clone(), holder, r#ref, dir, total.unwrap_or(0), guard).inspect_err(
            |_| {
                store.quota().release(id, 0, 1);
            },
        )
    }

    fn create(
        store: Store,
        holder: Holder,
        r#ref: String,
        dir: PathBuf,
        total: u64,
        guard: IngestGuard,
    ) -> Result<Self> {
        fs::create_dir_all(&dir).at(&dir)?;
        let now = SystemTime::now();
        fs::write(dir.join("startedat"), fsutil::encode_time(now)).at(&dir)?;
        fs::write(dir.join("total"), total.to_string()).at(&dir)?;
        let data = dir.join("data");
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&data)
            .at(&data)?;
        // The ref is written last: an ingest without it is incomplete and
        // is not listed. Nothing is synced: an ingest a crash damages is
        // removed by the rebuild after it, and its client writes it again.
        fsutil::write_replace(&dir.join("ref"), r#ref.as_bytes(), false)?;
        Ok(IngestWriter {
            store,
            holder,
            r#ref,
            dir,
            file,
            digester: Digester::new(),
            total,
            started_at: now,
            updated_at: now,
            _guard: guard,
        })
    }

    fn resume(
        store: Store,
        holder: Holder,
        r#ref: String,
        dir: PathBuf,
        status: IngestStatus,
        total: Option<u64>,
        guard: IngestGuard,
    ) -> Result<Self> {
        let data = dir.join("data");
        let mut file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&data)
            .at(&data)?;
        // The hash state is not kept, so the data is hashed again.
        let mut digester = Digester::new();
        let mut buf = vec![0; 1 << 20];
        loop {
            let n = file.read(&mut buf).at(&data)?;
            if n == 0 {
                break;
            }
            digester.update(&buf[..n]);
        }
        let mut writer = IngestWriter {
            store,
            holder,
            r#ref,
            dir,
            file,
            digester,
            total: status.total,
            started_at: status.started_at,
            updated_at: status.updated_at,
            _guard: guard,
        };
        if let Some(total) = total {
            writer.set_total(total)?;
        }
        Ok(writer)
    }

    pub fn r#ref(&self) -> &str {
        &self.r#ref
    }

    pub fn status(&self) -> IngestStatus {
        IngestStatus {
            r#ref: self.r#ref.clone(),
            offset: self.digester.len(),
            total: self.total,
            started_at: self.started_at,
            updated_at: self.updated_at,
        }
    }

    /// The digest of the data written so far.
    pub fn digest(&self) -> Digest {
        self.digester.clone().digest()
    }

    pub fn offset(&self) -> u64 {
        self.digester.len()
    }

    /// Appends `data` and returns the new offset.
    pub fn write(&mut self, data: &[u8]) -> Result<u64> {
        let offset = self.digester.len();
        let len = data.len() as u64;
        // Charged before it is written, so the limit is never exceeded.
        self.store.quota().charge(self.holder.id, len, 0, true)?;
        if let Err(e) = self.file.write_all_at(data, offset) {
            // The written part, if any, is overwritten by the next write.
            self.store.quota().release(self.holder.id, len, 0);
            return Err(Error::io(&self.dir.join("data"), e));
        }
        self.digester.update(data);
        self.updated_at = SystemTime::now();
        Ok(self.digester.len())
    }

    pub fn truncate(&mut self, size: u64) -> Result<()> {
        if size != 0 {
            return Err(Error::InvalidArgument(
                "ingests can only be truncated to 0".into(),
            ));
        }
        self.file.set_len(0).at(&self.dir.join("data"))?;
        self.store
            .quota()
            .release(self.holder.id, self.digester.len(), 0);
        self.digester = Digester::new();
        self.updated_at = SystemTime::now();
        Ok(())
    }

    pub fn set_total(&mut self, total: u64) -> Result<()> {
        if total != self.total {
            fs::write(self.dir.join("total"), total.to_string()).at(&self.dir)?;
            self.total = total;
        }
        Ok(())
    }

    /// Commits the ingest into its holder's view.
    ///
    /// A failed size or digest check leaves the ingest in place. Content
    /// the holder already has returns AlreadyExists, as containerd's local
    /// store does. Content stored for another holder, or deleted and not yet
    /// cleaned up, is linked and committed as new content.
    pub fn commit(self, size: u64, expected: Option<&Digest>) -> Result<Digest> {
        self.commit_with_labels(size, expected, &Labels::new())
    }

    /// Commits the ingest as `commit` does, giving the new holding `labels`.
    /// Content the holder already has keeps its labels.
    pub fn commit_with_labels(
        self,
        size: u64,
        expected: Option<&Digest>,
        labels: &Labels,
    ) -> Result<Digest> {
        labels::validate(labels)?;
        let data = self.dir.join("data");
        let len = self.digester.len();
        if size != 0 && size != len {
            return Err(Error::FailedPrecondition(format!(
                "unexpected commit size {len}, expected {size}"
            )));
        }
        let digest = self.digester.clone().digest();
        if let Some(expected) = expected
            && *expected != digest
        {
            return Err(Error::FailedPrecondition(format!(
                "unexpected commit digest {digest}, expected {expected}"
            )));
        }
        self.file.sync_data().at(&data)?;

        let held = self.store.publish(
            &self.holder,
            &digest,
            Some(Staged {
                file: &self.file,
                path: &data,
                len,
            }),
            labels,
        )?;
        // The data is published or redundant, so the ingest goes.
        fsutil::remove_tree(&self.dir)?;
        if held {
            Err(Error::AlreadyExists(digest.to_string()))
        } else {
            Ok(digest)
        }
    }
}

/// Makes a staged file the published blob: read-only, dated now.
pub(crate) fn seal(file: &fs::File, path: &Path) -> Result<()> {
    file.set_permissions(fs::Permissions::from_mode(0o444))
        .at(path)?;
    file.set_modified(SystemTime::now()).at(path)
}
