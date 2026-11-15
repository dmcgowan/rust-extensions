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

//! The index: which holders link which blobs, with their labels, and what
//! each holder uses.
//!
//! The index answers lookups without touching the filesystem. Everything in
//! it is a copy of what the filesystem records. It never
//! decides whether a blob may be deleted: the link count does. Writes are
//! not durable on their own; a checkpoint makes them durable, and after an
//! unclean shutdown the index is rebuilt from the filesystem.

use std::{
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};

use super::{
    error::{Error, Result},
    HolderId,
};
use crate::Digest;

type Raw = [u8; 32];

/// digest → (size, created_at in ns, number of holders)
const BLOBS: TableDefinition<&Raw, (u64, u64, u32)> = TableDefinition::new("blobs");
/// (holder, digest) → updated_at in ns: when the holder linked the blob or
/// last changed its labels
const HOLDINGS: TableDefinition<(u64, &Raw), u64> = TableDefinition::new("holdings");
/// (holder, digest) → encoded labels, for holdings with labels
const LABELS: TableDefinition<(u64, &Raw), &[u8]> = TableDefinition::new("labels");
/// (digest, holder) → ()
const HOLDERS_OF: TableDefinition<(&Raw, u64), ()> = TableDefinition::new("holders_of");
/// holder → (bytes, exclusive bytes, blobs)
const HOLDERS: TableDefinition<u64, (u64, u64, u64)> = TableDefinition::new("holders");
pub(crate) const META: TableDefinition<&str, u64> = TableDefinition::new("meta");

const FORMAT: u64 = 2;

fn raw(digest: &Digest) -> Raw {
    let mut out = [0; 32];
    hex::decode_to_slice(digest.hex(), &mut out).expect("digests are 64 hex digits");
    out
}

fn unraw(raw: &Raw) -> Digest {
    Digest::parse(&format!("sha256:{}", hex::encode(raw))).expect("index holds valid digests")
}

fn nanos(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

fn time(ns: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_nanos(ns)
}

fn db_err(e: impl Into<redb::Error>) -> Error {
    Error::Internal(format!("index: {}", e.into()))
}

/// A blob a holder links, as the index records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Held {
    pub digest: Digest,
    pub size: u64,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
    /// Encoded labels, empty when there are none.
    pub labels: Vec<u8>,
}

/// What a holder uses.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HolderUsage {
    /// Size of everything the holder links.
    pub bytes: u64,
    /// Size of what only this holder links: what removing it would free.
    pub exclusive: u64,
    pub blobs: u64,
}

/// One holding found by scanning the filesystem.
pub struct Scanned {
    pub holder: HolderId,
    pub digest: Digest,
    pub size: u64,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
    /// Encoded labels, empty when there are none.
    pub labels: Vec<u8>,
}

pub(crate) struct Index {
    db: Database,
    dirty: AtomicBool,
}

impl Index {
    /// Opens the index, returning whether the last shutdown was clean. An
    /// index from an unclean shutdown must be rebuilt before use.
    pub(crate) fn open(path: &Path) -> Result<(Index, bool)> {
        let db = Database::create(path).map_err(db_err)?;
        let index = Index {
            db,
            dirty: AtomicBool::new(false),
        };
        let clean = index.meta("clean")? == Some(1) && index.meta("format")? == Some(FORMAT);
        // Until the next clean shutdown, the index may not match the
        // filesystem.
        index.write(Durability::Immediate, |txn| {
            let mut meta = txn.open_table(META)?;
            meta.insert("clean", 0)?;
            meta.insert("format", FORMAT)?;
            Ok(())
        })?;
        Ok((index, clean))
    }

    fn meta(&self, key: &str) -> Result<Option<u64>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = match txn.open_table(META) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(db_err(e)),
        };
        Ok(table.get(key).map_err(db_err)?.map(|v| v.value()))
    }

    pub(crate) fn write<T>(
        &self,
        durability: Durability,
        f: impl FnOnce(&redb::WriteTransaction) -> std::result::Result<T, redb::Error>,
    ) -> Result<T> {
        let lazy = matches!(durability, Durability::None);
        let mut txn = self.db.begin_write().map_err(db_err)?;
        txn.set_durability(durability).map_err(db_err)?;
        let out = f(&txn).map_err(db_err)?;
        txn.commit().map_err(db_err)?;
        if lazy {
            self.dirty.store(true, Ordering::Relaxed);
        }
        Ok(out)
    }

    /// Makes every write so far durable, when there are any.
    pub(crate) fn checkpoint(&self) -> Result<()> {
        if self.dirty.swap(false, Ordering::Relaxed) {
            self.write(Durability::Immediate, |_| Ok(()))?;
        }
        Ok(())
    }

    /// Records a clean shutdown: the index matches the filesystem.
    pub(crate) fn close(&self) -> Result<()> {
        self.write(Durability::Immediate, |txn| {
            txn.open_table(META)?.insert("clean", 1)?;
            Ok(())
        })
    }

    /// Replaces the index with the holdings found on the filesystem.
    pub(crate) fn rebuild(&self, holders: &[HolderId], scanned: Vec<Scanned>) -> Result<()> {
        self.write(Durability::Immediate, |txn| {
            txn.delete_table(BLOBS)?;
            txn.delete_table(HOLDINGS)?;
            txn.delete_table(HOLDERS_OF)?;
            txn.delete_table(HOLDERS)?;
            txn.delete_table(LABELS)?;
            let mut holders_table = txn.open_table(HOLDERS)?;
            for h in holders {
                holders_table.insert(*h, (0, 0, 0))?;
            }
            drop(holders_table);
            for s in scanned {
                let d = raw(&s.digest);
                link_in(
                    txn,
                    s.holder,
                    &d,
                    s.size,
                    nanos(s.created_at),
                    nanos(s.updated_at),
                )?;
                if !s.labels.is_empty() {
                    txn.open_table(LABELS)?
                        .insert((s.holder, &d), s.labels.as_slice())?;
                }
            }
            Ok(())
        })
    }

    /// Records that `holder` links `digest`, with encoded `labels` when
    /// there are any. Linking twice is a no-op.
    pub(crate) fn link(
        &self,
        holder: HolderId,
        digest: &Digest,
        size: u64,
        created_at: SystemTime,
        labels: &[u8],
    ) -> Result<()> {
        let d = raw(digest);
        let now = nanos(SystemTime::now());
        self.write(Durability::None, |txn| {
            if link_in(txn, holder, &d, size, nanos(created_at), now)? && !labels.is_empty() {
                txn.open_table(LABELS)?.insert((holder, &d), labels)?;
            }
            Ok(())
        })
    }

    /// Replaces the labels of a holding, empty for none, and dates it
    /// `updated_at`. Returns whether the holding exists.
    pub(crate) fn set_labels(
        &self,
        holder: HolderId,
        digest: &Digest,
        labels: &[u8],
        updated_at: SystemTime,
    ) -> Result<bool> {
        let d = raw(digest);
        self.write(Durability::None, |txn| {
            let mut holdings = txn.open_table(HOLDINGS)?;
            if holdings.get((holder, &d))?.is_none() {
                return Ok(false);
            }
            holdings.insert((holder, &d), nanos(updated_at))?;
            let mut table = txn.open_table(LABELS)?;
            if labels.is_empty() {
                table.remove((holder, &d))?;
            } else {
                table.insert((holder, &d), labels)?;
            }
            Ok(true)
        })
    }

    /// Records that `holder` no longer links `digest`. Returns how many
    /// holders still link it, or None when the index had no such holding.
    pub(crate) fn unlink(&self, holder: HolderId, digest: &Digest) -> Result<Option<u32>> {
        let d = raw(digest);
        self.write(Durability::None, |txn| unlink_in(txn, holder, &d))
    }

    /// Forgets a holder which no longer links anything.
    pub(crate) fn remove_holder(&self, holder: HolderId) -> Result<()> {
        self.write(Durability::None, |txn| {
            txn.open_table(HOLDERS)?.remove(holder)?;
            Ok(())
        })
    }

    /// Returns the holding of `digest` by `holder`.
    pub(crate) fn held(&self, holder: HolderId, digest: &Digest) -> Result<Option<Held>> {
        let d = raw(digest);
        let txn = self.db.begin_read().map_err(db_err)?;
        let holdings = open_read(&txn, HOLDINGS)?;
        let Some(holdings) = holdings else {
            return Ok(None);
        };
        let Some(updated) = holdings.get((holder, &d)).map_err(db_err)? else {
            return Ok(None);
        };
        let Some(blobs) = open_read(&txn, BLOBS)? else {
            return Ok(None);
        };
        let Some(blob) = blobs.get(&d).map_err(db_err)? else {
            return Ok(None);
        };
        let (size, created, _) = blob.value();
        Ok(Some(Held {
            digest: digest.clone(),
            size,
            created_at: time(created),
            updated_at: time(updated.value()),
            labels: labels_of(open_read(&txn, LABELS)?.as_ref(), holder, &d)?,
        }))
    }

    /// Returns everything `holder` links.
    pub(crate) fn holdings(&self, holder: HolderId) -> Result<Vec<Held>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let (Some(holdings), Some(blobs)) = (open_read(&txn, HOLDINGS)?, open_read(&txn, BLOBS)?)
        else {
            return Ok(Vec::new());
        };
        let labels = open_read(&txn, LABELS)?;
        let mut out = Vec::new();
        for entry in holdings
            .range((holder, &[0u8; 32])..=(holder, &[0xffu8; 32]))
            .map_err(db_err)?
        {
            let (key, updated) = entry.map_err(db_err)?;
            let (_, d) = key.value();
            if let Some(blob) = blobs.get(d).map_err(db_err)? {
                let (size, created, _) = blob.value();
                out.push(Held {
                    digest: unraw(d),
                    size,
                    created_at: time(created),
                    updated_at: time(updated.value()),
                    labels: labels_of(labels.as_ref(), holder, d)?,
                });
            }
        }
        Ok(out)
    }

    /// Returns the holders linking `digest`.
    pub(crate) fn holders_of(&self, digest: &Digest) -> Result<Vec<HolderId>> {
        let d = raw(digest);
        let txn = self.db.begin_read().map_err(db_err)?;
        let Some(table) = open_read(&txn, HOLDERS_OF)? else {
            return Ok(Vec::new());
        };
        table
            .range((&d, 0u64)..=(&d, u64::MAX))
            .map_err(db_err)?
            .map(|e| e.map(|(k, _)| k.value().1).map_err(db_err))
            .collect()
    }

    /// Returns what `holder` uses.
    pub(crate) fn usage(&self, holder: HolderId) -> Result<HolderUsage> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let Some(table) = open_read(&txn, HOLDERS)? else {
            return Ok(HolderUsage::default());
        };
        Ok(table
            .get(holder)
            .map_err(db_err)?
            .map(|v| {
                let (bytes, exclusive, blobs) = v.value();
                HolderUsage {
                    bytes,
                    exclusive,
                    blobs,
                }
            })
            .unwrap_or_default())
    }
}

fn open_read<K: redb::Key + 'static, V: redb::Value + 'static>(
    txn: &redb::ReadTransaction,
    def: TableDefinition<K, V>,
) -> Result<Option<redb::ReadOnlyTable<K, V>>> {
    match txn.open_table(def) {
        Ok(t) => Ok(Some(t)),
        Err(redb::TableError::TableDoesNotExist(_)) => Ok(None),
        Err(e) => Err(db_err(e)),
    }
}

fn labels_of(
    table: Option<&redb::ReadOnlyTable<(u64, &'static Raw), &'static [u8]>>,
    holder: HolderId,
    d: &Raw,
) -> Result<Vec<u8>> {
    let Some(table) = table else {
        return Ok(Vec::new());
    };
    Ok(table
        .get((holder, d))
        .map_err(db_err)?
        .map(|v| v.value().to_vec())
        .unwrap_or_default())
}

fn adjust(
    holders: &mut redb::Table<u64, (u64, u64, u64)>,
    holder: HolderId,
    f: impl FnOnce(&mut (u64, u64, u64)),
) -> std::result::Result<(), redb::Error> {
    let mut v = holders.get(holder)?.map(|v| v.value()).unwrap_or_default();
    f(&mut v);
    holders.insert(holder, v)?;
    Ok(())
}

/// The one holder of `d` other than `except`.
fn other_holder(
    holders_of: &redb::Table<(&Raw, u64), ()>,
    d: &Raw,
    except: HolderId,
) -> std::result::Result<Option<HolderId>, redb::Error> {
    for entry in holders_of.range((d, 0u64)..=(d, u64::MAX))? {
        let (k, _) = entry?;
        let h = k.value().1;
        if h != except {
            return Ok(Some(h));
        }
    }
    Ok(None)
}

/// Records a holding. Returns whether it is new.
fn link_in(
    txn: &redb::WriteTransaction,
    holder: HolderId,
    d: &Raw,
    size: u64,
    created: u64,
    now: u64,
) -> std::result::Result<bool, redb::Error> {
    let mut holdings = txn.open_table(HOLDINGS)?;
    if holdings.get((holder, d))?.is_some() {
        return Ok(false);
    }
    holdings.insert((holder, d), now)?;
    let mut holders_of = txn.open_table(HOLDERS_OF)?;
    holders_of.insert((d, holder), ())?;
    let mut blobs = txn.open_table(BLOBS)?;
    let (size, created, n) = blobs
        .get(d)?
        .map(|v| v.value())
        .unwrap_or((size, created, 0));
    let mut holders = txn.open_table(HOLDERS)?;
    match n {
        0 => adjust(&mut holders, holder, |v| v.1 += size)?,
        1 => {
            if let Some(prev) = other_holder(&holders_of, d, holder)? {
                adjust(&mut holders, prev, |v| v.1 = v.1.saturating_sub(size))?;
            }
        }
        _ => {}
    }
    adjust(&mut holders, holder, |v| {
        v.0 += size;
        v.2 += 1;
    })?;
    blobs.insert(d, (size, created, n + 1))?;
    Ok(true)
}

fn unlink_in(
    txn: &redb::WriteTransaction,
    holder: HolderId,
    d: &Raw,
) -> std::result::Result<Option<u32>, redb::Error> {
    let mut holdings = txn.open_table(HOLDINGS)?;
    if holdings.remove((holder, d))?.is_none() {
        return Ok(None);
    }
    txn.open_table(LABELS)?.remove((holder, d))?;
    let mut holders_of = txn.open_table(HOLDERS_OF)?;
    holders_of.remove((d, holder))?;
    let mut blobs = txn.open_table(BLOBS)?;
    let Some((size, created, n)) = blobs.get(d)?.map(|v| v.value()) else {
        return Ok(Some(0));
    };
    let mut holders = txn.open_table(HOLDERS)?;
    adjust(&mut holders, holder, |v| {
        v.0 = v.0.saturating_sub(size);
        v.2 = v.2.saturating_sub(1);
        if n == 1 {
            v.1 = v.1.saturating_sub(size);
        }
    })?;
    if n == 2
        && let Some(remaining) = other_holder(&holders_of, d, holder)?
    {
        adjust(&mut holders, remaining, |v| v.1 += size)?;
    }
    let remaining = n.saturating_sub(1);
    if remaining == 0 {
        blobs.remove(d)?;
    } else {
        blobs.insert(d, (size, created, remaining))?;
    }
    Ok(Some(remaining))
}
