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

//! Size and ingest limits of subtrees (§11).
//!
//! Everything added anywhere in a subtree is charged against the endpoint
//! and every ancestor. A charge which would exceed any limit on that path
//! fails and changes nothing.

use std::{
    collections::HashMap,
    path::PathBuf,
    time::{Duration, Instant},
};

use super::{
    error::{Error, Result},
    HolderId,
};

#[derive(Debug, Clone, Copy, Default)]
struct Entry {
    parent: Option<HolderId>,
    limit_bytes: u64,
    limit_ingests: u64,
    used_bytes: u64,
    used_ingests: u64,
    subtree_bytes: u64,
    subtree_ingests: u64,
}

/// The size accounting of a subtree.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SubtreeUsage {
    pub limit_bytes: u64,
    pub limit_ingests: u64,
    /// Bytes charged to the endpoint and its subtree.
    pub bytes: u64,
    /// Ingests open in the endpoint and its subtree.
    pub ingests: u64,
    /// What the subtree can still add, after every ancestor's limit and the
    /// free-space floor.
    pub available_bytes: u64,
}

pub(crate) struct Quota {
    entries: HashMap<HolderId, Entry>,
    state: PathBuf,
    min_free_bytes: u64,
    free: Option<(Instant, u64)>,
}

fn exhausted() -> Error {
    Error::ResourceExhausted("content size limit exceeded".into())
}

impl Quota {
    pub(crate) fn new(state: PathBuf, min_free_bytes: u64) -> Self {
        Quota {
            entries: HashMap::new(),
            state,
            min_free_bytes,
            free: None,
        }
    }

    /// Adds an endpoint with nothing charged.
    pub(crate) fn add(
        &mut self,
        id: HolderId,
        parent: Option<HolderId>,
        limit_bytes: u64,
        limit_ingests: u64,
    ) {
        self.entries.insert(
            id,
            Entry {
                parent,
                limit_bytes,
                limit_ingests,
                ..Default::default()
            },
        );
    }

    pub(crate) fn set_limits(&mut self, id: HolderId, bytes: Option<u64>, ingests: Option<u64>) {
        if let Some(e) = self.entries.get_mut(&id) {
            if let Some(bytes) = bytes {
                e.limit_bytes = bytes;
            }
            if let Some(ingests) = ingests {
                e.limit_ingests = ingests;
            }
        }
    }

    /// Removes endpoints, releasing what their subtree used from the
    /// ancestors of `top`.
    pub(crate) fn remove(&mut self, top: HolderId, ids: &[HolderId]) {
        if let Some(e) = self.entries.get(&top).copied() {
            let mut current = e.parent;
            while let Some(id) = current {
                let Some(a) = self.entries.get_mut(&id) else {
                    break;
                };
                a.subtree_bytes = a.subtree_bytes.saturating_sub(e.subtree_bytes);
                a.subtree_ingests = a.subtree_ingests.saturating_sub(e.subtree_ingests);
                current = a.parent;
            }
        }
        for id in ids {
            self.entries.remove(id);
        }
    }

    /// The ids from `id` up to the root.
    fn path(&self, id: HolderId) -> Vec<HolderId> {
        let mut out = Vec::new();
        let mut current = Some(id);
        while let Some(c) = current {
            let Some(e) = self.entries.get(&c) else { break };
            out.push(c);
            current = e.parent;
        }
        out
    }

    fn free_bytes(&mut self) -> u64 {
        if let Some((at, free)) = self.free
            && at.elapsed() < Duration::from_secs(1)
        {
            return free;
        }
        // The field types differ between platforms.
        #[allow(clippy::unnecessary_cast)]
        let free = nix::sys::statvfs::statvfs(&self.state)
            .map(|s| s.blocks_available() as u64 * s.fragment_size() as u64)
            .unwrap_or(u64::MAX);
        self.free = Some((Instant::now(), free));
        free
    }

    /// Charges `bytes` and `ingests` to `id` and its ancestors. With `check`,
    /// a charge over any limit, or below the free-space floor, fails and
    /// changes nothing.
    pub(crate) fn charge(
        &mut self,
        id: HolderId,
        bytes: u64,
        ingests: u64,
        check: bool,
    ) -> Result<()> {
        let path = self.path(id);
        if check {
            for a in &path {
                let e = &self.entries[a];
                if e.limit_bytes != 0 && e.subtree_bytes.saturating_add(bytes) > e.limit_bytes {
                    return Err(exhausted());
                }
                if ingests > 0
                    && e.limit_ingests != 0
                    && e.subtree_ingests.saturating_add(ingests) > e.limit_ingests
                {
                    return Err(Error::ResourceExhausted(
                        "content ingest limit exceeded".into(),
                    ));
                }
            }
            if bytes > 0 && self.min_free_bytes > 0 {
                let free = self.free_bytes();
                if free < self.min_free_bytes.saturating_add(bytes) {
                    return Err(exhausted());
                }
                // Count the charge until the next statvfs.
                if let Some((at, f)) = self.free {
                    self.free = Some((at, f.saturating_sub(bytes)));
                }
            }
        }
        if let Some(e) = self.entries.get_mut(&id) {
            e.used_bytes += bytes;
            e.used_ingests += ingests;
        }
        for a in path {
            let e = self.entries.get_mut(&a).unwrap();
            e.subtree_bytes += bytes;
            e.subtree_ingests += ingests;
        }
        Ok(())
    }

    /// Releases `bytes` and `ingests` from `id` and its ancestors. An
    /// endpoint removed since is ignored.
    pub(crate) fn release(&mut self, id: HolderId, bytes: u64, ingests: u64) {
        let path = self.path(id);
        if let Some(e) = self.entries.get_mut(&id) {
            e.used_bytes = e.used_bytes.saturating_sub(bytes);
            e.used_ingests = e.used_ingests.saturating_sub(ingests);
        }
        for a in path {
            let e = self.entries.get_mut(&a).unwrap();
            e.subtree_bytes = e.subtree_bytes.saturating_sub(bytes);
            e.subtree_ingests = e.subtree_ingests.saturating_sub(ingests);
        }
        if bytes > 0 {
            self.free = None;
        }
    }

    /// Checks that `bytes` more could be charged to `id`.
    pub(crate) fn check(&mut self, id: HolderId, bytes: u64) -> Result<()> {
        if bytes > self.available(id) {
            return Err(exhausted());
        }
        Ok(())
    }

    /// What `id` can still add.
    fn available(&mut self, id: HolderId) -> u64 {
        let mut available = u64::MAX;
        for a in self.path(id) {
            let e = &self.entries[&a];
            if e.limit_bytes != 0 {
                available = available.min(e.limit_bytes.saturating_sub(e.subtree_bytes));
            }
        }
        if self.min_free_bytes > 0 {
            available = available.min(self.free_bytes().saturating_sub(self.min_free_bytes));
        }
        available
    }

    pub(crate) fn usage(&mut self, id: HolderId) -> Result<SubtreeUsage> {
        let e = *self
            .entries
            .get(&id)
            .ok_or_else(|| Error::NotFound(format!("endpoint {id}")))?;
        Ok(SubtreeUsage {
            limit_bytes: e.limit_bytes,
            limit_ingests: e.limit_ingests,
            bytes: e.subtree_bytes,
            ingests: e.subtree_ingests,
            available_bytes: self.available(id),
        })
    }
}
