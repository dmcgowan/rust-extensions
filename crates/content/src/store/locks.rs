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

//! In-memory locks: digest stripes and ingest refs.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, MutexGuard},
};

use super::{
    error::{Error, Result},
    HolderId,
};
use crate::Digest;

const STRIPES: usize = 4096;

/// Locks serialising every link, unlink and publish of a digest.
pub(crate) struct DigestLocks {
    stripes: Vec<Mutex<()>>,
}

impl DigestLocks {
    pub(crate) fn new() -> Self {
        DigestLocks {
            stripes: (0..STRIPES).map(|_| Mutex::new(())).collect(),
        }
    }

    /// Locks the stripe of `digest`. Never hold two stripes at once.
    pub(crate) fn lock(&self, digest: &Digest) -> MutexGuard<'_, ()> {
        // The first three hex digits pick one of 4096 stripes.
        let i = usize::from_str_radix(&digest.hex()[..3], 16).unwrap_or(0);
        self.stripes[i % STRIPES]
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }
}

/// The ingests open in a writer, keyed by holder and ref.
#[derive(Clone, Default)]
pub(crate) struct IngestLocks {
    held: Arc<Mutex<HashSet<(HolderId, String)>>>,
}

impl IngestLocks {
    /// Locks an ingest, failing with Unavailable when a writer has it.
    pub(crate) fn lock(&self, holder: HolderId, r#ref: &str) -> Result<IngestGuard> {
        let key = (holder, r#ref.to_string());
        if !self.held.lock().unwrap().insert(key.clone()) {
            return Err(Error::Unavailable(format!("ref {} locked", r#ref)));
        }
        Ok(IngestGuard {
            locks: self.clone(),
            key,
        })
    }

    pub(crate) fn is_locked(&self, holder: HolderId, r#ref: &str) -> bool {
        self.held
            .lock()
            .unwrap()
            .contains(&(holder, r#ref.to_string()))
    }
}

/// Releases the ingest lock when dropped.
pub(crate) struct IngestGuard {
    locks: IngestLocks,
    key: (HolderId, String),
}

impl Drop for IngestGuard {
    fn drop(&mut self) {
        self.locks.held.lock().unwrap().remove(&self.key);
    }
}
