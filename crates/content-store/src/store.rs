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

//! The blob store.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

use tokio::io::{AsyncRead, AsyncWriteExt};

use crate::{
    digest::{Digest, Digester},
    error::{Error, Result},
};

/// A content addressable store of immutable blobs.
///
/// Blobs live at `<root>/sha256/<hex>`, so a blob's name is a check of its
/// contents. Writes go to a temporary file and are renamed into place only
/// once the digest matches, which means a partial or corrupt transfer can
/// never be mistaken for a complete one.
///
/// The store owns no references and collects nothing on its own. Whoever holds
/// the references supplies them to [`ContentStore::sweep`].
#[derive(Debug, Clone)]
pub struct ContentStore {
    root: PathBuf,
}

impl ContentStore {
    /// Opens, creating the directory if needed.
    pub async fn open(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        tokio::fs::create_dir_all(root.join("sha256"))
            .await
            .map_err(|e| Error::io(&root, e))?;
        tokio::fs::create_dir_all(root.join("tmp"))
            .await
            .map_err(|e| Error::io(&root, e))?;
        Ok(ContentStore { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Where a blob lives, whether or not it exists.
    pub fn path(&self, digest: &Digest) -> PathBuf {
        self.root.join(digest.algorithm()).join(digest.hex())
    }

    pub async fn exists(&self, digest: &Digest) -> bool {
        tokio::fs::metadata(self.path(digest)).await.is_ok()
    }

    /// Stores `data`, returning its digest.
    pub async fn write(&self, data: impl AsRef<[u8]>) -> Result<Digest> {
        let mut writer = self.writer().await?;
        writer.write(data.as_ref()).await?;
        writer.commit(None).await
    }

    /// Begins a streaming write.
    pub async fn writer(&self) -> Result<BlobWriter> {
        // The temporary name only has to be unique within this process and
        // run; a collision would corrupt an in-flight write, not a stored
        // blob.
        let tmp = self.root.join("tmp").join(format!(
            "ingest-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let file = tokio::fs::File::create(&tmp)
            .await
            .map_err(|e| Error::io(&tmp, e))?;
        Ok(BlobWriter {
            store: self.clone(),
            tmp,
            file: Some(file),
            digester: Digester::new(),
        })
    }

    /// Takes ownership of an existing file, moving it in under its digest.
    ///
    /// For content produced by an external tool that writes to a path, such as
    /// a converted layer. Renaming avoids copying the whole file, which for a
    /// layer image is worth avoiding; a copy is used only when the source is
    /// on another filesystem.
    ///
    /// The file is consumed either way, and is removed if it cannot be
    /// adopted.
    pub async fn adopt(&self, path: impl AsRef<Path>) -> Result<Digest> {
        let path = path.as_ref();
        let digest = digest_of_file(path).await?;
        let target = self.path(&digest);

        match tokio::fs::rename(path, &target).await {
            Ok(()) => Ok(digest),
            Err(_) => {
                // Most likely a cross-device link, so fall back to copying.
                let copied = tokio::fs::copy(path, &target).await;
                let _ = tokio::fs::remove_file(path).await;
                copied.map_err(|e| Error::io(target, e))?;
                Ok(digest)
            }
        }
    }

    /// Opens a blob for reading.
    pub async fn read(&self, digest: &Digest) -> Result<impl AsyncRead + Unpin> {
        let path = self.path(digest);
        tokio::fs::File::open(&path).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                Error::NotFound(digest.clone())
            } else {
                Error::io(path, e)
            }
        })
    }

    /// Reads a whole blob.
    ///
    /// For manifests and configs, which are small. Layers should be streamed.
    pub async fn read_all(&self, digest: &Digest) -> Result<Vec<u8>> {
        let path = self.path(digest);
        match tokio::fs::read(&path).await {
            Ok(data) => Ok(data),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                Err(Error::NotFound(digest.clone()))
            }
            Err(e) => Err(Error::io(path, e)),
        }
    }

    /// The size of a blob.
    pub async fn size(&self, digest: &Digest) -> Result<u64> {
        let path = self.path(digest);
        match tokio::fs::metadata(&path).await {
            Ok(m) => Ok(m.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                Err(Error::NotFound(digest.clone()))
            }
            Err(e) => Err(Error::io(path, e)),
        }
    }

    /// Removes a blob. Removing one that is absent is not an error.
    pub async fn delete(&self, digest: &Digest) -> Result<()> {
        match tokio::fs::remove_file(self.path(digest)).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::io(self.path(digest), e)),
        }
    }

    /// Every blob currently stored.
    pub async fn list(&self) -> Result<Vec<Digest>> {
        let dir = self.root.join("sha256");
        let mut entries = match tokio::fs::read_dir(&dir).await {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(Error::io(dir, e)),
        };

        let mut digests = Vec::new();
        while let Some(entry) = entries.next_entry().await.map_err(|e| Error::io(&dir, e))? {
            if let Some(name) = entry.file_name().to_str()
                && let Ok(digest) = Digest::parse(&format!("sha256:{name}"))
            {
                digests.push(digest);
            }
        }
        Ok(digests)
    }

    /// Deletes every blob not in `live`, returning how many went.
    ///
    /// This is the whole of garbage collection. Because an image record names
    /// its own blobs, the live set can be computed directly and none of
    /// containerd's reference labels or leases are needed.
    pub async fn sweep(&self, live: &HashSet<Digest>) -> Result<usize> {
        let mut removed = 0;
        for digest in self.list().await? {
            if !live.contains(&digest) {
                self.delete(&digest).await?;
                removed += 1;
            }
        }
        Ok(removed)
    }

    /// Removes temporary files left by writes that never completed.
    pub async fn clean_tmp(&self) -> Result<usize> {
        let dir = self.root.join("tmp");
        let mut entries = match tokio::fs::read_dir(&dir).await {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(Error::io(dir, e)),
        };
        let mut removed = 0;
        while let Some(entry) = entries.next_entry().await.map_err(|e| Error::io(&dir, e))? {
            if tokio::fs::remove_file(entry.path()).await.is_ok() {
                removed += 1;
            }
        }
        Ok(removed)
    }
}

static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Hashes a file without holding it in memory.
async fn digest_of_file(path: &Path) -> Result<Digest> {
    use tokio::io::AsyncReadExt;

    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|e| Error::io(path, e))?;
    let mut digester = Digester::new();
    let mut buf = vec![0u8; 128 * 1024];
    loop {
        let n = file.read(&mut buf).await.map_err(|e| Error::io(path, e))?;
        if n == 0 {
            break;
        }
        digester.update(&buf[..n]);
    }
    Ok(digester.digest())
}

/// A blob being written.
///
/// Dropping without committing discards the partial write.
pub struct BlobWriter {
    store: ContentStore,
    tmp: PathBuf,
    file: Option<tokio::fs::File>,
    digester: Digester,
}

impl BlobWriter {
    /// Appends to the blob.
    pub async fn write(&mut self, data: &[u8]) -> Result<()> {
        let file = self.file.as_mut().expect("writer already committed");
        file.write_all(data)
            .await
            .map_err(|e| Error::io(&self.tmp, e))?;
        self.digester.update(data);
        Ok(())
    }

    /// Bytes written so far.
    pub fn len(&self) -> u64 {
        self.digester.len()
    }

    pub fn is_empty(&self) -> bool {
        self.digester.is_empty()
    }

    /// Finishes the blob and moves it into place, returning its digest.
    ///
    /// When `expected` is given the content is checked against it, and the
    /// blob is discarded on a mismatch rather than stored under the wrong
    /// name.
    pub async fn commit(mut self, expected: Option<&Digest>) -> Result<Digest> {
        let mut file = self.file.take().expect("writer already committed");
        let result = async {
            file.flush().await?;
            file.sync_all().await
        }
        .await;
        drop(file);
        if let Err(e) = result {
            let _ = tokio::fs::remove_file(&self.tmp).await;
            return Err(Error::io(&self.tmp, e));
        }

        let actual = std::mem::take(&mut self.digester).digest();
        if let Some(expected) = expected
            && *expected != actual
        {
            let _ = tokio::fs::remove_file(&self.tmp).await;
            return Err(Error::DigestMismatch {
                expected: expected.clone(),
                actual,
            });
        }

        let target = self.store.path(&actual);
        // Renaming over an existing blob is harmless: same digest, same bytes.
        if let Err(e) = tokio::fs::rename(&self.tmp, &target).await {
            let _ = tokio::fs::remove_file(&self.tmp).await;
            return Err(Error::io(target, e));
        }
        Ok(actual)
    }
}

impl Drop for BlobWriter {
    fn drop(&mut self) {
        if self.file.is_some() {
            // Never committed, so the partial blob is worthless. Best effort:
            // clean_tmp catches anything missed.
            let _ = std::fs::remove_file(&self.tmp);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn store() -> (tempfile::TempDir, ContentStore) {
        let tmp = tempfile::tempdir().unwrap();
        let store = ContentStore::open(tmp.path().join("content"))
            .await
            .unwrap();
        (tmp, store)
    }

    #[tokio::test]
    async fn round_trips_a_blob() {
        let (_tmp, store) = store().await;
        let digest = store.write(b"hello").await.unwrap();

        assert_eq!(digest, Digest::of(b"hello"));
        assert!(store.exists(&digest).await);
        assert_eq!(store.read_all(&digest).await.unwrap(), b"hello");
        assert_eq!(store.size(&digest).await.unwrap(), 5);
    }

    #[tokio::test]
    async fn a_blob_is_named_by_its_contents() {
        let (_tmp, store) = store().await;
        let digest = store.write(b"payload").await.unwrap();
        assert_eq!(
            store.path(&digest).file_name().unwrap().to_str().unwrap(),
            digest.hex()
        );
    }

    #[tokio::test]
    async fn writing_the_same_blob_twice_is_idempotent() {
        let (_tmp, store) = store().await;
        let a = store.write(b"same").await.unwrap();
        let b = store.write(b"same").await.unwrap();
        assert_eq!(a, b);
        assert_eq!(store.list().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn streams_in_pieces() {
        let (_tmp, store) = store().await;
        let mut w = store.writer().await.unwrap();
        w.write(b"one ").await.unwrap();
        w.write(b"two ").await.unwrap();
        w.write(b"three").await.unwrap();
        assert_eq!(w.len(), 13);

        let digest = w.commit(None).await.unwrap();
        assert_eq!(store.read_all(&digest).await.unwrap(), b"one two three");
    }

    #[tokio::test]
    async fn rejects_content_that_does_not_match_its_digest() {
        // The point of the store: a corrupt transfer must never be mistaken
        // for a complete one.
        let (_tmp, store) = store().await;
        let mut w = store.writer().await.unwrap();
        w.write(b"actual contents").await.unwrap();

        let claimed = Digest::of(b"something else");
        let err = w.commit(Some(&claimed)).await.unwrap_err();
        assert!(matches!(err, Error::DigestMismatch { .. }), "got {err}");

        assert!(!store.exists(&claimed).await);
        assert!(!store.exists(&Digest::of(b"actual contents")).await);
        assert!(store.list().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn accepts_content_matching_its_digest() {
        let (_tmp, store) = store().await;
        let mut w = store.writer().await.unwrap();
        w.write(b"verified").await.unwrap();
        let digest = w.commit(Some(&Digest::of(b"verified"))).await.unwrap();
        assert!(store.exists(&digest).await);
    }

    #[tokio::test]
    async fn an_abandoned_write_leaves_no_blob() {
        let (_tmp, store) = store().await;
        {
            let mut w = store.writer().await.unwrap();
            w.write(b"never committed").await.unwrap();
        }
        assert!(store.list().await.unwrap().is_empty());
        assert!(!store.exists(&Digest::of(b"never committed")).await);
    }

    #[tokio::test]
    async fn reports_a_missing_blob() {
        let (_tmp, store) = store().await;
        let missing = Digest::of(b"absent");
        assert!(matches!(
            store.read_all(&missing).await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            store.size(&missing).await,
            Err(Error::NotFound(_))
        ));
        // Deleting one that is not there is fine.
        store.delete(&missing).await.unwrap();
    }

    #[tokio::test]
    async fn sweep_keeps_only_the_live_set() {
        let (_tmp, store) = store().await;
        let keep = store.write(b"referenced").await.unwrap();
        let also = store.write(b"also referenced").await.unwrap();
        let drop_me = store.write(b"unreferenced").await.unwrap();

        let live: HashSet<_> = [keep.clone(), also.clone()].into_iter().collect();
        assert_eq!(store.sweep(&live).await.unwrap(), 1);

        assert!(store.exists(&keep).await);
        assert!(store.exists(&also).await);
        assert!(!store.exists(&drop_me).await);
    }

    #[tokio::test]
    async fn sweep_with_nothing_live_empties_the_store() {
        let (_tmp, store) = store().await;
        store.write(b"a").await.unwrap();
        store.write(b"b").await.unwrap();
        assert_eq!(store.sweep(&HashSet::new()).await.unwrap(), 2);
        assert!(store.list().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn adopts_a_file_produced_elsewhere() {
        let (tmp, store) = store().await;
        let external = tmp.path().join("converted.erofs");
        std::fs::write(&external, b"produced by a tool").unwrap();

        let digest = store.adopt(&external).await.unwrap();

        assert_eq!(digest, Digest::of(b"produced by a tool"));
        assert_eq!(
            store.read_all(&digest).await.unwrap(),
            b"produced by a tool"
        );
        assert!(!external.exists(), "the source must be consumed");
    }

    #[tokio::test]
    async fn reopening_finds_existing_blobs() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("content");
        let digest = {
            let store = ContentStore::open(&root).await.unwrap();
            store.write(b"persisted").await.unwrap()
        };
        let store = ContentStore::open(&root).await.unwrap();
        assert!(store.exists(&digest).await);
        assert_eq!(store.list().await.unwrap(), vec![digest]);
    }
}
