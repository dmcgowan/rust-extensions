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

use std::os::unix::fs::MetadataExt;

use super::*;

pub(crate) fn open(dir: &tempfile::TempDir) -> Store {
    Store::open(Config {
        state: dir.path().join("state"),
    })
    .unwrap()
}

pub(crate) fn write(store: &Store, holder: &Holder, r#ref: &str, data: &[u8]) -> Result<Digest> {
    let mut w = store.writer(holder, r#ref, Some(data.len() as u64), None)?;
    w.write(data)?;
    w.commit(data.len() as u64, Some(&Digest::of(data)))
}

fn nlink(store: &Store, digest: &Digest) -> u64 {
    fs::metadata(store.global_path(digest)).unwrap().nlink()
}

#[test]
fn commits_and_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let digest = write(&store, &root, "a", b"hello").unwrap();

    let info = store.info(&root, &digest).unwrap();
    assert_eq!(info.size, 5);
    let (file, len) = store.open_blob(&root, &digest).unwrap();
    assert_eq!(len, 5);
    drop(file);
    assert_eq!(store.list(&root).unwrap().len(), 1);
    // Stored once and linked into the view.
    assert_eq!(nlink(&store, &digest), 2);
    // The ingest is gone.
    assert!(store.statuses(&root).unwrap().is_empty());
    let mode = fs::metadata(store.global_path(&digest)).unwrap().mode();
    assert_eq!(mode & 0o777, 0o444);
}

#[test]
fn resumes_an_ingest() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let mut w = store.writer(&root, "r", Some(6), None).unwrap();
    w.write(b"abc").unwrap();
    drop(w);

    let status = store.status(&root, "r").unwrap();
    assert_eq!((status.offset, status.total), (3, 6));

    let mut w = store.writer(&root, "r", None, None).unwrap();
    assert_eq!(w.offset(), 3);
    assert_eq!(w.digest(), Digest::of(b"abc"));
    w.write(b"def").unwrap();
    assert_eq!(w.commit(6, None).unwrap(), Digest::of(b"abcdef"));
}

#[test]
fn a_different_total_restarts_the_ingest() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let mut w = store.writer(&root, "r", Some(6), None).unwrap();
    w.write(b"abc").unwrap();
    drop(w);
    let w = store.writer(&root, "r", Some(10), None).unwrap();
    assert_eq!(w.offset(), 0);
}

#[test]
fn truncates_to_zero() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let mut w = store.writer(&root, "r", None, None).unwrap();
    w.write(b"stale").unwrap();
    w.truncate(0).unwrap();
    w.write(b"new").unwrap();
    assert_eq!(w.commit(3, None).unwrap(), Digest::of(b"new"));
    assert!(w_truncate_rejects_nonzero(&store));
}

fn w_truncate_rejects_nonzero(store: &Store) -> bool {
    let mut w = store.writer(&store.root(), "t", None, None).unwrap();
    matches!(w.truncate(1), Err(Error::InvalidArgument(_)))
}

#[test]
fn a_failed_commit_keeps_the_ingest() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let mut w = store.writer(&root, "r", None, None).unwrap();
    w.write(b"abc").unwrap();
    let err = w.commit(3, Some(&Digest::of(b"abd"))).unwrap_err();
    assert!(matches!(err, Error::FailedPrecondition(_)));

    let w = store.writer(&root, "r", None, None).unwrap();
    let err = w.commit(4, None).unwrap_err();
    assert!(matches!(err, Error::FailedPrecondition(_)));

    let w = store.writer(&root, "r", None, None).unwrap();
    assert_eq!(w.offset(), 3);
    w.commit(3, None).unwrap();
}

#[test]
fn reports_existing_content() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let digest = write(&store, &root, "a", b"x").unwrap();

    assert!(store
        .writer(&root, "b", None, Some(&digest))
        .unwrap_err()
        .is_already_exists());
    assert!(write(&store, &root, "c", b"x")
        .unwrap_err()
        .is_already_exists());
    assert_eq!(nlink(&store, &digest), 2);
    assert!(store.statuses(&root).unwrap().is_empty());
}

#[test]
fn a_ref_has_one_writer() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let w = store.writer(&root, "r", None, None).unwrap();
    assert!(matches!(
        store.writer(&root, "r", None, None),
        Err(Error::Unavailable(_))
    ));
    drop(w);
    store.writer(&root, "r", None, None).unwrap();
}

#[test]
fn deletes_and_removes_unheld_blobs() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let digest = write(&store, &root, "a", b"x").unwrap();
    store.delete(&root, &digest).unwrap();
    assert!(store.info(&root, &digest).unwrap_err().is_not_found());
    assert!(!store.global_path(&digest).exists());
    assert!(store.delete(&root, &digest).unwrap_err().is_not_found());
}

#[test]
fn aborts_ingests() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let mut w = store.writer(&root, "r", None, None).unwrap();
    w.write(b"abc").unwrap();
    drop(w);
    assert_eq!(store.statuses(&root).unwrap().len(), 1);
    store.abort(&root, "r").unwrap();
    assert!(store.status(&root, "r").unwrap_err().is_not_found());
    assert!(store.abort(&root, "r").unwrap_err().is_not_found());
}

#[test]
fn one_process_per_state_directory() {
    let dir = tempfile::tempdir().unwrap();
    let _store = open(&dir);
    assert!(matches!(
        Store::open(Config {
            state: dir.path().join("state"),
        }),
        Err(Error::Unavailable(_))
    ));
}
