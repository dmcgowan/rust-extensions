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

use std::{
    os::unix::fs::{MetadataExt, PermissionsExt},
    time::Duration,
};

use super::*;

pub(crate) fn open(dir: &tempfile::TempDir) -> Store {
    let store = Store::open(Config::new(dir.path().join("state"))).unwrap();
    store.wait_ready();
    store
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
    store.cleanup().unwrap();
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
        Store::open(Config::new(dir.path().join("state"))),
        Err(Error::Unavailable(_))
    ));
}

/// root → p → {c1 → g, c2}, all shared unless `isolated` names one.
pub(crate) struct Family {
    pub store: Store,
    pub root: Holder,
    pub p: Holder,
    pub c1: Holder,
    pub c2: Holder,
    pub g: Holder,
}

pub(crate) fn family(dir: &tempfile::TempDir, isolated: &[&str]) -> Family {
    let store = open(dir);
    let spec = |name: &str| EndpointSpec {
        policy: if isolated.contains(&name) {
            Policy::Isolated
        } else {
            Policy::Shared
        },
        ..Default::default()
    };
    let p = store.create_endpoint(ROOT, "p", spec("p")).unwrap().id();
    let c1 = store.create_endpoint(p, "c1", spec("c1")).unwrap().id();
    let c2 = store.create_endpoint(p, "c2", spec("c2")).unwrap().id();
    let g = store.create_endpoint(c1, "g", spec("g")).unwrap().id();
    Family {
        root: store.root(),
        p: store.holder(p).unwrap(),
        c1: store.holder(c1).unwrap(),
        c2: store.holder(c2).unwrap(),
        g: store.holder(g).unwrap(),
        store,
    }
}

impl Family {
    fn get(&self, name: &str) -> &Holder {
        match name {
            "root" => &self.root,
            "p" => &self.p,
            "c1" => &self.c1,
            "c2" => &self.c2,
            "g" => &self.g,
            _ => unreachable!(),
        }
    }
}

#[test]
fn shares_with_the_parent_and_the_subtree_only() {
    // (holder of the content, requester, whether the requester can take it)
    let cases = [
        ("root", "p", true),
        ("c1", "p", true),
        ("c2", "p", true),
        ("g", "p", true),
        ("p", "c1", true),
        ("g", "c1", true),
        ("root", "c1", false),
        ("c2", "c1", false),
        ("p", "c2", true),
        ("root", "c2", false),
        ("c1", "c2", false),
        ("g", "c2", false),
        ("c1", "g", true),
        ("root", "g", false),
        ("p", "g", false),
        ("c2", "g", false),
        ("p", "root", true),
        ("g", "root", true),
    ];
    for (holder, requester, visible) in cases {
        let dir = tempfile::tempdir().unwrap();
        let f = family(&dir, &[]);
        let digest = write(&f.store, f.get(holder), "x", holder.as_bytes()).unwrap();
        let got = f.store.info(f.get(requester), &digest);
        assert_eq!(
            got.is_ok(),
            visible,
            "{requester} taking content held by {holder}: {got:?}"
        );
        if visible {
            // Taking content links it into the requester's view.
            assert!(f.store.open_blob(f.get(requester), &digest).is_ok());
            assert_eq!(nlink(&f.store, &digest), 3);
        }
    }
}

#[test]
fn content_moves_once_taken() {
    let dir = tempfile::tempdir().unwrap();
    let f = family(&dir, &[]);
    let digest = write(&f.store, &f.c1, "x", b"from c1").unwrap();
    assert!(f.store.info(&f.c2, &digest).unwrap_err().is_not_found());
    f.store.info(&f.p, &digest).unwrap();
    f.store.info(&f.c2, &digest).unwrap();
}

#[test]
fn isolated_endpoints_upload_in_full_and_store_once() {
    let dir = tempfile::tempdir().unwrap();
    let f = family(&dir, &["c1"]);
    let digest = write(&f.store, &f.p, "x", b"shared").unwrap();
    assert!(f.store.info(&f.c1, &digest).unwrap_err().is_not_found());
    // A full upload commits by linking the stored blob, as new content.
    assert_eq!(write(&f.store, &f.c1, "x", b"shared").unwrap(), digest);
    f.store.info(&f.c1, &digest).unwrap();
    assert_eq!(nlink(&f.store, &digest), 3);
}

#[test]
fn unrelated_endpoints_store_content_once() {
    let dir = tempfile::tempdir().unwrap();
    let f = family(&dir, &[]);
    let digest = write(&f.store, &f.c2, "x", b"same").unwrap();
    assert!(f.store.info(&f.g, &digest).unwrap_err().is_not_found());
    assert_eq!(write(&f.store, &f.g, "x", b"same").unwrap(), digest);
    assert_eq!(nlink(&f.store, &digest), 3);
}

#[test]
fn deleting_from_one_endpoint_keeps_it_for_others() {
    let dir = tempfile::tempdir().unwrap();
    let f = family(&dir, &[]);
    let digest = write(&f.store, &f.c1, "x", b"kept").unwrap();
    f.store.info(&f.p, &digest).unwrap();
    f.store.delete(&f.c1, &digest).unwrap();
    assert!(f
        .store
        .held_info(&f.c1, &digest)
        .unwrap_err()
        .is_not_found());
    f.store.info(&f.p, &digest).unwrap();
    f.store.delete(&f.p, &digest).unwrap();
    f.store.cleanup().unwrap();
    assert!(!f.store.global_path(&digest).exists());
}

#[test]
fn the_tree_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let ids = {
        let f = family(&dir, &["c2"]);
        (f.p.id, f.c1.id, f.c2.id, f.g.id)
    };
    let store = open(&dir);
    store.with_tree(|tree| {
        assert_eq!(tree.resolve(ROOT, &["p".into()]).unwrap(), ids.0);
        assert_eq!(
            tree.resolve(ROOT, &["p".into(), "c1".into(), "g".into()])
                .unwrap(),
            ids.3
        );
        assert_eq!(tree.get(ids.2).unwrap().record.policy, Policy::Isolated);
    });
    // New endpoints do not reuse ids.
    let new = store
        .create_endpoint(ROOT, "q", EndpointSpec::default())
        .unwrap();
    assert!(new.id() > ids.3);
}

#[test]
fn rejects_invalid_and_duplicate_endpoints() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    for id in ["", "-a", "a/b", "..", &"a".repeat(65)] {
        assert!(matches!(
            store.create_endpoint(ROOT, id, EndpointSpec::default()),
            Err(Error::InvalidArgument(_))
        ));
    }
    store
        .create_endpoint(ROOT, "a", EndpointSpec::default())
        .unwrap();
    assert!(store
        .create_endpoint(ROOT, "a", EndpointSpec::default())
        .unwrap_err()
        .is_already_exists());
    let mut parent = ROOT;
    for i in 0..8 {
        parent = store
            .create_endpoint(parent, &format!("d{i}"), EndpointSpec::default())
            .unwrap()
            .id();
    }
    assert!(matches!(
        store.create_endpoint(parent, "deep", EndpointSpec::default()),
        Err(Error::InvalidArgument(_))
    ));
}

#[test]
fn removes_incomplete_endpoints_at_startup() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = open(&dir);
        store
            .create_endpoint(ROOT, "a", EndpointSpec::default())
            .unwrap();
    }
    let partial = dir.path().join("state/root/endpoints/partial");
    fs::create_dir_all(partial.join("blobs")).unwrap();
    let store = open(&dir);
    assert!(!partial.exists());
    store.with_tree(|tree| assert!(tree.resolve(ROOT, &["a".into()]).is_ok()));
}

fn usage(store: &Store, holder: &Holder) -> (u64, u64, u64) {
    let u = store.usage(holder.id).unwrap();
    (u.bytes, u.exclusive, u.blobs)
}

#[test]
fn accounts_exclusive_and_shared_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let f = family(&dir, &[]);
    let a = write(&f.store, &f.c1, "a", b"aaaa").unwrap();
    write(&f.store, &f.c1, "b", b"bb").unwrap();
    assert_eq!(usage(&f.store, &f.c1), (6, 6, 2));

    // Shared with p: only b stays exclusive to c1.
    f.store.info(&f.p, &a).unwrap();
    assert_eq!(usage(&f.store, &f.c1), (6, 2, 2));
    assert_eq!(usage(&f.store, &f.p), (4, 0, 1));

    // c1 lets go of a: p now holds it alone.
    f.store.delete(&f.c1, &a).unwrap();
    assert_eq!(usage(&f.store, &f.c1), (2, 2, 1));
    assert_eq!(usage(&f.store, &f.p), (4, 4, 1));
}

#[test]
fn the_index_answers_lookups() {
    let dir = tempfile::tempdir().unwrap();
    let f = family(&dir, &[]);
    let digest = write(&f.store, &f.c2, "a", b"indexed").unwrap();
    let info = f.store.info(&f.c2, &digest).unwrap();
    assert_eq!(info.size, 7);
    assert_eq!(f.store.list(&f.c2).unwrap(), vec![info]);
    assert_eq!(
        f.store.inner.index.holders_of(&digest).unwrap(),
        vec![f.c2.id]
    );
}

/// A holder's content and usage, to compare across restarts.
type HolderState = (HolderId, Vec<(Digest, u64)>, (u64, u64, u64));

/// Records a state of the store to compare across restarts.
fn snapshot(store: &Store) -> Vec<HolderState> {
    let mut ids: Vec<HolderId> = store.with_tree(|t| t.nodes().map(|n| n.id()).collect());
    ids.sort();
    ids.into_iter()
        .map(|id| {
            let holder = store.holder(id).unwrap();
            let mut held: Vec<(Digest, u64)> = store
                .list(&holder)
                .unwrap()
                .into_iter()
                .map(|i| (i.digest, i.size))
                .collect();
            held.sort();
            (id, held, usage(store, &holder))
        })
        .collect()
}

#[test]
fn rebuilds_the_index_after_an_unclean_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let before = {
        let f = family(&dir, &[]);
        let a = write(&f.store, &f.c1, "a", b"one").unwrap();
        write(&f.store, &f.c2, "b", b"two").unwrap();
        f.store.info(&f.p, &a).unwrap();
        let before = snapshot(&f.store);
        // A crash: the index is never closed, and keeps the last checkpoint.
        f.store.inner.index_trusted.store(false, Ordering::Relaxed);
        before
    };
    let store = open(&dir);
    assert_eq!(snapshot(&store), before);
}

#[test]
fn a_rebuild_removes_ingests_a_crash_damaged() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = open(&dir);
        let root = store.root();
        drop(store.writer(&root, "intact", None, None).unwrap());
        drop(store.writer(&root, "lost", None, None).unwrap());
        // The ref is written without a sync, so a crash may empty it.
        fs::write(ingest::ingest_dir(&root, "lost").join("ref"), "").unwrap();
        store.inner.index_trusted.store(false, Ordering::Relaxed);
    }
    let store = open(&dir);
    store.wait_ready();
    let statuses = store.statuses(&store.root()).unwrap();
    assert_eq!(
        statuses
            .iter()
            .map(|s| s.r#ref.as_str())
            .collect::<Vec<_>>(),
        ["intact"]
    );
}

#[test]
fn a_clean_restart_keeps_the_index() {
    let dir = tempfile::tempdir().unwrap();
    let before = {
        let f = family(&dir, &[]);
        write(&f.store, &f.g, "a", b"kept").unwrap();
        snapshot(&f.store)
    };
    let store = open(&dir);
    assert_eq!(snapshot(&store), before);
}

#[test]
fn uses_the_filesystem_when_the_index_is_distrusted() {
    let dir = tempfile::tempdir().unwrap();
    let f = family(&dir, &[]);
    let digest = write(&f.store, &f.c1, "a", b"fs").unwrap();
    f.store.inner.index_trusted.store(false, Ordering::Relaxed);
    assert_eq!(f.store.info(&f.c1, &digest).unwrap().size, 2);
    assert_eq!(f.store.list(&f.c1).unwrap().len(), 1);
    // Scope falls back to looking in the parent's and subtree's views.
    f.store.info(&f.p, &digest).unwrap();
    assert!(f.store.usage(f.p.id).is_err());
}

#[test]
fn startup_removes_blobs_no_holder_links() {
    let dir = tempfile::tempdir().unwrap();
    let orphan = {
        let store = open(&dir);
        let digest = write(&store, &store.root(), "a", b"orphan").unwrap();
        // A crash after unlinking the view's link but before removing the
        // blob.
        fs::remove_file(store.root().blob_path(&digest)).unwrap();
        store.inner.index_trusted.store(false, Ordering::Relaxed);
        store.global_path(&digest)
    };
    assert!(orphan.exists());
    let _store = open(&dir);
    assert!(!orphan.exists());
}

#[test]
fn deletes_are_released_by_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let digest = write(&store, &root, "a", b"deferred").unwrap();
    store.delete(&root, &digest).unwrap();
    // Gone from the view at once, still stored until cleanup.
    assert!(store.info(&root, &digest).unwrap_err().is_not_found());
    assert!(store.global_path(&digest).exists());
    let freed = store.cleanup().unwrap();
    assert_eq!(freed.blobs, vec![(digest.clone(), 8)]);
    assert!(!store.global_path(&digest).exists());
}

#[test]
fn content_linked_again_survives_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let digest = write(&store, &root, "a", b"again").unwrap();
    store.delete(&root, &digest).unwrap();
    // Committed again before the cleanup, as new content: the stored blob
    // is reused, and the commit does not report it as existing.
    assert_eq!(write(&store, &root, "b", b"again").unwrap(), digest);
    assert!(store.cleanup().unwrap().blobs.is_empty());
    store.info(&root, &digest).unwrap();
}

#[test]
fn aborts_are_released_by_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let mut w = store.writer(&root, "r", None, None).unwrap();
    w.write(b"abc").unwrap();
    drop(w);
    store.abort(&root, "r").unwrap();
    let trash = dir.path().join("state/trash");
    assert_eq!(fs::read_dir(&trash).unwrap().count(), 1);
    assert_eq!(store.cleanup().unwrap().trash, 1);
    assert_eq!(fs::read_dir(&trash).unwrap().count(), 0);
    // The ref can be used again.
    write(&store, &root, "r", b"new").unwrap();
}

#[test]
fn the_drainer_releases_without_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = Config::new(dir.path().join("state"));
    config.gc.debounce = Duration::from_millis(20);
    config.gc.max_delay = Duration::from_millis(100);
    let store = Store::open(config).unwrap();
    let root = store.root();
    let digest = write(&store, &root, "a", b"drained").unwrap();
    store.delete(&root, &digest).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while store.global_path(&digest).exists() {
        assert!(std::time::Instant::now() < deadline, "drainer did not run");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(store.inner.pending.len(), 0);
}

#[test]
fn shutdown_releases_pending_removals() {
    let dir = tempfile::tempdir().unwrap();
    let global = {
        let store = open(&dir);
        let root = store.root();
        let digest = write(&store, &root, "a", b"shutdown").unwrap();
        store.delete(&root, &digest).unwrap();
        store.global_path(&digest)
    };
    assert!(!global.exists());
}

#[test]
fn expires_idle_ingests() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = Config::new(dir.path().join("state"));
    config.gc.ingest_expiry = Duration::ZERO;
    let store = Store::open(config).unwrap();
    let root = store.root();
    let open_writer = store.writer(&root, "open", None, None).unwrap();
    drop(store.writer(&root, "idle", None, None).unwrap());
    assert_eq!(store.expire_ingests().unwrap(), 1);
    assert_eq!(store.statuses(&root).unwrap()[0].r#ref, "open");
    drop(open_writer);
}

#[test]
fn tears_down_a_subtree() {
    let dir = tempfile::tempdir().unwrap();
    let f = family(&dir, &[]);
    let shared = write(&f.store, &f.c1, "a", b"shared").unwrap();
    f.store.info(&f.p, &shared).unwrap();
    let only_c1 = write(&f.store, &f.c1, "b", b"c1 only").unwrap();
    let only_g = write(&f.store, &f.g, "c", b"g").unwrap();
    let mut w = f.store.writer(&f.g, "ingest", None, None).unwrap();
    w.write(b"partial").unwrap();
    drop(w);

    let expected =
        f.store.usage(f.c1.id).unwrap().exclusive + f.store.usage(f.g.id).unwrap().exclusive;
    let freed = f.store.remove_endpoint(f.c1.id).unwrap();
    assert_eq!(freed, expected);
    assert_eq!(freed, 8);
    assert!(!f.c1.dir.exists());
    f.store.with_tree(|tree| {
        assert!(tree.get(f.c1.id).is_err());
        assert!(tree.get(f.g.id).is_err());
        assert!(tree.resolve(ROOT, &["p".into(), "c1".into()]).is_err());
    });
    let released = f.store.cleanup().unwrap();
    assert_eq!(released.bytes(), 8);
    assert!(!f.store.global_path(&only_c1).exists());
    assert!(!f.store.global_path(&only_g).exists());
    // Still held by p.
    f.store.info(&f.p, &shared).unwrap();
    assert_eq!(nlink(&f.store, &shared), 2);
    assert!(f.store.usage(f.c1.id).unwrap() == HolderUsage::default());
}

#[test]
fn the_root_endpoint_cannot_be_removed() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    assert!(matches!(
        store.remove_endpoint(ROOT),
        Err(Error::InvalidArgument(_))
    ));
}

fn limited(store: &Store, parent: HolderId, id: &str, bytes: u64, ingests: u64) -> Holder {
    let node = store
        .create_endpoint(
            parent,
            id,
            EndpointSpec {
                limit_bytes: bytes,
                limit_ingests: ingests,
                ..Default::default()
            },
        )
        .unwrap();
    store.holder(node.id()).unwrap()
}

fn used(store: &Store, holder: &Holder) -> (u64, u64) {
    let u = store.subtree_usage(holder.id).unwrap();
    (u.bytes, u.ingests)
}

fn exhausted<T: std::fmt::Debug>(r: Result<T>) -> bool {
    matches!(r, Err(Error::ResourceExhausted(_)))
}

#[test]
fn charges_writes_and_holdings_against_every_ancestor() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let p = limited(&store, ROOT, "p", 10, 0);
    let c = limited(&store, p.id, "c", 100, 0);

    let mut w = store.writer(&c, "a", None, None).unwrap();
    w.write(b"12345678").unwrap();
    assert_eq!(used(&store, &c), (8, 1));
    assert_eq!(used(&store, &p), (8, 1));
    // The parent's limit applies to the child.
    assert!(exhausted(w.write(b"abc")));
    assert_eq!(w.offset(), 8);
    w.commit(8, None).unwrap();
    assert_eq!(used(&store, &c), (8, 0));
    assert_eq!(used(&store, &store.root()), (8, 0));
    assert_eq!(store.subtree_usage(c.id).unwrap().available_bytes, 2);
}

#[test]
fn rejects_content_that_cannot_fit_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let c = limited(&store, ROOT, "c", 10, 0);
    assert!(exhausted(store.writer(&c, "a", Some(11), None)));
    assert_eq!(used(&store, &c), (0, 0));
    store.writer(&c, "a", Some(10), None).unwrap();
}

#[test]
fn taking_content_from_scope_is_charged() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let digest = write(&store, &store.root(), "a", b"0123456789").unwrap();
    let small = limited(&store, ROOT, "small", 5, 0);
    assert!(exhausted(store.info(&small, &digest)));
    assert!(store.open_blob(&small, &digest).is_err());
    let big = limited(&store, ROOT, "big", 50, 0);
    store.info(&big, &digest).unwrap();
    assert_eq!(used(&store, &big), (10, 0));
}

#[test]
fn releases_charges() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let c = limited(&store, ROOT, "c", 100, 0);
    let digest = write(&store, &c, "a", b"abc").unwrap();
    assert_eq!(used(&store, &c), (3, 0));
    store.delete(&c, &digest).unwrap();
    assert_eq!(used(&store, &c), (0, 0));

    let mut w = store.writer(&c, "t", None, None).unwrap();
    w.write(b"abcdef").unwrap();
    w.truncate(0).unwrap();
    assert_eq!(used(&store, &c), (0, 1));
    w.write(b"xy").unwrap();
    drop(w);
    store.abort(&c, "t").unwrap();
    // Charged until the data is removed.
    assert_eq!(used(&store, &c), (2, 1));
    store.cleanup().unwrap();
    assert_eq!(used(&store, &c), (0, 0));

    // A commit of content the endpoint holds only releases the ingest.
    write(&store, &c, "b", b"same").unwrap();
    assert!(write(&store, &c, "c", b"same")
        .unwrap_err()
        .is_already_exists());
    assert_eq!(used(&store, &c), (4, 0));
}

#[test]
fn limits_open_ingests() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let c = limited(&store, ROOT, "c", 0, 2);
    drop(store.writer(&c, "a", None, None).unwrap());
    drop(store.writer(&c, "b", None, None).unwrap());
    assert!(exhausted(store.writer(&c, "c", None, None)));
    // Resuming is always allowed.
    drop(store.writer(&c, "a", None, None).unwrap());
}

#[test]
fn lowering_a_limit_blocks_new_charges_only() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let c = limited(&store, ROOT, "c", 100, 0);
    let digest = write(&store, &c, "a", b"0123456789").unwrap();
    store.set_limits(c.id, Some(5), None).unwrap();
    store.info(&c, &digest).unwrap();
    assert!(exhausted(write(&store, &c, "b", b"x")));
    store.delete(&c, &digest).unwrap();
    write(&store, &c, "b", b"x").unwrap();
}

#[test]
fn teardown_releases_the_subtree_from_ancestors() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let p = limited(&store, ROOT, "p", 100, 0);
    let c = limited(&store, p.id, "c", 0, 0);
    write(&store, &c, "a", b"abcd").unwrap();
    drop(store.writer(&c, "b", None, None).unwrap());
    assert_eq!(used(&store, &p), (4, 1));
    store.remove_endpoint(c.id).unwrap();
    assert_eq!(used(&store, &p), (0, 0));
}

#[test]
fn accounting_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (p_id, before) = {
        let store = open(&dir);
        let p = limited(&store, ROOT, "p", 100, 0);
        let c = limited(&store, p.id, "c", 50, 3);
        write(&store, &c, "a", b"abcd").unwrap();
        let mut w = store.writer(&c, "b", None, None).unwrap();
        w.write(b"xyz").unwrap();
        drop(w);
        (p.id, store.subtree_usage(p.id).unwrap())
    };
    let store = open(&dir);
    assert_eq!(store.subtree_usage(p_id).unwrap(), before);
    assert_eq!(before.bytes, 7);
    assert_eq!(before.ingests, 1);
}

#[test]
fn the_free_space_floor_blocks_charges() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = Config::new(dir.path().join("state"));
    config.min_free_bytes = u64::MAX / 2;
    let store = Store::open(config).unwrap();
    let root = store.root();
    let mut w = store.writer(&root, "a", None, None).unwrap();
    assert!(exhausted(w.write(b"x")));
}

#[test]
fn a_degraded_store_serves_reads_and_rejects_changes() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let digest = write(&store, &root, "a", b"readable").unwrap();
    let child = store
        .create_endpoint(ROOT, "c", EndpointSpec::default())
        .unwrap();
    let child = store.holder(child.id()).unwrap();

    store.inner.rebuilding.store(true, Ordering::Relaxed);
    store.inner.index_trusted.store(false, Ordering::Relaxed);
    assert_eq!(store.info(&root, &digest).unwrap().size, 8);
    assert_eq!(store.list(&root).unwrap().len(), 1);
    assert!(store.open_blob(&root, &digest).is_ok());
    // Taking from scope is a change, so the child uploads instead.
    assert!(store.info(&child, &digest).unwrap_err().is_not_found());
    for err in [
        store.delete(&root, &digest).unwrap_err(),
        store.writer(&root, "b", None, None).unwrap_err(),
        store.abort(&root, "b").unwrap_err(),
        store
            .create_endpoint(ROOT, "d", EndpointSpec::default())
            .unwrap_err(),
        store.remove_endpoint(child.id).unwrap_err(),
    ] {
        assert!(matches!(err, Error::Unavailable(_)), "{err}");
    }
    store.inner.rebuilding.store(false, Ordering::Relaxed);
}

#[test]
fn recovers_from_a_crash_at_every_step() {
    let dir = tempfile::tempdir().unwrap();
    let (held, digest_view_only, ingest_dir) = {
        let store = open(&dir);
        let root = store.root();
        let held = write(&store, &root, "held", b"held").unwrap();
        // Published but not linked: a crash during a commit.
        let unlinked = write(&store, &root, "x", b"unlinked").unwrap();
        fs::remove_file(root.blob_path(&unlinked)).unwrap();
        // Linked but its blob gone.
        let gone = write(&store, &root, "y", b"gone").unwrap();
        fs::set_permissions(store.global_path(&gone), fs::Permissions::from_mode(0o644)).unwrap();
        // Remove the stored blob: link count of the view's link drops to 1.
        fs::remove_file(store.global_path(&gone)).unwrap();
        // An ingest interrupted before its ref was written.
        let partial = root.dir.join("ingest").join("partial");
        fs::create_dir_all(&partial).unwrap();
        fs::write(partial.join("data"), b"x").unwrap();
        // Trash left behind.
        fs::create_dir_all(dir.path().join("state/trash/leftover")).unwrap();
        store.inner.index_trusted.store(false, Ordering::Relaxed);
        (held, unlinked, partial)
    };
    let store = open(&dir);
    let root = store.root();
    // Only the blob still stored is listed; the link to the removed one is
    // gone.
    assert_eq!(store.list(&root).unwrap().len(), 1);
    store.info(&root, &held).unwrap();
    assert!(!store.global_path(&digest_view_only).exists());
    assert!(!ingest_dir.exists());
    assert_eq!(
        fs::read_dir(dir.path().join("state/trash"))
            .unwrap()
            .count(),
        0
    );
}

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn write_labeled(store: &Store, holder: &Holder, data: &[u8], l: &Labels) -> Result<Digest> {
    let mut w = store.writer(holder, &format!("labeled-{}", Digest::of(data)), None, None)?;
    w.write(data)?;
    w.commit_with_labels(0, None, l)
}

#[test]
fn commits_labels_with_content() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let l = labels(&[("k1", "v1"), ("containerd.io/gc.root", "now")]);
    let digest = write_labeled(&store, &root, b"labeled", &l).unwrap();

    assert_eq!(store.info(&root, &digest).unwrap().labels, l);
    assert_eq!(store.list(&root).unwrap()[0].labels, l);
    assert!(labels::path(&root, &digest).exists());
    // Unlabeled content has no label file.
    let plain = write(&store, &root, "plain", b"plain").unwrap();
    assert!(store.info(&root, &plain).unwrap().labels.is_empty());
    assert!(!labels::path(&root, &plain).exists());
}

#[test]
fn content_the_holder_has_keeps_its_labels() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let first = labels(&[("k", "first")]);
    let digest = write_labeled(&store, &root, b"data", &first).unwrap();
    let mut w = store.writer(&root, "again", None, None).unwrap();
    w.write(b"data").unwrap();
    let err = w
        .commit_with_labels(0, None, &labels(&[("k", "second")]))
        .unwrap_err();
    assert!(err.is_already_exists());
    assert_eq!(store.info(&root, &digest).unwrap().labels, first);
}

#[test]
fn updates_labels() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let digest = write_labeled(&store, &root, b"data", &labels(&[("k1", "v1")])).unwrap();
    let before = store.info(&root, &digest).unwrap();

    let updated = store
        .update_labels(&root, &digest, |l| {
            l.insert("k2".into(), "v2".into());
            Ok(())
        })
        .unwrap();
    assert_eq!(updated.labels, labels(&[("k1", "v1"), ("k2", "v2")]));
    assert!(updated.updated_at > before.updated_at);
    assert_eq!(store.info(&root, &digest).unwrap(), updated);

    // Removing every label removes the file.
    store
        .update_labels(&root, &digest, |l| {
            l.clear();
            Ok(())
        })
        .unwrap();
    assert!(store.info(&root, &digest).unwrap().labels.is_empty());
    assert!(!labels::path(&root, &digest).exists());

    let missing = Digest::of(b"missing");
    assert!(store
        .update_labels(&root, &missing, |_| Ok(()))
        .unwrap_err()
        .is_not_found());
}

#[test]
fn rejects_labels_containerd_rejects() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let big = labels(&[("k", &"v".repeat(MAX_LABEL_SIZE))]);
    assert!(matches!(
        write_labeled(&store, &root, b"data", &big),
        Err(Error::InvalidArgument(_))
    ));
    let digest = write(&store, &root, "plain", b"plain").unwrap();
    let err = store
        .update_labels(&root, &digest, |l| {
            l.extend(big.clone());
            Ok(())
        })
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)));
    assert!(store.info(&root, &digest).unwrap().labels.is_empty());
}

#[test]
fn delete_removes_labels() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let root = store.root();
    let digest = write_labeled(&store, &root, b"data", &labels(&[("k", "v")])).unwrap();
    store.delete(&root, &digest).unwrap();
    assert!(!labels::path(&root, &digest).exists());
    // Committed again without labels, it has none. The blob is still
    // stored, so it is linked back.
    assert_eq!(write(&store, &root, "again", b"data").unwrap(), digest);
    assert!(store.info(&root, &digest).unwrap().labels.is_empty());
}

#[test]
fn labels_belong_to_their_holder() {
    let dir = tempfile::tempdir().unwrap();
    let f = family(&dir, &[]);
    let digest = write_labeled(&f.store, &f.c1, b"shared", &labels(&[("k", "v")])).unwrap();
    // Taken from the subtree without its labels.
    assert!(f.store.info(&f.p, &digest).unwrap().labels.is_empty());
    f.store
        .update_labels(&f.p, &digest, |l| {
            l.insert("p".into(), "only".into());
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.store.info(&f.c1, &digest).unwrap().labels,
        labels(&[("k", "v")])
    );
}

#[test]
fn a_rebuild_reads_labels_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    let (digest, updated, orphan) = {
        let store = open(&dir);
        let root = store.root();
        let digest = write_labeled(&store, &root, b"data", &labels(&[("k", "v")])).unwrap();
        let updated = store
            .update_labels(&root, &digest, |l| {
                l.insert("k2".into(), "v2".into());
                Ok(())
            })
            .unwrap();
        // Labels a crash left without a link, and a temporary file.
        let orphan = Digest::of(b"orphan");
        fs::write(labels::path(&root, &orphan), br#"{"stale":"x"}"#).unwrap();
        fs::write(labels::dir(&root).join(".x.tmp"), b"{").unwrap();
        store.inner.index_trusted.store(false, Ordering::Relaxed);
        // Read from the files while the index is distrusted.
        assert_eq!(store.info(&root, &digest).unwrap().labels, updated.labels);
        (digest, updated, orphan)
    };
    let store = open(&dir);
    let root = store.root();
    let info = store.info(&root, &digest).unwrap();
    assert_eq!(info.labels, updated.labels);
    // Dated by the label file, written when the labels last changed.
    let written = fs::metadata(labels::path(&root, &digest)).unwrap();
    assert_eq!(info.updated_at, fsutil::mtime(&written));
    assert!(!labels::path(&root, &orphan).exists());
    assert!(!labels::dir(&root).join(".x.tmp").exists());
}

#[test]
fn an_index_from_before_labels_is_rebuilt() {
    let dir = tempfile::tempdir().unwrap();
    let digest = {
        let store = open(&dir);
        let root = store.root();
        write_labeled(&store, &root, b"data", &labels(&[("k", "v")])).unwrap()
    };
    {
        let (index, clean) = Index::open(&dir.path().join("state/index.redb")).unwrap();
        assert!(clean);
        index
            .write(redb::Durability::Immediate, |txn| {
                txn.open_table(index::META)?.insert("format", 1)?;
                txn.open_table(index::META)?.insert("clean", 1)?;
                Ok(())
            })
            .unwrap();
    }
    let store = open(&dir);
    assert_eq!(
        store.info(&store.root(), &digest).unwrap().labels,
        labels(&[("k", "v")])
    );
}
