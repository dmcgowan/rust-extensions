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

//! Realising a rootfs mount list.
//!
//! Mounting needs `CAP_SYS_ADMIN`, so every test that performs one reports why
//! it was skipped rather than failing on a host that cannot run it.

#![cfg(all(target_os = "linux", feature = "async"))]

use containerd_shim::{
    asynchronous::util::{mount_all, umount_all, MOUNTS_DIR},
    protos::api::Mount,
};

fn mount(mount_type: &str, source: &str, options: &[&str]) -> Mount {
    let mut m = Mount::new();
    m.type_ = mount_type.to_string();
    m.source = source.to_string();
    m.options = options.iter().map(|o| o.to_string()).collect();
    m
}

/// Whether this host lets us mount at all.
fn can_mount(dir: &std::path::Path) -> bool {
    let source = dir.join("probe-src");
    let target = dir.join("probe-dst");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::create_dir_all(&target).unwrap();

    let result = containerd_shim::mount::mount_rootfs(
        None,
        source.to_str(),
        &["rbind".to_string()],
        &target,
    );
    if result.is_ok() {
        let _ = containerd_shim::mount::umount_recursive(target.to_str(), 0);
        return true;
    }
    eprintln!("skipping: cannot mount here: {:?}", result.err());
    false
}

#[tokio::test]
async fn an_empty_list_is_a_no_op() {
    // A caller that populated the rootfs itself passes no mounts, and that
    // must not be an error.
    let tmp = tempfile::tempdir().unwrap();
    let rootfs = tmp.path().join("rootfs");
    std::fs::create_dir_all(&rootfs).unwrap();

    mount_all(&[], tmp.path(), &rootfs).await.unwrap();
    assert!(
        !tmp.path().join(MOUNTS_DIR).exists(),
        "nothing to mount means no scratch directory"
    );
}

#[tokio::test]
async fn a_single_mount_lands_on_the_rootfs() {
    let tmp = tempfile::tempdir().unwrap();
    if !can_mount(tmp.path()) {
        return;
    }

    let source = tmp.path().join("layer");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("marker"), b"one").unwrap();

    let rootfs = tmp.path().join("rootfs");
    std::fs::create_dir_all(&rootfs).unwrap();

    let mounts = vec![mount("bind", source.to_str().unwrap(), &["rbind", "rw"])];
    mount_all(&mounts, tmp.path(), &rootfs).await.unwrap();

    assert_eq!(std::fs::read(rootfs.join("marker")).unwrap(), b"one");
    // A list of one has no dependencies, so nothing is mounted outside the
    // rootfs.
    assert!(!tmp.path().join(MOUNTS_DIR).exists());

    let _ = containerd_shim::mount::umount_recursive(rootfs.to_str(), 0);
}

#[tokio::test]
async fn a_dependency_is_mounted_and_referenced_by_template() {
    let tmp = tempfile::tempdir().unwrap();
    if !can_mount(tmp.path()) {
        return;
    }

    // A lower layer that only exists to be referenced by the mount after it.
    let lower = tmp.path().join("lower");
    std::fs::create_dir_all(&lower).unwrap();
    std::fs::write(lower.join("from-lower"), b"lower").unwrap();

    let rootfs = tmp.path().join("rootfs");
    std::fs::create_dir_all(&rootfs).unwrap();

    // The second mount binds whatever the first ended up mounted on, which is
    // only knowable through `{{ mount 0 }}`.
    // Both read-write: a read-only bind remount needs privileges over the
    // source mount that a user namespace does not grant, and that is not what
    // this test is about.
    let mounts = [mount("bind", lower.to_str().unwrap(), &["rbind", "rw"]),
        mount("bind", "{{ mount 0 }}", &["rbind", "rw"])];

    // The type carries the transform, so `format` is what resolves the source.
    let mut templated = mounts[1].clone();
    templated.type_ = "format/bind".to_string();
    let mounts = vec![mounts[0].clone(), templated];

    mount_all(&mounts, tmp.path(), &rootfs).await.unwrap();

    // The rootfs sees the lower layer's contents, which can only have arrived
    // through the dependency's mount point.
    assert_eq!(
        std::fs::read(rootfs.join("from-lower")).unwrap(),
        b"lower",
        "the template should have resolved to the dependency's mount point"
    );
    // And the dependency really was mounted somewhere of its own.
    assert!(tmp.path().join(MOUNTS_DIR).join("0").is_dir());

    let _ = containerd_shim::mount::umount_recursive(rootfs.to_str(), 0);
    umount_all(tmp.path()).await;
    assert!(
        !tmp.path().join(MOUNTS_DIR).exists(),
        "teardown should remove the scratch directory"
    );
}

#[tokio::test]
async fn the_mkdir_transform_creates_what_it_names() {
    let tmp = tempfile::tempdir().unwrap();
    if !can_mount(tmp.path()) {
        return;
    }

    let source = tmp.path().join("src");
    std::fs::create_dir_all(&source).unwrap();

    let rootfs = tmp.path().join("rootfs");
    std::fs::create_dir_all(&rootfs).unwrap();

    // The directory does not exist yet; the transform has to create it before
    // the mount can use it as a source.
    let wanted = tmp.path().join("created-by-mkdir");
    let mut m = mount("mkdir/bind", wanted.to_str().unwrap(), &["rbind", "rw"]);
    m.options.push(format!(
        "X-containerd.mkdir.path={}:0755",
        wanted.display()
    ));

    mount_all(&[m], tmp.path(), &rootfs).await.unwrap();
    assert!(wanted.is_dir(), "mkdir should have created the source");

    let _ = containerd_shim::mount::umount_recursive(rootfs.to_str(), 0);
}

#[tokio::test]
async fn an_out_of_range_template_fails_before_mounting_anything() {
    let tmp = tempfile::tempdir().unwrap();
    let rootfs = tmp.path().join("rootfs");
    std::fs::create_dir_all(&rootfs).unwrap();

    // Resolving this to an empty path and mounting anyway would produce a
    // container whose rootfs is silently empty.
    let mounts = vec![mount("format/bind", "{{ mount 3 }}", &["rbind"])];
    let err = mount_all(&mounts, tmp.path(), &rootfs).await.unwrap_err();
    assert!(
        err.to_string().contains("out of bounds"),
        "unexpected error: {err}"
    );
}
