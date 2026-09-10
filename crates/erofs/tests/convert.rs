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

//! Conversion tests that actually run `mkfs.erofs`.
//!
//! Skipped when the tool is absent or too old, so the suite still passes on a
//! host without erofs-utils.

use std::{path::Path, process::Command};

use containerd_erofs::{layer_uuid, Erofs, Error, MkfsOptions};

/// A probed converter, or `None` when the host cannot run these tests.
fn erofs() -> Option<Erofs> {
    match Erofs::new() {
        Ok(e) if e.supports_tar() => Some(e),
        Ok(_) => {
            eprintln!("skipping: mkfs.erofs does not support --tar");
            None
        }
        Err(e) => {
            eprintln!("skipping: {e}");
            None
        }
    }
}

/// Builds an uncompressed tarball of `dir`.
fn tar_of(dir: &Path, out: &Path) {
    let status = Command::new("tar")
        .arg("-C")
        .arg(dir)
        .arg("-cf")
        .arg(out)
        .arg(".")
        .status()
        .expect("tar");
    assert!(status.success());
}

/// Extracts an EROFS image and returns the paths it contains, relative to its
/// root and sorted.
///
/// Requires `fsck.erofs`, which ships alongside `mkfs.erofs`; if the image
/// could be built then it can be read, so this panics rather than skipping.
fn contents_of(image: &Path, into: &Path) -> Vec<String> {
    std::fs::create_dir_all(into).unwrap();
    let out = Command::new("fsck.erofs")
        .arg(format!("--extract={}", into.display()))
        .arg(image)
        .output()
        .expect("fsck.erofs");
    assert!(
        out.status.success(),
        "fsck.erofs failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let mut paths = Vec::new();
    let mut stack = vec![into.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            paths.push(
                path.strip_prefix(into)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
            );
            if entry.file_type().unwrap().is_dir() {
                stack.push(path);
            }
        }
    }
    paths.sort();
    paths
}

fn sha256(path: &Path) -> String {
    let out = Command::new("sha256sum")
        .arg(path)
        .output()
        .expect("sha256sum");
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .next()
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn converts_a_tar_stream() {
    let Some(erofs) = erofs() else { return };
    let tmp = tempfile::tempdir().unwrap();

    let src = tmp.path().join("src");
    std::fs::create_dir_all(src.join("etc")).unwrap();
    std::fs::write(src.join("etc/hostname"), b"container\n").unwrap();
    std::fs::write(src.join("hello.txt"), b"hello\n").unwrap();

    let tar = tmp.path().join("layer.tar");
    tar_of(&src, &tar);

    let out = tmp.path().join("layer.erofs");
    let size = erofs
        .tar_to_erofs(
            tokio::fs::File::open(&tar).await.unwrap(),
            &out,
            &MkfsOptions::new(),
        )
        .await
        .unwrap();

    assert!(size > 0);
    assert_eq!(std::fs::metadata(&out).unwrap().len(), size);

    let extracted = tmp.path().join("extracted");
    let paths = contents_of(&out, &extracted);
    assert_eq!(paths, vec!["etc", "etc/hostname", "hello.txt"]);
    assert_eq!(
        std::fs::read(extracted.join("etc/hostname")).unwrap(),
        b"container\n"
    );
}

#[tokio::test]
async fn conversion_is_reproducible_with_a_derived_uuid() {
    let Some(erofs) = erofs() else { return };
    let tmp = tempfile::tempdir().unwrap();

    let src = tmp.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("a"), b"contents\n").unwrap();
    let tar = tmp.path().join("layer.tar");
    tar_of(&src, &tar);

    // Addressing a converted layer by the digest of its own bytes only works
    // if conversion is deterministic. mkfs.erofs left to itself randomises the
    // superblock UUID and stamps the current build time, so both have to be
    // pinned.
    //
    // The sleep matters: runs within the same second agree even when the build
    // time is not pinned, so without it this passes whether or not the
    // timestamp is handled.
    let opts = MkfsOptions::new().uuid(layer_uuid("sha256:deadbeef"));
    let mut digests = Vec::new();
    for i in 0..2 {
        if i > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        }
        let out = tmp.path().join(format!("run{i}.erofs"));
        erofs
            .tar_to_erofs(tokio::fs::File::open(&tar).await.unwrap(), &out, &opts)
            .await
            .unwrap();
        digests.push(sha256(&out));
    }
    assert_eq!(digests[0], digests[1]);

    // A different source digest must give a different image, or unrelated
    // layers would collide in the content store.
    let other = tmp.path().join("other.erofs");
    erofs
        .tar_to_erofs(
            tokio::fs::File::open(&tar).await.unwrap(),
            &other,
            &MkfsOptions::new().uuid(layer_uuid("sha256:feedface")),
        )
        .await
        .unwrap();
    assert_ne!(digests[0], sha256(&other));
}

#[tokio::test]
async fn without_a_uuid_conversion_is_not_reproducible() {
    // Pins the reason layer_uuid exists: even with the build time fixed,
    // mkfs.erofs randomises the superblock UUID, so the same tar yields
    // different bytes each time.
    let Some(erofs) = erofs() else { return };
    let tmp = tempfile::tempdir().unwrap();

    let src = tmp.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("a"), b"contents\n").unwrap();
    let tar = tmp.path().join("layer.tar");
    tar_of(&src, &tar);

    let mut digests = Vec::new();
    for i in 0..2 {
        let out = tmp.path().join(format!("run{i}.erofs"));
        erofs
            .tar_to_erofs(
                tokio::fs::File::open(&tar).await.unwrap(),
                &out,
                &MkfsOptions::new(),
            )
            .await
            .unwrap();
        digests.push(sha256(&out));
    }
    assert_ne!(
        digests[0], digests[1],
        "if this ever passes, mkfs.erofs became deterministic and layer_uuid \
         could be reconsidered"
    );
}

#[tokio::test]
async fn interprets_whiteouts() {
    let Some(erofs) = erofs() else { return };
    let tmp = tempfile::tempdir().unwrap();

    // An OCI layer marks a deletion with a 0:0 char device named .wh.<name>.
    // Without --aufs these would surface as literal files, and the layer
    // would add entries instead of removing them.
    let src = tmp.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("kept.txt"), b"kept\n").unwrap();
    std::fs::write(src.join(".wh.removed.txt"), b"").unwrap();

    let tar = tmp.path().join("layer.tar");
    tar_of(&src, &tar);

    let out = tmp.path().join("layer.erofs");
    erofs
        .tar_to_erofs(
            tokio::fs::File::open(&tar).await.unwrap(),
            &out,
            &MkfsOptions::new(),
        )
        .await
        .unwrap();

    let paths = contents_of(&out, &tmp.path().join("extracted"));
    assert!(paths.contains(&"kept.txt".to_string()), "in {paths:?}");
    assert!(
        !paths.iter().any(|p| p.contains(".wh.")),
        "whiteout marker should be interpreted, not stored, in {paths:?}"
    );
}

#[tokio::test]
async fn per_file_timestamps_survive_a_pinned_build_time() {
    // The build time is pinned for reproducibility, but it must not be applied
    // to the files themselves: that would rewrite every modification time in
    // the layer.
    let Some(erofs) = erofs() else { return };
    let tmp = tempfile::tempdir().unwrap();

    let src = tmp.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    let file = src.join("dated");
    std::fs::write(&file, b"contents\n").unwrap();
    let expected = std::fs::metadata(&file).unwrap().modified().unwrap();

    let tar = tmp.path().join("layer.tar");
    tar_of(&src, &tar);

    let out = tmp.path().join("layer.erofs");
    erofs
        .tar_to_erofs(
            tokio::fs::File::open(&tar).await.unwrap(),
            &out,
            &MkfsOptions::new(),
        )
        .await
        .unwrap();

    let extracted = tmp.path().join("extracted");
    contents_of(&out, &extracted);
    let actual = std::fs::metadata(extracted.join("dated"))
        .unwrap()
        .modified()
        .unwrap();

    let drift = expected
        .duration_since(actual)
        .or_else(|_| actual.duration_since(expected))
        .unwrap();
    assert!(
        drift < std::time::Duration::from_secs(2),
        "per-file mtime should survive: expected {expected:?}, got {actual:?}"
    );
}

#[tokio::test]
async fn converts_a_directory() {
    let Some(erofs) = erofs() else { return };
    let tmp = tempfile::tempdir().unwrap();

    let src = tmp.path().join("rootfs");
    std::fs::create_dir_all(src.join("bin")).unwrap();
    std::fs::write(src.join("bin/true"), b"#!/bin/sh\n").unwrap();

    let out = tmp.path().join("rootfs.erofs");
    let size = erofs
        .dir_to_erofs(&src, &out, &MkfsOptions::new())
        .await
        .unwrap();
    assert!(size > 0);

    let paths = contents_of(&out, &tmp.path().join("extracted"));
    assert_eq!(paths, vec!["bin", "bin/true"]);
}

#[tokio::test]
async fn reports_a_malformed_tar() {
    let Some(erofs) = erofs() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("layer.erofs");

    let garbage = vec![0xABu8; 64 * 1024];
    let err = erofs
        .tar_to_erofs(&garbage[..], &out, &MkfsOptions::new())
        .await
        .unwrap_err();

    // mkfs.erofs closes stdin when it rejects the stream, so the write fails
    // too. Its own diagnostic is the useful one and must win.
    assert!(
        matches!(err, Error::Failed { .. }),
        "expected the tool's error, got: {err}"
    );
}

#[tokio::test]
async fn reports_a_missing_binary() {
    let err = Erofs::with_binary("mkfs.erofs-does-not-exist").unwrap_err();
    assert!(matches!(err, Error::Unavailable { .. }), "got: {err}");
}
