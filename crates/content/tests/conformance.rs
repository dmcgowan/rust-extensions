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

//! Runs containerd's content store test suite against the binary. See
//! tests/conformance/README.md.

#![cfg(unix)]

use std::{path::Path, process::Command};

/// Tests the store does not keep labels for. containerd's metadata store
/// keeps labels itself, and runs these tests in full.
const SKIP: &str = "Test.*/LocalBlobs=.*/Proxy/(Labels|Writer|UpdateStatus)$";

#[test]
fn content_test_suite() {
    let Some(src) = std::env::var_os("CONTAINERD_SRC") else {
        eprintln!("skipping: CONTAINERD_SRC is not set");
        return;
    };
    if Command::new("go").arg("version").output().is_err() {
        eprintln!("skipping: go is not installed");
        return;
    }
    let src = Path::new(&src)
        .canonicalize()
        .expect("CONTAINERD_SRC exists");

    let harness = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/conformance");
    let work = tempfile::tempdir().unwrap();
    for entry in std::fs::read_dir(&harness).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), work.path().join(entry.file_name())).unwrap();
    }
    let mut go_mod = std::fs::read_to_string(work.path().join("go.mod")).unwrap();
    go_mod.push_str(&format!(
        "\nreplace github.com/containerd/containerd/v2 => {}\n",
        src.display()
    ));
    if src.join("api/go.mod").exists() {
        go_mod.push_str(&format!(
            "replace github.com/containerd/containerd/api => {}\n",
            src.join("api").display()
        ));
    }
    go_mod.push_str(&format!(
        "replace github.com/containerd/rust-extensions/crates/content/containerd/library => {}\n",
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("containerd/library")
            .display()
    ));
    std::fs::write(work.path().join("go.mod"), go_mod).unwrap();

    let binary = Path::new(env!("CARGO_BIN_EXE_containerd-content"));
    let go = |args: &[&str]| {
        let mut cmd = Command::new("go");
        cmd.args(args)
            .current_dir(work.path())
            .env("CONTENT_PLUGIN", binary)
            .env("GOFLAGS", "-mod=mod");
        // The library, built with cargo rustc --crate-type cdylib.
        if let Some(library) = std::env::var_os("CONTENT_LIBRARY") {
            cmd.env("CONTENT_LIBRARY", library);
        }
        let status = cmd.status().expect("go runs");
        assert!(status.success(), "go {} failed", args.join(" "));
    };
    go(&["mod", "tidy"]);
    let mut args = vec!["test", "-count=1", "-skip", SKIP];
    if std::env::var_os("CONTAINERD_LOCALBLOBS").is_some_and(|v| v == "1") {
        args.extend(["-tags", "localblobs"]);
    }
    args.push(".");
    go(&args);
}
