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

//! Runs containerd's content store test suite against the binary, and the
//! tests of the containerd plugin in containerd/. See
//! tests/conformance/README.md and containerd/README.md.

#![cfg(unix)]

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    process::Command,
};

/// Tests the store does not keep labels for. containerd's metadata store
/// keeps labels itself, and runs these tests in full.
const SKIP: &str = "Test.*/LocalBlobs=.*/Proxy/(Labels|Writer|UpdateStatus)$";

/// The containerd source tree `CONTAINERD_SRC` names, when Go is installed
/// to test against it.
fn containerd_src() -> Option<PathBuf> {
    let Some(src) = std::env::var_os("CONTAINERD_SRC") else {
        eprintln!("skipping: CONTAINERD_SRC is not set");
        return None;
    };
    if Command::new("go").arg("version").output().is_err() {
        eprintln!("skipping: go is not installed");
        return None;
    }
    Some(
        Path::new(&src)
            .canonicalize()
            .expect("CONTAINERD_SRC exists"),
    )
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// The Go module of the plugin library loader, in the crate.
const LOADER: &str = "github.com/containerd/rust-extensions/crates/content/containerd/library";

/// Copies the Go module at `module`, relative to the crate, to a temporary
/// directory and points it at the containerd tree `src`, whose dependencies
/// may be newer than the module's, and at the crate's plugin library loader.
fn go_module(module: &str, src: &Path) -> tempfile::TempDir {
    let work = tempfile::tempdir().unwrap();
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    copy_dir(&crate_dir.join(module), work.path());
    let mut go_mod = std::fs::read_to_string(work.path().join("go.mod")).unwrap();
    if !go_mod.contains(&format!("replace {LOADER} =>")) {
        go_mod.push_str(&format!(
            "\nreplace {LOADER} => {}\n",
            crate_dir.join("containerd/library").display()
        ));
    }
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
    std::fs::write(work.path().join("go.mod"), go_mod).unwrap();
    work
}

/// Runs `go` in `dir` with `envs` set.
fn go(dir: &Path, envs: &[(&str, OsString)], args: &[&str]) {
    let status = Command::new("go")
        .args(args)
        .current_dir(dir)
        .env("GOFLAGS", "-mod=mod")
        .envs(envs.iter().map(|(k, v)| (k, v)))
        .status()
        .expect("go runs");
    assert!(status.success(), "go {} failed", args.join(" "));
}

#[test]
fn content_test_suite() {
    let Some(src) = containerd_src() else {
        return;
    };
    let work = go_module("tests/conformance", &src);
    let mut envs = vec![(
        "CONTENT_PLUGIN",
        OsString::from(env!("CARGO_BIN_EXE_containerd-content")),
    )];
    // The library, built with cargo rustc --crate-type cdylib.
    if let Some(library) = std::env::var_os("CONTENT_LIBRARY") {
        envs.push(("CONTENT_LIBRARY", library));
    }
    go(work.path(), &envs, &["mod", "tidy"]);
    let mut args = vec!["test", "-count=1", "-skip", SKIP];
    if std::env::var_os("CONTAINERD_LOCALBLOBS").is_some_and(|v| v == "1") {
        args.extend(["-tags", "localblobs"]);
    }
    args.push(".");
    go(work.path(), &envs, &args);
}

/// The plugin library loader and containerd's clients of library plugins
/// need more of the containerd tree than the suite does, so they are tested
/// when `CONTAINERD_PLUGIN` is 1, against the library `CONTENT_LIBRARY`
/// names.
#[test]
fn containerd_plugin() {
    if !std::env::var_os("CONTAINERD_PLUGIN").is_some_and(|v| v == "1") {
        eprintln!("skipping: CONTAINERD_PLUGIN is not 1");
        return;
    }
    let Some(src) = containerd_src() else {
        return;
    };
    let library = std::env::var_os("CONTENT_LIBRARY").expect("CONTENT_LIBRARY names the library");
    let work = go_module("containerd", &src);
    // The loader calls the library with purego, without cgo.
    let envs = [
        ("CONTENT_LIBRARY", library),
        ("CGO_ENABLED", OsString::from("0")),
    ];
    for dir in [work.path().join("library"), work.path().to_path_buf()] {
        go(&dir, &envs, &["mod", "tidy"]);
        go(&dir, &envs, &["vet", "./..."]);
        go(&dir, &envs, &["test", "-count=1", "./..."]);
    }
}
