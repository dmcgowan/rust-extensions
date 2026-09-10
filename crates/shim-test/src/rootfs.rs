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

//! The filesystem a conformance container runs from.
//!
//! Deliberately not an image. Pulling one would make the suite depend on a
//! registry, a network, and a snapshotter, none of which are the shim's
//! behaviour, and any of which failing would be reported as the shim's fault.
//!
//! So the default rootfs is a directory holding one statically linked helper,
//! compiled at run time. A caller with its own rootfs can supply one instead.

use std::{
    io,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, OnceLock},
};

/// The program the scenarios run inside the container.
///
/// Prints its arguments and exits with a chosen status, so a scenario can
/// assert on output and exit code together. Static, so the rootfs needs
/// nothing else in it -- no loader, no libc, no `/lib`.
///
/// `--stderr` also writes to stderr, so the two streams can be told apart.
/// `--wait` blocks forever, so a scenario can signal something genuinely
/// running rather than racing an exit.
const HELPER: &str = r#"
#include <unistd.h>
#include <stdlib.h>
#include <string.h>

int main(int argc, char **argv) {
    /* argv[1] is the exit status, the rest is echoed to stdout. */
    int status = argc > 1 ? atoi(argv[1]) : 0;
    int wait = 0;
    for (int i = 2; i < argc; i++) {
        if (strcmp(argv[i], "--stderr") == 0) {
            write(2, "to-stderr\n", 10);
            continue;
        }
        if (strcmp(argv[i], "--wait") == 0) {
            wait = 1;
            continue;
        }
        write(1, argv[i], strlen(argv[i]));
        write(1, "\n", 1);
    }
    if (wait) {
        for (;;) pause();
    }
    return status;
}
"#;

/// Where the helper lands inside the container.
pub const HELPER_PATH: &str = "/bin/helper";

/// A prepared rootfs, copied into each container's bundle.
#[derive(Clone, Debug)]
pub struct Rootfs {
    source: PathBuf,
    /// Kept so a built rootfs outlives every clone of this handle.
    _owned: Option<Arc<tempfile::TempDir>>,
}

impl Rootfs {
    /// Uses a rootfs the caller already has.
    pub fn at(source: impl Into<PathBuf>) -> Rootfs {
        Rootfs {
            source: source.into(),
            _owned: None,
        }
    }

    /// Builds the default rootfs, once per process.
    ///
    /// Returns why it could not rather than panicking, because "no C
    /// compiler" is a fact about the host and has to surface as a skip.
    pub fn build() -> Result<Rootfs, String> {
        static BUILT: OnceLock<Result<Rootfs, String>> = OnceLock::new();
        BUILT.get_or_init(build_once).clone()
    }

    /// Copies the rootfs into a bundle.
    pub fn populate(&self, target: &Path) -> io::Result<()> {
        copy_tree(&self.source, target)
    }
}

fn build_once() -> Result<Rootfs, String> {
    let cc = ["cc", "gcc", "clang"]
        .into_iter()
        .find(|c| Command::new(c).arg("--version").output().is_ok())
        .ok_or("no C compiler (cc, gcc or clang) to build the test rootfs")?;

    let dir = tempfile::tempdir().map_err(|e| format!("no temporary directory: {e}"))?;
    let rootfs = dir.path().join("rootfs");
    std::fs::create_dir_all(rootfs.join("bin")).map_err(|e| format!("{e}"))?;

    let source = dir.path().join("helper.c");
    std::fs::write(&source, HELPER).map_err(|e| format!("{e}"))?;

    let out = Command::new(cc)
        .args(["-static", "-O0", "-o"])
        .arg(rootfs.join("bin/helper"))
        .arg(&source)
        .output()
        .map_err(|e| format!("could not run {cc}: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "could not build the test helper: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }

    Ok(Rootfs {
        source: rootfs,
        _owned: Some(Arc::new(dir)),
    })
}

fn copy_tree(from: &Path, to: &Path) -> io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), &target)?;
        }
    }
    Ok(())
}
