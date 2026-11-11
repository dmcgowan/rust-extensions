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

//! Filesystem helpers. All of them block.

use std::{
    fs, io,
    os::unix::fs::MetadataExt,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use super::error::{IoContext, Result};

/// Flushes a directory's entries to disk.
pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    fs::File::open(dir).and_then(|d| d.sync_all()).at(dir)
}

/// Writes `data` to `path` atomically and durably: a temporary file in the
/// same directory is written, synced and renamed over `path`, and the
/// directory synced.
pub(crate) fn write_atomic(path: &Path, data: &[u8]) -> Result<()> {
    write_replace(path, data, true)
}

/// Writes `data` to `path` by renaming a temporary file over it, syncing the
/// file and directory when `durable` is set. Without it, a crash may leave
/// the old file, the new one, or the new one empty.
pub(crate) fn write_replace(path: &Path, data: &[u8], durable: bool) -> Result<()> {
    let dir = path.parent().expect("path has a parent");
    let tmp = dir.join(format!(
        ".{}.tmp",
        path.file_name().unwrap().to_string_lossy()
    ));
    let result = (|| {
        use io::Write;
        let mut f = fs::File::create(&tmp)?;
        f.write_all(data)?;
        if durable {
            f.sync_all()?;
        }
        fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result.at(path)?;
    if durable {
        sync_dir(dir)?;
    }
    Ok(())
}

/// Removes a directory tree, treating a missing tree as removed.
pub(crate) fn remove_tree(path: &Path) -> Result<()> {
    match fs::remove_dir_all(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e).at(path),
        _ => Ok(()),
    }
}

/// Encodes a time as nanoseconds since the epoch, for the small text files
/// the store keeps.
pub(crate) fn encode_time(t: SystemTime) -> String {
    t.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .to_string()
}

pub(crate) fn decode_time(s: &str) -> Option<SystemTime> {
    let nanos: u128 = s.trim().parse().ok()?;
    let secs = u64::try_from(nanos / 1_000_000_000).ok()?;
    Some(UNIX_EPOCH + Duration::new(secs, (nanos % 1_000_000_000) as u32))
}

/// The modification time of `meta`.
pub(crate) fn mtime(meta: &fs::Metadata) -> SystemTime {
    UNIX_EPOCH + Duration::new(meta.mtime() as u64, meta.mtime_nsec() as u32)
}

/// The device of a path, for checking that the state is on one filesystem.
pub(crate) fn device(path: &Path) -> Result<u64> {
    fs::metadata(path).map(|m| m.dev()).at(path)
}
