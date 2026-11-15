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

//! Content labels: what a holder records about a blob it links.
//!
//! A holder's labels for a blob are a JSON object in
//! `labels/sha256/<hex>` of the holder's directory, written atomically and
//! synced, so they survive a crash as the link does. The index keeps a copy,
//! which a rebuild reads back from the files.

use std::{
    collections::{BTreeMap, HashMap},
    fs, io,
    path::{Path, PathBuf},
    time::SystemTime,
};

use super::{
    error::{Error, IoContext, Result},
    fsutil, Holder,
};
use crate::Digest;

/// A blob's labels, by key.
pub type Labels = HashMap<String, String>;

/// The most bytes a label's key and value may take together, as containerd
/// allows.
pub const MAX_LABEL_SIZE: usize = 4096;

/// The most labels a holding may have. containerd sets no limit; this one
/// bounds what an endpoint can keep about each blob, to 1 MiB at most.
pub const MAX_LABELS: usize = 256;

/// Checks labels as containerd does, and their number.
pub(crate) fn validate(labels: &Labels) -> Result<()> {
    if labels.len() > MAX_LABELS {
        return Err(Error::InvalidArgument(format!(
            "{} labels, more than the {MAX_LABELS} allowed",
            labels.len()
        )));
    }
    for (k, v) in labels {
        if k.len() + v.len() > MAX_LABEL_SIZE {
            return Err(Error::InvalidArgument(format!(
                "label key and value length ({} bytes) greater than maximum size \
                 ({MAX_LABEL_SIZE} bytes)",
                k.len() + v.len()
            )));
        }
    }
    Ok(())
}

/// Encodes labels with sorted keys.
pub(crate) fn encode(labels: &Labels) -> Vec<u8> {
    let sorted: BTreeMap<_, _> = labels.iter().collect();
    serde_json::to_vec(&sorted).expect("string maps encode")
}

pub(crate) fn decode(data: &[u8]) -> Result<Labels> {
    serde_json::from_slice(data).map_err(|e| Error::Internal(format!("invalid labels: {e}")))
}

/// The directory of a holder's label files.
pub(crate) fn dir(holder: &Holder) -> PathBuf {
    holder.dir.join("labels").join("sha256")
}

/// The label file of `digest` in `holder`.
pub(crate) fn path(holder: &Holder, digest: &Digest) -> PathBuf {
    dir(holder).join(digest.hex())
}

/// Reads a label file, with the time it was written, or None when there is
/// none.
pub(crate) fn read(path: &Path) -> Result<Option<(Labels, SystemTime)>> {
    let data = match fs::read(path) {
        Ok(data) => data,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(Error::io(path, e)),
    };
    let written = fs::metadata(path).map(|m| fsutil::mtime(&m)).at(path)?;
    let labels = decode(&data).map_err(|e| Error::Internal(format!("{}: {e}", path.display())))?;
    Ok(Some((labels, written)))
}

/// Replaces a label file durably, removing it when there are no labels.
pub(crate) fn write(path: &Path, labels: &Labels) -> Result<()> {
    if !labels.is_empty() {
        return fsutil::write_atomic(path, &encode(labels));
    }
    match fs::remove_file(path) {
        Ok(()) => fsutil::sync_dir(path.parent().unwrap()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(Error::io(path, e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_label_size_as_containerd_does() {
        let fits = Labels::from([("k".into(), "v".repeat(MAX_LABEL_SIZE - 1))]);
        validate(&fits).unwrap();
        let over = Labels::from([("k".into(), "v".repeat(MAX_LABEL_SIZE))]);
        assert!(matches!(validate(&over), Err(Error::InvalidArgument(_))));
    }

    #[test]
    fn allows_at_most_256_labels() {
        let mut labels: Labels = (0..MAX_LABELS)
            .map(|i| (format!("k{i}"), String::new()))
            .collect();
        validate(&labels).unwrap();
        labels.insert("one more".into(), String::new());
        assert!(matches!(validate(&labels), Err(Error::InvalidArgument(_))));
    }

    #[test]
    fn encodes_with_sorted_keys() {
        let labels = Labels::from([("b".into(), "2".into()), ("a".into(), "1".into())]);
        assert_eq!(encode(&labels), br#"{"a":"1","b":"2"}"#);
        assert_eq!(decode(&encode(&labels)).unwrap(), labels);
    }
}
