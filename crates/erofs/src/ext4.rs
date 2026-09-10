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

//! Creating sparse ext4 volumes.

use std::{
    ffi::{OsStr, OsString},
    path::Path,
    process::Stdio,
};

use uuid::Uuid;

use crate::{
    error::{Error, Result},
    mkfs::check_status,
};

const TOOL: &str = "mkfs.ext4";

/// ext4 features disabled by default.
///
/// The host's `mke2fs` decides the feature set, but the kernel that has to
/// mount the volume is the guest's. Anything recent enough that an older guest
/// might not know it is worth turning off, since none of it is needed for a
/// container's writable layer.
///
/// `orphan_file` is the only feature in a current default set that is newer
/// than the rest by a wide margin: it needs Linux 5.15, where everything else
/// predates 4.4.
pub const DEFAULT_DISABLED_EXT4_FEATURES: &[&str] = &["orphan_file"];

/// How to create a volume.
#[derive(Debug, Clone)]
pub struct VolumeOptions {
    size: u64,
    uuid: Option<Uuid>,
    disabled_features: Vec<String>,
    extra: Vec<OsString>,
}

impl VolumeOptions {
    /// A volume of `size` bytes.
    ///
    /// The file is sparse, so this is the size the guest sees rather than the
    /// space it occupies: a 100 GiB volume costs a few megabytes until it is
    /// written to.
    pub fn new(size: u64) -> Self {
        Self {
            size,
            uuid: None,
            disabled_features: DEFAULT_DISABLED_EXT4_FEATURES
                .iter()
                .map(|s| s.to_string())
                .collect(),
            extra: Vec::new(),
        }
    }

    /// Sets the filesystem UUID. Defaults to a random one.
    pub fn uuid(mut self, uuid: Uuid) -> Self {
        self.uuid = Some(uuid);
        self
    }

    /// Replaces [`DEFAULT_DISABLED_EXT4_FEATURES`].
    pub fn disabled_features<I, S>(mut self, features: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.disabled_features = features.into_iter().map(Into::into).collect();
        self
    }

    /// Appends arguments verbatim, for options this type does not model.
    pub fn arg(mut self, arg: impl AsRef<OsStr>) -> Self {
        self.extra.push(arg.as_ref().to_os_string());
        self
    }
}

/// Creates a sparse ext4 volume at `path`.
///
/// Fails if the path already exists, so an existing volume is never silently
/// reformatted; that would discard a workload's writable layer.
pub async fn create_volume(path: &Path, opts: &VolumeOptions) -> Result<()> {
    if opts.size == 0 {
        return Err(Error::InvalidArgument("volume size must not be 0".into()));
    }
    if tokio::fs::symlink_metadata(path).await.is_ok() {
        return Err(Error::InvalidArgument(format!(
            "{} already exists",
            path.display()
        )));
    }

    // Build into a temporary name so a failure part way through cannot leave
    // something that looks like a usable volume.
    let tmp = path.with_extension("tmp");
    let _ = tokio::fs::remove_file(&tmp).await;

    match build_volume(&tmp, opts).await {
        Ok(()) => tokio::fs::rename(&tmp, path).await.map_err(Into::into),
        Err(e) => {
            let _ = tokio::fs::remove_file(&tmp).await;
            Err(e)
        }
    }
}

async fn build_volume(path: &Path, opts: &VolumeOptions) -> Result<()> {
    // Truncating to length leaves the file sparse; mke2fs then writes only
    // metadata, so the volume occupies a few megabytes regardless of nominal
    // size.
    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .await?;
    file.set_len(opts.size).await?;
    file.sync_all().await?;
    drop(file);

    let mut args: Vec<OsString> = vec!["-q".into(), "-F".into()];
    if !opts.disabled_features.is_empty() {
        let spec = opts
            .disabled_features
            .iter()
            .map(|f| format!("^{f}"))
            .collect::<Vec<_>>()
            .join(",");
        args.push("-O".into());
        args.push(spec.into());
    }
    if let Some(uuid) = opts.uuid {
        args.push("-U".into());
        args.push(uuid.hyphenated().to_string().into());
    }
    args.extend(opts.extra.iter().cloned());
    args.push(path.as_os_str().to_os_string());

    let output = tokio::process::Command::new(TOOL)
        .args(&args)
        .stdin(Stdio::null())
        .output()
        .await
        .map_err(|e| Error::Unavailable {
            tool: TOOL,
            reason: format!("could not run {TOOL}: {e}"),
        })?;

    check_status(TOOL, &output)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn have_mkfs_ext4() -> bool {
        std::process::Command::new(TOOL)
            .arg("-V")
            .stdin(Stdio::null())
            .output()
            .is_ok()
    }

    #[tokio::test]
    async fn creates_a_sparse_volume() {
        if !have_mkfs_ext4() {
            eprintln!("skipping: {TOOL} not available");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("volume.ext4");

        // 4 GiB nominal. If this were not sparse the test would need 4 GiB of
        // disk, so the assertion below is also what keeps the suite cheap.
        create_volume(&path, &VolumeOptions::new(4 * 1024 * 1024 * 1024))
            .await
            .unwrap();

        let meta = std::fs::metadata(&path).unwrap();
        assert_eq!(meta.len(), 4 * 1024 * 1024 * 1024);

        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let allocated = meta.blocks() * 512;
            assert!(
                allocated < 64 * 1024 * 1024,
                "volume should be sparse, but {allocated} bytes are allocated"
            );
        }
    }

    #[tokio::test]
    async fn refuses_to_clobber_an_existing_volume() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("volume.ext4");
        std::fs::write(&path, b"existing workload state").unwrap();

        // Reformatting would discard a workload's writable layer.
        assert!(create_volume(&path, &VolumeOptions::new(1 << 20))
            .await
            .is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"existing workload state");
    }

    #[tokio::test]
    async fn rejects_a_zero_size() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(
            create_volume(&tmp.path().join("v.ext4"), &VolumeOptions::new(0))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn leaves_nothing_behind_when_mkfs_fails() {
        if !have_mkfs_ext4() {
            eprintln!("skipping: {TOOL} not available");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("volume.ext4");

        // Far too small for a filesystem, so mke2fs refuses.
        let err = create_volume(&path, &VolumeOptions::new(1024))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Failed { .. }), "unexpected: {err}");
        assert!(!path.exists(), "a failed volume must not be left in place");
        assert!(!path.with_extension("tmp").exists());
    }
}
