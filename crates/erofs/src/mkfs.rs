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

//! Building EROFS images with `mkfs.erofs`.

use std::{
    ffi::{OsStr, OsString},
    path::Path,
    process::Stdio,
};

use tokio::io::{AsyncRead, AsyncWriteExt};
use uuid::Uuid;

use crate::error::{Error, Result};

const TOOL: &str = "mkfs.erofs";

/// The default block size.
///
/// `mkfs.erofs` otherwise picks a size from the host page size, which can
/// produce an image a guest kernel refuses to mount when the two disagree.
pub const DEFAULT_BLOCK_SIZE: u32 = 4096;

/// Derives the UUID containerd's EROFS differ would use for a layer.
///
/// `mkfs.erofs` embeds a UUID in the superblock, and generates a random one
/// unless told otherwise, which makes its output differ on every run. Deriving
/// the UUID from the source digest instead makes conversion reproducible, so
/// the same layer always yields the same bytes and can be addressed by the
/// digest of those bytes.
///
/// This matches containerd's derivation, so an image converted here has the
/// same digest as one converted by containerd's differ.
pub fn layer_uuid(source_digest: &str) -> Uuid {
    Uuid::new_v5(
        &Uuid::NAMESPACE_URL,
        format!("erofs:blobs/{source_digest}").as_bytes(),
    )
}

/// The build timestamp used by default.
///
/// `mkfs.erofs` otherwise stamps the superblock with the current time, which
/// makes the same input produce different bytes on every run. Only the build
/// time is pinned; per-file timestamps still come from the source.
pub const DEFAULT_BUILD_TIME: i64 = 0;

/// How to build an EROFS image.
#[derive(Debug, Clone)]
pub struct MkfsOptions {
    block_size: Option<u32>,
    build_time: Option<i64>,
    uuid: Option<Uuid>,
    extra: Vec<OsString>,
}

impl Default for MkfsOptions {
    fn default() -> Self {
        Self {
            block_size: None,
            build_time: Some(DEFAULT_BUILD_TIME),
            uuid: None,
            extra: Vec::new(),
        }
    }
}

impl MkfsOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Overrides [`DEFAULT_BUILD_TIME`].
    ///
    /// `None` lets `mkfs.erofs` use the current time, which makes the output
    /// unreproducible.
    pub fn build_time(mut self, time: Option<i64>) -> Self {
        self.build_time = time;
        self
    }

    /// Overrides [`DEFAULT_BLOCK_SIZE`].
    pub fn block_size(mut self, size: u32) -> Self {
        self.block_size = Some(size);
        self
    }

    /// Sets the superblock UUID, making the output reproducible.
    ///
    /// See [`layer_uuid`].
    pub fn uuid(mut self, uuid: Uuid) -> Self {
        self.uuid = Some(uuid);
        self
    }

    /// Appends arguments verbatim, for options this type does not model.
    pub fn arg(mut self, arg: impl AsRef<OsStr>) -> Self {
        self.extra.push(arg.as_ref().to_os_string());
        self
    }

    fn common_args(&self) -> Vec<OsString> {
        let mut args: Vec<OsString> = vec!["--quiet".into()];

        // Callers can override the block size by passing their own -b, so only
        // supply the default when they have not.
        let has_block_size = self
            .extra
            .iter()
            .any(|a| a.as_encoded_bytes().starts_with(b"-b"));
        if !has_block_size {
            args.push(format!("-b{}", self.block_size.unwrap_or(DEFAULT_BLOCK_SIZE)).into());
        }

        if let Some(uuid) = self.uuid {
            args.push("-U".into());
            args.push(uuid.hyphenated().to_string().into());
        }

        let has_build_time = self
            .extra
            .iter()
            .any(|a| a.as_encoded_bytes().starts_with(b"-T"));
        if let Some(time) = self.build_time
            && !has_build_time
        {
            args.push(format!("-T{time}").into());
            // Without this the timestamp is applied to every file as well,
            // which would discard the modification times the layer carries.
            args.push("--mkfs-time".into());
        }

        args.extend(self.extra.iter().cloned());
        args
    }
}

/// A probed `mkfs.erofs`.
#[derive(Debug, Clone)]
pub struct Erofs {
    binary: OsString,
    supports_tar: bool,
}

impl Erofs {
    /// Finds `mkfs.erofs` on `PATH` and checks what it supports.
    pub fn new() -> Result<Self> {
        Self::with_binary(TOOL)
    }

    /// As [`Erofs::new`], for a specific binary.
    pub fn with_binary(binary: impl AsRef<OsStr>) -> Result<Self> {
        let binary = binary.as_ref().to_os_string();
        let help = std::process::Command::new(&binary)
            .arg("--help")
            .stdin(Stdio::null())
            .output()
            .map_err(|e| Error::Unavailable {
                tool: TOOL,
                reason: format!("could not run {}: {e}", binary.to_string_lossy()),
            })?;

        // --help exits non-zero on some builds, so judge by its output.
        let mut text = String::from_utf8_lossy(&help.stdout).into_owned();
        text.push_str(&String::from_utf8_lossy(&help.stderr));

        Ok(Erofs {
            binary,
            supports_tar: text.contains("--tar"),
        })
    }

    /// Whether `--tar` is available, and so whether [`Erofs::tar_to_erofs`]
    /// can be used.
    pub fn supports_tar(&self) -> bool {
        self.supports_tar
    }

    /// Converts a layer tarball into an EROFS image at `out`.
    ///
    /// The tarball is read as a stream and never staged on disk. `reader` must
    /// yield an uncompressed tar; decompressing a layer blob is the caller's
    /// job, as is verifying its digest.
    ///
    /// Whiteouts are interpreted, so the result is a single layer of an
    /// overlay stack rather than a flattened filesystem.
    pub async fn tar_to_erofs<R>(&self, reader: R, out: &Path, opts: &MkfsOptions) -> Result<u64>
    where
        R: AsyncRead + Unpin + Send,
    {
        if !self.supports_tar {
            return Err(Error::Unavailable {
                tool: TOOL,
                reason: "does not support --tar".to_string(),
            });
        }

        let mut args: Vec<OsString> = vec![
            "--tar=f".into(),
            // Interpret aufs-style whiteouts, which is how OCI layers mark
            // deletions.
            "--aufs".into(),
            // Keep file data out of inodes so the image can be mapped
            // directly rather than copied.
            "-Enoinline_data".into(),
        ];
        args.extend(opts.common_args());
        args.push(out.as_os_str().to_os_string());

        let mut child = tokio::process::Command::new(&self.binary)
            .args(&args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| Error::Unavailable {
                tool: TOOL,
                reason: format!("could not run {}: {e}", self.binary.to_string_lossy()),
            })?;

        // mkfs.erofs rejecting the stream closes stdin, so a copy failure here
        // usually means it has already given up. Keep the error but let its
        // own diagnostic be reported first.
        let mut stdin = child.stdin.take().expect("stdin was piped");
        let mut reader = reader;
        let copy_err = async {
            tokio::io::copy(&mut reader, &mut stdin).await?;
            stdin.shutdown().await
        }
        .await
        .err();
        drop(stdin);

        let output = child.wait_with_output().await?;
        check_status(TOOL, &output)?;
        if let Some(e) = copy_err {
            return Err(e.into());
        }

        size_of(out).await
    }

    /// Builds an EROFS image from a directory tree.
    ///
    /// Unlike [`Erofs::tar_to_erofs`] this takes the tree as it is, without
    /// whiteout interpretation, so it produces a whole filesystem rather than
    /// one layer of a stack.
    pub async fn dir_to_erofs(&self, dir: &Path, out: &Path, opts: &MkfsOptions) -> Result<u64> {
        let mut args: Vec<OsString> = vec!["-Enoinline_data".into()];
        args.extend(opts.common_args());
        args.push(out.as_os_str().to_os_string());
        args.push(dir.as_os_str().to_os_string());

        let output = tokio::process::Command::new(&self.binary)
            .args(&args)
            .stdin(Stdio::null())
            .output()
            .await
            .map_err(|e| Error::Unavailable {
                tool: TOOL,
                reason: format!("could not run {}: {e}", self.binary.to_string_lossy()),
            })?;

        check_status(TOOL, &output)?;
        size_of(out).await
    }
}

pub(crate) fn check_status(tool: &'static str, output: &std::process::Output) -> Result<()> {
    if output.status.success() {
        return Ok(());
    }
    let mut message = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if message.is_empty() {
        message = String::from_utf8_lossy(&output.stdout).trim().to_string();
    }
    Err(Error::Failed {
        tool,
        message: format!("exited with {}: {message}", output.status),
    })
}

async fn size_of(path: &Path) -> Result<u64> {
    Ok(tokio::fs::metadata(path).await?.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layer_uuid_matches_containerd() {
        // uuid.NewSHA1(uuid.NameSpaceURL, []byte("erofs:blobs/"+digest)) as
        // computed by Go, so a layer converted here is byte-identical to one
        // converted by containerd's differ.
        assert_eq!(
            layer_uuid("sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
                .hyphenated()
                .to_string(),
            "0f8a237d-48ca-5305-ba9f-d2efb00fcd98"
        );
        assert_eq!(
            layer_uuid("sha256:aaaa").hyphenated().to_string(),
            "381df897-068f-5f69-8cc6-24cda5d1d8d7"
        );
    }

    #[test]
    fn layer_uuid_is_stable_and_distinct() {
        assert_eq!(layer_uuid("sha256:aaaa"), layer_uuid("sha256:aaaa"));
        assert_ne!(layer_uuid("sha256:aaaa"), layer_uuid("sha256:bbbb"));
        // Version 5, as containerd uses.
        assert_eq!(layer_uuid("sha256:aaaa").get_version_num(), 5);
    }

    #[test]
    fn default_block_size_is_supplied() {
        let args = MkfsOptions::new().common_args();
        assert!(args.iter().any(|a| a == "-b4096"));
    }

    #[test]
    fn caller_block_size_wins() {
        // A caller passing -b explicitly must not end up with two of them.
        let args = MkfsOptions::new().arg("-b1024").common_args();
        assert_eq!(
            args.iter()
                .filter(|a| a.to_string_lossy().starts_with("-b"))
                .count(),
            1
        );
        assert!(args.iter().any(|a| a == "-b1024"));
    }

    #[test]
    fn uuid_is_hyphenated() {
        let uuid = layer_uuid("sha256:aaaa");
        let args = MkfsOptions::new().uuid(uuid).common_args();
        let pos = args.iter().position(|a| a == "-U").unwrap();
        assert_eq!(args[pos + 1], uuid.hyphenated().to_string().as_str());
    }
}
