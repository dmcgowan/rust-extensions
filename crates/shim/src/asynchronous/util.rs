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

use std::path::{Path, PathBuf};

use containerd_shim_protos::{api::Mount, shim::oci::Options};
use libc::mode_t;
use nix::sys::stat::Mode;
use oci_spec::runtime::Spec;
use tokio::{
    fs::OpenOptions,
    io::{AsyncReadExt, AsyncWriteExt},
    task::spawn_blocking,
};

use crate::{
    error::{Error, Result},
    util::{AsOption, JsonOptions, CONFIG_FILE_NAME, OPTIONS_FILE_NAME, RUNTIME_FILE_NAME},
};

pub async fn asyncify<F, T>(f: F) -> Result<T>
where
    F: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    spawn_blocking(f)
        .await
        .map_err(other_error!("failed to spawn blocking task"))?
}

pub async fn read_file_to_str(path: impl AsRef<Path>) -> Result<String> {
    let mut file = tokio::fs::File::open(&path).await.map_err(io_error!(
        e,
        "failed to open file {}",
        path.as_ref().display()
    ))?;

    let mut content = String::new();
    file.read_to_string(&mut content).await.map_err(io_error!(
        e,
        "failed to read {}",
        path.as_ref().display()
    ))?;
    Ok(content)
}

pub async fn write_str_to_file(filename: impl AsRef<Path>, s: impl AsRef<str>) -> Result<()> {
    let file = filename.as_ref().file_name().ok_or_else(|| {
        Error::InvalidArgument(format!("pid path illegal {}", filename.as_ref().display()))
    })?;
    let tmp_path = filename
        .as_ref()
        .parent()
        .map(|x| x.join(format!(".{}", file.to_str().unwrap_or(""))))
        .ok_or_else(|| Error::InvalidArgument(String::from("failed to create tmp path")))?;
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)
        .await
        .map_err(io_error!(e, "open {}", tmp_path.display()))?;
    f.write_all(s.as_ref().as_bytes()).await.map_err(io_error!(
        e,
        "write tmp file {}",
        tmp_path.display()
    ))?;
    tokio::fs::rename(&tmp_path, &filename)
        .await
        .map_err(io_error!(
            e,
            "rename tmp file to {}",
            filename.as_ref().display()
        ))?;
    Ok(())
}

pub async fn read_pid_from_file(pid_path: &Path) -> Result<i32> {
    let pid_str = read_file_to_str(pid_path).await?;
    let pid = pid_str.parse::<i32>()?;
    Ok(pid)
}

pub async fn read_spec(bundle: impl AsRef<Path>) -> Result<Spec> {
    let path = bundle.as_ref().join(CONFIG_FILE_NAME);
    let content = read_file_to_str(&path).await?;
    serde_json::from_str::<Spec>(content.as_str()).map_err(other_error!("read spec"))
}

// read_options reads the option information from the path.
// When the file does not exist, read_options returns nil without an error.
pub async fn read_options(bundle: impl AsRef<Path>) -> Result<Options> {
    let path = bundle.as_ref().join(OPTIONS_FILE_NAME);
    if !path.exists() {
        return Ok(Options::default());
    }
    let opts_str = read_file_to_str(path).await?;
    let opts =
        serde_json::from_str::<JsonOptions>(&opts_str).map_err(other_error!("read options"))?;
    Ok(opts.into())
}

pub async fn read_runtime(bundle: impl AsRef<Path>) -> Result<String> {
    read_file_to_str(bundle.as_ref().join(RUNTIME_FILE_NAME)).await
}

pub async fn write_options(bundle: impl AsRef<Path>, opt: &Options) -> Result<()> {
    let json_opt = JsonOptions::from(opt.to_owned());
    let opts_str = serde_json::to_string(&json_opt)?;
    let path = bundle.as_ref().join(OPTIONS_FILE_NAME);
    write_str_to_file(path.as_path(), opts_str.as_str()).await
}

pub async fn write_runtime(bundle: impl AsRef<Path>, binary_name: &str) -> Result<()> {
    write_str_to_file(bundle.as_ref().join(RUNTIME_FILE_NAME), binary_name).await
}

/// The directory inside a bundle where dependency mounts are realised.
///
/// A mount list may name mounts that exist only to be referenced by a later
/// one -- an erofs layer that an overlay uses as its `lowerdir`, say. Those
/// have to be mounted somewhere before the last one can be, and that somewhere
/// is inside the bundle so teardown is a directory walk rather than
/// bookkeeping.
pub const MOUNTS_DIR: &str = "mounts";

/// Realises a rootfs mount list.
///
/// Only the **last** descriptor becomes the container's rootfs. The ones
/// before it are dependencies: each is mounted under `<bundle>/mounts/<i>`,
/// and later descriptors refer to those mount points through
/// `{{ mount N }}` templates. Mounting them all onto the rootfs instead --
/// which is what happens if a list is treated as a set -- stacks the layers on
/// top of each other and produces a container whose root is the last layer
/// alone.
///
/// Transforms are applied as each descriptor is reached, so a template can
/// only refer to a mount that has already been performed.
pub async fn mount_all(mounts: &[Mount], bundle: impl AsRef<Path>, target: impl AsRef<Path>) -> Result<()> {
    use crate::mount_transform::{self, ActiveMount};

    let Some((last, dependencies)) = mounts.split_last() else {
        // No mounts means the rootfs is already populated, which is how a
        // caller that prepared it itself asks for a container.
        return Ok(());
    };

    let mounts_dir = bundle.as_ref().join(MOUNTS_DIR);
    if !dependencies.is_empty() {
        // The parent has to exist first: `mkdir` here is a single-level
        // mkdir(2), so creating `mounts/0` without it fails with ENOENT --
        // which reads as a missing mount source rather than a missing
        // directory.
        mkdir(&mounts_dir, 0o700).await?;
    }
    let mut active: Vec<ActiveMount> = Vec::with_capacity(dependencies.len());

    for (i, m) in dependencies.iter().enumerate() {
        let descriptor = to_descriptor(m);
        let resolved = mount_transform::apply(&descriptor, &active)?;

        let mount_point = mounts_dir.join(i.to_string());
        mkdir(&mount_point, 0o700).await?;

        mount_descriptor(&resolved, &mount_point).await.map_err(|e| {
            other!(
                "mounting dependency {i} of type {:?}: {e}",
                resolved.mount_type
            )
        })?;

        active.push(ActiveMount {
            source: resolved.source,
            target: resolved.target,
            mount_point: mount_point.to_string_lossy().into_owned(),
        });
    }

    let descriptor = to_descriptor(last);
    let resolved = mount_transform::apply(&descriptor, &active)?;
    mount_descriptor(&resolved, target.as_ref()).await
}

/// Unmounts everything [`mount_all`] realised outside the rootfs.
///
/// Reverse order, because a dependency cannot be unmounted while something is
/// stacked on it. Failures are logged rather than returned: this runs during
/// teardown, where giving up leaves more mounted than carrying on does.
pub async fn umount_all(bundle: impl AsRef<Path>) {
    let mounts_dir = bundle.as_ref().join(MOUNTS_DIR);
    let Ok(entries) = std::fs::read_dir(&mounts_dir) else {
        return;
    };

    let mut points: Vec<PathBuf> = entries.filter_map(|e| e.ok()).map(|e| e.path()).collect();
    points.sort();
    for point in points.into_iter().rev() {
        unmount_point(&point);
    }
    if let Err(e) = std::fs::remove_dir_all(&mounts_dir) {
        log::debug!("removing {}: {e}", mounts_dir.display());
    }
}

/// Unmounts one point, whichever way it was mounted.
///
/// `umount(2)` on a FUSE mount needs privilege the mounting user may not have,
/// so `fusermount -u` is tried when it fails. Doing it the other way round
/// would shell out for every ordinary mount.
pub fn unmount_point(point: &Path) {
    match crate::mount::umount_recursive(point.to_str(), 0) {
        Ok(()) => return,
        Err(e) => log::debug!("umount(2) of {} failed: {e}", point.display()),
    }
    if let Err(e) = crate::mount_fuse::unmount(point) {
        log::warn!("unmounting {}: {e}", point.display());
    }
}

fn to_descriptor(m: &Mount) -> crate::mount_transform::Descriptor {
    crate::mount_transform::Descriptor {
        mount_type: m.type_.to_string(),
        source: m.source.to_string(),
        target: m.target.to_string(),
        options: m.options.to_vec(),
    }
}

/// Mounts one resolved descriptor, falling back to FUSE where the kernel
/// cannot.
///
/// The kernel path is tried first because it is much faster. FUSE is what
/// makes an unprivileged shim work at all: `mount(2)` for a real filesystem
/// needs `CAP_SYS_ADMIN`, and mounting a file rather than a block device also
/// needs a loop device. Neither is available inside a user namespace.
///
/// Which path ran is logged, because the difference is worth measuring.
async fn mount_descriptor(
    descriptor: &crate::mount_transform::Descriptor,
    target: impl AsRef<Path>,
) -> Result<()> {
    let descriptor = descriptor.clone();
    let target = target.as_ref().to_owned();

    asyncify(move || -> Result<()> {
        let kernel = crate::mount::mount_rootfs(
            descriptor.mount_type.clone().as_option(),
            descriptor.source.clone().as_option(),
            descriptor.options.as_slice(),
            &target,
        );

        let Err(kernel_err) = kernel else {
            log::debug!(
                "mounted {} at {} with mount(2)",
                descriptor.mount_type,
                target.display()
            );
            return Ok(());
        };

        // The type is already resolved, so this is the base type.
        let Some(helper) = crate::mount_fuse::helper_for(&descriptor.mount_type) else {
            return Err(kernel_err);
        };
        if !helper.available() {
            // Report the kernel's reason, not "erofsfuse is missing": the
            // kernel error says whether privilege or the filesystem was the
            // problem, and installing a helper may not be the fix.
            log::debug!(
                "no {} to fall back to for {}",
                helper.binary,
                descriptor.mount_type
            );
            return Err(kernel_err);
        }

        log::debug!(
            "mount(2) of {} failed ({kernel_err}), falling back to {}",
            descriptor.mount_type,
            helper.binary
        );
        helper.mount(&descriptor, &target).map_err(|fuse_err| {
            // Both attempts matter: the kernel error explains why the fallback
            // was needed, and the FUSE error explains why it did not work.
            other!(
                "mounting {} at {}: mount(2): {kernel_err}; {}: {fuse_err}",
                descriptor.mount_type,
                target.display(),
                helper.binary
            )
        })
    })
    .await
}

pub async fn mount_rootfs(m: &Mount, target: impl AsRef<Path>) -> Result<()> {
    let mount_type = m.type_.to_string();
    let source = m.source.to_string();
    let options = m.options.to_vec();
    let rootfs = target.as_ref().to_owned();
    asyncify(move || -> Result<()> {
        let mount_type = mount_type.as_option();
        let source = source.as_option();
        crate::mount::mount_rootfs(mount_type, source, options.as_slice(), &rootfs)
    })
    .await
}

pub async fn mkdir(path: impl AsRef<Path>, mode: mode_t) -> Result<()> {
    let path_buf = path.as_ref().to_path_buf();
    asyncify(move || -> Result<()> {
        if !path_buf.as_path().exists() {
            let mode = Mode::from_bits(mode).ok_or_else(|| other!("invalid dir mode {}", mode))?;
            nix::unistd::mkdir(path_buf.as_path(), mode)?;
        }
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use crate::util::{read_file_to_str, write_str_to_file};

    #[tokio::test]
    async fn test_read_write_str() {
        let tmpdir = tempfile::tempdir().unwrap();
        let tmp_file = tmpdir.path().join("test");
        let test_str = "this is a test";
        write_str_to_file(&tmp_file, test_str).await.unwrap();
        let read_str = read_file_to_str(&tmp_file).await.unwrap();
        assert_eq!(read_str, test_str);
    }
}
