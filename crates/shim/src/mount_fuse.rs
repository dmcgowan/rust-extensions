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

//! Mounting through FUSE, for filesystems the kernel will not mount here.
//!
//! A shim realising a rootfs may have no privilege to do it with. `mount(2)`
//! for a real filesystem needs `CAP_SYS_ADMIN` over the mount namespace, and
//! mounting a *file* rather than a block device additionally needs a loop
//! device, which needs `/dev/loop-control`. Inside a user namespace neither is
//! available.
//!
//! The userspace mounters are. `erofsfuse` mounts an EROFS image file directly,
//! with no loop device at all, and `fuse-overlayfs` stacks the results.
//!
//! This is a **fallback, not a replacement**. The kernel path is tried first
//! and is much faster; FUSE is what makes the unprivileged case work rather
//! than what makes the common case work. Which one ran is logged, because the
//! difference is worth measuring.

use std::{
    path::Path,
    process::{Command, Stdio},
};

use crate::{
    error::{Error, Result},
    mount_transform::Descriptor,
};

/// A userspace mounter for one filesystem type.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct FuseHelper {
    /// The binary, resolved on `PATH`.
    pub binary: &'static str,
    /// How its arguments are arranged, which is not consistent between them.
    layout: Layout,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Layout {
    /// `<binary> [-o opts] <source> <mountpoint>`, as `erofsfuse` and
    /// `fuse2fs` take it.
    SourceThenTarget,
    /// `<binary> [-o opts] <mountpoint>`, as `fuse-overlayfs` takes it: the
    /// sources are all in the options.
    TargetOnly,
}

/// The FUSE mounter for a base mount type, if there is one.
///
/// Keyed on the base type, so a caller must strip transform prefixes first.
pub fn helper_for(base_type: &str) -> Option<FuseHelper> {
    match base_type {
        // Mounts the image file directly. No loop device, which is the whole
        // reason this path exists.
        "erofs" => Some(FuseHelper {
            binary: "erofsfuse",
            layout: Layout::SourceThenTarget,
        }),
        "overlay" => Some(FuseHelper {
            binary: "fuse-overlayfs",
            layout: Layout::TargetOnly,
        }),
        // Present for completeness and not yet exercised: an ext4 volume is
        // phase 3 work, and `fuse2fs` is slow enough that it may not be the
        // right answer for a container's writable layer.
        "ext4" | "ext3" | "ext2" => Some(FuseHelper {
            binary: "fuse2fs",
            layout: Layout::SourceThenTarget,
        }),
        _ => None,
    }
}

impl FuseHelper {
    /// Whether the binary is installed.
    pub fn available(&self) -> bool {
        which(self.binary).is_some()
    }

    /// Mounts `descriptor` at `target`.
    ///
    /// The helper daemonises, so this returns once the mount is established
    /// rather than holding a child process. That is what lets the mount
    /// outlive the shim's `start` invocation.
    pub fn mount(&self, descriptor: &Descriptor, target: &Path) -> Result<()> {
        let path = which(self.binary).ok_or_else(|| {
            Error::InvalidArgument(format!(
                "{} is not installed, so {} cannot be mounted without privilege",
                self.binary, descriptor.mount_type
            ))
        })?;

        let mut command = Command::new(&path);
        let options = fuse_options(&descriptor.options);
        if !options.is_empty() {
            command.arg("-o").arg(options.join(","));
        }

        match self.layout {
            Layout::SourceThenTarget => {
                if descriptor.source.is_empty() {
                    return Err(Error::InvalidArgument(format!(
                        "{} needs a source to mount",
                        self.binary
                    )));
                }
                command.arg(&descriptor.source).arg(target);
            }
            // The sources are lowerdir/upperdir options, already in `-o`.
            Layout::TargetOnly => {
                command.arg(target);
            }
        }

        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let output = command.output().map_err(|e| Error::IoError {
            context: format!("executing {}", path.display()),
            err: e,
        })?;

        if !output.status.success() {
            let mut message = String::from_utf8_lossy(&output.stderr).trim().to_string();
            if message.is_empty() {
                message = String::from_utf8_lossy(&output.stdout).trim().to_string();
            }
            return Err(Error::Other(format!(
                "{} exited with {}: {message}",
                self.binary, output.status
            )));
        }

        Ok(())
    }
}

/// The options to hand a FUSE helper.
///
/// Kernel-only mount flags are dropped: a FUSE helper parses `-o` itself and
/// rejects the whole list if one entry is unknown to it, so passing `rbind`
/// through would fail the mount rather than being ignored.
fn fuse_options(options: &[String]) -> Vec<String> {
    options
        .iter()
        .filter(|option| !is_kernel_only(option))
        .cloned()
        .collect()
}

/// Flags that mean something to `mount(2)` and nothing to a FUSE helper.
///
/// `ro` and `rw` are deliberately absent: both are understood, and dropping
/// `ro` would mount a read-only layer writable.
fn is_kernel_only(option: &str) -> bool {
    matches!(
        option,
        "bind"
            | "rbind"
            | "loop"
            | "private"
            | "rprivate"
            | "shared"
            | "rshared"
            | "slave"
            | "rslave"
            | "unbindable"
            | "runbindable"
            | "remount"
            | "defaults"
            | "silent"
    ) || option.starts_with("X-containerd.")
}

/// Unmounts a FUSE mount point.
///
/// `umount(2)` on a FUSE mount needs privilege the mounting user may not have;
/// `fusermount -u` is the setuid helper that exists for exactly this.
pub fn unmount(target: &Path) -> Result<()> {
    let binary = which("fusermount3")
        .or_else(|| which("fusermount"))
        .ok_or_else(|| Error::InvalidArgument("fusermount is not installed".to_string()))?;

    let output = Command::new(&binary)
        .arg("-u")
        .arg(target)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| Error::IoError {
            context: format!("executing {}", binary.display()),
            err: e,
        })?;

    if !output.status.success() {
        return Err(Error::Other(format!(
            "fusermount -u {} failed: {}",
            target.display(),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(())
}

fn which(binary: &str) -> Option<std::path::PathBuf> {
    std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths)
            .map(|dir| dir.join(binary))
            .find(|candidate| candidate.is_file())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn erofs_and_overlay_have_helpers() {
        assert_eq!(helper_for("erofs").unwrap().binary, "erofsfuse");
        assert_eq!(helper_for("overlay").unwrap().binary, "fuse-overlayfs");
        // A bind mount needs no filesystem driver, so there is nothing for
        // FUSE to do and no helper to look for.
        assert!(helper_for("bind").is_none());
        assert!(helper_for("tmpfs").is_none());
    }

    #[test]
    fn helpers_are_keyed_on_the_base_type() {
        // Transform prefixes must be stripped by the caller; looking up the
        // full type would silently find nothing and skip the fallback.
        assert!(helper_for("format/mkdir/overlay").is_none());
    }

    #[test]
    fn kernel_only_flags_are_not_passed_to_fuse() {
        // A FUSE helper rejects the whole -o list if one entry is unknown, so
        // an ignored flag is a failed mount rather than a no-op.
        let options: Vec<String> = ["ro", "loop", "rbind", "lowerdir=/a", "index=off"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(
            fuse_options(&options),
            vec![
                "ro".to_string(),
                "lowerdir=/a".to_string(),
                "index=off".to_string()
            ]
        );
    }

    #[test]
    fn read_only_survives() {
        // Dropping `ro` would mount a read-only layer writable, which is worse
        // than failing.
        assert!(!is_kernel_only("ro"));
        assert!(!is_kernel_only("rw"));
    }

    #[test]
    fn containerd_options_are_not_passed_to_fuse() {
        // These are consumed by transforms. Any that survive to here are ones
        // this build does not implement, and a helper would reject them.
        assert!(is_kernel_only("X-containerd.mkdir.path=/a"));
        assert!(is_kernel_only("X-containerd.dmverity=x"));
    }

    #[test]
    fn a_missing_helper_says_which_binary_is_missing() {
        let helper = FuseHelper {
            binary: "definitely-not-installed-fuse",
            layout: Layout::SourceThenTarget,
        };
        assert!(!helper.available());

        let descriptor = Descriptor {
            mount_type: "erofs".into(),
            source: "/tmp/x.erofs".into(),
            ..Default::default()
        };
        let err = helper
            .mount(&descriptor, Path::new("/tmp/nowhere"))
            .unwrap_err();
        assert!(
            err.to_string().contains("definitely-not-installed-fuse"),
            "the binary name is the actionable part: {err}"
        );
    }

    #[test]
    fn a_source_is_required_where_the_layout_needs_one() {
        // erofsfuse takes IMAGE MOUNTPOINT; without an image it would treat
        // the mount point as the image and fail confusingly.
        let helper = helper_for("erofs").unwrap();
        if !helper.available() {
            return;
        }
        let descriptor = Descriptor {
            mount_type: "erofs".into(),
            source: String::new(),
            ..Default::default()
        };
        assert!(helper.mount(&descriptor, Path::new("/tmp/nowhere")).is_err());
    }
}
