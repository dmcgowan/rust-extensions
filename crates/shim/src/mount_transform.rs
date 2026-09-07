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

//! Mount transforms: the `/`-separated prefixes on a mount type.
//!
//! A snapshotter may hand back a descriptor like
//! `format/mkdir/overlay`, meaning "substitute the templates in my options,
//! create the directories I name, then mount an overlay". containerd's mount
//! manager applies these on a shim's behalf unless the shim advertises that it
//! handles them itself.
//!
//! A daemonless caller has no mount manager, so a shim that wants the
//! snapshotter's mounts passed through unresolved has to apply them. The
//! alternative is for the caller to realise them, which is exactly the mount
//! it is trying not to perform.
//!
//! Semantics follow `core/mount/manager` in containerd:
//!
//! - The chain is read **left to right**, and the leftmost transform runs
//!   first. `format/mkdir/overlay` is `format`, then `mkdir`, then a mount of
//!   type `overlay`.
//! - An unknown prefix ends the chain: the remainder, prefix included, is the
//!   base mount type. It is not an error, because a newer snapshotter may name
//!   a transform this build does not have, and misreading it as a type fails
//!   loudly at `mount(2)` rather than silently doing the wrong thing.

use crate::error::{Error, Result};

/// The option prefix carrying directories to create.
pub const MKDIR_PREFIX: &str = "X-containerd.mkdir.";

/// The transforms this implementation applies.
pub const SUPPORTED_TRANSFORMS: &[&str] = &["format", "mkdir"];

/// Default mode for a directory created by the `mkdir` transform.
const DEFAULT_MKDIR_MODE: u32 = 0o700;

/// A mount that has already been performed, and where.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ActiveMount {
    pub source: String,
    pub target: String,
    /// Where it is mounted right now. This is what `{{ mount N }}` resolves
    /// to.
    pub mount_point: String,
}

/// A mount descriptor, in the shape the transforms operate on.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Descriptor {
    pub mount_type: String,
    pub source: String,
    pub target: String,
    pub options: Vec<String>,
}

/// Splits a mount type into its transform chain and its base type.
///
/// Stops at the first prefix that is not a known transform, so
/// `weird/overlay` yields no transforms and the base type `weird/overlay` --
/// which then fails at `mount(2)` with the type it was actually given.
pub fn split_transforms(mount_type: &str) -> (Vec<&str>, &str) {
    let mut transforms = Vec::new();
    let mut rest = mount_type;
    while let Some((head, tail)) = rest.split_once('/') {
        if !SUPPORTED_TRANSFORMS.contains(&head) {
            break;
        }
        transforms.push(head);
        rest = tail;
    }
    (transforms, rest)
}

/// Applies every transform in a descriptor's chain, in order.
///
/// Returns the descriptor with its base type and its options rewritten, ready
/// to hand to `mount(2)`.
pub fn apply(descriptor: &Descriptor, active: &[ActiveMount]) -> Result<Descriptor> {
    let (transforms, base) = split_transforms(&descriptor.mount_type);

    let mut current = descriptor.clone();
    for transform in transforms {
        current = match transform {
            "format" => apply_format(&current, active)?,
            "mkdir" => apply_mkdir(&current)?,
            // Unreachable: split_transforms only yields known names.
            other => {
                return Err(Error::InvalidArgument(format!(
                    "unknown mount transform {other:?}"
                )))
            }
        };
    }

    current.mount_type = base.to_string();
    Ok(current)
}

/// Substitutes `{{ .. }}` templates in the source, target and options.
///
/// Only triggered by the presence of `{{`, so an option that happens to
/// contain a brace is left alone.
pub fn apply_format(descriptor: &Descriptor, active: &[ActiveMount]) -> Result<Descriptor> {
    let mut out = descriptor.clone();
    out.source = expand(&out.source, active)?;
    out.target = expand(&out.target, active)?;
    out.options = out
        .options
        .iter()
        .map(|option| expand(option, active))
        .collect::<Result<Vec<_>>>()?;
    Ok(out)
}

/// Expands every template in one string.
fn expand(input: &str, active: &[ActiveMount]) -> Result<String> {
    if !input.contains("{{") {
        return Ok(input.to_string());
    }

    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else {
            return Err(Error::InvalidArgument(format!(
                "unterminated mount template in {input:?}"
            )));
        };
        out.push_str(&evaluate(after[..end].trim(), active)?);
        rest = &after[end + 2..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Evaluates one template body, such as `mount 0` or `overlay 3 0`.
///
/// containerd runs these through Go's `text/template` with a fixed function
/// map. Only that map is implemented here: a template using anything else is
/// refused rather than silently producing a path that does not exist.
fn evaluate(body: &str, active: &[ActiveMount]) -> Result<String> {
    let mut parts = body.split_whitespace();
    let function = parts.next().unwrap_or_default();
    let args: Vec<&str> = parts.collect();

    let index = |value: &str| -> Result<usize> {
        let i: usize = value.parse().map_err(|_| {
            Error::InvalidArgument(format!("mount template index {value:?} is not a number"))
        })?;
        if i >= active.len() {
            return Err(Error::InvalidArgument(format!(
                "mount template index {i} out of bounds, there are {} active mounts",
                active.len()
            )));
        }
        Ok(i)
    };

    match (function, args.as_slice()) {
        ("mount", [i]) => Ok(active[index(i)?].mount_point.clone()),
        ("source", [i]) => Ok(active[index(i)?].source.clone()),
        ("target", [i]) => Ok(active[index(i)?].target.clone()),
        // An overlay lowerdir list, joined with ':'. Descending when the first
        // index is the larger, which is how a snapshotter names layers from
        // the top down.
        ("overlay", [start, end]) => {
            let (start, end) = (index(start)?, index(end)?);
            let range: Vec<usize> = if start > end {
                (end..=start).rev().collect()
            } else {
                (start..=end).collect()
            };
            Ok(range
                .into_iter()
                .map(|i| active[i].mount_point.clone())
                .collect::<Vec<_>>()
                .join(":"))
        }
        _ => Err(Error::InvalidArgument(format!(
            "unsupported mount template {body:?}"
        ))),
    }
}

/// Creates the directories named in `X-containerd.mkdir.path` options and
/// removes those options.
///
/// Runs after `format`, so a path written as `{{ mount 0 }}/upper` has already
/// been resolved to a real one.
pub fn apply_mkdir(descriptor: &Descriptor) -> Result<Descriptor> {
    let mut out = descriptor.clone();
    let mut options = Vec::with_capacity(out.options.len());

    for option in &out.options {
        let Some(body) = option.strip_prefix(MKDIR_PREFIX) else {
            options.push(option.clone());
            continue;
        };
        let Some(value) = body.strip_prefix("path=") else {
            return Err(Error::InvalidArgument(format!(
                "invalid mkdir option {option:?}, expected {MKDIR_PREFIX}path="
            )));
        };

        let (path, mode) = parse_mkdir_value(value)?;
        create_dir(path, mode)?;
    }

    out.options = options;
    Ok(out)
}

/// Splits `path[:mode[:uid:gid]]`.
///
/// uid and gid are parsed and discarded: containerd refuses to chown an
/// existing directory rather than doing it, and a shim creating one as itself
/// is the same outcome. Rejecting the form outright would refuse descriptors
/// containerd accepts.
fn parse_mkdir_value(value: &str) -> Result<(&str, u32)> {
    let parts: Vec<&str> = value.splitn(4, ':').collect();
    match parts.as_slice() {
        [path] => Ok((path, DEFAULT_MKDIR_MODE)),
        [path, mode] | [path, mode, _, _] => {
            let mode = u32::from_str_radix(mode, 8).map_err(|_| {
                Error::InvalidArgument(format!("mkdir mode {mode:?} is not octal"))
            })?;
            if mode & !0o7777 != 0 {
                return Err(Error::InvalidArgument(format!(
                    "mkdir mode {mode:o} has bits outside the permission mask"
                )));
            }
            Ok((path, mode))
        }
        // Three parts means a uid with no gid, which containerd also refuses.
        _ => Err(Error::InvalidArgument(format!(
            "invalid mkdir value {value:?}, expected path[:mode[:uid:gid]]"
        ))),
    }
}

#[cfg(unix)]
fn create_dir(path: &str, mode: u32) -> Result<()> {
    use std::os::unix::fs::DirBuilderExt;

    match std::fs::DirBuilder::new().mode(mode).create(path) {
        Ok(()) => Ok(()),
        // Already there is the common case: a snapshotter names the same
        // directory on every activation.
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(Error::IoError {
            context: format!("creating {path}"),
            err: e,
        }),
    }
}

#[cfg(not(unix))]
fn create_dir(path: &str, _mode: u32) -> Result<()> {
    std::fs::create_dir(path)
        .or_else(|e| {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                Ok(())
            } else {
                Err(e)
            }
        })
        .map_err(|e| Error::IoError {
            context: format!("creating {path}"),
            err: e,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn active(points: &[&str]) -> Vec<ActiveMount> {
        points
            .iter()
            .enumerate()
            .map(|(i, mp)| ActiveMount {
                source: format!("/src/{i}"),
                target: format!("/tgt/{i}"),
                mount_point: mp.to_string(),
            })
            .collect()
    }

    #[test]
    fn the_chain_is_read_left_to_right() {
        let (transforms, base) = split_transforms("format/mkdir/overlay");
        assert_eq!(transforms, vec!["format", "mkdir"]);
        assert_eq!(base, "overlay");
    }

    #[test]
    fn a_bare_type_has_no_transforms() {
        assert_eq!(split_transforms("erofs"), (vec![], "erofs"));
        assert_eq!(split_transforms("overlay"), (vec![], "overlay"));
    }

    #[test]
    fn an_unknown_prefix_ends_the_chain() {
        // The remainder, prefix included, becomes the base type. mount(2) then
        // fails with the type it was actually handed, which is a better
        // failure than silently dropping a step.
        let (transforms, base) = split_transforms("newthing/overlay");
        assert!(transforms.is_empty());
        assert_eq!(base, "newthing/overlay");

        // And a known transform before an unknown one still stops there.
        let (transforms, base) = split_transforms("format/newthing/overlay");
        assert_eq!(transforms, vec!["format"]);
        assert_eq!(base, "newthing/overlay");
    }

    #[test]
    fn mount_templates_resolve_to_mount_points() {
        let active = active(&["/run/t/1"]);
        assert_eq!(expand("lowerdir={{ mount 0 }}", &active).unwrap(), "lowerdir=/run/t/1");
        // Not the source, and not the target: the point of the template is
        // where the mount currently is.
        assert_eq!(expand("{{ source 0 }}", &active).unwrap(), "/src/0");
        assert_eq!(expand("{{ target 0 }}", &active).unwrap(), "/tgt/0");
    }

    #[test]
    fn a_template_may_have_a_path_suffix() {
        let active = active(&["/run/t/1"]);
        assert_eq!(
            expand("X-containerd.mkdir.path={{ mount 0 }}/upper", &active).unwrap(),
            "X-containerd.mkdir.path=/run/t/1/upper"
        );
    }

    #[test]
    fn several_templates_in_one_option() {
        let active = active(&["/a", "/b"]);
        assert_eq!(
            expand("lowerdir={{ mount 0 }}:{{ mount 1 }}", &active).unwrap(),
            "lowerdir=/a:/b"
        );
    }

    #[test]
    fn overlay_joins_mount_points_with_colons() {
        let active = active(&["/a", "/b", "/c"]);
        assert_eq!(expand("{{ overlay 0 2 }}", &active).unwrap(), "/a:/b:/c");
        // Descending when the first index is larger, which is how a
        // snapshotter names layers from the top down.
        assert_eq!(expand("{{ overlay 2 0 }}", &active).unwrap(), "/c:/b:/a");
        assert_eq!(expand("{{ overlay 1 1 }}", &active).unwrap(), "/b");
    }

    #[test]
    fn whitespace_in_a_template_is_optional() {
        let active = active(&["/a"]);
        assert_eq!(expand("{{mount 0}}", &active).unwrap(), "/a");
        assert_eq!(expand("{{   mount   0   }}", &active).unwrap(), "/a");
    }

    #[test]
    fn a_string_without_a_template_is_untouched() {
        let active = active(&["/a"]);
        assert_eq!(expand("workdir=/x/6/work", &active).unwrap(), "workdir=/x/6/work");
        assert_eq!(expand("", &active).unwrap(), "");
    }

    #[test]
    fn an_out_of_bounds_index_is_refused() {
        // Silently producing an empty path would mount an overlay with no
        // lowerdir, which succeeds and yields an empty rootfs.
        let active = active(&["/a"]);
        let err = expand("{{ mount 5 }}", &active).unwrap_err();
        assert!(err.to_string().contains("out of bounds"), "{err}");
    }

    #[test]
    fn an_unknown_template_function_is_refused() {
        let active = active(&["/a"]);
        assert!(expand("{{ nonsense 0 }}", &active).is_err());
        assert!(expand("{{ mount }}", &active).is_err());
        assert!(expand("{{ mount 0 1 }}", &active).is_err());
    }

    #[test]
    fn an_unterminated_template_is_refused() {
        let active = active(&["/a"]);
        assert!(expand("lowerdir={{ mount 0", &active).is_err());
    }

    #[test]
    fn mkdir_values_parse_with_and_without_a_mode() {
        assert_eq!(parse_mkdir_value("/a/b").unwrap(), ("/a/b", 0o700));
        assert_eq!(parse_mkdir_value("/a/b:0755").unwrap(), ("/a/b", 0o755));
        assert_eq!(parse_mkdir_value("/a/b:0755:1000:1000").unwrap(), ("/a/b", 0o755));
        // The mode is octal, so "755" means 0o755 and not 755 decimal.
        assert_eq!(parse_mkdir_value("/a/b:755").unwrap().1, 0o755);
        // Three parts is a uid with no gid, which containerd also refuses.
        assert!(parse_mkdir_value("/a/b:0755:1000").is_err());
        assert!(parse_mkdir_value("/a/b:nonsense").is_err());
    }

    #[test]
    fn mkdir_creates_the_directory_and_strips_the_option() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("upper");

        let descriptor = Descriptor {
            mount_type: "mkdir/overlay".into(),
            source: "overlay".into(),
            target: String::new(),
            options: vec![
                format!("{MKDIR_PREFIX}path={}:0755", target.display()),
                "workdir=/x/work".into(),
            ],
        };

        let out = apply_mkdir(&descriptor).unwrap();
        assert!(target.is_dir(), "the directory should have been created");
        // The option is consumed: passing it on to mount(2) would be rejected
        // as unknown mount data.
        assert_eq!(out.options, vec!["workdir=/x/work".to_string()]);
    }

    #[test]
    fn mkdir_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("upper");
        std::fs::create_dir(&target).unwrap();

        let descriptor = Descriptor {
            options: vec![format!("{MKDIR_PREFIX}path={}", target.display())],
            ..Default::default()
        };
        // A snapshotter names the same directory on every activation, so this
        // has to succeed rather than report AlreadyExists.
        assert!(apply_mkdir(&descriptor).is_ok());
    }

    #[test]
    fn the_full_chain_runs_format_then_mkdir() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("layer");
        std::fs::create_dir(&base).unwrap();

        let active = vec![ActiveMount {
            source: "/dev/loop0".into(),
            target: String::new(),
            mount_point: base.to_string_lossy().into_owned(),
        }];

        let descriptor = Descriptor {
            mount_type: "format/mkdir/overlay".into(),
            source: "overlay".into(),
            target: String::new(),
            options: vec![
                // Only works if format runs first: mkdir has to be handed a
                // resolved path.
                format!("{MKDIR_PREFIX}path={{{{ mount 0 }}}}/upper:0755"),
                "lowerdir={{ mount 0 }}".into(),
            ],
        };

        let out = apply(&descriptor, &active).unwrap();
        assert_eq!(out.mount_type, "overlay");
        assert_eq!(
            out.options,
            vec![format!("lowerdir={}", base.display())],
            "the mkdir option should be consumed and the lowerdir resolved"
        );
        assert!(base.join("upper").is_dir());
    }

    #[test]
    fn a_real_erofs_snapshotter_descriptor() {
        // Exactly what containerd 2.3's erofs snapshotter returns for a
        // one-layer image, captured from a running daemon.
        let active = vec![ActiveMount {
            source: "/dev/loop0".into(),
            target: String::new(),
            mount_point: "/run/mounts/1".into(),
        }];

        let descriptor = Descriptor {
            mount_type: "format/mkdir/overlay".into(),
            source: "overlay".into(),
            target: String::new(),
            options: vec![
                "workdir=/var/lib/snapshots/6/work".into(),
                "upperdir=/var/lib/snapshots/6/fs".into(),
                "lowerdir={{ mount 0 }}".into(),
            ],
        };

        let out = apply(&descriptor, &active).unwrap();
        assert_eq!(out.mount_type, "overlay");
        assert_eq!(out.source, "overlay");
        assert_eq!(
            out.options,
            vec![
                "workdir=/var/lib/snapshots/6/work".to_string(),
                "upperdir=/var/lib/snapshots/6/fs".to_string(),
                "lowerdir=/run/mounts/1".to_string(),
            ]
        );
    }
}
