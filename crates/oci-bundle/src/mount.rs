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

//! Mount descriptors handed to a shim.
//!
//! These describe a rootfs rather than realising one. A shim that declares the
//! matching mount types and transforms performs the work itself, so the caller
//! never mounts anything and never needs privilege.

use std::path::Path;

use crate::error::{Error, Result};

/// The option prefix the `mkdir` transform consumes.
pub const MKDIR_OPTION: &str = "X-containerd.mkdir.path";

/// A mount descriptor.
///
/// Mirrors `containerd.types.Mount`. Convert it when building a
/// `CreateTaskRequest`:
///
/// ```
/// # use containerd_oci_bundle::Mount;
/// # fn convert(m: Mount) {
/// # struct ApiMount { type_: String, source: String, options: Vec<String>, target: String }
/// let api = ApiMount {
///     type_: m.r#type,
///     source: m.source,
///     options: m.options,
///     target: String::new(),
/// };
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mount {
    /// The mount type, including any transform prefixes such as
    /// `format/mkdir/overlay`.
    pub r#type: String,
    pub source: String,
    pub options: Vec<String>,
}

impl Mount {
    pub fn new(
        r#type: impl Into<String>,
        source: impl Into<String>,
        options: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Mount {
            r#type: r#type.into(),
            source: source.into(),
            options: options.into_iter().map(Into::into).collect(),
        }
    }

    /// The mount type with its transform prefixes removed.
    ///
    /// `format/mkdir/overlay` is an `overlay` mount with the `format` and
    /// `mkdir` transforms applied.
    pub fn base_type(&self) -> &str {
        self.r#type.rsplit('/').next().unwrap_or(&self.r#type)
    }

    /// The transforms applied to this mount, outermost first.
    pub fn transforms(&self) -> impl Iterator<Item = &str> {
        let mut parts: Vec<&str> = self.r#type.split('/').collect();
        parts.pop();
        parts.into_iter()
    }
}

/// A container's rootfs: read-only image layers over a writable volume.
#[derive(Debug, Clone)]
pub struct RootfsLayout<'a> {
    /// The sandbox's ext4 volume, which holds the writable layer.
    pub volume: &'a Path,
    /// Namespaces this container's writable layer inside the volume. A
    /// container's image cannot change after creation, so its id is the stable
    /// key, and it keeps containers sharing a volume from colliding.
    pub container_id: &'a str,
    /// EROFS layer images in OCI order, bottom-most first.
    pub layers: &'a [&'a Path],
}

impl RootfsLayout<'_> {
    /// Builds the descriptor list for [`CreateTaskRequest.rootfs`].
    ///
    /// The result is the volume, then one EROFS mount per layer, then an
    /// overlay that stacks them. Nothing is created or mounted here.
    ///
    /// [`CreateTaskRequest.rootfs`]: https://github.com/containerd/containerd/blob/main/api/runtime/task/v3/shim.proto
    pub fn mounts(&self) -> Result<Vec<Mount>> {
        if self.layers.is_empty() {
            return Err(Error::InvalidArgument(
                "an image needs at least one layer".into(),
            ));
        }
        if self.container_id.is_empty() || self.container_id.contains('/') {
            return Err(Error::InvalidArgument(format!(
                "invalid container id {:?}",
                self.container_id
            )));
        }

        let mut mounts = Vec::with_capacity(self.layers.len() + 2);
        mounts.push(Mount::new("ext4", self.volume.to_string_lossy(), ["rw"]));

        // overlayfs takes lowerdir topmost-first, the reverse of OCI layer
        // order. Getting this backwards silently yields a rootfs where older
        // layers win, so it is worth being explicit.
        for layer in self.layers.iter().rev() {
            mounts.push(Mount::new("erofs", layer.to_string_lossy(), ["ro"]));
        }

        let lower = (1..=self.layers.len())
            .map(|i| format!("{{{{ mount {i} }}}}"))
            .collect::<Vec<_>>()
            .join(":");

        let upper = format!("{{{{ mount 0 }}}}/containers/{}/upper", self.container_id);
        let work = format!("{{{{ mount 0 }}}}/containers/{}/work", self.container_id);

        mounts.push(Mount::new(
            // `mkdir` must be claimed alongside `format`: a transform is only
            // honoured as a suffix of the chain, so claiming `format` alone
            // would leave the directories uncreated.
            "format/mkdir/overlay",
            "overlay",
            [
                format!("{MKDIR_OPTION}={upper}:0755"),
                format!("{MKDIR_OPTION}={work}:0755"),
                format!("workdir={work}"),
                format!("upperdir={upper}"),
                format!("lowerdir={lower}"),
            ],
        ));

        Ok(mounts)
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn layout_of(n: usize) -> (Vec<PathBuf>, PathBuf) {
        (
            (0..n)
                .map(|i| PathBuf::from(format!("/c/l{i}.erofs")))
                .collect(),
            PathBuf::from("/v/volume.ext4"),
        )
    }

    #[test]
    fn builds_the_expected_descriptor_list() {
        let (layers, volume) = layout_of(3);
        let refs: Vec<&Path> = layers.iter().map(|p| p.as_path()).collect();
        let mounts = RootfsLayout {
            volume: &volume,
            container_id: "c1",
            layers: &refs,
        }
        .mounts()
        .unwrap();

        assert_eq!(mounts.len(), 5);
        assert_eq!(mounts[0], Mount::new("ext4", "/v/volume.ext4", ["rw"]));

        // Reversed: the last OCI layer is the topmost lower.
        assert_eq!(mounts[1], Mount::new("erofs", "/c/l2.erofs", ["ro"]));
        assert_eq!(mounts[2], Mount::new("erofs", "/c/l1.erofs", ["ro"]));
        assert_eq!(mounts[3], Mount::new("erofs", "/c/l0.erofs", ["ro"]));

        let overlay = &mounts[4];
        assert_eq!(overlay.r#type, "format/mkdir/overlay");
        assert_eq!(overlay.source, "overlay");
        assert_eq!(
            overlay.options,
            vec![
                "X-containerd.mkdir.path={{ mount 0 }}/containers/c1/upper:0755",
                "X-containerd.mkdir.path={{ mount 0 }}/containers/c1/work:0755",
                "workdir={{ mount 0 }}/containers/c1/work",
                "upperdir={{ mount 0 }}/containers/c1/upper",
                "lowerdir={{ mount 1 }}:{{ mount 2 }}:{{ mount 3 }}",
            ]
        );
    }

    #[test]
    fn lower_indices_line_up_with_the_layer_mounts() {
        // Every {{ mount N }} in lowerdir must name an erofs mount, or the
        // overlay would stack the volume or itself.
        for n in 1..6 {
            let (layers, volume) = layout_of(n);
            let refs: Vec<&Path> = layers.iter().map(|p| p.as_path()).collect();
            let mounts = RootfsLayout {
                volume: &volume,
                container_id: "c1",
                layers: &refs,
            }
            .mounts()
            .unwrap();

            let lower = mounts
                .last()
                .unwrap()
                .options
                .iter()
                .find_map(|o| o.strip_prefix("lowerdir="))
                .unwrap();

            for entry in lower.split(':') {
                let idx: usize = entry
                    .trim_start_matches("{{ mount ")
                    .trim_end_matches(" }}")
                    .parse()
                    .unwrap();
                assert_eq!(mounts[idx].r#type, "erofs", "index {idx} for n={n}");
            }
            assert_eq!(lower.split(':').count(), n);
        }
    }

    #[test]
    fn a_single_layer_still_uses_overlay() {
        // Even one layer needs the overlay, because the writable upper has to
        // come from the volume.
        let (layers, volume) = layout_of(1);
        let refs: Vec<&Path> = layers.iter().map(|p| p.as_path()).collect();
        let mounts = RootfsLayout {
            volume: &volume,
            container_id: "c1",
            layers: &refs,
        }
        .mounts()
        .unwrap();

        assert_eq!(mounts.len(), 3);
        assert_eq!(mounts[2].base_type(), "overlay");
    }

    #[test]
    fn containers_sharing_a_volume_do_not_collide() {
        let (layers, volume) = layout_of(2);
        let refs: Vec<&Path> = layers.iter().map(|p| p.as_path()).collect();
        let one = RootfsLayout {
            volume: &volume,
            container_id: "one",
            layers: &refs,
        }
        .mounts()
        .unwrap();
        let two = RootfsLayout {
            volume: &volume,
            container_id: "two",
            layers: &refs,
        }
        .mounts()
        .unwrap();

        assert_eq!(one[0], two[0], "same volume");
        assert_ne!(one.last().unwrap().options, two.last().unwrap().options);
        for opt in &one.last().unwrap().options {
            assert!(opt.contains("/containers/one/") || opt.starts_with("lowerdir="));
        }
    }

    #[test]
    fn rejects_empty_input() {
        let volume = PathBuf::from("/v/volume.ext4");
        assert!(RootfsLayout {
            volume: &volume,
            container_id: "c1",
            layers: &[],
        }
        .mounts()
        .is_err());

        let layer = PathBuf::from("/c/l0.erofs");
        assert!(RootfsLayout {
            volume: &volume,
            container_id: "",
            layers: &[layer.as_path()],
        }
        .mounts()
        .is_err());
    }

    #[test]
    fn splits_transforms_from_the_base_type() {
        let m = Mount::new("format/mkdir/overlay", "overlay", Vec::<String>::new());
        assert_eq!(m.base_type(), "overlay");
        assert_eq!(m.transforms().collect::<Vec<_>>(), vec!["format", "mkdir"]);

        let m = Mount::new("erofs", "/x", ["ro"]);
        assert_eq!(m.base_type(), "erofs");
        assert_eq!(m.transforms().count(), 0);
    }
}
