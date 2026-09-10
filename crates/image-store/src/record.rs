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

//! What is remembered about a pulled image.

use containerd_content_store::Digest;
use serde::{Deserialize, Serialize};

/// The media type of a converted layer.
pub const MEDIA_TYPE_EROFS_LAYER: &str = "application/vnd.erofs.layer.v1";

/// The OS feature a converted image declares.
pub const OS_FEATURE_EROFS: &str = "erofs";

/// Annotation on a converted manifest naming the manifest it came from.
///
/// Not part of the image spec. It exists so a converted image can be traced
/// back to what was pulled.
pub const ANNOTATION_SOURCE_MANIFEST: &str = "io.containerd.image.source-manifest";

/// A layer of a converted image.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Layer {
    /// The EROFS blob.
    ///
    /// This is what the converted manifest references, what the converted
    /// config lists as a diff ID, and what a container mounts.
    pub erofs: Digest,
    pub size: u64,

    /// The layer blob as served by the registry. Provenance only: the blob
    /// itself is never stored, since the EROFS image replaces it.
    pub source_digest: Digest,

    /// The diff ID of the source layer, from the source config.
    ///
    /// Keys the conversion cache, so a layer shared between images is
    /// converted once regardless of which image pulls it first.
    pub source_diff_id: Digest,
}

/// The image as the registry served it, kept for provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    pub manifest: Digest,
    pub config: Digest,
}

/// A pulled and converted image.
///
/// The image's identity is the digest of the *converted* manifest, not the one
/// the registry served. Converting rewrites the manifest to reference EROFS
/// layers and the config to match, which makes the stored image a complete and
/// self-consistent OCI image rather than a private format: the same bytes
/// describe what is stored locally and what could be distributed.
///
/// This record is metadata around that manifest. It names every blob the image
/// needs, which is what makes garbage collection a sweep over the union of
/// records rather than a graph walk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageRecord {
    /// The converted manifest's digest.
    pub id: Digest,
    /// The reference this was pulled from, for display.
    pub reference: String,

    /// The generated manifest, describing the EROFS layers.
    pub manifest: Digest,
    /// The generated config, whose diff IDs are the EROFS layers.
    pub config: Digest,

    /// What the registry served. Retained as metadata.
    pub source: Source,

    pub os: String,
    pub architecture: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,

    /// Layers bottom-most first, in OCI order.
    ///
    /// A convenience mirror of the converted manifest, so mounting an image
    /// does not require parsing it.
    pub layers: Vec<Layer>,
}

impl ImageRecord {
    /// Every blob this image needs to stay in the content store.
    ///
    /// Includes the source manifest and config, which are kept as metadata.
    /// Layer `source_digest` values are absent: those blobs were streamed
    /// through conversion and never stored.
    pub fn live_blobs(&self) -> impl Iterator<Item = &Digest> {
        [
            &self.manifest,
            &self.config,
            &self.source.manifest,
            &self.source.config,
        ]
        .into_iter()
        .chain(self.layers.iter().map(|l| &l.erofs))
    }

    /// The EROFS layers a container mounts, bottom-most first.
    pub fn erofs_layers(&self) -> impl Iterator<Item = &Digest> {
        self.layers.iter().map(|l| &l.erofs)
    }

    /// The platform, as `os/arch[/variant]`.
    pub fn platform(&self) -> String {
        match &self.variant {
            Some(v) => format!("{}/{}/{}", self.os, self.architecture, v),
            None => format!("{}/{}", self.os, self.architecture),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(seed: &str) -> Digest {
        Digest::of(seed.as_bytes())
    }

    fn record() -> ImageRecord {
        ImageRecord {
            id: digest("converted-manifest"),
            reference: "docker.io/library/alpine:latest".into(),
            manifest: digest("converted-manifest"),
            config: digest("converted-config"),
            source: Source {
                manifest: digest("source-manifest"),
                config: digest("source-config"),
            },
            os: "linux".into(),
            architecture: "amd64".into(),
            variant: None,
            layers: vec![
                Layer {
                    erofs: digest("erofs0"),
                    size: 4096,
                    source_digest: digest("blob0"),
                    source_diff_id: digest("diff0"),
                },
                Layer {
                    erofs: digest("erofs1"),
                    size: 8192,
                    source_digest: digest("blob1"),
                    source_diff_id: digest("diff1"),
                },
            ],
        }
    }

    #[test]
    fn the_image_is_identified_by_its_converted_manifest() {
        let r = record();
        assert_eq!(r.id, r.manifest);
        assert_ne!(r.id, r.source.manifest);
    }

    #[test]
    fn live_blobs_covers_what_is_stored() {
        let r = record();
        let live: Vec<_> = r.live_blobs().cloned().collect();
        assert_eq!(
            live,
            vec![
                digest("converted-manifest"),
                digest("converted-config"),
                digest("source-manifest"),
                digest("source-config"),
                digest("erofs0"),
                digest("erofs1"),
            ]
        );
    }

    #[test]
    fn live_blobs_excludes_the_registry_layer_blobs() {
        // Compressed layers are streamed through conversion and never stored,
        // so naming them live would keep alive something that is not there.
        let r = record();
        let live: Vec<_> = r.live_blobs().cloned().collect();
        assert!(!live.contains(&digest("blob0")));
        assert!(!live.contains(&digest("blob1")));
    }

    #[test]
    fn erofs_layers_stay_in_oci_order() {
        let r = record();
        assert_eq!(
            r.erofs_layers().cloned().collect::<Vec<_>>(),
            vec![digest("erofs0"), digest("erofs1")]
        );
    }

    #[test]
    fn round_trips_through_json() {
        let r = record();
        let json = serde_json::to_string(&r).unwrap();
        assert_eq!(serde_json::from_str::<ImageRecord>(&json).unwrap(), r);
    }

    #[test]
    fn formats_a_platform() {
        let mut r = record();
        assert_eq!(r.platform(), "linux/amd64");
        r.architecture = "arm".into();
        r.variant = Some("v7".into());
        assert_eq!(r.platform(), "linux/arm/v7");
    }
}
