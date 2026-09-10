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

//! Rewriting an image around its converted layers.
//!
//! Converting a layer changes what the image is made of, so the manifest and
//! config that describe it have to be rewritten too. The result is a complete
//! OCI image whose layers happen to be EROFS: the same bytes describe what is
//! stored locally and what could be distributed, which is what removes the
//! distinction between the two.

use std::collections::HashMap;

use containerd_content_store::Digest;
use oci_spec::image::{
    Descriptor, DescriptorBuilder, ImageConfiguration, ImageManifest, ImageManifestBuilder,
    MediaType,
};

use crate::{
    error::{Error, Result},
    record::{Layer, ANNOTATION_SOURCE_MANIFEST, MEDIA_TYPE_EROFS_LAYER, OS_FEATURE_EROFS},
};

/// Rewrites an image config to describe its converted layers.
///
/// Two changes. The diff IDs become the EROFS blob digests, because for an
/// uncompressed layer the diff ID *is* the blob's digest and these layers are
/// stored uncompressed. And the platform gains the `erofs` OS feature, so a
/// consumer can tell what the layers are without inspecting them.
pub fn convert_config(source: &ImageConfiguration, layers: &[Layer]) -> Result<ImageConfiguration> {
    let mut config = source.clone();

    let mut rootfs = config.rootfs().clone();
    if rootfs.diff_ids().len() != layers.len() {
        return Err(Error::Malformed(format!(
            "config lists {} diff ids but {} layers were converted",
            rootfs.diff_ids().len(),
            layers.len()
        )));
    }
    rootfs.set_diff_ids(layers.iter().map(|l| l.erofs.to_string()).collect());
    config.set_rootfs(rootfs);

    let mut features = config.os_features().clone().unwrap_or_default();
    if !features.iter().any(|f| f == OS_FEATURE_EROFS) {
        features.push(OS_FEATURE_EROFS.to_string());
    }
    config.set_os_features(Some(features));

    Ok(config)
}

/// Builds the manifest for a converted image.
///
/// The source manifest's digest is recorded as an annotation so the result can
/// be traced back to what was pulled.
pub fn convert_manifest(
    config: &Digest,
    config_size: u64,
    layers: &[Layer],
    source_manifest: &Digest,
) -> Result<ImageManifest> {
    let config_descriptor = descriptor(MediaType::ImageConfig, config, config_size)?;

    let layer_descriptors = layers
        .iter()
        .map(|l| {
            descriptor(
                MediaType::Other(MEDIA_TYPE_EROFS_LAYER.to_string()),
                &l.erofs,
                l.size,
            )
        })
        .collect::<Result<Vec<_>>>()?;

    let annotations = HashMap::from([(
        ANNOTATION_SOURCE_MANIFEST.to_string(),
        source_manifest.to_string(),
    )]);

    ImageManifestBuilder::default()
        .schema_version(2u32)
        .media_type(MediaType::ImageManifest)
        .config(config_descriptor)
        .layers(layer_descriptors)
        .annotations(annotations)
        .build()
        .map_err(|e| Error::Malformed(format!("building converted manifest: {e}")))
}

fn descriptor(media_type: MediaType, digest: &Digest, size: u64) -> Result<Descriptor> {
    DescriptorBuilder::default()
        .media_type(media_type)
        .digest(
            oci_spec::image::Digest::try_from(digest.to_string())
                .map_err(|e| Error::Malformed(format!("digest {digest} rejected: {e}")))?,
        )
        .size(size)
        .build()
        .map_err(|e| Error::Malformed(format!("building descriptor: {e}")))
}

#[cfg(test)]
mod tests {
    use oci_spec::image::{ImageConfigurationBuilder, RootFsBuilder};

    use super::*;

    fn digest(seed: &str) -> Digest {
        Digest::of(seed.as_bytes())
    }

    fn layers() -> Vec<Layer> {
        vec![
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
        ]
    }

    fn source_config() -> ImageConfiguration {
        ImageConfigurationBuilder::default()
            .architecture(oci_spec::image::Arch::Amd64)
            .os(oci_spec::image::Os::Linux)
            .rootfs(
                RootFsBuilder::default()
                    .typ("layers".to_string())
                    .diff_ids(vec![
                        digest("diff0").to_string(),
                        digest("diff1").to_string(),
                    ])
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap()
    }

    #[test]
    fn diff_ids_become_the_erofs_digests() {
        // For an uncompressed layer the diff ID is the blob's own digest, and
        // these are stored uncompressed. Leaving the source diff IDs in place
        // would describe an image whose config and layers disagree.
        let converted = convert_config(&source_config(), &layers()).unwrap();
        assert_eq!(
            converted.rootfs().diff_ids(),
            &vec![digest("erofs0").to_string(), digest("erofs1").to_string()]
        );
    }

    #[test]
    fn the_platform_declares_erofs() {
        let converted = convert_config(&source_config(), &layers()).unwrap();
        assert!(converted
            .os_features()
            .as_ref()
            .unwrap()
            .contains(&OS_FEATURE_EROFS.to_string()));
    }

    #[test]
    fn converting_twice_does_not_duplicate_the_feature() {
        let once = convert_config(&source_config(), &layers()).unwrap();
        let twice = convert_config(&once, &layers()).unwrap();
        assert_eq!(
            twice
                .os_features()
                .as_ref()
                .unwrap()
                .iter()
                .filter(|f| *f == OS_FEATURE_EROFS)
                .count(),
            1
        );
    }

    #[test]
    fn the_rest_of_the_config_is_preserved() {
        // The config carries the process the image runs; losing it would make
        // the converted image unrunnable.
        let mut source = source_config();
        source.set_config(Some(
            oci_spec::image::ConfigBuilder::default()
                .entrypoint(vec!["/bin/app".to_string()])
                .env(vec!["KEY=value".to_string()])
                .build()
                .unwrap(),
        ));

        let converted = convert_config(&source, &layers()).unwrap();
        let inner = converted.config().as_ref().unwrap();
        assert_eq!(
            inner.entrypoint().as_ref().unwrap(),
            &vec!["/bin/app".to_string()]
        );
        assert_eq!(converted.os(), source.os());
        assert_eq!(converted.architecture(), source.architecture());
    }

    #[test]
    fn a_layer_count_mismatch_is_rejected() {
        assert!(convert_config(&source_config(), &layers()[..1]).is_err());
    }

    #[test]
    fn the_manifest_references_the_erofs_layers() {
        let layers = layers();
        let manifest =
            convert_manifest(&digest("config"), 512, &layers, &digest("source")).unwrap();

        assert_eq!(manifest.layers().len(), 2);
        for (descriptor, layer) in manifest.layers().iter().zip(&layers) {
            assert_eq!(
                descriptor.media_type(),
                &MediaType::Other(MEDIA_TYPE_EROFS_LAYER.to_string())
            );
            assert_eq!(descriptor.digest().to_string(), layer.erofs.to_string());
            assert_eq!(descriptor.size(), layer.size);
        }

        assert_eq!(
            manifest.config().digest().to_string(),
            digest("config").to_string()
        );
        assert_eq!(manifest.config().size(), 512);
    }

    #[test]
    fn the_manifest_records_where_it_came_from() {
        let manifest =
            convert_manifest(&digest("config"), 512, &layers(), &digest("source")).unwrap();
        assert_eq!(
            manifest
                .annotations()
                .as_ref()
                .unwrap()
                .get(ANNOTATION_SOURCE_MANIFEST),
            Some(&digest("source").to_string())
        );
    }

    #[test]
    fn the_manifest_is_a_valid_oci_manifest() {
        let manifest =
            convert_manifest(&digest("config"), 512, &layers(), &digest("source")).unwrap();
        let json = serde_json::to_string(&manifest).unwrap();

        // Round trips through the spec types, so a consumer that knows only
        // OCI can read it.
        let parsed: ImageManifest = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, manifest);

        let raw: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(raw["schemaVersion"], 2);
        assert_eq!(
            raw["mediaType"],
            "application/vnd.oci.image.manifest.v1+json"
        );
        assert_eq!(raw["layers"][0]["mediaType"], MEDIA_TYPE_EROFS_LAYER);
    }
}
