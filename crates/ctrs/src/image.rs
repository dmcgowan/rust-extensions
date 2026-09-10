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

//! Pulling images through containerd, and reading what they say.

use containerd_client::{
    services::v1::{GetImageRequest, ReadContentRequest, TransferRequest},
    types::{
        transfer::{ImageStore, OciRegistry, UnpackConfiguration},
        Platform,
    },
};
use oci_spec::image::{Descriptor, ImageConfiguration, ImageIndex, ImageManifest, MediaType};
use sha2::{Digest, Sha256};

use crate::{
    client::Client,
    error::{Error, Result},
};

/// The media types that name a multi-platform index rather than a manifest.
fn is_index(media_type: &MediaType) -> bool {
    matches!(
        media_type,
        MediaType::ImageIndex | MediaType::Other(_) if matches!(
            media_type,
            MediaType::ImageIndex
        )
    ) || matches!(media_type.to_string().as_str(),
        "application/vnd.oci.image.index.v1+json"
            | "application/vnd.docker.distribution.manifest.list.v2+json")
}

/// Pulls a reference into containerd's image store, unpacking it for the
/// snapshotter so a rootfs can be prepared from it.
///
/// Uses the Transfer service, which is where containerd 2.x put pulling. The
/// alternative -- driving the resolver, content store and differ by hand --
/// would reimplement a service that already exists.
pub async fn pull(client: &Client, reference: &str, snapshotter: &str) -> Result<()> {
    let source = client.any_message(
        "containerd.types.transfer.OCIRegistry",
        OciRegistry {
            reference: reference.to_string(),
            resolver: None,
        },
    );

    let platform = host_platform();
    let destination = client.any_message(
        "containerd.types.transfer.ImageStore",
        ImageStore {
            name: reference.to_string(),
            platforms: vec![platform.clone()],
            // Unpacking is the point: without it the layers are in the content
            // store but there is no snapshot to prepare a rootfs from, and the
            // failure surfaces much later as an empty rootfs.
            unpacks: vec![UnpackConfiguration {
                platform: Some(platform),
                snapshotter: snapshotter.to_string(),
            }],
            ..Default::default()
        },
    );

    let response = client
        .transfer()
        .transfer(TransferRequest {
            source: Some(source),
            destination: Some(destination),
            options: None,
        })
        .await?;

    // Transfer is unary: it returns when the pull and unpack are done, or with
    // the reason they are not. Progress reporting goes through the streaming
    // service, which this does not use.
    let _ = response;
    Ok(())
}

/// The image record containerd holds for a reference.
pub async fn resolve(client: &Client, reference: &str) -> Result<Descriptor> {
    let response = client
        .images()
        .get(GetImageRequest {
            name: reference.to_string(),
        })
        .await
        .map_err(|status| match status.code() {
            containerd_client::tonic::Code::NotFound => Error::not_found("image", reference),
            _ => Error::from(status),
        })?
        .into_inner();

    let image = response
        .image
        .ok_or_else(|| Error::not_found("image", reference))?;
    let target = image
        .target
        .ok_or_else(|| Error::invalid(format!("image {reference} has no target descriptor")))?;

    to_oci_descriptor(&target)
}

/// Reads a blob out of containerd's content store.
pub async fn read_blob(client: &Client, digest: &str) -> Result<Vec<u8>> {
    let mut stream = client
        .content()
        .read(ReadContentRequest {
            digest: digest.to_string(),
            offset: 0,
            size: 0,
        })
        .await
        .map_err(|status| match status.code() {
            containerd_client::tonic::Code::NotFound => Error::not_found("blob", digest),
            _ => Error::from(status),
        })?;

    let mut blob = Vec::new();
    while let Some(chunk) = stream.get_mut().message().await? {
        blob.extend_from_slice(&chunk.data);
    }
    Ok(blob)
}

/// Follows an image's target to the config for this host's platform.
///
/// Returns the config and the manifest it came from, because the caller needs
/// both: the config for the process to run, the manifest to name the image in
/// the container record.
pub async fn platform_config(
    client: &Client,
    target: &Descriptor,
) -> Result<(ImageConfiguration, Descriptor)> {
    let manifest_descriptor = if is_index(target.media_type()) {
        let index: ImageIndex = serde_json::from_slice(&read_blob(client, target.digest().as_ref()).await?)?;
        select_platform(&index)?
    } else {
        target.clone()
    };

    let manifest: ImageManifest =
        serde_json::from_slice(&read_blob(client, manifest_descriptor.digest().as_ref()).await?)?;
    let config: ImageConfiguration =
        serde_json::from_slice(&read_blob(client, manifest.config().digest().as_ref()).await?)?;

    Ok((config, manifest_descriptor))
}

/// Picks the entry matching this host from a multi-platform index.
fn select_platform(index: &ImageIndex) -> Result<Descriptor> {
    let (os, arch) = (host_os(), host_arch());

    for descriptor in index.manifests() {
        let Some(platform) = descriptor.platform() else {
            continue;
        };
        if platform.os().to_string() != os {
            continue;
        }
        if platform.architecture().to_string() != arch {
            continue;
        }
        // Attestation manifests sit in the same index and match on platform,
        // so running one would produce a container with no rootfs.
        if descriptor
            .annotations()
            .as_ref()
            .and_then(|a| a.get("vnd.docker.reference.type"))
            .is_some()
        {
            continue;
        }
        return Ok(descriptor.clone());
    }

    Err(Error::invalid(format!(
        "image has no manifest for {os}/{arch}"
    )))
}

/// The chain ID identifying the topmost layer of an unpacked image.
///
/// This is the snapshot key containerd's unpacker used, and therefore the
/// parent to prepare a container's rootfs from.
///
/// `chain[0] = diff[0]`, `chain[i] = sha256(chain[i-1] + " " + diff[i])`.
pub fn chain_id(diff_ids: &[String]) -> Option<String> {
    let (first, rest) = diff_ids.split_first()?;
    let mut chain = first.clone();
    for diff in rest {
        let mut hasher = Sha256::new();
        hasher.update(chain.as_bytes());
        hasher.update(b" ");
        hasher.update(diff.as_bytes());
        chain = format!("sha256:{}", hex(&hasher.finalize()));
    }
    Some(chain)
}

/// Lowercase hex, which is the only form a digest takes.
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// Converts containerd's descriptor to the OCI one.
fn to_oci_descriptor(descriptor: &containerd_client::types::Descriptor) -> Result<Descriptor> {
    // Going through JSON keeps this honest about the field names rather than
    // mapping an enum by hand and silently losing a media type.
    let value = serde_json::json!({
        "mediaType": descriptor.media_type,
        "digest": descriptor.digest,
        "size": descriptor.size,
    });
    Ok(serde_json::from_value(value)?)
}

pub fn host_platform() -> Platform {
    Platform {
        os: host_os(),
        architecture: host_arch(),
        variant: host_variant(),
        ..Default::default()
    }
}

fn host_os() -> String {
    std::env::consts::OS.to_string()
}

/// Rust and OCI disagree on two names.
fn host_arch() -> String {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    }
    .to_string()
}

fn host_variant() -> String {
    match std::env::consts::ARCH {
        "aarch64" => "v8".to_string(),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chain_id_of_one_layer_is_its_diff_id() {
        let diff = "sha256:aaaa".to_string();
        assert_eq!(chain_id(std::slice::from_ref(&diff)), Some(diff));
    }

    #[test]
    fn chain_id_folds_left() {
        // Verified against the definition in the OCI image spec: each step
        // hashes the previous chain id, a space, and the next diff id.
        let ids = vec!["sha256:a".to_string(), "sha256:b".to_string()];
        let expected = {
            let mut hasher = Sha256::new();
            hasher.update(b"sha256:a sha256:b");
            format!("sha256:{}", hex(&hasher.finalize()))
        };
        assert_eq!(chain_id(&ids), Some(expected));
    }

    #[test]
    fn chain_id_of_three_layers_is_not_a_hash_of_all_three() {
        // A left fold, not a single digest over the concatenation. Getting
        // this wrong produces a key that simply does not exist, which reads
        // as "the image was never unpacked".
        let ids = vec![
            "sha256:a".to_string(),
            "sha256:b".to_string(),
            "sha256:c".to_string(),
        ];
        let two = chain_id(&ids[..2]).unwrap();
        let expected = {
            let mut hasher = Sha256::new();
            hasher.update(two.as_bytes());
            hasher.update(b" ");
            hasher.update(b"sha256:c");
            format!("sha256:{}", hex(&hasher.finalize()))
        };
        assert_eq!(chain_id(&ids), Some(expected));
    }

    #[test]
    fn an_image_with_no_layers_has_no_chain_id() {
        assert_eq!(chain_id(&[]), None);
    }

    #[test]
    fn rust_arch_names_are_translated_to_oci_ones() {
        // "x86_64" is not a value any registry uses.
        let arch = host_arch();
        assert!(
            !arch.contains('_'),
            "{arch} does not look like an OCI architecture"
        );
    }

    #[test]
    fn indexes_are_recognised_by_media_type() {
        assert!(is_index(&MediaType::ImageIndex));
        assert!(is_index(&MediaType::Other(
            "application/vnd.docker.distribution.manifest.list.v2+json".into()
        )));
        assert!(!is_index(&MediaType::ImageManifest));
        assert!(!is_index(&MediaType::ImageConfig));
    }
}
