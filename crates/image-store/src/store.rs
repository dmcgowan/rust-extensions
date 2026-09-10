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

//! The image store: records, tags, and the pull pipeline.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

use containerd_content_store::{ContentStore, Digest};
use containerd_erofs::{layer_uuid, Erofs, MkfsOptions};
use containerd_oci_registry::{Client, Reference};
use oci_spec::image::{ImageConfiguration, ImageIndex, ImageManifest, Platform};

use crate::{
    convert::{decompress, Compression, DigestingReader},
    error::{Error, Result},
    manifest,
    record::{ImageRecord, Layer, Source},
};

/// Stores images and the layers they are made of.
pub struct ImageStore {
    root: PathBuf,
    content: ContentStore,
    erofs: Erofs,
}

impl ImageStore {
    /// Opens the store, creating its directories.
    pub async fn open(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        let content = ContentStore::open(root.join("content")).await?;
        for dir in ["images", "refs", "layers", "tmp"] {
            tokio::fs::create_dir_all(root.join(dir))
                .await
                .map_err(|e| Error::io(root.join(dir), e))?;
        }

        let erofs = Erofs::new()?;
        if !erofs.supports_tar() {
            return Err(Error::Erofs(containerd_erofs::Error::Unavailable {
                tool: "mkfs.erofs",
                reason: "does not support --tar, which is required to convert layers".into(),
            }));
        }

        Ok(ImageStore {
            root,
            content,
            erofs,
        })
    }

    pub fn content(&self) -> &ContentStore {
        &self.content
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Pulls a reference for a platform, converting its layers to EROFS.
    pub async fn pull(
        &self,
        client: &Client,
        reference: &Reference,
        platform: &Platform,
    ) -> Result<ImageRecord> {
        let (descriptor, body) = client.resolve(reference).await?;
        let media_type = descriptor.media_type().to_string();

        // A reference may resolve to an index covering several platforms, in
        // which case one manifest has to be chosen before anything else.
        let (manifest_digest, manifest_bytes) = if is_index(&media_type) {
            let index: ImageIndex = serde_json::from_slice(&body)?;
            let chosen = select_platform(&index, platform)?;
            let digest = Digest::parse(chosen.digest().to_string().as_str())?;
            let bytes = client.fetch_manifest(reference, &digest).await?;
            (digest, bytes)
        } else {
            (Digest::of(&body), body)
        };

        let manifest: ImageManifest = serde_json::from_slice(&manifest_bytes)?;

        let config_digest = Digest::parse(manifest.config().digest().to_string().as_str())?;
        let config_bytes = client.fetch_blob_all(reference, &config_digest).await?;
        let config: ImageConfiguration = serde_json::from_slice(&config_bytes)?;

        let diff_ids = config.rootfs().diff_ids();
        if diff_ids.len() != manifest.layers().len() {
            return Err(Error::Malformed(format!(
                "manifest lists {} layers but the config lists {} diff ids",
                manifest.layers().len(),
                diff_ids.len()
            )));
        }

        let mut layers = Vec::with_capacity(diff_ids.len());
        for (descriptor, diff_id) in manifest.layers().iter().zip(diff_ids) {
            let source_digest = Digest::parse(descriptor.digest().to_string().as_str())?;
            let source_diff_id = Digest::parse(diff_id)?;
            let media_type = descriptor.media_type().to_string();

            let erofs = self
                .layer(
                    client,
                    reference,
                    &source_digest,
                    &source_diff_id,
                    &media_type,
                )
                .await?;

            layers.push(Layer {
                size: self.content.size(&erofs).await?,
                erofs,
                source_digest,
                source_diff_id,
            });
        }

        // Converting the layers changes what the image is made of, so the
        // manifest and config that describe it are rewritten to match. The
        // result is a complete OCI image whose layers happen to be EROFS,
        // which is what makes local storage and distribution the same thing.
        let converted_config = manifest::convert_config(&config, &layers)?;
        let converted_config_bytes = serde_json::to_vec(&converted_config)?;
        let converted_config_digest = self.content.write(&converted_config_bytes).await?;

        let converted_manifest = manifest::convert_manifest(
            &converted_config_digest,
            converted_config_bytes.len() as u64,
            &layers,
            &manifest_digest,
        )?;
        let converted_manifest_bytes = serde_json::to_vec(&converted_manifest)?;

        // Everything is stored only once every layer is in place, so an
        // interrupted pull leaves no record claiming layers that are absent.
        let converted_manifest_digest = self.content.write(&converted_manifest_bytes).await?;

        // The originals are kept as metadata, so a converted image can be
        // traced back to what the registry served.
        self.content.write(&manifest_bytes).await?;
        self.content.write(&config_bytes).await?;

        let record = ImageRecord {
            id: converted_manifest_digest.clone(),
            reference: reference.to_string(),
            manifest: converted_manifest_digest,
            config: converted_config_digest,
            source: Source {
                manifest: manifest_digest,
                config: config_digest,
            },
            os: config.os().to_string(),
            architecture: config.architecture().to_string(),
            variant: config.variant().clone(),
            layers,
        };

        self.put_record(&record).await?;
        self.tag(&reference.to_string(), &record.id).await?;
        Ok(record)
    }

    /// Fetches one layer and converts it, or reuses an existing conversion.
    ///
    /// The blob is streamed from the registry, decompressed, and piped into
    /// `mkfs.erofs` in a single pass. The compressed tarball is never written
    /// to disk: the EROFS image replaces it, and nothing here pushes or
    /// exports, so keeping it would be pure cost.
    async fn layer(
        &self,
        client: &Client,
        reference: &Reference,
        blob_digest: &Digest,
        diff_id: &Digest,
        media_type: &str,
    ) -> Result<Digest> {
        if let Some(existing) = self.cached_layer(diff_id).await?
            && self.content.exists(&existing).await
        {
            log::debug!("reusing converted layer for {diff_id}");
            return Ok(existing);
        }

        let compression = Compression::from_media_type(media_type)?;

        // Two digests are checked, and they answer different questions: the
        // compressed one proves the registry served the blob that was asked
        // for, and the uncompressed one proves it decompresses to the layer
        // the config describes. Neither implies the other, and a layer that
        // fails either check must not be stored.
        let blob = client.fetch_blob(reference, blob_digest).await?;
        let (blob, compressed_digest) = DigestingReader::new(blob);
        let decompressed = decompress(blob, compression);
        let (tar, uncompressed_digest) = DigestingReader::new(decompressed);

        // Convert into a scratch file first. Its digest cannot be known until
        // mkfs.erofs has finished, and the content store names a blob by that
        // digest, so it cannot be written in place.
        let scratch = self.root.join("tmp").join(format!(
            "convert-{}-{}.erofs",
            std::process::id(),
            diff_id.hex().get(..16).unwrap_or_default()
        ));

        let result = self
            .erofs
            .tar_to_erofs(
                tar,
                &scratch,
                // Deriving the UUID from the source digest is what makes
                // conversion reproducible, and so what lets the result be
                // addressed by the digest of its own bytes. Matches
                // containerd's differ, so the images agree.
                &MkfsOptions::new().uuid(layer_uuid(&blob_digest.to_string())),
            )
            .await;

        if let Err(e) = result {
            let _ = tokio::fs::remove_file(&scratch).await;
            return Err(e.into());
        }

        let checks = [
            ("compressed layer", compressed_digest.digest(), blob_digest),
            ("uncompressed layer", uncompressed_digest.digest(), diff_id),
        ];
        for (what, actual, expected) in checks {
            if actual != *expected {
                let _ = tokio::fs::remove_file(&scratch).await;
                return Err(Error::DigestMismatch {
                    what,
                    expected: expected.clone(),
                    actual,
                });
            }
        }

        let erofs = self.content.adopt(&scratch).await?;
        self.cache_layer(diff_id, &erofs).await?;
        Ok(erofs)
    }

    /// Looks up a previous conversion of a layer.
    async fn cached_layer(&self, diff_id: &Digest) -> Result<Option<Digest>> {
        let path = self.layer_cache_path(diff_id);
        match tokio::fs::read_to_string(&path).await {
            Ok(s) => Ok(Digest::parse(s.trim()).ok()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::io(path, e)),
        }
    }

    /// Remembers that a layer converted to a particular EROFS image.
    ///
    /// A cache rather than a fact: `mkfs.erofs` is reproducible for a given
    /// version, but a different version may produce different bytes, so the
    /// mapping cannot be recomputed and has to be recorded.
    async fn cache_layer(&self, diff_id: &Digest, erofs: &Digest) -> Result<()> {
        let path = self.layer_cache_path(diff_id);
        write_atomic(&path, erofs.to_string().as_bytes()).await
    }

    fn layer_cache_path(&self, diff_id: &Digest) -> PathBuf {
        self.root.join("layers").join(diff_id.hex())
    }

    fn record_path(&self, id: &Digest) -> PathBuf {
        self.root.join("images").join(format!("{}.json", id.hex()))
    }

    fn ref_path(&self, reference: &str) -> PathBuf {
        self.root.join("refs").join(encode_ref(reference))
    }

    async fn put_record(&self, record: &ImageRecord) -> Result<()> {
        let path = self.record_path(&record.id);
        write_atomic(&path, &serde_json::to_vec_pretty(record)?).await
    }

    /// Reads a record by image id.
    pub async fn record(&self, id: &Digest) -> Result<Option<ImageRecord>> {
        let path = self.record_path(id);
        match tokio::fs::read(&path).await {
            Ok(data) => Ok(Some(serde_json::from_slice(&data)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::io(path, e)),
        }
    }

    /// Points a reference at an image.
    pub async fn tag(&self, reference: &str, id: &Digest) -> Result<()> {
        write_atomic(&self.ref_path(reference), id.to_string().as_bytes()).await
    }

    /// Resolves a reference to an image id.
    pub async fn resolve(&self, reference: &str) -> Result<Option<Digest>> {
        let path = self.ref_path(reference);
        match tokio::fs::read_to_string(&path).await {
            Ok(s) => Ok(Digest::parse(s.trim()).ok()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::io(path, e)),
        }
    }

    /// Every stored image.
    pub async fn list(&self) -> Result<Vec<ImageRecord>> {
        let dir = self.root.join("images");
        let mut entries = tokio::fs::read_dir(&dir)
            .await
            .map_err(|e| Error::io(&dir, e))?;
        let mut records = Vec::new();
        while let Some(entry) = entries.next_entry().await.map_err(|e| Error::io(&dir, e))? {
            if let Ok(data) = tokio::fs::read(entry.path()).await
                && let Ok(record) = serde_json::from_slice(&data)
            {
                records.push(record);
            }
        }
        Ok(records)
    }

    /// Deletes every blob no stored image refers to.
    ///
    /// Mark and sweep over the records. Because a record names its own blobs,
    /// there is no reference graph to walk and no labels to maintain.
    pub async fn prune(&self) -> Result<usize> {
        let mut live: HashSet<Digest> = HashSet::new();
        for record in self.list().await? {
            live.extend(record.live_blobs().cloned());
        }
        Ok(self.content.sweep(&live).await?)
    }
}

fn is_index(media_type: &str) -> bool {
    media_type.contains("image.index") || media_type.contains("manifest.list")
}

/// Picks the manifest matching a platform.
fn select_platform<'a>(
    index: &'a ImageIndex,
    wanted: &Platform,
) -> Result<&'a oci_spec::image::Descriptor> {
    index
        .manifests()
        .iter()
        .find(|m| match m.platform() {
            Some(p) => {
                p.os() == wanted.os()
                    && p.architecture() == wanted.architecture()
                    // An index entry without a variant matches any variant
                    // request; only disagree when both name one.
                    && match (p.variant(), wanted.variant()) {
                        (Some(a), Some(b)) => a == b,
                        _ => true,
                    }
            }
            None => false,
        })
        .ok_or_else(|| {
            Error::Registry(containerd_oci_registry::Error::PlatformNotFound(format!(
                "{}/{}",
                wanted.os(),
                wanted.architecture()
            )))
        })
}

/// Makes a reference safe to use as a filename.
fn encode_ref(reference: &str) -> String {
    reference
        .chars()
        .map(|c| match c {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '.' | '-' | '_' => c,
            _ => '_',
        })
        .collect::<String>()
        + "-"
        + Digest::of(reference.as_bytes())
            .hex()
            .get(..16)
            .unwrap_or("")
}

async fn write_atomic(path: &Path, data: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    tokio::fs::write(&tmp, data)
        .await
        .map_err(|e| Error::io(&tmp, e))?;
    tokio::fs::rename(&tmp, path)
        .await
        .map_err(|e| Error::io(path, e))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognises_index_media_types() {
        assert!(is_index("application/vnd.oci.image.index.v1+json"));
        assert!(is_index(
            "application/vnd.docker.distribution.manifest.list.v2+json"
        ));
        assert!(!is_index("application/vnd.oci.image.manifest.v1+json"));
        assert!(!is_index(
            "application/vnd.docker.distribution.manifest.v2+json"
        ));
    }

    #[test]
    fn encoded_refs_are_filenames_and_stay_distinct() {
        let a = encode_ref("docker.io/library/alpine:latest");
        let b = encode_ref("docker.io/library/alpine:3.19");
        assert_ne!(a, b);
        assert!(!a.contains('/'));
        assert!(!a.contains(':'));
        // The suffix keeps two references that flatten to the same characters
        // apart.
        assert_ne!(encode_ref("a/b"), encode_ref("a_b"));
    }
}
