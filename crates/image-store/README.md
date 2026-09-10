# Image store

`containerd-image-store` pulls OCI images and converts their layers into
directly runnable EROFS images.

```rust,no_run
# async fn run() -> Result<(), Box<dyn std::error::Error>> {
use containerd_image_store::ImageStore;
use containerd_oci_registry::{Client, Reference};
use oci_spec::image::PlatformBuilder;

let store = ImageStore::open("/var/lib/my-runtime").await?;
let client = Client::new()?;

let record = store
    .pull(
        &client,
        &Reference::parse("alpine:3.19")?,
        &PlatformBuilder::default()
            .os(oci_spec::image::Os::Linux)
            .architecture(oci_spec::image::Arch::Amd64)
            .build()?,
    )
    .await?;

for layer in &record.layers {
    println!("{} -> {}", layer.source_diff_id, layer.erofs);
}
# Ok(())
# }
```

## Conversion produces a new image

Converting the layers changes what an image is made of, so the manifest and
config that describe it are rewritten to match. Pulling yields a new manifest,
and the image is identified by *its* digest rather than the registry's:

- layer descriptors become the EROFS blobs, media type
  `application/vnd.erofs.layer.v1`;
- `rootfs.diff_ids` become those same digests, since the diff ID of an
  uncompressed layer is its own digest;
- the platform gains the `erofs` OS feature;
- an annotation records the source manifest.

The originals are kept as metadata. The result is an ordinary OCI image whose
layers happen to be EROFS, not a private on-disk format, so the same bytes
describe what is stored locally and what could be distributed.

## No snapshotter, no chain IDs

Images still have layers and are still stacked with an overlay mount. What goes
away is the snapshotter: an EROFS layer is mountable as it stands, a pure
function of its own tar with no dependency on the layers below it, because
stacking happens at mount time.

That is why there is no snapshotter here and why chain IDs are never computed.
containerd keys snapshots by chain ID only because the `Snapshotter` interface
is defined in terms of parent chains, where each snapshot is built on the one
below. Nothing in this model works that way: a layer is identified by its diff
ID, shared by every image that references it, and stored under the digest of
its own converted bytes.

## The pull pipeline

A layer goes from the network to an EROFS image in one pass:

```text
registry -> [hash compressed] -> gzip/zstd decode -> [hash uncompressed] -> mkfs.erofs
```

The compressed tarball is never written to disk. The EROFS image replaces it,
and nothing here pushes or exports, so keeping it would be pure cost.

Two digests are checked, and they answer different questions. The compressed
one proves the registry served the blob that was asked for; the uncompressed
one proves it decompresses to the layer the image config describes. Neither
implies the other, and a layer failing either check is discarded rather than
stored.

## Layout

```text
<root>/content/sha256/<hex>            manifests, configs, EROFS layers
<root>/images/<manifest-digest>.json   the image record
<root>/refs/<encoded-ref>              tag -> manifest digest
<root>/layers/<source-diff-id>         source diff ID -> EROFS digest
```

`layers/` is a conversion cache, not a fact. `mkfs.erofs` is reproducible for a
given version but not across versions, so the digest actually produced is
recorded in the converted manifest, and the cache only exists to avoid
converting a shared layer twice.

## Garbage collection

`prune` is mark and sweep over the image records. Because a record names every
blob it needs, there is no reference graph to walk and no labels to maintain:

```rust,no_run
# async fn run(store: &containerd_image_store::ImageStore) -> Result<(), containerd_image_store::Error> {
let removed = store.prune().await?;
# Ok(())
# }
```

## Requirements

`mkfs.erofs` from erofs-utils, built with `--tar` support. `ImageStore::open`
fails if it is missing or too old.
