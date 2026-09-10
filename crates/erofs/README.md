# EROFS layers and ext4 volumes

`containerd-erofs` builds the two filesystem images a container runtime needs:
read-only EROFS layers from OCI layer tarballs, and sparse ext4 volumes for
writable state.

Both are built unprivileged. `mkfs.erofs --tar` reads a tarball in userspace,
and `mkfs.ext4` writes to a regular file. Privilege is only needed to *mount*
the results, which for a runtime that delegates mounts to its shim never
happens on the host at all.

## Why EROFS layers need no snapshotter

An EROFS image built from a layer tarball is directly runnable. It is a pure
function of that tarball, with no dependency on the layers below it, because
stacking happens at mount time.

That is what makes a snapshotter unnecessary: there is nothing to prepare, no
parent to commit against, and no chain ID to compute. A layer can be addressed
by its own digest and shared by every image that references it.

## Reproducibility

By default the same tarball produces different bytes on every run, for two
independent reasons: `mkfs.erofs` generates a random superblock UUID, and it
stamps the superblock with the current build time. Both have to be pinned
before a converted layer can be addressed by the digest of its own bytes.

[`layer_uuid`] derives the UUID from the source digest, matching containerd's
EROFS differ. The build time defaults to [`DEFAULT_BUILD_TIME`], applied as the
build time only, so the modification times the layer carries are preserved.

The second of these is easy to miss: two conversions in the same second agree
whether or not the timestamp is pinned, so a test that converts twice in quick
succession passes either way.

```rust,no_run
# async fn run() -> Result<(), containerd_erofs::Error> {
use containerd_erofs::{layer_uuid, Erofs, MkfsOptions};

let erofs = Erofs::new()?;
let tar = tokio::fs::File::open("layer.tar").await?;

erofs
    .tar_to_erofs(
        tar,
        "layer.erofs".as_ref(),
        &MkfsOptions::new().uuid(layer_uuid("sha256:0123abcd")),
    )
    .await?;
# Ok(())
# }
```

The tarball is streamed, never staged on disk, so a layer can go straight from
a registry through decompression into `mkfs.erofs` in one pass. Decompressing
the blob and verifying its digest are the caller's responsibility.

## Volumes

A volume is a sparse ext4 file holding a container's writable layer and any
data volumes shared within a sandbox. Sparseness makes the nominal size nearly
free:

| nominal | actual |
|---|---|
| 1 GiB | 864 KiB |
| 10 GiB | 4.3 MiB |
| 100 GiB | 5.2 MiB |

```rust,no_run
# async fn run() -> Result<(), containerd_erofs::Error> {
use containerd_erofs::{create_volume, VolumeOptions};

create_volume(
    "volume.ext4".as_ref(),
    &VolumeOptions::new(16 * 1024 * 1024 * 1024),
)
.await?;
# Ok(())
# }
```

Creating a volume over an existing path fails rather than reformatting, since
that would discard a workload's state.

By default a few of the newest ext4 features are disabled. The host's `mke2fs`
chooses the feature set, but the kernel that has to mount the volume is the
guest's, and nothing in a recent default set is needed for a writable layer.
See `DEFAULT_DISABLED_EXT4_FEATURES`.

## Requirements

`mkfs.erofs` from erofs-utils, built with `--tar` support, and `mkfs.ext4` from
e2fsprogs. [`Erofs::new`] probes for both and reports what is missing.

[`Erofs::new`]: https://docs.rs/containerd-erofs/latest/containerd_erofs/struct.Erofs.html#method.new
[`layer_uuid`]: https://docs.rs/containerd-erofs/latest/containerd_erofs/fn.layer_uuid.html
