# OCI bundles

`containerd-oci-bundle` builds the two things a shim needs to run a container:
an OCI runtime spec, and the mount descriptors that describe its rootfs.

## Describing a rootfs instead of building one

The descriptors *describe* a rootfs; they do not realise one. A shim that
declares the matching mount types and transforms performs the work itself, so
the caller never calls `mount(2)`, never needs a loop device, and never needs
privilege.

A container's rootfs is its image layers, read-only, under a writable layer
that lives in a volume shared by the sandbox:

```rust
use containerd_oci_bundle::RootfsLayout;
use std::path::Path;

let layers = [
    Path::new("/var/lib/content/sha256/aaa"), // bottom
    Path::new("/var/lib/content/sha256/bbb"), // top
];
let mounts = RootfsLayout {
    volume: Path::new("/var/lib/volumes/pod-1/volume.ext4"),
    container_id: "c1",
    layers: &layers,
}
.mounts()
.unwrap();

assert_eq!(mounts[0].r#type, "ext4");    // the writable volume
assert_eq!(mounts[1].source, "/var/lib/content/sha256/bbb"); // topmost layer first
assert_eq!(mounts[3].r#type, "format/mkdir/overlay");
```

Two things here are easy to get wrong and are handled for you:

- **overlay takes `lowerdir` topmost-first**, the reverse of OCI layer order.
  Getting it backwards silently produces a rootfs where older layers win.
- **`mkdir` must be claimed alongside `format`.** A transform is only honoured
  as a suffix of the chain, so claiming `format` alone would leave the upper
  and work directories uncreated.

The writable layer is namespaced by container id inside the volume, so
containers sharing a sandbox's volume do not collide. A container's image
cannot change after creation, which makes its id the stable key.

## Runtime specs

```rust
use containerd_oci_bundle::SpecBuilder;

let spec = SpecBuilder::new()
    .args(["/bin/sh", "-c", "echo hello"])
    .hostname("example")
    .build()
    .unwrap();
```

An image's config supplies the process, with entrypoint and cmd concatenated,
environment merged over the default `PATH`, and the working directory and user
applied:

```rust,no_run
# use containerd_oci_bundle::SpecBuilder;
# fn run(config: &containerd_oci_bundle::oci_spec::image::Config) -> Result<(), Box<dyn std::error::Error>> {
let spec = SpecBuilder::new().image_config(config)?.build()?;
# Ok(())
# }
```

Only numeric users are accepted. Resolving a name means reading the image's own
`/etc/passwd`, which is not possible without either mounting the image or
parsing EROFS in userspace, and silently falling back to root would be a
privilege bug — so a name is rejected instead.

`rootless(uid, gid)` produces a spec for an unprivileged user namespace. It
maps container root to the calling user, drops the network namespace, binds
`/sys` from the host rather than mounting `sysfs`, and omits `gid=5` from
`devpts`, none of which an unprivileged user namespace can provide.

## Converting mounts

[`Mount`] is a plain description, so the crate stays free of protobuf. Convert
when building a `CreateTaskRequest`:

```rust,ignore
let rootfs: Vec<api::Mount> = mounts
    .into_iter()
    .map(|m| {
        let mut out = api::Mount::new();
        out.type_ = m.r#type;
        out.source = m.source;
        out.options = m.options;
        out
    })
    .collect();
```

[`Mount`]: https://docs.rs/containerd-oci-bundle/latest/containerd_oci_bundle/struct.Mount.html
