# A daemonless OCI runtime

A set of crates for pulling OCI images and running them through a containerd
runtime v2 shim, with no containerd daemon involved.

The case for this architecture and the plan to build it are in
[architecture.md](architecture.md). This document is the design detail: the
storage model, the EROFS work, the filesystem abstraction, and the shim
protocol traps that cost time to find.

## Why

Recent containerd work has made most of the image and runtime stack
unnecessary. The EROFS snapshotter applies layers into EROFS blobs instead of
unpacking files onto the host, and its block mode puts the writable layer in a
sized image rather than a host directory. Shims have gained the ability to
handle more complex mount chains themselves, so the engine can describe a
rootfs and leave the shim to realise it. All of it was driven by rootless
operation and VM runtimes. Once EROFS is the distribution format as well as the
local one, the rest follows: nothing to unpack, no layer to snapshot, no host
mounts, and no runtime state to track beyond the shim itself. With a single
format and nothing mutable to account for, garbage collection becomes a sweep
rather than a reference graph over four independent stores.

It also lets a container's writable layer be separated from its read-only
image. The snapshotter model binds the two because it exists to let a
container's current state be committed back into a layer — something modern
builders do not do, and the reason images and containers remain coupled today.

This document records the decisions behind it. It is maintained alongside the
code; if the two disagree, the code is right and this should be fixed.

## Scope

The target is a runtime that:

1. Runs cross platform and performs **no mounting and no other privileged
   operation** of its own, so running without root works by default rather than
   as a special mode.
2. Drives a fixed set of shims that handle every mount type themselves, so no
   mount manager is ever needed.
3. Has no CRI implementation and none of its dependencies.
4. Uses EROFS only, converting images to EROFS on pull.
5. Does not push or export images, and need not preserve original layer data.
6. Has no pluggable content store and no proxy snapshotters.
7. Is embeddable, rather than serving containerd's gRPC API or any other.
8. Has no image verifiers.
9. Has no pluggable unpackers; tar to EROFS is the only conversion.
10. Has no pluggable remotes.

Each constraint follows from the argument above, and each removes a whole
subsystem: together they take containerd's ~69 registered plugins down to a
working set of nine.

Networking follows the same principle. Containers within a sandbox are
connected by the shim itself, which already owns the boundary they live
inside. Attaching a workload to networks beyond that sandbox may belong here
eventually, but is not in scope initially.

## What the constraints buy

Two observations make the rest of the design fall out.

**Nothing needs to be mounted on the host.** A shim can declare the mount types
and transforms it performs itself, so the caller passes mount descriptors
through unresolved. nerdbox declares `erofs` as a type and `mkdir`/`format` as
transforms, and realises all of them inside the guest. The caller therefore
never calls `mount(2)`, never needs a loop device, and never needs privilege.

Historically this was the `containerd.io/runtime-allow-mounts` annotation on
`RuntimeInfo`; it is now a `containerd.types.MountCapabilities` extension on
`BootstrapResult`.

**Building an EROFS layer needs no privilege either.** `mkfs.erofs --tar`
converts a layer tarball in userspace. Stacking EROFS images under overlayfs is
the only step that may need any, and it is the shim's step, not ours.

So the caller performs no privileged operation on either path. How a shim
realises what it is handed is up to the shim: nerdbox does it inside a VM, a
rootless shim can go through FUSE or a user namespace, a conventional one mounts
on the host. Nothing here depends on which.

## Storage model

Images still have layers and are still stacked with an overlay mount. What
goes away is the snapshotter: an EROFS layer is mountable as it stands, so
there is nothing to prepare or commit, and no parentage to track.

This is the single largest simplification. containerd keys snapshots by
**chain ID** because the `Snapshotter` interface is defined in terms of parent
chains: each snapshot is built on top of the one below it, so a layer's
identity depends on everything beneath it. An EROFS layer does not. It is a
pure function of its own layer tar, and stacking happens at mount time. Chain
IDs therefore serve no purpose here and are never computed.

```
<root>/
  content/sha256/<hex>             immutable blobs, addressed by their own digest
  images/<manifest-digest>.json    the image record
  refs/<ref>                       tag -> manifest digest
  layers/<source-diff-id>          source diff ID -> EROFS digest (conversion cache)
  volumes/<volume-id>/volume.ext4  sparse, the only mutable state
  run/<container-id>/              bundle, ephemeral
```

### Conversion produces a new image

Converting the layers changes what an image is made of, so the manifest and
config that describe it are rewritten to match. Pulling therefore yields a new
manifest, and the image is identified by *its* digest rather than by the one
the registry served.

The rewrite is small:

- each layer descriptor becomes the EROFS blob, with media type
  `application/vnd.erofs.layer.v1`;
- the config's `rootfs.diff_ids` become those same digests, because the diff ID
  of an uncompressed layer is its own digest and these are stored uncompressed;
- the platform gains the `erofs` OS feature, so a consumer can tell what the
  layers are without inspecting them;
- an annotation records the manifest it was converted from.

The originals are kept as metadata so a stored image can be traced back to what
was pulled, but nothing reads them at run time.

The point is that the result is an ordinary OCI image whose layers happen to be
EROFS, not a private on-disk format. The same bytes describe what is stored
locally and what could be distributed, which is what collapses the two into one
thing. It also means conversion has to be reproducible: because the image is
addressed by the digest of its own manifest, the same input must always produce
the same bytes. `mkfs.erofs` is only reproducible if both the superblock UUID
and the build timestamp are pinned, and it randomises both by default.

### Content

One store, everything addressed by its own digest: manifests, indexes, configs,
and the converted EROFS layers. Self-verifying, one sweep to collect.

Note that an EROFS blob is stored under `digest(erofs)`, not under the diff ID
of the tar it was built from. `layers/<source-diff-id>` is therefore a *cache
keyed by provenance*, not content addressing: it answers "have I already
converted this source layer", so a layer shared between images is converted
once regardless of which image pulls it first.

That mapping is a cache rather than a function. Conversion is reproducible for
a given `mkfs.erofs`, but a different version may produce different bytes from
the same input, so the digest actually produced is recorded in the converted
manifest and cannot be recomputed.

Compressed layer tarballs are never written to disk. A layer is streamed from
the registry, decompressed, and piped into `mkfs.erofs` in one pass, with both
digests verified inline: the compressed digest against the layer descriptor,
and the decompressed digest against the config's diff ID. A mismatch at EOF
discards the output.

### Garbage collection

Mark and sweep, no reference labels. Image records are the roots; the union of
digests they name is the live set; everything else in the content store is
collected.

containerd's `gc.ref.*` label graph exists only because content, snapshots,
images and leases are four independent stores with no schema-level references
between them. One record naming its own layers removes the need for all of it,
along with leases, which exist to hold the same graph together while a pull is
in flight.

### Volumes

The only mutable state. A volume is a sparse `ext4` file, scoped to a sandbox,
holding both the writable layer of each container and any data volumes shared
between containers in that sandbox:

```
volume.ext4
  /containers/<container-id>/upper    overlay upper for one container
  /containers/<container-id>/work     overlay work dir
  /volumes/<name>/                    writable data, shareable in the sandbox
```

Namespacing by container id, not image id: a container's image is immutable
after creation, so the id is the stable key, and it keeps one container's
writable layer from colliding with another's in a shared volume.

Volumes outlive the sandboxes that use them, so they have their own lifecycle
and their own store. Sparseness makes the nominal size nearly free — a 100 GiB
`ext4` image occupies about 5 MiB once created.

## EROFS in Rust

The prototype shells out to `mkfs.erofs`. That is deliberate and temporary: it
works, it is maintained by the people who define the format, and it doubles as
a differential oracle for whatever replaces it. But it is an external runtime
dependency, and erofs-utils is not a given off Linux, so it undercuts the
cross-platform goal.

**Linking the C library is legally fine and practically poor.** erofs-utils
dual-licenses `lib/` and `include/` as `GPL-2.0+ OR MIT`, explicitly to
"maximize the ability of erofs-utils to integrate with various ecosystems", so
the MIT branch composes with this project. The problems are elsewhere:
`liberofs` is a `noinst` static convenience archive, so no distribution ships
headers, a shared object or a pkg-config file, and using it means vendoring the
C source and driving autotools from a build script. It keeps its configuration
in process-global mutable state, so every call has to be serialised, which
would rule out converting layers in parallel. Struct layouts change with the
feature flags the C was compiled with, so bindings corrupt silently if the two
disagree. And there is no stability policy — the current tip commit unexports a
header.

Every serious Rust EROFS project reached the same conclusion independently and
reimplemented instead.

**So the plan is to revive `erofs/erofs-rs` rather than add a fifth clean-room
implementation.** It already sits under the EROFS org, is MIT licensed, has the
best xattr handling of any Rust implementation, and carries `mkfs` and `dump`
crates as stubs — the shape anticipates a writer. What it lacks is a userspace
story: it is `no_std` and kernel-shaped, reads nothing compressed, writes
nothing, and has been dormant since late 2024 with several unreviewed pull
requests.

The core must stay `no_std` and dependency-free for the Rust-for-Linux path, so
the userspace layer is a separate crate wrapping it, free to carry its own
MSRV. Contribution order, cheapest first: land the open pull requests, publish
to crates.io so it can be depended on at all, add the userspace layer, then the
uncompressed writer modelled on `go-erofs` — same organisation, same scope,
already read-write with whiteout conversion and a pinned build time.

Compressed reading is deliberately excluded. It is the largest part of the
format, it is not needed for anything here — the layers read during spec
creation are the ones written locally, uncompressed — and there is an active
GSoC proposal against the same repository to add exactly that. Coordinating
beats duplicating.

Reproducibility is why the writer must pin both the superblock UUID and the
build timestamp. Since a converted image is addressed by the digest of its own
manifest, identical input has to produce identical bytes, and `mkfs.erofs`
randomises both by default.

## Filesystem abstraction

Several things need to read a filesystem without mounting it: resolving a user
from an image's `/etc/passwd` during spec creation, and later walking a volume
to convert a directory into a layer. The backing store differs each time — a
local directory, an EROFS image, an ext4 volume — but the code doing the
reading should not care.

Go expresses this with `fs.FS`. Rust has no equivalent, and no community
standard: `composefs` and `erofs-rs` both deliberately expose concrete types.
So the trait is defined here, and upstream crates stay independent of it —
their raw readers are wrapped by thin adapters rather than being asked to
depend on our abstraction.

```rust
pub trait FileSystem: Send + Sync + Debug {
    fn name(&self) -> &'static str;
    fn capabilities(&self) -> Capabilities;

    /// Metadata *without* following a trailing symlink.
    fn symlink_metadata(&self, path: &FsPath) -> Result<Metadata>;

    /// A symlink's raw target, unresolved.
    fn read_link(&self, path: &FsPath) -> Result<FsPathBuf>;

    fn read_dir<'a>(&'a self, path: &FsPath)
        -> Result<Box<dyn Iterator<Item = Result<DirEntry>> + Send + 'a>>;

    fn open(&self, path: &FsPath) -> Result<Box<dyn File + '_>>;

    fn as_xattrs(&self)   -> Option<&dyn Xattrs>     { None }
    fn as_writable(&self) -> Option<&dyn WritableFs> { None }
}
```

Six required methods, dyn-compatible, synchronous. The decisions worth
recording, because each one is a mistake that is expensive to reverse:

- **Byte paths, not `&str`.** A Linux filename is any sequence of non-NUL
  bytes, and images containing non-UTF-8 names exist. Paths are also Unix paths
  regardless of the host reading them, so `std::path::Path` is subtly wrong off
  Linux.
- **`symlink_metadata` is the primitive; `metadata` is derived from it.**
  Following symlinks by default silently duplicates content and destroys link
  structure during conversion.
- **Files are read positionally, with a zero-copy escape hatch.** `read_at`
  is stateless, so it takes `&self`, and it maps onto both `pread` and a slice
  of a mapped EROFS image. `as_bytes()` lets a mapped backend avoid the copy
  entirely.
- **Metadata carries mode, uid, gid, rdev, nlink and ino.** Without `ino` and
  `nlink` a conversion inflates every hardlink into a separate copy.
- **Directory entries carry the file type where the backend knows it.** A walk
  of a large tree should not need a stat per entry. It is optional because some
  filesystems report an unknown type.
- **Synchronous.** The backends are a local file and a mapped image. There is
  no I/O to overlap, and wrapping a page fault in a future is pure overhead. An
  async caller wraps a whole traversal in `spawn_blocking`.
- **Optional capabilities are reached through `as_xattrs()` and
  `as_writable()`.** Rust cannot ask a trait object whether it also implements
  some unrelated trait, so Go's type-assertion pattern does not translate. A
  provider method returning `Option<&dyn _>` is the closest equivalent that
  works through `dyn FileSystem`.

Two constraints are not negotiable. **Symlink resolution stays inside the
filesystem's root** — an image containing `/etc` as a symlink to `/`, or an
absolute link into a host path, must not read the host. That is a security
boundary, not a convenience, and while the local backend gets it from
`cap-std`, the image backends have to implement it. And the **shared
conformance suite is written alongside the trait**, not afterwards, or the
capability flags will drift from what the backends actually do.

The payoff is that converting a directory in a volume into a layer becomes
`erofs::write_from(&dyn FileSystem)` — the same shape as `go-erofs`'s
`Writer.CopyFrom(src fs.FS)`. The abstraction is the mechanism for a capability
this design wants, not decoration around one it already has.

## Mount descriptors

The caller builds a descriptor list and the shim realises it. For an image with
layers `L0..Ln-1`, bottom up:

```
[0]   ext4  <volume>/volume.ext4                    ["rw"]
[1]   erofs content/sha256/<erofs digest of Ln-1>   ["ro"]   <- topmost layer
...
[n]   erofs content/sha256/<erofs digest of L0>     ["ro"]
[n+1] format/mkdir/overlay  "overlay"
        X-containerd.mkdir.path={{ mount 0 }}/containers/<cid>/upper:0755
        X-containerd.mkdir.path={{ mount 0 }}/containers/<cid>/work:0755
        workdir={{ mount 0 }}/containers/<cid>/work
        upperdir={{ mount 0 }}/containers/<cid>/upper
        lowerdir={{ mount 1 }}:...:{{ mount n }}
```

`{{ mount N }}` resolves to where mount `N` ended up, so the overlay can
reference the volume and the layers without the caller knowing any guest paths.

Two ordering traps: overlay `lowerdir` is **topmost first**, the reverse of OCI
layer order; and the `mkdir` transform must be claimed alongside `format`,
because a transform is only honoured as a suffix of the chain.

The `mkfs` transform is *not* claimed by nerdbox, so creating the `ext4` volume
is the caller's job.

## Components

Split between libraries, which own no references, and control plane components,
which own records and references. The distinction decides who owns garbage
collection. It is not about touching disk: the content store holds every blob
and still owns no reference, because it cannot say which of them are live.

All of it is embeddable: a caller links the crates it needs. There is no daemon
and no service surface, and the CLI is an example that exercises the libraries
rather than the product; it is called `ctrs`.

### Libraries

| Crate | Responsibility | State |
|---|---|---|
| `containerd-process-manager` | Bundles, spawning shims, the bootstrap handshake, the task client | done |
| `containerd-oci-registry` | Reference resolution, auth, fetching manifests and blobs as streams | done |
| `containerd-content-store` | Immutable blobs by hash. Write-verify, read, adopt, sweep | done |
| `containerd-erofs` | tar to EROFS, sparse `ext4` volume creation | done, wraps `mkfs.erofs`/`mkfs.ext4` for now |
| `containerd-oci-bundle` | Image config to runtime spec, bundle layout, mount descriptors | done |
| `containerd-fs` | The [filesystem abstraction](#filesystem-abstraction) and its backends | phase 2 |

The EROFS and ext4 implementations are sourced upstream and reached through
local adapters, so neither upstream project takes a dependency on anything
here. See [EROFS in Rust](#erofs-in-rust).

The content store has no garbage collector of its own. It exposes a sweep that
takes a live set, and the components that own references supply it. Giving it
its own collector would recreate exactly the coupling the reference-label graph
was invented to paper over.

### Control plane components

| Component | Crate | Responsibility | State |
|---|---|---|---|
| Process Manager | `containerd-process-manager` | Creates and tracks shims | spawning and reattach done; tracking pending |
| Conformance suite | `containerd-shim-test` | Validates any shim through the manager; supersedes nerdbox's `shimtest` | phase 1 |
| Image Store | `containerd-image-store` | Image records and tags; drives pull, convert and store; owns the diff ID cache | done |
| Volume Store | `containerd-volume-store` | Creates, finds and deletes volumes | creation done in `containerd-erofs`; store pending |
| Sandbox Manager | `containerd-sandbox-manager` | Creates a sandbox in a shim given a volume, and the containers within it | pending |

Container management sits inside the sandbox manager rather than in a component
of its own. A container requires an existing shim and sandbox, and separating
them would either duplicate that ownership or allow the container path to create
them implicitly — which would give shim lifecycle two owners and make shutdown
responsibility ambiguous. The convenience belongs in a CLI instead.

The sandbox manager *describes* the overlay rather than setting it up. The
distinction is the whole point: setting it up would mean mounting on the host.

## Interop notes

Details of the shim protocol that fail in ways that are hard to diagnose. All
are handled by `containerd-process-manager`; they are recorded here because each
one cost time to find.

- `<bundle>/log` must be a FIFO, created and held open before the shim is
  spawned. A shim redirects its stderr onto it, which blocks until a reader
  exists.
- The same applies to every stdio FIFO named in a `Create` request. A shim
  opens each one for writing, so a stream nobody has attached to hangs
  `Create` rather than failing it. `Stdio::attach` opens them all; call it
  first.
- A shim chowns the stdio FIFOs to the `io_uid`/`io_gid` in its runc options.
  Leaving them at zero when running unprivileged fails `Create` with
  `operation not permitted`.
- `config.json` must exist before `start`. A shim reads it then to decide which
  shim process a container belongs to. The rootfs need not exist until
  `Create`.
- `BootstrapParams.instance_id` and `.namespace` must match the `-id` and
  `-namespace` flags exactly, or a shim assumes the caller predates the
  bootstrap protocol and refuses.
- `-address` feeds the hash a shim derives its socket name from, so it must be
  stable across restarts even though nothing listens on it here.
- A shim that fails early exits without draining stdin, so writing the
  bootstrap parameters fails with `EPIPE`. That error must not displace the
  shim's own diagnostic.
- The shim daemon is deliberately orphaned; only the short-lived `start` helper
  is waited on.
- The ttrpc socket enforces same-UID. Socket directory paths are capped at 42
  bytes on Linux, the full path at 106.
- The namespace travels as ttrpc metadata under `containerd-namespace-ttrpc`.
- Task service v2 and v3 are wire-identical and differ only in the service
  name, selected by the version reported during bootstrap.

## Deliberate divergences from containerd

- The bootstrap version is checked on every decoding path. containerd checks it
  only for JSON responses, so a protobuf response claiming a future version is
  accepted there.
- Shim stdout and stderr are captured separately rather than merged, so a shim
  logging during `start` cannot corrupt the bootstrap response.
- Only the `ttrpc` protocol is implemented. `BootstrapResult.protocol` also
  allows `grpc`, which phase 1 uses for a supervised service: the address is
  passed to
  the caller rather than dialled by the manager.

## Plan

The phased plan, and the wider argument for the architecture, are in
[architecture.md](architecture.md). This document is the design detail behind
them.

## Prototype status

The prototype is a separate track from the phases in
[architecture.md](architecture.md). It exists to find
problems early, and it has: everything in [Interop notes](#interop-notes) and
most of [Storage model](#storage-model) came out of building it rather than
from reading the specification.

It is not a head start on the plan. It covers the parts that were cheapest to
learn from, which are rarely the parts that take the longest to finish.

| Milestone | State |
|---|---|
| M0 — task v3 bindings and the bootstrap handshake | done |
| M1 — spawn a shim, handshake, connect, shut down | done |
| M2 — run a container from a prepared rootfs | done |
| M3 — pull from a registry and convert to EROFS | done |
| M4 — run an image end to end | |
| M5 — reattach, cleanup, signals, pruning, TTY | |

Against the phases, what exists is roughly:

| Phase | Prototype covers | Prototype does not |
|---|---|---|
| 1 — Shim management | Spawn, bootstrap, task client, single-shim reattach | Tracking, recovery, dead-shim detection, event receiver, conformance suite, error taxonomy |
| 2 — Distribution and conversion | Registry pull, content store, conversion, image records, prune | Native EROFS and ext4, the filesystem abstraction, failure-path testing |
| 3 — Volume, sandbox, container | Mount descriptors, spec generation, volume creation | Volume, sandbox and container managers; the descriptors have never been realised by a shim |
| 4 — Extensibility | — | — |

The lifecycle is verified against a real shim rather than a stub:
`crates/process-manager/tests/container.rs` runs containers through
`containerd-shim-runc-v2` and `runc`, rootless, asserting exit status, stream
separation, state transitions and signal delivery. The rootfs is a single
statically linked helper compiled at test time, so no image fixtures are
needed. The test skips when the shim, `runc`, or a C compiler is missing.

Pulling is verified against real registries rather than a mock: Docker Hub and
ghcr.io, single and multi-layer images, with the converted layers checked to be
valid root filesystems. `cargo run -p containerd-image-store --example pull`
does this by hand. What is not yet covered by an automated test is the failure
path, where a registry serves content that does not match its digest; that
needs a mock registry and is deferred with the rest of M3's test work.

Still to do before M2 can be called complete for the target shim: nerdbox needs
its guest rootfs built here before the EROFS and volume descriptors can be
exercised end to end. `runc-v2` does not declare the `erofs` type or the
`mkdir`/`format` transforms, so it can only take a rootfs that is already in
place. The descriptor builder is unit-tested, but has not yet been run against
a shim that realises it.
