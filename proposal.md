# Rust container runtime

A set of Rust libraries that pull OCI images and run containers through
containerd runtime v2 shims, with no containerd daemon and no privileged
operation performed by the runtime itself.

This is not a rewrite for its own sake. Three pieces of recent containerd work —
the EROFS snapshotter, block-mode writable layers, and shim-declared mount
capabilities — together remove the reason most of the image and runtime stack
exists. What is left, once you give up everything they made unnecessary, is
small enough to be a library rather than a service.

The work is sequenced in two phases, each useful on its own. Phase 1 keeps
containerd but stops it being a service the host installs, and delivers
something worth having even if nothing else ships: an implementation of the shim
contract that is independent of containerd, and a conformance suite built on it.
Phase 2 removes the daemon. Phase 1 has been validated in prototype.

## What changed

- **The EROFS snapshotter** applies a layer into an EROFS blob instead of
  unpacking files onto the host. There is nothing to unpack and nothing to
  snapshot.
- **Block mode** puts the writable layer in a sized image rather than a host
  directory.
- **Shim-declared mount capabilities** let a shim say which mount types and
  transforms it realises itself, so the caller passes descriptors through
  unresolved and never calls `mount(2)`.

Once EROFS is the distribution format as well as the local one, the rest
follows: nothing to unpack, no snapshot, no mount performed by the runtime, no
privilege it must hold, and no runtime state to track beyond the shim itself.

## What the current architecture costs

**Generality is paid for by every consumer.** containerd registers roughly 69
plugins. A runtime that does not need CRI, image push and export, pluggable
content stores, proxy snapshotters, pluggable unpackers and pluggable remotes
needs about nine of them. Each constraint removes a subsystem, not a
code path.

**Garbage collection is the clearest case.** The `gc.ref.*` label graph exists
to stitch four independent stores — content, snapshots, images and leases —
into a single lifetime, because nothing in the schema relates them. Leases are
part of the same mechanism, holding the graph together while a pull is in
flight. One record that names what it owns replaces all of it with mark and
sweep.

**The snapshotter welds images to containers.** A snapshot is both the immutable
result of unpacking a layer and the mutable working state of a running
container. That is why it carries two states, active and committed, and two
identities: the key a caller chose and the chain ID it commits to. An image's
lifetime and a container's cannot be reasoned about separately, because they are
the same objects in different states.

The coupling exists to let a container's state be committed back into a layer,
which is how images were once built. Modern builders do not do that, and
containerd has since had to work *against* its own interface — re-parenting on
commit — to get parallel unpack. What is left is the coupling without the reason
for it.

An EROFS layer is a pure function of its own tar, and stacking happens at mount
time. No active state, no commit, and one identity: the digest of the blob.

## How it compares

| Dimension | containerd today | This proposal |
|---|---|---|
| Process model | Long-running daemon, gRPC clients | A linked library, with an example CLI consumer as `ctr` is today |
| Privilege | The daemon mounts on the host and needs privilege to do it | The runtime needs none, so running without root works by default |
| Layer storage | Parent-chained snapshots keyed by chain ID | EROFS blobs, each a complete filesystem, addressed by the digest of the blob itself |
| Unpack | Layer tar unpacked onto the host filesystem | tar converted to EROFS in one streaming pass; nothing unpacked |
| Writable layer | A snapshot, committable back into a layer | A sparse ext4 volume with a lifecycle independent of the image |
| Garbage collection | `gc.ref.*` label graph across four stores, plus leases | Mark and sweep; image records name their own layers |
| Plugin surface | ~69 registered plugins | ~9 needed for this workload, with no dynamic plugin machinery |
| Shim relationship | containerd is the only client of runtime v2 | An independent client, plus a conformance suite |

## Building on the shim protocol

The protocol for creating and managing a shim has become a de facto standard for
plugging new runtimes into containerd, and is used beyond containerd. Building
on it gives room to define a new class of runtime manager without deprecating
anything that exists or asking low-level runtimes to change.

**A second implementation is how a protocol becomes a specification.** Nothing
today validates a shim independently of containerd. The closest thing, nerdbox's
`shimtest`, is a hand-rolled ttrpc client owned by one shim. The contract —
bootstrap, task v2 and v3, sandbox v1, the event callback — is currently defined
by what containerd's Go implementation happens to accept. An independent client
and a conformance suite built on it are worth shipping on their own merits.

### The shim contract is already a supervisor protocol

A library that has to run a helper process has three bad options: require the
host's service manager, spawn a private copy per caller, or write a supervisor.
Nothing uses the shim contract as one, and it already specifies everything
needed:

| What supervising a dependency needs | What the shim contract already specifies |
|---|---|
| Start it only when something needs it | the binary `start` call, invoked on demand |
| Find out where it listens, and how | `BootstrapResult.address` and `.protocol`, which already allows `grpc` |
| Share one instance rather than duplicating it | a shim returns an address already in use, and the caller joins it |
| Survive the caller restarting | `bootstrap.json` in the bundle, reattached by probing |
| Clean up one that died | the binary `delete` call |
| Configure it, and learn what it supports | `BootstrapParams.extensions` and `BootstrapResult.extensions` |

That is socket activation and service sharing, without an init system, and
without a second mechanism to build, recover and test.

Phase 1 uses this to run **containerd itself** as a managed process: started on
demand under a well-known id in a shared directory, one instance per host,
joined rather than duplicated by a second caller. The daemon stays a dependency
but stops being a system service the host has to install and manage.

Two honest caveats. containerd does not run shims this way today, so this is a
new use of the contract rather than established practice — though it has been
[proposed before](https://github.com/containerd/containerd/issues/8618). And
while the mechanism is general, a shim is not a way to daemonise an arbitrary
process: each one is purpose-built, with a defined contract and its own
bootstrap extensions.

## Two phases

Two phases, each useful on its own. The first keeps containerd but stops it
being a service the host installs. The second removes it.

### Phase 1 — Shim management, with containerd behind it

The runtime pulls images and creates container records over gRPC, and takes the
mount list containerd's snapshotter returns. It then runs the container
**directly through the process manager over ttrpc**. containerd's Tasks service is
not used.

containerd itself is started through the process manager, as one more managed
process. So the
daemon is still a dependency, but not a system service the host has to manage:
it starts on demand, is shared by every caller, and is reaped when nothing needs
it.

That split is the point. It puts the process manager on the critical path of a real
workload — real images, real snapshotter mounts, real shims — while every part
that has not been built yet is still supplied by a daemon that the same
mechanism supervises.

```mermaid
---
config:
  layout: elk
---
flowchart TB
 subgraph Control["Rust crates — control plane"]
    direction TB
        Client["`**containerd-client**`"]
        ProcMgr["`**containerd-process-manager**`"]
  end
 subgraph Libs["Rust crates — libraries"]
    direction TB
        OciBundle["`**containerd-oci-bundle**`"]
        ShimProtos["`**containerd-shim-protos**`"]
  end
 subgraph Process["CLI / container runtime"]
    direction TB
        Caller["`**Runtime SDK (Rust)**`"]
        Control
        Libs
  end
 subgraph Runtime["`**containerd shim**`"]
    direction TB
        Shim["`**sandbox service**`"]
        Container["`**task service**`"]
  end
  subgraph System["`**containerd**<br />on-demand shim`"]
    direction TB
        C8dPlugins["`**containerd services**`"]
  end
    User(["CLI User"]) -- pull / run --> Caller
    Caller -- runtime --> ProcMgr
    Caller -- image --> Client
    Caller -- runtime spec --> OciBundle
    ProcMgr -- ttrpc and bootstrap types --> ShimProtos
    ProcMgr -- binary lifecycle --> System
    Client -- containerd v1 --> System
    ProcMgr -- sandbox + task --> Runtime

    style Client fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style ProcMgr fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style OciBundle fill:#fff,stroke:#0DB7ED,color:#384D54
    style ShimProtos fill:#fff,stroke:#0DB7ED,color:#384D54
    style Caller fill:#fff7f0,stroke:#d4915e,color:#00084D
    style Control fill:#f0f7ff,stroke:#7aaede,color:#00084D
    style Libs fill:#f8fbff,stroke:#9fc5e8,color:#00084D
    style Shim fill:#e0f2e6,stroke:#6db88a,color:#384D54
    style Container fill:#e0f2e6,stroke:#6db88a,color:#384D54
    style User fill:#fff,stroke:#1D63ED,color:#00084D
    style System fill:#fff7f0,stroke:#d4915e,color:#00084D
    style C8dPlugins fill:#e0f2e6,stroke:#6db88a,color:#384D54
    style Process fill:#E5F2FC,stroke:#1D63ED,color:#00084D
    style Runtime fill:#e0f2e6,stroke:#6db88a,color:#384D54

```
Orange is new work. Blue is a Rust crate in [containerd/rust-extensions](https://github.com/containerd/rust-extensions),
with the darker fill marking the two that own records and call out of
the process. Green is an existing component.

**What it leverages from containerd.** Transfer, Images, Containers, Snapshots
and Leases are used exactly as they are, over gRPC. The snapshotter prepares the
rootfs and hands back a mount list that goes straight into task creation. Only
the Tasks service is bypassed. The shim protocol bindings and the shims
themselves are unchanged.

**New crates.**

| Crate | Responsibility | State |
|---|---|---|
| `containerd-process-manager` | Starting self-daemonising programs, the bootstrap handshake, capability negotiation, tracking, lazy recovery, and the containerd shim binding on top | prototyped |
| `containerd-oci-bundle` | Image config to OCI runtime spec, bundle layout, mount descriptors | prototyped |
| `containerd-supervisor` | Supervises containerd as a managed process: spawns it, waits for readiness, reports its endpoint, version and pid, and stops it cleanly. Ships the `containerd-supervise-containerd` binary | prototyped |

**Updated crates.** Each of these was implementing an older version of the shim
contract than containerd 2.3 speaks.

| Crate | Change |
|---|---|
| `containerd-shim-protos` | The v3 task service, generated alongside v2; the bootstrap API; `MountCapabilities` |
| `containerd-shim` | The bootstrap protocol, with the pre-2.3 one still working; the v3 task service served alongside v2; mount transforms and mount-list activation; FUSE fallbacks for an unprivileged mount; creating its own user namespace |
| `containerd-runc-shim` | Realising a mount list rather than mounting each descriptor onto the rootfs; advertising which mount types and transforms it performs itself |
| `containerd-client` | A lazy channel, so constructing a client performs no I/O; a namespace interceptor |

**Work that spans them.**

| Work | Scope |
|---|---|
| Error taxonomy | An `ErrorKind` across the ttrpc and `google.rpc.Status` edge, so a caller can tell "no such task" from "the shim is unreachable" without matching message text. First, because every later crate follows the pattern. |
| Lazy everywhere | Construction performs no I/O — no state directory walk, no bundle read, no connect — and recovery runs once on first use. A daemonless CLI constructs its clients on every invocation, including one that only prints help. |
| Shared processes | Configurable stores, well-known ids, and support for a process reporting a protocol the manager does not speak — so liveness, version and shutdown travel through bootstrap extensions and the binary lifecycle instead. |
| Event receiver | Serves the shim-facing event service into a caller-supplied sink. A receiver, not a bus. Needed for OOM, out-of-band exits, and conformance. |
| Conformance suite | Drives the process manager rather than a hand-rolled client, so it is the manager's integration test and the conformance tool at once. Run against the Go runc-v2 shim, the Rust shim and nerdbox. |

**Two upstream proposals.** A runtime-namespaced event service, because
everything else a shim speaks lives under `api/runtime/` and only the event
callback sits under `api/services/` — a runtime that is explicitly not a
containerd service should not have to serve an API named as one. And idle
detection with clean shutdown in containerd, so a supervised instance can answer
"is anything still using me" rather than being approximated locally. The
prototypes showed the second is harder than it looks: a container started this
way is not a containerd task, so containerd truthfully reports itself idle while
one is running.

**Done when.** The conformance suite passes against the Go runc-v2 shim, the
Rust shim and nerdbox. A shim that dies mid-run is detected and cleaned up
without leaking a bundle. Every shim running before a restart is recovered after
one. An image pulled from a registry runs on a rootfs prepared by containerd's
snapshotter, with the task never touching containerd's Tasks service. With no
containerd running, a pull starts one and completes, and a second caller in
another process joins it rather than starting another.

### Phase 2 — The daemon goes away

The division of responsibility is the same as containerd's today. The control
plane owns stored state — images, content, volumes and the records that name
them — and decides what should run. The shim owns runtime state: the tasks and
sandboxes that are actually running. That split is deliberate and unchanged,
which is what lets existing shims be driven unmodified.

What changes is everything on the control plane's side.

```mermaid
---
config:
  layout: elk
---
flowchart TB
 subgraph Control["Rust crates — control plane"]
    direction TB
        ImageStore["`**containerd-image-store**`"]
        VolumeStore["`**containerd-volume-store**`"]
        SandboxMgr["`**containerd-sandbox-manager**`"]
        ProcMgr["`**containerd-process-manager**`"]
  end
 subgraph Libs["Rust crates — libraries"]
    direction TB
        OciRegistry["`**containerd-oci-registry**`"]
        ContentStore["`**containerd-content-store**`"]
        Erofs["`**containerd-fs**`"]
        OciBundle["`**containerd-oci-bundle**`"]
        ShimProtos["`**containerd-shim-protos**`"]
  end
 subgraph Process["CLI / container runtime"]
    direction TB
        Caller["`**Runtime SDK (Rust)**`"]
        Control
        Libs
  end
 subgraph Runtime["`**containerd shim**`"]
    direction TB
        Shim["`**sandbox service**`"]
        Container["`**task service**`"]
  end
    User(["CLI User"]) -- pull / run --> Caller
    Caller -- image --> ImageStore
    Caller -- runtime --> SandboxMgr
    ImageStore -- fetch --> OciRegistry
    ImageStore -- store by digest --> ContentStore
    ImageStore -- tar to EROFS --> Erofs
    SandboxMgr -- volume --> VolumeStore
    SandboxMgr -- runtime spec --> OciBundle
    SandboxMgr -- shim --> ProcMgr
    VolumeStore -- sparse ext4 --> Erofs
    ProcMgr -- ttrpc and bootstrap types --> ShimProtos
    ProcMgr -- sandbox + task --> Runtime

    style ImageStore fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style VolumeStore fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style SandboxMgr fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style ProcMgr fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style OciRegistry fill:#fff,stroke:#0DB7ED,color:#384D54
    style ContentStore fill:#fff,stroke:#0DB7ED,color:#384D54
    style Erofs fill:#fff,stroke:#0DB7ED,color:#384D54
    style OciBundle fill:#fff,stroke:#0DB7ED,color:#384D54
    style ShimProtos fill:#fff,stroke:#0DB7ED,color:#384D54
    style Caller fill:#fff7f0,stroke:#d4915e,color:#00084D
    style Control fill:#f0f7ff,stroke:#7aaede,color:#00084D
    style Libs fill:#f8fbff,stroke:#9fc5e8,color:#00084D
    style Shim fill:#e0f2e6,stroke:#6db88a,color:#384D54
    style Container fill:#e0f2e6,stroke:#6db88a,color:#384D54
    style User fill:#fff,stroke:#1D63ED,color:#00084D
    style Process fill:#E5F2FC,stroke:#1D63ED,color:#00084D
    style Runtime fill:#e0f2e6,stroke:#6db88a,color:#00084D
```

Orange is new work. Blue is a Rust crate, with the darker fill marking the
control plane: the crates that own records and call out of the process, as
against the libraries, which own no references and are called. Green is an
existing component.

The mount descriptors the process manager hands over go through unresolved. That
is what keeps the control plane out of the business of mounting at all.

The control plane performs no mount and no other privileged operation. Not
because privilege is unavailable — it may well be running as root — but because
it never needs any, which is what makes running without root work by default
rather than as a special mode. How a shim realises what it is handed is the
shim's own business: on the host, through FUSE, inside a user namespace, or
inside a VM. Nothing here depends on which.

Libraries own no references. The content store holds bytes, and a great many of
them, but it cannot say which are live — which is why it exposes a sweep that
takes a live set rather than owning a collector. The components that own records
supply that set. Giving the content store its own collector would recreate
exactly the coupling the reference-label graph was invented to paper over.

**New crates.**

| Crate | Responsibility | State |
|---|---|---|
| `containerd-oci-registry` | Reference resolution, auth, fetching manifests and blobs as streams | prototyped |
| `containerd-content-store` | Immutable blobs by digest: write-verify, read, adopt, sweep | prototyped |
| `containerd-erofs` | tar to EROFS, sparse ext4 volume creation | prototyped, wraps the host tools for now |
| `containerd-image-store` | Image records and tags; drives pull, convert and store; owns the diff ID cache | prototyped |
| `containerd-fs` | The filesystem abstraction and its backends, landing with a local-directory backend and an EROFS backend together | not started |
| `containerd-volume-store` | Creates, finds and deletes volumes, and owns the sandbox-scoped layout of per-container `upper` and `work` directories | not started |
| `containerd-sandbox-manager` | Sandboxes, and the containers within them: the runtime spec from the image config, bundle setup, mount descriptors | not started |

Container management sits inside the sandbox manager rather than in a crate of
its own. A container requires an existing shim and sandbox, and giving the
container path its own crate would either duplicate that ownership or invite it
to create them implicitly — which would give shim lifecycle two owners and make
shutdown responsibility ambiguous.

**Scope.** The image path detaches from the daemon first: a registry client; the
EROFS userspace layer and uncompressed writer, contributed upstream in
`erofs/erofs-rs` rather than as a fifth clean-room implementation; ext4 format
and directory creation; and the filesystem abstraction. Then the content store,
image store, manifest rewriting and the pull pipeline on top. These are net-new
libraries mirroring ones that already exist in Go, so the work is less about
design than about proving equivalence.

Conversion produces a new image. Layer descriptors become EROFS blobs, the
config's diff IDs become those digests, the platform gains the `erofs` OS
feature, and an annotation records what it was converted from. The result is an
ordinary OCI image whose layers happen to be EROFS, not a private on-disk
format — which is what collapses the distribution format and the local format
into one thing.

The run path follows: a volume store, and a sandbox manager generating the
runtime spec from the image config — including resolving a named user by reading
the image through the filesystem abstraction. It **describes** the overlay and
never sets it up. That distinction is the whole point, because setting it up
would mean mounting on the host.

The one dependency that is not ours: nerdbox today assembles a member
container's rootfs on the host and shares it over virtiofs, which needs host
mounting. The sandbox API becomes usable once that moves into the guest. The
task API works throughout, so this affects when sandboxes work, not whether
containers run.

**Done when.** Pulling, listing and pruning images use only the new crates,
with no `mkfs.erofs` on the host. An image pulls from at least two
registries. The same input yields the same manifest digest on a different
machine. A registry serving content that does not match its digest is rejected.
`prune` removes exactly the blobs no image references. An image runs on nerdbox
from EROFS layers over an ext4 volume, with the runtime performing no mount and
no other privileged operation, and the container's exit status reaching the
caller. Pull and run work end to end with no daemon of any kind.

### After phase 2

Phase 2 is the target architecture. What follows is about how it plugs into
something larger, and its scope is set by the second consumer rather than
guessed at by the first.

Known items: ext4-to-EROFS snapshotting as an explicit tool, which needs ext4
*read* that phase 2 does not cover; a review of which seams are load-bearing
enough to stabilise; credential providers; a daemon mode for callers that cannot
embed a library, with the API surface undecided; and coordination, if more than
one process uses the same store.

## Risks

| Risk | Impact | Mitigation |
|---|---|---|
| The EROFS writer depends on `erofs-rs`, dormant since late 2024 | High — phase 2 critical path | Build behind the `containerd-fs` traits either way. Contribute upstream first; carry it here if review stalls. The trait boundary already exists, so the choice costs nothing architecturally. |
| Divergence from containerd's shim behaviour as both evolve | High | The conformance suite lands first and runs against the Go runc-v2 shim, nerdbox and the Rust shim, so drift is caught in CI rather than by users. |
| Coordination cost between embedded instances outweighs removing the daemon | High — could invalidate the premise | What comes after phase 2 is deliberately open. A shared service or database is a legitimate outcome, and supervising a shared dependency this way is one partial answer. |
| The sandbox API needs nerdbox to move member rootfs assembly into the guest — not ours to schedule | Medium | The task API is usable throughout. This affects when sandboxes work, not whether containers run. |
| containerd cannot report idleness, so a supervised instance may outlive its need | Medium | Forced shutdown is entirely ours and ships in phase 1. Idle detection is proposed upstream rather than approximated locally. |
| Two callers race to start the same shared process | Low | The program wins or loses atomically and returns the winner's address — the mechanism runc-v2 already uses for grouping. Convention, not directory locking. |

## What this is not

Not a containerd replacement. No CRI. No push or export. No pluggable content
stores, snapshotters, unpackers, remotes or verifiers. No checkpoint and
restore. No daemon and no gRPC service surface — these are libraries a caller
links, and supervising something that serves an API is a different thing from
serving one. An example CLI exercises them just as `ctr` does; it is not the
product.

The clearest risk to the premise: the gains from an embedded runtime may be
outweighed by the cost of coordinating between instances. The likely outcome is
that even the final result requires a shared service or database to make
coordination efficient.

Cross-platform support is part of each phase, not a phase of its own. The
crates currently shell out to `mkfs.erofs` and `mkfs.ext4`; the target is native Rust
for both, since neither tool is a given off Linux. The parts that look most
portable, such as spawning a shim and wiring up stdio, hide the most
platform-specific handling.

