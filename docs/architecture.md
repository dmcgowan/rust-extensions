# A Rust container runtime architecture

A set of Rust libraries that pull OCI images and run containers through
containerd runtime v2 shims, with no containerd daemon. This document makes the
case, shows the target, and sets out the two phases that get there.

It stands on its own. Design detail is in
[daemonless-runtime.md](daemonless-runtime.md), and the process manager's proposed
API in [process-manager-interface.md](process-manager-interface.md); neither is
required to follow the argument.

## Why

### containerd already built the hard parts

Three pieces landed for rootless operation and VM runtimes, and together they
remove the reason most of the image and runtime stack exists:

- **The EROFS snapshotter** applies a layer into an EROFS blob instead of
  unpacking files onto the host. There is nothing to unpack and nothing to
  snapshot.
- **Block mode** puts the writable layer in a sized image rather than a host
  directory.
- **Shim-declared mount capabilities** let a shim say which mount types and
  transforms it realises itself, so the caller passes descriptors through
  unresolved and never calls `mount(2)`.

Once EROFS is the distribution format as well as the local one, the rest
follows: no conversion, nothing to unpack, no snapshot, no mount performed by
the runtime, no privilege it must hold, and no runtime state to track beyond the
shim itself.

This is not a rewrite for its own sake. It is what those three changes make
possible if you are willing to give up everything they made unnecessary.

### Generality is paid for by every consumer

containerd registers roughly 69 plugins. A runtime that drops CRI, image push
and export, pluggable content stores, proxy snapshotters, remote API,
pluggable unpackers and pluggable remotes needs about nine of them. Each
constraint removes a whole subsystem rather than a code path.

The clearest case is garbage collection. containerd's `gc.ref.*` label graph
exists to stitch four independent stores — content, snapshots, images and
leases — into a single lifetime, because nothing in the schema relates them.
Leases are part of the same mechanism, holding the graph together while a pull
is in flight. One record that names what it owns replaces all of it with mark
and sweep.

Coordination between clients is still a risk and garbage collection may still
be the right answer, but a smaller and inlined one: most removals in containerd
require inline collection anyway.

### The snapshotter welds images to containers

A snapshot is both the immutable result of unpacking a layer and the mutable
working state of a running container. That mixing is the problem, and it shows
up twice in the interface: a snapshot carries two states, active and committed,
and two identities — the key a caller chose and the chain ID it commits to. An
image's lifetime and a container's cannot be reasoned about separately, because
they are the same objects in different states.

The coupling exists to let a container's current state be committed back into a
layer, which is how images were once built. Modern builders do not do this.
Dropping it lets a container's writable volume have a lifecycle independent of
its read-only image, which is what the sandbox model actually wants.

containerd has since had to work *against* its own interface to get parallel
unpack, re-parenting on commit, which makes the model less relevant still.
Unpacking a tar also used to depend on the layers beneath it for simple cases
such as inherited permissions; EROFS does not, because each layer is already a
complete, self-contained filesystem.

So an EROFS layer is a pure function of its own tar, and stacking happens at
mount time. No active state, no commit, and one identity: the digest of the
blob. Chain IDs serve no purpose and are never computed.

### The shim protocol as the common standard

The protocol to create and manage a shim has become a defacto standard for
plugging in new runtimes to containerd and used beyond containerd. Building
on top of the shim gives flexibility to define a new class of runtime manager
without deprecating existing containerd or requiring large scope changes to
existing low level runtimes.

Part of this effort will be refining the shim conformance test to ensure
compatibility between this implementing and existing ones. An independent
client and a conformance suite built on it are worth shipping even if nothing
else here ever does. This is why phase 1 leads.

### One mechanism for out-of-process dependencies

A library that has to run a helper process has three bad options: require the
host's service manager, spawn a private copy per caller, or write a supervisor.

The shim contract is already a supervisor protocol, and nothing uses it as one:

| What supervising a dependency needs | What the shim contract already specifies |
|---|---|
| Start it only when something needs it | the binary `start` call, invoked on demand |
| Find out where it listens, and how | `BootstrapResult.address` and `.protocol`, which already allows `grpc` |
| Share one instance rather than duplicating it | a shim returns an address already in use, and the caller joins it |
| Survive the caller restarting | `bootstrap.json` in the bundle, reattached by probing |
| Clean up one that died | the binary `delete` call |
| Configure it, and learn what it supports | `BootstrapParams.extensions` and `BootstrapResult.extensions` |

That is socket activation and service sharing, without an init system, and
without a second mechanism to build, recover and test. The obvious alternative —
having the library spawn the helper itself — gives none of it: no sharing
between processes, no reattachment, no orphan cleanup, no version negotiation.

Phase 1 uses this to run containerd itself, which is what lets a library depend
on containerd without requiring the host to manage it as a system service.

Two honest caveats. containerd does not run shims this way today, so this is a
new use of the contract rather than established practice, but it has been proposed
(here)[https://github.com/containerd/containerd/issues/8618]. And while the
mechanism is general, a shim is not a way to daemonise an arbitrary process:
each one is purpose-built, with a defined contract and its own bootstrap
extensions.

### Why Rust

The goal is a *linkable library*: no daemon, no service surface, no CGO,
no Go runtime. The consumers driving this are VM runtimes, rootless tooling and
embedded callers that want to link a runtime, not talk to one.

The rust-extensions repository already owns the Rust side of the shim contract —
the protocol bindings, a shim implementation, and the prototype client. Extending
it to the caller's half is the shortest path to an independent implementation.

### What this is not

Not a containerd replacement. No CRI. No push or export. No pluggable content
stores, snapshotters, unpackers, remotes or verifiers. No daemon and no gRPC
service surface — these are libraries a caller links, and supervising something
that serves an API is a different thing from serving one. An example CLI
exercises them just like `ctr` does; it is not the product.

The risk is that the performance gains from using an embedded runtime are
outweighed by the cost of coordinating between instances. The likely outcome
is even the final result will require a shared service or database to make
coordination efficient.

## Getting there

Two phases. The first keeps containerd but stops it being a service the host
installs; the second removes it. Each is useful on its own, so the work can stop
at the boundary and leave something that works.

The ordering is driven by verifiability. Phase 1 leads because nothing later can
be trusted without a shim client and a conformance suite, and because putting
the process manager on the critical path of a real workload is what proves the
contract is implementable at all.

Phase 1 is prototyped and runs today. What that turned up, including two things
it proved wrong, is in [phase 1 gaps](phase-1-gaps.md).

No estimates. Scope and outline only.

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

#### What exists

Shim protocol bindings for task v2 and v3 and the bootstrap handshake; a gRPC
binding crate covering every containerd service; and a prototype that spawns a
shim, completes the handshake, runs a container through `runc` rootless, and
reattaches to a single known bundle. Spec generation and mount descriptors exist
in `containerd-oci-bundle`.

#### New crates

| Crate | Responsibility | State |
|---|---|---|
| `containerd-process-manager` | Starting self-daemonising programs, the bootstrap handshake, capability negotiation, tracking, lazy recovery, and the containerd shim binding on top | prototyped |
| `containerd-oci-bundle` | Image config to OCI runtime spec, bundle layout, mount descriptors | prototyped |
| `containerd-supervisor` | Supervises containerd as a managed process. Ships the `containerd-supervise-containerd` binary | prototyped |
| `containerd-shim-test` | The conformance suite | initial set landed |

#### Updated crates

Each of these was implementing an older version of the shim contract than
containerd 2.3 speaks, so none of the changes is optional.

| Crate | Change |
|---|---|
| `containerd-shim-protos` | The v3 task service, generated alongside v2; the bootstrap API; `MountCapabilities` |
| `containerd-shim` | The bootstrap protocol, with the pre-2.3 one still working; the v3 task service served alongside v2; mount transforms and mount-list activation; FUSE fallbacks for an unprivileged mount; creating its own user namespace |
| `containerd-runc-shim` | Realising a mount list rather than mounting each descriptor onto the rootfs; advertising which mount types and transforms it performs itself |
| `containerd-client` | A lazy channel, so constructing a client performs no I/O; a namespace interceptor |

#### Work that spans them

| Work | Scope |
|---|---|
| Error taxonomy | An `ErrorKind` across the ttrpc and `google.rpc.Status` edge, so a caller can tell "no such task" from "the shim is unreachable" without matching message text. Today every shim failure collapses into one variant. First, because every later crate follows the pattern and it is expensive to retrofit. |
| `ShimManager` | Does not exist. Today there is an owned, non-clonable `Shim` that the caller must track itself. Adds: tracking many shims, many tasks per shim, grouping observed from the bootstrap address rather than chosen, dead-shim detection on connection close, `remove` and `shutdown_all`, typed signals and exit status. |
| Lazy construction | `ShimManager::new` performs **no I/O**: no state directory walk, no bundle read, no connect. Recovery runs once, idempotently, on the first `start`, `get` or `list`, and its report stays retrievable. |
| Shared processes | Configurable stores alongside the namespaced one, well-known ids, and support for a process reporting `protocol: "grpc"` — which has no task client, so tracking, liveness and shutdown cannot run through the task API. Covered below. |
| containerd supervisor | Supervises containerd. Spawns it, waits for readiness, reports its endpoint and version, answers whether it is idle, and shuts it down cleanly on request. Speaks gRPC so the manager does not have to. |
| Upstream: idle detection and clean shutdown in containerd | A supervised containerd needs to answer "is anything still using me" and to be brought down cleanly on demand. Neither exists today. Covered below. |
| Lazy connection | `containerd-client` connects eagerly today, so constructing a client fails if containerd is not running. It moves to a lazy channel; the dial happens on the first RPC. |
| Client ergonomics | A namespace interceptor, so callers are not wrapping every request by hand, and lease handling so a snapshot prepared for `run` survives until it is used. |
| Event receiver | Serves the shim-facing event service into a caller-supplied sink. A receiver, not a bus: no subscriptions, no topic filtering, no fan-out, because nothing consumes them. Needed for OOM, out-of-band exits, and conformance. |
| Event service namespace, upstream | Everything else a shim speaks lives under `api/runtime/`. The service it calls back into to publish events is `containerd.services.events.ttrpc.v1.Events`, under `api/services/`. A runtime that is explicitly not a containerd service should not have to serve an API named as one. Propose a runtime-namespaced equivalent, keeping the existing name working. |
| Conformance suite | `containerd-shim-test`, driving the process manager rather than a hand-rolled client, so it is the manager's integration test and the conformance tool at once. Supersedes nerdbox's `shimtest`; roughly 40 scenarios, ported incrementally, with shim-specific extensions behind feature gates. Run against the Go runc-v2 shim, the Rust shim in this repo, and nerdbox. |

Exec and additional processes are a second pass within this phase. They need a
process handle with the same lifecycle as a task, and folding it in before the
container manager exists is guesswork.

#### Why lazy is a requirement, not a preference

A daemonless CLI constructs both clients on every invocation, including
a command that only prints help. Eager construction makes the cost of talking to
containerd, and the cost of walking a state directory full of bundles, apply to
commands that do neither. It also moves failure to the wrong place: a client
that cannot be built reports "containerd is not running" for a command that was
never going to contact it.

Recovery is a side effect of the first question that needs an answer, not a
step a caller remembers to perform.

#### Shared and per-instance processes

The process manager drives two things that differ only in what they host and where
they live.

A **container bundle** lives under the namespaced state directory, is addressed
by a generated container or sandbox id, and hosts tasks over ttrpc.

A **shared process** lives under a store shared by every caller
on the host, is addressed by a well-known id rather than a generated one, and
supervises a service instead of hosting tasks. There is one instance per host
per id, by convention rather than by locking: independent callers converge on
the same bundle because they were configured with the same directory and use the
same id, and lazy recovery makes the second caller join the first.

Everything else is the same — bundle layout, bootstrap handshake, persisted
state, reattachment, orphan cleanup — which is the point. Supervising a
dependency costs one shim binary, not a second lifecycle mechanism.

In the target architecture nothing needs one, because the dependencies are gone.
Phase 1 is where it matters, and containerd is the first and so far only system
shim.

#### containerd as a managed process

Phase 1 depends on containerd. Managing it this way changes that dependency from a
service the host must install and manage into one the library starts on demand
and shares.

**One instance, found by convention.** Callers share a global configuration
naming a shared store. The containerd supervisor takes a well-known id within
it, so independent processes converge on the same bundle without coordinating.
Lazy recovery does the rest: the second caller walks the same directory, reads
`bootstrap.json`, and joins the running instance. There is deliberately no
per-caller instance and no way to ask for one — a second containerd on the same
state would be a correctness problem, not a convenience.

**The shim binary is the protocol adapter.** The bootstrap result reports
`protocol: "grpc"` and containerd's socket, which the manager hands to
`containerd-client` and never speaks itself. Anything that requires talking to
containerd to make a lifecycle decision — is it idle, bring it down cleanly —
is done by the shim binary, which does speak gRPC, invoked through the binary
lifecycle the manager already uses.

That division is what makes `protocol: "grpc"` workable. The manager supervises
services whose protocol it does not implement, because the shim binary is
responsible for translating between the two. containerd can also serve its API
over ttrpc, so this can move to `ttrpc` later for consistency without changing
the shape.

**Liveness and version travel in extensions.** With no task API there is no
`Connect`, which is otherwise the only way to learn a shim's pid. So the
bootstrap result carries what the manager and the caller need, as extensions
defined alongside the shim:

- **The pid of the supervised process**, so liveness is a pid check plus
  transport reachability rather than an RPC the manager cannot make.
- **The containerd version**, so a caller can assert a minimum and force a
  restart to upgrade, rather than failing later against a daemon that is too
  old.
- **The identity of the configuration it was started with**, so a caller whose
  requirements differ from the running instance's finds out instead of silently
  getting the wrong one. This matters precisely because there is only ever one
  instance.

**Shutdown is the open problem, and it is partly upstream.** The manager's usual
rule — a shutdown request is ignored while a shim still owns containers — has
nothing to bite on, because a supervised service owns no tasks. So the policy belongs
to the shim and the detection belongs to containerd.

The safety property that makes this tractable: **stopping containerd does not
stop containers.** Runtime v2 shims are independent processes and containerd
reattaches to them when it comes back, so bringing the service down, upgrading
it, and starting it again leaves running workloads alone. That is what makes the
version assertion above worth acting on.

Three things are needed, in rough order of difficulty:

1. **Forced shutdown, cleanly.** For an upgrade, or a caller that wants the
   service gone. Driven through the binary lifecycle, escalating if the service
   does not exit, with the bundle removed afterwards.
2. **Idle shutdown.** Exit some grace period after the last client disconnects,
   provided nothing is running. This is the behaviour that makes an on-demand
   service acceptable rather than a leak.
3. **Idle detection in containerd.** Neither "no running containers" nor "no
   connected clients" is something containerd tracks for this purpose today, and
   the second is subtle: a caller holding a lazy gRPC channel keeps a connection
   open without using it, so connection count alone is the wrong signal. This is
   upstream design work, and phase 1 should propose it rather than approximate
   it locally.

Only the first is fully ours, and phase 1 is not blocked on the other two: a
supervised containerd that only ever stops when asked is already better than one
the host has to install. Idle shutdown is what makes it good, and it lands when
containerd can answer the question honestly.

**The mechanism is general; the programs are not.** This is not a way to
daemonise an arbitrary process. Each one has a defined purpose, a well-known id
and its own bootstrap extensions, starting with containerd's. Generalising far
enough that a shim can be described rather than written comes after phase 2, once
there is a second one to generalise from.

**It is also the strongest conformance target available.** A shim that hosts no
containers, reports a protocol the manager does not speak, and has no task
service at all proves the manager assumes nothing about what a shim is for. If
the containerd supervisor works, the abstraction is real.

#### Traps that must be handled

Each of these fails silently or misleadingly.

- **The runtime must use its own `-address` and state directory.** A shim
  hashes `-address` into its socket name, so sharing containerd's would collide,
  and containerd would attempt to reattach to the runtime's shims on restart.
  The consequence is worth stating plainly: tasks started this way will not
  appear in `ctr tasks ls`.
- **`publish-binary` defaults to the current executable.** Left alone, a shim
  re-executes the calling program to publish events. It has to be set
  deliberately.
- **A snapshot prepared over gRPC can be collected** between `create` and `run`
  unless a lease is held or the container record names it.
- **Two callers can start the same shared process at the same moment.** The program
  has to win or lose atomically and return the winner's address either way,
  exactly as runc-v2 does when it groups containers. The manager cannot arbitrate
  this, because the racing callers are separate processes.
- The remaining shim interop traps — the log FIFO, stdio FIFO ordering,
  `io_uid`/`io_gid`, bootstrap parameter matching — are recorded in
  [Interop notes](daemonless-runtime.md#interop-notes).

#### Done when

The conformance suite passes against all three shims. A shim that dies mid-run
is detected and cleaned up without leaking a bundle. Every shim running before a
restart is recovered after one. An image pulled from a registry runs on a rootfs
prepared by containerd's snapshotter, with the task never touching containerd's
Tasks service. A caller distinguishes a missing task from an unreachable shim
without reading message text.

For the supervised containerd: with no containerd running, a pull starts one and
completes, and a second caller in another process joins it rather than starting
another. A
caller that requires a newer containerd than the running instance detects it
from the bootstrap extension, brings the service down and back up, and the
containers that were running are still running afterwards. When the shim is
deleted the supervised containerd is reaped rather than orphaned.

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

#### New crates

| Crate | Responsibility | State |
|---|---|---|
| `containerd-oci-registry` | Reference resolution, auth, fetching manifests and blobs as streams | prototyped |
| `containerd-content-store` | Immutable blobs by digest: write-verify, read, adopt, sweep | prototyped |
| `containerd-erofs` | tar to EROFS, sparse ext4 volume creation | prototyped, wraps the host tools for now |
| `containerd-image-store` | Image records and tags; drives pull, convert and store; owns the diff ID cache | prototyped |
| `containerd-fs` | The [filesystem abstraction](daemonless-runtime.md#filesystem-abstraction) and its backends | not started |
| `containerd-volume-store` | Creates, finds and deletes volumes; owns the sandbox-scoped layout of per-container `upper` and `work` directories, plus data volumes shared within the sandbox | not started |
| `containerd-sandbox-manager` | Sandboxes, and the containers within them: the runtime spec from the image config, bundle setup, mount descriptors | not started |

Container management sits inside the sandbox manager rather than in a crate of
its own. A container requires an existing shim and sandbox, and a separate crate
would either duplicate that ownership or invite the container path to create
them implicitly — which would give shim lifecycle two owners and make shutdown
responsibility ambiguous. The convenience belongs in the CLI.

#### Scope — the image path

Four tracks, independent of each other and of phase 1, so they can start early
given capacity:

| Track | Work |
|---|---|
| A | Registry client: reference resolution, auth, streaming fetch, mirrors and host configuration. |
| B | EROFS: a userspace layer and an uncompressed writer, contributed upstream in `erofs/erofs-rs` rather than as a fifth clean-room implementation. Compressed reading is deliberately excluded. |
| C | ext4: format, and create directories without mounting. |
| D | The filesystem abstraction, landing with a local-directory backend and an EROFS backend together. An abstraction with one implementor is indirection, not abstraction. |

Then, on top: the content store, the image store, manifest rewriting, and the
pull pipeline.

Conversion produces a new image. Layer descriptors become EROFS blobs, the
config's diff IDs become those digests, the platform gains the `erofs` OS
feature, and an annotation records what it was converted from. The result is an
ordinary OCI image whose layers happen to be EROFS, not a private on-disk
format — which is what collapses the distribution format and the local format
into one thing. Details in
[Storage model](daemonless-runtime.md#storage-model).

Because an image is addressed by the digest of its own manifest, conversion has
to be reproducible: the superblock UUID and build timestamp must be pinned,
both of which `mkfs.erofs` randomises by default.

Track B is the one item on the critical path that depends on another project.
If upstream review stalls, the fallback is to build behind the same traits here
and offer it later; the trait boundary already exists, so the decision costs
nothing architecturally.

#### Scope — the run path

The volume store creates, finds and deletes volumes over the ext4 crate.
Volumes outlive the sandboxes that use them, so they have their own lifecycle,
and sparseness makes the nominal size nearly free.

The sandbox manager creates a sandbox in a shim, given a volume, and creates
containers within it: the runtime spec from the image config — including
resolving a named user by reading the image through the filesystem abstraction —
bundle setup, and mount descriptors.

It **describes** the overlay; it never sets it up. That distinction is the whole
point, because setting it up would mean mounting on the host. The descriptor
list names the volume, the EROFS layers bottom-up, and an overlay with `mkdir`
transforms for the upper and work directories, with placeholders that resolve to
wherever the shim put each mount. Layout in
[Mount descriptors](daemonless-runtime.md#mount-descriptors).

The one dependency that is not ours: nerdbox today assembles a member
container's rootfs on the host and shares it over virtiofs, which needs host
mounting. The sandbox API becomes usable once that moves into the guest. The
task API works throughout, so this affects when sandboxes work, not whether
containers run.

#### Done when

Pulling, listing and pruning images use only the new crates, with no
`mkfs.erofs` on the host. An image pulls from at least two registries. The same
input yields the same manifest digest on a different machine. A registry serving
content that does not match its digest is rejected. `prune` removes exactly the
blobs no image references.

An image runs on nerdbox from EROFS layers over an ext4 volume, with the runtime
performing no mount and no other privileged operation, and the container's exit
status reaching the caller. Pull and run work end to end with no
daemon of any kind.

### After phase 2

Phase 2 is the target architecture. What follows is about how it plugs into
something larger, and its scope is set by the second consumer rather than
guessed at by the first. It is a map of the open questions, not a plan.

| Work | Notes |
|---|---|
| ext4 to EROFS snapshotting | Take a directory out of a volume and convert it into a layer, mounting neither. Lands here because it needs ext4 *read*, which phase 2 does not cover, and the EROFS writer, which it does. |
| Seam review | `FileSystem` and `EventSink` exist because they solved a problem, not because they were designed as extension points. Deciding which are load-bearing enough to stabilise is its own exercise. |
| Credential providers | Registry auth is a callback in phase 2 with one implementation. A second consumer will want their own. |
| Daemon mode | For callers that cannot embed a library. Open whether it serves containerd's API, a new one, or none. |
| Coordination | If more than one process uses the same store, something has to own it. Whether that is a lock, a daemon, or a partition depends on where this is integrated. |
| Describable supervisors | Phase 1 writes one supervisor by hand. A second would show which parts are shared — start-or-join, readiness, idle detection, version reporting — and whether one can be described rather than written. Not before then. |

Coordination has a partial answer already. The shared-process pattern from phase 1
is one process supervising a shared dependency on behalf of many callers, found
by convention rather than by a registry — which is the same problem the store
poses, with the answer being a shim rather than a lock. Whether that generalises
from a service to a store is exactly the open question.

Snapshotting is worth calling out because it appears to invert an earlier
argument. The snapshotter *model* is rejected for tying every container to an
implicit commit, which is what welds images to containers. Snapshotting a
directory into a layer as an *explicit* operation is a tool, not an
architecture: nothing depends on it, nothing is shaped by it, and the filesystem
abstraction makes it small once both halves exist.

## Across both phases

**Cross-platform support is part of each phase, not a phase of its own.**
Nothing is done until it works everywhere it claims to. Two consequences: the
crates currently shell out to `mkfs.erofs` and `mkfs.ext4` and the target is native
Rust for both, since neither tool is a given off Linux; and the parts that look
most portable, such as spawning a shim and wiring up stdio, hide the most
platform-specific handling.

**Conformance is the deliverable, not a test file.** Phase 1 ships a shim
conformance suite, phase 2 proves registry and conversion equivalence against
real registries and a mock one, and proves the mount descriptors are realisable
by a shim that acts on them. Each phase is defined by what it can demonstrate,
not by what it has written.
