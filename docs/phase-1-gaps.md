# Phase 1 — what implementing it turned up

Written after getting `ctrs run` working, so everything here was hit rather
than predicted. Conformance tests were deliberately out of scope for this pass.

Three things needed a decision. All three are settled, and the settlements are
recorded here rather than in the architecture doc because two of them are
"try it and measure" rather than "this is how it is".

## What works today

Verified end to end, **unprivileged**, inside a user namespace, with the EROFS
snapshotter:

| | |
|---|---|
| `ctrs pull` | containerd's Transfer service, unpacked to EROFS blobs |
| `ctrs run` | image → snapshot → shim → container, exit status propagated |
| `ctrs ps` | recovers shims started by a process that has since exited |
| `ctrs kill`, `ctrs rm` | across process boundaries, via recovery |
| `ctrs --supervise ...` | containerd started on demand by the system shim, and stopped again |

The rootfs, from `/proc/self/mountinfo` during a run:

```
/tmp/.../proof1/mounts/0  ro,nosuid,nodev,relatime - fuse.erofsfuse erofsfuse ro
/tmp/.../proof1/rootfs    rw,relatime - overlay overlay rw,lowerdir=/tmp/.../proof1/mounts/0,upperdir=...
```

An EROFS layer mounted by `erofsfuse` — **no loop device** — with a kernel
overlay stacked on it. Both done by the shim. `ctrs` performed no mount, and
the task never went through containerd's Tasks service.

---

## Settled: EROFS always, and the shim mounts it

**The decision.** EROFS is the snapshotter, not a choice. That makes the one
privileged operation a single well-defined thing — mounting an image — which
the shim performs and the runtime does not.

`ctrs` now defaults to `--snapshotter erofs`, and the supervised containerd's
generated config carries the matching `unpack_config` with the `erofs` differ.
`overlayfs` is still selectable and puts an extraction step back inside
containerd, which is the mount this design exists to remove.

**What this replaced.** The first draft of this document reported unpacking as
an unresolved gap, because containerd's walking differ bind-mounts each
snapshot to extract into it and that needs `CAP_SYS_ADMIN`:

```
failed to extract layer ... failed to mount .../tmpmounts/containerd-mount992798774:
  fstype: bind, err: operation not permitted
```

Choosing EROFS makes that go away rather than solving it: the erofs differ
converts a tar stream straight to an EROFS blob, so there is nothing to
extract and no mount to perform. The gap was an artefact of allowing a
snapshotter that needs extraction.

## Settled: FUSE for now, and measure

**The decision.** Kernel mount first, FUSE fallback, both in the shim. Support
it, measure it, optimise later. The architecture point — that the shim does the
mounting — is what matters, and it holds either way.

Implemented in `crates/shim/src/mount_fuse.rs`:

| Base type | Helper | Layout |
|---|---|---|
| `erofs` | `erofsfuse` | mounts the image file directly, no loop device |
| `overlay` | `fuse-overlayfs` | sources are in the options |
| `ext4`, `ext3`, `ext2` | `fuse2fs` | present, not exercised |

The kernel path is tried first because it is much faster, and which one ran is
logged, because that is the thing to measure. In the run above the kernel
handled the overlay and FUSE handled the EROFS layer — the best available at
each step, without the caller choosing.

**Loop devices are no longer relied on.** `/dev/loop-control` needs privilege a
user namespace does not grant:

```
mounting dependency 0 of type "erofs": open /dev/loop-control error: Permission denied
```

The `loop` option is still honoured where the kernel path can use it, and
`loop` is deliberately **not** in the shim's advertised mount capabilities,
because it is not something this shim can promise. The EROFS image is mounted
from its file instead.

**A volume is a directory, for now.** Unprivileged overlayfs inside a user
namespace works — the run above proves it — so a writable layer needs no
filesystem image and no `mkfs`. That is why `mkfs` is not claimed in the shim's
capabilities either: claiming it would stop containerd creating an image on the
shim's behalf, leaving a mount whose source does not exist. An ext4 volume
becomes interesting when there is a measurement that says the directory is not
good enough.

**Still worth knowing:** `fuse2fs` is not installed on this host, so the ext4
path is unexercised. It is also slow enough that it may never be the right
answer for a writable layer, which is the other reason a directory is the
default.

## Deferred: idle detection

**No decision needed, and none made.** Recording it because the finding is
sharper than the architecture doc predicts, and because the shape of any future
answer depends on it.

The system shim refuses to stop containerd while it is in use, and asks
containerd what it is running to decide. But a container started by `ctrs` is
**not a containerd task** — that is the entire point — so containerd truthfully
reports zero tasks while `ctrs ps` shows one running:

```
ID       KIND     SHIM PID   STATUS     PID
busy1    task     3691933    running    3691969      <- ours
containerd system 3691740    supervising -
--- stop ---
stopped                                              <- containerd said it was idle
```

The doc anticipated that connection counting is the wrong signal once callers
hold lazy channels. This is a stronger statement: for a daemonless runtime,
**task counting is also the wrong signal**, because the tasks that matter are
invisible to the service being asked.

**Why deferring is safe.** Demonstrated in the same run: stopping containerd
did not stop the container. It kept running, `ctrs ps` kept reporting it, and
`ctrs kill` still worked. The failure mode is "containerd stopped earlier than
someone wanted", not "a workload died". That is the property the architecture
doc leans on, and it holds.

Strategies to try, when there is a reason to:

1. The process manager refuses on the caller's behalf, from its own tracked shims.
   Cheap; wrong for a second caller in another process.
2. A caller registers a dependency on the instance for as long as it needs one.
   Correct across processes; a new upstream concept.
3. Nothing, plus a grace period. A supervised service that only ever stops when
   asked is already better than one the host must install.

`--force` is reliable today, which is what the doc predicted.

---

## Shim naming: how flexible, and what to call this

You were right that this is a resolver concern, and it is looser than it looks.

**What containerd actually does** (`pkg/shim/util.go:39`,
`core/runtime/v2/shim_manager.go:402`):

| Runtime name | Resolution | Name constraint |
|---|---|---|
| absolute path | used verbatim, `stat`ed only | **none at all** |
| dotted, e.g. `io.containerd.runc.v2` | last two components → `containerd-shim-runc-v2` | that exact name |
| relative path | **refused** | — |

Two things worth knowing beyond that:

- The mangling uses only the **last two** dotted components, so `runc.v2`
  resolves to the same binary as `io.containerd.runc.v2`. The docs say
  otherwise (`docs/runtime-v2.md:132`); the code is `strings.Split` plus the
  last two parts.
- The socket name does **not** depend on the binary name. It is
  `sha256(containerd's gRPC address + namespace + id)`
  (`pkg/shim/util_unix.go:76`). So naming is free of the socket-collision
  trap entirely.
- One real constraint: a basename containing `shim-runc-v1` or
  `shim-runhcs-v1` gets the **pre-bootstrap** stdin protocol
  (`core/runtime/v2/command.go:120`). Anything else gets `BootstrapParams`.
  So: avoid those two substrings.
- CRI's `runtime_path` bypasses the mangling entirely, and `ctr --runtime`
  documents "runtime name or absolute path".

**So we are not bound to it, and for a system shim the convention says
something untrue.** `containerd-shim-containerd-v1` reads as a shim *for* a
runtime called containerd. Worse, the prefix exists so a containerd daemon can
resolve a runtime name it was handed — and nothing here is ever launched by
containerd. It launches containerd.

**The crate is `containerd-supervisor` and the binary is
`containerd-supervise-containerd`.** The binary says which service it
supervises; the crate is the supervisor itself.

An earlier draft named the crate `containerd-supervise` on the theory that it
held a general mechanism and a second supervised service would be another
binary within it. That was wrong, and checking rather than assuming is what
caught it: of roughly 1450 lines, only about 130 are not containerd-specific.
The state file names, the generated `config.toml`, the readiness probe and the
idleness check all know exactly what they are supervising. The genuinely
reusable half — the `ProcessInfo` extension and the version requirement —
already lives in `containerd-process-manager`, and has to, because the manager
reads a system shim's liveness without depending on whatever supervises it. So
a second supervised service is a second crate.

**Resolution now has three forms** (`ShimConfig::runtime_binary`), matching
containerd and extending it by one:

- **absolute path** — verbatim, as containerd does.
- **dotted name** — mangled, as containerd does, last two components.
- **plain binary name** with no dots and no separators — looked up on `PATH`.

The third is the extension. containerd rejects a name with fewer than two
dotted components, which forces every shim binary to carry the
`containerd-shim-` prefix whether or not it hosts containers. It is strictly
more permissive, so it cannot change the meaning of anything containerd
accepts.

**A relative path is now refused**, where the prototype accepted it. containerd
refuses it too, and here the reason is sharper: a shim runs with the bundle as
its working directory, so `./my-shim` resolved against the bundle rather than
the caller — a missing-binary error naming a directory the caller never chose.

### On containerd supporting a shim mode directly

Worth pursuing, and it is the better end state. Two facts:

- **There is no precedent for a shim mode.** containerd's subcommands are
  `config`, `publish` and `oci-hook` (`cmd/containerd/command/main.go:127`).
  Nothing reads `BootstrapParams`; that is exclusively the shim side. The only
  supervised-looking thing is Windows SCM's hidden `--run-service`.
- **There is precedent for containerd-as-a-helper.** `containerd publish` is
  already a short-lived non-daemon mode that shims exec via `-publish-binary`.
  So "the containerd binary has modes other than the daemon" is established,
  and `containerd shim-start` would extend a pattern rather than invent one.
- **There is no socket activation.** No `LISTEN_FDS` anywhere; the `activation`
  package of `go-systemd` is not even vendored. So on-demand start has no
  existing mechanism to build on, which is part of why a separate supervisor
  binary is the cheap way to prototype it.

The strongest argument for doing it in containerd is not tidiness, it is
**gap 3**: if the process deciding shutdown is the process that knows its own
client state, idle detection becomes answerable instead of approximable. The
counter-argument is that it makes containerd a *server* of the bootstrap
protocol, of which it is currently only ever a client — that inverts a
relationship, and is worth doing deliberately rather than incidentally.

Recommendation: keep the separate binary for now, since it needs no upstream
change and proves the shape; propose `containerd shim-start` upstream once
there is a second system shim to generalise from and a real answer to gap 3.

---

## Fixed on the way

Each was the Rust shim implementing an older version of the shim contract than
containerd 2.3 speaks. All were blocking `ctrs run`.

### The bootstrap protocol was not implemented

`containerd-shim-runc-v2-rs` read stdin as the pre-2.3 `Any<Options>` and
answered with a bare address. Given `BootstrapParams` it failed to decode:

```
io.containerd.runc.v2-rs: Protobuf(Error(WireError(UnexpectedWireType(EndGroup))))
```

Now in `crates/shim/src/bootstrap.rs`, with the older protocol still working.
The two payloads are ambiguous on the wire — both begin with a
length-delimited string — so they are told apart the way containerd specifies:
`instance_id` and `namespace` must match the `-id` and `-namespace` flags.

The more interesting half: stdin was being read **twice**, once in `bootstrap()`
and again in `set_cgroup_and_oom_score`. Stdin can only be drained once, so
whichever read came second saw nothing. That was already a bug before the
protocol change made it fatal.

### A shim reporting version 3 must answer on the v3 service name

The Rust shim registered only `containerd.task.v2.Task`, so it started, bound
its socket, reported version 3, and rejected every call:

```
shim rejected the request: containerd.task.v3.Task service does not exist
```

`crates/shim/src/asynchronous/task_v3.rs` serves both names from one
implementation. The messages are byte-identical, so it is a re-encode rather
than a second implementation.

### A missing event receiver killed the shim

`TTRPC_ADDRESS` is documented as something a shim tolerates pointing at
nothing, and publishing is best-effort once running. But `RemotePublisher::new`
connected eagerly and its failure was fatal, so the shim exited **before
binding its own socket** — and the caller saw an unreachable shim rather than a
missing endpoint. Now best-effort, reconnecting through the retry path that
already existed.

### Mount transforms were not implemented, and a mount list was treated as a set

containerd 2.3 snapshotters return descriptors with transform prefixes:

```
[0] type="erofs"                source=".../layer.erofs"  options=["ro","loop"]
[1] type="format/mkdir/overlay" source="overlay"          options=[..., "lowerdir={{ mount 0 }}"]
```

**The transforms.** `format` substitutes `{{ mount N }}`, `{{ source N }}`,
`{{ target N }}` and `{{ overlay S E }}`; `mkdir` creates the directories an
`X-containerd.mkdir.path` option names and strips those options. In
`crates/shim/src/mount_transform.rs`, following `core/mount/manager` — left to
right, `format` first, and an unknown prefix ends the chain rather than
erroring.

**The list.** The shim mounted *every* descriptor onto the rootfs in turn. Only
the last is the rootfs; the earlier ones are dependencies, mounted under
`<bundle>/mounts/<i>` so a later `{{ mount N }}` can refer to them. Treating
the list as a set stacked the layers on top of each other and left the
container rooted at the last layer alone — a container that starts with most of
its filesystem missing.

### containerd cannot chown its own socket unprivileged

```
failed to get listener for main ttrpc endpoint:
  chown .../c.sock.ttrpc: operation not permitted
```

containerd chowns its sockets to `grpc.uid`/`grpc.gid`, which default to 0. The
generated config sets them to the calling user. The message names a `chown`
rather than the setting that asked for it, which is why this took longer to
place than it should have.

### containerd only unpacks for snapshotters it is configured for

```
unable to initialize unpacker: no unpack platforms defined
```

which names neither the snapshotter nor the setting that would allow it. The
generated config now carries `unpack_config` for `erofs` (with the `erofs`
differ), `native` and `overlayfs` on the host platform.

### A recovered shim did not know what it was running

Reattaching to a shim is not the same as knowing which tasks it hosts, and the
task set is per-process — so every `kill` or `ps` after a restart reported the
task missing while it was running perfectly well. Recovery now asks the shim
about the bundle's id, and `Shim::attach_task` exposes the same question, which
is what any process that did not create the task has to do.

---

## Known limitations of this pass

- **No dead-shim callback.** ttrpc-rust has no equivalent of Go's
  `ttrpc.WithOnClose`, so a shim's death is noticed when something next asks it
  a question rather than the moment its connection drops. The effect is the
  same, the timing is not: `Task::wait` reports `Unavailable`, the shim is
  marked dead, and the manager reaps it on its next walk.
- **No event receiver.** Nothing serves the shim-facing event service, so
  `/tasks/oom` and out-of-band exits are not observed. Exit status comes from
  `Task::wait`.
- **No exec.** Deferred to the second pass within phase 1, as planned.
- **`fuse2fs` untested**, and not installed here. The ext4 path exists and has
  not run.
- **The kernel EROFS path is untested.** It needs either a block device or a
  loop device, and this host has neither passwordless `sudo` nor loop access in
  a user namespace. The FUSE path is what ran in every result above.
- **`ctrs` uses its own address and state directory**, so tasks it starts do
  **not** appear in `ctr tasks ls`. Deliberate: sharing containerd's `-address`
  would make containerd try to reattach to our shims. Worth repeating because
  it looks like a bug the first time.

## Interfaces that changed and need review

| Crate | Change |
|---|---|
| `containerd-process-manager` | Replaced. `Error`/`ErrorKind` taxonomy, `ShimManager`, `Shim`/`Task` handles, typed `Signal`/`ExitStatus`/`TaskStatus`. The prototype's `Shim::spawn` is now internal. `runtime_binary` is fallible and refuses relative paths. |
| `containerd-client` | Added `connect_lazy`, `Client::lazy`, `Client::with_namespace`, `Namespace`. `Client` became `Client<T = Channel>`, which is source-compatible. |
| `containerd-shim` | `StartOpts` gained `bootstrap`. `Shim::mount_capabilities` added with a default. `RemotePublisher::process_queue` takes `Option<Client>`. `cgroup::set_cgroup_and_oom_score` takes the options rather than reading stdin. New `bootstrap`, `mount_transform` and `mount_fuse` modules; `socket_address_in`; `util::{mount_all, umount_all, unmount_point}`. |
| `containerd-supervisor` | New crate, shipping the `containerd-supervise-containerd` binary. |
| `ctrs` | New crate, not published. |

The `containerd-shim` changes are breaking for anyone implementing the `Shim`
trait or constructing `StartOpts`. All of them exist because the crate was
implementing an older shim contract than containerd currently speaks.
