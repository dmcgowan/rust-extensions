# Process manager — proposed interface

The public API for `containerd-process-manager`, for review. It supersedes the
prototype API, which was shaped by getting a single containerd shim working
rather than by managing processes in general.

## What this manages

A manager for out-of-process dependencies. It starts a program, which
daemonises itself and reports back where it listens and what it can do; the
manager tracks what it started, reattaches after its own restart, notices when
something dies, and shuts things down cleanly.

Three properties, and nothing more:

- **Processes self-daemonise.** The manager runs a binary; the binary forks a
  daemon and exits.
- **Processes negotiate capabilities.** The manager offers typed configuration;
  the process answers with what it supports.
- **Processes listen on a socket for RPC.** The reply names an address and a
  protocol.

containerd's bootstrap contract already specifies all three, and nothing used
it as a general mechanism. This does.

**A `Process` is whatever came back, and every one is managed identically.**
There is no kind and no variant. What a process *is* lives one layer up:
`Shim::bind` takes a process and gives back containerd's task API, and fails
cleanly on a process that does not serve one. A supervised daemon, a plugin or
a driver would bind their own interface the same way.

Throughout this document, **shim** means specifically a containerd shim: a
managed process that hosts containers and serves the task API.

Everything here is informed by the prototype, and the departures from it are
called out with the reason.

## What changed and why

| Prototype | Draft | Reason |
|---|---|---|
| `Shim::spawn(&bundle, id, &config)` | `manager.start(StartRequest)` | The id was passed separately from the bundle that already knew it, so the two could disagree. The manager now owns config and state. |
| Caller holds the only `Shim` | Manager tracks them; `Process` is a cheap handle | A runtime has to answer "what is running" after a restart. Nothing could. |
| One shim, one container | A shim bound to a `Process` hosts many `Task`s | Shims group containers — runc by annotation, nerdbox by sandbox. The prototype could not express it. |
| `cleanup()` free function | the manager reconciles on first use | Orphan cleanup is part of recovery, not something a caller remembers to call. |
| `Error::Ttrpc(..)`, stringly | `Error::kind() -> ErrorKind` | Callers cannot branch on a shim's failure without matching strings. This is the "error translation" work. |
| `u32` signals, `i32` versions, `u32` statuses | `Signal`, `ProtocolVersion`, `ExitStatus` | Passing 9 where 137 is meant compiles fine today. |

## Errors

A shim answers over ttrpc with a `google.rpc.Status`, whose code containerd
derives from its own `errdefs`. Translating that into a stable taxonomy is what
lets a caller branch on *what went wrong* rather than on message text.

```rust
#[non_exhaustive]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// No such shim, task or process.
    NotFound,
    /// The id is already in use.
    AlreadyExists,
    /// The request could not be satisfied in the current state, such as
    /// starting a task that has already exited.
    FailedPrecondition,
    InvalidArgument,
    PermissionDenied,
    /// The shim is gone or unreachable. Retrying may help; reattaching will
    /// not.
    Unavailable,
    /// The shim does not implement the operation. Distinct from a failure:
    /// callers use it for feature detection.
    Unimplemented,
    DeadlineExceeded,
    /// A protocol or bookkeeping fault on our side.
    Internal,
}

pub struct Error { /* kind, context, source */ }

impl Error {
    pub fn kind(&self) -> ErrorKind;
    /// The shim's own diagnostic, where it gave one. Preserved verbatim
    /// because it is usually the only useful part.
    pub fn shim_message(&self) -> Option<&str>;
}

pub type Result<T> = std::result::Result<T, Error>;
```

`ErrorKind` is `#[non_exhaustive]` so codes can be added without a breaking
change.

## Manager

```rust
pub struct ManagerConfig {
    /// Persistent state, conventionally under /var/lib. Holds work dirs.
    pub root_dir: PathBuf,
    pub namespace: String,

    /// Where process state lives. A manager may have several; a start request
    /// picks one by name. See [Stores](#stores).
    pub stores: Vec<Store>,

    /// Passed to shims as `-address`. A shim hashes it into its socket name,
    /// so it must be stable across restarts even though nothing listens on it.
    pub address: String,
    /// Exported as TTRPC_ADDRESS. Shims tolerate it pointing at nothing.
    pub ttrpc_address: String,

    /// Where shims should place sockets. `None` leaves the choice to the shim.
    pub socket_dir: Option<PathBuf>,
    pub log_level: LogLevel,
    pub env: Vec<(String, String)>,
}

pub struct ProcessManager { /* .. */ }

impl ProcessManager {
    /// Records the configuration. Performs no I/O: no directory walk, no
    /// bundle read, no connection. Infallible, so it cannot report a problem
    /// it has not looked for.
    pub fn new(config: ManagerConfig) -> Self;

    /// Start a shim for an instance, or join one that already serves it.
    pub async fn start(&self, req: StartRequest) -> Result<Process>;

    pub async fn get(&self, id: &str) -> Result<Option<Process>>;
    pub async fn list(&self) -> Result<Vec<Process>>;

    /// The report from recovery, running it first if it has not run yet.
    /// Callers that want to inspect or log what was reattached and what was
    /// cleaned up call this; callers that do not never need to.
    pub async fn recovery(&self) -> Result<&Recovery>;

    /// Shut a process down and delete its directory.
    pub async fn remove(&self, id: &str) -> Result<()>;

    /// Shut every tracked process down. Errors are collected, not
    /// short-circuited, so one wedged process cannot strand the rest.
    pub async fn shutdown_all(&self) -> Vec<(String, Error)>;
}
```

### Construction is lazy

`new` does nothing but record the configuration. Recovery — walking the state
directory, reattaching to live shims, cleaning up dead ones — runs **once, on
the first call that needs an answer**: `start`, `get`, `list` or `recovery`.
Subsequent calls reuse the result.

This is a departure from containerd, where `LoadExistingShims` runs at plugin
initialisation. The reason is that a daemon initialises once and a daemonless
caller initialises on every invocation. A CLI that constructs a manager to run
`--help`, or to print an image list, should not pay for a walk of a state
directory full of bundles, and should not fail because one of those bundles is
corrupt.

It also puts failure in the right place. An eager, fallible constructor reports
a recovery problem from a call site that was never going to touch a shim.

Two consequences the implementation has to carry:

- `get` and `list` become `async` and fallible, because the first one may
  perform the walk.
- The guard must be a real once-cell, not a boolean check, so concurrent first
  calls do not both walk and both reattach to the same shim.

### Starting

```rust
pub struct StartRequest {
    /// Becomes the directory name. Chosen by the caller in a per-instance
    /// store; well known in a shared one.
    pub id: String,
    /// The program: a path, a bare binary name, or a runtime name such as
    /// `io.containerd.runc.v2`.
    pub program: String,
    /// Which [`Store`](#stores) to place it in.
    pub store: String,
    /// Written into the process directory as `config.json` when present.
    ///
    /// A containerd shim reads it during startup to decide which process a
    /// container belongs to, so for those it is effectively required. `None`
    /// means the process needs no configuration file. It was `Vec<u8>` in the
    /// first draft, which made an OCI spec a precondition of starting anything
    /// at all.
    pub config: Option<Vec<u8>>,
    /// Typed configuration, delivered as a bootstrap extension.
    pub options: Option<Any>,
    /// Which bootstrap protocol to speak.
    pub protocol: BootstrapProtocol,
    /// Refuse to join an instance older than this. Only meaningful in a shared
    /// store, where there is something to join.
    pub require: Option<VersionRequirement>,
}
```

**One request shape for everything.** A containerd shim, a supervised daemon, a
plugin and a driver all take this path and come back as the same type. What a
process turns out to be is not something the manager needs to know, and nothing
here says it.

**The protocol is the whole launch contract**, not only the payloads: it decides
the argv, the environment, what goes on stdin, and how to read what comes back.

```rust
#[non_exhaustive]
pub enum BootstrapProtocol {
    /// Send containerd's `BootstrapParams`, and accept whichever reply shape
    /// arrives. The default, and the right answer almost always.
    Auto,
    /// containerd 2.3 and later. Refuses an older reply shape.
    ContainerdV3,
    /// Before 2.3: an `Any` of options in, a bare socket address out.
    ContainerdLegacy,
}
```

Closed for now. Opening it into a trait later is additive; narrowing a public
trait afterwards would not be.

**Grouping is observed, not decided.** A program may group work itself —
runc by the `io.containerd.runc.v2.group` annotation, nerdbox additionally by
sandbox id — and they signal the outcome by returning an address that is
already in use. So `start` compares the bootstrap address against tracked
processes
and joins an existing one rather than recording a duplicate. The manager cannot
choose the grouping; putting a `group` field in `StartRequest` would imply
otherwise.

### Recovery

```rust
pub struct Recovery {
    /// Processes that answered and are now tracked.
    pub recovered: Vec<Process>,
    /// Directories whose process was gone. Already cleaned up.
    pub cleaned: Vec<String>,
    /// Directories that could not be recovered or cleaned, left in place for
    /// inspection rather than deleted.
    pub failed: Vec<(PathBuf, Error)>,
}
```

Recovery walks every store, reads each directory's `bootstrap.json`, reconnects,
and probes for liveness. A process that does not answer gets the binary `delete`
call and has its directory removed. Failures are reported rather than thrown,
because one corrupt directory must not prevent recovering the rest.

Recovery is also what makes a shared store work: a second caller joins a running
instance by walking the same directory, not by being told about it.

## Stores

A manager keeps process state in one or more **stores**, and a start request
picks one by name. Which store a process goes in is a placement decision; it
does not change what the process is, or how it is managed afterwards. There is
deliberately no kind on the handle.

```rust
pub struct Store {
    /// How a `StartRequest` refers to it.
    pub name: String,
    pub dir: PathBuf,
    /// Directories are `<dir>/<namespace>/<id>` rather than `<dir>/<id>`.
    pub namespaced: bool,
    /// Starting an id that is already running joins it rather than failing.
    pub shared: bool,
}

impl Store {
    pub fn instances(name: impl Into<String>, dir: impl Into<PathBuf>) -> Self;
    pub fn shared(name: impl Into<String>, dir: impl Into<PathBuf>) -> Self;
}
```

| | `instances` | `shared` |
|---|---|---|
| Directory | `<dir>/<namespace>/<id>` | `<dir>/<id>` |
| Ids | chosen by the caller | well known |
| Starting one that runs | an error | joins it |

A shared store is how independent callers converge on one instance of something
without coordinating: the same store, the same well-known id, and the second
caller finds the first. There is no way to ask for a private copy of a shared
id, because a second process over the same state is a correctness problem
rather than a convenience.

Configure as many as the caller needs. Two is the common shape — per-instance
work, and dependencies shared across callers — but nothing in the manager
assumes that number.

## Protocols the manager does not speak

`BootstrapResult.protocol` already allows `grpc`, and a process that supervises
a service will typically report it, handing back the service's endpoint for the
caller to connect to. The manager passes that address through and never dials
it.

This is why the binary lifecycle carries the operations an RPC otherwise would.
The program speaks the supervised service's protocol; the manager speaks only
to the binary.

| Operation | Where the manager speaks the protocol | Where it does not |
|---|---|---|
| Liveness | pid from the bootstrap extension, else `Connect` | pid from the bootstrap extension, plus reachability |
| Learn the pid | `Connect` | the bootstrap extension |
| Graceful shutdown | ttrpc `Shutdown`, which a shim ignores while it owns containers | the binary `shutdown` call, which refuses while the service is in use |
| Forced shutdown | dead-process cleanup | the binary `delete` call |
| Feature and version detection | `ErrorKind::Unimplemented` | the version in the bootstrap extension, asserted before joining |

`Process::probe` hides the difference: it prefers the pid, because every process
can report one, and only falls back to an RPC where there is no pid to check.

**Shutdown policy belongs to the process.** The manager's rule for a shim — a
shutdown request is ignored while containers are still running — has nothing to
bite on for a supervised service, which owns no tasks. Only that service knows
whether it is still in use, and only it can see clients in other processes. So
the manager asks and the process decides.

## Process

A cheap, cloneable handle. Dropping one does not stop anything; the manager owns
the lifetime.

```rust
#[derive(Clone)]
pub struct Process { /* .. */ }

pub struct Endpoint {
    pub address: String,
    /// `ttrpc`, `grpc`, or anything else a process cares to report.
    pub protocol: String,
}

pub struct Capabilities {
    pub metadata: HashMap<String, String>,
    pub mounts: Option<MountCapabilities>,
    pub info: Option<ProcessInfo>,
}

pub struct Liveness {
    pub pid: u32,
    pub version: String,
    /// Present when the process serves something the manager can call.
    pub detail: Option<ConnectInfo>,
}

impl Process {
    pub fn id(&self) -> &str;
    pub fn program(&self) -> &str;
    pub fn store(&self) -> &str;
    pub fn endpoint(&self) -> Endpoint;
    pub fn capabilities(&self) -> &Capabilities;
    pub fn dir(&self) -> &Bundle;

    /// What it reported at start-up, in full.
    pub fn bootstrap(&self) -> &BootstrapResult;

    /// Liveness. Prefers the pid from the bootstrap extension, because every
    /// process can report one; falls back to an RPC where there is no pid.
    pub async fn probe(&self) -> Result<Liveness>;

    /// Ask it to exit. Whether it obeys is its own business, so this is safe
    /// to call unconditionally.
    pub async fn shutdown(&self) -> Result<()>;

    /// Whether it serves a task API. Feature detection for `Shim::bind`, not a
    /// kind: a process that answers `false` is a perfectly good process.
    pub fn serves_tasks(&self) -> bool;
}
```

## Shim

The containerd binding: what a process is when it hosts containers and serves
the task API.

```rust
#[derive(Clone)]
pub struct Shim { /* .. */ }

impl Shim {
    /// Fails with `ErrorKind::Unimplemented` on a process that serves no task
    /// service — which is not an error about the process, only about what the
    /// caller expected it to be.
    pub fn bind(process: Process) -> Result<Shim>;

    pub fn process(&self) -> &Process;
    pub fn id(&self) -> &str;
    pub fn bundle(&self) -> &Bundle;

    /// The mount types and transforms this shim performs itself, if it said.
    /// Mounts it claims must be passed through unresolved.
    pub fn mount_capabilities(&self) -> Option<&MountCapabilities>;

    pub async fn create_task(&self, req: CreateTask) -> Result<Task>;
    pub async fn attach_task(&self, id: &str) -> Result<Option<Task>>;
    pub fn task(&self, id: &str) -> Option<Task>;
    pub fn tasks(&self) -> Vec<Task>;
}
```

Binding is a separate step, and deliberately so. It keeps every containerd
concept off the generic handle, and it moves the failure to the point where the
caller states an expectation rather than to the first task call.

`mount_capabilities` is new. The prototype passed descriptors and hoped; a
caller that knows what a shim realises can refuse a mount nothing will handle,
rather than producing a container with a rootfs that silently is not there.

## Task

```rust
#[derive(Clone)]
pub struct Task { /* .. */ }

pub struct CreateTask {
    pub id: String,
    /// Passed through as given. A shim that declares the matching types and
    /// transforms realises them itself.
    pub rootfs: Vec<Mount>,
    pub stdio: Stdio,
    pub options: Option<Any>,
}

pub struct ExitStatus {
    pub code: u32,
    pub exited_at: Option<SystemTime>,
}

impl ExitStatus {
    pub fn success(&self) -> bool;
    /// The signal that killed it, if it was killed.
    pub fn signal(&self) -> Option<Signal>;
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum TaskStatus { Created, Running, Stopped, Paused, Pausing, Unknown }

pub struct TaskState {
    pub status: TaskStatus,
    pub pid: u32,
    pub exit: Option<ExitStatus>,
}

impl Task {
    pub fn id(&self) -> &str;
    pub fn shim(&self) -> &Shim;

    pub async fn start(&self) -> Result<u32>;
    pub async fn state(&self) -> Result<TaskState>;

    /// Block until the task exits. No timeout: a container may legitimately
    /// run forever, and imposing one would abandon a healthy task.
    pub async fn wait(&self) -> Result<ExitStatus>;

    pub async fn kill(&self, signal: Signal, all: bool) -> Result<()>;

    /// Release the task and report its exit status.
    pub async fn delete(&self) -> Result<ExitStatus>;

    /// Deliver EOF on stdin. Closing the writer is not enough.
    pub async fn close_stdin(&self) -> Result<()>;
    pub async fn resize_pty(&self, width: u32, height: u32) -> Result<()>;
}
```

Exec is deliberately absent from this draft. It needs its own process handle
with the same lifecycle as `Task`, and folding it in before the container
manager exists would be guesswork. It is in phase 1 scope, in a second pass.

## Bundle and stdio

Largely as prototyped; both encode constraints that are otherwise invisible.

```rust
impl Bundle {
    pub fn path(&self) -> &Path;
    pub fn rootfs(&self) -> PathBuf;
    pub fn work_dir(&self) -> &Path;
}

pub struct Stdio {
    pub stdin: Option<PathBuf>,
    pub stdout: Option<PathBuf>,
    pub stderr: Option<PathBuf>,
    pub terminal: bool,
}

impl Stdio {
    pub fn fifos(dir: &Path) -> Result<Self>;
    pub fn output_fifos(dir: &Path) -> Result<Self>;

    /// Open this end of every configured stream. **Call before `create_task`.**
    /// A shim opens each FIFO for writing, which blocks until a reader exists,
    /// so an unattached stream hangs creation rather than failing it.
    pub fn attach(&self) -> Result<Attached>;
}
```

Bundle creation moves inside `ShimManager::start`. A bundle without a shim is
not useful, and separating them let callers create one and forget the log FIFO,
which hangs the shim in a way that looks like a network fault.

## Events

containerd's runtime layer **never subscribes to events**. `core/runtime/v2`
publishes and nothing more: `shimTask.Wait` is a direct RPC, and the only
events the layer itself emits are synthetic `/tasks/exit` and `/tasks/delete`
in `cleanupAfterDeadShim`, fabricated when a shim dies before it could publish
its own. Its dependency on the `exchange` plugin exists for that one path.

Everything else — CRI's monitor, the restart monitor, `ctr events`, external
clients — sits *above* the runtime and consumes the bus. So events are how
containerd tells other components what happened, not how it finds out.

That settles most of the question. Exit status comes from `Task::wait`, and
there are no other components to tell. But three things still need a receiver:

- **OOM.** `Task::wait` reports that a container exited, not that the kernel
  killed it for memory. Nothing else carries `/tasks/oom`.
- **Out-of-band exits.** A task nobody is waiting on can exit, and polling
  `state` to notice is worse than being told.
- **Conformance.** Verifying that a shim publishes correct events *is* part of
  shim conformance — nerdbox's `shimtest` binds a recorder at `TTRPC_ADDRESS`
  and asserts create, start, exit and delete arrive with the right fields.
  Superseding it means implementing the receiver regardless.

So: **a receiver, not a bus.** The manager serves the shim-facing event
service and hands decoded events to a caller-supplied sink. No exchange, no
subscriptions, no topic filtering, no fan-out — none of which has a consumer.

Which service to serve is itself a phase 1 item. Today it is
`containerd.services.events.ttrpc.v1.Events`, the odd one out in the shim
contract: task, sandbox and bootstrap all live under `api/runtime/`, and only
this sits under `api/services/`. Serving a service named as a containerd
service, from something that is explicitly not one, is the wrong shape — so
phase 1 proposes a runtime-namespaced equivalent upstream and this
implementation targets it, keeping the existing name working for shims that
only know it.

```rust
pub trait EventSink: Send + Sync + 'static {
    fn publish(&self, event: TaskEvent);
}

#[non_exhaustive]
pub enum TaskEvent {
    Create { container_id: String, bundle: String, pid: u32 },
    Start { container_id: String, pid: u32 },
    Exit { container_id: String, id: String, pid: u32, status: ExitStatus },
    Delete { container_id: String, pid: u32, status: ExitStatus },
    Oom { container_id: String },
    ExecAdded { container_id: String, exec_id: String },
    ExecStarted { container_id: String, exec_id: String, pid: u32 },
    Paused { container_id: String },
    Resumed { container_id: String },
    /// A topic this build does not know. Kept rather than dropped: a shim may
    /// publish more than we model, and silently discarding it would make the
    /// conformance suite blind to it.
    Other { topic: String, payload: Vec<u8> },
}

impl ProcessManager {
    /// Receive task events from shims, binding a ttrpc server at the
    /// configured `ttrpc_address`.
    ///
    /// Optional. Without it no server is bound, the address may point at
    /// nothing, and shims drop their events after a few retries — which they
    /// are built to tolerate.
    pub async fn with_events(self, sink: Arc<dyn EventSink>) -> Result<Self>;
}
```

Off by default. Publishing is best-effort on the shim side, so a runtime that
only needs exit status should not pay for a server.

## Dead processes

A process can die at any moment, not only across a restart, and the prototype
had no answer for that. containerd registers `ttrpc.WithOnClose` and reacts to the
connection dropping.

The manager should do the same, and on close:

1. run the binary `delete` call and remove the directory;
2. drop the process from tracking;
3. complete any outstanding `Task::wait`;
4. emit a synthetic `Exit` to the sink, if one is registered — matching
   `cleanupAfterDeadShim`, and for the same reason: a consumer that was told a
   task started must eventually be told it ended.

Step 3 deserves a decision. containerd's synthetic event carries exit status
255. Reporting that from `wait` would be indistinguishable from a container
that genuinely exited 255, so `wait` returns `ErrorKind::Unavailable` instead
and the status is reported as unknown. Honest, but it means a caller running a
container to completion has two failure shapes to handle rather than one.

## Not in this draft

- **Exec and additional processes** — second pass, above.
- **An event bus** — the receiver above is in scope; subscriptions, topic
  filtering and fan-out are not, because nothing consumes them.
- **Sandbox API** — `containerd.runtime.sandbox.v1`. Phase 2, and it needs the
  guest-side mount work in nerdbox first.
- **Checkpoint and restore** — out of scope; nerdbox rejects it outright.

## Parity with containerd

Where this draft stands against `core/runtime/v2`, so reviewers can see what is
deliberately absent rather than overlooked.

| | Go | Draft |
|---|---|---|
| Spawn, bootstrap, v2/v3 dispatch | yes | yes |
| `bootstrap.json` persist and reload | yes | yes |
| Track live processes | `NSMap[ShimInstance]` | yes, single namespace |
| Recover every process on restart | `LoadExistingShims`, at plugin init | lazily, on first use |
| Processes that host no containers | not expressible | any process; a shim is one kind |
| Shims reporting `protocol: "grpc"` | specified, no known user | supervised, address passed through |
| Many tasks per shim | yes | yes |
| React to a process dying | `ttrpc.WithOnClose` | yes, added this round |
| Runtime path resolution with cache | yes | yes, added this round |
| Events | publishes synthetic only | receives into a sink |
| Event service namespace | `api/services/ttrpc/events/v1` | proposing `api/runtime/`, phase 1 |
| Error taxonomy | `errdefs` | `ErrorKind` |
| Typed signals and exit status | `uint32` | typed |
| Mount capabilities on the handle | via mount manager | `Shim::mount_capabilities` |
| Exec and additional processes | yes | deferred, phase 1 second pass |
| Pause, Resume, Update, Stats, Pids | yes | deferred, mechanical |
| Sandbox API | yes | phase 2 |
| Checkpoint and restore | yes | out of scope |
| Multiple namespaces | `NSMap` | per-manager namespace |

Three rows are decisions rather than sequencing. Recovery is lazy because a
daemonless caller constructs a manager on every invocation, not once at
start-up. Checkpoint is excluded because nerdbox rejects it outright. A single
namespace per manager matches how a runtime is deployed; supporting several
would thread a namespace through every call for a case that has not come up.

## Open questions

1. **Should `Shim` and `Task` be `Clone` handles, or `Arc`-wrapped explicitly?**
   Cloneable handles read better but hide that the manager owns the lifetime,
   and make it unclear what dropping one means. The alternative is
   `Arc<Shim>` everywhere, which is honest and noisier.

2. **Should `wait` be callable more than once?** containerd caches the exit
   status so a retry after a failed shutdown still reports the original.
   Mirroring that means `wait` returns the cached status on later calls rather
   than erroring, which is friendlier but hides a caller bug.

3. **Is `namespace` per-manager or per-request?** Per-manager here, matching
   how a runtime is actually deployed. Per-request would allow one manager
   across namespaces, at the cost of threading it through every call.

4. **What should `wait` return when the shim dies?** `Unavailable` is proposed,
   over containerd's synthetic 255, because a real container can exit 255. The
   cost is two failure shapes for a caller that just wants an exit code.

5. **Should lazy recovery be escapable?** A long-lived caller may want to pay
   the cost up front and know the outcome before serving anything. `recovery()`
   covers that by forcing the walk, but it is a slightly odd name for "warm up".
   The alternative is an explicit `preload()` that returns nothing, which is
   clearer and one more method.

6. **How does a supervised service report that it is in use?** The binary `shutdown`
   call has to refuse while the service is still needed, which means the service
   must be able to answer "is anything using me". For containerd neither half
   exists yet: it does not track idleness, and "no connected clients" is not the
   same as "no open connections" once callers hold lazy channels. Proposed as
   upstream work rather than approximated locally, but until it lands, forced
   shutdown is the only reliable one.

7. **Should `Shim` expose which kind it is?** Task operations returning
   `Unimplemented` is honest, but a caller writing a `ps` command would rather
   filter than call and discard. A `Shim::hosts_tasks()` predicate is cheap; the
   objection is that it invites callers to branch on kind where they should be
   branching on capability.
