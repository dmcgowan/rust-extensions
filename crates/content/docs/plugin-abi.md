# Plugins loaded as libraries: design

A containerd plugin can run inside containerd as a shared library, built in
any language that exports a C ABI, on Linux, macOS and Windows. containerd
loads the library, initializes the plugin with its configuration, and talks
to it over a connected stream with the API a proxy plugin of the same type
serves. The type's existing proxy client is the containerd side: a content
store loaded this way is used through `proxy.NewContentStore`, as a proxy
plugin's is.

A library can provide plugins of several types, such as a content store and
a snapshotter which share state. It describes them, and containerd registers
each one it has a client for. Installing them is copying the library next to
containerd's executable, with no Go code specific to the library.

This document defines the ABI, how the two sides handle errors, lifecycle and
logging, how containerd discovers libraries, and where each side is
implemented. The content store is its first implementation.

## Contents

1. [Model](#1-model)
2. [ABI](#2-abi)
3. [Errors](#3-errors)
4. [Lifecycle](#4-lifecycle)
5. [Threads and process state](#5-threads-and-process-state)
6. [Logging](#6-logging)
7. [Configuration](#7-configuration)
8. [Discovery](#8-discovery)
9. [Rust implementation](#9-rust-implementation)
10. [Go loader](#10-go-loader)
11. [Testing](#11-testing)

## 1. Model

```mermaid
graph LR
    subgraph Containerd["containerd process"]
        direction LR
        Loader["Go loader"]
        Content["content proxy client"]
        Snapshots["snapshotter proxy client"]
        subgraph Library["plugin library"]
            direction TB
            ContentPlugin["content plugin"]
            SnapshotPlugin["snapshotter plugin"]
            Shared["state shared by the library"]
            Writer["log writer thread"]
        end
    end

    Loader -->|"describe, init, connect, close"| ContentPlugin
    Loader -->|"describe, init, connect, close"| SnapshotPlugin
    Content -->|"TTRPC or gRPC, connected stream"| ContentPlugin
    Snapshots -->|"TTRPC or gRPC, connected stream"| SnapshotPlugin
    ContentPlugin --- Shared
    SnapshotPlugin --- Shared
    Writer -->|JSON lines, pipe| Loader

    %% Styles: containers
    style Containerd fill:#E5F2FC,stroke:#1D63ED,color:#00084D
    style Library fill:#f8fbff,stroke:#9fc5e8,color:#00084D

    %% Styles: nodes
    style Loader fill:#fff,stroke:#0DB7ED,color:#384D54
    style Content fill:#fff,stroke:#0DB7ED,color:#384D54
    style Snapshots fill:#fff,stroke:#0DB7ED,color:#384D54
    style ContentPlugin fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style SnapshotPlugin fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Shared fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Writer fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
```

- **The C functions only manage plugins and connections.** Every plugin
  operation goes over a connection, in the plugin type's protobuf API. The C
  ABI is therefore the same for every plugin type, and the containerd side
  reuses the proxy clients.
- **Each type is a plugin of its own.** containerd initializes it with its
  own configuration, connects to it, and closes it, as for a plugin of that
  type built into containerd. Plugins of one library share state as the
  library chooses, inside the library.
- **A connection is a stream the host hands in:** one end of a socket pair
  on Linux and macOS, of a named pipe on Windows. The host keeps the other
  end. Only the process can reach either end.
- **A library describes its plugins before initializing any:** their types,
  their ID and their protocol. That is all containerd needs to register
  them, and each type has a client containerd already knows (§10).
- **The library never calls into the host.** Calls go from host to library
  only. Logging and connection data flow back over handles.

## 2. ABI

Every library exports the same symbol names. The host looks each up on the
library's own handle. Several plugin libraries can then coexist in one
process.

```c
typedef struct containerd_plugin containerd_plugin;

// A handle to a stream the host passes to the library, which owns it from
// the call on, even when the call fails: a file descriptor on Linux and
// macOS, a HANDLE on Windows.
typedef intptr_t containerd_plugin_handle;

// Returns the ABI version the library implements, 1.
uint32_t containerd_plugin_abi(void);

// Writes the library's description to info, a JSON object (below), setting
// *info_len to its length. When info is too small, returns OutOfRange and
// sets *info_len to the length needed. Starts no thread, opens nothing, and
// returns the same description at every call.
int containerd_plugin_describe(char *info, size_t *info_len,
                               char *err, size_t err_len);

// Sends the library's log at level ("error", "warn", "info", "debug",
// "trace") to log, the writing end of a pipe (§6). The first call in a
// process takes effect; a later one fails with FailedPrecondition. Records
// before it are discarded.
int containerd_plugin_log(containerd_plugin_handle log, const char *level,
                          char *err, size_t err_len);

// Initializes a plugin of type, one of the types the library describes,
// from config, a JSON object (§7). On success sets *out and writes the
// plugin's exports to exports, a JSON object of strings, setting
// *exports_len to its length. When exports is too small, nothing is
// initialized, the call returns OutOfRange and *exports_len is the length
// needed.
int containerd_plugin_init(const char *type, const char *config,
                           containerd_plugin **out,
                           char *exports, size_t *exports_len,
                           char *err, size_t err_len);

// Connects the plugin to conn, a connected stream (§4): the plugin serves
// its type's services on it. target selects what is served; "" is the
// plugin's default, and other values are defined by the library. Returns
// once serving has started.
int containerd_plugin_connect(containerd_plugin *p,
                              containerd_plugin_handle conn,
                              const char *target, char *err, size_t err_len);

// Stops serving every connection of the plugin and releases it (§4). The
// handle is invalid afterwards, whether or not the call fails.
int containerd_plugin_close(containerd_plugin *p, char *err, size_t err_len);
```

The description `describe` writes:

```json
{
  "id": "shared",
  "types": ["io.containerd.content.v1", "io.containerd.snapshotter.v1"],
  "protocol": "ttrpc"
}
```

- `types` are the containerd plugin types the library provides, and `id` the
  ID of each of its plugins. containerd registers one plugin for each type as
  `<type>.<id>`, here `io.containerd.content.v1.shared` and
  `io.containerd.snapshotter.v1.shared`.
- `protocol` is `ttrpc` or `grpc`, the protocol of every connection. The host
  builds each type's proxy client for it. Of containerd's proxy clients, only
  the content store's takes a TTRPC client. Plugins of other types serve gRPC
  until their proxies take TTRPC.

The exports `init` writes become the plugin's exports in containerd:

```json
{"blobs": "/var/lib/containerd/io.containerd.content.v1.shared/root/blobs"}
```

They carry what the host needs from the plugin, such as a content store's
blobs directory, and the host does not compute paths in the library's layout.
A content store's `blobs` export has the meaning `exports.blobs` has for a
content proxy plugin: containerd reads committed blobs from that directory.

**Versioning.** The host calls `containerd_plugin_abi` first and refuses a
library whose version it does not implement. A compatible addition is a new
symbol, which the host looks up and treats as absent when the lookup fails.
Any other change is a new version.

## 3. Errors

- **Every function returning `int` returns 0 on success, and otherwise a gRPC
  status code,** 1 to 16. The host maps the code to an `errdefs` error, as
  `errgrpc` does, with the message. Errors reach containerd's callers as
  `errdefs` errors.
- **The message is written to `err`,** truncated to `err_len - 1` bytes and
  NUL-terminated. When `err_len` is 0 nothing is written.
- **No memory crosses the boundary.** Input strings are borrowed for the
  call, and output goes to the caller's buffers.

| Code | When |
|---|---|
| InvalidArgument | The configuration or `target` is invalid, including an unknown configuration key, or a handle is invalid |
| NotFound | `type` is not one the library describes, or `target` names nothing the plugin serves |
| FailedPrecondition | `containerd_plugin_log` was already called |
| Unavailable | The plugin cannot be initialized now, such as when another process holds its root |
| OutOfRange | `info` or `exports` is too small |
| DeadlineExceeded | `close` released the plugin, but its connections did not stop in time |
| Internal | A panic, or a failure the library cannot classify |

**Panics.** A panic inside a call is caught and returned as Internal; nothing
unwinds into the host. The plugin may then be inconsistent, and the host
closes it. A panic on a library thread is caught at the thread's boundary and
logged at the error level: on a connection's task it ends that connection,
and on a background thread it ends that thread.

## 4. Lifecycle

1. **Load.** The host loads the library once per process and never unloads
   it: library threads and thread-local destructors make unloading unsafe.
   On Linux and macOS it uses `dlopen` with `RTLD_NOW | RTLD_LOCAL`. On
   Windows it uses `LoadLibraryExW` with
   `LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR | LOAD_LIBRARY_SEARCH_DEFAULT_DIRS`, so
   the library's dependencies resolve from its own directory and the system
   directories, never the current directory. The host checks the ABI version
   and reads the description.
2. **Log.** Optional, once per process, before the first `init` (§6).
3. **Init.** containerd initializes each plugin it registered, when it
   initializes that plugin, with the plugin's own configuration. A plugin
   which is disabled is never initialized, and a library whose plugins are
   all disabled runs none of its code. The ABI lets a host initialize a type
   more than once, each plugin with its own root. A plugin starts its own
   threads.
   - **Plugins of one library share state as the library chooses.** A
     library whose content store and snapshotter share state creates it at
     the first `init` needing it, and releases it at the last `close`. It
     accepts its types' `init` calls in any order: containerd initializes
     plugins in the order of its plugin graph.
4. **Connect.** One call per connection. The host creates the connection:
   - On Linux and macOS, a `socketpair(AF_UNIX, SOCK_STREAM)`, both ends
     close-on-exec. The library gets one end's descriptor.
   - On Windows, a byte-mode named pipe with a random name, created with
     `FILE_FLAG_FIRST_PIPE_INSTANCE`, `FILE_FLAG_OVERLAPPED` and
     `PIPE_REJECT_REMOTE_CLIENTS`, and a security descriptor granting access
     to containerd's account only. The host connects its end to it, then
     passes the server end's handle. No other process can then open it.

   `connect` returns once serving has started. A connection ends when the
   host closes its end, when the library stops serving the target, such as a
   content store endpoint being torn down, or at `close`. The library closes
   its end then, and the host's client sees the end of the stream.
5. **Close.** Stops every connection of the plugin, waits up to 5 seconds
   for them to end, releases the plugin's state cleanly and stops its
   threads. It fails with DeadlineExceeded when connections do not stop in
   time, and with the plugin's error when its state does not close cleanly.
   containerd closes each plugin when it shuts down, in the reverse of the
   order it initialized them.

**A crash is a valid end.** If the process ends without `close`, the
plugin's state must be consistent at the next `init`, as a proxy plugin's
must be after its daemon is killed.

**A connection ending unexpectedly is a failure of the plugin.** The host
does not reconnect a TTRPC client. A gRPC client dials again through the
host's dialer, which makes a new connection (§10).

## 5. Threads and process state

The library shares the process with containerd, and the Go runtime constrains
what it may do.

On every platform:

- **Every function is safe to call from any thread, concurrently,** except
  that `close` must not run concurrently with another call on the same
  plugin. The host's goroutines move between threads, and the library keeps
  no per-thread state between calls.
- **No call blocks on a connection.** `close` is the only call that waits
  for long, and for at most its timeout.
- **Loading the library runs none of its code.** Its load-time constructors
  have no effects, and `abi` and `describe` start nothing. Loading a library
  whose plugins are disabled or skipped leaves the process as it was, apart
  from the mapping.
- **Every write to a handle the host passed happens on a library thread.**
  Calls on the host's threads queue work and return.
- **The library leaves process-wide state alone:** working directory,
  environment, and, on Linux and macOS, umask, resource limits and signal
  dispositions. It does not start processes.
- **Handles the library opens are not inherited** by containerd's children,
  such as shims: close-on-exec on Linux and macOS, not inheritable on
  Windows.

On Linux and macOS:

- **The library installs no signal handlers.** The Go runtime owns them.
- **The library raises no `SIGPIPE`.** When the Go runtime receives
  `SIGPIPE` on a thread it did not create, the default action ends the
  process. A write to a pipe whose reader is closed raises it, and on macOS
  so does a write to a socket without `SO_NOSIGPIPE`.
  - Every thread which writes to a handle the host passed blocks `SIGPIPE`
    before it runs any code: each plugin's runtime threads and the log
    writer. A write which would raise it fails with `EPIPE` instead.
  - On macOS, the library also sets `SO_NOSIGPIPE` on every socket the host
    passes. On Linux, socket writes use `send` with `MSG_NOSIGNAL`.

On Windows:

- **The library installs no console control handler.** containerd owns
  them.

## 6. Logging

- **The log is a pipe:** `pipe(2)` on Linux and macOS, `CreatePipe` on
  Windows. The host reads one end and passes the other to
  `containerd_plugin_log`.
- **One record a line,** a JSON object:

  ```json
  {"time":"2026-12-06T10:00:00.123456789Z","level":"warn","msg":"index checkpoint failed: …","module":"containerd_content::store"}
  ```

  `time` is RFC 3339 with nanoseconds, in UTC. `level` is one of the names
  `containerd_plugin_log` takes. Further keys are the record's fields. JSON
  escaping keeps a record on one line whatever its message holds.
- **The host forwards each record to its logger,** at the record's level,
  with `module` and the other keys as fields, and with `time` as the entry's
  time.
- **The writer blocks when the host does not read.** Records go through a
  bounded queue to a writer thread the library starts in
  `containerd_plugin_log`. When the queue is full, the thread logging the
  record waits for room. No record is dropped, and a host which stops reading
  stalls the plugins' logging threads.
  - The host therefore reads the log continuously, on a goroutine of its own,
    concurrently with its calls into the library. A host which reads the log
    on the thread making calls can deadlock: `init` and `close` log.
  - When the host closes its end, the writer's next write fails. From then on
    the writer discards queued records without writing them, and logging
    does not block.
- **The log belongs to the process.** One call sets it for every plugin of
  the library, and the pipe stays open for the life of the process.

## 7. Configuration

`init` takes a JSON object, built from the plugin's table in containerd's
configuration:

```toml
[plugins."io.containerd.content.v1.shared"]
  min_free_bytes = 1073741824
```

- **`root` and `state` are the plugin's directories,** with containerd's
  meanings: `root` holds persistent data, and `state` runtime data, removed
  at reboot. The host sets them to containerd's directories for the plugin,
  such as `/var/lib/containerd/io.containerd.content.v1.shared`, unless the
  plugin's table sets them. A plugin which needs neither ignores them.
- **Every other key is a plugin option,** passed by the host unchanged from
  the plugin's table.
- **A key the plugin does not define is an error,** InvalidArgument. A
  misspelled option fails the plugin's start.

For the content store, `root` is the store's directory, and the options are
those of `LibraryConfig`.

## 8. Discovery

containerd registers the plugins of every library in its plugin library
directory when it loads its plugins, before it builds the plugin graph.

- **Directory.** The directory of containerd's executable, with symlinks
  resolved, or the directory `CONTAINERD_PLUGIN_LIBRARIES` names. Never the
  current directory.
- **Files.** The host loads the regular files in the directory named
  `libcontainerd_*` with the platform's extension: `.so` on Linux, `.dylib`
  on macOS, `.dll` on Windows. It loads them in lexical order, following
  symlinks. Other files are ignored. The content store's library is
  `libcontainerd_content.so` on Linux and `libcontainerd_content.dylib` on
  macOS, as cargo builds it.
- **Trust.** Loading a library runs its code in containerd, with
  containerd's privileges. The host loads a file only when no one but
  containerd's administrators can change it or its directory:
  - On Linux and macOS, both are owned by root or by the user containerd
    runs as, and writable by their owner only.
  - On Windows, both are owned by SYSTEM, Administrators or containerd's
    account, and their access control lists grant write access to no one
    else.

  A file failing the check is skipped, with an error logged.
- **Registration.** For each library, the host checks the ABI version and
  reads the description. For each type in `types`, it registers
  `<type>.<id>`, whose init calls `containerd_plugin_init` for the type and
  builds the type's client for the library's protocol (§10). It skips a
  type, with a warning logged, when it has no client for the type, or none
  for the protocol, such as a snapshotter serving TTRPC. It skips the whole
  library, with an error logged, when a plugin it would register is already
  registered, by containerd or by an earlier library: containerd's registry
  rejects a second registration.
- **A library which fails does not stop containerd.** A library which cannot
  be loaded or described is skipped. A plugin which fails to initialize
  fails its init, as any plugin's failure does, and `ctr plugins ls` shows
  the error.
- **Disabling** uses `disabled_plugins` with a plugin's name, as for any
  plugin. Disabling one type's plugin leaves the library's other plugins
  running.

A content store replaces containerd's built-in one, which containerd's
configuration disables, as for a content proxy plugin:

```toml
disabled_plugins = ["io.containerd.content.v1.content"]
```

## 9. Rust implementation

A module of `containerd-content`, `plugin` in `src/plugin/`, implements the
ABI once. It knows nothing of the content store, and moves to its own crate
when a second library needs it.

```rust
/// A plugin of one containerd plugin type, provided by a shared library.
pub trait Plugin: Send + Sync + Sized + 'static {
    /// The plugin's configuration: `root`, `state` and its options. A key
    /// it does not define must fail to deserialize.
    type Config: serde::de::DeserializeOwned;

    /// The containerd plugin type, such as `io.containerd.content.v1`.
    const TYPE: &'static str;

    /// The number of threads of the plugin's runtime, 0 for one per CPU.
    fn worker_threads(_config: &Self::Config) -> usize { 0 }

    /// Initializes a plugin, with its runtime and its connections.
    fn init(config: Self::Config, context: Context) -> Result<Self, tonic::Status>;

    /// The plugin's exports.
    fn exports(&self) -> BTreeMap<String, String>;

    /// The services of one connection to `target`, and the connection's
    /// group, which `Connections::stop` stops together.
    fn services(&self, target: &str) -> Result<Served, tonic::Status>;

    /// Releases the plugin's state, after its connections have ended.
    fn close(self) -> Result<(), tonic::Status>;
}

/// Exports the ABI's functions for a library whose plugins have the ID
/// "shared", one plugin for each type listed.
containerd_content::export_plugins!("shared", [ContentPlugin]);
```

The module owns what every library shares:

- the C functions, argument checks, error codes and messages, and catching
  panics (`abi.rs`)
- the description, built from the ID and each plugin's `TYPE`, and the
  dispatch of `init` to the plugin of the type
- each plugin's tokio runtime, whose threads block `SIGPIPE` on start
- serving TTRPC on a connection, setting `SO_NOSIGPIPE` on macOS
- tracking each plugin's connections by group, stopping a group when the
  plugin asks, and stopping them all at `close` (`connections.rs`). `close`
  runs on a thread of its own: a Rust host may call it from a thread driving
  a runtime.
- the log writer thread and the JSON record format, and the panic hook which
  logs panics on every thread (`log.rs`)

State shared between a library's plugins is the library's own, such as a
value behind a lock that the first `init` creates and the last `close`
releases.

The module serves Unix sockets, on Linux and macOS. A library for Windows
adds named pipes there, which ttrpc-rust serves.

The content store implements `Plugin` as `ContentPlugin` in `src/library.rs`,
with the type `io.containerd.content.v1`: `init` opens the store, `services`
serves the endpoint `target` names, with the Admin API when the endpoint has
it, in the endpoint's group, and `exports` reports the root endpoint's blobs
directory. Tearing down an endpoint through the Admin API stops the groups of
its subtree. `src/ffi.rs` holds `export_plugins!("shared", [ContentPlugin])`.

The library is built with the `ffi` profile, whose `panic = "unwind"` lets
the module catch panics.

## 10. Go loader

The loader is a Go module of its own, `crates/content/containerd/library`.
It depends on purego, `golang.org/x/sys`, go-winio, and containerd's
`plugin`, `log` and `errdefs` modules: on no plugin type of containerd, and
on neither gRPC nor TTRPC. It can therefore move into `containerd/plugin`,
which containerd itself depends on. It runs on Linux, macOS and Windows, and
containerd builds without cgo: it loads the library with purego's `Dlopen`
on Linux and macOS and with `LoadLibraryEx` on Windows, and calls it with
purego.

```go
// Load loads the library at path once per process, checks its ABI version
// and reads its description.
func Load(path string) (*Library, error)

// Description is what a library describes of its plugins.
type Description struct {
	ID       string
	Types    []plugin.Type
	Protocol string
}

func (l *Library) Description() Description

// Log sends the library's log at level to the logger of ctx, until the
// process ends.
func (l *Library) Log(ctx context.Context, level log.Level) error

// Init initializes the library's plugin of type t with config, a JSON
// object: root, state and the plugin's options.
func (l *Library) Init(t plugin.Type, config map[string]any) (*Plugin, error)

// Plugin is an initialized plugin of a library.
type Plugin struct {
	Type     plugin.Type
	ID       string
	Protocol string
	Exports  map[string]string
}

// Connect makes a connection, connects the plugin's end to target, and
// returns the host's end.
func (p *Plugin) Connect(target string) (net.Conn, error)

// Close stops the plugin's connections and releases it.
func (p *Plugin) Close() error

// Client builds the plugin containerd uses for a type from a library's
// plugin of that type.
type Client struct {
	Protocols []string
	New       func(ic *plugin.InitContext, p *Plugin) (any, error)
}

// Config is a library plugin's configuration: its table in containerd's
// configuration.
type Config map[string]any

// Register registers a containerd plugin for each type the library
// describes with a client in clients for the library's protocol.
func Register(l *Library, clients map[plugin.Type]Client) error

// Discover loads every library in dir as §8 describes and registers its
// plugins.
func Discover(ctx context.Context, dir string, clients map[plugin.Type]Client) error

// Dir is the directory of §8, and Pattern the libraries' file names.
func Dir() (string, error)
func Pattern() string
```

A registered plugin's init sets `root` and `state` from containerd's
directories for the plugin, unless its table sets them, sends the library's
log to containerd's at containerd's level at the first init of the library's
plugins, calls `Init`, builds the client and sets the exports. The plugin
the client builds owns the library's plugin, and closes it when containerd
closes the plugin at shutdown.

**Clients by type** are containerd's, in the package `clients` of the Go
module `crates/content/containerd`:

| Type | Protocols | Client |
|---|---|---|
| `io.containerd.content.v1` | `ttrpc` | `proxy.NewContentStore`, reading blobs from the `blobs` export |

The content client keeps the proxy's writers within TTRPC's message limit.
Other types get clients as libraries provide them. containerd's proxies for
snapshotters, differs and sandbox controllers take gRPC clients, and a gRPC
client's dialer would call `Connect` for every connection.

**Where discovery runs.** containerd reads its configuration before it loads
plugins, but a package's `init` runs before that. Until containerd runs
discovery itself, the package `discover` of the same module, imported for
its effect, calls `Discover` from its `init` on the directory of §8, with
the clients of `clients`. With the content store's library next to
containerd's executable, a containerd importing `discover` serves the store
with no further code.

**Upstream.** The loader moves into `containerd/plugin`. containerd would run
discovery in `LoadPlugins`, next to `proxy_plugins`, with the proxy clients
it has for each type. containerd 1.x loaded plugins from `plugin_dir` at the
same point; those were Go plugins, which must be built with the toolchain
and dependency versions of the containerd binary loading them, and
containerd 2.1 removed them. A library here shares no Go code with
containerd, and talks to it over the plugin types' APIs. The move needs
purego as a containerd dependency, and TTRPC clients in the proxies of the
other plugin types.

## 11. Testing

Rust tests drive the C functions:

- `tests/library.rs`, the content store's: its description, initializing
  and connecting, the Admin API on connections, status codes for invalid
  configurations, unknown types, a root in use and invalid handles,
  truncated messages, exports too small leaving nothing initialized, and
  closing and initializing again
- `tests/plugin.rs`, a library of test plugins: two types which share state,
  initialized in either order and released at the last `close`; panics in
  `init` and in serving returned as Internal; stopping a group of
  connections, and every connection at `close`
- `tests/plugin_log.rs`: JSON records, one a line; a second
  `containerd_plugin_log` call returning FailedPrecondition and closing its
  handle; a panic on a library thread logged; the writer blocking while the
  host does not read, and discarding once the host closes its end

Go tests of the loader run with and without a library:

- error codes as `errdefs` errors, log records with their level, time and
  fields, file names, the directory, and the ownership check
- `Discover` skipping files other than `libcontainerd_*` ones, libraries
  which fail to load, files others can write, and a directory others can
  write
- against the content store's library, named by `CONTENT_LIBRARY`: loading,
  initializing, connecting and closing, status codes as `errdefs` errors,
  `Register` skipping types without a client and refusing a second
  registration, a registered plugin's init with containerd's directories and
  exports, the library's log reaching containerd's logger, and, in a process
  of its own, the host closing its end of the log without the process ending

Go tests of the clients run containerd's content test suite against the
content store behind containerd's metadata store, discover and initialize it
through its registration, read blobs from its export, and check that
containerd's garbage collection releases what it collects. A test of
`discover` checks, in a process of its own, that importing it registers the
libraries in the directory the environment names.

CI vets and tests the loader on Linux, macOS and Windows, with the content
store's library on Linux and macOS, and runs the clients' tests against
containerd with `Cleanup` in its content service.
