# The containerd-content store inside containerd

containerd loads the store's shared library, `libcontainerd_content.so`, and
runs its content plugin, `io.containerd.content.v1.shared`, through the plugin
ABI of [docs/plugin-abi.md](../docs/plugin-abi.md). containerd's content
proxy talks to the plugin over socket pairs, reads committed content straight
from the blobs directory the plugin exports, and the store's log goes to
containerd's log.

The store belongs to this containerd: one process opens a store. To share a
store between containerd instances, run the `containerd-content` daemon and
configure each containerd with a content proxy plugin on one of its
endpoints.

This directory holds two Go modules:

- [library](library/), the plugin library loader. It loads any library
  implementing the ABI, on Linux, macOS and Windows, and registers its
  plugins. It depends on no containerd plugin type, nor on gRPC or TTRPC, and
  is shaped to move into `github.com/containerd/plugin`.
- this module: the package `clients`, containerd's clients of library
  plugins, and the package `discover`, which registers the plugins of the
  libraries next to containerd's executable.

## Building

containerd's plugins are compiled into it. Import `discover` in the `main`
package of a containerd build, as containerd's `cmd/containerd/builtins`
imports the built-in plugins:

```go
import _ "github.com/containerd/rust-extensions/crates/content/containerd/discover"
```

Build the library with the `ffi` profile, which turns a panic into an error
instead of ending containerd, and put it next to containerd's executable:

```bash
cargo rustc -p containerd-content --profile ffi --lib --crate-type cdylib
install -m 0755 target/ffi/libcontainerd_content.so "$(dirname "$(command -v containerd)")"
```

`CONTAINERD_PLUGIN_LIBRARIES` names another directory. containerd loads a
library only when it and its directory are owned by root or by the user
containerd runs as, and writable by their owner only.

containerd needs the content proxy's `WithLocalBlobs`, in containerd's main
branch, and `Cleanup` in its content service, from
containerd/containerd#14676. containerd's client for the plugin keeps the
proxy's writers within TTRPC's 4 MiB message limit.

## Configuring

containerd's metadata store uses a single content store, so the built-in one
is disabled:

```toml
version = 3
disabled_plugins = ["io.containerd.content.v1.content"]

[plugins."io.containerd.content.v1.shared"]
  min_free_bytes = 1073741824
```

The plugin's table holds the store's options: `root_policy`,
`root_limit_bytes`, `min_free_bytes`, `default_limit_ingests`, `max_depth`,
`drain_debounce_ms`, `drain_max_delay_ms`, `drain_workers`,
`ingest_expiry_secs` and `worker_threads`. The store goes in the plugin's
directory, `<root>/io.containerd.content.v1.shared`, unless `root` names
another. A key the store does not know fails the plugin's start.

The plugin exports `blobs`, the root endpoint's blobs directory.

## Testing

The crate's `conformance` test runs the Go tests of both modules against a
containerd source tree and the library, when `CONTAINERD_PLUGIN` is 1:

```bash
CONTAINERD_SRC=~/src/containerd CONTAINERD_PLUGIN=1 \
    CONTENT_LIBRARY=$PWD/target/ffi/libcontainerd_content.so \
    cargo test -p containerd-content --test conformance containerd_plugin
```

The tests discover the library and initialize the plugin through its
registration, as containerd does, and run containerd's content test suite
against the store behind containerd's metadata store. `go.mod` pins the
dependencies, and the test points `github.com/containerd/containerd/v2` at
the source tree, whose own dependencies may raise the pinned versions. The
loader's own tests need no containerd tree:

```bash
cd library && CONTENT_LIBRARY=... go test ./...
```

## Benchmarks

`clients/bench_test.go` compares the store with containerd's local store
through containerd's `content.Store` interface. Each benchmark runs against
the local store, the local store behind containerd's content service over
TTRPC, the library when `CONTENT_LIBRARY` names `libcontainerd_content.so`,
and the `containerd-content` daemon over gRPC when `CONTENT_DAEMON` names
it. Stores are created under `TMPDIR`, so it selects the filesystem
measured:

```bash
CONTENT_LIBRARY=... CONTENT_DAEMON=... TMPDIR=/var/tmp \
  go test -run '^$' -bench . ./clients
```
