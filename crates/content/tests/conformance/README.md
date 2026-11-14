# Conformance

Runs containerd's content store test suite (`core/content/testsuite`)
against `containerd-content`, through containerd's content proxy. Each suite
runs against the root endpoint and against a child endpoint created through
the Admin API, both directly and behind containerd's metadata store, as
containerd runs it when the plugin replaces its built-in content store.

`cargo test -p containerd-content --test conformance` runs it when `go` is
on `PATH` and `CONTAINERD_SRC` names a containerd source tree:

```bash
CONTAINERD_SRC=~/src/containerd cargo test -p containerd-content --test conformance
```

The harness is copied to a temporary directory, built against that tree with
`go mod tidy`, and run with the binary cargo built. Set
`CONTAINERD_LOCALBLOBS=1` when the tree's proxy has `WithLocalBlobs`, to also
run every suite with containerd reading blobs from `exports.blobs`.

The proxy-only `Labels` test, and the label checks in `Writer` and
`UpdateStatus`, are skipped: the store does not keep labels, and
containerd's metadata store keeps them itself.

## Cleanup

`cleanup_test.go` checks the contract of `Cleanup` in containerd's content
service: deleted content is released when `Cleanup` returns, it can be
written again before that as new content, and containerd's garbage
collection releases what it collects. The tests are skipped with a
containerd whose content proxy does not have `Cleanup`.

## The library

`library_test.go` runs every suite again with the store's plugin loaded from
`libcontainerd_content.so` by the plugin library loader in
[containerd/library](../../containerd/library), serving each endpoint over
TTRPC on a socket pair, as containerd does. It runs when `CONTENT_LIBRARY`
names the library, which the cargo test passes through:

```bash
cargo rustc -p containerd-content --profile ffi --lib --crate-type cdylib
CONTAINERD_SRC=~/src/containerd CONTENT_LIBRARY=$PWD/target/ffi/libcontainerd_content.so \
    cargo test -p containerd-content --test conformance
```

containerd's content proxy writes in chunks of up to 8 MiB, beyond TTRPC's
4 MiB message limit, and a writer's `Close` after `Commit` closes the TTRPC
stream a second time, which TTRPC reports as an error. `writer_test.go`
wraps the proxy's writers to keep within TTRPC's limits, as containerd's
client for the plugin does, writing in chunks of 2 MiB.
