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
