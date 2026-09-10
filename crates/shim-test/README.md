# containerd-shim-test

A conformance suite for containerd runtime v2 shims.

Runtime v2 has one implementation of the client side, inside containerd, and
no independent statement of what a shim must do. So "conformant" has meant
"works with the containerd we tested against", and a shim finds out it
diverged when someone's container does not start.

This runs a shim through the protocol and reports what it did.

```console
$ containerd-shim-test io.containerd.runc.v2
conformance: io.containerd.runc.v2

ok       bootstrap/reports-an-address (7ms)
ok       bootstrap/reports-a-protocol (7ms)
...
conformant: 15 passed, 0 failed, 0 skipped
```

## It drives the process manager

The suite is written against
[`containerd-process-manager`](../process-manager) rather than a client
written for testing. That is the load-bearing decision: the thing exercising
the shim is the same code path a real caller uses, so the suite is the
manager's integration test and the conformance tool at once, and neither can
drift from the other.

It also means a scenario can only assert what a caller can actually observe.
There is no back channel into the shim, because a real caller does not have
one.

## Running it

```console
$ containerd-shim-test                       # io.containerd.runc.v2
$ containerd-shim-test io.containerd.runc.v2-rs
$ containerd-shim-test /usr/local/bin/my-shim
$ containerd-shim-test --filter lifecycle/   # a subset
$ containerd-shim-test --list                # what it knows
```

A runtime is named as containerd names one, as an absolute path, or as a
plain binary name.

Or as a library:

```rust,no_run
# async fn run() -> Result<(), Box<dyn std::error::Error>> {
use containerd_shim_test::Suite;

let report = Suite::new("io.containerd.runc.v2").run().await;
println!("{report}");
assert!(report.conformant());
# Ok(())
# }
```

## Reading a result

Pass, fail and skip are counted separately, and **a skip is not a pass**. A
host without `runc` cannot answer the container questions; reporting that as
non-conformance would be a lie about the shim, and reporting it as success
would be a lie about the run. A run where everything skipped says `nothing
ran` rather than `conformant`.

A scenario that hangs is failed on a timeout rather than being allowed to
stop the run, because a shim that never answers is not conformant and saying
so beats waiting. Each scenario gets its own directory and its own manager,
so a failure that only appears after some other scenario ran cannot happen.

## The container rootfs

Container scenarios run one statically linked helper, compiled at run time,
in a directory rootfs. Deliberately not an image: pulling one would make the
suite depend on a registry, a network and a snapshotter, none of which are
the shim's behaviour and any of which failing would be reported as the shim's
fault.

`--rootfs <dir>` supplies your own instead. It needs to contain whatever the
scenarios execute; `--list` shows what they run.

## Scope

This is the initial set — the bootstrap handshake and the task lifecycle,
which every shim has to get right before anything else matters.

Not covered yet:

| | |
|---|---|
| Events | Needs the manager's event receiver, which does not exist yet. Asserting that a shim publishes create, start, exit and delete with the right fields is part of conformance and is the largest single gap. |
| Exec and additional processes | Needs a process handle with the same lifecycle as a task. |
| Pause, resume, resource updates | Not every shim implements them, so these need to be optional-with-detection rather than required. |
| Sandbox API | A separate service, and a separate conformance question. |
| Shim-specific behaviour | runc's grouping annotation, nerdbox's sandboxes. These belong behind feature gates rather than in the baseline. |

The suite currently passes against the Go `containerd-shim-runc-v2` and
against the Rust shim in this repository.
