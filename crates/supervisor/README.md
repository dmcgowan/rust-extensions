# containerd-supervisor

Supervises containerd as a *managed process*, so it starts on demand and is
shared rather than installed and managed by the host.

It is an ordinary program under
[`containerd-process-manager`](../process-manager): it daemonises itself,
negotiates capabilities, and reports where it listens. What differs from a
containerd shim is only what it reports — instead of a ttrpc socket it can
serve tasks on, it starts containerd and hands back containerd's own gRPC
address with `protocol: "grpc"`. The manager passes that address through to the
caller and never dials it.

That is what makes the arrangement work. The manager supervises a service whose
protocol it does not implement, because this binary is the protocol adapter:
anything requiring a conversation with containerd — is it ready, is it idle,
bring it down cleanly — happens here, through the binary lifecycle the manager
already uses.

```text
                      binary lifecycle          gRPC
    process manager  ──────────────────▶  this  ─────▶  containerd
                     start / shutdown / delete
```

## Using it

Through [`containerd-process-manager`], which resolves the binary on `PATH`:

```rust,no_run
use containerd_process_manager::{ManagerConfig, ProcessManager, StartRequest};
use containerd_supervisor::{DEFAULT_ID, RUNTIME};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let manager = ProcessManager::new(ManagerConfig::new("default"));

// Starts containerd, or joins the instance another caller already started.
// The "system" store is shared, so the second caller finds the first.
let process = manager
    .start(StartRequest::new(DEFAULT_ID, RUNTIME).store("system"))
    .await?;

// containerd's address, to hand to containerd-client.
println!("{}", process.endpoint().address);
# Ok(())
# }
```

There is deliberately no way to ask for a private instance. Callers converge on
one by using the same well-known id in the same shared store: a second
containerd over the same state would be a correctness problem rather than a
convenience.

## No daemon of its own

Unlike a containerd shim, this leaves no process behind. There is nothing to
serve, because the caller talks to containerd directly, so what an RPC would
carry travels in the `ProcessInfo` bootstrap extension instead: the supervised
pid, so liveness is a pid check rather than a call the manager cannot make;
containerd's version, so a caller can assert a minimum; and an identity for the
configuration it was started with, so a caller whose requirements differ finds
out instead of silently getting the wrong instance.

## Shutdown

`shutdown` refuses while containerd is in use and `delete` forces it. Only the
supervised service can answer "is anything still using me", so the decision
belongs here rather than to the manager.

The honest caveat: that answer is currently incomplete. It reports running
containers, which containerd tracks — but a container started through the
process manager is **not** a containerd task, so containerd can truthfully report itself
idle while one is running. Forcing is the reliable path today. See
[phase 1 gaps](../../docs/phase-1-gaps.md).

Stopping containerd does not stop containers. Runtime v2 shims are independent
processes and containerd reattaches to them when it comes back, which is what
makes an upgrade-by-restart safe.

## Not a framework

Almost everything here knows it is supervising containerd: the state file names,
the generated `config.toml`, the readiness probe against containerd's `Version`
RPC, and the idleness check that walks its namespaces and tasks.

The parts a second supervised service would share — the `ProcessInfo` bootstrap
extension and the version requirement — live in
[`containerd-process-manager`] instead. They have to: the manager reads a
process's liveness without depending on whatever supervises it. So a second
supervised service is a second crate, and the shared kernel moves up only when
there is something to share it with.

[`containerd-process-manager`]: https://docs.rs/containerd-process-manager
