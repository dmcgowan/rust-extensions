# Process manager

`containerd-process-manager` runs out-of-process dependencies: it starts a
program, the program daemonises itself and reports where it listens and what it
can do, and the manager tracks it from there.

It is the caller's half of containerd's bootstrap protocol — the counterpart to
[`containerd-shim`](../shim), which implements the program's half — but nothing
about the manager is specific to shims. containerd's contract was already a
supervisor protocol; this uses it as one.

## The model

Three properties, and nothing more:

- **Processes self-daemonise.** The manager runs a binary; the binary forks a
  daemon and exits.
- **Processes negotiate capabilities.** The manager offers typed configuration;
  the process answers with what it supports.
- **Processes listen on a socket for RPC.** The reply names an address and a
  protocol.

A `Process` is whatever came back, and every one is managed identically. There
is no kind, no variant, and no branch: a containerd shim, a supervised daemon, a
plugin and a driver all take the same path.

What a process *is* lives one layer up. `Shim::bind` takes a process and gives
back containerd's task API; it fails cleanly on a process that does not serve
one, which is feature detection rather than an error about the process.

```rust,no_run
use containerd_process_manager::{ManagerConfig, ProcessManager, Shim, StartRequest};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
// No I/O here. Recovery runs on the first call that needs an answer.
let manager = ProcessManager::new(ManagerConfig::new("default"));

let spec = br#"{"ociVersion":"1.0.2-dev","root":{"path":"rootfs"}}"#;
let process = manager
    .start(StartRequest::new("my-container", "io.containerd.runc.v2").config(spec.to_vec()))
    .await?;

println!("{} at {}", process.id(), process.endpoint().address);

// Say what we expect it to be.
let shim = Shim::bind(process)?;
# let _ = shim;
# Ok(())
# }
```

## What it does

- Creates the process directory and, for a containerd shim, the bundle inside
  it: `config.json`, `rootfs/`, the `work` symlink, and the log FIFO.
- Runs the binary with the flags and environment its bootstrap protocol
  specifies, and writes typed start-up parameters to its stdin.
- Interprets the reply, accepting every encoding containerd's protocol permits:
  a binary `BootstrapResult`, its JSON form, or a pre-2.0 bare socket address.
- Persists the reply in the same format containerd uses, so the process can be
  reattached to after the *caller* restarts.
- Probes liveness, shuts processes down, and reaps ones that died.

## Stores

A manager keeps process state in one or more **stores**, and a start request
picks one. Which store a process goes in is a placement decision; it does not
change what the process is or how it is managed.

| | `Store::instances` | `Store::shared` |
|---|---|---|
| Directory | `<dir>/<namespace>/<id>` | `<dir>/<id>` |
| Ids | chosen by the caller | well known |
| Starting one that runs | an error | joins it |

Shared stores are how independent callers converge on one instance of something
without coordinating: same store, same id, and the second caller finds the
first. Configure as many as you need.

## Bootstrap protocols

`BootstrapProtocol` names the launch contract — argv, environment, what goes on
stdin, and how to read what comes back. `Auto` is the default and the right
answer almost always: it speaks the current protocol and understands a reply
from a program that predates it.

The enum is closed for now. Opening it into a trait later is additive;
narrowing a public trait afterwards would not be.

## Liveness

`Process::probe` works the same way for every process, which is why it prefers
the pid a process reports in its `ProcessInfo` bootstrap extension: any process
can report one, whereas an RPC probe only works where the manager speaks the
protocol. It falls back to an RPC when there is no pid.

That is what lets the manager supervise something whose API it does not
implement — a service reporting `protocol: "grpc"`, say. The address is passed
through to the caller and never dialled here.

## Known limitations

- **No dead-process callback.** ttrpc-rust has no equivalent of Go's
  `ttrpc.WithOnClose`, so a death is noticed when something next asks a
  question rather than the moment the connection drops. The effect is the same;
  the timing is not.
- **No event receiver.** Nothing serves the shim-facing event service, so OOM
  kills and out-of-band exits are not observed. Exit status comes from
  `Task::wait`.
- **No exec.** Additional processes within a container need a handle with the
  same lifecycle as a task, and that is not built yet.
