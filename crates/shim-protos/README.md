# Shim protos and client for containerd

[![Crates.io](https://img.shields.io/crates/v/containerd-shim-protos)](https://crates.io/crates/containerd-shim-protos)
[![docs.rs](https://img.shields.io/docsrs/containerd-shim-protos)](https://docs.rs/containerd-shim-protos/latest/containerd_shim_protos/)
[![Crates.io](https://img.shields.io/crates/l/containerd-shim-protos)](https://github.com/containerd/rust-extensions/blob/main/LICENSE)
[![CI](https://github.com/containerd/rust-extensions/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/containerd/rust-extensions/actions/workflows/ci.yml)

`containerd-shim-protos` contains TTRPC bindings and client/server code to interact with containerd's runtime v2 shims.

## Runtime
This crate is mainly expected to be useful to interact with containerd's shim runtime.
Runtime v2 introduces a first class shim API for runtime authors to integrate with containerd.
The shim API is minimal and scoped to the execution lifecycle of a container.

To learn how containerd's shim v2 runtime works in details, please refer to the [documentation](https://github.com/containerd/containerd/blob/main/core/runtime/v2/README.md).

## Design
The `containerd-shim-protos` crate provides [Protobuf](https://github.com/protocolbuffers/protobuf.git) message
and [TTRPC](https://github.com/containerd/ttrpc.git) service definitions for the
[Containerd shim v2](https://github.com/containerd/containerd/blob/main/api/runtime/task/v2/shim.proto) protocol.

The message and service definitions are auto-generated from protobuf source files under `vendor/`
by using [ttrpc-codegen](https://github.com/containerd/ttrpc-rust/tree/master/ttrpc-codegen). So please do not
edit those auto-generated source files.

If upgrading/modification is needed, please follow the steps:
 - Synchronize the latest protobuf source files from the upstream projects into directory 'vendor/'.
 - Re-generate the source files by building this crate, e.g. `cargo build -p containerd-shim-protos`.
 - Commit the synchronized protobuf source files and auto-generated source files, keeping them in synchronization.

## Task service versions

Two versions of the task service are provided. They are wire-identical: the v2
and v3 `shim.proto` files differ only in their `package` declaration, and
therefore in the TTRPC service name a request is dispatched on.

| Service name | Messages | Sync client | Async client |
|---|---|---|---|
| `containerd.task.v2.Task` | [`api`] | [`TaskClient`] | [`shim_async::TaskClient`] |
| `containerd.task.v3.Task` | [`api_v3`] | [`shim_v3_sync::TaskClient`] | [`shim_v3_async::TaskClient`] |

Which one to use is determined by the `version` a shim reports during
bootstrap: version 3 selects the v3 service, while version 2 — and the legacy
startup protocol, where a shim writes a bare socket address to stdout — selects
v2. Calling the wrong service name yields a TTRPC `NOT_FOUND` at runtime.

Note that the message types are distinct Rust types per version even though
they encode identically.

## Usage
Add `containerd-shim-protos` as a dependency in your `Cargo.toml`

```toml
[dependencies]
containerd-shim-protos = "0.11"
```

Basic client code looks as follows:

```rust,no_run
use containerd_shim_protos as client;

let client = client::Client::connect("unix:///containerd-shim/shim.sock").expect("Failed to connect to shim");
let task_client = client::TaskClient::new(client);

let context = client::ttrpc::context::with_timeout(0);

let req = client::api::ConnectRequest {
    id: String::from("1"),
    ..Default::default()
};

let resp = task_client.connect(context, &req).expect("Connect request failed");
```

## Example

- [TTRPC shim client](./examples/ttrpc-client.rs)
- [TTRPC shim server](./examples/ttrpc-server.rs)
- [TTRPC client connect](./examples/connect.rs).

The way to build the example:
```bash
# build sync connect, client and server
$ cargo build -p containerd-shim-protos --example shim-proto-connect
$ sudo ./target/debug/examples/shim-proto-connect unix:///containerd-shim/shim_socket_path.sock
$ cargo build -p containerd-shim-protos --example shim-proto-client
$ cargo build -p containerd-shim-protos --example shim-proto-server

# build async connect, client and server
$ cargo build -p containerd-shim-protos --example shim-proto-connect-async --features async
$ cargo build -p containerd-shim-protos --example shim-proto-client-async --features async
$ cargo build -p containerd-shim-protos --example shim-proto-server-async --features async
```
