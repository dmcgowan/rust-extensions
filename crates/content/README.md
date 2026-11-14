# A shared content store for containerd

[![Crates.io](https://img.shields.io/crates/v/containerd-content)](https://crates.io/crates/containerd-content)
[![docs.rs](https://img.shields.io/docsrs/containerd-content)](https://docs.rs/containerd-content/latest/containerd_content/)
[![Crates.io](https://img.shields.io/crates/l/containerd-content)](https://github.com/containerd/rust-extensions/blob/main/LICENSE)
[![CI](https://github.com/containerd/rust-extensions/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/containerd/rust-extensions/actions/workflows/ci.yml)

`containerd-content` is a content store served to containerd as a proxy
plugin, and the bindings it is built on. Implement the `ContentStore` and
`ContentWriter` traits, and the crate serves containerd's content service on
top of them: the write state machine, read chunking, list batching and
protobuf conversion.

## Build requirements

`protoc` must be installed to build this crate because the gRPC bindings are
generated in `build.rs`.

## Serving a store

```rust,no_run
# use std::sync::Arc;
# async fn run<S: containerd_content::ContentStore>(store: S) -> Result<(), Box<dyn std::error::Error>> {
let store = Arc::new(store);
let listener = tokio::net::UnixListener::bind("/run/mycontent.sock")?;
containerd_content::tonic::transport::Server::builder()
    .add_service(containerd_content::server(store))
    .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener))
    .await?;
# Ok(())
# }
```

`server` raises the message size limits to `MAX_MESSAGE_SIZE`, matching
containerd's proxy client, which writes content in chunks of up to 8 MiB.

`ContentStore::cleanup` serves the content service's `Cleanup`, which
containerd calls at the end of garbage collection. A store which defers
releasing the resources of deleted content releases them there, and
synchronous image deletes then return once the space is freed. A containerd
without `Cleanup` in its content service does not call it.

## Configuring containerd

containerd's metadata store uses a single content store, so the proxy plugin
replaces the built-in one:

```toml
version = 3

disabled_plugins = ["io.containerd.content.v1.content"]

[proxy_plugins]
  [proxy_plugins.mycontent]
    type = "content"
    address = "/run/mycontent.sock"
    [proxy_plugins.mycontent.exports]
      blobs = "/var/lib/mycontent/blobs"
```

`exports.blobs` is optional. When a store keeps committed blobs in the layout
of containerd's local store, `<blobs>/<algorithm>/<encoded>`, a containerd
supporting it opens blobs from that directory rather than reading them over
the API. The store must only make complete blobs visible there and remove a
blob from it when the blob is deleted.

## Running the store

The crate's binary, `containerd-content`, serves a store from a state
directory. Its root endpoint listens on `--address` and serves the Admin
API, through which further endpoints are created, each on its own socket
and with its own view of the content:

```bash
cargo run -p containerd-content -- --address /run/mycontent.sock --state /var/lib/mycontent
```

The root endpoint's blobs are in containerd's local layout under
`<state>/root/blobs`; `Admin.GetEndpoint` returns the blobs directory of any
endpoint, for `exports.blobs`. `containerd-content --help` lists every flag.

## Running the store inside containerd

The crate also builds as `libcontainerd_content.so`, a shared library which
containerd loads to run the store as a content plugin,
`io.containerd.content.v1.shared`. Build it with the `ffi` profile, which
turns a panic into an error instead of ending containerd:

```bash
cargo rustc -p containerd-content --profile ffi --lib --crate-type cdylib
```

The library is built on request rather than declared in `Cargo.toml`: a
declared `cdylib` is built once per panic strategy when tests and binaries
are built together, to the same file.

The library implements the plugin ABI of
[docs/plugin-abi.md](docs/plugin-abi.md): containerd initializes the plugin,
connects to it over socket pairs and closes it, and reads committed content
from the blobs directory it exports. The ABI is implemented by the `plugin`
module, which knows nothing of the content store; `src/library.rs` is the
store's plugin.

[containerd/](containerd/) holds the Go side: the loader, which discovers
the library next to containerd's executable, and containerd's client for
the plugin.

The design of the store is in [docs/design.md](docs/design.md).
