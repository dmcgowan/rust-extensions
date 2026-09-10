# Rust extensions for containerd

[![CI](https://github.com/containerd/rust-extensions/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/containerd/rust-extensions/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/containerd/rust-extensions/graph/badge.svg?token=VPUPN3MOFX)](https://codecov.io/gh/containerd/rust-extensions)
[![Crates.io](https://img.shields.io/crates/l/containerd-client)](https://github.com/containerd/rust-extensions/blob/main/LICENSE)
[![dependency status](https://deps.rs/repo/github/containerd/rust-extensions/status.svg)](https://deps.rs/repo/github/containerd/rust-extensions)

A collection of Rust crates to extend containerd.

This repository contains the following crates:

| Name | Description | Links |
| --- | --- | --- |
| [containerd-shim-protos](crates/shim-protos) | TTRPC bindings to shim interfaces | [![Crates.io](https://img.shields.io/crates/v/containerd-shim-protos)](https://crates.io/crates/containerd-shim-protos) [![docs.rs](https://img.shields.io/docsrs/containerd-shim-protos)](https://docs.rs/containerd-shim-protos/latest/containerd_shim_protos/) |
| [containerd-shim-logging](crates/logging) | Shim logger plugins | [![Crates.io](https://img.shields.io/crates/v/containerd-shim-logging)](https://crates.io/crates/containerd-shim-logging) [![docs.rs](https://img.shields.io/docsrs/containerd-shim-logging)](https://docs.rs/containerd-shim-logging/latest/containerd_shim_logging/) |
| [containerd-shim](crates/shim) | Runtime v2 shim wrapper | [![Crates.io](https://img.shields.io/crates/v/containerd-shim)](https://crates.io/crates/containerd-shim) [![docs.rs](https://img.shields.io/docsrs/containerd-shim)](https://docs.rs/containerd-shim/latest/containerd_shim/) |
| [containerd-process-manager](crates/process-manager) | Start and manage self-daemonising processes, including runtime v2 shims | [![Crates.io](https://img.shields.io/crates/v/containerd-process-manager)](https://crates.io/crates/containerd-process-manager) [![docs.rs](https://img.shields.io/docsrs/containerd-process-manager)](https://docs.rs/containerd-process-manager/latest/containerd_process_manager/) |
| [containerd-oci-bundle](crates/oci-bundle) | OCI runtime specs and mount descriptors | [![Crates.io](https://img.shields.io/crates/v/containerd-oci-bundle)](https://crates.io/crates/containerd-oci-bundle) [![docs.rs](https://img.shields.io/docsrs/containerd-oci-bundle)](https://docs.rs/containerd-oci-bundle/latest/containerd_oci_bundle/) |
| [containerd-shim-test](crates/shim-test) | Conformance suite for runtime v2 shims | [![Crates.io](https://img.shields.io/crates/v/containerd-shim-test)](https://crates.io/crates/containerd-shim-test) [![docs.rs](https://img.shields.io/docsrs/containerd-shim-test)](https://docs.rs/containerd-shim-test/latest/containerd_shim_test/) |
| [containerd-image-store](crates/image-store) | Pull images and convert layers to EROFS | [![Crates.io](https://img.shields.io/crates/v/containerd-image-store)](https://crates.io/crates/containerd-image-store) [![docs.rs](https://img.shields.io/docsrs/containerd-image-store)](https://docs.rs/containerd-image-store/latest/containerd_image_store/) |
| [containerd-oci-registry](crates/oci-registry) | Pull-only OCI distribution client | [![Crates.io](https://img.shields.io/crates/v/containerd-oci-registry)](https://crates.io/crates/containerd-oci-registry) [![docs.rs](https://img.shields.io/docsrs/containerd-oci-registry)](https://docs.rs/containerd-oci-registry/latest/containerd_oci_registry/) |
| [containerd-erofs](crates/erofs) | EROFS layers and ext4 volumes | [![Crates.io](https://img.shields.io/crates/v/containerd-erofs)](https://crates.io/crates/containerd-erofs) [![docs.rs](https://img.shields.io/docsrs/containerd-erofs)](https://docs.rs/containerd-erofs/latest/containerd_erofs/) |
| [containerd-content-store](crates/content-store) | Content addressable blob store for container images | [![Crates.io](https://img.shields.io/crates/v/containerd-content-store)](https://crates.io/crates/containerd-content-store) [![docs.rs](https://img.shields.io/docsrs/containerd-content-store)](https://docs.rs/containerd-content-store/latest/containerd_content_store/) |
| [containerd-client](crates/client) | GRPC bindings to containerd APIs | [![Crates.io](https://img.shields.io/crates/v/containerd-client)](https://crates.io/crates/containerd-client) [![docs.rs](https://img.shields.io/docsrs/containerd-client)](https://docs.rs/containerd-client/latest/containerd_client/) |
| [containerd-snapshots](crates/snapshots) | Remote snapshotter for containerd | [![Crates.io](https://img.shields.io/crates/v/containerd-snapshots)](https://crates.io/crates/containerd-snapshots) [![docs.rs](https://img.shields.io/docsrs/containerd-snapshots)](https://docs.rs/containerd-snapshots/latest/containerd_snapshots/) |
| [containerd-supervisor](crates/supervisor) | Supervise containerd as a managed process | [![Crates.io](https://img.shields.io/crates/v/containerd-supervisor)](https://crates.io/crates/containerd-supervisor) [![docs.rs](https://img.shields.io/docsrs/containerd-supervisor)](https://docs.rs/containerd-supervisor/latest/containerd_supervisor/) |
| [ctrs](crates/ctrs) | A daemonless container CLI, and the worked example for these crates | not published |
| [runc](crates/runc) | Rust wrapper for runc CLI | [![Crates.io](https://img.shields.io/crates/v/runc)](https://crates.io/crates/runc) [![docs.rs](https://img.shields.io/docsrs/runc)](https://docs.rs/runc/latest/runc/) |
| [containerd-runc-shim](crates/runc-shim) | Runtime v2 runc shim implementation | [![Crates.io](https://img.shields.io/crates/v/containerd-runc-shim)](https://crates.io/crates/containerd-runc-shim) |

## How to build
Install `protoc` first. The CI workflow does this explicitly via [scripts/install-protobuf.sh](./scripts/install-protobuf.sh), and crates such as `containerd-client` and `containerd-snapshots` require it during `build.rs`.

Once `protoc` is available, build the workspace with:
```bash
cargo build --release
```

## Minimum supported Rust version (MSRV)
The project typically targets the latest stable Rust version.
Please refer to [rust-toolchain.toml](./rust-toolchain.toml) for exact version currently used by our CIs.
