/*
   Copyright The containerd Authors.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

#![cfg_attr(feature = "docs", doc = include_str!("../README.md"))]
//! Supervises containerd as a system shim.
//!
//! A system shim turns a dependency from a service the host must install and
//! manage into one the runtime starts on demand and shares. This crate is the
//! containerd one, shipping the `containerd-supervise-containerd` binary.
//!
//! It is deliberately *not* a framework. Almost everything here knows it is
//! supervising containerd: the state file names, the generated `config.toml`,
//! the readiness probe against containerd's `Version` RPC, and the idleness
//! check that walks its namespaces and tasks. The parts a second supervised
//! service would share are the bootstrap extension and the version
//! requirement, and those live in [`containerd_process_manager`] -- they have to,
//! because the manager reads a system shim's liveness without depending on
//! whatever supervises it.
//!
//! So a second supervised service is a second crate, and the shared kernel
//! moves up only once there is something to share it with.
//!
//! [`containerd_process_manager`]: https://docs.rs/containerd-process-manager
//!
//! Unlike a task shim, this leaves no process of its own behind. The bootstrap
//! result names containerd's own socket and reports `protocol: "grpc"`, which
//! the process manager passes through to the caller and never dials. Everything
//! that needs the supervised service's protocol -- readiness, idleness, clean
//! shutdown -- is done by this binary, through the binary lifecycle the
//! manager already uses.

pub mod options;
mod supervisor;

pub use options::{pack_options, unpack_options, ContainerdOptions};
pub use supervisor::{Error as SupervisorError, Instance, Supervisor};

/// The binary callers name to start this shim.
///
/// A plain name, not a dotted runtime name. containerd's
/// `io.containerd.<name>.<version>` convention exists so a containerd daemon
/// can resolve a runtime it was handed; nothing here is ever launched by
/// containerd, so the `containerd-shim-` prefix it mangles to would say
/// something untrue. The process manager resolves a plain name on `PATH`.
pub const RUNTIME: &str = "containerd-supervise-containerd";

/// The well-known id for the containerd system shim.
///
/// Independent callers converge on the same instance by using the same id in
/// the same system directory, without coordinating.
pub const DEFAULT_ID: &str = "containerd";

/// Exit code meaning "the request was refused because the service is in use".
///
/// The shim binary contract has no way to return a typed error, so the manager
/// distinguishes a refusal from a failure by the exit code. Anything else
/// non-zero is a fault.
pub const EXIT_IN_USE: i32 = 2;
