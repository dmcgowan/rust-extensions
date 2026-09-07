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
//! A manager for out-of-process dependencies.
//!
//! It starts a program, which daemonises itself and reports back where it
//! listens and what it can do. The manager tracks what it started, reattaches
//! after its own restart, notices when something dies, and shuts things down
//! cleanly.
//!
//! The model is three properties, and nothing more:
//!
//! - **Processes self-daemonise.** The manager runs a binary; the binary forks
//!   a daemon and exits.
//! - **Processes negotiate capabilities.** The manager offers typed
//!   configuration; the process answers with what it supports.
//! - **Processes listen on a socket for RPC.** The reply names an address and
//!   a protocol.
//!
//! A [`Process`] is whatever came back, and the manager treats every one the
//! same. What a process *is* lives one layer up: [`Shim::bind`] takes a process
//! and gives back containerd's task API, and fails cleanly on a process that is
//! not a shim. A supervised daemon, a plugin or a driver would bind their own.
//!
//! The wire protocol is containerd's bootstrap handshake, which was already a
//! supervisor protocol and is used here as one. See [`BootstrapProtocol`] for
//! the alternatives and how one is chosen.
//!
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! use containerd_process_manager::{
//!     CreateTask, ManagerConfig, ProcessManager, Shim, StartRequest, Stdio,
//! };
//!
//! // Constructing the manager performs no I/O. Recovery runs on the first
//! // call that needs an answer.
//! let manager = ProcessManager::new(ManagerConfig::new("default"));
//!
//! let spec = br#"{"ociVersion":"1.0.2-dev","root":{"path":"rootfs"}}"#;
//! let process = manager
//!     .start(StartRequest::new("my-container", "io.containerd.runc.v2").config(spec.to_vec()))
//!     .await?;
//!
//! // Say what we expect this process to be. Fails here rather than at the
//! // first task call if it turns out not to serve the task API.
//! let shim = Shim::bind(process)?;
//!
//! let stdio = Stdio::output_fifos(shim.bundle().path())?;
//! let attached = stdio.attach()?;
//!
//! let task = shim
//!     .create_task(CreateTask {
//!         id: "my-container".into(),
//!         rootfs: Vec::new(),
//!         stdio,
//!         options: None,
//!     })
//!     .await?;
//!
//! task.start().await?;
//! let status = task.wait_and_delete().await?;
//! println!("exited {status}");
//!
//! manager.remove("my-container").await?;
//! # drop(attached);
//! # Ok(())
//! # }
//! ```
//!
//! [`containerd_shim`]: https://docs.rs/containerd-shim

mod address;
mod bootstrap;
mod bundle;
mod containerd;
mod error;
mod info;
mod launch;
mod manager;
mod process;
mod stdio;
mod task;
mod types;

pub use address::split_protocol;
pub use bootstrap::{
    parse_start_response, parse_start_response_as, read_bootstrap, write_bootstrap,
    BootstrapProtocol, BOOTSTRAP_FILE_NAME, CURRENT_SHIM_VERSION, LEGACY_ADDRESS_FILE_NAME,
};
pub use bundle::{Bundle, BundleOptions, LOG_FILE_NAME};
/// Re-exported so callers can build requests without depending on
/// `containerd-shim-protos` directly.
pub use containerd_shim_protos::{api_v3 as api, bootstrap_api};
/// The containerd shim binding: what a [`Process`] is when it hosts
/// containers and serves the task API.
pub use containerd::{CreateTask, Mount, Shim, Task};
pub use error::{Error, ErrorKind, Result};
pub use info::{pack_process_info, ProcessInfo, VersionRequirement, PROCESS_INFO_TYPE_URL};
pub use manager::{
    ManagerConfig, ProcessManager, Recovery, StartRequest, Store, DEFAULT_STORE,
};
pub use process::{Capabilities, Endpoint, Liveness, Process};
pub use stdio::Stdio;
#[cfg(unix)]
pub use stdio::{Attached, FifoReader, FifoWriter};
pub use types::{
    ConnectInfo, ExitStatus, MountCapabilities, ProtocolVersion, Signal, TaskState, TaskStatus,
};
