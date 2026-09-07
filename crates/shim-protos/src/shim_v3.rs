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

//! Task service v3 (`containerd.task.v3.Task`).
//!
//! The v2 and v3 `shim.proto` definitions are byte-identical on the wire; they
//! differ only in the proto package name, and therefore in the ttrpc service
//! name a request is dispatched on. A shim reporting bootstrap version 3 must
//! be called on `containerd.task.v3.Task`; one reporting version 2 (or using
//! the legacy bare-address startup protocol) must be called on
//! `containerd.task.v2.Task`.
//!
//! The message types generated here are distinct Rust types from their v2
//! counterparts in [`crate::shim`], even though they encode identically.

pub mod shim {
    include!(concat!(env!("OUT_DIR"), "/shim_v3/shim.rs"));
}

pub mod shim_ttrpc {
    include!(concat!(env!("OUT_DIR"), "/shim_v3/shim_ttrpc.rs"));
}

#[cfg(feature = "async")]
pub mod shim_ttrpc_async {
    include!(concat!(env!("OUT_DIR"), "/shim_v3_async/shim_ttrpc.rs"));
}

pub(crate) mod empty {
    pub use crate::types::empty::*;
}

pub(crate) mod mount {
    pub use crate::types::mount::*;
}

pub(crate) mod task {
    pub use crate::types::task::*;
}

/// Shim task service.
pub use shim_ttrpc::{create_task, Task, TaskClient};
