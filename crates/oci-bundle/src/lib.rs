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
//! Everything handed to a shim to run a container: the OCI runtime spec, and
//! the mount descriptors that describe its rootfs.
//!
//! The descriptors *describe* a rootfs rather than realising one. A shim that
//! declares the matching mount types and transforms does the work itself, so
//! the caller never mounts anything.

mod error;
mod mount;
mod spec;

pub use error::{Error, Result};
pub use mount::{Mount, RootfsLayout, MKDIR_OPTION};
/// Re-exported so callers can name spec types without a direct dependency.
pub use oci_spec;
pub use spec::{SpecBuilder, ROOTFS_DIR};
