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
//! Build EROFS layers and ext4 volumes.
//!
//! An EROFS image built from a layer tarball is directly runnable: it needs no
//! snapshotter to prepare it and no parent chain to stack it onto, because
//! stacking happens at mount time. Building one is also unprivileged, since
//! `mkfs.erofs --tar` reads the tarball in userspace. Privilege is only needed
//! to *mount* the result, which in a runtime that delegates mounts to its shim
//! never happens on the host at all.
//!
//! ```no_run
//! # async fn run() -> Result<(), containerd_erofs::Error> {
//! use containerd_erofs::{layer_uuid, MkfsOptions, Erofs};
//!
//! let erofs = Erofs::new()?;
//! let tar = tokio::fs::File::open("layer.tar").await?;
//! let opts = MkfsOptions::new().uuid(layer_uuid("sha256:0123abcd"));
//!
//! erofs.tar_to_erofs(tar, "layer.erofs".as_ref(), &opts).await?;
//! # Ok(())
//! # }
//! ```

mod error;
mod ext4;
mod mkfs;

pub use error::{Error, Result};
pub use ext4::{create_volume, VolumeOptions, DEFAULT_DISABLED_EXT4_FEATURES};
pub use mkfs::{layer_uuid, Erofs, MkfsOptions, DEFAULT_BLOCK_SIZE, DEFAULT_BUILD_TIME};
