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
//! Pulls OCI images and converts their layers to directly runnable EROFS.
//!
//! A layer is streamed from the registry, decompressed, and piped into
//! `mkfs.erofs` in a single pass. The compressed tarball is never written to
//! disk: the EROFS image replaces it, and nothing here pushes or exports, so
//! keeping it would be pure cost.
//!
//! There is no snapshotter and there are no chain IDs. An EROFS layer is a
//! pure function of its own tar, with no dependency on the layers below it,
//! because stacking happens at mount time. So a layer is identified by its
//! diff ID, shared by every image that references it, and stored under the
//! digest of its own converted bytes.

mod convert;
mod error;
mod manifest;
mod record;
mod store;

pub use convert::{Compression, DigestHandle, DigestingReader};
pub use error::{Error, Result};
pub use manifest::{convert_config, convert_manifest};
pub use record::{
    ImageRecord, Layer, Source, ANNOTATION_SOURCE_MANIFEST, MEDIA_TYPE_EROFS_LAYER,
    OS_FEATURE_EROFS,
};
pub use store::ImageStore;
