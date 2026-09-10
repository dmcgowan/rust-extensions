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
//! A pull-only client for the OCI distribution API.
//!
//! Narrow on purpose. It resolves a reference, fetches manifests and configs,
//! and streams blobs. It does not push, and it has no mirrors, `hosts.toml`,
//! `certs.d`, referrers, or ranged parallel fetch.
//!
//! Blobs are streamed rather than buffered, which is what lets a layer go
//! straight from the network through decompression into a converter without
//! ever being staged on disk.

mod auth;
mod client;
mod error;
mod reference;

pub use auth::{Challenge, Credentials};
pub use client::{Client, ClientConfig};
pub use error::{Error, Result};
/// Re-exported so callers can name descriptor types without a direct
/// dependency.
pub use oci_spec;
pub use reference::{Reference, DEFAULT_REGISTRY, DEFAULT_TAG, DOCKER_HUB_ENDPOINT};
