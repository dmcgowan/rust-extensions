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
//! A content addressable store of immutable blobs.
//!
//! Blobs are named by their own digest, so a name is a check of the contents.
//! Writes are staged and only moved into place once that check passes, which
//! means a partial or corrupt transfer can never be mistaken for a complete
//! one.
//!
//! The store owns no references and collects nothing by itself: whoever holds
//! the references supplies the live set to [`ContentStore::sweep`]. That is
//! deliberate. containerd needs a graph of reference labels and leases because
//! its content, snapshot, image and lease stores are independent, with no
//! schema-level references between them. A single record naming its own blobs
//! removes the need for all of it.

mod digest;
mod error;
mod store;

pub use digest::{Digest, Digester};
pub use error::{Error, Result};
pub use store::{BlobWriter, ContentStore};
