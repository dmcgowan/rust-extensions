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

#![cfg_attr(docsrs, doc = include_str!("../README.md"))]
// No way to derive Eq with tonic :(
// See https://github.com/hyperium/tonic/issues/1056
#![allow(clippy::derive_partial_eq_without_eq)]

use std::{collections::HashMap, fmt::Debug, time::SystemTime};

pub use bytes::Bytes;
use futures::Stream;
pub use tonic;

#[cfg(unix)]
pub mod admin;
mod convert;
#[cfg(unix)]
pub mod daemon;
mod digest;
#[cfg(unix)]
pub mod endpoint;
#[cfg(unix)]
pub mod ffi;
#[cfg(unix)]
mod filters;
#[cfg(unix)]
pub mod library;
#[cfg(unix)]
pub mod plugin;
#[cfg(unix)]
pub mod store;
#[cfg(unix)]
pub mod ttrpc;
mod wrap;

pub use digest::{Digest, DigestError, Digester};
pub use wrap::{server, Wrapper, MAX_MESSAGE_SIZE, READ_CHUNK_SIZE};

/// Generated GRPC apis.
pub mod api {
    #![allow(clippy::tabs_in_doc_comments)]
    #![allow(rustdoc::invalid_rust_codeblocks)]
    #![allow(rustdoc::invalid_html_tags)]

    /// Generated content bindings.
    pub mod content {
        pub mod v1 {
            tonic::include_proto!("containerd.services.content.v1");
        }
    }

    /// Generated bindings of the store's Admin service.
    pub mod admin {
        pub mod v1 {
            tonic::include_proto!("containerd.contentstore.admin.v1");
        }
    }
}

/// Information about committed content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Info {
    pub digest: Digest,
    /// Size of the content in bytes.
    pub size: u64,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
    pub labels: HashMap<String, String>,
}

/// The state of an ingest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub r#ref: String,
    /// Bytes written so far.
    pub offset: u64,
    /// Expected size of the content, 0 when unknown.
    pub total: u64,
    pub started_at: SystemTime,
    pub updated_at: SystemTime,
    pub expected: Option<Digest>,
}

/// A content store served to containerd as a proxy plugin.
///
/// Implement this trait and serve it with [`server`]. [`Wrapper`]
/// implements the protocol of containerd's content service on top of it:
/// the write state machine, read chunking, list batching and protobuf
/// conversion.
///
/// Errors are returned to clients as their [`tonic::Status`] conversion, and
/// containerd maps the status code back to its own error types. Use
/// `NotFound`, `AlreadyExists`, `FailedPrecondition`, `Unavailable`,
/// `OutOfRange`, `InvalidArgument` and `ResourceExhausted` as containerd's
/// content stores do.
#[tonic::async_trait]
pub trait ContentStore: Send + Sync + 'static {
    /// Error type returned from the store implementation.
    ///
    /// This type must be convertible to a GRPC status.
    type Error: Debug + Into<tonic::Status> + Send;

    /// Writer for a single ingest, returned by [`ContentStore::writer`].
    type Writer: ContentWriter<Error = Self::Error>;

    /// Stream of committed content returned by [`ContentStore::list`].
    type InfoStream: Stream<Item = Result<Info, Self::Error>> + Send + 'static;

    /// Stream of content data returned by [`ContentStore::read`].
    type ReadStream: Stream<Item = Result<Bytes, Self::Error>> + Send + 'static;

    /// Returns information about committed content.
    ///
    /// containerd also calls this before writing content it expects, and
    /// skips the write when the content is found.
    async fn info(&self, digest: Digest) -> Result<Info, Self::Error>;

    /// Updates the mutable fields of committed content, only its labels.
    ///
    /// When `fieldpaths` is set, only those fields are updated, for example
    /// `labels.mylabel`.
    async fn update(
        &self,
        info: Info,
        fieldpaths: Option<Vec<String>>,
    ) -> Result<Info, Self::Error>;

    /// Lists committed content matching all of the filters.
    async fn list(&self, filters: Vec<String>) -> Result<Self::InfoStream, Self::Error>;

    /// Deletes committed content.
    async fn delete(&self, digest: Digest) -> Result<(), Self::Error>;

    /// Reads committed content from `offset`, up to `size` bytes or to the
    /// end of the content when `size` is `None`.
    ///
    /// An offset past the end of the content must return an error converting
    /// to `OutOfRange`. The stream returns the data in order with no gaps,
    /// in chunks of any size.
    async fn read(
        &self,
        digest: Digest,
        offset: u64,
        size: Option<u64>,
    ) -> Result<Self::ReadStream, Self::Error>;

    /// Returns the status of an ingest.
    async fn status(&self, r#ref: String) -> Result<Status, Self::Error>;

    /// Lists the status of every ingest matching all of the filters.
    async fn list_statuses(&self, filters: Vec<String>) -> Result<Vec<Status>, Self::Error>;

    /// Opens or resumes the ingest `ref`.
    ///
    /// `total` and `expected` are the size and digest the client expects the
    /// content to have, when it knows them. A store returns `AlreadyExists`
    /// when the expected content is already committed, and `Unavailable`
    /// when the ingest is already open in another writer.
    ///
    /// Dropping the writer without committing must release the ingest for
    /// another writer and keep its data so it can be resumed.
    async fn writer(
        &self,
        r#ref: String,
        total: Option<u64>,
        expected: Option<Digest>,
    ) -> Result<Self::Writer, Self::Error>;

    /// Aborts an ingest, discarding its data.
    async fn abort(&self, r#ref: String) -> Result<(), Self::Error>;

    /// Releases the resources of content deleted before the call, returning
    /// once they have been released.
    ///
    /// containerd calls it at the end of garbage collection. A store may
    /// then return from [`ContentStore::delete`] before the resources are
    /// released, but must behave as though they were: deleted content is
    /// not returned by `info`, `read` or `list`, it can be written and
    /// committed again as new content, and it does not return after a
    /// restart. A store which releases resources in `delete` has nothing to
    /// do here.
    async fn cleanup(&self) -> Result<(), Self::Error> {
        Ok(())
    }
}

/// Writes the content of one ingest.
///
/// A writer only appends. The write state machine in [`Wrapper`] checks
/// offsets, truncates for a client restarting at offset 0, and reports the
/// writer's status and digest to the client.
#[tonic::async_trait]
pub trait ContentWriter: Send + 'static {
    /// Error type returned from the writer implementation.
    type Error: Debug + Into<tonic::Status> + Send;

    /// Returns the status of the ingest.
    fn status(&self) -> Status;

    /// Returns the digest of the data written so far.
    fn digest(&self) -> Digest;

    /// Appends `data` and returns the new offset, the number of bytes
    /// written to the ingest in total.
    async fn write(&mut self, data: Bytes) -> Result<u64, Self::Error>;

    /// Truncates the ingest to `size` bytes. containerd only truncates to 0.
    async fn truncate(&mut self, size: u64) -> Result<(), Self::Error>;

    /// Updates the expected size of the content.
    async fn set_total(&mut self, total: u64) -> Result<(), Self::Error>;

    /// Commits the ingest and returns the digest of the committed content.
    ///
    /// `size`, when not 0, and `expected`, when set, must match the data
    /// written, otherwise the commit fails with `FailedPrecondition`.
    /// Content which is already committed returns `AlreadyExists`, which
    /// containerd treats as success. Any other failure must leave the ingest
    /// in place, so the client can resume it, commit it again or abort it.
    async fn commit(
        self,
        size: u64,
        expected: Option<Digest>,
        labels: HashMap<String, String>,
    ) -> Result<Digest, Self::Error>;
}
