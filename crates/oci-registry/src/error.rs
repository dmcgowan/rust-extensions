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

use containerd_content_store::Digest;

/// Errors from talking to a registry.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid reference: {0}")]
    InvalidReference(String),

    #[error("{0} not found")]
    NotFound(String),

    #[error("authentication failed: {0}")]
    Auth(String),

    #[error("registry returned {status}: {message}")]
    Http { status: u16, message: String },

    /// The registry served content that does not hash to the digest it was
    /// asked for.
    #[error("digest mismatch: expected {expected}, got {actual}")]
    DigestMismatch { expected: Digest, actual: Digest },

    #[error("manifest of {0} bytes is too large")]
    ManifestTooLarge(u64),

    #[error("no image for platform {0}")]
    PlatformNotFound(String),

    #[error("{0}")]
    Transport(#[from] reqwest::Error),

    #[error("malformed json: {0}")]
    Json(#[from] serde_json::Error),

    #[error("{0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Content(#[from] containerd_content_store::Error),

    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, Error>;
