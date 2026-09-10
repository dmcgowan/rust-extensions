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

//! Failures a `ctrs` command can report.

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("shim: {0}")]
    Shim(#[from] containerd_process_manager::Error),

    /// containerd rejected the request, or was not there.
    #[error("containerd: {0}")]
    Containerd(String),

    #[error("{0}")]
    Io(#[from] std::io::Error),

    #[error("json: {0}")]
    Json(#[from] serde_json::Error),

    #[error("building the OCI spec: {0}")]
    Spec(#[from] containerd_oci_bundle::Error),

    #[error("{0}")]
    Invalid(String),

    #[error("no such {kind} {name:?}")]
    NotFound { kind: &'static str, name: String },
}

impl Error {
    pub fn invalid(message: impl Into<String>) -> Self {
        Error::Invalid(message.into())
    }

    pub fn not_found(kind: &'static str, name: impl Into<String>) -> Self {
        Error::NotFound {
            kind,
            name: name.into(),
        }
    }
}

/// Translates a gRPC failure, keeping containerd's own message.
///
/// tonic's `Display` prefixes the whole status with its metadata, which buries
/// the one useful line. containerd's message is the part a user can act on.
impl From<containerd_client::tonic::Status> for Error {
    fn from(status: containerd_client::tonic::Status) -> Self {
        use containerd_client::tonic::Code;
        match status.code() {
            Code::NotFound => Error::Containerd(format!("not found: {}", status.message())),
            Code::Unavailable => Error::Containerd(format!(
                "unavailable: {}. Is containerd running, and is the socket readable?",
                status.message()
            )),
            Code::PermissionDenied => {
                Error::Containerd(format!("permission denied: {}", status.message()))
            }
            _ => Error::Containerd(status.message().to_string()),
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;
