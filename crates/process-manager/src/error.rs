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

//! A stable error taxonomy for shim failures.
//!
//! A shim answers over ttrpc with a `google.rpc.Status`, whose code containerd
//! derives from its own `errdefs`. Translating that into [`ErrorKind`] is what
//! lets a caller branch on *what went wrong* rather than on message text.

use std::{fmt, path::Path};

use ttrpc::proto::Code;

/// What went wrong, in terms a caller can branch on.
///
/// `#[non_exhaustive]` so codes can be added without a breaking change.
#[non_exhaustive]
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// No such shim, task or process.
    NotFound,
    /// The id is already in use.
    AlreadyExists,
    /// The request could not be satisfied in the current state, such as
    /// starting a task that has already exited.
    FailedPrecondition,
    /// The request was malformed or self-inconsistent.
    InvalidArgument,
    PermissionDenied,
    /// The shim is gone or unreachable. Retrying may help; reattaching will
    /// not.
    Unavailable,
    /// The shim does not implement the operation. Distinct from a failure:
    /// callers use it for feature detection.
    Unimplemented,
    DeadlineExceeded,
    /// A protocol or bookkeeping fault on our side.
    Internal,
}

impl ErrorKind {
    /// A short, stable name. Useful for logs and for tests that would
    /// otherwise match on `Debug`.
    pub fn as_str(&self) -> &'static str {
        match self {
            ErrorKind::NotFound => "not found",
            ErrorKind::AlreadyExists => "already exists",
            ErrorKind::FailedPrecondition => "failed precondition",
            ErrorKind::InvalidArgument => "invalid argument",
            ErrorKind::PermissionDenied => "permission denied",
            ErrorKind::Unavailable => "unavailable",
            ErrorKind::Unimplemented => "unimplemented",
            ErrorKind::DeadlineExceeded => "deadline exceeded",
            ErrorKind::Internal => "internal",
        }
    }
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A process manager error.
pub struct Error {
    kind: ErrorKind,
    context: String,
    shim_message: Option<String>,
    source: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl Error {
    /// A new error with no source.
    pub(crate) fn new(kind: ErrorKind, context: impl Into<String>) -> Self {
        Error {
            kind,
            context: context.into(),
            shim_message: None,
            source: None,
        }
    }

    pub(crate) fn with_source(
        kind: ErrorKind,
        context: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Error {
            kind,
            context: context.into(),
            shim_message: None,
            source: Some(Box::new(source)),
        }
    }

    /// An I/O failure against a specific path, classified by its `ErrorKind`.
    pub(crate) fn io(path: impl AsRef<Path>, source: std::io::Error) -> Self {
        let kind = match source.kind() {
            std::io::ErrorKind::NotFound => ErrorKind::NotFound,
            std::io::ErrorKind::AlreadyExists => ErrorKind::AlreadyExists,
            std::io::ErrorKind::PermissionDenied => ErrorKind::PermissionDenied,
            std::io::ErrorKind::TimedOut => ErrorKind::DeadlineExceeded,
            std::io::ErrorKind::InvalidInput => ErrorKind::InvalidArgument,
            _ => ErrorKind::Internal,
        };
        Error {
            kind,
            context: format!("{}", path.as_ref().display()),
            shim_message: None,
            source: Some(Box::new(source)),
        }
    }

    pub(crate) fn invalid(context: impl Into<String>) -> Self {
        Error::new(ErrorKind::InvalidArgument, context)
    }

    pub(crate) fn internal(context: impl Into<String>) -> Self {
        Error::new(ErrorKind::Internal, context)
    }

    pub(crate) fn not_found(context: impl Into<String>) -> Self {
        Error::new(ErrorKind::NotFound, context)
    }

    pub(crate) fn unavailable(context: impl Into<String>) -> Self {
        Error::new(ErrorKind::Unavailable, context)
    }

    pub(crate) fn unimplemented(context: impl Into<String>) -> Self {
        Error::new(ErrorKind::Unimplemented, context)
    }

    /// Attaches the shim's own diagnostic, preserved verbatim.
    pub(crate) fn shim_said(mut self, message: impl Into<String>) -> Self {
        let message = message.into();
        if !message.is_empty() {
            self.shim_message = Some(message);
        }
        self
    }

    /// Prefixes additional context, keeping the kind and the shim's message.
    pub(crate) fn context(mut self, context: impl fmt::Display) -> Self {
        self.context = format!("{context}: {}", self.context);
        self
    }

    /// What went wrong.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// The shim's own diagnostic, where it gave one. Preserved verbatim
    /// because it is usually the only useful part.
    pub fn shim_message(&self) -> Option<&str> {
        self.shim_message.as_deref()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.kind, self.context)?;
        if let Some(message) = &self.shim_message {
            write!(f, ": {message}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Error")
            .field("kind", &self.kind)
            .field("context", &self.context)
            .field("shim_message", &self.shim_message)
            .field("source", &self.source.as_ref().map(|s| s.to_string()))
            .finish()
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.as_ref().map(|s| &**s as _)
    }
}

impl From<std::io::Error> for Error {
    fn from(source: std::io::Error) -> Self {
        let path = std::path::Path::new("");
        let mut err = Error::io(path, source);
        err.context = "io".to_string();
        err
    }
}

impl From<protobuf::Error> for Error {
    fn from(source: protobuf::Error) -> Self {
        Error::with_source(ErrorKind::Internal, "protobuf", source)
    }
}

impl From<serde_json::Error> for Error {
    fn from(source: serde_json::Error) -> Self {
        Error::with_source(ErrorKind::Internal, "json", source)
    }
}

/// Translates a ttrpc failure into the taxonomy.
///
/// A transport-level failure means the shim is gone or was never there, which
/// is [`ErrorKind::Unavailable`]. An `RpcStatus` carries containerd's own
/// `errdefs` code, which maps across directly.
impl From<ttrpc::Error> for Error {
    fn from(source: ttrpc::Error) -> Self {
        match &source {
            ttrpc::Error::RpcStatus(status) => {
                let kind = from_code(status.code());
                Error {
                    kind,
                    context: "shim rejected the request".to_string(),
                    shim_message: non_empty(status.message()),
                    source: Some(Box::new(source)),
                }
            }
            // The connection dropped, the socket was never there, or the peer
            // hung up mid-call. Reattaching will not help.
            ttrpc::Error::Socket(_)
            | ttrpc::Error::LocalClosed
            | ttrpc::Error::RemoteClosed
            | ttrpc::Error::Eof => {
                Error::with_source(ErrorKind::Unavailable, "shim is unreachable", source)
            }
            _ => Error::with_source(ErrorKind::Internal, "ttrpc", source),
        }
    }
}

fn non_empty(s: &str) -> Option<String> {
    (!s.trim().is_empty()).then(|| s.trim().to_string())
}

/// Maps a `google.rpc.Code` onto the taxonomy.
fn from_code(code: Code) -> ErrorKind {
    match code {
        Code::NOT_FOUND => ErrorKind::NotFound,
        Code::ALREADY_EXISTS => ErrorKind::AlreadyExists,
        Code::FAILED_PRECONDITION | Code::ABORTED => ErrorKind::FailedPrecondition,
        Code::INVALID_ARGUMENT | Code::OUT_OF_RANGE => ErrorKind::InvalidArgument,
        Code::PERMISSION_DENIED | Code::UNAUTHENTICATED => ErrorKind::PermissionDenied,
        Code::UNAVAILABLE => ErrorKind::Unavailable,
        Code::UNIMPLEMENTED => ErrorKind::Unimplemented,
        Code::DEADLINE_EXCEEDED | Code::CANCELLED => ErrorKind::DeadlineExceeded,
        // UNKNOWN is what containerd returns for an error it did not classify,
        // which is a shim-side fault rather than a caller mistake.
        _ => ErrorKind::Internal,
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rpc_status_codes_map_to_kinds() {
        for (code, want) in [
            (Code::NOT_FOUND, ErrorKind::NotFound),
            (Code::ALREADY_EXISTS, ErrorKind::AlreadyExists),
            (Code::FAILED_PRECONDITION, ErrorKind::FailedPrecondition),
            (Code::INVALID_ARGUMENT, ErrorKind::InvalidArgument),
            (Code::PERMISSION_DENIED, ErrorKind::PermissionDenied),
            (Code::UNAVAILABLE, ErrorKind::Unavailable),
            (Code::UNIMPLEMENTED, ErrorKind::Unimplemented),
            (Code::DEADLINE_EXCEEDED, ErrorKind::DeadlineExceeded),
            (Code::UNKNOWN, ErrorKind::Internal),
            (Code::INTERNAL, ErrorKind::Internal),
        ] {
            assert_eq!(from_code(code), want, "code {code:?}");
        }
    }

    #[test]
    fn shim_message_survives_translation() {
        let status = ttrpc::error::get_status(Code::NOT_FOUND, "container does not exist");
        let err: Error = ttrpc::Error::RpcStatus(status).into();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert_eq!(err.shim_message(), Some("container does not exist"));
        // The shim's own words are the useful part, so they must reach Display.
        assert!(err.to_string().contains("container does not exist"));
    }

    #[test]
    fn transport_failures_are_unavailable() {
        let err: Error = ttrpc::Error::Socket("no such file".into()).into();
        assert_eq!(err.kind(), ErrorKind::Unavailable);
        // There is no shim on the other end, so there is no shim message.
        assert_eq!(err.shim_message(), None);
    }

    #[test]
    fn io_errors_keep_their_kind() {
        let err = Error::io(
            "/run/x",
            std::io::Error::new(std::io::ErrorKind::PermissionDenied, "nope"),
        );
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(err.to_string().contains("/run/x"));
    }

    #[test]
    fn context_prefixes_without_changing_kind() {
        let err = Error::not_found("task abc").context("delete");
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert_eq!(err.to_string(), "not found: delete: task abc");
    }
}
