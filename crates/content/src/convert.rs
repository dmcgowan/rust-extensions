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

//! Conversions between GRPC and native types.

use std::time::SystemTime;

use tonic::Status as GrpcStatus;

use crate::{api::content::v1 as grpc, Digest, Info, Status};

/// Parses a digest from a request field.
pub(crate) fn parse_digest(field: &str, s: &str) -> Result<Digest, GrpcStatus> {
    Digest::parse(s).map_err(|err| GrpcStatus::invalid_argument(format!("{field}: {err}")))
}

/// Parses an optional digest, where an empty string means none.
pub(crate) fn parse_optional_digest(field: &str, s: &str) -> Result<Option<Digest>, GrpcStatus> {
    if s.is_empty() {
        Ok(None)
    } else {
        parse_digest(field, s).map(Some)
    }
}

/// Converts a non-negative protobuf integer.
pub(crate) fn to_u64(field: &str, v: i64) -> Result<u64, GrpcStatus> {
    u64::try_from(v)
        .map_err(|_| GrpcStatus::invalid_argument(format!("{field} must not be negative")))
}

/// Converts a size or offset for a protobuf field.
pub(crate) fn to_i64(v: u64) -> i64 {
    // Content larger than i64::MAX bytes cannot exist on any filesystem.
    i64::try_from(v).unwrap_or(i64::MAX)
}

pub(crate) fn timestamp(t: SystemTime) -> Option<prost_types::Timestamp> {
    Some(t.into())
}

fn from_timestamp(
    field: &str,
    t: Option<prost_types::Timestamp>,
) -> Result<SystemTime, GrpcStatus> {
    match t {
        None => Ok(SystemTime::UNIX_EPOCH),
        Some(t) => SystemTime::try_from(t)
            .map_err(|err| GrpcStatus::invalid_argument(format!("{field}: {err}"))),
    }
}

impl From<Info> for grpc::Info {
    fn from(info: Info) -> Self {
        grpc::Info {
            digest: info.digest.to_string(),
            size: to_i64(info.size),
            created_at: timestamp(info.created_at),
            updated_at: timestamp(info.updated_at),
            labels: info.labels,
        }
    }
}

impl TryFrom<grpc::Info> for Info {
    type Error = GrpcStatus;

    fn try_from(info: grpc::Info) -> Result<Self, Self::Error> {
        Ok(Info {
            digest: parse_digest("digest", &info.digest)?,
            size: to_u64("size", info.size)?,
            created_at: from_timestamp("created_at", info.created_at)?,
            updated_at: from_timestamp("updated_at", info.updated_at)?,
            labels: info.labels,
        })
    }
}

impl From<Status> for grpc::Status {
    fn from(status: Status) -> Self {
        grpc::Status {
            started_at: timestamp(status.started_at),
            updated_at: timestamp(status.updated_at),
            r#ref: status.r#ref,
            offset: to_i64(status.offset),
            total: to_i64(status.total),
            expected: status.expected.map(|d| d.to_string()).unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn info_round_trips() {
        let info = Info {
            digest: Digest::of(b"x"),
            size: 1,
            created_at: SystemTime::UNIX_EPOCH + Duration::from_secs(10),
            updated_at: SystemTime::UNIX_EPOCH + Duration::from_secs(20),
            labels: [("k".to_string(), "v".to_string())].into(),
        };
        let back = Info::try_from(grpc::Info::from(info.clone())).unwrap();
        assert_eq!(back, info);
    }

    #[test]
    fn rejects_invalid_fields() {
        let info = grpc::Info {
            digest: "sha256:nope".into(),
            ..Default::default()
        };
        assert_eq!(
            Info::try_from(info).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let info = grpc::Info {
            digest: Digest::of(b"x").to_string(),
            size: -1,
            ..Default::default()
        };
        assert_eq!(
            Info::try_from(info).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn empty_digest_is_none() {
        assert_eq!(parse_optional_digest("expected", "").unwrap(), None);
        assert!(parse_optional_digest("expected", "md5:00").is_err());
    }
}
