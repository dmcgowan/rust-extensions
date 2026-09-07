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

//! What a process reports about itself when the manager cannot call it.
//!
//! A managed process that serves a protocol the manager does not speak has no
//! RPC to answer "are you alive" or "what version are you". So it says both in
//! a bootstrap extension instead, and the manager reads them here.

use containerd_shim_protos::{
    bootstrap_api::BootstrapResult,
    protobuf::{well_known_types::any::Any, Message},
};

use crate::error::{Error, Result};

#[allow(clippy::all, unused_imports, non_snake_case)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/process_proto/mod.rs"));
}

pub use generated::process::ProcessInfo;

/// The type URL of [`ProcessInfo`] when carried as a bootstrap extension.
pub const PROCESS_INFO_TYPE_URL: &str =
    "type.googleapis.com/containerd.process.v1.ProcessInfo";

/// Reads the system shim extension from a bootstrap result, if present.
pub(crate) fn process_info(result: &BootstrapResult) -> Option<ProcessInfo> {
    for extension in &result.extensions {
        let any = extension.value.as_ref()?;
        if any.type_url == PROCESS_INFO_TYPE_URL {
            match ProcessInfo::parse_from_bytes(&any.value) {
                Ok(info) => return Some(info),
                Err(e) => {
                    // A malformed extension is the shim's fault, and dropping
                    // it silently would look like a shim that never sent one.
                    log::warn!("ignoring undecodable ProcessInfo extension: {e}");
                    return None;
                }
            }
        }
    }
    None
}

/// Packs a [`ProcessInfo`] as a bootstrap extension value.
///
/// Used by system shim binaries when reporting their bootstrap result.
pub fn pack_process_info(info: &ProcessInfo) -> Result<Any> {
    Ok(Any {
        type_url: PROCESS_INFO_TYPE_URL.to_string(),
        value: info.write_to_bytes()?,
        ..Default::default()
    })
}

/// A minimum version a caller is willing to join.
///
/// Only a lower bound is offered. There is one instance per id, so "refuse
/// anything older than this" is actionable — the caller can force a restart —
/// while an upper bound would leave a caller with nothing to do but fail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionRequirement {
    minimum: String,
}

impl VersionRequirement {
    /// Requires at least this version, compared component-wise on the leading
    /// numeric parts.
    pub fn at_least(version: impl Into<String>) -> Self {
        VersionRequirement {
            minimum: version.into(),
        }
    }

    pub fn minimum(&self) -> &str {
        &self.minimum
    }

    /// Whether a reported version satisfies the requirement.
    pub fn satisfied_by(&self, reported: &str) -> bool {
        compare_versions(reported, &self.minimum)
            .map(|ordering| ordering.is_ge())
            .unwrap_or(false)
    }

    pub(crate) fn check(&self, reported: &str) -> Result<()> {
        if reported.is_empty() {
            return Err(Error::new(
                crate::error::ErrorKind::FailedPrecondition,
                format!(
                    "running instance reports no version, cannot satisfy a requirement of {}",
                    self.minimum
                ),
            ));
        }
        if !self.satisfied_by(reported) {
            return Err(Error::new(
                crate::error::ErrorKind::FailedPrecondition,
                format!(
                    "running instance is {reported}, but {} or later is required",
                    self.minimum
                ),
            ));
        }
        Ok(())
    }
}

/// Compares two dotted version strings on their leading numeric components.
///
/// `v2.3.4`, `2.3.4` and `2.3.4-rc.1+meta` all compare on `[2, 3, 4]`. A
/// pre-release suffix is ignored rather than ordered, which is wrong by semver
/// but right here: the question is only whether a running service is new
/// enough, and treating `2.4.0-rc1` as older than `2.4.0` would force a
/// restart of an instance that already has the feature.
fn compare_versions(a: &str, b: &str) -> Option<std::cmp::Ordering> {
    let parts = |v: &str| -> Vec<u64> {
        v.trim()
            .trim_start_matches(['v', 'V'])
            .split(['.', '-', '+'])
            .map(|p| p.parse::<u64>())
            .take_while(|p| p.is_ok())
            .map(|p| p.unwrap_or_default())
            .collect()
    };
    let (mut a, mut b) = (parts(a), parts(b));
    if a.is_empty() || b.is_empty() {
        return None;
    }
    let len = a.len().max(b.len());
    a.resize(len, 0);
    b.resize(len, 0);
    Some(a.cmp(&b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_compare_component_wise() {
        let req = VersionRequirement::at_least("2.3.0");
        assert!(req.satisfied_by("2.3.0"));
        assert!(req.satisfied_by("2.3.4"));
        assert!(req.satisfied_by("v2.4.0"));
        assert!(req.satisfied_by("3.0.0"));
        assert!(!req.satisfied_by("2.2.9"));
        assert!(!req.satisfied_by("1.7.0"));
    }

    #[test]
    fn missing_components_are_zero() {
        // "2.3" and "2.3.0" name the same release.
        let req = VersionRequirement::at_least("2.3");
        assert!(req.satisfied_by("2.3.0"));
        assert!(!req.satisfied_by("2.2"));
    }

    #[test]
    fn prerelease_suffixes_are_ignored_deliberately() {
        // A release candidate already carries the feature, so forcing a
        // restart of it would be a downgrade in practice.
        let req = VersionRequirement::at_least("2.4.0");
        assert!(req.satisfied_by("2.4.0-rc.1"));
        assert!(req.satisfied_by("2.4.0+dev"));
    }

    #[test]
    fn unparseable_versions_never_satisfy() {
        let req = VersionRequirement::at_least("2.3.0");
        assert!(!req.satisfied_by("unknown"));
        assert!(!req.satisfied_by(""));
        // And the error says what was found, not just that it failed.
        let err = req.check("unknown").unwrap_err();
        assert!(err.to_string().contains("unknown"), "{err}");
    }

    #[test]
    fn info_round_trips_through_an_extension() {
        let info = ProcessInfo {
            pid: 4242,
            version: "2.3.4".into(),
            config_id: "abc".into(),
            ready: true,
            ..Default::default()
        };
        let any = pack_process_info(&info).unwrap();
        assert_eq!(any.type_url, PROCESS_INFO_TYPE_URL);

        let mut result = BootstrapResult::new();
        result.extensions.push(containerd_shim_protos::bootstrap_api::Extension {
            value: containerd_shim_protos::protobuf::MessageField::some(any),
            ..Default::default()
        });
        assert_eq!(process_info(&result), Some(info));
    }

    #[test]
    fn absent_extension_reads_as_none() {
        assert_eq!(process_info(&BootstrapResult::new()), None);
    }
}
