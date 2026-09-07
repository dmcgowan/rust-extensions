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

//! The shim bootstrap handshake.
//!
//! A shim is started with a [`BootstrapParams`] protobuf on its stdin and
//! answers with a [`BootstrapResult`] on its stdout. The result is then
//! persisted to `<bundle>/bootstrap.json` so the shim can be reattached to
//! after the caller restarts.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

use containerd_shim_protos::{
    bootstrap_api::{BootstrapResult, Capability},
    protobuf::{well_known_types::any::Any, EnumOrUnknown, Message, MessageField},
};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// The highest bootstrap version this crate implements.
///
/// Mirrors containerd's `CurrentShimVersion`. Version 3 selects the
/// `containerd.task.v3.Task` service; version 2, and the legacy protocol where
/// a shim writes a bare socket address to stdout, select
/// `containerd.task.v2.Task`.
pub const CURRENT_SHIM_VERSION: i32 = 3;

/// Which bootstrap protocol a program speaks.
///
/// The protocol is the whole launch contract, not only the payloads: it
/// decides the argv, the environment, what goes on stdin, and how to read what
/// comes back on stdout. Naming it makes the choice explicit rather than a
/// fallback chain buried in a parse function.
///
/// Closed for now. Opening it into a trait later is additive; narrowing a
/// public trait afterwards would not be.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum BootstrapProtocol {
    /// Send containerd's `BootstrapParams`, and accept whichever reply shape
    /// arrives: a `BootstrapResult` protobuf, its JSON form, or a bare
    /// address from a program predating either.
    ///
    /// The right default. A program that understands the current protocol
    /// answers in it, and one that does not is still understood.
    #[default]
    Auto,
    /// containerd 2.3 and later: `BootstrapParams` in, `BootstrapResult` out.
    /// Refuses a reply in any older shape.
    ContainerdV3,
    /// Before containerd 2.3: an `Any` of options in, a bare socket address
    /// out.
    ContainerdLegacy,
}

impl BootstrapProtocol {
    /// A short, stable name, for logs and for anything that records which
    /// protocol was used.
    pub fn as_str(&self) -> &'static str {
        match self {
            BootstrapProtocol::Auto => "auto",
            BootstrapProtocol::ContainerdV3 => "containerd-v3",
            BootstrapProtocol::ContainerdLegacy => "containerd-legacy",
        }
    }

    /// Whether typed start-up parameters are written to stdin.
    pub(crate) fn sends_params(&self) -> bool {
        !matches!(self, BootstrapProtocol::ContainerdLegacy)
    }

    /// Whether a reply that is only an address is acceptable.
    pub(crate) fn accepts_bare_address(&self) -> bool {
        !matches!(self, BootstrapProtocol::ContainerdV3)
    }
}

impl std::fmt::Display for BootstrapProtocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The file a bootstrap result is persisted to, relative to the bundle.
pub const BOOTSTRAP_FILE_NAME: &str = "bootstrap.json";

/// The file pre-2.0 shims wrote their socket address to, relative to the
/// bundle. Read only to migrate an existing bundle.
pub const LEGACY_ADDRESS_FILE_NAME: &str = "address";

/// Interprets what a shim wrote to stdout in response to `start`.
///
/// Three encodings are accepted, in the order containerd tries them:
///
/// 1. a binary protobuf [`BootstrapResult`], which is what current shims emit;
/// 2. JSON, which is also the on-disk form of `bootstrap.json`;
/// 3. a bare socket address, the pre-2.0 protocol, taken to mean ttrpc at
///    version 2.
///
/// Note that containerd checks the version only on the JSON and bare-address
/// paths; a protobuf result claiming a future version is accepted there. This
/// implementation checks every path, so an unimplemented protocol is refused
/// rather than mis-dispatched.
pub fn parse_start_response(response: &[u8]) -> Result<BootstrapResult> {
    parse_start_response_as(response, BootstrapProtocol::Auto)
}

/// The same, restricted to what one protocol permits.
pub fn parse_start_response_as(
    response: &[u8],
    protocol: BootstrapProtocol,
) -> Result<BootstrapResult> {
    if let Ok(result) = BootstrapResult::parse_from_bytes(response) {
        return check_version(result);
    }

    let trimmed = trim_ascii_whitespace(response);

    let result = match serde_json::from_slice::<BootstrapJson>(trimmed) {
        Ok(json) if json.version >= 2 => json.into(),
        // Either not JSON at all, or JSON that predates the version field. A
        // program older than the protocol writes only its socket address, so
        // take the payload verbatim as that address -- but only where the
        // caller allowed that shape.
        _ if protocol.accepts_bare_address() => BootstrapResult {
            version: 2,
            address: String::from_utf8_lossy(trimmed).into_owned(),
            protocol: "ttrpc".to_string(),
            ..Default::default()
        },
        _ => {
            return Err(Error::invalid(format!(
                "reply is not a {protocol} bootstrap result, and that protocol does not \
                 accept a bare address"
            )))
        }
    };

    check_version(result)
}

fn check_version(result: BootstrapResult) -> Result<BootstrapResult> {
    if result.version > CURRENT_SHIM_VERSION {
        // Unimplemented rather than Internal: the shim is fine, this build is
        // too old to talk to it, and a caller may reasonably fall back.
        return Err(Error::unimplemented(format!(
            "shim reported bootstrap version {}, only up to {CURRENT_SHIM_VERSION} is supported",
            result.version,
        )));
    }
    Ok(result)
}

fn trim_ascii_whitespace(mut b: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = b {
        if first.is_ascii_whitespace() {
            b = rest;
        } else {
            break;
        }
    }
    while let [rest @ .., last] = b {
        if last.is_ascii_whitespace() {
            b = rest;
        } else {
            break;
        }
    }
    b
}

/// Reads `<bundle>/bootstrap.json`, falling back to migrating a legacy
/// `<bundle>/address` file if it is absent.
///
/// Returns `Ok(None)` when the bundle carries neither.
pub fn read_bootstrap(bundle: &Path) -> Result<Option<BootstrapResult>> {
    let path = bundle.join(BOOTSTRAP_FILE_NAME);
    match std::fs::read(&path) {
        Ok(data) => return parse_start_response(&data).map(Some),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(Error::io(path, e)),
    }

    // A bundle created before the bootstrap protocol carries only the socket
    // address, which always meant ttrpc at version 2.
    let legacy = bundle.join(LEGACY_ADDRESS_FILE_NAME);
    match std::fs::read(&legacy) {
        Ok(data) => {
            let result = BootstrapResult {
                version: 2,
                address: String::from_utf8_lossy(trim_ascii_whitespace(&data)).into_owned(),
                protocol: "ttrpc".to_string(),
                ..Default::default()
            };
            write_bootstrap(bundle, &result)?;
            Ok(Some(result))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::io(legacy, e)),
    }
}

/// Writes `<bundle>/bootstrap.json` atomically, in the same JSON shape
/// containerd uses.
pub fn write_bootstrap(bundle: &Path, result: &BootstrapResult) -> Result<()> {
    let path = bundle.join(BOOTSTRAP_FILE_NAME);
    let data = serde_json::to_vec(&BootstrapJson::from(result))?;
    write_atomic(&path, &data, 0o644)
}

fn write_atomic(path: &Path, data: &[u8], mode: u32) -> Result<()> {
    use std::io::Write;

    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let tmp: PathBuf = dir.join(format!(
        ".{}.tmp",
        path.file_name().unwrap_or_default().to_string_lossy()
    ));

    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode);
    }
    #[cfg(not(unix))]
    let _ = mode;

    let mut f = opts.open(&tmp).map_err(|e| Error::io(&tmp, e))?;
    f.write_all(data)
        .and_then(|()| f.sync_all())
        .map_err(|e| Error::io(&tmp, e))?;
    drop(f);

    std::fs::rename(&tmp, path).map_err(|e| Error::io(path, e))
}

/// The JSON encoding of [`BootstrapResult`].
///
/// This mirrors what Go's `encoding/json` produces for the generated struct,
/// which is *not* protojson: field names are the proto names rather than
/// lowerCamelCase, empty fields are omitted, enums are bare integers, and
/// `Any.value` is standard base64.
///
/// Field names are also accepted in the Go-exported PascalCase form, because
/// `encoding/json` matches case-insensitively when decoding and some shims
/// emit that shape.
#[derive(Debug, Default, Serialize, Deserialize)]
struct BootstrapJson {
    #[serde(default, skip_serializing_if = "is_zero", alias = "Version")]
    version: i32,
    #[serde(default, skip_serializing_if = "String::is_empty", alias = "Address")]
    address: String,
    #[serde(default, skip_serializing_if = "String::is_empty", alias = "Protocol")]
    protocol: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty", alias = "Capabilities")]
    capabilities: Vec<i32>,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        alias = "Metadata"
    )]
    metadata: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty", alias = "Extensions")]
    extensions: Vec<ExtensionJson>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct ExtensionJson {
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "Value")]
    value: Option<AnyJson>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct AnyJson {
    #[serde(default, skip_serializing_if = "String::is_empty", alias = "TypeUrl")]
    type_url: String,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "base64_bytes",
        alias = "Value"
    )]
    value: Vec<u8>,
}

fn is_zero(v: &i32) -> bool {
    *v == 0
}

mod base64_bytes {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&STANDARD.encode(v))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        // Go emits `null` for a nil slice when the field is not omitted.
        let Some(s) = Option::<String>::deserialize(d)? else {
            return Ok(Vec::new());
        };
        STANDARD.decode(s).map_err(serde::de::Error::custom)
    }
}

impl From<&BootstrapResult> for BootstrapJson {
    fn from(r: &BootstrapResult) -> Self {
        Self {
            version: r.version,
            address: r.address.clone(),
            protocol: r.protocol.clone(),
            capabilities: r.capabilities.iter().map(|c| c.value()).collect(),
            metadata: r
                .metadata
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            extensions: r
                .extensions
                .iter()
                .map(|e| ExtensionJson {
                    value: e.value.as_ref().map(|a| AnyJson {
                        type_url: a.type_url.clone(),
                        value: a.value.clone(),
                    }),
                })
                .collect(),
        }
    }
}

impl From<BootstrapJson> for BootstrapResult {
    fn from(j: BootstrapJson) -> Self {
        BootstrapResult {
            version: j.version,
            address: j.address,
            protocol: j.protocol,
            capabilities: j
                .capabilities
                .into_iter()
                .map(EnumOrUnknown::<Capability>::from_i32)
                .collect(),
            metadata: j.metadata.into_iter().collect(),
            extensions: j
                .extensions
                .into_iter()
                .map(|e| containerd_shim_protos::bootstrap_api::Extension {
                    value: MessageField::from_option(e.value.map(|a| Any {
                        type_url: a.type_url,
                        value: a.value,
                        ..Default::default()
                    })),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_is_the_default_and_accepts_every_shape() {
        // The fallback chain used to be implicit. Naming it is the point, so
        // the default has to be the permissive one or nothing works.
        assert_eq!(BootstrapProtocol::default(), BootstrapProtocol::Auto);
        assert!(BootstrapProtocol::Auto.accepts_bare_address());
        assert!(BootstrapProtocol::Auto.sends_params());
    }

    #[test]
    fn v3_refuses_a_reply_it_did_not_ask_for() {
        // A program answering with a bare address is not speaking v3, and
        // silently accepting it would hide a version mismatch.
        let err =
            parse_start_response_as(b"/run/some/socket", BootstrapProtocol::ContainerdV3)
                .unwrap_err();
        assert_eq!(err.kind(), crate::error::ErrorKind::InvalidArgument);
        assert!(err.to_string().contains("containerd-v3"), "{err}");
    }

    #[test]
    fn legacy_sends_no_params_and_takes_a_bare_address() {
        let legacy = BootstrapProtocol::ContainerdLegacy;
        // The pre-2.3 contract puts an `Any` of options on stdin, not
        // `BootstrapParams`, so the manager must not write the newer payload.
        assert!(!legacy.sends_params());
        assert!(legacy.accepts_bare_address());

        let result = parse_start_response_as(b"/run/some/socket", legacy).unwrap();
        assert_eq!(result.address, "/run/some/socket");
        assert_eq!(result.protocol, "ttrpc");
    }

    #[test]
    fn every_protocol_reads_a_current_reply() {
        // Whatever was asked for, a `BootstrapResult` is understood: a program
        // may answer in a newer dialect than the one requested.
        let current = BootstrapResult {
            version: 3,
            address: "unix:///run/s/abc".to_string(),
            protocol: "ttrpc".to_string(),
            ..Default::default()
        };
        let bytes = current.write_to_bytes().unwrap();
        for protocol in [
            BootstrapProtocol::Auto,
            BootstrapProtocol::ContainerdV3,
            BootstrapProtocol::ContainerdLegacy,
        ] {
            let got = parse_start_response_as(&bytes, protocol).unwrap();
            assert_eq!(got.address, "unix:///run/s/abc", "{protocol}");
        }
    }

    #[test]
    fn protocols_have_stable_names() {
        // Recorded in logs and, eventually, in configuration.
        assert_eq!(BootstrapProtocol::Auto.to_string(), "auto");
        assert_eq!(BootstrapProtocol::ContainerdV3.to_string(), "containerd-v3");
        assert_eq!(
            BootstrapProtocol::ContainerdLegacy.to_string(),
            "containerd-legacy"
        );
    }
}
