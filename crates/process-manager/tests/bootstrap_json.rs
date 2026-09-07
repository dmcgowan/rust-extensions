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

//! Interop tests for the bootstrap handshake and `bootstrap.json`.
//!
//! The JSON fixtures are what Go's `encoding/json` produces for containerd's
//! generated `BootstrapResult` struct. This is deliberately not protojson: the
//! keys are proto field names, empty fields are omitted, enums are bare
//! integers and `Any.value` is standard base64. A bundle written by containerd
//! must be readable here and vice versa.

use containerd_process_manager::{
    api, bootstrap_api::BootstrapResult, parse_start_response, read_bootstrap, write_bootstrap,
    ErrorKind, CURRENT_SHIM_VERSION,
};
use protobuf::Message;

/// What containerd writes to `<bundle>/bootstrap.json` for a v3 ttrpc shim.
const GO_JSON: &str = r#"{"version":3,"address":"unix:///run/containerd/s/9f8c4d3a2b1e0f7c6d5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e","protocol":"ttrpc"}"#;

/// The same, for a shim advertising `MountCapabilities` and metadata.
const GO_JSON_CAPS: &str = r#"{"version":3,"address":"unix:///run/containerd/s/abc","protocol":"ttrpc","metadata":{"runtime":"nerdbox"},"extensions":[{"value":{"type_url":"type.googleapis.com/containerd.types.MountCapabilities","value":"CgVlcm9mcxIFbWtkaXISBmZvcm1hdA=="}}]}"#;

/// The binary protobuf a v3 shim writes to stdout, as produced by Go.
const GO_PROTOBUF: &str = "08031259756e69783a2f2f2f72756e2f636f6e7461696e6572642f732f39663863346433613262316530663763366435\
613462336332643165306639613862376336643565346633613262316330643965386637613662356334643365\
1a057474727063";

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn parses_protobuf_response() {
    let result = parse_start_response(&unhex(GO_PROTOBUF)).unwrap();
    assert_eq!(result.version, 3);
    assert_eq!(result.protocol, "ttrpc");
    assert!(result.address.starts_with("unix:///run/containerd/s/"));
}

#[test]
fn parses_json_response() {
    let result = parse_start_response(GO_JSON.as_bytes()).unwrap();
    assert_eq!(result.version, 3);
    assert_eq!(result.protocol, "ttrpc");
    assert_eq!(
        result.address,
        "unix:///run/containerd/s/9f8c4d3a2b1e0f7c6d5a4b3c2d1e0f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e"
    );
}

#[test]
fn parses_json_with_extensions() {
    let result = parse_start_response(GO_JSON_CAPS.as_bytes()).unwrap();
    assert_eq!(
        result.metadata.get("runtime").map(String::as_str),
        Some("nerdbox")
    );
    assert_eq!(result.extensions.len(), 1);

    let any = result.extensions[0].value.as_ref().unwrap();
    assert_eq!(
        any.type_url,
        "type.googleapis.com/containerd.types.MountCapabilities"
    );

    // The base64 payload must survive as bytes, or a shim's declaration of the
    // mounts it handles itself would be lost on reload.
    let caps = api::MountCapabilities::parse_from_bytes(&any.value).unwrap();
    assert_eq!(caps.types, vec!["erofs"]);
    assert_eq!(caps.transforms, vec!["mkdir", "format"]);
}

#[test]
fn serializes_byte_identically_to_go() {
    for json in [GO_JSON, GO_JSON_CAPS] {
        let result = parse_start_response(json.as_bytes()).unwrap();
        let tmp = tempfile::tempdir().unwrap();
        write_bootstrap(tmp.path(), &result).unwrap();

        let written = std::fs::read_to_string(tmp.path().join("bootstrap.json")).unwrap();
        assert_eq!(written, json, "bootstrap.json must match containerd's");
    }
}

#[test]
fn accepts_go_exported_field_names() {
    // encoding/json matches field names case-insensitively when decoding, and
    // some shims emit the Go-exported PascalCase form.
    let result =
        parse_start_response(br#"{"Version":3,"Address":"unix:///tmp/s","Protocol":"ttrpc"}"#)
            .unwrap();
    assert_eq!(result.version, 3);
    assert_eq!(result.address, "unix:///tmp/s");
}

#[test]
fn falls_back_to_bare_address() {
    // The pre-2.0 protocol: the shim writes only its socket path.
    let result = parse_start_response(b"/run/containerd/s/abc\n").unwrap();
    assert_eq!(result.version, 2);
    assert_eq!(result.protocol, "ttrpc");
    assert_eq!(result.address, "/run/containerd/s/abc");
}

#[test]
fn json_without_a_version_is_treated_as_a_bare_address() {
    // Matches containerd: JSON that parses but predates the version field is
    // ambiguous, so the payload is taken verbatim as the address.
    let payload = br#"{"address":"/somedirectory/somesocket","protocol":"ttrpc"}"#;
    let result = parse_start_response(payload).unwrap();
    assert_eq!(result.version, 2);
    assert_eq!(result.address, String::from_utf8_lossy(payload));
}

#[test]
fn rejects_a_future_version() {
    let err = parse_start_response(br#"{"Version":4,"Address":"/tmp/s","Protocol":"ttrpc"}"#)
        .unwrap_err();
    // Unimplemented rather than Internal: the shim is fine, this build is too
    // old to talk to it, and a caller may reasonably fall back.
    assert_eq!(err.kind(), ErrorKind::Unimplemented, "unexpected error: {err}");
    assert!(err.to_string().contains('4'), "{err}");
    assert!(
        err.to_string().contains(&CURRENT_SHIM_VERSION.to_string()),
        "the message should say what is supported: {err}"
    );
}

#[test]
fn rejects_a_future_version_sent_as_protobuf() {
    // containerd checks the version only on its JSON path, so a protobuf
    // result claiming a future version slips through there. Refuse it here
    // rather than dispatching on a protocol we do not implement.
    let future = BootstrapResult {
        version: CURRENT_SHIM_VERSION + 1,
        address: "unix:///tmp/s".to_string(),
        protocol: "ttrpc".to_string(),
        ..Default::default()
    };
    let err = parse_start_response(&future.write_to_bytes().unwrap()).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unimplemented, "unexpected error: {err}");
}

#[test]
fn round_trips_through_a_bundle() {
    let tmp = tempfile::tempdir().unwrap();
    let result = parse_start_response(GO_JSON_CAPS.as_bytes()).unwrap();

    write_bootstrap(tmp.path(), &result).unwrap();
    let read = read_bootstrap(tmp.path()).unwrap().unwrap();

    assert_eq!(read, result);
}

#[test]
fn reports_a_bundle_with_no_bootstrap() {
    let tmp = tempfile::tempdir().unwrap();
    assert!(read_bootstrap(tmp.path()).unwrap().is_none());
}

#[test]
fn migrates_a_legacy_address_file() {
    // A bundle created before the bootstrap protocol carries only `address`,
    // which always meant ttrpc at version 2.
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(
        tmp.path().join("address"),
        b"unix:///run/containerd/s/old\n",
    )
    .unwrap();

    let result = read_bootstrap(tmp.path()).unwrap().unwrap();
    assert_eq!(result.version, 2);
    assert_eq!(result.protocol, "ttrpc");
    assert_eq!(result.address, "unix:///run/containerd/s/old");

    // The migration is persisted, so the legacy file is consulted only once.
    assert!(tmp.path().join("bootstrap.json").is_file());
    assert_eq!(read_bootstrap(tmp.path()).unwrap().unwrap(), result);
}

#[cfg(unix)]
#[test]
fn bootstrap_json_is_written_world_readable() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let result = parse_start_response(GO_JSON.as_bytes()).unwrap();
    write_bootstrap(tmp.path(), &result).unwrap();

    let mode = std::fs::metadata(tmp.path().join("bootstrap.json"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o644, "containerd writes this mode");
}
