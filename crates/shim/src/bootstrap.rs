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

//! The shim side of the bootstrap protocol.
//!
//! containerd 2.3 replaced the scattered start-up configuration -- flags,
//! environment variables, an `Any` on stdin -- with a single versioned
//! protocol: containerd writes [`BootstrapParams`] to the shim's stdin, and
//! the shim answers on stdout with a [`BootstrapResult`].
//!
//! Both halves have to keep working. An older containerd writes an
//! `Any<Options>` to stdin and expects a bare address back, and a shim that
//! only spoke the new protocol would be unusable with it. So the payload is
//! classified on arrival and the reply matches whichever arrived.

use std::io::Read;

use containerd_shim_protos::{
    api::MountCapabilities,
    protobuf::{well_known_types::any::Any, Message, MessageField},
    shim::oci::Options,
};

use crate::{
    args::Flags,
    error::{Error, Result},
};

pub use containerd_shim_protos::bootstrap_api::{
    BootstrapParams, BootstrapResult, Extension, LogLevel,
};

/// The bootstrap version this crate implements.
pub const CURRENT_SHIM_VERSION: i32 = 3;

/// The version reported to a caller that did not use the bootstrap protocol.
const LEGACY_SHIM_VERSION: i32 = 2;

/// The type URL a runc-family shim's options travel under.
pub const RUNC_OPTIONS_TYPE_URL: &str = "type.googleapis.com/containerd.runc.v1.Options";

/// The type URL for advertised mount capabilities.
pub const MOUNT_CAPABILITIES_TYPE_URL: &str =
    "type.googleapis.com/containerd.types.MountCapabilities";

/// How the shim was started.
#[derive(Debug, Clone, PartialEq, Default)]
// `BootstrapParams` is much larger than the unit variant, but there is exactly
// one `Caller` per shim process and boxing it would only add an indirection to
// every field read.
#[allow(clippy::large_enum_variant)]
pub enum Caller {
    /// containerd 2.3 or later, or any caller speaking the bootstrap protocol.
    Bootstrap(BootstrapParams),
    /// An older caller: an `Any<Options>` on stdin, and a bare address
    /// expected on stdout.
    #[default]
    Legacy,
}

/// Everything the shim learned at start-up.
///
/// The default is a legacy caller with no options, which is what a shim that
/// was handed nothing on stdin should assume.
#[derive(Debug, Clone, Default)]
pub struct Bootstrap {
    caller: Caller,
    options: Options,
}

impl Bootstrap {
    /// Reads and classifies the start-up payload on stdin.
    ///
    /// Reads stdin exactly once. This matters: the payload used to be read
    /// again further down, in the cgroup setup, which quietly meant whichever
    /// read came second saw nothing.
    pub fn read(flags: &Flags) -> Result<Self> {
        let mut data = Vec::new();
        std::io::stdin()
            .read_to_end(&mut data)
            .map_err(io_error!(e, "read stdin"))?;
        Self::classify(&data, flags)
    }

    /// Classifies a start-up payload.
    pub fn classify(data: &[u8], flags: &Flags) -> Result<Self> {
        if data.is_empty() {
            return Ok(Bootstrap {
                caller: Caller::Legacy,
                options: Options::default(),
            });
        }

        // `BootstrapParams` and `Any` are ambiguous on the wire: both start
        // with a length-delimited string. What distinguishes them is that
        // containerd requires `instance_id` and `namespace` to match the `-id`
        // and `-namespace` flags exactly, and an `Any`'s type_url will not.
        if let Ok(params) = BootstrapParams::parse_from_bytes(data)
            && params.instance_id == flags.id && params.namespace == flags.namespace {
                let options = runc_options(&params)?;
                return Ok(Bootstrap {
                    caller: Caller::Bootstrap(params),
                    options,
                });
            }

        // Not the bootstrap protocol, so it is the older `Any<Options>`. A
        // failure here is a real one: something was sent and it was neither.
        let options = Any::parse_from_bytes(data)
            .and_then(|any| Options::parse_from_bytes(&any.value))
            .map_err(|e| {
                Error::InvalidArgument(format!(
                    "stdin is neither BootstrapParams for {:?} nor an Any<Options>: {e}",
                    flags.id
                ))
            })?;

        Ok(Bootstrap {
            caller: Caller::Legacy,
            options,
        })
    }

    /// How the shim was started.
    pub fn caller(&self) -> &Caller {
        &self.caller
    }

    /// The runc-family options, from wherever they arrived.
    pub fn options(&self) -> &Options {
        &self.options
    }

    /// The log level the caller asked for, if it said.
    pub fn log_level(&self) -> Option<LogLevel> {
        match &self.caller {
            Caller::Bootstrap(params) => params.log_level.enum_value().ok(),
            Caller::Legacy => None,
        }
    }

    /// The directory the caller wants the shim's socket in, if it named one.
    pub fn socket_dir(&self) -> Option<&str> {
        match &self.caller {
            Caller::Bootstrap(params) => params.socket_dir.as_deref(),
            Caller::Legacy => None,
        }
    }

    /// Encodes the reply for whichever caller this is.
    ///
    /// A bootstrap caller gets a `BootstrapResult`; an older one gets the bare
    /// address it is expecting. Sending the wrong one to either is not a
    /// degraded experience, it is a shim that cannot be talked to.
    pub fn encode_result(&self, address: &str, capabilities: Option<MountCapabilities>) -> Result<Vec<u8>> {
        match &self.caller {
            Caller::Legacy => Ok(address.as_bytes().to_vec()),
            Caller::Bootstrap(_) => {
                let mut result = BootstrapResult {
                    version: CURRENT_SHIM_VERSION,
                    address: address.to_string(),
                    protocol: "ttrpc".to_string(),
                    ..Default::default()
                };

                if let Some(capabilities) = capabilities {
                    result.extensions.push(Extension {
                        value: MessageField::some(Any {
                            type_url: MOUNT_CAPABILITIES_TYPE_URL.to_string(),
                            value: capabilities.write_to_bytes()?,
                            ..Default::default()
                        }),
                        ..Default::default()
                    });
                }

                Ok(result.write_to_bytes()?)
            }
        }
    }

    /// The bootstrap version this shim is answering as.
    pub fn version(&self) -> i32 {
        match self.caller {
            Caller::Bootstrap(_) => CURRENT_SHIM_VERSION,
            Caller::Legacy => LEGACY_SHIM_VERSION,
        }
    }
}

/// Extracts runc-family options from the bootstrap extensions.
fn runc_options(params: &BootstrapParams) -> Result<Options> {
    for extension in &params.extensions {
        let Some(any) = extension.value.as_ref() else {
            continue;
        };
        // Match on the suffix so both the bare protobuf full name and the
        // `type.googleapis.com/` form are accepted; containerd's own typeurl
        // uses the bare one and the well-known-types convention uses the other.
        if any.type_url.ends_with("containerd.runc.v1.Options")
            || any.type_url.ends_with("containerd.runc.v2.Options")
        {
            return Ok(Options::parse_from_bytes(&any.value)?);
        }
    }
    Ok(Options::default())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flags(id: &str, namespace: &str) -> Flags {
        Flags {
            id: id.to_string(),
            namespace: namespace.to_string(),
            ..Default::default()
        }
    }

    fn params(id: &str, namespace: &str) -> BootstrapParams {
        BootstrapParams {
            instance_id: id.to_string(),
            namespace: namespace.to_string(),
            containerd_version: "2.3.4".to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn empty_stdin_is_a_legacy_caller() {
        // containerd sends nothing when there are no options, and expects a
        // bare address back.
        let boot = Bootstrap::classify(&[], &flags("c1", "default")).unwrap();
        assert_eq!(boot.caller(), &Caller::Legacy);
        assert_eq!(
            boot.encode_result("unix:///run/s/abc", None).unwrap(),
            b"unix:///run/s/abc".to_vec()
        );
    }

    #[test]
    fn bootstrap_params_are_recognised() {
        let data = params("c1", "default").write_to_bytes().unwrap();
        let boot = Bootstrap::classify(&data, &flags("c1", "default")).unwrap();
        assert!(matches!(boot.caller(), Caller::Bootstrap(_)));
        assert_eq!(boot.version(), CURRENT_SHIM_VERSION);

        let encoded = boot.encode_result("unix:///run/s/abc", None).unwrap();
        let result = BootstrapResult::parse_from_bytes(&encoded).unwrap();
        assert_eq!(result.version, CURRENT_SHIM_VERSION);
        assert_eq!(result.address, "unix:///run/s/abc");
        assert_eq!(result.protocol, "ttrpc");
    }

    #[test]
    fn a_legacy_any_is_still_understood() {
        // An older containerd writes the runc options as an Any. It must keep
        // working, or this shim becomes unusable with it.
        let mut options = Options::new();
        options.binary_name = "runc".to_string();
        options.shim_cgroup = "/test".to_string();

        let any = Any {
            type_url: RUNC_OPTIONS_TYPE_URL.to_string(),
            value: options.write_to_bytes().unwrap(),
            ..Default::default()
        };

        let boot =
            Bootstrap::classify(&any.write_to_bytes().unwrap(), &flags("c1", "default")).unwrap();
        assert_eq!(boot.caller(), &Caller::Legacy);
        assert_eq!(boot.options().binary_name, "runc");
        assert_eq!(boot.options().shim_cgroup, "/test");
        // And it gets a bare address back, not a BootstrapResult.
        assert_eq!(
            boot.encode_result("unix:///s", None).unwrap(),
            b"unix:///s".to_vec()
        );
    }

    #[test]
    fn options_ride_in_a_bootstrap_extension() {
        let mut options = Options::new();
        options.binary_name = "/usr/bin/runc".to_string();

        let mut p = params("c1", "default");
        p.extensions.push(Extension {
            value: MessageField::some(Any {
                type_url: RUNC_OPTIONS_TYPE_URL.to_string(),
                value: options.write_to_bytes().unwrap(),
                ..Default::default()
            }),
            ..Default::default()
        });

        let boot = Bootstrap::classify(&p.write_to_bytes().unwrap(), &flags("c1", "default"))
            .unwrap();
        assert_eq!(boot.options().binary_name, "/usr/bin/runc");
    }

    #[test]
    fn the_bare_protobuf_name_is_accepted_too() {
        // containerd's own typeurl registers types by their bare full name,
        // without the type.googleapis.com prefix.
        let mut options = Options::new();
        options.binary_name = "runc".to_string();

        let mut p = params("c1", "default");
        p.extensions.push(Extension {
            value: MessageField::some(Any {
                type_url: "containerd.runc.v1.Options".to_string(),
                value: options.write_to_bytes().unwrap(),
                ..Default::default()
            }),
            ..Default::default()
        });

        let boot = Bootstrap::classify(&p.write_to_bytes().unwrap(), &flags("c1", "default"))
            .unwrap();
        assert_eq!(boot.options().binary_name, "runc");
    }

    #[test]
    fn a_mismatched_id_is_not_a_bootstrap_caller() {
        // This is the only thing separating the two payloads on the wire, so
        // it has to be checked rather than assumed.
        let data = params("other", "default").write_to_bytes().unwrap();
        let err = Bootstrap::classify(&data, &flags("c1", "default")).unwrap_err();
        assert!(
            err.to_string().contains("c1"),
            "the id that did not match is the useful part: {err}"
        );
    }

    #[test]
    fn a_mismatched_namespace_is_not_a_bootstrap_caller() {
        let data = params("c1", "other").write_to_bytes().unwrap();
        assert!(Bootstrap::classify(&data, &flags("c1", "default")).is_err());
    }

    #[test]
    fn mount_capabilities_are_advertised_as_an_extension() {
        let data = params("c1", "default").write_to_bytes().unwrap();
        let boot = Bootstrap::classify(&data, &flags("c1", "default")).unwrap();

        let mut caps = MountCapabilities::new();
        caps.types = vec!["overlay".into(), "bind".into()];

        let encoded = boot
            .encode_result("unix:///s", Some(caps.clone()))
            .unwrap();
        let result = BootstrapResult::parse_from_bytes(&encoded).unwrap();
        assert_eq!(result.extensions.len(), 1);

        let any = result.extensions[0].value.as_ref().unwrap();
        assert_eq!(any.type_url, MOUNT_CAPABILITIES_TYPE_URL);
        assert_eq!(MountCapabilities::parse_from_bytes(&any.value).unwrap(), caps);
    }

    #[test]
    fn a_legacy_caller_gets_no_capabilities_extension() {
        // There is nowhere to put one in a bare address, and inventing a place
        // would break the caller that is expecting exactly an address.
        let boot = Bootstrap::classify(&[], &flags("c1", "default")).unwrap();
        let mut caps = MountCapabilities::new();
        caps.types = vec!["overlay".into()];
        assert_eq!(
            boot.encode_result("unix:///s", Some(caps)).unwrap(),
            b"unix:///s".to_vec()
        );
    }

    #[test]
    fn the_socket_directory_is_read_from_the_params() {
        let mut p = params("c1", "default");
        p.socket_dir = Some("/run/ctrs/s".to_string());
        let boot = Bootstrap::classify(&p.write_to_bytes().unwrap(), &flags("c1", "default"))
            .unwrap();
        assert_eq!(boot.socket_dir(), Some("/run/ctrs/s"));
    }
}
