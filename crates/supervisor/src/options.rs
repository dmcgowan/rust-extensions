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

//! Options for the supervised containerd instance.

use std::path::Path;

use containerd_process_manager::bootstrap_api::BootstrapParams;
use protobuf::{well_known_types::any::Any, Message};

#[allow(clippy::all, unused_imports, non_snake_case)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/containerd_options/mod.rs"));
}

pub use generated::config::ContainerdOptions;

/// The type URL of [`ContainerdOptions`] when carried as a bootstrap
/// extension.
pub const OPTIONS_TYPE_URL: &str =
    "type.googleapis.com/containerd.runtime.system.containerd.v1.ContainerdOptions";

/// How long to wait for containerd to answer before giving up.
pub const DEFAULT_READY_TIMEOUT_SECS: u32 = 30;

/// Packs options for [`containerd_process_manager::StartRequest::options`].
pub fn pack_options(options: &ContainerdOptions) -> Result<Any, protobuf::Error> {
    Ok(Any {
        type_url: OPTIONS_TYPE_URL.to_string(),
        value: options.write_to_bytes()?,
        ..Default::default()
    })
}

/// Reads options from the bootstrap parameters a shim was started with.
///
/// A caller that supplied none gets defaults, so this cannot fail for the
/// absence of an extension -- only for one that is present and malformed.
pub fn unpack_options(params: &BootstrapParams) -> Result<ContainerdOptions, protobuf::Error> {
    for extension in &params.extensions {
        let Some(any) = extension.value.as_ref() else {
            continue;
        };
        if any.type_url == OPTIONS_TYPE_URL {
            return ContainerdOptions::parse_from_bytes(&any.value);
        }
    }
    Ok(ContainerdOptions::new())
}

/// Options with every field filled in, derived from the bundle where the
/// caller left one blank.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resolved {
    pub binary: String,
    pub address: String,
    pub root: std::path::PathBuf,
    pub state: std::path::PathBuf,
    pub config_path: std::path::PathBuf,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub ready_timeout: std::time::Duration,
}

impl Resolved {
    /// Fills in defaults from the bundle.
    ///
    /// The defaults deliberately live under the bundle rather than at
    /// containerd's conventional paths: a supervised instance that writes to
    /// `/var/lib/containerd` would fight a host containerd over the same
    /// state, and an unprivileged caller cannot write there at all.
    pub fn from_options(bundle: &Path, options: &ContainerdOptions) -> Self {
        let or_default = |value: &str, default: std::path::PathBuf| {
            if value.is_empty() {
                default
            } else {
                std::path::PathBuf::from(value)
            }
        };

        let address = if options.address.is_empty() {
            // A unix socket path is capped at ~108 bytes, and a bundle path is
            // already several components deep, so keep the leaf short.
            bundle.join("c.sock").to_string_lossy().into_owned()
        } else {
            options.address.clone()
        };

        Resolved {
            binary: if options.binary.is_empty() {
                "containerd".to_string()
            } else {
                options.binary.clone()
            },
            address,
            root: or_default(&options.root, bundle.join("root")),
            state: or_default(&options.state, bundle.join("state")),
            config_path: or_default(&options.config_path, bundle.join("config.toml")),
            args: options.args.clone(),
            env: options
                .env
                .iter()
                .filter_map(|kv| kv.split_once('=').map(|(k, v)| (k.to_string(), v.to_string())))
                .collect(),
            ready_timeout: std::time::Duration::from_secs(
                if options.ready_timeout_secs == 0 {
                    DEFAULT_READY_TIMEOUT_SECS
                } else {
                    options.ready_timeout_secs
                }
                .into(),
            ),
        }
    }

    /// A stable identity for this configuration.
    ///
    /// There is only ever one instance per id, so a caller whose requirements
    /// differ from the running instance's needs to be able to tell. Only the
    /// fields that decide *which* containerd this is are included: the ready
    /// timeout and the binary path do not change the identity of the state it
    /// serves.
    pub fn config_id(&self) -> String {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        let mut mix = |s: &str| {
            for byte in s.as_bytes() {
                hash ^= u64::from(*byte);
                hash = hash.wrapping_mul(0x100_0000_01b3);
            }
            // A separator, so ("ab", "c") and ("a", "bc") do not collide.
            hash ^= 0xff;
            hash = hash.wrapping_mul(0x100_0000_01b3);
        };
        mix(&self.address);
        mix(&self.root.to_string_lossy());
        mix(&self.state.to_string_lossy());
        mix(&self.config_path.to_string_lossy());
        for arg in &self.args {
            mix(arg);
        }
        format!("{hash:016x}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_come_from_the_bundle() {
        let bundle = Path::new("/run/ctrs/system/containerd");
        let resolved = Resolved::from_options(bundle, &ContainerdOptions::new());

        assert_eq!(resolved.binary, "containerd");
        // Never containerd's conventional paths: a supervised instance must
        // not fight a host containerd over the same state.
        assert!(resolved.root.starts_with(bundle), "{:?}", resolved.root);
        assert!(resolved.state.starts_with(bundle));
        assert!(resolved.address.starts_with(bundle.to_str().unwrap()));
        assert_eq!(
            resolved.ready_timeout.as_secs(),
            u64::from(DEFAULT_READY_TIMEOUT_SECS)
        );
    }

    #[test]
    fn explicit_options_win() {
        let options = ContainerdOptions {
            binary: "/opt/bin/containerd".into(),
            address: "/tmp/c.sock".into(),
            root: "/tmp/root".into(),
            ready_timeout_secs: 5,
            ..Default::default()
        };
        let resolved = Resolved::from_options(Path::new("/bundle"), &options);
        assert_eq!(resolved.binary, "/opt/bin/containerd");
        assert_eq!(resolved.address, "/tmp/c.sock");
        assert_eq!(resolved.root, Path::new("/tmp/root"));
        assert_eq!(resolved.ready_timeout.as_secs(), 5);
        // Unset fields still fall back to the bundle.
        assert_eq!(resolved.state, Path::new("/bundle/state"));
    }

    #[test]
    fn config_id_tracks_what_makes_an_instance_different() {
        let base = Resolved::from_options(Path::new("/bundle"), &ContainerdOptions::new());

        let same = Resolved::from_options(Path::new("/bundle"), &ContainerdOptions::new());
        assert_eq!(base.config_id(), same.config_id());

        // A different root is a different containerd, whatever else matches.
        let other_root = Resolved::from_options(
            Path::new("/bundle"),
            &ContainerdOptions {
                root: "/elsewhere".into(),
                ..Default::default()
            },
        );
        assert_ne!(base.config_id(), other_root.config_id());

        // The binary and the timeout do not change which state is served, so
        // they must not force a caller to reject a usable instance.
        let other_binary = Resolved::from_options(
            Path::new("/bundle"),
            &ContainerdOptions {
                binary: "/opt/containerd".into(),
                ready_timeout_secs: 99,
                ..Default::default()
            },
        );
        assert_eq!(base.config_id(), other_binary.config_id());
    }

    #[test]
    fn options_round_trip_through_an_extension() {
        let options = ContainerdOptions {
            address: "/tmp/c.sock".into(),
            args: vec!["--log-level".into(), "debug".into()],
            ..Default::default()
        };

        let mut params = BootstrapParams::new();
        params
            .extensions
            .push(containerd_process_manager::bootstrap_api::Extension {
                value: protobuf::MessageField::some(pack_options(&options).unwrap()),
                ..Default::default()
            });

        assert_eq!(unpack_options(&params).unwrap(), options);
    }

    #[test]
    fn no_extension_means_defaults_not_an_error() {
        // A caller that supplies nothing must still get a working instance.
        let params = BootstrapParams::new();
        assert_eq!(unpack_options(&params).unwrap(), ContainerdOptions::new());
    }

    #[test]
    fn env_pairs_are_split_on_the_first_equals() {
        let options = ContainerdOptions {
            // A value containing '=' is ordinary; splitting on the last would
            // corrupt it.
            env: vec!["A=b=c".into(), "malformed".into()],
            ..Default::default()
        };
        let resolved = Resolved::from_options(Path::new("/bundle"), &options);
        assert_eq!(resolved.env, vec![("A".to_string(), "b=c".to_string())]);
    }
}
