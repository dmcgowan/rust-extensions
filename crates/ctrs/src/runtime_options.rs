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

//! Options handed to a runc-family shim.

use containerd_shim_protos::shim::oci::Options;

use crate::{config::Config, error::Result};

/// The type URL a runc shim expects for its options.
const RUNC_OPTIONS_TYPE_URL: &str = "type.googleapis.com/containerd.runc.v1.Options";

/// Builds `containerd.runc.v1.Options` for this invocation.
///
/// Two of these matter and are easy to miss.
///
/// `root` is where runc keeps its state. Its default, `/run/runc`, is not
/// writable by an unprivileged user, and the failure surfaces as runc refusing
/// to create a container rather than as a permission problem.
///
/// `io_uid` and `io_gid` decide who owns the stdio FIFOs the shim creates. Left
/// at zero while running as a normal user, the shim creates them owned by root
/// and then cannot open them.
pub fn runc_options(
    config: &Config,
    rootless: bool,
) -> Result<protobuf::well_known_types::any::Any> {
    use protobuf::Message;

    let mut options = Options::new();

    if rootless {
        let uid = current_uid();
        let root = config.root.join("runc");
        std::fs::create_dir_all(&root)?;
        options.root = root.to_string_lossy().into_owned();
        options.io_uid = uid;
        options.io_gid = current_gid();
        // runc's own rootless detection reads the spec, but the shim needs to
        // be told, or it tries to set up cgroups it cannot write to.
        options.no_pivot_root = false;
        options.systemd_cgroup = false;
    }

    Ok(protobuf::well_known_types::any::Any {
        type_url: RUNC_OPTIONS_TYPE_URL.to_string(),
        value: options.write_to_bytes().map_err(|e| {
            crate::error::Error::invalid(format!("encoding runc options: {e}"))
        })?,
        ..Default::default()
    })
}

#[cfg(unix)]
fn current_uid() -> u32 {
    nix::unistd::Uid::current().as_raw()
}

#[cfg(unix)]
fn current_gid() -> u32 {
    nix::unistd::Gid::current().as_raw()
}

#[cfg(not(unix))]
fn current_uid() -> u32 {
    0
}

#[cfg(not(unix))]
fn current_gid() -> u32 {
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{DEFAULT_CONTAINERD_ADDRESS, DEFAULT_RUNTIME, DEFAULT_SNAPSHOTTER};
    use protobuf::Message;

    fn config(root: &std::path::Path) -> Config {
        Config {
            containerd_address: DEFAULT_CONTAINERD_ADDRESS.into(),
            namespace: "default".into(),
            snapshotter: DEFAULT_SNAPSHOTTER.into(),
            runtime: DEFAULT_RUNTIME.into(),
            root: root.to_path_buf(),
            debug: false,
        }
    }

    #[test]
    fn rootless_options_move_runc_state_somewhere_writable() {
        let dir = tempfile::tempdir().unwrap();
        let any = runc_options(&config(dir.path()), true).unwrap();
        let options = Options::parse_from_bytes(&any.value).unwrap();

        // /run/runc is not writable by an unprivileged user, and the failure
        // surfaces as runc refusing to create a container.
        assert!(!options.root.is_empty());
        assert!(options.root.starts_with(&dir.path().to_string_lossy().to_string()));
        assert!(std::path::Path::new(&options.root).is_dir());
    }

    #[test]
    fn rootless_options_set_the_fifo_owner() {
        let dir = tempfile::tempdir().unwrap();
        let any = runc_options(&config(dir.path()), true).unwrap();
        let options = Options::parse_from_bytes(&any.value).unwrap();

        // Left at zero, the shim creates the stdio FIFOs owned by root and
        // then cannot open them.
        assert_eq!(options.io_uid, current_uid());
        assert_eq!(options.io_gid, current_gid());
    }

    #[test]
    fn a_privileged_run_leaves_the_defaults_alone() {
        let dir = tempfile::tempdir().unwrap();
        let any = runc_options(&config(dir.path()), false).unwrap();
        let options = Options::parse_from_bytes(&any.value).unwrap();

        assert!(options.root.is_empty(), "runc's own default should apply");
        assert_eq!(options.io_uid, 0);
    }

    #[test]
    fn the_type_url_is_the_one_a_runc_shim_matches_on() {
        let dir = tempfile::tempdir().unwrap();
        let any = runc_options(&config(dir.path()), false).unwrap();
        assert_eq!(any.type_url, RUNC_OPTIONS_TYPE_URL);
    }
}
