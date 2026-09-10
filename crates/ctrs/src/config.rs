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

//! Where `ctrs` keeps its state, and how it reaches containerd.

use std::path::PathBuf;

use containerd_process_manager::{bootstrap_api::LogLevel, ManagerConfig, Store, DEFAULT_STORE};

/// The default runtime: the Rust shim in this repository.
pub const DEFAULT_RUNTIME: &str = "io.containerd.runc.v2-rs";

/// containerd's conventional socket.
pub const DEFAULT_CONTAINERD_ADDRESS: &str = "/run/containerd/containerd.sock";

/// The store holding processes shared across callers, such as containerd.
pub const SYSTEM_STORE: &str = "system";

/// The snapshotter to prepare rootfs from.
///
/// EROFS, always. It is the format the rest of the proposal is built on, and
/// choosing it here is what makes the privileged operation a single well-defined
/// one -- mounting an image -- which the shim performs and the runtime does
/// not. `overlayfs` would put an extraction step back in containerd, which is
/// the mount this design exists to remove.
pub const DEFAULT_SNAPSHOTTER: &str = "erofs";

/// Resolved paths and addresses for one invocation.
#[derive(Clone, Debug)]
pub struct Config {
    /// containerd's gRPC socket. Used for images, content and snapshots.
    pub containerd_address: String,
    pub namespace: String,
    pub snapshotter: String,
    pub runtime: String,
    /// Where bundles, work directories and system shims live.
    pub root: PathBuf,
    pub debug: bool,
}

impl Config {
    /// A process manager configuration for this invocation.
    ///
    /// Two things here are traps rather than choices, and both fail silently
    /// if got wrong.
    pub fn manager(&self) -> ManagerConfig {
        let mut config = ManagerConfig::new(&self.namespace);
        config.stores = vec![
            Store::instances(DEFAULT_STORE, self.root.join("state")),
            Store::shared(SYSTEM_STORE, self.root.join("system")),
        ];
        config.root_dir = self.root.join("root");

        // Deliberately not containerd's address. A shim hashes `-address` into
        // its socket name, so sharing containerd's would collide, and
        // containerd would try to reattach to our shims when it restarts. The
        // consequence is worth stating plainly: tasks started here do not
        // appear in `ctr tasks ls`.
        config.address = self.root.join("ctrs.sock").to_string_lossy().into_owned();
        config.ttrpc_address = self
            .root
            .join("ctrs.sock.ttrpc")
            .to_string_lossy()
            .into_owned();

        // `-publish-binary` defaults to the current executable. Left alone, a
        // shim would re-execute `ctrs` to publish its events.
        config.publish_binary = Some(self.root.join("no-publisher"));

        // A shim socket path is capped at ~106 bytes, of which 64 are a
        // hash, so the directory has to be short. The state directory is
        // usually not.
        config.socket_dir = Some(PathBuf::from("/tmp"));

        config.log_level = if self.debug {
            LogLevel::LOG_LEVEL_DEBUG
        } else {
            LogLevel::LOG_LEVEL_INFO
        };
        config
    }

    /// Where per-container FIFOs live.
    pub fn io_dir(&self, id: &str) -> PathBuf {
        self.root.join("io").join(id)
    }
}

/// A per-user run directory, so an unprivileged caller has somewhere to work.
pub fn default_root() -> PathBuf {
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(dir).join("ctrs");
    }
    #[cfg(unix)]
    {
        let uid = nix::unistd::Uid::current().as_raw();
        if uid != 0 {
            return PathBuf::from(format!("/run/user/{uid}/ctrs"));
        }
    }
    PathBuf::from("/run/ctrs")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config {
            containerd_address: DEFAULT_CONTAINERD_ADDRESS.into(),
            namespace: "default".into(),
            snapshotter: DEFAULT_SNAPSHOTTER.into(),
            runtime: DEFAULT_RUNTIME.into(),
            root: PathBuf::from("/run/user/1000/ctrs"),
            debug: false,
        }
    }

    #[test]
    fn the_shim_address_is_never_containerds() {
        // Sharing it collides on socket names and makes containerd reattach to
        // our shims on restart.
        let manager = config().manager();
        assert_ne!(manager.address, DEFAULT_CONTAINERD_ADDRESS);
        assert_ne!(manager.ttrpc_address, DEFAULT_CONTAINERD_ADDRESS);
    }

    #[test]
    fn publish_binary_is_set_deliberately() {
        // Left as None it defaults to the current executable, and a shim would
        // re-execute ctrs to publish events.
        assert!(config().manager().publish_binary.is_some());
    }

    #[test]
    fn the_socket_directory_is_short_enough_for_a_unix_socket() {
        let manager = config().manager();
        let dir = manager.socket_dir.expect("a socket directory must be set");
        // 64 of the ~106 available bytes are the hash, plus a separator.
        assert!(
            dir.as_os_str().len() + 1 + 64 < 104,
            "{dir:?} is too long for a shim socket"
        );
    }
}
