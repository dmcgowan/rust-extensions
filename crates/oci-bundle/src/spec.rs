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

//! Building an OCI runtime spec.

use oci_spec::{
    image::Config as ImageConfig,
    runtime::{
        Capability, LinuxBuilder, LinuxIdMappingBuilder, LinuxNamespace, LinuxNamespaceBuilder,
        LinuxNamespaceType, Mount as SpecMount, MountBuilder, ProcessBuilder, RootBuilder, Spec,
        SpecBuilder as OciSpecBuilder, UserBuilder,
    },
};

use crate::error::{Error, Result};

/// The rootfs directory inside a bundle.
///
/// Always relative: a shim may hand the spec to a runtime in another mount
/// namespace, or another machine, where an absolute host path means nothing.
pub const ROOTFS_DIR: &str = "rootfs";

/// Default capabilities, matching `runc spec`.
const DEFAULT_CAPABILITIES: &[Capability] = &[
    Capability::AuditWrite,
    Capability::Kill,
    Capability::NetBindService,
];

const DEFAULT_MASKED_PATHS: &[&str] = &[
    "/proc/acpi",
    "/proc/asound",
    "/proc/kcore",
    "/proc/keys",
    "/proc/latency_stats",
    "/proc/timer_list",
    "/proc/timer_stats",
    "/proc/sched_debug",
    "/sys/firmware",
    "/proc/scsi",
];

const DEFAULT_READONLY_PATHS: &[&str] = &[
    "/proc/bus",
    "/proc/fs",
    "/proc/irq",
    "/proc/sys",
    "/proc/sysrq-trigger",
];

/// Builds an OCI runtime spec for a container.
#[derive(Debug, Clone)]
pub struct SpecBuilder {
    args: Vec<String>,
    env: Vec<String>,
    cwd: String,
    uid: u32,
    gid: u32,
    additional_gids: Vec<u32>,
    hostname: Option<String>,
    terminal: bool,
    readonly_rootfs: bool,
    rootless: Option<(u32, u32)>,
    annotations: Vec<(String, String)>,
    extra_mounts: Vec<SpecMount>,
}

impl Default for SpecBuilder {
    fn default() -> Self {
        Self {
            args: vec!["sh".to_string()],
            env: vec![
                "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".to_string(),
            ],
            cwd: "/".to_string(),
            uid: 0,
            gid: 0,
            additional_gids: Vec::new(),
            hostname: None,
            terminal: false,
            readonly_rootfs: false,
            rootless: None,
            annotations: Vec::new(),
            extra_mounts: Vec::new(),
        }
    }
}

impl SpecBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies an image's config: entrypoint and cmd, env, working directory
    /// and user.
    ///
    /// Only numeric users are resolved. A name would have to be looked up in
    /// the image's own `/etc/passwd`, which cannot be read without either
    /// mounting the image or parsing EROFS in userspace.
    pub fn image_config(mut self, config: &ImageConfig) -> Result<Self> {
        let mut args = config.entrypoint().clone().unwrap_or_default();
        args.extend(config.cmd().clone().unwrap_or_default());
        if !args.is_empty() {
            self.args = args;
        }

        if let Some(env) = config.env() {
            // The image's environment extends the default rather than
            // replacing it, but an image-supplied PATH wins.
            for entry in env {
                let key = entry.split('=').next().unwrap_or_default();
                self.env.retain(|e| !e.starts_with(&format!("{key}=")));
                self.env.push(entry.clone());
            }
        }

        if let Some(cwd) = config.working_dir()
            && !cwd.is_empty()
        {
            self.cwd = cwd.clone();
        }

        if let Some(user) = config.user()
            && !user.is_empty()
        {
            let (uid, gid) = parse_user(user)?;
            self.uid = uid;
            self.gid = gid.unwrap_or(uid);
        }

        Ok(self)
    }

    /// Overrides the process arguments.
    pub fn args(mut self, args: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.args = args.into_iter().map(Into::into).collect();
        self
    }

    /// Appends environment entries, replacing any with the same key.
    pub fn env(mut self, env: impl IntoIterator<Item = impl Into<String>>) -> Self {
        for entry in env {
            let entry: String = entry.into();
            let key = entry.split('=').next().unwrap_or_default().to_string();
            self.env.retain(|e| !e.starts_with(&format!("{key}=")));
            self.env.push(entry);
        }
        self
    }

    pub fn cwd(mut self, cwd: impl Into<String>) -> Self {
        self.cwd = cwd.into();
        self
    }

    pub fn user(mut self, uid: u32, gid: u32) -> Self {
        self.uid = uid;
        self.gid = gid;
        self
    }

    pub fn hostname(mut self, hostname: impl Into<String>) -> Self {
        self.hostname = Some(hostname.into());
        self
    }

    pub fn terminal(mut self, terminal: bool) -> Self {
        self.terminal = terminal;
        self
    }

    pub fn readonly_rootfs(mut self, readonly: bool) -> Self {
        self.readonly_rootfs = readonly;
        self
    }

    /// Runs in a user namespace mapping container root to `(uid, gid)`.
    ///
    /// Also drops the network namespace and takes `/sys` as a bind of the
    /// host's, neither of which an unprivileged user namespace can otherwise
    /// provide.
    pub fn rootless(mut self, uid: u32, gid: u32) -> Self {
        self.rootless = Some((uid, gid));
        self
    }

    pub fn annotation(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.annotations.push((key.into(), value.into()));
        self
    }

    /// Adds a mount beyond the default set.
    pub fn mount(mut self, mount: SpecMount) -> Self {
        self.extra_mounts.push(mount);
        self
    }

    /// Produces the spec.
    pub fn build(self) -> Result<Spec> {
        let rootless = self.rootless;

        let mut user = UserBuilder::default().uid(self.uid).gid(self.gid);
        if !self.additional_gids.is_empty() {
            user = user.additional_gids(self.additional_gids.clone());
        }

        let process = ProcessBuilder::default()
            .terminal(self.terminal)
            .user(user.build().map_err(spec_err)?)
            .args(self.args.clone())
            .env(self.env.clone())
            .cwd(self.cwd.clone())
            .capabilities(default_capabilities()?)
            .no_new_privileges(true)
            .build()
            .map_err(spec_err)?;

        let root = RootBuilder::default()
            .path(ROOTFS_DIR)
            .readonly(self.readonly_rootfs)
            .build()
            .map_err(spec_err)?;

        let mut mounts = default_mounts(rootless.is_some())?;
        mounts.extend(self.extra_mounts.clone());

        let mut linux = LinuxBuilder::default()
            .namespaces(namespaces(rootless.is_some())?)
            .masked_paths(
                DEFAULT_MASKED_PATHS
                    .iter()
                    .map(|s| s.to_string())
                    .collect::<Vec<_>>(),
            )
            .readonly_paths(
                DEFAULT_READONLY_PATHS
                    .iter()
                    .map(|s| s.to_string())
                    .collect::<Vec<_>>(),
            );

        if let Some((uid, gid)) = rootless {
            // A single-entry map is all an unprivileged user namespace can set
            // up without newuidmap; container root becomes the calling user.
            linux = linux
                .uid_mappings(vec![LinuxIdMappingBuilder::default()
                    .container_id(0u32)
                    .host_id(uid)
                    .size(1u32)
                    .build()
                    .map_err(spec_err)?])
                .gid_mappings(vec![LinuxIdMappingBuilder::default()
                    .container_id(0u32)
                    .host_id(gid)
                    .size(1u32)
                    .build()
                    .map_err(spec_err)?]);
        }

        let mut builder = OciSpecBuilder::default()
            .version("1.0.2-dev")
            .process(process)
            .root(root)
            .mounts(mounts)
            .linux(linux.build().map_err(spec_err)?);

        if let Some(hostname) = &self.hostname {
            builder = builder.hostname(hostname.clone());
        }
        if !self.annotations.is_empty() {
            builder = builder.annotations(
                self.annotations
                    .iter()
                    .cloned()
                    .collect::<std::collections::HashMap<_, _>>(),
            );
        }

        builder.build().map_err(spec_err)
    }
}

fn spec_err(e: impl std::fmt::Display) -> Error {
    Error::Spec(e.to_string())
}

fn default_capabilities() -> Result<oci_spec::runtime::LinuxCapabilities> {
    let caps: oci_spec::runtime::Capabilities = DEFAULT_CAPABILITIES.iter().copied().collect();
    oci_spec::runtime::LinuxCapabilitiesBuilder::default()
        .bounding(caps.clone())
        .effective(caps.clone())
        .permitted(caps.clone())
        .inheritable(oci_spec::runtime::Capabilities::default())
        .ambient(oci_spec::runtime::Capabilities::default())
        .build()
        .map_err(spec_err)
}

fn namespaces(rootless: bool) -> Result<Vec<LinuxNamespace>> {
    let mut types = vec![
        LinuxNamespaceType::Pid,
        LinuxNamespaceType::Ipc,
        LinuxNamespaceType::Uts,
        LinuxNamespaceType::Mount,
        LinuxNamespaceType::Cgroup,
    ];
    if rootless {
        // A user namespace has to come last so the others are created inside
        // it.
        types.push(LinuxNamespaceType::User);
    } else {
        types.insert(1, LinuxNamespaceType::Network);
    }

    types
        .into_iter()
        .map(|t| {
            LinuxNamespaceBuilder::default()
                .typ(t)
                .build()
                .map_err(spec_err)
        })
        .collect()
}

fn default_mounts(rootless: bool) -> Result<Vec<SpecMount>> {
    let mut mounts = vec![
        mount("proc", "/proc", "proc", &[])?,
        mount(
            "tmpfs",
            "/dev",
            "tmpfs",
            &["nosuid", "strictatime", "mode=755", "size=65536k"],
        )?,
    ];

    // gid=5 names the host's `tty` group, which an unprivileged user namespace
    // cannot map, so devpts would refuse to mount.
    let devpts: &[&str] = if rootless {
        &[
            "nosuid",
            "noexec",
            "newinstance",
            "ptmxmode=0666",
            "mode=0620",
        ]
    } else {
        &[
            "nosuid",
            "noexec",
            "newinstance",
            "ptmxmode=0666",
            "mode=0620",
            "gid=5",
        ]
    };
    mounts.push(mount("devpts", "/dev/pts", "devpts", devpts)?);
    mounts.push(mount(
        "shm",
        "/dev/shm",
        "tmpfs",
        &["nosuid", "noexec", "nodev", "mode=1777", "size=65536k"],
    )?);
    mounts.push(mount(
        "mqueue",
        "/dev/mqueue",
        "mqueue",
        &["nosuid", "noexec", "nodev"],
    )?);

    // Mounting sysfs needs a network namespace of its own, which an
    // unprivileged user namespace does not get, so bind the host's instead.
    if rootless {
        mounts.push(mount(
            "/sys",
            "/sys",
            "none",
            &["rbind", "nosuid", "noexec", "nodev", "ro"],
        )?);
    } else {
        mounts.push(mount(
            "sysfs",
            "/sys",
            "sysfs",
            &["nosuid", "noexec", "nodev", "ro"],
        )?);
        mounts.push(mount(
            "cgroup",
            "/sys/fs/cgroup",
            "cgroup",
            &["nosuid", "noexec", "nodev", "relatime", "ro"],
        )?);
    }

    Ok(mounts)
}

fn mount(source: &str, destination: &str, typ: &str, options: &[&str]) -> Result<SpecMount> {
    let mut builder = MountBuilder::default()
        .destination(destination)
        .typ(typ.to_string())
        .source(source);
    if !options.is_empty() {
        builder = builder.options(options.iter().map(|s| s.to_string()).collect::<Vec<_>>());
    }
    builder.build().map_err(spec_err)
}

/// Parses an image config `User` field.
///
/// Accepts `uid`, `uid:gid` and `uid/gid`. Names are rejected: resolving one
/// means reading the image's `/etc/passwd`, which is not possible without
/// mounting the image or reading EROFS in userspace.
fn parse_user(user: &str) -> Result<(u32, Option<u32>)> {
    let (uid, gid) = match user.split_once([':', '/']) {
        Some((u, g)) => (u, Some(g)),
        None => (user, None),
    };

    let uid = uid
        .parse::<u32>()
        .map_err(|_| Error::UnsupportedUser(user.to_string()))?;
    let gid = match gid {
        Some(g) => Some(
            g.parse::<u32>()
                .map_err(|_| Error::UnsupportedUser(user.to_string()))?,
        ),
        None => None,
    };
    Ok((uid, gid))
}

#[cfg(test)]
mod tests {
    use oci_spec::image::ConfigBuilder;

    use super::*;

    #[test]
    fn root_spec_matches_the_conventional_defaults() {
        let spec = SpecBuilder::new().build().unwrap();

        let ns: Vec<_> = spec
            .linux()
            .as_ref()
            .unwrap()
            .namespaces()
            .as_ref()
            .unwrap()
            .iter()
            .map(|n| n.typ())
            .collect();
        assert!(ns.contains(&LinuxNamespaceType::Network));
        assert!(!ns.contains(&LinuxNamespaceType::User));

        assert_eq!(
            spec.root().as_ref().unwrap().path().to_str(),
            Some("rootfs")
        );
        assert!(spec.linux().as_ref().unwrap().uid_mappings().is_none());

        let devpts = find_mount(&spec, "/dev/pts");
        assert!(devpts
            .options()
            .as_ref()
            .unwrap()
            .contains(&"gid=5".to_string()));
        assert_eq!(find_mount(&spec, "/sys").typ().as_deref(), Some("sysfs"));
    }

    #[test]
    fn rootless_spec_drops_what_a_user_namespace_cannot_do() {
        let spec = SpecBuilder::new().rootless(1000, 1000).build().unwrap();
        let linux = spec.linux().as_ref().unwrap();

        let ns: Vec<_> = linux
            .namespaces()
            .as_ref()
            .unwrap()
            .iter()
            .map(|n| n.typ())
            .collect();
        assert!(ns.contains(&LinuxNamespaceType::User));
        assert!(
            !ns.contains(&LinuxNamespaceType::Network),
            "an unprivileged user namespace cannot create a network namespace \
             that sysfs will mount into"
        );

        let uid_map = &linux.uid_mappings().as_ref().unwrap()[0];
        assert_eq!(uid_map.container_id(), 0);
        assert_eq!(uid_map.host_id(), 1000);
        assert_eq!(uid_map.size(), 1);

        // gid=5 names the host tty group, which is not mapped.
        let devpts = find_mount(&spec, "/dev/pts");
        assert!(!devpts
            .options()
            .as_ref()
            .unwrap()
            .contains(&"gid=5".to_string()));

        // sysfs cannot be mounted, so /sys is bound from the host.
        let sys = find_mount(&spec, "/sys");
        assert_eq!(sys.typ().as_deref(), Some("none"));
        assert!(sys
            .options()
            .as_ref()
            .unwrap()
            .contains(&"rbind".to_string()));
    }

    #[test]
    fn image_config_supplies_the_process() {
        let config = ConfigBuilder::default()
            .entrypoint(vec!["/bin/app".to_string()])
            .cmd(vec!["--serve".to_string()])
            .env(vec!["FOO=bar".to_string(), "PATH=/custom".to_string()])
            .working_dir("/srv".to_string())
            .user("1234:5678".to_string())
            .build()
            .unwrap();

        let spec = SpecBuilder::new()
            .image_config(&config)
            .unwrap()
            .build()
            .unwrap();
        let process = spec.process().as_ref().unwrap();

        // Entrypoint then cmd, in that order.
        assert_eq!(
            process.args().as_ref().unwrap(),
            &vec!["/bin/app".to_string(), "--serve".to_string()]
        );
        assert_eq!(process.cwd().to_str(), Some("/srv"));
        assert_eq!(process.user().uid(), 1234);
        assert_eq!(process.user().gid(), 5678);

        let env = process.env().as_ref().unwrap();
        assert!(env.contains(&"FOO=bar".to_string()));
        // An image-supplied PATH replaces the default rather than duplicating.
        assert!(env.contains(&"PATH=/custom".to_string()));
        assert_eq!(env.iter().filter(|e| e.starts_with("PATH=")).count(), 1);
    }

    #[test]
    fn cmd_alone_becomes_the_args() {
        let config = ConfigBuilder::default()
            .cmd(vec![
                "/bin/sh".to_string(),
                "-c".to_string(),
                "true".to_string(),
            ])
            .build()
            .unwrap();
        let spec = SpecBuilder::new()
            .image_config(&config)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            spec.process().as_ref().unwrap().args().as_ref().unwrap(),
            &vec!["/bin/sh".to_string(), "-c".to_string(), "true".to_string()]
        );
    }

    #[test]
    fn a_user_without_a_gid_reuses_the_uid() {
        assert_eq!(parse_user("1000").unwrap(), (1000, None));
        assert_eq!(parse_user("1000:2000").unwrap(), (1000, Some(2000)));
        assert_eq!(parse_user("1000/2000").unwrap(), (1000, Some(2000)));

        let config = ConfigBuilder::default()
            .user("1000".to_string())
            .build()
            .unwrap();
        let spec = SpecBuilder::new()
            .image_config(&config)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(spec.process().as_ref().unwrap().user().gid(), 1000);
    }

    #[test]
    fn named_users_are_rejected_rather_than_guessed() {
        // Resolving these needs the image's /etc/passwd. Silently running as
        // root instead would be a privilege bug.
        assert!(matches!(
            parse_user("nobody"),
            Err(Error::UnsupportedUser(_))
        ));
        assert!(matches!(
            parse_user("root:root"),
            Err(Error::UnsupportedUser(_))
        ));
    }

    #[test]
    fn explicit_args_override_the_image() {
        let config = ConfigBuilder::default()
            .entrypoint(vec!["/bin/app".to_string()])
            .build()
            .unwrap();
        let spec = SpecBuilder::new()
            .image_config(&config)
            .unwrap()
            .args(["/bin/sh"])
            .build()
            .unwrap();
        assert_eq!(
            spec.process().as_ref().unwrap().args().as_ref().unwrap(),
            &vec!["/bin/sh".to_string()]
        );
    }

    #[test]
    fn serializes_to_a_config_json() {
        let spec = SpecBuilder::new().args(["/bin/true"]).build().unwrap();
        let json = serde_json::to_string(&spec).unwrap();
        let back: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(back["root"]["path"], "rootfs");
        assert_eq!(back["process"]["args"][0], "/bin/true");
    }

    fn find_mount<'a>(spec: &'a Spec, destination: &str) -> &'a SpecMount {
        spec.mounts()
            .as_ref()
            .unwrap()
            .iter()
            .find(|m| m.destination().to_str() == Some(destination))
            .unwrap_or_else(|| panic!("no mount at {destination}"))
    }
}
