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

//! `ctrs run`: from an image reference to a running container.
//!
//! The point of the whole exercise is what is *absent* here: containerd
//! prepares the rootfs and holds the records, the shim runs the container, and
//! nothing in this file mounts anything or asks containerd's Tasks service to
//! do anything.

use std::time::Duration;

use containerd_client::services::v1::{
    container::Runtime, snapshots::PrepareSnapshotRequest, snapshots::RemoveSnapshotRequest,
    Container, CreateContainerRequest, DeleteContainerRequest,
};
use containerd_oci_bundle::SpecBuilder;
use containerd_process_manager::{
    CreateTask, ExitStatus, Mount, Shim, ProcessManager, StartRequest, Stdio,
};
use oci_spec::image::ImageConfiguration;

use crate::{
    client::Client,
    config::Config,
    error::{Error, Result},
    image,
    runtime_options::runc_options,
};

/// How long a lease survives if this process never releases it.
///
/// Long enough that a slow pull is not collected mid-run, short enough that a
/// crash does not pin a snapshot indefinitely.
const LEASE_EXPIRY: Duration = Duration::from_secs(24 * 60 * 60);

/// How long to keep draining a task's output after it exits.
///
/// The shim may still be flushing when `Wait` returns, so stopping at the
/// first quiet moment truncates the tail.
const DRAIN: Duration = Duration::from_millis(200);

pub struct RunOptions {
    pub reference: String,
    pub id: String,
    pub args: Vec<String>,
    pub env: Vec<String>,
    pub cwd: Option<String>,
    pub terminal: bool,
    pub remove: bool,
    pub rootless: bool,
    /// Pull even if the image is already present.
    pub pull: bool,
}

/// Runs a container to completion and reports its exit status.
pub async fn run(config: &Config, client: &Client, options: RunOptions) -> Result<ExitStatus> {
    let image_config = prepare_image(config, client, &options).await?;

    // A lease keeps the snapshot alive between preparing it and the container
    // record naming it. Without one it can be collected in that window, and
    // the failure reads as a snapshot that was never created.
    let lease = Lease::acquire(client, &options.id).await?;

    let snapshot_key = options.id.clone();
    let mounts = prepare_snapshot(config, client, &snapshot_key, &image_config).await?;
    for mount in &mounts {
        log::debug!(
            "rootfs mount: type={:?} source={:?} options={:?}",
            mount.r#type,
            mount.source,
            mount.options
        );
    }

    let spec = build_spec(config, &options, &image_config)?;
    let spec_json = serde_json::to_vec(&spec)?;

    create_container_record(config, client, &options, &spec_json, &snapshot_key).await?;

    let manager = ProcessManager::new(config.manager());
    let result = run_task(config, &manager, &options, &spec_json, mounts).await;

    // Teardown runs whatever happened, or a failed run leaks a shim, a bundle
    // and a snapshot.
    if options.remove || result.is_err() {
        remove(config, client, &manager, &options.id).await;
    }
    lease.release(client).await;

    result
}

/// Ensures the image is present and unpacked, then reads its config.
async fn prepare_image(
    config: &Config,
    client: &Client,
    options: &RunOptions,
) -> Result<ImageConfiguration> {
    let present = image::resolve(client, &options.reference).await;

    let target = match (present, options.pull) {
        (Ok(target), false) => target,
        (found, _) => {
            if found.is_err() {
                log::info!("pulling {}", options.reference);
            }
            image::pull(client, &options.reference, &config.snapshotter).await?;
            image::resolve(client, &options.reference).await?
        }
    };

    let (image_config, _manifest) = image::platform_config(client, &target).await?;
    Ok(image_config)
}

/// Asks the snapshotter for a writable rootfs on top of the image.
///
/// The mounts come back unresolved and are handed to the shim as they are.
/// Nothing here calls `mount(2)`.
async fn prepare_snapshot(
    config: &Config,
    client: &Client,
    key: &str,
    image_config: &ImageConfiguration,
) -> Result<Vec<Mount>> {
    let diff_ids: Vec<String> = image_config
        .rootfs()
        .diff_ids()
        .iter()
        .map(String::from)
        .collect();

    let parent = image::chain_id(&diff_ids).ok_or_else(|| {
        Error::invalid("image has no layers, so there is no rootfs to prepare".to_string())
    })?;

    let response = client
        .snapshots()
        .prepare(PrepareSnapshotRequest {
            snapshotter: config.snapshotter.clone(),
            key: key.to_string(),
            parent: parent.clone(),
            labels: Default::default(),
        })
        .await
        .map_err(|status| match status.code() {
            // The chain id names a snapshot the unpacker should have created.
            // Its absence almost always means the image was pulled without
            // unpacking, or into a different snapshotter.
            containerd_client::tonic::Code::NotFound => Error::Containerd(format!(
                "no snapshot {parent} in {}: the image is in the content store but was not \
                 unpacked for this snapshotter",
                config.snapshotter
            )),
            // The snapshot key is the container id, so this is a run that did
            // not clean up after itself. Saying so beats "already exists".
            containerd_client::tonic::Code::AlreadyExists => Error::Containerd(format!(
                "a snapshot named {key:?} already exists, left by an earlier run: \
                 remove it with `ctrs rm {key}` or use a different container id"
            )),
            _ => Error::from(status),
        })?
        .into_inner();

    Ok(response
        .mounts
        .into_iter()
        .map(|m| Mount {
            r#type: m.r#type,
            source: m.source,
            target: m.target,
            options: m.options,
        })
        .collect())
}

/// Builds the OCI runtime spec from the image config and the command line.
fn build_spec(
    config: &Config,
    options: &RunOptions,
    image_config: &ImageConfiguration,
) -> Result<oci_spec::runtime::Spec> {
    let mut builder = SpecBuilder::new();

    if let Some(image) = image_config.config() {
        builder = builder.image_config(image)?;
    }
    if !options.args.is_empty() {
        builder = builder.args(options.args.iter().cloned());
    }
    if !options.env.is_empty() {
        builder = builder.env(options.env.iter().cloned());
    }
    if let Some(cwd) = &options.cwd {
        builder = builder.cwd(cwd.clone());
    }
    if options.rootless {
        // runc's rootless mode needs a user namespace mapping the caller to
        // container root, and a spec that asks for nothing it cannot have.
        //
        // The caller's real ids, not 0. A shim may create a user namespace of
        // its own before running us, but it maps the caller's uid to itself,
        // so the uid named here is the one that exists on both sides. Writing
        // 0 would depend on the shim having mapped us to root, which is a
        // property no bootstrap capability reports and which the Go shim does
        // not have at all -- and when it is wrong the failure is runc failing
        // to chown `exec.fifo` to a uid that is not mapped.
        builder = builder.rootless(current_uid(), current_gid());
    }

    builder = builder
        .terminal(options.terminal)
        .hostname(options.id.clone())
        .annotation("io.containerd.ctrs.image", options.reference.clone())
        .annotation("io.containerd.ctrs.snapshotter", config.snapshotter.clone());

    Ok(builder.build()?)
}

/// Records the container with containerd.
///
/// Not needed to run it -- the task never goes through containerd -- but it is
/// what makes the snapshot survive the lease being dropped, and what lets
/// `ctr container ls` see it.
async fn create_container_record(
    config: &Config,
    client: &Client,
    options: &RunOptions,
    spec_json: &[u8],
    snapshot_key: &str,
) -> Result<()> {
    // containerd stores the OCI spec as an `Any` whose value is the spec's
    // JSON, not a protobuf message, so it is passed through verbatim.
    let spec = client.any(
        "types.containerd.io/opencontainers/runtime-spec/1/Spec",
        spec_json.to_vec(),
    );

    let container = Container {
        id: options.id.clone(),
        image: options.reference.clone(),
        runtime: Some(Runtime {
            name: config.runtime.clone(),
            options: None,
        }),
        spec: Some(spec),
        snapshotter: config.snapshotter.clone(),
        snapshot_key: snapshot_key.to_string(),
        ..Default::default()
    };

    match client
        .containers()
        .create(CreateContainerRequest {
            container: Some(container),
        })
        .await
    {
        Ok(_) => Ok(()),
        // Not fatal. The record is bookkeeping; the container runs either way,
        // and refusing here would make a leftover record from a crashed run
        // block every later one.
        Err(status) => {
            log::warn!(
                "could not record container {}: {}",
                options.id,
                status.message()
            );
            Ok(())
        }
    }
}

/// Starts the shim, creates the task, and runs it to completion.
async fn run_task(
    config: &Config,
    manager: &ProcessManager,
    options: &RunOptions,
    spec_json: &[u8],
    rootfs: Vec<Mount>,
) -> Result<ExitStatus> {
    let process = manager
        .start(
            StartRequest::new(&options.id, &config.runtime)
                .config(spec_json.to_vec())
                .options(runc_options(config, options.rootless)?),
        )
        .await?;

    // The manager hands back a process; binding says we expect a containerd
    // shim, and fails here rather than at the first task call if it is not.
    let shim = Shim::bind(process)?;
    check_mounts(&shim, &rootfs)?;

    let io_dir = config.io_dir(&options.id);
    let stdio = if options.terminal {
        // A shim merges stderr into stdout when a terminal is requested, and
        // refuses a request that names both.
        let mut stdio = Stdio::fifos(&io_dir)?;
        stdio.stderr = None;
        stdio.terminal = true;
        stdio
    } else {
        Stdio::output_fifos(&io_dir)?
    };

    // Attaching must happen before create: the shim opens every FIFO named in
    // the request for writing, which blocks until this end is open. An
    // unattached stream hangs creation rather than failing it.
    let mut attached = stdio.attach()?;

    let task = shim
        .create_task(CreateTask {
            id: options.id.clone(),
            rootfs,
            stdio,
            options: Some(runc_options(config, options.rootless)?),
        })
        .await?;

    // Pump output while the container runs, rather than collecting it at the
    // end: a container that runs for a while would otherwise look hung.
    let pumps = spawn_pumps(&mut attached);

    task.start().await?;
    let status = task.wait().await?;

    // Give the shim a moment to flush, then stop pumping.
    tokio::time::sleep(DRAIN).await;
    for pump in pumps {
        pump.abort();
    }

    // A task that is not deleted keeps the shim alive with a stopped
    // container in it.
    if let Err(e) = task.delete().await {
        log::debug!("deleting task {}: {e}", options.id);
    }

    Ok(status)
}

/// Copies the task's streams to ours until aborted.
fn spawn_pumps(attached: &mut containerd_process_manager::Attached) -> Vec<tokio::task::JoinHandle<()>> {
    let mut handles = Vec::new();

    if let Some(mut reader) = attached.take_stdout() {
        handles.push(tokio::spawn(async move {
            let mut out = tokio::io::stdout();
            let _ = tokio::io::copy(&mut reader, &mut out).await;
        }));
    }
    if let Some(mut reader) = attached.take_stderr() {
        handles.push(tokio::spawn(async move {
            let mut err = tokio::io::stderr();
            let _ = tokio::io::copy(&mut reader, &mut err).await;
        }));
    }
    handles
}

/// Refuses a mount list no shim is going to realise.
///
/// This is a hard check, not a warning, and the reason is structural: a
/// caller going straight to `Snapshots.Prepare` has bypassed containerd's
/// mount manager, so **nothing** applies a transform the shim does not.
/// containerd's own runtime path can fall back to resolving mounts itself;
/// there is nothing to fall back to here.
///
/// Letting it through produces a container whose rootfs silently is not
/// there, or -- more often -- a permission error from deep inside the shim
/// that names `/dev/loop-control` rather than the configuration behind it.
fn check_mounts(shim: &Shim, rootfs: &[Mount]) -> Result<()> {
    // A shim that advertised nothing gets the benefit of the doubt: "did not
    // say" is not "cannot", and an older shim may handle more than it claims.
    let Some(caps) = shim.mount_capabilities() else {
        return Ok(());
    };

    let unhandled: Vec<&Mount> = rootfs
        .iter()
        .filter(|mount| !caps.handles(&mount.r#type))
        .collect();
    if unhandled.is_empty() {
        return Ok(());
    }

    let types: Vec<&str> = unhandled.iter().map(|m| m.r#type.as_str()).collect();
    let mut message = format!(
        "the snapshotter returned mounts the {} shim does not realise: {}. \
         It handles types {:?} and transforms {:?}.",
        shim.process().program(),
        types.join(", "),
        caps.types,
        caps.transforms,
    );

    // The overwhelmingly common cause, and the one with a one-line fix.
    if types.iter().any(|t| t.starts_with("mkfs/")) {
        message.push_str(
            "\n\nA `mkfs/` mount means the erofs snapshotter is in block mode, where a \
             container's writable layer is an ext4 image rather than a directory. Mounting one \
             needs a loop device, which needs privilege. Set `default_size = 0` under \
             [plugins.'io.containerd.snapshotter.v1.erofs'] to use a directory instead; that is \
             containerd's default on Linux.",
        );
    }

    Err(Error::invalid(message))
}

/// Removes everything a run created.
///
/// Best effort throughout: this runs during teardown and after a failure, and
/// giving up on the first error would leave more behind than carrying on does.
pub async fn remove(config: &Config, client: &Client, manager: &ProcessManager, id: &str) {
    if let Err(e) = manager.remove(id).await {
        log::debug!("removing shim {id}: {e}");
    }

    if let Err(status) = client
        .containers()
        .delete(DeleteContainerRequest { id: id.to_string() })
        .await
    {
        log::debug!("deleting container record {id}: {}", status.message());
    }

    // The snapshot key is the container id. Removing it is what makes the id
    // reusable: a leftover snapshot makes the next run of the same name fail
    // with "already exists" and nothing else cleans it up.
    if let Err(status) = client
        .snapshots()
        .remove(RemoveSnapshotRequest {
            snapshotter: config.snapshotter.clone(),
            key: id.to_string(),
        })
        .await
    {
        log::debug!("removing snapshot {id}: {}", status.message());
    }

    let io_dir = config.io_dir(id);
    if let Err(e) = std::fs::remove_dir_all(&io_dir) {
        log::debug!("removing {}: {e}", io_dir.display());
    }
}

/// A lease held for the length of a run.
struct Lease {
    id: Option<String>,
}

impl Lease {
    async fn acquire(client: &Client, id: &str) -> Result<Self> {
        use containerd_client::services::v1::CreateRequest;

        // Unique per invocation. A fixed id collides with a lease left behind
        // by a run that crashed before releasing one, and the whole point is
        // to keep this run's snapshot alive -- so joining someone else's lease
        // would be the wrong repair even when the id happens to be free.
        let id = format!("ctrs-{id}-{}", std::process::id());

        // And an expiry, so a lease this process fails to release is collected
        // rather than pinning its snapshot forever.
        let expires = LEASE_EXPIRY.as_secs();
        let labels = std::collections::HashMap::from([(
            "containerd.io/gc.expire".to_string(),
            rfc3339_from_now(expires),
        )]);

        match client
            .leases()
            .create(CreateRequest {
                id: id.clone(),
                labels,
            })
            .await
        {
            Ok(_) => {
                client.set_lease(&id)?;
                Ok(Lease { id: Some(id) })
            }
            // Running without one only widens a window that is already small,
            // so this is worth a warning rather than a failure.
            Err(status) => {
                log::warn!("could not acquire a lease: {}", status.message());
                Ok(Lease { id: None })
            }
        }
    }

    async fn release(self, client: &Client) {
        use containerd_client::services::v1::DeleteRequest;

        client.clear_lease();
        let Some(id) = self.id else {
            return;
        };
        if let Err(status) = client
            .leases()
            .delete(DeleteRequest { id, sync: false })
            .await
        {
            log::debug!("releasing the lease: {}", status.message());
        }
    }
}

/// An RFC 3339 timestamp `seconds` from now, which is the form containerd's
/// garbage collector reads expiry labels in.
fn rfc3339_from_now(seconds: u64) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        + seconds;
    format_rfc3339(now)
}

/// Formats a Unix timestamp as RFC 3339 UTC.
///
/// Hand-rolled rather than pulling in a date library for one label: the only
/// consumer is containerd's garbage collector, which parses it and compares.
fn format_rfc3339(unix: u64) -> String {
    let (secs, mins, hours) = (unix % 60, (unix / 60) % 60, (unix / 3600) % 24);
    let mut days = unix / 86_400;

    let mut year = 1970u64;
    loop {
        let len = if is_leap(year) { 366 } else { 365 };
        if days < len {
            break;
        }
        days -= len;
        year += 1;
    }

    let lengths = [
        31,
        if is_leap(year) { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let mut month = 0usize;
    while days >= lengths[month] {
        days -= lengths[month];
        month += 1;
    }

    format!(
        "{year:04}-{:02}-{:02}T{hours:02}:{mins:02}:{secs:02}Z",
        month + 1,
        days + 1
    )
}

fn is_leap(year: u64) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

/// Unused while the shim maps the caller to root; see `build_spec`.
#[allow(dead_code)]
#[cfg(unix)]
fn current_uid() -> u32 {
    nix::unistd::Uid::current().as_raw()
}

#[allow(dead_code)]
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

    #[test]
    fn timestamps_are_rfc3339_utc() {
        // Checked against `date -u -d @<n> +%Y-%m-%dT%H:%M:%SZ`.
        assert_eq!(format_rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_rfc3339(1), "1970-01-01T00:00:01Z");
        assert_eq!(format_rfc3339(86_399), "1970-01-01T23:59:59Z");
        assert_eq!(format_rfc3339(86_400), "1970-01-02T00:00:00Z");
        assert_eq!(format_rfc3339(1_700_000_000), "2023-11-14T22:13:20Z");
        assert_eq!(format_rfc3339(1_767_225_600), "2026-01-01T00:00:00Z");
    }

    #[test]
    fn leap_days_are_handled() {
        // 2024-02-29, which a naive 365-day year would report as 2024-03-01.
        assert_eq!(format_rfc3339(1_709_164_800), "2024-02-29T00:00:00Z");
        // 2000 is a leap year despite being a century.
        assert!(is_leap(2000));
        assert!(!is_leap(1900));
        assert!(is_leap(2024));
        assert!(!is_leap(2023));
    }

    #[test]
    fn an_expiry_is_in_the_future() {
        let now = format_rfc3339(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        );
        // String comparison is meaningful for RFC 3339 UTC, which is why
        // containerd can use it as a label.
        assert!(rfc3339_from_now(LEASE_EXPIRY.as_secs()) > now);
    }
}
