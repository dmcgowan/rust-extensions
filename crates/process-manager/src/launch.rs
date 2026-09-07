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

//! Launching a program and connecting to what it reports.
//!
//! The transport-level half of process management: run the binary, complete
//! the bootstrap handshake, and dial the endpoint it reports. Everything here
//! is independent of what the program turns out to be.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    process::Stdio as ProcStdio,
    time::Duration,
};

use containerd_shim_protos::{
    api_v3,
    bootstrap_api::{BootstrapParams, BootstrapResult, Extension, LogLevel},
    protobuf::{well_known_types::any::Any, Enum, EnumOrUnknown, Message, MessageField},
};
use tokio::io::AsyncWriteExt;

use crate::{
    address,
    bootstrap::{self, parse_start_response_as},
    bundle::Bundle,
    error::{Error, ErrorKind, Result},
    stdio::Stdio,
    task::{self, TaskClient},
    types::{ConnectInfo, ExitStatus, ProtocolVersion, Signal, TaskState, TaskStatus},
};

/// How long to wait for a shim to answer `Shutdown`.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

/// How long to wait for an ordinary task call.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// How to launch a program.
#[derive(Debug, Clone)]
pub struct LaunchConfig {
    /// The shim binary. A bare runtime name such as `io.containerd.nerdbox.v1`
    /// is resolved to `containerd-shim-nerdbox-v1` on `PATH`; anything
    /// containing a separator is used as a path.
    pub runtime: String,
    pub namespace: String,
    /// Passed as `-address`. A shim derives its socket name by hashing this
    /// together with the namespace and container id, so it must be stable
    /// across restarts or a reattach will look in the wrong place. It need not
    /// point at a real listener.
    pub grpc_address: String,
    /// Exported as `TTRPC_ADDRESS`, where the shim publishes task events.
    /// Shims tolerate this pointing at nothing; events are then dropped after
    /// a few retries.
    pub ttrpc_address: String,
    /// Passed as `-publish-binary`. Defaults to the current executable.
    pub publish_binary: Option<PathBuf>,
    /// Where the shim should place its socket. `None` leaves the choice to the
    /// shim, which defaults to `/run/containerd/s`.
    pub socket_dir: Option<PathBuf>,
    pub log_level: LogLevel,
    /// Extra environment for the shim process.
    pub env: Vec<(String, String)>,
    /// Typed configuration, delivered as a bootstrap extension.
    pub options: Option<Any>,
    /// Which bootstrap protocol to speak.
    pub protocol: crate::bootstrap::BootstrapProtocol,
}

impl LaunchConfig {
    /// A configuration with conventional defaults for the given runtime and
    /// namespace. Production callers go through `ManagerConfig` instead.
    #[cfg(test)]
    pub(crate) fn new(runtime: impl Into<String>, namespace: impl Into<String>) -> Self {
        let grpc_address = "/run/containerd/containerd.sock".to_string();
        Self {
            runtime: runtime.into(),
            namespace: namespace.into(),
            ttrpc_address: format!("{grpc_address}.ttrpc"),
            grpc_address,
            publish_binary: None,
            socket_dir: None,
            log_level: LogLevel::LOG_LEVEL_INFO,
            env: Vec::new(),
            options: None,
            protocol: crate::bootstrap::BootstrapProtocol::Auto,
        }
    }

    /// Resolves [`LaunchConfig::runtime`] to a binary to execute.
    ///
    /// Three forms, matching containerd's `resolveRuntimePath` and extending
    /// it by one:
    ///
    /// - An **absolute path** is used verbatim.
    /// - A **dotted runtime name** such as `io.containerd.runc.v2` is mangled
    ///   to `containerd-shim-runc-v2` and looked up on `PATH`. Only the last
    ///   two components are used, so `runc.v2` resolves to the same binary.
    /// - A **plain binary name** with no dots and no separators is looked up
    ///   on `PATH` as it is.
    ///
    /// A **relative path** is refused. containerd refuses it too, and here the
    /// reason is sharper: a shim runs with the bundle as its working
    /// directory, so `./my-shim` would resolve against the bundle rather than
    /// against the caller, and the failure would be a missing binary in a
    /// directory the caller never named.
    ///
    /// The third form is the extension. containerd rejects a name with fewer
    /// than two dotted components, which makes every shim binary carry the
    /// `containerd-shim-` prefix whether or not it hosts containers. A system
    /// shim supervises a service and is never launched by containerd, so the
    /// prefix conveys nothing; allowing a plain name lets such a shim be
    /// called what it does. It is strictly more permissive, so it cannot
    /// change the meaning of anything containerd accepts.
    pub fn runtime_binary(&self) -> Result<OsString> {
        resolve_runtime(&self.runtime)
    }
}

/// Turns a runtime name or path into a binary to execute.
fn resolve_runtime(runtime: &str) -> Result<OsString> {
    if runtime.is_empty() {
        return Err(Error::invalid("no runtime name"));
    }

    let path = Path::new(runtime);
    if path.is_absolute() {
        return Ok(OsString::from(runtime));
    }

    if runtime.contains(std::path::MAIN_SEPARATOR) {
        return Err(Error::invalid(format!(
            "relative runtime path {runtime:?}: use an absolute path, a runtime name such as \
             io.containerd.runc.v2, or a plain binary name. A shim runs with the bundle as its \
             working directory, so a relative path would resolve against the bundle."
        )));
    }

    // A plain binary name, used as it is.
    if !runtime.contains('.') {
        return Ok(OsString::from(runtime));
    }

    match binary_name(runtime) {
        Some(name) => Ok(OsString::from(name)),
        None => Err(Error::invalid(format!(
            "invalid runtime name {runtime:?}: a dotted name needs at least two components and a \
             non-empty first one, as in io.containerd.runc.v2"
        ))),
    }
}

/// Turns `io.containerd.<name>.<version>` into `containerd-shim-<name>-<version>`.
///
/// Only the last two components are used, which is what containerd does, so
/// `runc.v2` and `io.containerd.runc.v2` name the same binary.
fn binary_name(runtime: &str) -> Option<String> {
    let parts: Vec<&str> = runtime.split('.').collect();
    if parts.len() < 2 || parts[0].is_empty() {
        return None;
    }
    let version = parts[parts.len() - 1];
    let name = parts[parts.len() - 2];
    Some(format!("containerd-shim-{name}-{version}"))
}

/// A launched program, as started or reattached to.
///
/// This is the transport-level half. The public handle is
/// [`crate::Shim`], which the manager hands out.
pub(crate) struct Launched {
    bootstrap: BootstrapResult,
    /// `None` when the shim reported a protocol this crate does not speak,
    /// which is how a system shim supervising a gRPC service presents. Every
    /// task operation on such a shim is `Unimplemented`.
    task: Option<TaskClient>,
    namespace: String,
    // The read end of the bundle's log FIFO. Held open for the shim's lifetime
    // so the shim's own writes never block on a missing reader.
    #[cfg(unix)]
    _log: std::fs::File,
}

impl std::fmt::Debug for Launched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Launched")
            .field("version", &self.bootstrap.version)
            .field("protocol", &self.bootstrap.protocol)
            .field("address", &self.bootstrap.address)
            .finish()
    }
}

impl Launched {
    /// Starts a shim process for the bundle and connects to it.
    pub(crate) async fn spawn(bundle: &Bundle, id: &str, config: &LaunchConfig) -> Result<Self> {
        // Open the log FIFO before spawning. The shim daemon redirects its
        // stderr onto the write end, which blocks until a reader exists.
        #[cfg(unix)]
        let log = bundle.open_log()?;

        let runtime = config.runtime_binary()?;
        let output =
            run_shim_command(bundle, id, config, "start", &runtime, config.protocol.sends_params())
                .await?;

        let result = parse_start_response_as(&output, config.protocol).map_err(|e| {
            // A failed start usually reports the reason on stderr, which is
            // merged into the same stream, so surface that rather than the
            // decode failure. A version mismatch is already a precise
            // diagnosis, so it survives as it is.
            if e.kind() == ErrorKind::Unimplemented {
                return e;
            }
            Error::internal("shim start produced no usable bootstrap response")
                .shim_said(String::from_utf8_lossy(&output).trim())
        })?;

        bundle.write_shim_binary_path(Path::new(&runtime))?;
        bootstrap::write_bootstrap(bundle.path(), &result)?;

        Self::connect_to(
            result,
            config.namespace.clone(),
            #[cfg(unix)]
            log,
        )
        .await
    }

    /// Reattaches to a shim that is already running for this bundle.
    pub(crate) async fn load(bundle: &Bundle, config: &LaunchConfig) -> Result<Self> {
        #[cfg(unix)]
        let log = bundle.open_log()?;

        let result = bootstrap::read_bootstrap(bundle.path())?.ok_or_else(|| {
            Error::not_found(format!(
                "bundle {} has no bootstrap information",
                bundle.path().display()
            ))
        })?;

        Self::connect_to(
            result,
            config.namespace.clone(),
            #[cfg(unix)]
            log,
        )
        .await
    }

    async fn connect_to(
        bootstrap: BootstrapResult,
        namespace: String,
        #[cfg(unix)] log: std::fs::File,
    ) -> Result<Self> {
        // A shim that reports anything but ttrpc is supervising a service
        // whose protocol this crate does not implement. That is a supported
        // arrangement, not a failure: the address is passed through to the
        // caller and never dialled here. See `Endpoint::is_speakable`.
        let task = if bootstrap.protocol.eq_ignore_ascii_case("ttrpc") {
            // Reject a version we cannot dispatch before opening a socket, so
            // the diagnosis is the version rather than a later decode failure.
            ProtocolVersion::from_wire(bootstrap.version)?;
            let addr = address::to_ttrpc_address(&bootstrap.address);
            // Any failure to dial means the shim is not there, whatever ttrpc
            // called it. ttrpc-rust reports a missing socket as `Others`
            // rather than `Socket`, so classifying by the variant alone would
            // report a crashed shim as an internal fault and recovery would
            // leave its bundle behind instead of cleaning it up.
            let client = ttrpc::asynchronous::Client::connect(&addr)
                .await
                .map_err(|e| {
                    Error::with_source(ErrorKind::Unavailable, format!("connecting to {addr}"), e)
                })?;
            Some(TaskClient::new(client, bootstrap.version))
        } else {
            None
        };

        Ok(Launched {
            bootstrap,
            task,
            namespace,
            #[cfg(unix)]
            _log: log,
        })
    }

    /// The bootstrap result the shim reported.
    pub(crate) fn bootstrap(&self) -> &BootstrapResult {
        &self.bootstrap
    }

    /// The socket the shim is listening on.
    pub(crate) fn address(&self) -> &str {
        &self.bootstrap.address
    }

    /// The protocol the shim reported.
    pub(crate) fn protocol(&self) -> &str {
        &self.bootstrap.protocol
    }

    /// Whether this shim speaks a task service at all.
    pub(crate) fn hosts_tasks(&self) -> bool {
        self.task.is_some()
    }

    /// The task client, or `Unimplemented` for a shim that has none.
    fn client(&self) -> Result<&TaskClient> {
        self.task.as_ref().ok_or_else(|| {
            Error::unimplemented(format!(
                "shim speaks {:?}, which has no task service",
                self.bootstrap.protocol
            ))
        })
    }

    /// Reports the shim's pid, and the task's pid once one exists.
    pub(crate) async fn connect(&self, id: &str) -> Result<ConnectInfo> {
        let mut req = api_v3::ConnectRequest::new();
        req.id = id.to_string();
        let res = self
            .client()?
            .connect(task::context(&self.namespace, DEFAULT_TIMEOUT), &req)
            .await?;
        Ok(ConnectInfo {
            shim_pid: res.shim_pid,
            // A shim reports 0 for "no task yet" rather than omitting it.
            task_pid: (res.task_pid != 0).then_some(res.task_pid),
            version: res.version,
        })
    }

    /// Asks the shim to exit.
    pub(crate) async fn shutdown(&self, id: &str) -> Result<()> {
        let mut req = api_v3::ShutdownRequest::new();
        req.id = id.to_string();
        self.client()?
            .shutdown(task::context(&self.namespace, SHUTDOWN_TIMEOUT), &req)
            .await
    }

    fn ctx(&self) -> ttrpc::context::Context {
        task::context(&self.namespace, DEFAULT_TIMEOUT)
    }

    /// Creates a task from a bundle, its rootfs descriptors and its stdio.
    ///
    /// The mounts are passed through as given. A shim that declares the
    /// matching types and transforms realises them itself, which is what lets
    /// the caller avoid mounting anything.
    pub(crate) async fn create(
        &self,
        id: &str,
        bundle: &Bundle,
        rootfs: Vec<api_v3::Mount>,
        io: &Stdio,
        options: Option<Any>,
    ) -> Result<u32> {
        io.validate()?;

        let mut req = api_v3::CreateTaskRequest::new();
        req.id = id.to_string();
        req.bundle = bundle.path().to_string_lossy().into_owned();
        req.rootfs = rootfs;
        req.terminal = io.terminal;
        req.stdin = Stdio::path(&io.stdin);
        req.stdout = Stdio::path(&io.stdout);
        req.stderr = Stdio::path(&io.stderr);
        if let Some(options) = options {
            req.options = MessageField::some(options);
        }

        Ok(self.client()?.create(self.ctx(), &req).await?.pid)
    }

    /// Starts a created task, returning the pid of its init process.
    pub(crate) async fn start(&self, id: &str) -> Result<u32> {
        let mut req = api_v3::StartRequest::new();
        req.id = id.to_string();
        Ok(self.client()?.start(self.ctx(), &req).await?.pid)
    }

    /// Blocks until the task exits and returns its exit status.
    ///
    /// No timeout is applied: a container may run indefinitely, and imposing
    /// one here would abandon a task that is still healthy.
    pub(crate) async fn wait(&self, id: &str) -> Result<ExitStatus> {
        let mut req = api_v3::WaitRequest::new();
        req.id = id.to_string();
        let ctx = task::context(&self.namespace, Duration::ZERO);
        let res = self.client()?.wait(ctx, &req).await?;
        Ok(ExitStatus::new(res.exit_status, res.exited_at.as_ref()))
    }

    /// Sends a signal to the task.
    pub(crate) async fn kill(&self, id: &str, signal: Signal, all: bool) -> Result<()> {
        let mut req = api_v3::KillRequest::new();
        req.id = id.to_string();
        req.signal = signal.as_raw();
        req.all = all;
        self.client()?.kill(self.ctx(), &req).await
    }

    /// Deletes the task and reports its exit status.
    pub(crate) async fn delete(&self, id: &str) -> Result<ExitStatus> {
        let mut req = api_v3::DeleteRequest::new();
        req.id = id.to_string();
        let res = self.client()?.delete(self.ctx(), &req).await?;
        Ok(ExitStatus::new(res.exit_status, res.exited_at.as_ref()))
    }

    /// Reports the task's current state.
    pub(crate) async fn state(&self, id: &str) -> Result<TaskState> {
        let mut req = api_v3::StateRequest::new();
        req.id = id.to_string();
        let res = self.client()?.state(self.ctx(), &req).await?;
        let status = TaskStatus::from_wire(res.status.enum_value_or_default());
        Ok(TaskState {
            status,
            pid: res.pid,
            // An exit status is only meaningful once the task has stopped;
            // before then the field is zero and would read as a clean exit.
            exit: (status == TaskStatus::Stopped)
                .then(|| ExitStatus::new(res.exit_status, res.exited_at.as_ref())),
        })
    }

    /// Delivers EOF on the task's stdin. Closing the writer is not enough.
    pub(crate) async fn close_stdin(&self, id: &str) -> Result<()> {
        let mut req = api_v3::CloseIORequest::new();
        req.id = id.to_string();
        req.stdin = true;
        self.client()?.close_io(self.ctx(), &req).await
    }

    /// Resizes the task's pty.
    pub(crate) async fn resize_pty(&self, id: &str, width: u32, height: u32) -> Result<()> {
        let mut req = api_v3::ResizePtyRequest::new();
        req.id = id.to_string();
        req.width = width;
        req.height = height;
        self.client()?.resize_pty(self.ctx(), &req).await
    }
}

/// Invokes the shim binary's `shutdown` action.
///
/// A system shim has no task service, so the ttrpc `Shutdown` the manager
/// would otherwise send has nowhere to go. The binary does speak the
/// supervised service's protocol, so the decision is delegated to it: it
/// refuses while the service is still in use.
///
/// This action is not part of upstream's shim binary contract. A shim that
/// does not implement it exits non-zero, which is reported as
/// [`ErrorKind::Unimplemented`] so a caller can fall back to a forced
/// teardown.
pub(crate) async fn binary_shutdown(bundle: &Bundle, id: &str, config: &LaunchConfig) -> Result<()> {
    let runtime = match bundle.shim_binary_path() {
        Some(path) => OsString::from(path),
        None => config.runtime_binary()?,
    };
    run_shim_command(bundle, id, config, "shutdown", &runtime, false).await?;
    Ok(())
}

/// Invokes the shim binary's `delete` action to clean up after a shim that
/// died without being shut down, then removes the bundle.
///
/// On Linux the shim derives the bundle from the working directory's parent
/// plus the id, so this must run with the bundle as the working directory.
pub(crate) async fn cleanup(bundle: &Bundle, id: &str, config: &LaunchConfig) -> Result<()> {
    let runtime = match bundle.shim_binary_path() {
        Some(path) => OsString::from(path),
        // A bundle with no recorded binary predates the record or was never
        // started; falling back to the configured runtime is the only guess
        // available, and it is the right one for a bundle this manager made.
        None => config.runtime_binary()?,
    };
    let out = run_shim_command(bundle, id, config, "delete", &runtime, false).await?;
    // The response is a DeleteResponse, which the caller does not need for a
    // shim that is already gone; a decode failure is not worth failing on.
    if let Err(e) = api_v3::DeleteResponse::parse_from_bytes(&out) {
        log::debug!("shim delete for {id} returned undecodable response: {e}");
    }
    bundle.delete()
}

/// Runs the shim binary with one of its actions and returns its stdout.
async fn run_shim_command(
    bundle: &Bundle,
    id: &str,
    config: &LaunchConfig,
    action: &'static str,
    runtime: &OsString,
    send_bootstrap: bool,
) -> Result<Vec<u8>> {
    let publish_binary = match &config.publish_binary {
        Some(p) => p.clone(),
        None => std::env::current_exe().unwrap_or_else(|_| PathBuf::from("/proc/self/exe")),
    };

    let mut cmd = tokio::process::Command::new(runtime);
    cmd.arg("-namespace")
        .arg(&config.namespace)
        .arg("-address")
        .arg(&config.grpc_address)
        .arg("-publish-binary")
        .arg(&publish_binary)
        .arg("-id")
        .arg(id);

    if action == "delete" {
        // Windows and FreeBSD shims read the bundle from this flag rather than
        // from the working directory.
        cmd.arg("-bundle").arg(bundle.path());
    }
    if config.log_level.value() <= LogLevel::LOG_LEVEL_DEBUG.value() {
        cmd.arg("-debug");
    }
    cmd.arg(action);

    cmd.current_dir(bundle.path())
        .env("GOMAXPROCS", "2")
        // Read by pre-bootstrap shims; harmless and cheap to keep setting.
        .env("MAX_SHIM_VERSION", "2")
        .env("TTRPC_ADDRESS", &config.ttrpc_address)
        .env("GRPC_ADDRESS", &config.grpc_address)
        .env("NAMESPACE", &config.namespace);
    for (k, v) in &config.env {
        cmd.env(k, v);
    }

    cmd.stdin(if send_bootstrap {
        ProcStdio::piped()
    } else {
        ProcStdio::null()
    });
    // containerd reads the two streams merged, which means anything a shim
    // logs during `start` lands in the middle of the bootstrap response and
    // has to be parsed around. Capturing them separately keeps the response
    // clean while still making stderr available for error reporting.
    cmd.stdout(ProcStdio::piped()).stderr(ProcStdio::piped());

    #[cfg(unix)]
    {
        // Put the shim in its own process group so a signal sent to this
        // process group does not reach it.
        cmd.process_group(0);
    }

    let mut child = cmd.spawn().map_err(|e| {
        let kind = match e.kind() {
            std::io::ErrorKind::NotFound => ErrorKind::NotFound,
            std::io::ErrorKind::PermissionDenied => ErrorKind::PermissionDenied,
            _ => ErrorKind::Internal,
        };
        Error::with_source(
            kind,
            format!("failed to execute {} for {action}", runtime.to_string_lossy()),
            e,
        )
    })?;

    // A shim that fails early exits without draining stdin, which makes this
    // write fail with EPIPE. That is never the interesting error: the reason
    // it failed is on its stderr. Hold the failure and let the exit status be
    // reported first.
    let mut stdin_err = None;
    if send_bootstrap {
        let params = bootstrap_params(id, config)?;
        let encoded = params.write_to_bytes()?;
        if let Some(mut stdin) = child.stdin.take() {
            stdin_err = async {
                stdin.write_all(&encoded).await?;
                stdin.shutdown().await
            }
            .await
            .err();
        }
    }

    let output = child.wait_with_output().await?;
    if !output.status.success() {
        return Err(exit_error(action, &output));
    }

    // The shim exited cleanly, so a failed write really was a protocol
    // problem rather than a symptom of it giving up early.
    if let Some(e) = stdin_err {
        return Err(Error::with_source(
            ErrorKind::Internal,
            format!("failed to send bootstrap parameters for {action}"),
            e,
        ));
    }

    Ok(output.stdout)
}

/// Exit code by which a shim binary reports "refused, still in use".
///
/// The binary contract has no way to return a typed error, so a refusal and a
/// fault are distinguished by the exit code. This is the one value reserved
/// for it.
pub(crate) const EXIT_IN_USE: i32 = 2;

/// Classifies a non-zero exit from a shim binary.
fn exit_error(action: &'static str, output: &std::process::Output) -> Error {
    let mut message = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if message.is_empty() {
        message = String::from_utf8_lossy(&output.stdout).trim().to_string();
    }

    let kind = if output.status.code() == Some(EXIT_IN_USE) {
        // A decision the shim made, not a failure. A caller can act on it --
        // by waiting, or by forcing the teardown instead.
        ErrorKind::FailedPrecondition
    } else {
        ErrorKind::Internal
    };

    Error::new(kind, format!("shim {action} exited with {}", output.status)).shim_said(message)
}

/// Builds the [`BootstrapParams`] written to the shim's stdin.
///
/// `instance_id` and `namespace` must match the `-id` and `-namespace` flags
/// exactly; a shim treats a mismatch as a caller that predates the bootstrap
/// protocol and refuses to start.
fn bootstrap_params(id: &str, config: &LaunchConfig) -> Result<BootstrapParams> {
    let publish_binary = match &config.publish_binary {
        Some(p) => p.clone(),
        None => std::env::current_exe().unwrap_or_default(),
    };

    let mut params = BootstrapParams {
        instance_id: id.to_string(),
        namespace: config.namespace.clone(),
        log_level: EnumOrUnknown::new(config.log_level),
        containerd_version: env!("CARGO_PKG_VERSION").to_string(),
        containerd_ttrpc_address: config.ttrpc_address.clone(),
        containerd_grpc_address: config.grpc_address.clone(),
        containerd_binary: publish_binary.to_string_lossy().into_owned(),
        ..Default::default()
    };

    if let Some(dir) = &config.socket_dir {
        params.socket_dir = Some(dir.to_string_lossy().into_owned());
    }

    if let Some(options) = &config.options {
        params.extensions.push(Extension {
            value: MessageField::some(options.clone()),
            ..Default::default()
        });
    }

    Ok(params)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A shim binary exit, as the manager sees it.
    fn output(code: i32, stderr: &str) -> std::process::Output {
        use std::os::unix::process::ExitStatusExt;
        std::process::Output {
            status: std::process::ExitStatus::from_raw(code << 8),
            stdout: Vec::new(),
            stderr: stderr.as_bytes().to_vec(),
        }
    }

    #[test]
    fn a_refusal_is_not_a_fault() {
        // A system shim refusing to stop while its service is in use is a
        // decision the caller can act on -- wait, or force it -- and must not
        // look like the binary crashing.
        let err = exit_error("shutdown", &output(EXIT_IN_USE, "3 tasks running"));
        assert_eq!(err.kind(), ErrorKind::FailedPrecondition);
        assert_eq!(err.shim_message(), Some("3 tasks running"));

        let err = exit_error("shutdown", &output(1, "boom"));
        assert_eq!(err.kind(), ErrorKind::Internal);
    }

    #[test]
    fn stdout_is_reported_when_stderr_is_silent() {
        // A shim that logs its reason to stdout still has to be diagnosable.
        let mut out = output(1, "");
        out.stdout = b"could not open the runtime".to_vec();
        let err = exit_error("start", &out);
        assert_eq!(err.shim_message(), Some("could not open the runtime"));
    }

    #[test]
    fn mangles_runtime_names() {
        assert_eq!(
            binary_name("io.containerd.nerdbox.v1").as_deref(),
            Some("containerd-shim-nerdbox-v1")
        );
        assert_eq!(
            binary_name("io.containerd.runc.v2").as_deref(),
            Some("containerd-shim-runc-v2")
        );
        // Only the last two components are used, so this is the same binary.
        // containerd behaves this way too, despite its docs saying otherwise.
        assert_eq!(
            binary_name("runc.v2").as_deref(),
            Some("containerd-shim-runc-v2")
        );
        assert_eq!(binary_name("runc").as_deref(), None);
        assert_eq!(binary_name(".io.containerd.runc.v2").as_deref(), None);
    }

    #[test]
    fn absolute_paths_are_used_verbatim() {
        let mut config = LaunchConfig::new("io.containerd.nerdbox.v1", "default");
        assert_eq!(
            config.runtime_binary().unwrap(),
            OsString::from("containerd-shim-nerdbox-v1")
        );

        config.runtime = "/opt/bin/my-shim".to_string();
        assert_eq!(
            config.runtime_binary().unwrap(),
            OsString::from("/opt/bin/my-shim")
        );
    }

    #[test]
    fn a_plain_binary_name_is_used_as_it_is() {
        // The extension over containerd, which rejects anything with fewer
        // than two dotted components. A system shim is never launched by
        // containerd, so the containerd-shim- prefix conveys nothing.
        let mut config = LaunchConfig::new("containerd-supervise-containerd", "default");
        assert_eq!(
            config.runtime_binary().unwrap(),
            OsString::from("containerd-supervise-containerd")
        );

        config.runtime = "my-shim".to_string();
        assert_eq!(config.runtime_binary().unwrap(), OsString::from("my-shim"));
    }

    #[test]
    fn relative_paths_are_refused() {
        // A shim runs with the bundle as its working directory, so a relative
        // path would resolve against the bundle rather than the caller, and
        // the failure would name a directory the caller never chose.
        let mut config = LaunchConfig::new("./containerd-shim-runc-v2", "default");
        let err = config.runtime_binary().unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidArgument);
        assert!(err.to_string().contains("working directory"), "{err}");

        config.runtime = "bin/my-shim".to_string();
        assert!(config.runtime_binary().is_err());
    }

    #[test]
    fn an_empty_runtime_is_refused() {
        let config = LaunchConfig::new("", "default");
        assert_eq!(
            config.runtime_binary().unwrap_err().kind(),
            ErrorKind::InvalidArgument
        );
    }

    #[test]
    fn a_malformed_dotted_name_is_refused() {
        // Distinguishable from a plain name: this one has dots and so was
        // meant to be a runtime name.
        let config = LaunchConfig::new(".io.containerd.runc.v2", "default");
        let err = config.runtime_binary().unwrap_err();
        assert!(err.to_string().contains("two components"), "{err}");
    }

    #[test]
    fn default_ttrpc_address_suffixes_the_grpc_address() {
        let config = LaunchConfig::new("io.containerd.nerdbox.v1", "default");
        assert_eq!(
            config.ttrpc_address,
            format!("{}.ttrpc", config.grpc_address)
        );
    }

    #[test]
    fn bootstrap_params_match_the_flags() {
        let mut config = LaunchConfig::new("io.containerd.nerdbox.v1", "testns");
        config.socket_dir = Some(PathBuf::from("/run/ctr-run/s"));
        config.log_level = LogLevel::LOG_LEVEL_DEBUG;

        let params = bootstrap_params("abc", &config).unwrap();
        // A shim rejects the handshake unless these match -id and -namespace.
        assert_eq!(params.instance_id, "abc");
        assert_eq!(params.namespace, "testns");
        assert_eq!(params.socket_dir(), "/run/ctr-run/s");
        assert_eq!(params.containerd_grpc_address, config.grpc_address);
        assert_eq!(params.containerd_ttrpc_address, config.ttrpc_address);
        assert!(params.extensions.is_empty());
    }

    #[test]
    fn options_ride_as_an_extension() {
        let mut config = LaunchConfig::new("io.containerd.nerdbox.v1", "default");
        config.options = Some(Any {
            type_url: "type.googleapis.com/containerd.runc.v1.Options".to_string(),
            value: vec![1, 2, 3],
            ..Default::default()
        });

        let params = bootstrap_params("abc", &config).unwrap();
        assert_eq!(params.extensions.len(), 1);
        assert_eq!(
            params.extensions[0].value.type_url,
            "type.googleapis.com/containerd.runc.v1.Options"
        );
    }
}
