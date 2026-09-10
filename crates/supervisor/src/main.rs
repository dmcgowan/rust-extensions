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

//! The containerd system shim binary.
//!
//! It implements the shim binary contract -- `start`, `delete` and the
//! `shutdown` action this proposal adds -- and nothing else. There is no
//! daemon of its own: the bootstrap result names containerd's socket and
//! reports `protocol: "grpc"`, so the manager passes the address through to
//! the caller and never dials it.
//!
//! Deliberately does *not* depend on `containerd-shim`, the task-shim
//! framework. A system shim that hosted no containers but still borrowed the
//! task shim's machinery would prove much less about whether the manager
//! assumes anything about what a shim is for.

use std::{
    io::{Read, Write},
    path::PathBuf,
    process::ExitCode,
};

use containerd_supervisor::{
    options::unpack_options, ContainerdOptions, Supervisor, SupervisorError, EXIT_IN_USE,
};
use containerd_process_manager::{
    bootstrap_api::{BootstrapParams, BootstrapResult, Extension},
    pack_process_info, ProcessInfo,
};
use protobuf::{Message, MessageField};

/// The bootstrap version this shim speaks.
const SHIM_VERSION: i32 = 3;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flags = match Flags::parse(&args) {
        Ok(flags) => flags,
        Err(e) => return fail(e),
    };

    init_logging(flags.debug);

    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => return fail(format!("building a runtime: {e}")),
    };

    match runtime.block_on(dispatch(&flags)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(Failure::InUse(message)) => {
            // A refusal, not a fault. The manager distinguishes the two by the
            // exit code, because the binary contract has no typed errors.
            eprintln!("{message}");
            ExitCode::from(EXIT_IN_USE as u8)
        }
        Err(Failure::Other(message)) => fail(message),
    }
}

enum Failure {
    InUse(String),
    Other(String),
}

fn fail(message: impl std::fmt::Display) -> ExitCode {
    eprintln!("{message}");
    ExitCode::FAILURE
}

async fn dispatch(flags: &Flags) -> Result<(), Failure> {
    match flags.action.as_str() {
        "start" => start(flags).await,
        "delete" => delete(flags).await,
        "shutdown" => shutdown(flags).await,
        other => Err(Failure::Other(format!("unknown action {other:?}"))),
    }
}

/// Starts containerd, or joins the instance already running, and reports it.
async fn start(flags: &Flags) -> Result<(), Failure> {
    // `start` runs with the bundle as its working directory; there is no
    // -bundle flag for it.
    let bundle = std::env::current_dir()
        .map_err(|e| Failure::Other(format!("reading the working directory: {e}")))?;

    let params = read_bootstrap_params()?;
    if !params.instance_id.is_empty() && params.instance_id != flags.id {
        // containerd treats a mismatch as a caller that predates the bootstrap
        // protocol, and so must this.
        return Err(Failure::Other(format!(
            "bootstrap instance_id {:?} does not match -id {:?}",
            params.instance_id, flags.id
        )));
    }

    let options = unpack_options(&params)
        .map_err(|e| Failure::Other(format!("decoding options: {e}")))?;

    let supervisor = Supervisor::new(&bundle, &options);
    let instance = supervisor
        .start()
        .await
        .map_err(|e| Failure::Other(format!("starting containerd: {e}")))?;

    let info = ProcessInfo {
        pid: instance.pid,
        version: instance.version.clone(),
        config_id: instance.config_id.clone(),
        ready: instance.ready,
        ..Default::default()
    };

    let result = BootstrapResult {
        version: SHIM_VERSION,
        // containerd's own socket. The manager passes this through to the
        // caller and never speaks it.
        address: instance.address.clone(),
        protocol: "grpc".to_string(),
        extensions: vec![Extension {
            value: MessageField::some(
                pack_process_info(&info)
                    .map_err(|e| Failure::Other(format!("encoding process info: {e}")))?,
            ),
            ..Default::default()
        }],
        ..Default::default()
    };

    let encoded = result
        .write_to_bytes()
        .map_err(|e| Failure::Other(format!("encoding the bootstrap result: {e}")))?;
    std::io::stdout()
        .write_all(&encoded)
        .map_err(|e| Failure::Other(format!("writing the bootstrap result: {e}")))?;
    Ok(())
}

/// Forced teardown. Used by the manager to clean up after a shim it considers
/// gone, and by `remove`.
async fn delete(flags: &Flags) -> Result<(), Failure> {
    let bundle = flags.bundle()?;
    let supervisor = Supervisor::new(&bundle, &ContainerdOptions::new());
    supervisor
        .delete()
        .await
        .map_err(|e| Failure::Other(format!("stopping containerd: {e}")))?;

    // A task shim answers `delete` with a DeleteResponse. There is no task
    // here and nothing reads the response for a system shim, so an empty
    // stdout is the honest answer rather than a fabricated exit status.
    Ok(())
}

/// Graceful teardown, refused while containerd is still in use.
async fn shutdown(flags: &Flags) -> Result<(), Failure> {
    let bundle = flags.bundle()?;
    let supervisor = Supervisor::new(&bundle, &ContainerdOptions::new());
    match supervisor.shutdown().await {
        Ok(()) => Ok(()),
        Err(SupervisorError::InUse(reason)) => Err(Failure::InUse(format!(
            "refusing to stop containerd: {reason}"
        ))),
        Err(e) => Err(Failure::Other(format!("stopping containerd: {e}"))),
    }
}

/// Reads the `BootstrapParams` protobuf the manager writes to stdin.
fn read_bootstrap_params() -> Result<BootstrapParams, Failure> {
    let mut buf = Vec::new();
    std::io::stdin()
        .read_to_end(&mut buf)
        .map_err(|e| Failure::Other(format!("reading bootstrap parameters: {e}")))?;
    if buf.is_empty() {
        // A caller that predates the protocol sends nothing. Defaults still
        // produce a working instance, so this is not fatal.
        return Ok(BootstrapParams::new());
    }
    BootstrapParams::parse_from_bytes(&buf)
        .map_err(|e| Failure::Other(format!("decoding bootstrap parameters: {e}")))
}

/// The subset of the shim binary flags this shim needs.
#[derive(Debug)]
struct Flags {
    id: String,
    bundle: Option<PathBuf>,
    debug: bool,
    action: String,
}

impl Flags {
    fn parse(args: &[String]) -> Result<Self, String> {
        let mut flags = Flags {
            id: String::new(),
            bundle: None,
            debug: false,
            action: String::new(),
        };

        let mut iter = args.iter().peekable();
        while let Some(arg) = iter.next() {
            match arg.as_str() {
                "-id" => flags.id = take(&mut iter, "-id")?,
                "-bundle" => flags.bundle = Some(PathBuf::from(take(&mut iter, "-bundle")?)),
                "-debug" => flags.debug = true,
                // Accepted and ignored: they configure a task shim's event
                // publishing and socket naming, neither of which exists here.
                "-namespace" | "-address" | "-publish-binary" | "-socket" => {
                    take(&mut iter, arg)?;
                }
                other if other.starts_with('-') => {
                    return Err(format!("unknown flag {other:?}"));
                }
                other => flags.action = other.to_string(),
            }
        }

        if flags.action.is_empty() {
            return Err("no action given; expected start, delete or shutdown".to_string());
        }
        Ok(flags)
    }

    /// The bundle, which non-`start` actions receive as a flag.
    fn bundle(&self) -> Result<PathBuf, Failure> {
        if let Some(bundle) = &self.bundle {
            return Ok(bundle.clone());
        }
        std::env::current_dir()
            .map_err(|e| Failure::Other(format!("reading the working directory: {e}")))
    }
}

fn take<'a>(
    iter: &mut std::iter::Peekable<impl Iterator<Item = &'a String>>,
    flag: &str,
) -> Result<String, String> {
    iter.next()
        .cloned()
        .ok_or_else(|| format!("{flag} requires a value"))
}

/// Logs to stderr, which the manager captures.
fn init_logging(debug: bool) {
    let level = if debug {
        log::LevelFilter::Debug
    } else {
        log::LevelFilter::Info
    };
    let _ = log::set_boxed_logger(Box::new(StderrLogger)).map(|()| log::set_max_level(level));
}

struct StderrLogger;

impl log::Log for StderrLogger {
    fn enabled(&self, _: &log::Metadata) -> bool {
        true
    }
    fn log(&self, record: &log::Record) {
        eprintln!("[{}] {}", record.level(), record.args());
    }
    fn flush(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parses_the_flags_the_manager_sends() {
        let flags = Flags::parse(&args(&[
            "-namespace",
            "default",
            "-address",
            "/run/ctrs/shim.sock",
            "-publish-binary",
            "/usr/bin/ctrs",
            "-id",
            "containerd",
            "start",
        ]))
        .unwrap();

        assert_eq!(flags.id, "containerd");
        assert_eq!(flags.action, "start");
        // `start` conveys the bundle through the working directory.
        assert!(flags.bundle.is_none());
    }

    #[test]
    fn delete_receives_the_bundle_as_a_flag() {
        let flags = Flags::parse(&args(&[
            "-id", "containerd", "-bundle", "/run/b", "-debug", "delete",
        ]))
        .unwrap();
        assert_eq!(flags.bundle.as_deref(), Some(std::path::Path::new("/run/b")));
        assert!(flags.debug);
        assert_eq!(flags.action, "delete");
    }

    #[test]
    fn an_action_is_required() {
        let err = Flags::parse(&args(&["-id", "containerd"])).unwrap_err();
        assert!(err.contains("no action"), "{err}");
    }

    #[test]
    fn a_flag_missing_its_value_is_reported() {
        // Otherwise the action is silently consumed as the flag's value and
        // the failure surfaces as "no action given".
        let err = Flags::parse(&args(&["-id"])).unwrap_err();
        assert!(err.contains("-id"), "{err}");
    }

    #[test]
    fn unknown_flags_are_refused() {
        let err = Flags::parse(&args(&["-nonsense", "x", "start"])).unwrap_err();
        assert!(err.contains("nonsense"), "{err}");
    }
}
