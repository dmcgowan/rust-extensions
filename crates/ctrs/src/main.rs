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

//! `ctrs`: a daemonless container CLI.
//!
//! The worked example for the runtime crates, and the analogue of `ctr`. It
//! talks to containerd for images, content and snapshots, and drives shims
//! directly for everything else -- so a running container is never a
//! containerd task.

mod client;
mod config;
mod error;
mod image;
mod run;
mod runtime_options;
mod system;

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use containerd_process_manager::{ProcessManager, Shim, Signal};

use crate::{
    client::Client,
    config::{Config, DEFAULT_CONTAINERD_ADDRESS, DEFAULT_RUNTIME, DEFAULT_SNAPSHOTTER},
    error::{Error, Result},
};

#[derive(Parser)]
#[command(
    name = "ctrs",
    about = "A daemonless container CLI",
    version,
    disable_help_subcommand = true
)]
struct Cli {
    /// containerd's gRPC socket.
    #[arg(long, env = "CONTAINERD_ADDRESS", default_value = DEFAULT_CONTAINERD_ADDRESS, global = true)]
    address: String,

    /// containerd namespace.
    #[arg(short, long, env = "CONTAINERD_NAMESPACE", default_value = "default", global = true)]
    namespace: String,

    /// Snapshotter to prepare rootfs from.
    #[arg(long, env = "CONTAINERD_SNAPSHOTTER", default_value = DEFAULT_SNAPSHOTTER, global = true)]
    snapshotter: String,

    /// Runtime to run containers with.
    #[arg(long, default_value = DEFAULT_RUNTIME, global = true)]
    runtime: String,

    /// Where ctrs keeps bundles and other state.
    #[arg(long, env = "CTRS_ROOT", global = true)]
    root: Option<std::path::PathBuf>,

    /// Start and share a containerd of our own rather than using the host's.
    ///
    /// The address is then whatever the supervised instance reports, and
    /// `--address` is ignored.
    #[arg(long, global = true)]
    supervise: bool,

    #[arg(long, global = true)]
    debug: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Pull an image into containerd, unpacked for the snapshotter.
    Pull {
        reference: String,
    },

    /// Run a container to completion.
    Run {
        /// Image reference.
        reference: String,
        /// Command and arguments, overriding the image's.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,

        /// Container id.
        ///
        /// Defaults to a unique name derived from the image. A flag rather
        /// than a positional: as a positional it is indistinguishable from
        /// the first word of the command, so `run alpine /bin/echo hi` would
        /// name the container `/bin/echo`.
        #[arg(long)]
        name: Option<String>,

        /// Extra environment, as KEY=VALUE.
        #[arg(short, long)]
        env: Vec<String>,
        /// Working directory inside the container.
        #[arg(short = 'w', long)]
        cwd: Option<String>,
        /// Allocate a terminal.
        #[arg(short = 't', long)]
        tty: bool,
        /// Remove the container and its snapshot when it exits.
        #[arg(long)]
        rm: bool,
        /// Build a spec for an unprivileged run. On by default when not root.
        #[arg(long)]
        rootless: Option<bool>,
        /// Pull even if the image is already present.
        #[arg(long)]
        pull: bool,
    },

    /// List the shims and tasks this runtime knows about.
    Ps,

    /// List images containerd holds.
    Images,

    /// Signal a running container.
    Kill {
        id: String,
        #[arg(short, long, default_value = "SIGTERM")]
        signal: String,
        /// Signal every process in the container, not just its init.
        #[arg(short, long)]
        all: bool,
    },

    /// Stop a container's shim and remove its bundle.
    Rm {
        id: String,
    },

    /// Manage the supervised containerd.
    #[command(subcommand)]
    System(SystemCommand),
}

#[derive(Subcommand)]
enum SystemCommand {
    /// Start the supervised containerd, or report the one already running.
    Start,
    /// Report the supervised containerd.
    Status,
    /// Stop the supervised containerd, refusing while it is in use.
    Stop {
        /// Stop it even if it is still in use.
        #[arg(long)]
        force: bool,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    init_logging(cli.debug);

    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("ctrs: {e}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(dispatch(cli)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("ctrs: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn dispatch(cli: Cli) -> Result<ExitCode> {
    let mut config = Config {
        containerd_address: cli.address.clone(),
        namespace: cli.namespace.clone(),
        snapshotter: cli.snapshotter.clone(),
        runtime: cli.runtime.clone(),
        root: cli.root.clone().unwrap_or_else(config::default_root),
        debug: cli.debug,
    };
    std::fs::create_dir_all(&config.root)?;

    // A supervised containerd replaces the address before any client is built,
    // so nothing downstream has to know which it is talking to.
    if cli.supervise && !matches!(cli.command, Command::System(_)) {
        config.containerd_address = system::ensure_started(&config).await?;
    }

    let client = Client::lazy(&config.containerd_address, &config.namespace)?;

    match cli.command {
        Command::Pull { reference } => {
            image::pull(&client, &reference, &config.snapshotter).await?;
            println!("{reference}");
            Ok(ExitCode::SUCCESS)
        }

        Command::Run {
            reference,
            args,
            name,
            env,
            cwd,
            tty,
            rm,
            rootless,
            pull,
        } => {
            let id = match name {
                Some(name) => name,
                None => derive_id(&reference),
            };
            let options = run::RunOptions {
                reference,
                id,
                args,
                env,
                cwd,
                terminal: tty,
                remove: rm,
                // Rootless by default when not root: a spec asking for a
                // network namespace and cgroups fails for an ordinary user,
                // and the error from runc does not say why.
                rootless: rootless.unwrap_or_else(|| !is_root()),
                pull,
            };

            let status = run::run(&config, &client, options).await?;
            // The container's exit status is the command's result. Reporting
            // success for a container that failed would make ctrs unusable in
            // a script.
            Ok(exit_code(status.code))
        }

        Command::Ps => {
            ps(&config).await?;
            Ok(ExitCode::SUCCESS)
        }

        Command::Images => {
            images(&client).await?;
            Ok(ExitCode::SUCCESS)
        }

        Command::Kill { id, signal, all } => {
            let signal = Signal::parse(&signal)?;
            kill(&config, &id, signal, all).await?;
            Ok(ExitCode::SUCCESS)
        }

        Command::Rm { id } => {
            // Removes the shim, the container record and the snapshot. The
            // snapshot in particular is what makes the id reusable.
            let manager = ProcessManager::new(config.manager());
            run::remove(&config, &client, &manager, &id).await;
            Ok(ExitCode::SUCCESS)
        }

        Command::System(command) => {
            system::dispatch(&config, command).await?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

/// Lists what the process manager knows, after recovering it.
///
/// This is the command that proves recovery works: the process that started
/// these containers is long gone.
async fn ps(config: &Config) -> Result<()> {
    let manager = ProcessManager::new(config.manager());
    let report = manager.recovery().await?;
    for (path, error) in &report.failed {
        log::warn!("could not recover {}: {error}", path.display());
    }

    println!(
        "{:<24} {:<8} {:<10} {:<10} {:<8} ADDRESS",
        "ID", "KIND", "SHIM PID", "STATUS", "PID"
    );
    for process in manager.list().await? {
        let endpoint = process.endpoint();
        let shim = Shim::bind(process.clone()).ok();
        let kind = if shim.is_some() { "task" } else { "system" };

        let pid = match process.probe().await {
            Ok(live) => live.pid.to_string(),
            Err(e) => {
                println!(
                    "{:<24} {:<8} {:<10} {:<10} {:<8} {}",
                    process.id(),
                    kind,
                    "-",
                    e.kind(),
                    "-",
                    endpoint.address
                );
                continue;
            }
        };

        // A process that serves no task API supervises something instead;
        // asking it for task state would report Unimplemented, which is honest
        // but reads as a fault rather than "does not apply".
        let Some(shim) = shim else {
            println!(
                "{:<24} {:<8} {:<10} {:<10} {:<8} {}",
                process.id(),
                kind,
                pid,
                "supervising",
                "-",
                endpoint.address
            );
            continue;
        };

        // The task's state, not the process's. A process that is running does
        // not mean a container that is.
        let (status, task_pid) = match shim.attach_task(shim.id()).await {
            Ok(Some(task)) => match task.state().await {
                Ok(state) => (state.status.to_string(), state.pid.to_string()),
                Err(e) => (e.kind().to_string(), "-".to_string()),
            },
            Ok(None) => ("no task".to_string(), "-".to_string()),
            Err(e) => (e.kind().to_string(), "-".to_string()),
        };

        println!(
            "{:<24} {:<8} {:<10} {:<10} {:<8} {}",
            process.id(),
            kind,
            pid,
            status,
            task_pid,
            endpoint.address
        );
    }
    Ok(())
}

async fn images(client: &Client) -> Result<()> {
    use containerd_client::services::v1::ListImagesRequest;

    let images = client
        .images()
        .list(ListImagesRequest::default())
        .await?
        .into_inner()
        .images;

    println!("{:<60} {:<16} SIZE", "REF", "TYPE");
    for image in images {
        let (media_type, size) = image
            .target
            .map(|t| (t.media_type, t.size))
            .unwrap_or_default();
        println!("{:<60} {:<16} {}", image.name, short(&media_type), size);
    }
    Ok(())
}

async fn kill(config: &Config, id: &str, signal: Signal, all: bool) -> Result<()> {
    let manager = ProcessManager::new(config.manager());
    let process = manager
        .get(id)
        .await?
        .ok_or_else(|| Error::not_found("container", id))?;
    // Ask the shim rather than trusting local bookkeeping: this process did
    // not create the task, so it only knows about it through recovery.
    let task = Shim::bind(process)?
        .attach_task(id)
        .await?
        .ok_or_else(|| Error::not_found("task", id))?;
    task.kill(signal, all).await?;
    Ok(())
}

/// A container id derived from an image reference, for a caller that did not
/// name one.
fn derive_id(reference: &str) -> String {
    let name = reference
        .rsplit('/')
        .next()
        .unwrap_or(reference)
        .split([':', '@'])
        .next()
        .unwrap_or("container");
    // Unique per invocation, so a leaked shim from an earlier run is never
    // reused: the shim's socket name is derived from the id.
    format!("{name}-{}", std::process::id())
}

/// Maps a container's exit status onto a process exit code.
fn exit_code(status: u32) -> ExitCode {
    // ExitCode is a u8. A status that does not fit is reported as failure
    // rather than truncated, because truncating 256 to 0 would report a
    // failed container as a success.
    match u8::try_from(status) {
        Ok(code) => ExitCode::from(code),
        Err(_) => ExitCode::FAILURE,
    }
}

fn short(media_type: &str) -> &str {
    media_type.rsplit('.').next().unwrap_or(media_type)
}

#[cfg(unix)]
fn is_root() -> bool {
    nix::unistd::Uid::current().is_root()
}

#[cfg(not(unix))]
fn is_root() -> bool {
    false
}

fn init_logging(debug: bool) {
    let level = if debug {
        log::LevelFilter::Debug
    } else {
        log::LevelFilter::Warn
    };
    let _ = simple_logger::SimpleLogger::new().with_level(level).init();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cli_definition_is_valid() {
        // clap validates the whole command tree here, so a conflicting flag or
        // a bad default is a test failure rather than a runtime panic on an
        // unlucky path.
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }

    #[test]
    fn ids_are_derived_from_the_image_name() {
        assert!(derive_id("docker.io/library/alpine:latest").starts_with("alpine-"));
        assert!(derive_id("alpine").starts_with("alpine-"));
        assert!(derive_id("ghcr.io/org/tool@sha256:abc").starts_with("tool-"));
    }

    #[test]
    fn derived_ids_are_unique_per_invocation() {
        // A shim's socket name is derived from the id, so reusing one would
        // collide with a leaked shim from an earlier run.
        let id = derive_id("alpine");
        assert!(
            id.ends_with(&std::process::id().to_string()),
            "{id} should carry the pid"
        );
    }

    #[test]
    fn a_containers_exit_status_becomes_the_processs() {
        // Reporting success for a failed container would make ctrs unusable
        // in a script.
        assert_eq!(format!("{:?}", exit_code(0)), format!("{:?}", ExitCode::SUCCESS));
        assert_eq!(format!("{:?}", exit_code(1)), format!("{:?}", ExitCode::from(1)));
        assert_eq!(format!("{:?}", exit_code(137)), format!("{:?}", ExitCode::from(137)));
        // 256 truncated to u8 is 0, which would report a failure as success.
        assert_eq!(
            format!("{:?}", exit_code(256)),
            format!("{:?}", ExitCode::FAILURE)
        );
    }
}
