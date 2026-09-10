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

//! Driving containerd as a system shim.
//!
//! This is what turns containerd from a service the host must install and
//! manage into one `ctrs` starts on demand and shares with every other caller
//! configured the same way.

use containerd_supervisor::{pack_options, ContainerdOptions, DEFAULT_ID, RUNTIME};
use containerd_process_manager::{ErrorKind, ProcessManager, StartRequest};

use crate::{
    config::Config,
    error::{Error, Result},
    SystemCommand,
};

/// Starts the supervised containerd if it is not already running, and returns
/// its address.
///
/// Callers converge on one instance by using the same well-known id in the
/// same system directory. There is deliberately no way to ask for a private
/// one: a second containerd over the same state would be a correctness
/// problem, not a convenience.
pub async fn ensure_started(config: &Config) -> Result<String> {
    let manager = ProcessManager::new(config.manager());
    let process = manager
        .start(
            StartRequest::new(DEFAULT_ID, RUNTIME)
                .store(crate::config::SYSTEM_STORE)
                .options(options(config)?),
        )
        .await?;

    log::debug!(
        "supervised containerd at {} (pid {:?})",
        process.endpoint().address,
        process.info().map(|i| i.pid)
    );
    Ok(process.endpoint().address)
}

pub async fn dispatch(config: &Config, command: SystemCommand) -> Result<()> {
    let manager = ProcessManager::new(config.manager());

    match command {
        SystemCommand::Start => {
            let address = ensure_started(config).await?;
            println!("{address}");
        }

        SystemCommand::Status => {
            let Some(process) = manager.get(DEFAULT_ID).await? else {
                println!("not running");
                return Ok(());
            };

            // containerd serves gRPC, which the manager does not speak, so
            // there is no RPC to ask. What an RPC would have carried travels
            // in bootstrap extensions instead.
            let info = process.info();
            let endpoint = process.endpoint();
            println!("address:  {}", endpoint.address);
            println!("protocol: {}", endpoint.protocol);
            match info {
                Some(info) => {
                    println!("pid:      {}", info.pid);
                    println!("version:  {}", info.version);
                    println!("config:   {}", info.config_id);
                    println!(
                        "state:    {}",
                        match process.probe().await {
                            Ok(_) if info.ready => "ready",
                            Ok(_) => "started, not yet serving",
                            Err(_) => "gone",
                        }
                    );
                }
                // Either the process predates the extension or it never sends
                // one. Saying so beats printing zeroes.
                None => println!("pid:      unknown (no ProcessInfo extension)"),
            }
        }

        SystemCommand::Stop { force } => {
            let Some(process) = manager.get(DEFAULT_ID).await? else {
                return Err(Error::not_found("supervised containerd", DEFAULT_ID));
            };

            if force {
                // The forced path exists because the graceful one can be
                // refused indefinitely. Safe in a way worth stating: stopping
                // containerd does not stop containers. Runtime v2 shims are
                // independent processes and are reattached to on restart.
                manager.remove(DEFAULT_ID).await?;
                println!("stopped");
                return Ok(());
            }

            match process.shutdown().await {
                Ok(()) => {
                    manager.remove(DEFAULT_ID).await?;
                    println!("stopped");
                }
                // A refusal, not a fault: only the supervised service knows
                // whether it is still needed, and only it can see clients in
                // other processes.
                Err(e) if e.kind() == ErrorKind::FailedPrecondition => {
                    return Err(Error::invalid(format!(
                        "{}. Use --force to stop it anyway.",
                        e.shim_message().unwrap_or("containerd is still in use")
                    )));
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    Ok(())
}

/// Options for the supervised instance, derived from this invocation.
fn options(config: &Config) -> Result<protobuf::well_known_types::any::Any> {
    let options = ContainerdOptions {
        // Under our own root, not containerd's conventional paths: a
        // supervised instance must not fight a host containerd over the same
        // state, and an unprivileged caller cannot write there at all.
        root: config
            .root
            .join("containerd/root")
            .to_string_lossy()
            .into_owned(),
        state: config
            .root
            .join("containerd/state")
            .to_string_lossy()
            .into_owned(),
        ..Default::default()
    };

    pack_options(&options)
        .map_err(|e| Error::invalid(format!("encoding containerd options: {e}")))
}
