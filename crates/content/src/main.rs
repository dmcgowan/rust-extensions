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

//! Serves a shared content store to containerd as proxy plugins: one root
//! endpoint, and every endpoint created through the Admin API.

#[cfg(unix)]
mod cli {
    use std::{path::PathBuf, time::Duration};

    use clap::{Parser, ValueEnum};
    use containerd_content::{
        daemon::{Daemon, DaemonConfig},
        store::{Config, GcConfig, Policy, Store, ROOT},
    };

    /// Parses `500ms`, `10s`, `5m`, `24h`, or a number of seconds.
    fn duration(s: &str) -> Result<Duration, String> {
        let (n, unit) = match s.find(|c: char| !c.is_ascii_digit()) {
            Some(i) => s.split_at(i),
            None => (s, "s"),
        };
        let n: u64 = n.parse().map_err(|_| format!("invalid duration {s:?}"))?;
        Ok(match unit {
            "ms" => Duration::from_millis(n),
            "s" => Duration::from_secs(n),
            "m" => Duration::from_secs(n * 60),
            "h" => Duration::from_secs(n * 3600),
            _ => return Err(format!("invalid duration {s:?}")),
        })
    }

    fn mode(s: &str) -> Result<u32, String> {
        u32::from_str_radix(s.trim_start_matches("0o"), 8).map_err(|e| e.to_string())
    }

    #[derive(Clone, Copy, ValueEnum)]
    enum PolicyArg {
        Shared,
        Isolated,
    }

    /// A shared content store for containerd, served as content proxy
    /// plugins.
    #[derive(Parser)]
    #[command(version)]
    struct Args {
        /// The state directory, holding every blob, endpoint and ingest.
        #[arg(long, value_name = "DIR")]
        state: PathBuf,
        /// The root endpoint's socket.
        #[arg(long, alias = "root-address", value_name = "PATH")]
        address: PathBuf,
        /// Where sockets of endpoints created without an address go.
        #[arg(long, value_name = "DIR", default_value = "/run/containerd-content")]
        run: PathBuf,
        /// The root endpoint's sharing policy, when it is created.
        #[arg(long, value_enum, default_value = "shared")]
        root_policy: PolicyArg,
        /// Size limit of the whole store in bytes, 0 for none.
        #[arg(long, value_name = "BYTES")]
        root_limit_bytes: Option<u64>,
        /// Additions fail when the filesystem has less free space.
        #[arg(long, value_name = "BYTES", default_value_t = 0)]
        min_free_bytes: u64,
        /// Ingest limit of endpoints created without one, 0 for none.
        #[arg(long, value_name = "N", default_value_t = 256)]
        default_limit_ingests: u64,
        /// Socket mode of endpoints created without one, in octal.
        #[arg(long, value_parser = mode, default_value = "660")]
        default_mode: u32,
        /// How deep endpoints may be nested.
        #[arg(long, default_value_t = 8)]
        max_depth: usize,
        /// Removal runs once deletes stop for this long.
        #[arg(long, value_parser = duration, default_value = "1s")]
        drain_debounce: Duration,
        /// Removal runs at the latest this long after a delete.
        #[arg(long, value_parser = duration, default_value = "10s")]
        drain_max_delay: Duration,
        /// Threads removing blobs.
        #[arg(long, default_value_t = 4)]
        drain_workers: usize,
        /// How long a stopping endpoint waits for its streams.
        #[arg(long, value_parser = duration, default_value = "5s")]
        drain_timeout: Duration,
        /// Ingests not written for this long are aborted.
        #[arg(long, value_parser = duration, default_value = "24h")]
        ingest_expiry: Duration,
        #[arg(long, default_value = "info")]
        log_level: log::LevelFilter,
    }

    pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
        let args = Args::parse();
        simple_logger::SimpleLogger::new()
            .with_level(args.log_level)
            .init()?;

        let mut config = Config::new(&args.state);
        config.root_policy = match args.root_policy {
            PolicyArg::Shared => Policy::Shared,
            PolicyArg::Isolated => Policy::Isolated,
        };
        config.max_depth = args.max_depth;
        config.min_free_bytes = args.min_free_bytes;
        config.gc = GcConfig {
            debounce: args.drain_debounce,
            max_delay: args.drain_max_delay,
            workers: args.drain_workers,
            ingest_expiry: args.ingest_expiry,
        };
        let store = tokio::task::spawn_blocking(move || Store::open(config)).await??;
        if let Some(limit) = args.root_limit_bytes {
            store.set_limits(ROOT, Some(limit), None)?;
        }

        let mut daemon_config = DaemonConfig::new(&args.address);
        daemon_config.run_dir = args.run;
        daemon_config.default_mode = args.default_mode;
        daemon_config.default_limit_ingests = args.default_limit_ingests;
        daemon_config.drain_timeout = args.drain_timeout;
        let daemon = Daemon::start(store, daemon_config).await?;

        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
        log::info!("shutting down");
        daemon.shutdown().await;
        // Dropping the last reference closes the store cleanly.
        drop(daemon);
        Ok(())
    }
}

#[cfg(unix)]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    cli::run().await
}

#[cfg(not(unix))]
fn main() {
    panic!("containerd-content only runs on unix");
}
