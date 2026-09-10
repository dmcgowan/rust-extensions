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

#![cfg_attr(feature = "docs", doc = include_str!("../README.md"))]
//! A conformance suite for containerd runtime v2 shims.
//!
//! Runtime v2 has one implementation of the client side, inside containerd,
//! and no independent statement of what a shim must do. So "conformant" has
//! meant "works with the containerd we tested against", and a shim finds out
//! it diverged when someone's container does not start.
//!
//! This runs a shim through the protocol and reports what it did. It drives
//! [`containerd_process_manager`] rather than a client written for testing,
//! which is the important part: the thing under test is the same code path a
//! real caller uses, so the suite is the manager's integration test and the
//! conformance tool at the same time, and neither can drift from the other.
//!
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! use containerd_shim_test::Suite;
//!
//! let report = Suite::new("io.containerd.runc.v2").run().await;
//! println!("{report}");
//! assert!(report.conformant());
//! # Ok(())
//! # }
//! ```
//!
//! # What a result means
//!
//! A scenario passes, fails, or is skipped, and the three are counted
//! separately. A skip is never a pass: a host without `runc` cannot answer
//! the container questions, and a suite that quietly skipped everything must
//! not look like one that passed.
//!
//! Each scenario runs in its own directory with its own manager, and a
//! scenario that hangs is failed on a timeout rather than being allowed to
//! stop the run. A shim that never answers is not conformant, and saying so
//! is more useful than waiting.
//!
//! # Scope
//!
//! This is the initial set: the bootstrap handshake and the task lifecycle,
//! which is what every shim has to get right before anything else matters.
//! Exec, pause and resume, resource updates, and event publication are not
//! covered yet -- the last of those needs the manager's event receiver, which
//! does not exist. [`Suite::scenarios`] lists what is here.

mod env;
mod report;
mod rootfs;
mod scenarios;

use std::{future::Future, pin::Pin, time::Duration, time::Instant};

pub use env::{Config, Env};
pub use report::{Outcome, Record, Report};
pub use rootfs::{Rootfs, HELPER_PATH};

/// What a scenario reports: nothing, or why the shim was wrong.
///
/// A plain `String` rather than an error type, because the only consumer is a
/// human reading a report, and every message has to be written for that
/// reader anyway.
pub type Check<T = ()> = Result<T, String>;

type Run = fn(std::sync::Arc<Env>) -> Pin<Box<dyn Future<Output = Check> + Send>>;

/// What a scenario needs from the host before it can say anything.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Needs {
    /// Only the shim binary. These run anywhere the shim is installed, and
    /// cover the handshake.
    Shim,
    /// A shim that can really run a container: a low-level runtime and a
    /// rootfs.
    Container,
}

/// One thing a shim is required to do.
pub struct Scenario {
    /// Stable identifier, `group/behaviour`. Used to filter and to refer to a
    /// result, so it does not change once published.
    pub name: &'static str,
    /// What the shim is required to do, in one line.
    pub summary: &'static str,
    /// What the host must provide.
    pub needs: Needs,
    run: Run,
}

/// A configured run.
pub struct Suite {
    config: Config,
    filter: Option<String>,
    timeout: Duration,
}

impl Suite {
    /// Tests the shim named by `runtime`: `io.containerd.runc.v2`, an
    /// absolute path, or a plain binary name.
    pub fn new(runtime: impl Into<String>) -> Self {
        Suite {
            config: Config::new(runtime),
            filter: None,
            timeout: Duration::from_secs(60),
        }
    }

    /// Runs containers from an existing rootfs instead of building one.
    pub fn rootfs(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.config.rootfs = Some(path.into());
        self
    }

    /// Runs under a specific namespace.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.config.namespace = namespace.into();
        self
    }

    /// Runs only scenarios whose name contains `filter`.
    pub fn filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// How long one scenario may take before it is failed as hung.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Every scenario this build knows, in run order.
    pub fn scenarios() -> Vec<Scenario> {
        scenarios::all()
    }

    /// Runs them.
    pub async fn run(&self) -> Report {
        let mut report = Report {
            runtime: self.config.runtime.clone(),
            records: Vec::new(),
        };

        let selected: Vec<Scenario> = scenarios::all()
            .into_iter()
            .filter(|s| match &self.filter {
                Some(f) => s.name.contains(f.as_str()),
                None => true,
            })
            .collect();
        if selected.is_empty() {
            return report;
        }

        // Ask once whether the shim is installed at all. Without this the
        // answer would be a page of failures that are really one fact about
        // the host, and a missing shim is not non-conformance.
        let shim_missing = self.preflight().await.err();
        let container_missing = if shim_missing.is_some() {
            shim_missing.clone()
        } else {
            self.container_prerequisites().err()
        };

        for scenario in selected {
            let unmet = match scenario.needs {
                Needs::Shim => shim_missing.clone(),
                Needs::Container => container_missing.clone(),
            };
            let started = Instant::now();
            let outcome = match unmet {
                Some(why) => Outcome::Skipped(why),
                None => self.run_one(&scenario).await,
            };
            report.records.push(Record {
                name: scenario.name,
                summary: scenario.summary,
                outcome,
                took: started.elapsed(),
            });
        }
        report
    }

    async fn run_one(&self, scenario: &Scenario) -> Outcome {
        let rootfs = match scenario.needs {
            Needs::Container => self.rootfs_for_run().ok(),
            Needs::Shim => None,
        };
        let env = std::sync::Arc::new(Env::new(self.config.clone(), scenario.name, rootfs));
        let run = scenario.run;

        // Spawned, so a scenario that panics is one failed line rather than a
        // lost run; and bounded, so a shim that never answers is reported as
        // hung instead of hanging the suite.
        let task = tokio::spawn({
            let env = env.clone();
            async move { run(env).await }
        });
        let outcome = match tokio::time::timeout(self.timeout, task).await {
            Ok(Ok(Ok(()))) => Outcome::Passed,
            Ok(Ok(Err(why))) => Outcome::Failed(why),
            Ok(Err(join)) => Outcome::Failed(format!("the scenario panicked: {join}")),
            Err(_) => Outcome::Failed(format!(
                "timed out after {:?}: the shim did not answer",
                self.timeout
            )),
        };

        // Whatever happened. A scenario that failed returned early and left
        // its shim running, and a leaked shim goes on to interfere with
        // later runs -- which is how a real failure once looked like six.
        env.cleanup().await;
        outcome
    }

    /// Starts the shim once, to tell "not installed" from "does not conform".
    async fn preflight(&self) -> Check {
        use containerd_process_manager::{ErrorKind, StartRequest};

        let env = Env::new(self.config.clone(), "preflight", None);
        let manager = env.manager();
        // A real spec, because a shim's `start` reads config.json to decide
        // grouping, and one that is missing fails for a reason that has
        // nothing to do with whether the binary is installed.
        let request = StartRequest::new(env.id(), self.config.runtime.as_str())
            .config(env.spec(&[rootfs::HELPER_PATH, "0"])?)
            .options(env::runc_options());

        match manager.start(request).await {
            Ok(_) => {
                let _ = manager.remove(env.id()).await;
                Ok(())
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                Err(format!("{} is not installed: {e}", self.config.runtime))
            }
            // Anything else is the shim answering badly, which the scenarios
            // exist to describe. Let them run and say so precisely.
            Err(_) => Ok(()),
        }
    }

    fn container_prerequisites(&self) -> Check {
        if env::which("runc").is_none() {
            return Err("runc is not on PATH".to_string());
        }
        self.rootfs_for_run().map(|_| ())
    }

    fn rootfs_for_run(&self) -> Result<Rootfs, String> {
        match &self.config.rootfs {
            Some(path) if path.is_dir() => Ok(Rootfs::at(path)),
            Some(path) => Err(format!("{} is not a directory", path.display())),
            None => Rootfs::build(),
        }
    }
}

/// Fails the scenario with `msg` unless `cond`.
pub(crate) fn ensure(cond: bool, msg: impl Into<String>) -> Check {
    if cond {
        Ok(())
    } else {
        Err(msg.into())
    }
}
