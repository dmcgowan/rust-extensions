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

//! The suite, run against whatever shim is installed.
//!
//! This is the same code the `containerd-shim-test` binary runs, which is the
//! point: the conformance tool and the process manager's integration test are
//! one thing, so neither can quietly stop covering what the other does.
//!
//! Skipped, not failed, on a host with no shim. `runc` and
//! `containerd-shim-runc-v2` are not build dependencies of this repository.

#![cfg(target_os = "linux")]

use containerd_shim_test::Suite;

/// The Go reference implementation.
#[tokio::test(flavor = "multi_thread")]
async fn go_runc_v2_conforms() {
    assert_conformant("io.containerd.runc.v2").await;
}

/// The shim in this repository, which is the reason the suite exists: two
/// implementations that must agree.
#[tokio::test(flavor = "multi_thread")]
async fn rust_runc_v2_conforms() {
    assert_conformant("io.containerd.runc.v2-rs").await;
}

async fn assert_conformant(runtime: &str) {
    let report = Suite::new(runtime).run().await;
    println!("{report}");

    if !report.ran() {
        eprintln!("skipping {runtime}: nothing could run on this host");
        return;
    }
    assert!(
        report.conformant(),
        "{runtime} is not conformant:\n{}",
        report
            .failures()
            .map(|r| format!("  {}\n    {:?}", r.name, r.outcome))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// Every scenario is uniquely and stably named.
///
/// Names are how a result is referred to outside this repository, so a
/// duplicate would make one of them unreportable.
#[test]
fn scenario_names_are_unique_and_grouped() {
    let scenarios = Suite::scenarios();
    assert!(!scenarios.is_empty());

    let mut names: Vec<&str> = scenarios.iter().map(|s| s.name).collect();
    names.sort_unstable();
    let count = names.len();
    names.dedup();
    assert_eq!(count, names.len(), "duplicate scenario name");

    for scenario in &scenarios {
        assert!(
            scenario.name.contains('/'),
            "{} should be named group/behaviour",
            scenario.name
        );
        assert!(
            !scenario.summary.is_empty(),
            "{} has no summary, so a report cannot explain it",
            scenario.name
        );
    }
}
