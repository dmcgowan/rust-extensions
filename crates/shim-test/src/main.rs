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

//! Runs the conformance suite against a shim.

use std::{process::ExitCode, time::Duration};

use containerd_shim_test::Suite;

const USAGE: &str = "\
usage: containerd-shim-test [options] [runtime]

  runtime            a runtime name such as io.containerd.runc.v2, an absolute
                     path, or a plain binary name. Defaults to
                     io.containerd.runc.v2.

options:
  --rootfs <dir>     run containers from this directory instead of building a
                     rootfs with a C compiler
  --filter <text>    only run scenarios whose name contains <text>
  --timeout <secs>   fail a scenario that takes longer than this (default 60)
  --list             print the scenarios and exit
  -h, --help         this
";

fn main() -> ExitCode {
    let mut runtime = None;
    let mut rootfs = None;
    let mut filter = None;
    let mut timeout = Duration::from_secs(60);

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let mut value = |name: &str| args.next().ok_or_else(|| format!("{name} needs a value"));
        let parsed = match arg.as_str() {
            "-h" | "--help" => {
                print!("{USAGE}");
                return ExitCode::SUCCESS;
            }
            "--list" => {
                for scenario in Suite::scenarios() {
                    println!("{:<44} {}", scenario.name, scenario.summary);
                }
                return ExitCode::SUCCESS;
            }
            "--rootfs" => value("--rootfs").map(|v| rootfs = Some(v)),
            "--filter" => value("--filter").map(|v| filter = Some(v)),
            "--timeout" => value("--timeout").and_then(|v| {
                v.parse()
                    .map(|s| timeout = Duration::from_secs(s))
                    .map_err(|e| format!("--timeout: {e}"))
            }),
            other if other.starts_with('-') => Err(format!("unknown option {other}")),
            other => {
                runtime = Some(other.to_string());
                Ok(())
            }
        };
        if let Err(e) = parsed {
            eprintln!("{e}\n\n{USAGE}");
            return ExitCode::FAILURE;
        }
    }

    let mut suite =
        Suite::new(runtime.unwrap_or_else(|| "io.containerd.runc.v2".to_string())).timeout(timeout);
    if let Some(rootfs) = rootfs {
        suite = suite.rootfs(rootfs);
    }
    if let Some(filter) = filter {
        suite = suite.filter(filter);
    }

    let runtime = match tokio::runtime::Runtime::new() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("could not start a runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let report = runtime.block_on(suite.run());
    println!("{report}");

    if report.conformant() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
