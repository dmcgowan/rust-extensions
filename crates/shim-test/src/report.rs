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

//! What a run produced.

use std::fmt;

/// What one scenario did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The shim behaved as the scenario requires.
    Passed,
    /// The shim did something else. Carries what was expected and what
    /// happened, because "assertion failed" is useless in a conformance
    /// report someone else has to act on.
    Failed(String),
    /// Not run, and carries why.
    ///
    /// A skip is not a pass. It is reported separately and counted
    /// separately, so a suite that silently skipped everything cannot be
    /// mistaken for a suite that passed.
    Skipped(String),
}

impl Outcome {
    /// Whether this counts against the shim.
    pub fn is_failure(&self) -> bool {
        matches!(self, Outcome::Failed(_))
    }
}

/// One scenario and what it produced.
#[derive(Clone, Debug)]
pub struct Record {
    pub name: &'static str,
    pub summary: &'static str,
    pub outcome: Outcome,
    pub took: std::time::Duration,
}

impl fmt::Display for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ms = self.took.as_millis();
        match &self.outcome {
            Outcome::Passed => write!(f, "ok       {} ({ms}ms)", self.name),
            Outcome::Skipped(why) => write!(f, "skipped  {} -- {why}", self.name),
            Outcome::Failed(why) => {
                write!(f, "FAILED   {} ({ms}ms)\n           {why}", self.name)
            }
        }
    }
}

/// Everything a run produced.
#[derive(Clone, Debug, Default)]
pub struct Report {
    pub runtime: String,
    pub records: Vec<Record>,
}

impl Report {
    pub fn passed(&self) -> usize {
        self.count(|o| matches!(o, Outcome::Passed))
    }

    pub fn failed(&self) -> usize {
        self.count(Outcome::is_failure)
    }

    pub fn skipped(&self) -> usize {
        self.count(|o| matches!(o, Outcome::Skipped(_)))
    }

    fn count(&self, f: impl Fn(&Outcome) -> bool) -> usize {
        self.records.iter().filter(|r| f(&r.outcome)).count()
    }

    /// Whether the shim conformed.
    ///
    /// Skips do not fail a run. A host without `runc` cannot answer the
    /// container questions, and reporting that as non-conformance would be a
    /// lie about the shim.
    pub fn conformant(&self) -> bool {
        self.failed() == 0
    }

    /// Whether anything actually ran.
    ///
    /// Worth asking separately: a run where every scenario skipped is
    /// vacuously conformant, and a caller gating on [`Report::conformant`]
    /// alone would read that as a pass.
    pub fn ran(&self) -> bool {
        self.passed() > 0
    }

    /// The failures, for a caller that wants to act on them rather than print
    /// them.
    pub fn failures(&self) -> impl Iterator<Item = &Record> {
        self.records.iter().filter(|r| r.outcome.is_failure())
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "conformance: {}", self.runtime)?;
        writeln!(f)?;
        for record in &self.records {
            writeln!(f, "{record}")?;
        }
        writeln!(f)?;
        write!(
            f,
            "{}: {} passed, {} failed, {} skipped",
            match (self.conformant(), self.ran()) {
                (false, _) => "NOT CONFORMANT",
                (true, false) => "nothing ran",
                (true, true) => "conformant",
            },
            self.passed(),
            self.failed(),
            self.skipped()
        )
    }
}
