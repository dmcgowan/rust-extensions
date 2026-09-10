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

//! What a shim is required to do.
//!
//! Names are `group/behaviour` and are stable: a result is quoted by name in
//! a bug report, so renaming one silently invalidates whatever referred to
//! it.

mod bootstrap;
mod lifecycle;

use crate::{Needs, Scenario};

macro_rules! scenarios {
    ($($needs:ident $name:literal $summary:literal => $f:path,)*) => {
        /// Every scenario, in run order.
        pub(crate) fn all() -> Vec<Scenario> {
            vec![$(
                Scenario {
                    name: $name,
                    summary: $summary,
                    needs: Needs::$needs,
                    run: |env| Box::pin($f(env)),
                },
            )*]
        }
    };
}

scenarios! {
    Shim "bootstrap/reports-an-address"
        "the bootstrap reply names somewhere to connect"
        => bootstrap::reports_an_address,
    Shim "bootstrap/reports-a-protocol"
        "and says what is spoken there"
        => bootstrap::reports_a_protocol,
    Shim "bootstrap/serves-the-task-api"
        "a shim that hosts containers answers the task service"
        => bootstrap::serves_the_task_api,
    Shim "bootstrap/reports-a-live-pid"
        "liveness can be established"
        => bootstrap::reports_a_live_pid,
    Shim "bootstrap/is-found-again-by-id"
        "a started shim is retrievable and listed"
        => bootstrap::is_found_again_by_id,
    Shim "bootstrap/survives-a-manager-restart"
        "a caller that never spawned it can reattach"
        => bootstrap::survives_a_manager_restart,
    Shim "bootstrap/shuts-down-when-idle"
        "an idle shim exits when asked"
        => bootstrap::shuts_down_when_idle,
    Shim "bootstrap/remove-cleans-up"
        "removing a shim leaves no directory behind"
        => bootstrap::remove_cleans_up_the_directory,
    Container "lifecycle/runs-to-completion"
        "a container runs and finishes"
        => lifecycle::runs_to_completion,
    Container "lifecycle/reports-the-exit-status"
        "a non-zero exit is reported faithfully"
        => lifecycle::reports_the_exit_status,
    Container "lifecycle/separates-stdout-from-stderr"
        "output arrives on the stream it was written to"
        => lifecycle::separates_stdout_from_stderr,
    Container "lifecycle/reports-state"
        "created, running and stopped are distinguishable"
        => lifecycle::reports_state_across_the_lifecycle,
    Container "lifecycle/kill-stops-a-running-task"
        "a signal reaches the container and the death is reported"
        => lifecycle::kill_stops_a_running_task,
    Container "lifecycle/delete-reports-the-status"
        "delete agrees with wait and releases the task"
        => lifecycle::delete_reports_the_status,
    Container "lifecycle/unknown-task-is-not-found"
        "a task nobody created reports NotFound"
        => lifecycle::unknown_task_is_not_found,
}
