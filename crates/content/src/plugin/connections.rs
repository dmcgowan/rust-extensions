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

//! The connections a plugin serves.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{sync::oneshot, task::JoinHandle};

/// How long stopping connections waits for them to end.
pub(crate) const STOP_TIMEOUT: Duration = Duration::from_secs(5);

/// A connection being served.
pub(crate) struct Serving {
    pub(crate) stop: oneshot::Sender<()>,
    pub(crate) task: JoinHandle<()>,
}

/// The connections of a plugin, by group.
#[derive(Clone, Default)]
pub struct Connections {
    groups: Arc<Mutex<HashMap<u64, Vec<Serving>>>>,
}

impl Connections {
    pub(crate) fn add(&self, group: u64, serving: Serving) {
        let mut groups = self.groups.lock().unwrap();
        let connections = groups.entry(group).or_default();
        // Forget connections which ended.
        connections.retain(|s| !s.task.is_finished());
        connections.push(serving);
    }

    /// Stops the connections of `groups` and waits for them to end, for up
    /// to 5 seconds. Returns whether they all ended.
    pub async fn stop(&self, groups: &[u64]) -> bool {
        let serving: Vec<Serving> = {
            let mut all = self.groups.lock().unwrap();
            groups
                .iter()
                .flat_map(|g| all.remove(g).unwrap_or_default())
                .collect()
        };
        stop(serving).await
    }

    /// Stops every connection, as [`Connections::stop`] does.
    pub(crate) async fn stop_all(&self) -> bool {
        let serving: Vec<Serving> = self
            .groups
            .lock()
            .unwrap()
            .drain()
            .flat_map(|(_, s)| s)
            .collect();
        stop(serving).await
    }
}

async fn stop(serving: Vec<Serving>) -> bool {
    let mut tasks = Vec::new();
    for s in serving {
        let _ = s.stop.send(());
        tasks.push(s.task);
    }
    let all = futures::future::join_all(tasks);
    if tokio::time::timeout(STOP_TIMEOUT, all).await.is_err() {
        log::warn!("connections did not stop in time");
        return false;
    }
    true
}
