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

//! The store as a containerd content plugin in a shared library: endpoints
//! served over TTRPC on connections the host process hands in, through the
//! ABI of [`crate::plugin`].

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use serde::Deserialize;

use crate::{
    admin::Host,
    endpoint::{blocking, Endpoint},
    plugin::{Connections, Context, Plugin, Served},
    store::{Config, EndpointSpec, Error, GcConfig, HolderId, Node, Policy, Result, Store, ROOT},
    ttrpc,
};

/// The configuration of the content plugin. Every field but `root` is
/// optional.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LibraryConfig {
    /// The store's directory.
    pub root: String,
    /// The plugin's runtime directory, which the store does not use.
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub root_policy: Option<Policy>,
    #[serde(default)]
    pub root_limit_bytes: Option<u64>,
    #[serde(default)]
    pub min_free_bytes: u64,
    #[serde(default = "default_limit_ingests")]
    pub default_limit_ingests: u64,
    #[serde(default = "default_max_depth")]
    pub max_depth: usize,
    #[serde(default)]
    pub drain_debounce_ms: Option<u64>,
    #[serde(default)]
    pub drain_max_delay_ms: Option<u64>,
    #[serde(default)]
    pub drain_workers: Option<usize>,
    #[serde(default)]
    pub ingest_expiry_secs: Option<u64>,
    /// Threads of the plugin's runtime, 0 for one per CPU.
    #[serde(default)]
    pub worker_threads: usize,
}

fn default_limit_ingests() -> u64 {
    256
}

fn default_max_depth() -> usize {
    8
}

/// The content plugin: a store whose endpoints are served on connections.
/// A connection's target is the path of the endpoint it serves, relative to
/// the root endpoint; "" is the root endpoint.
pub struct ContentPlugin {
    library: Arc<Library>,
}

/// The host of the store's endpoints, for the Admin API.
struct Library {
    store: Store,
    connections: Connections,
    default_limit_ingests: u64,
}

impl Plugin for ContentPlugin {
    type Config = LibraryConfig;

    const TYPE: &'static str = "io.containerd.content.v1";

    fn worker_threads(config: &LibraryConfig) -> usize {
        config.worker_threads
    }

    fn init(config: LibraryConfig, context: Context) -> std::result::Result<Self, tonic::Status> {
        let mut store_config = Config::new(&config.root);
        if let Some(policy) = config.root_policy {
            store_config.root_policy = policy;
        }
        store_config.max_depth = config.max_depth;
        store_config.min_free_bytes = config.min_free_bytes;
        let defaults = GcConfig::default();
        store_config.gc = GcConfig {
            debounce: config
                .drain_debounce_ms
                .map_or(defaults.debounce, Duration::from_millis),
            max_delay: config
                .drain_max_delay_ms
                .map_or(defaults.max_delay, Duration::from_millis),
            workers: config.drain_workers.unwrap_or(defaults.workers),
            ingest_expiry: config
                .ingest_expiry_secs
                .map_or(defaults.ingest_expiry, Duration::from_secs),
        };
        let store = Store::open(store_config)?;
        if let Some(limit) = config.root_limit_bytes {
            store.set_limits(ROOT, Some(limit), None)?;
        }
        Ok(ContentPlugin {
            library: Arc::new(Library {
                store,
                connections: context.connections,
                default_limit_ingests: config.default_limit_ingests,
            }),
        })
    }

    /// `blobs`: the root endpoint's blobs directory, for containerd to read
    /// committed content from.
    fn exports(&self) -> BTreeMap<String, String> {
        let blobs = self.library.store.root().blobs_dir();
        BTreeMap::from([("blobs".into(), blobs.display().to_string())])
    }

    /// The content services of the endpoint at `target`, and the Admin API
    /// limited to its subtree when the endpoint was created with it.
    fn services(&self, target: &str) -> std::result::Result<Served, tonic::Status> {
        let store = &self.library.store;
        let ids = crate::store::tree::split_path(target)?;
        let node = store.with_tree(|tree| {
            tree.resolve(ROOT, &ids)
                .and_then(|id| tree.get(id).cloned())
        })?;
        let id = node.id();
        let mut services =
            ttrpc::services(Arc::new(Endpoint::new(store.clone(), store.holder(id)?)));
        if node.record.admin {
            services.extend(ttrpc::admin_services(Arc::downgrade(&self.library), id));
        }
        Ok(Served {
            services,
            group: id,
        })
    }

    /// Drops the store, which drains pending removals and closes its index
    /// cleanly.
    fn close(self) -> std::result::Result<(), tonic::Status> {
        if Arc::strong_count(&self.library) > 1 {
            return Err(tonic::Status::internal(
                "the store is still in use, and is left open",
            ));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl Host for Library {
    fn store(&self) -> &Store {
        &self.store
    }

    fn default_limit_ingests(&self) -> u64 {
        self.default_limit_ingests
    }

    async fn create(&self, parent: HolderId, id: &str, spec: EndpointSpec) -> Result<Node> {
        let (store, id) = (self.store.clone(), id.to_string());
        blocking(move || store.create_endpoint(parent, &id, spec)).await
    }

    /// Stops the connections serving the endpoint and its subtree, then
    /// tears them down.
    async fn delete(&self, id: HolderId, wait: bool) -> Result<u64> {
        let ids = self.store.with_tree(|tree| {
            tree.get(id)?;
            let mut ids = tree.descendants(id);
            ids.push(id);
            Ok::<_, Error>(ids)
        })?;
        self.connections.stop(&ids).await;
        let store = self.store.clone();
        blocking(move || {
            let freed = store.remove_endpoint(id)?;
            if wait {
                store.cleanup()?;
            }
            Ok(freed)
        })
        .await
    }
}
