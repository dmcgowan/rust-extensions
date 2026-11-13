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

//! The standalone daemon: serves every endpoint of a store on its own
//! socket.
//!
//! A process which loads the store as a library does not run it:
//! [`crate::library`] serves endpoints on connections the process hands in.

use std::{
    collections::HashMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
    time::Duration,
};

use tokio::{net::UnixListener, sync::oneshot, task::JoinHandle};
use tokio_stream::wrappers::UnixListenerStream;

use crate::{
    admin::{AdminService, Host},
    api::admin::v1::admin_server::AdminServer,
    endpoint::{blocking, Endpoint},
    server,
    store::{EndpointSpec, Error, HolderId, Node, Result, Store, ROOT},
    Digest,
};

/// How the daemon serves endpoints.
#[derive(Debug, Clone)]
pub struct DaemonConfig {
    /// The root endpoint's socket.
    pub root_address: PathBuf,
    /// Where sockets go when an endpoint is created without an address.
    pub run_dir: PathBuf,
    /// Socket mode when an endpoint is created without one.
    pub default_mode: u32,
    /// Ingest limit of endpoints created without one.
    pub default_limit_ingests: u64,
    /// How long a stopping endpoint waits for its streams to finish.
    pub drain_timeout: Duration,
}

impl DaemonConfig {
    pub fn new(root_address: impl Into<PathBuf>) -> Self {
        DaemonConfig {
            root_address: root_address.into(),
            run_dir: PathBuf::from("/run/containerd-content"),
            default_mode: 0o660,
            default_limit_ingests: 256,
            drain_timeout: Duration::from_secs(5),
        }
    }
}

struct Serving {
    address: PathBuf,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

/// The servers of every endpoint of a store.
pub struct Daemon {
    /// The daemon itself, for serving endpoints created through the Admin
    /// API.
    this: Weak<Daemon>,
    store: Store,
    config: DaemonConfig,
    servers: tokio::sync::Mutex<HashMap<HolderId, Serving>>,
}

impl Daemon {
    /// Serves the root endpoint, and every other endpoint of the store at
    /// the address it was created with.
    pub async fn start(store: Store, config: DaemonConfig) -> Result<Arc<Daemon>> {
        let daemon = Arc::new_cyclic(|this| Daemon {
            this: this.clone(),
            store,
            config,
            servers: Default::default(),
        });
        let mut ids: Vec<(usize, HolderId)> = daemon
            .store
            .with_tree(|tree| tree.nodes().map(|n| (n.path.len(), n.id())).collect());
        // Parents first, so a failure leaves a consistent subtree.
        ids.sort();
        for (_, id) in ids {
            daemon.serve(id).await?;
        }
        Ok(daemon)
    }

    fn this(&self) -> Result<Arc<Daemon>> {
        self.this
            .upgrade()
            .ok_or_else(|| Error::Unavailable("the store is shutting down".into()))
    }

    pub fn config(&self) -> &DaemonConfig {
        &self.config
    }

    /// The socket of an endpoint.
    fn address(&self, node: &Node) -> PathBuf {
        if node.id() == ROOT {
            self.config.root_address.clone()
        } else {
            PathBuf::from(&node.record.address)
        }
    }

    /// The default socket of a new endpoint: a short name, as socket paths
    /// are limited to 108 bytes.
    fn default_address(&self, path: &str) -> PathBuf {
        let digest = Digest::of(path.as_bytes());
        self.config
            .run_dir
            .join(format!("{}.sock", &digest.hex()[..16]))
    }

    /// Binds and serves the socket of endpoint `id`.
    async fn serve(self: &Arc<Self>, id: HolderId) -> Result<()> {
        let node = self.store.with_tree(|tree| tree.get(id).cloned())?;
        let address = self.address(&node);
        let listener = bind(&address, &node, self.config.default_mode)?;
        let holder = self.store.holder(id)?;
        let endpoint = Arc::new(Endpoint::new(self.store.clone(), holder));
        let admin = node
            .record
            .admin
            .then(|| AdminServer::new(AdminService::new(Arc::downgrade(self), id)));
        let (shutdown, stopped) = oneshot::channel();
        let router = tonic::transport::Server::builder()
            .add_service(server(endpoint))
            .add_optional_service(admin);
        let path = node.path_string();
        let task = tokio::spawn(async move {
            let incoming = UnixListenerStream::new(listener);
            if let Err(e) = router
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = stopped.await;
                })
                .await
            {
                log::error!("endpoint {path:?} stopped serving: {e}");
            }
        });
        log::info!(
            "serving endpoint {:?} on {}",
            node.path_string(),
            address.display()
        );
        self.servers.lock().await.insert(
            id,
            Serving {
                address,
                shutdown,
                task,
            },
        );
        Ok(())
    }

    /// Stops serving endpoint `id` and removes its socket.
    async fn stop(&self, id: HolderId) {
        let Some(serving) = self.servers.lock().await.remove(&id) else {
            return;
        };
        let _ = serving.shutdown.send(());
        let mut task = serving.task;
        if tokio::time::timeout(self.config.drain_timeout, &mut task)
            .await
            .is_err()
        {
            log::warn!(
                "endpoint on {} did not finish in time, cancelling its streams",
                serving.address.display()
            );
            task.abort();
        }
        let _ = std::fs::remove_file(&serving.address);
    }

    /// Stops every endpoint.
    pub async fn shutdown(&self) {
        let ids: Vec<HolderId> = self.servers.lock().await.keys().copied().collect();
        for id in ids {
            self.stop(id).await;
        }
    }
}

#[tonic::async_trait]
impl Host for Daemon {
    fn store(&self) -> &Store {
        &self.store
    }

    fn default_limit_ingests(&self) -> u64 {
        self.config.default_limit_ingests
    }

    /// Creates an endpoint under `parent` and serves it on its socket.
    async fn create(&self, parent: HolderId, id: &str, mut spec: EndpointSpec) -> Result<Node> {
        let path = self.store.with_tree(|tree| {
            let mut path = tree.get(parent)?.path.clone();
            path.push(id.to_string());
            Ok::<_, Error>(path.join("/"))
        })?;
        if spec.address.is_empty() {
            spec.address = self.default_address(&path).display().to_string();
        }
        if spec.mode == 0 {
            spec.mode = self.config.default_mode;
        }
        let (store, name) = (self.store.clone(), id.to_string());
        let node = blocking(move || store.create_endpoint(parent, &name, spec)).await?;
        let this = self.this()?;
        if let Err(e) = this.serve(node.id()).await {
            // An endpoint nobody can reach is removed again.
            let store = self.store.clone();
            let id = node.id();
            let _ = blocking(move || store.remove_endpoint(id)).await;
            return Err(e);
        }
        Ok(node)
    }

    /// Stops the servers of endpoint `id` and its subtree, deepest first,
    /// then tears them down.
    async fn delete(&self, id: HolderId, wait: bool) -> Result<u64> {
        let mut ids = self.store.with_tree(|tree| {
            tree.get(id)?;
            Ok::<_, Error>(tree.descendants(id))
        })?;
        ids.reverse();
        ids.push(id);
        for id in ids {
            self.stop(id).await;
        }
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

/// Binds an endpoint's socket with its mode and owner.
fn bind(address: &Path, node: &Node, default_mode: u32) -> Result<UnixListener> {
    if let Some(dir) = address.parent() {
        std::fs::create_dir_all(dir).map_err(|e| Error::io(dir, e))?;
    }
    // A socket left by a previous run.
    let _ = std::fs::remove_file(address);
    let listener = UnixListener::bind(address).map_err(|e| Error::io(address, e))?;
    let mode = if node.record.mode == 0 {
        default_mode
    } else {
        node.record.mode
    };
    std::fs::set_permissions(address, std::fs::Permissions::from_mode(mode))
        .map_err(|e| Error::io(address, e))?;
    if node.record.uid != 0 || node.record.gid != 0 {
        std::os::unix::fs::chown(address, Some(node.record.uid), Some(node.record.gid))
            .map_err(|e| Error::io(address, e))?;
    }
    Ok(listener)
}
