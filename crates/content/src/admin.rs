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

//! The Admin service, served on an endpoint and limited to its subtree.
//!
//! [`Admin`] implements the service on top of a [`Host`], which serves the
//! endpoints: the daemon on sockets, or the library on connections it is
//! handed. The GRPC and TTRPC services translate to and from it.

use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
    time::SystemTime,
};

use tonic::{Request, Response, Status};

use crate::{
    api::admin::v1 as api,
    endpoint::blocking,
    store::{tree, EndpointSpec, Error, HolderId, Node, Policy, Result, Store},
};

/// Serves the endpoints of a store.
#[tonic::async_trait]
pub trait Host: Send + Sync + 'static {
    fn store(&self) -> &Store;

    /// Ingest limit of endpoints created without one.
    fn default_limit_ingests(&self) -> u64;

    /// Creates an endpoint under `parent` and makes it reachable.
    async fn create(&self, parent: HolderId, id: &str, spec: EndpointSpec) -> Result<Node>;

    /// Stops serving endpoint `id` and its subtree, and tears them down.
    /// Unless `wait` is false, returns once the space is released. Returns
    /// the bytes released.
    async fn delete(&self, id: HolderId, wait: bool) -> Result<u64>;
}

/// What creating an endpoint asks for.
#[derive(Debug, Clone, Default)]
pub struct CreateRequest {
    pub path: String,
    pub policy: Policy,
    pub admin: bool,
    pub address: String,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub labels: BTreeMap<String, String>,
    pub limit_bytes: u64,
    /// None for the host's default.
    pub limit_ingests: Option<u64>,
}

/// An endpoint, as the Admin API describes it.
#[derive(Debug, Clone)]
pub struct EndpointInfo {
    /// Relative to the caller.
    pub path: String,
    pub policy: Policy,
    pub admin: bool,
    pub address: String,
    /// The endpoint's blobs directory, for `exports.blobs`.
    pub blobs: String,
    pub labels: BTreeMap<String, String>,
    pub created_at: SystemTime,
    pub limit_bytes: u64,
    pub limit_ingests: u64,
}

/// An endpoint's usage, as the Admin API reports it.
#[derive(Debug, Clone, Default)]
pub struct UsageInfo {
    pub blobs: u64,
    pub held_bytes: u64,
    pub exclusive_bytes: u64,
    pub shared_bytes: u64,
    pub ingest_bytes: u64,
    pub limit_bytes: u64,
    pub subtree_used_bytes: u64,
    pub available_bytes: u64,
    pub limit_ingests: u64,
    pub subtree_ingests: u64,
}

/// The Admin service of one endpoint. Every path is relative to it.
pub struct Admin<H: Host> {
    host: Weak<H>,
    caller: HolderId,
}

impl<H: Host> Clone for Admin<H> {
    fn clone(&self) -> Self {
        Admin {
            host: self.host.clone(),
            caller: self.caller,
        }
    }
}

impl<H: Host> Admin<H> {
    pub fn new(host: Weak<H>, caller: HolderId) -> Self {
        Admin { host, caller }
    }

    fn host(&self) -> Result<Arc<H>> {
        self.host
            .upgrade()
            .ok_or_else(|| Error::Unavailable("the store is shutting down".into()))
    }

    /// Resolves `path` below the caller. With `strict`, the path must name
    /// a descendant, not the caller itself.
    fn resolve(&self, store: &Store, path: &str, strict: bool) -> Result<HolderId> {
        let ids = tree::split_path(path)?;
        if strict && ids.is_empty() {
            return Err(Error::InvalidArgument(
                "the path must name an endpoint below the caller".into(),
            ));
        }
        store.with_tree(|tree| tree.resolve(self.caller, &ids))
    }

    /// Describes `node` with its path relative to the caller.
    fn describe(&self, store: &Store, node: &Node) -> Result<EndpointInfo> {
        let depth = store.with_tree(|tree| tree.get(self.caller).map(|c| c.path.len()))?;
        let holder = store.holder(node.id())?;
        Ok(EndpointInfo {
            path: node.path[depth..].join("/"),
            policy: node.record.policy,
            admin: node.record.admin,
            address: node.record.address.clone(),
            blobs: holder.blobs_dir().display().to_string(),
            labels: node.record.labels.clone(),
            created_at: node.record.created_at,
            limit_bytes: node.record.limit_bytes,
            limit_ingests: node.record.limit_ingests,
        })
    }

    pub async fn create(&self, req: CreateRequest) -> Result<EndpointInfo> {
        let host = self.host()?;
        let store = host.store();
        let mut ids = tree::split_path(&req.path)?;
        let Some(name) = ids.pop() else {
            return Err(Error::InvalidArgument(
                "the path must name an endpoint below the caller".into(),
            ));
        };
        let parent = store.with_tree(|tree| tree.resolve(self.caller, &ids))?;
        let spec = EndpointSpec {
            policy: req.policy,
            admin: req.admin,
            address: req.address,
            mode: req.mode,
            uid: req.uid,
            gid: req.gid,
            limit_bytes: req.limit_bytes,
            limit_ingests: req.limit_ingests.unwrap_or(host.default_limit_ingests()),
            labels: req.labels,
        };
        let node = host.create(parent, &name, spec).await?;
        self.describe(store, &node)
    }

    pub async fn delete(&self, path: &str, wait: bool) -> Result<u64> {
        let host = self.host()?;
        let id = self.resolve(host.store(), path, true)?;
        host.delete(id, wait).await
    }

    pub async fn get(&self, path: &str) -> Result<EndpointInfo> {
        let host = self.host()?;
        let store = host.store();
        let id = self.resolve(store, path, false)?;
        let node = store.with_tree(|tree| tree.get(id).cloned())?;
        self.describe(store, &node)
    }

    /// Changes the limits of a strict descendant: an endpoint's own limits
    /// are set by whoever manages its parent.
    pub async fn update(
        &self,
        path: &str,
        limit_bytes: Option<u64>,
        limit_ingests: Option<u64>,
    ) -> Result<EndpointInfo> {
        let host = self.host()?;
        let store = host.store().clone();
        let id = self.resolve(&store, path, true)?;
        let node = {
            let store = store.clone();
            blocking(move || store.set_limits(id, limit_bytes, limit_ingests)).await?
        };
        self.describe(&store, &node)
    }

    /// Lists the strict descendants of `path`.
    pub async fn list(&self, path: &str) -> Result<Vec<EndpointInfo>> {
        let host = self.host()?;
        let store = host.store();
        let id = self.resolve(store, path, false)?;
        let nodes: Vec<Node> = store.with_tree(|tree| {
            tree.descendants(id)
                .into_iter()
                .filter_map(|d| tree.get(d).ok().cloned())
                .collect()
        });
        nodes.iter().map(|n| self.describe(store, n)).collect()
    }

    /// Reports what the endpoint at `path` uses, or with `subtree` what it
    /// and its subtree use.
    pub async fn usage(&self, path: &str, subtree: bool) -> Result<UsageInfo> {
        let host = self.host()?;
        let store = host.store().clone();
        let id = self.resolve(&store, path, false)?;
        blocking(move || {
            let mut ids = vec![id];
            if subtree {
                ids.extend(store.with_tree(|tree| tree.descendants(id)));
            }
            let mut usage = UsageInfo::default();
            for id in ids {
                let held = store.usage(id)?;
                usage.blobs += held.blobs;
                usage.held_bytes += held.bytes;
                usage.exclusive_bytes += held.exclusive;
                let holder = store.holder(id)?;
                usage.ingest_bytes += store
                    .statuses(&holder)?
                    .iter()
                    .map(|s| s.offset)
                    .sum::<u64>();
            }
            usage.shared_bytes = usage.held_bytes - usage.exclusive_bytes;
            let accounting = store.subtree_usage(id)?;
            usage.limit_bytes = accounting.limit_bytes;
            usage.subtree_used_bytes = accounting.bytes;
            usage.available_bytes = accounting.available_bytes;
            usage.limit_ingests = accounting.limit_ingests;
            usage.subtree_ingests = accounting.ingests;
            Ok(usage)
        })
        .await
    }
}

/// The Admin service over GRPC.
pub struct AdminService<H: Host> {
    admin: Admin<H>,
}

impl<H: Host> AdminService<H> {
    pub fn new(host: Weak<H>, caller: HolderId) -> Self {
        AdminService {
            admin: Admin::new(host, caller),
        }
    }
}

fn policy_from(policy: i32) -> Result<Policy> {
    match api::Policy::try_from(policy) {
        Ok(api::Policy::Shared) => Ok(Policy::Shared),
        Ok(api::Policy::Isolated) => Ok(Policy::Isolated),
        Err(_) => Err(Error::InvalidArgument("unknown policy".into())),
    }
}

impl From<EndpointInfo> for api::Endpoint {
    fn from(e: EndpointInfo) -> Self {
        api::Endpoint {
            path: e.path,
            policy: match e.policy {
                Policy::Shared => api::Policy::Shared,
                Policy::Isolated => api::Policy::Isolated,
            }
            .into(),
            admin: e.admin,
            address: e.address,
            blobs: e.blobs,
            labels: e.labels.into_iter().collect(),
            created_at: Some(e.created_at.into()),
            limit_bytes: e.limit_bytes,
            limit_ingests: e.limit_ingests,
        }
    }
}

impl From<UsageInfo> for api::UsageResponse {
    fn from(u: UsageInfo) -> Self {
        api::UsageResponse {
            blobs: u.blobs,
            held_bytes: u.held_bytes,
            exclusive_bytes: u.exclusive_bytes,
            shared_bytes: u.shared_bytes,
            ingest_bytes: u.ingest_bytes,
            pending_close_bytes: 0,
            limit_bytes: u.limit_bytes,
            subtree_used_bytes: u.subtree_used_bytes,
            available_bytes: u.available_bytes,
            limit_ingests: u.limit_ingests,
            subtree_ingests: u.subtree_ingests,
        }
    }
}

#[tonic::async_trait]
impl<H: Host> api::admin_server::Admin for AdminService<H> {
    async fn create_endpoint(
        &self,
        request: Request<api::CreateEndpointRequest>,
    ) -> std::result::Result<Response<api::Endpoint>, Status> {
        let req = request.into_inner();
        let created = self
            .admin
            .create(CreateRequest {
                path: req.path,
                policy: policy_from(req.policy)?,
                admin: req.admin,
                address: req.address,
                mode: req.mode,
                uid: req.uid,
                gid: req.gid,
                labels: req.labels.into_iter().collect(),
                limit_bytes: req.limit_bytes,
                limit_ingests: req.limit_ingests,
            })
            .await?;
        Ok(Response::new(created.into()))
    }

    async fn delete_endpoint(
        &self,
        request: Request<api::DeleteEndpointRequest>,
    ) -> std::result::Result<Response<api::DeleteEndpointResponse>, Status> {
        let req = request.into_inner();
        let freed_bytes = self.admin.delete(&req.path, !req.r#async).await?;
        Ok(Response::new(api::DeleteEndpointResponse { freed_bytes }))
    }

    async fn get_endpoint(
        &self,
        request: Request<api::GetEndpointRequest>,
    ) -> std::result::Result<Response<api::Endpoint>, Status> {
        let req = request.into_inner();
        Ok(Response::new(self.admin.get(&req.path).await?.into()))
    }

    async fn update_endpoint(
        &self,
        request: Request<api::UpdateEndpointRequest>,
    ) -> std::result::Result<Response<api::Endpoint>, Status> {
        let req = request.into_inner();
        let updated = self
            .admin
            .update(&req.path, req.limit_bytes, req.limit_ingests)
            .await?;
        Ok(Response::new(updated.into()))
    }

    async fn list_endpoints(
        &self,
        request: Request<api::ListEndpointsRequest>,
    ) -> std::result::Result<Response<api::ListEndpointsResponse>, Status> {
        let req = request.into_inner();
        let endpoints = self
            .admin
            .list(&req.path)
            .await?
            .into_iter()
            .map(Into::into)
            .collect();
        Ok(Response::new(api::ListEndpointsResponse { endpoints }))
    }

    async fn usage(
        &self,
        request: Request<api::UsageRequest>,
    ) -> std::result::Result<Response<api::UsageResponse>, Status> {
        let req = request.into_inner();
        Ok(Response::new(
            self.admin.usage(&req.path, req.subtree).await?.into(),
        ))
    }
}
