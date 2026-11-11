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

use std::sync::{Arc, Weak};

use tonic::{Request, Response, Status};

use crate::{
    api::admin::v1::{self as api, admin_server::Admin},
    daemon::Daemon,
    endpoint::blocking,
    store::{tree, EndpointSpec, Error, HolderId, Node, Policy, Store},
};

/// The Admin service of one endpoint. Every path is relative to it.
pub struct AdminService {
    daemon: Weak<Daemon>,
    caller: HolderId,
}

impl AdminService {
    pub(crate) fn new(daemon: Weak<Daemon>, caller: HolderId) -> Self {
        AdminService { daemon, caller }
    }

    fn daemon(&self) -> Result<Arc<Daemon>, Status> {
        self.daemon
            .upgrade()
            .ok_or_else(|| Status::unavailable("the store is shutting down"))
    }

    /// Resolves `path` below the caller. With `strict`, the path must name
    /// a descendant, not the caller itself.
    fn resolve(&self, store: &Store, path: &str, strict: bool) -> Result<HolderId, Status> {
        let ids = tree::split_path(path)?;
        if strict && ids.is_empty() {
            return Err(Status::invalid_argument(
                "the path must name an endpoint below the caller",
            ));
        }
        Ok(store.with_tree(|tree| tree.resolve(self.caller, &ids))?)
    }

    /// Describes `node` with its path relative to the caller.
    fn endpoint(&self, store: &Store, node: &Node) -> Result<api::Endpoint, Status> {
        let depth = store.with_tree(|tree| tree.get(self.caller).map(|c| c.path.len()))?;
        let holder = store.holder(node.id())?;
        Ok(api::Endpoint {
            path: node.path[depth..].join("/"),
            policy: match node.record.policy {
                Policy::Shared => api::Policy::Shared,
                Policy::Isolated => api::Policy::Isolated,
            }
            .into(),
            admin: node.record.admin,
            address: node.record.address.clone(),
            blobs: holder.blobs_dir().display().to_string(),
            labels: node.record.labels.clone().into_iter().collect(),
            created_at: Some(node.record.created_at.into()),
            limit_bytes: node.record.limit_bytes,
            limit_ingests: node.record.limit_ingests,
        })
    }
}

fn node(store: &Store, id: HolderId) -> Result<Node, Error> {
    store.with_tree(|tree| tree.get(id).cloned())
}

#[tonic::async_trait]
impl Admin for AdminService {
    async fn create_endpoint(
        &self,
        request: Request<api::CreateEndpointRequest>,
    ) -> Result<Response<api::Endpoint>, Status> {
        let req = request.into_inner();
        let daemon = self.daemon()?;
        let store = daemon.store();
        let mut ids = tree::split_path(&req.path)?;
        let Some(name) = ids.pop() else {
            return Err(Status::invalid_argument(
                "the path must name an endpoint below the caller",
            ));
        };
        let parent = store.with_tree(|tree| tree.resolve(self.caller, &ids))?;
        let policy = match api::Policy::try_from(req.policy) {
            Ok(api::Policy::Shared) => Policy::Shared,
            Ok(api::Policy::Isolated) => Policy::Isolated,
            Err(_) => return Err(Status::invalid_argument("unknown policy")),
        };
        let spec = EndpointSpec {
            policy,
            admin: req.admin,
            address: req.address,
            mode: req.mode,
            uid: req.uid,
            gid: req.gid,
            limit_bytes: req.limit_bytes,
            limit_ingests: req
                .limit_ingests
                .unwrap_or(daemon.config().default_limit_ingests),
            labels: req.labels.into_iter().collect(),
        };
        let node = daemon.create(parent, &name, spec).await?;
        Ok(Response::new(self.endpoint(store, &node)?))
    }

    async fn delete_endpoint(
        &self,
        request: Request<api::DeleteEndpointRequest>,
    ) -> Result<Response<api::DeleteEndpointResponse>, Status> {
        let req = request.into_inner();
        let daemon = self.daemon()?;
        let id = self.resolve(daemon.store(), &req.path, true)?;
        let freed_bytes = daemon.delete(id, !req.r#async).await?;
        Ok(Response::new(api::DeleteEndpointResponse { freed_bytes }))
    }

    async fn get_endpoint(
        &self,
        request: Request<api::GetEndpointRequest>,
    ) -> Result<Response<api::Endpoint>, Status> {
        let req = request.into_inner();
        let daemon = self.daemon()?;
        let store = daemon.store();
        let id = self.resolve(store, &req.path, false)?;
        Ok(Response::new(self.endpoint(store, &node(store, id)?)?))
    }

    async fn update_endpoint(
        &self,
        request: Request<api::UpdateEndpointRequest>,
    ) -> Result<Response<api::Endpoint>, Status> {
        let req = request.into_inner();
        let daemon = self.daemon()?;
        let store = daemon.store().clone();
        // An endpoint's own limits are set by whoever manages its parent.
        let id = self.resolve(&store, &req.path, true)?;
        let node = {
            let store = store.clone();
            blocking(move || store.set_limits(id, req.limit_bytes, req.limit_ingests)).await?
        };
        Ok(Response::new(self.endpoint(&store, &node)?))
    }

    async fn list_endpoints(
        &self,
        request: Request<api::ListEndpointsRequest>,
    ) -> Result<Response<api::ListEndpointsResponse>, Status> {
        let req = request.into_inner();
        let daemon = self.daemon()?;
        let store = daemon.store();
        let id = self.resolve(store, &req.path, false)?;
        let nodes: Vec<Node> = store.with_tree(|tree| {
            tree.descendants(id)
                .into_iter()
                .filter_map(|d| tree.get(d).ok().cloned())
                .collect()
        });
        let endpoints = nodes
            .iter()
            .map(|n| self.endpoint(store, n))
            .collect::<Result<_, _>>()?;
        Ok(Response::new(api::ListEndpointsResponse { endpoints }))
    }

    async fn usage(
        &self,
        request: Request<api::UsageRequest>,
    ) -> Result<Response<api::UsageResponse>, Status> {
        let req = request.into_inner();
        let daemon = self.daemon()?;
        let store = daemon.store().clone();
        let id = self.resolve(&store, &req.path, false)?;
        let response = blocking(move || {
            let mut ids = vec![id];
            if req.subtree {
                ids.extend(store.with_tree(|tree| tree.descendants(id)));
            }
            let mut resp = api::UsageResponse::default();
            for id in ids {
                let held = store.usage(id)?;
                resp.blobs += held.blobs;
                resp.held_bytes += held.bytes;
                resp.exclusive_bytes += held.exclusive;
                let holder = store.holder(id)?;
                resp.ingest_bytes += store
                    .statuses(&holder)?
                    .iter()
                    .map(|s| s.offset)
                    .sum::<u64>();
            }
            resp.shared_bytes = resp.held_bytes - resp.exclusive_bytes;
            let subtree = store.subtree_usage(id)?;
            resp.limit_bytes = subtree.limit_bytes;
            resp.subtree_used_bytes = subtree.bytes;
            resp.available_bytes = subtree.available_bytes;
            resp.limit_ingests = subtree.limit_ingests;
            resp.subtree_ingests = subtree.ingests;
            Ok(resp)
        })
        .await?;
        Ok(Response::new(response))
    }
}
