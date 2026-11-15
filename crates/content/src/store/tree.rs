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

//! The endpoint tree.
//!
//! Each endpoint is a directory holding `endpoint.json`, its view and its
//! ingests. Children live under `endpoints/<id>/`. An endpoint exists if and
//! only if its `endpoint.json` exists.

use std::{
    collections::{BTreeMap, HashMap},
    fs, io,
    path::{Path, PathBuf},
    time::SystemTime,
};

use serde::{Deserialize, Serialize};

use super::{
    error::{Error, IoContext, Result},
    fsutil, HolderId, ROOT,
};

/// Whether `Info` takes content from the endpoint's scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Policy {
    /// `Info` for content the endpoint does not hold links it from the
    /// parent or the subtree when one of them holds it.
    #[default]
    Shared,
    /// Only content the endpoint holds is visible. Content is uploaded in
    /// full, and stored once when it already exists.
    Isolated,
}

/// The persisted record of an endpoint, `endpoint.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointRecord {
    pub holder_id: HolderId,
    #[serde(default)]
    pub policy: Policy,
    /// Serve the Admin API, limited to the endpoint's subtree.
    #[serde(default)]
    pub admin: bool,
    /// The socket path. Empty for an endpoint without a socket of its own.
    #[serde(default)]
    pub address: String,
    #[serde(default)]
    pub mode: u32,
    #[serde(default)]
    pub uid: u32,
    #[serde(default)]
    pub gid: u32,
    /// Size limit of the subtree in bytes, 0 for none.
    #[serde(default)]
    pub limit_bytes: u64,
    /// Limit on open ingests in the subtree, 0 for none.
    #[serde(default)]
    pub limit_ingests: u64,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(with = "time_nanos")]
    pub created_at: SystemTime,
}

mod time_nanos {
    use std::time::SystemTime;

    use serde::{Deserialize, Deserializer, Serializer};

    use crate::store::fsutil;

    pub fn serialize<S: Serializer>(t: &SystemTime, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&fsutil::encode_time(*t))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<SystemTime, D::Error> {
        let s = String::deserialize(d)?;
        fsutil::decode_time(&s).ok_or_else(|| serde::de::Error::custom("invalid time"))
    }
}

/// What a new endpoint is created with.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EndpointSpec {
    pub policy: Policy,
    pub admin: bool,
    pub address: String,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub limit_bytes: u64,
    pub limit_ingests: u64,
    pub labels: BTreeMap<String, String>,
}

/// An endpoint in the tree.
#[derive(Debug, Clone)]
pub struct Node {
    pub record: EndpointRecord,
    /// The ids from the root, empty for the root endpoint.
    pub path: Vec<String>,
    pub parent: Option<HolderId>,
    pub children: BTreeMap<String, HolderId>,
    pub dir: PathBuf,
}

impl Node {
    pub fn id(&self) -> HolderId {
        self.record.holder_id
    }

    /// The path written `a/b/c`, empty for the root endpoint.
    pub fn path_string(&self) -> String {
        self.path.join("/")
    }
}

/// The endpoint tree, kept in memory and mirrored in the filesystem.
#[derive(Debug, Default)]
pub struct Tree {
    nodes: HashMap<HolderId, Node>,
    next_id: HolderId,
    max_depth: usize,
}

/// Checks an endpoint id: `[A-Za-z0-9][A-Za-z0-9_.-]{0,63}`.
pub fn validate_id(id: &str) -> Result<()> {
    let valid = !id.is_empty()
        && id.len() <= 64
        && id.bytes().next().is_some_and(|b| b.is_ascii_alphanumeric())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'));
    if valid {
        Ok(())
    } else {
        Err(Error::InvalidArgument(format!(
            "invalid endpoint id {id:?}"
        )))
    }
}

/// Splits a path relative to an endpoint, `a/b`, into ids. The empty path
/// names the endpoint itself.
pub fn split_path(path: &str) -> Result<Vec<String>> {
    if path.is_empty() {
        return Ok(Vec::new());
    }
    path.split('/')
        .map(|id| validate_id(id).map(|()| id.to_string()))
        .collect()
}

fn record_path(dir: &Path) -> PathBuf {
    dir.join("endpoint.json")
}

fn read_record(dir: &Path) -> Result<Option<EndpointRecord>> {
    let path = record_path(dir);
    match fs::read(&path) {
        Ok(data) => serde_json::from_slice(&data)
            .map(Some)
            .map_err(|e| Error::FailedPrecondition(format!("invalid {}: {e}", path.display()))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::io(&path, e)),
    }
}

pub(crate) fn write_record(dir: &Path, record: &EndpointRecord) -> Result<()> {
    let data = serde_json::to_vec_pretty(record)
        .map_err(|e| Error::Internal(format!("encoding endpoint record: {e}")))?;
    fsutil::write_atomic(&record_path(dir), &data)
}

/// Creates the directories of an endpoint at `dir`, durably: links and
/// labels synced into them must not be lost with the directory.
fn create_layout(dir: &Path) -> Result<()> {
    for sub in ["blobs/sha256", "labels/sha256", "ingest", "endpoints"] {
        let d = dir.join(sub);
        if d.is_dir() {
            continue;
        }
        fs::create_dir_all(&d).at(&d)?;
        let mut synced = d.as_path();
        while synced != dir {
            synced = synced.parent().expect("under dir");
            fsutil::sync_dir(synced)?;
        }
    }
    Ok(())
}

impl Tree {
    /// Loads the tree from `root_dir`, creating the root endpoint when it is
    /// missing. Directories under `endpoints/` without a record are returned
    /// to be moved to the trash.
    pub fn load(
        root_dir: &Path,
        root_policy: Policy,
        max_depth: usize,
    ) -> Result<(Tree, Vec<PathBuf>)> {
        create_layout(root_dir)?;
        let root = match read_record(root_dir)? {
            Some(record) => record,
            None => {
                let record = EndpointRecord {
                    holder_id: ROOT,
                    policy: root_policy,
                    admin: true,
                    address: String::new(),
                    mode: 0,
                    uid: 0,
                    gid: 0,
                    limit_bytes: 0,
                    limit_ingests: 0,
                    labels: BTreeMap::new(),
                    created_at: SystemTime::now(),
                };
                write_record(root_dir, &record)?;
                record
            }
        };
        let mut tree = Tree {
            nodes: HashMap::new(),
            next_id: ROOT + 1,
            max_depth,
        };
        let mut orphans = Vec::new();
        tree.insert(Node {
            record: root,
            path: Vec::new(),
            parent: None,
            children: BTreeMap::new(),
            dir: root_dir.to_path_buf(),
        });
        let mut pending = vec![ROOT];
        while let Some(id) = pending.pop() {
            let (dir, path) = {
                let node = &tree.nodes[&id];
                (node.dir.clone(), node.path.clone())
            };
            let children_dir = dir.join("endpoints");
            let entries = match fs::read_dir(&children_dir) {
                Ok(entries) => entries,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    create_layout(&dir)?;
                    continue;
                }
                Err(e) => return Err(Error::io(&children_dir, e)),
            };
            for entry in entries {
                let entry = entry.at(&children_dir)?;
                let child_dir = entry.path();
                let name = entry.file_name().to_string_lossy().to_string();
                let record = match read_record(&child_dir)? {
                    Some(record) if validate_id(&name).is_ok() => record,
                    // Interrupted creation, or not an endpoint.
                    _ => {
                        orphans.push(child_dir);
                        continue;
                    }
                };
                create_layout(&child_dir)?;
                let child_id = record.holder_id;
                let mut child_path = path.clone();
                child_path.push(name.clone());
                tree.nodes
                    .get_mut(&id)
                    .unwrap()
                    .children
                    .insert(name, child_id);
                tree.insert(Node {
                    record,
                    path: child_path,
                    parent: Some(id),
                    children: BTreeMap::new(),
                    dir: child_dir,
                });
                pending.push(child_id);
            }
        }
        Ok((tree, orphans))
    }

    fn insert(&mut self, node: Node) {
        self.next_id = self.next_id.max(node.id() + 1);
        self.nodes.insert(node.id(), node);
    }

    pub fn get(&self, id: HolderId) -> Result<&Node> {
        self.nodes
            .get(&id)
            .ok_or_else(|| Error::NotFound(format!("endpoint {id}")))
    }

    /// Every endpoint.
    pub fn nodes(&self) -> impl Iterator<Item = &Node> {
        self.nodes.values()
    }

    /// Finds the endpoint at `path` below `from`.
    pub fn resolve(&self, from: HolderId, path: &[String]) -> Result<HolderId> {
        let mut id = from;
        for (i, name) in path.iter().enumerate() {
            id = *self
                .get(id)?
                .children
                .get(name)
                .ok_or_else(|| Error::NotFound(format!("endpoint {}", path[..=i].join("/"))))?;
        }
        Ok(id)
    }

    /// Whether `ancestor` is a strict ancestor of `id`.
    pub fn is_ancestor(&self, ancestor: HolderId, id: HolderId) -> bool {
        let mut current = self.nodes.get(&id).and_then(|n| n.parent);
        while let Some(c) = current {
            if c == ancestor {
                return true;
            }
            current = self.nodes.get(&c).and_then(|n| n.parent);
        }
        false
    }

    /// Whether `requester` may take content held by `holder` (§8): its
    /// parent, or anything in its subtree.
    pub fn in_scope(&self, requester: HolderId, holder: HolderId) -> bool {
        if requester == holder {
            return false;
        }
        let parent = self.nodes.get(&requester).and_then(|n| n.parent);
        parent == Some(holder) || self.is_ancestor(requester, holder)
    }

    /// The endpoints `requester` may take content from, nearest first: its
    /// parent, then its subtree breadth first.
    pub fn scope(&self, requester: HolderId) -> Vec<HolderId> {
        let mut scope = Vec::new();
        let Some(node) = self.nodes.get(&requester) else {
            return scope;
        };
        scope.extend(node.parent);
        scope.extend(self.descendants(requester));
        scope
    }

    /// The strict descendants of `id`, breadth first.
    pub fn descendants(&self, id: HolderId) -> Vec<HolderId> {
        let mut out = Vec::new();
        let mut queue = std::collections::VecDeque::from([id]);
        while let Some(current) = queue.pop_front() {
            if let Some(node) = self.nodes.get(&current) {
                for child in node.children.values() {
                    out.push(*child);
                    queue.push_back(*child);
                }
            }
        }
        out
    }

    /// The ancestors of `id`, nearest first, not including `id`.
    pub fn ancestors(&self, id: HolderId) -> Vec<HolderId> {
        let mut out = Vec::new();
        let mut current = self.nodes.get(&id).and_then(|n| n.parent);
        while let Some(c) = current {
            out.push(c);
            current = self.nodes.get(&c).and_then(|n| n.parent);
        }
        out
    }

    /// Creates the endpoint `id` under `parent`, writing its record last so
    /// an interrupted creation leaves no endpoint.
    pub fn create(&mut self, parent: HolderId, id: &str, spec: EndpointSpec) -> Result<&Node> {
        validate_id(id)?;
        let (parent_dir, mut path) = {
            let p = self.get(parent)?;
            if p.children.contains_key(id) {
                return Err(Error::AlreadyExists(format!(
                    "endpoint {}",
                    p.path
                        .iter()
                        .chain([&id.to_string()])
                        .cloned()
                        .collect::<Vec<_>>()
                        .join("/")
                )));
            }
            (p.dir.clone(), p.path.clone())
        };
        path.push(id.to_string());
        if path.len() > self.max_depth {
            return Err(Error::InvalidArgument(format!(
                "endpoint {} is deeper than the limit of {}",
                path.join("/"),
                self.max_depth
            )));
        }
        let dir = parent_dir.join("endpoints").join(id);
        fsutil::remove_tree(&dir)?;
        create_layout(&dir)?;
        let record = EndpointRecord {
            holder_id: self.next_id,
            policy: spec.policy,
            admin: spec.admin,
            address: spec.address,
            mode: spec.mode,
            uid: spec.uid,
            gid: spec.gid,
            limit_bytes: spec.limit_bytes,
            limit_ingests: spec.limit_ingests,
            labels: spec.labels,
            created_at: SystemTime::now(),
        };
        write_record(&dir, &record)?;
        fsutil::sync_dir(&parent_dir.join("endpoints"))?;
        let holder_id = record.holder_id;
        self.nodes
            .get_mut(&parent)
            .unwrap()
            .children
            .insert(id.to_string(), holder_id);
        self.insert(Node {
            record,
            path,
            parent: Some(parent),
            children: BTreeMap::new(),
            dir,
        });
        Ok(&self.nodes[&holder_id])
    }

    /// Updates an endpoint's record.
    pub fn update(&mut self, id: HolderId, f: impl FnOnce(&mut EndpointRecord)) -> Result<&Node> {
        let node = self
            .nodes
            .get_mut(&id)
            .ok_or_else(|| Error::NotFound(format!("endpoint {id}")))?;
        let mut record = node.record.clone();
        f(&mut record);
        write_record(&node.dir, &record)?;
        node.record = record;
        Ok(node)
    }

    /// Removes `id` and its subtree from the tree, returning the removed
    /// nodes, deepest first. The caller moves the directory away first.
    pub fn remove(&mut self, id: HolderId) -> Result<Vec<Node>> {
        if id == ROOT {
            return Err(Error::InvalidArgument(
                "the root endpoint cannot be removed".into(),
            ));
        }
        let node = self.get(id)?;
        let (parent, name) = (node.parent, node.path.last().cloned().unwrap_or_default());
        let mut ids = vec![id];
        ids.extend(self.descendants(id));
        let mut removed: Vec<Node> = ids.iter().filter_map(|i| self.nodes.remove(i)).collect();
        removed.reverse();
        if let Some(parent) = parent
            && let Some(p) = self.nodes.get_mut(&parent)
        {
            p.children.remove(&name);
        }
        Ok(removed)
    }
}
