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

//! Serves one endpoint of the store through the [`ContentStore`] traits.

use std::{collections::HashMap, os::unix::fs::FileExt, sync::Arc};

use futures::{stream::BoxStream, StreamExt};

use crate::{
    store::{BlobInfo, Error, Holder, IngestStatus, IngestWriter, Labels, Result, Store},
    Bytes, ContentStore, ContentWriter, Digest, Info, Status, READ_CHUNK_SIZE,
};

/// Runs a blocking store operation on a blocking thread.
pub(crate) async fn blocking<T, F>(f: F) -> Result<T>
where
    F: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Error::Internal(format!("store task failed: {e}")))?
}

fn info(blob: BlobInfo) -> Info {
    Info {
        digest: blob.digest,
        size: blob.size,
        created_at: blob.created_at,
        updated_at: blob.updated_at,
        labels: blob.labels,
    }
}

/// Applies an update of `fieldpaths` from `labels` to `current`, as
/// containerd's local store does: no paths or `labels` replaces every label,
/// and `labels.<key>` sets one, removing it when `labels` has no value for
/// it.
fn apply_update(
    current: &mut Labels,
    mut labels: HashMap<String, String>,
    fieldpaths: Option<Vec<String>>,
) -> Result<()> {
    let paths = fieldpaths.unwrap_or_default();
    if paths.is_empty() || paths.iter().any(|p| p == "labels") {
        if let Some(path) = paths
            .iter()
            .find(|p| *p != "labels" && !p.starts_with("labels."))
        {
            return Err(Error::InvalidArgument(format!(
                "cannot update {path:?} field on content info"
            )));
        }
        *current = labels;
        return Ok(());
    }
    for path in &paths {
        let Some(key) = path.strip_prefix("labels.") else {
            return Err(Error::InvalidArgument(format!(
                "cannot update {path:?} field on content info"
            )));
        };
        match labels.remove(key).filter(|v| !v.is_empty()) {
            Some(value) => current.insert(key.to_string(), value),
            None => current.remove(key),
        };
    }
    Ok(())
}

fn status(status: IngestStatus) -> Status {
    Status {
        r#ref: status.r#ref,
        offset: status.offset,
        total: status.total,
        started_at: status.started_at,
        updated_at: status.updated_at,
        expected: None,
    }
}

/// Parses the filters of ListStatuses. Only `ref==<ref>` is supported.
fn ref_filter(filters: &[String]) -> Result<Option<String>> {
    match filters {
        [] => Ok(None),
        [filter] if filter.starts_with("ref==") => Ok(Some(filter[5..].to_string())),
        _ => Err(Error::Unimplemented(format!(
            "unsupported filters {filters:?}, only ref==<ref> is supported"
        ))),
    }
}

/// One endpoint's view of the store.
#[derive(Clone)]
pub struct Endpoint {
    store: Store,
    holder: Holder,
}

impl Endpoint {
    pub fn new(store: Store, holder: Holder) -> Self {
        Endpoint { store, holder }
    }

    pub fn holder(&self) -> &Holder {
        &self.holder
    }

    /// Runs `f` with the store and holder on a blocking thread.
    async fn run<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce(&Store, &Holder) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let (store, holder) = (self.store.clone(), self.holder.clone());
        blocking(move || f(&store, &holder)).await
    }
}

#[tonic::async_trait]
impl ContentStore for Endpoint {
    type Error = Error;
    type Writer = EndpointWriter;
    type InfoStream = BoxStream<'static, Result<Info>>;
    type ReadStream = BoxStream<'static, Result<Bytes>>;

    async fn info(&self, digest: Digest) -> Result<Info> {
        // Content the endpoint holds is answered from the index in place;
        // anything else may link from the scope, which touches the disk.
        if let Some(held) = self.store.indexed_info(&self.holder, &digest) {
            return Ok(info(held));
        }
        self.run(move |store, holder| store.info(holder, &digest))
            .await
            .map(info)
    }

    async fn update(&self, update: Info, fieldpaths: Option<Vec<String>>) -> Result<Info> {
        let digest = update.digest;
        let labels = update.labels;
        self.run(move |store, holder| {
            store.update_labels(holder, &digest, |current| {
                apply_update(current, labels, fieldpaths)
            })
        })
        .await
        .map(info)
    }

    async fn list(&self, filters: Vec<String>) -> Result<Self::InfoStream> {
        if !filters.is_empty() {
            return Err(Error::Unimplemented(
                "filters are not supported when listing content".into(),
            ));
        }
        let infos = self.run(|store, holder| store.list(holder)).await?;
        Ok(futures::stream::iter(infos.into_iter().map(|i| Ok(info(i)))).boxed())
    }

    async fn delete(&self, digest: Digest) -> Result<()> {
        self.run(move |store, holder| store.delete(holder, &digest))
            .await
    }

    async fn read(
        &self,
        digest: Digest,
        offset: u64,
        size: Option<u64>,
    ) -> Result<Self::ReadStream> {
        let (file, len) = self
            .run(move |store, holder| store.open_blob(holder, &digest))
            .await?;
        if offset > len {
            return Err(Error::OutOfRange(format!(
                "read at {offset} past content length {len}"
            )));
        }
        let end = size.map_or(len, |size| offset.saturating_add(size).min(len));
        let file = Arc::new(file);
        Ok(async_stream::try_stream! {
            let mut pos = offset;
            while pos < end {
                let n = READ_CHUNK_SIZE.min((end - pos) as usize);
                let file = file.clone();
                let at = pos;
                let buf = blocking(move || {
                    let mut buf = vec![0; n];
                    let read = file.read_at(&mut buf, at).map_err(|e| Error::Internal(e.to_string()))?;
                    buf.truncate(read);
                    Ok(buf)
                })
                .await?;
                if buf.is_empty() {
                    Err(Error::Internal("content ended early".into()))?;
                }
                pos += buf.len() as u64;
                yield Bytes::from(buf);
            }
        }
        .boxed())
    }

    async fn status(&self, r#ref: String) -> Result<Status> {
        self.run(move |store, holder| store.status(holder, &r#ref))
            .await
            .map(status)
    }

    async fn list_statuses(&self, filters: Vec<String>) -> Result<Vec<Status>> {
        let only = ref_filter(&filters)?;
        let statuses = self.run(|store, holder| store.statuses(holder)).await?;
        Ok(statuses
            .into_iter()
            .filter(|s| only.as_ref().is_none_or(|r| *r == s.r#ref))
            .map(status)
            .collect())
    }

    async fn writer(
        &self,
        r#ref: String,
        total: Option<u64>,
        expected: Option<Digest>,
    ) -> Result<Self::Writer> {
        let writer = self
            .run(move |store, holder| store.writer(holder, &r#ref, total, expected.as_ref()))
            .await?;
        Ok(EndpointWriter {
            status: status(writer.status()),
            digest: writer.digest(),
            writer: Some(writer),
        })
    }

    async fn abort(&self, r#ref: String) -> Result<()> {
        self.run(move |store, holder| store.abort(holder, &r#ref))
            .await
    }

    async fn cleanup(&self) -> Result<()> {
        self.run(|store, _| store.cleanup().map(|_| ())).await
    }
}

/// Writes one ingest of an endpoint.
pub struct EndpointWriter {
    /// Taken while a blocking operation runs.
    writer: Option<IngestWriter>,
    status: Status,
    digest: Digest,
}

impl EndpointWriter {
    /// Runs `f` on the writer on a blocking thread.
    async fn run<T, F>(&mut self, f: F) -> Result<T>
    where
        F: FnOnce(&mut IngestWriter) -> Result<T> + Send + 'static,
        T: Send + 'static,
    {
        let mut writer = self
            .writer
            .take()
            .ok_or_else(|| Error::Internal("writer lost after a failed operation".into()))?;
        let (writer, result) = tokio::task::spawn_blocking(move || {
            let result = f(&mut writer);
            (writer, result)
        })
        .await
        .map_err(|e| Error::Internal(format!("store task failed: {e}")))?;
        self.status = status(writer.status());
        self.digest = writer.digest();
        self.writer = Some(writer);
        result
    }
}

#[tonic::async_trait]
impl ContentWriter for EndpointWriter {
    type Error = Error;

    fn status(&self) -> Status {
        self.status.clone()
    }

    fn digest(&self) -> Digest {
        self.digest.clone()
    }

    async fn write(&mut self, data: Bytes) -> Result<u64> {
        self.run(move |w| w.write(&data)).await
    }

    async fn truncate(&mut self, size: u64) -> Result<()> {
        self.run(move |w| w.truncate(size)).await
    }

    async fn set_total(&mut self, total: u64) -> Result<()> {
        self.run(move |w| w.set_total(total)).await
    }

    async fn commit(
        mut self,
        size: u64,
        expected: Option<Digest>,
        labels: HashMap<String, String>,
    ) -> Result<Digest> {
        let writer = self
            .writer
            .take()
            .ok_or_else(|| Error::Internal("writer lost after a failed operation".into()))?;
        blocking(move || writer.commit_with_labels(size, expected.as_ref(), &labels)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn paths(p: &[&str]) -> Option<Vec<String>> {
        Some(p.iter().map(|s| s.to_string()).collect())
    }

    #[test]
    fn updates_labels_by_fieldpath_as_containerd_does() {
        let current = labels(&[("k1", "v1"), ("k2", "v2"), ("k3", "v3")]);
        let update = labels(&[("k1", "new"), ("k4", "v4")]);
        for (fieldpaths, want) in [
            (None, labels(&[("k1", "new"), ("k4", "v4")])),
            (paths(&[]), labels(&[("k1", "new"), ("k4", "v4")])),
            (paths(&["labels"]), labels(&[("k1", "new"), ("k4", "v4")])),
            // A key the update has no value for is removed.
            (
                paths(&["labels.k1", "labels.k3"]),
                labels(&[("k1", "new"), ("k2", "v2")]),
            ),
        ] {
            let mut got = current.clone();
            apply_update(&mut got, update.clone(), fieldpaths.clone()).unwrap();
            assert_eq!(got, want, "fieldpaths {fieldpaths:?}");
        }
        for fieldpaths in [paths(&["size"]), paths(&["labels", "size"])] {
            let mut got = current.clone();
            let err = apply_update(&mut got, update.clone(), fieldpaths.clone()).unwrap_err();
            assert!(
                matches!(err, Error::InvalidArgument(_)),
                "fieldpaths {fieldpaths:?}: {err}"
            );
            assert_eq!(got, current);
        }
    }
}
