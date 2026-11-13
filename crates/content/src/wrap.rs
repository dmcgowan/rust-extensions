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

//! Serves the content GRPC services from a [`ContentStore`].

use std::{mem, sync::Arc};

use futures::{stream::BoxStream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

use crate::{
    api::content::v1::{
        content_server::{Content, ContentServer},
        *,
    },
    convert::{parse_digest, parse_optional_digest, timestamp, to_i64, to_u64},
    ContentStore, ContentWriter,
};

/// Largest message the servers send or accept, matching the limits of
/// containerd's proxy client. containerd writes content in chunks of up to
/// half of this.
pub const MAX_MESSAGE_SIZE: usize = 16 << 20;

/// Largest amount of content data sent in one Read response. Larger chunks
/// returned by [`ContentStore::read`] are split, so clients with a smaller
/// message limit than containerd's can read.
pub const READ_CHUNK_SIZE: usize = 1 << 20;

/// Number of entries sent in one List response.
const LIST_BATCH_SIZE: usize = 100;

/// Implements the content GRPC services on top of a [`ContentStore`].
pub struct Wrapper<S: ContentStore> {
    pub(crate) store: Arc<S>,
}

impl<S: ContentStore> Clone for Wrapper<S> {
    fn clone(&self) -> Self {
        Wrapper {
            store: self.store.clone(),
        }
    }
}

/// Creates the Content service server for `store`.
pub fn server<S: ContentStore>(store: Arc<S>) -> ContentServer<Wrapper<S>> {
    ContentServer::new(Wrapper { store })
        .max_decoding_message_size(MAX_MESSAGE_SIZE)
        .max_encoding_message_size(MAX_MESSAGE_SIZE)
}

fn status<E: Into<Status>>(err: E) -> Status {
    err.into()
}

#[tonic::async_trait]
impl<S: ContentStore> Content for Wrapper<S> {
    async fn info(&self, request: Request<InfoRequest>) -> Result<Response<InfoResponse>, Status> {
        let request = request.into_inner();
        let digest = parse_digest("digest", &request.digest)?;
        let info = self.store.info(digest).await.map_err(status)?;
        Ok(Response::new(InfoResponse {
            info: Some(info.into()),
        }))
    }

    async fn update(
        &self,
        request: Request<UpdateRequest>,
    ) -> Result<Response<UpdateResponse>, Status> {
        let request = request.into_inner();
        let info = request
            .info
            .ok_or_else(|| Status::invalid_argument("info is required"))?
            .try_into()?;
        let fieldpaths = request.update_mask.map(|mask| mask.paths);
        let info = self.store.update(info, fieldpaths).await.map_err(status)?;
        Ok(Response::new(UpdateResponse {
            info: Some(info.into()),
        }))
    }

    type ListStream = BoxStream<'static, Result<ListContentResponse, Status>>;

    async fn list(
        &self,
        request: Request<ListContentRequest>,
    ) -> Result<Response<Self::ListStream>, Status> {
        let request = request.into_inner();
        let infos = self.store.list(request.filters).await.map_err(status)?;
        let output = async_stream::try_stream! {
            let mut infos = std::pin::pin!(infos);
            let mut batch = Vec::new();
            while let Some(info) = infos.next().await {
                batch.push(info.map_err(status)?.into());
                if batch.len() >= LIST_BATCH_SIZE {
                    yield ListContentResponse { info: mem::take(&mut batch) };
                }
            }
            if !batch.is_empty() {
                yield ListContentResponse { info: batch };
            }
        };
        Ok(Response::new(Box::pin(output)))
    }

    async fn delete(&self, request: Request<DeleteContentRequest>) -> Result<Response<()>, Status> {
        let request = request.into_inner();
        let digest = parse_digest("digest", &request.digest)?;
        self.store.delete(digest).await.map_err(status)?;
        Ok(Response::new(()))
    }

    type ReadStream = BoxStream<'static, Result<ReadContentResponse, Status>>;

    async fn read(
        &self,
        request: Request<ReadContentRequest>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        let request = request.into_inner();
        let digest = parse_digest("digest", &request.digest)?;
        // As containerd's content service: a negative offset reads from the
        // start, and a size of 0 or less reads to the end.
        let offset = u64::try_from(request.offset).unwrap_or(0);
        let size = u64::try_from(request.size).ok().filter(|&size| size > 0);
        let chunks = self
            .store
            .read(digest, offset, size)
            .await
            .map_err(status)?;
        let output = async_stream::try_stream! {
            let mut chunks = std::pin::pin!(chunks);
            // Response offsets are relative to the requested offset, as
            // containerd's content service sends them.
            let mut sent: i64 = 0;
            while let Some(chunk) = chunks.next().await {
                let mut chunk = chunk.map_err(status)?;
                while !chunk.is_empty() {
                    let data = chunk.split_to(chunk.len().min(READ_CHUNK_SIZE));
                    let len = data.len();
                    yield ReadContentResponse { offset: sent, data };
                    sent += len as i64;
                }
            }
        };
        Ok(Response::new(Box::pin(output)))
    }

    async fn status(
        &self,
        request: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        let request = request.into_inner();
        let status = self.store.status(request.r#ref).await.map_err(status)?;
        Ok(Response::new(StatusResponse {
            status: Some(status.into()),
        }))
    }

    async fn list_statuses(
        &self,
        request: Request<ListStatusesRequest>,
    ) -> Result<Response<ListStatusesResponse>, Status> {
        let request = request.into_inner();
        let statuses = self
            .store
            .list_statuses(request.filters)
            .await
            .map_err(status)?;
        Ok(Response::new(ListStatusesResponse {
            statuses: statuses.into_iter().map(Into::into).collect(),
        }))
    }

    type WriteStream = BoxStream<'static, Result<WriteContentResponse, Status>>;

    async fn write(
        &self,
        request: Request<Streaming<WriteContentRequest>>,
    ) -> Result<Response<Self::WriteStream>, Status> {
        Ok(Response::new(Box::pin(write(
            self.store.clone(),
            request.into_inner(),
        ))))
    }

    async fn abort(&self, request: Request<AbortRequest>) -> Result<Response<()>, Status> {
        let request = request.into_inner();
        self.store.abort(request.r#ref).await.map_err(status)?;
        Ok(Response::new(()))
    }

    async fn cleanup(&self, _request: Request<CleanupRequest>) -> Result<Response<()>, Status> {
        self.store.cleanup().await.map_err(status)?;
        Ok(Response::new(()))
    }
}

/// Runs the write state machine of containerd's content service.
///
/// The first request names the ingest and opens its writer. Every request
/// gets one response carrying the current offset, and STAT, WRITE and COMMIT
/// responses carry the digest of the data written so far, which containerd
/// reads back after a commit. The stream ends after a COMMIT or when the
/// client closes its side, which leaves the ingest to be resumed.
pub(crate) fn write<S, R>(
    store: Arc<S>,
    requests: R,
) -> impl futures::Stream<Item = Result<WriteContentResponse, Status>> + Send + 'static
where
    S: ContentStore,
    R: futures::Stream<Item = Result<WriteContentRequest, Status>> + Send + 'static,
{
    async_stream::try_stream! {
        let mut requests = Box::pin(requests);
        let Some(mut req) = requests.next().await.transpose()? else {
            return;
        };
        if req.r#ref.is_empty() {
            Err(Status::invalid_argument("first message must have a reference"))?;
        }
        let r#ref = req.r#ref.clone();
        let mut total = to_u64("total", req.total)?;
        let mut expected = parse_optional_digest("expected", &req.expected)?;

        let mut writer = store
            .writer(r#ref.clone(), (total > 0).then_some(total), expected.clone())
            .await
            .map_err(status)?;

        loop {
            let action = WriteAction::try_from(req.action)
                .map_err(|_| Status::invalid_argument(format!("unknown write action {}", req.action)))?;
            let ws = writer.status();
            let mut msg = WriteContentResponse {
                action: req.action,
                offset: to_i64(ws.offset),
                ..Default::default()
            };

            // A client may learn the digest only once it has written the
            // content, and skip the commit when the content exists.
            if let Some(digest) = parse_optional_digest("expected", &req.expected)? {
                expected = Some(digest.clone());
                if store.info(digest).await.is_ok() {
                    drop(writer);
                    // The content exists, so the ingest is only discarded and
                    // a failure to do so does not change the result.
                    let _ = store.abort(r#ref.clone()).await;
                    Err(Status::already_exists(format!(
                        "content with expected digest {} exists",
                        req.expected
                    )))?;
                    return;
                }
            }

            let req_total = to_u64("total", req.total)?;
            if req_total > 0 && req_total != total {
                total = req_total;
                writer.set_total(total).await.map_err(status)?;
            }

            match action {
                WriteAction::Stat => {
                    msg.digest = writer.digest().to_string();
                    msg.started_at = timestamp(ws.started_at);
                    msg.updated_at = timestamp(ws.updated_at);
                    msg.total = to_i64(total);
                }
                WriteAction::Write | WriteAction::Commit => {
                    let offset = to_u64("offset", req.offset)?;
                    if offset > 0 && offset != ws.offset {
                        Err(Status::out_of_range(format!(
                            "write at {offset} must occur at current offset {}",
                            ws.offset
                        )))?;
                    }
                    // A client restarting at offset 0 replaces what was written.
                    if offset == 0 && ws.offset > 0 {
                        writer.truncate(0).await.map_err(status)?;
                        msg.offset = 0;
                    }
                    if !req.data.is_empty() {
                        let offset = writer.write(mem::take(&mut req.data)).await.map_err(status)?;
                        msg.offset = to_i64(offset);
                    }

                    if action == WriteAction::Commit {
                        let digest = writer
                            .commit(total, expected, mem::take(&mut req.labels))
                            .await
                            .map_err(status)?;
                        msg.digest = digest.to_string();
                        yield msg;
                        return;
                    }
                    msg.digest = writer.digest().to_string();
                }
            }

            yield msg;

            match requests.next().await.transpose()? {
                Some(next) => req = next,
                None => return,
            }
        }
    }
}
