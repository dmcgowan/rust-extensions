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

//! The registry client.

use std::{collections::HashMap, sync::Arc, time::Duration};

use containerd_content_store::Digest;
use futures::TryStreamExt;
use oci_spec::image::{Descriptor, MediaType};
use tokio::{io::AsyncRead, sync::Mutex};

use crate::{
    auth::{fetch_token, pull_scope, Challenge, Credentials},
    error::{Error, Result},
    reference::Reference,
};

/// Media types accepted when resolving, most specific first.
const ACCEPT_MANIFEST: &str = "application/vnd.oci.image.index.v1+json, \
     application/vnd.oci.image.manifest.v1+json, \
     application/vnd.docker.distribution.manifest.list.v2+json, \
     application/vnd.docker.distribution.manifest.v2+json";

/// Manifests are small, and a registry that claims otherwise is not one we
/// want to stream into memory. containerd uses the same ceiling.
const MAX_MANIFEST_SIZE: u64 = 4 * 1024 * 1024;

/// How the client talks to registries.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub credentials: Credentials,
    pub timeout: Duration,
    pub user_agent: String,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            credentials: Credentials::Anonymous,
            timeout: Duration::from_secs(60),
            user_agent: concat!("containerd-oci-registry/", env!("CARGO_PKG_VERSION")).to_string(),
        }
    }
}

/// A pull-only client for the OCI distribution API.
///
/// Deliberately narrow: no push, no mirrors, no `hosts.toml`, no referrers.
/// Blobs are streamed rather than buffered, so a layer can go from the network
/// into a converter without ever being written to disk.
#[derive(Debug, Clone)]
pub struct Client {
    http: reqwest::Client,
    config: Arc<ClientConfig>,
    /// Bearer tokens, keyed by scope. A pull makes several requests against
    /// the same repository, and re-authenticating for each one would triple
    /// the round trips.
    tokens: Arc<Mutex<HashMap<String, String>>>,
}

impl Client {
    pub fn new() -> Result<Self> {
        Self::with_config(ClientConfig::default())
    }

    pub fn with_config(config: ClientConfig) -> Result<Self> {
        let http = reqwest::Client::builder()
            .user_agent(config.user_agent.clone())
            .timeout(config.timeout)
            .build()?;
        Ok(Client {
            http,
            config: Arc::new(config),
            tokens: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Resolves a reference to the descriptor of its manifest or index.
    ///
    /// Uses `GET` rather than `HEAD`: the response has to be digested anyway
    /// when the reference is a tag, since a registry is not obliged to send
    /// `Docker-Content-Digest`, and a manifest is small enough that the extra
    /// body costs nothing.
    pub async fn resolve(&self, reference: &Reference) -> Result<(Descriptor, Vec<u8>)> {
        let url = format!(
            "{}/manifests/{}",
            reference.base_url(),
            reference.identifier()
        );
        let response = self
            .send(
                reference,
                self.http.get(&url).header("Accept", ACCEPT_MANIFEST),
            )
            .await?;

        let media_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.split(';').next().unwrap_or(v).trim().to_string())
            .unwrap_or_else(|| "application/vnd.oci.image.manifest.v1+json".to_string());

        if let Some(len) = response.content_length()
            && len > MAX_MANIFEST_SIZE
        {
            return Err(Error::ManifestTooLarge(len));
        }

        let body = response.bytes().await?;
        if body.len() as u64 > MAX_MANIFEST_SIZE {
            return Err(Error::ManifestTooLarge(body.len() as u64));
        }

        let digest = Digest::of(&body);
        // When the reference pinned a digest, the bytes must hash to it, or a
        // registry could serve different content than was asked for.
        if let Some(expected) = reference.digest()
            && *expected != digest
        {
            return Err(Error::DigestMismatch {
                expected: expected.clone(),
                actual: digest,
            });
        }

        let descriptor = Descriptor::new(
            MediaType::from(media_type.as_str()),
            body.len() as u64,
            oci_spec::image::Digest::try_from(digest.to_string())
                .map_err(|e| Error::Other(format!("digest {digest} rejected: {e}")))?,
        );
        Ok((descriptor, body.to_vec()))
    }

    /// Fetches a manifest or index by digest.
    pub async fn fetch_manifest(&self, reference: &Reference, digest: &Digest) -> Result<Vec<u8>> {
        let url = format!("{}/manifests/{digest}", reference.base_url());
        let response = self
            .send(
                reference,
                self.http.get(&url).header("Accept", ACCEPT_MANIFEST),
            )
            .await?;
        let body = response.bytes().await?;

        let actual = Digest::of(&body);
        if actual != *digest {
            return Err(Error::DigestMismatch {
                expected: digest.clone(),
                actual,
            });
        }
        Ok(body.to_vec())
    }

    /// Fetches a blob as a stream.
    ///
    /// The body is not buffered and not verified here: a layer is far too
    /// large to hold in memory, and its digest can only be known once the last
    /// byte has been read. The caller must hash as it consumes and discard the
    /// result on a mismatch.
    pub async fn fetch_blob(
        &self,
        reference: &Reference,
        digest: &Digest,
    ) -> Result<impl AsyncRead + Unpin> {
        let url = format!("{}/blobs/{digest}", reference.base_url());
        let response = self.send(reference, self.http.get(&url)).await?;
        let stream = response
            .bytes_stream()
            .map_err(|e| std::io::Error::other(e.to_string()));
        Ok(tokio_util::io::StreamReader::new(stream))
    }

    /// Reads a whole blob, verifying it.
    ///
    /// For configs, which are small. Layers should use [`Client::fetch_blob`].
    pub async fn fetch_blob_all(&self, reference: &Reference, digest: &Digest) -> Result<Vec<u8>> {
        let url = format!("{}/blobs/{digest}", reference.base_url());
        let response = self.send(reference, self.http.get(&url)).await?;
        let body = response.bytes().await?;

        let actual = Digest::of(&body);
        if actual != *digest {
            return Err(Error::DigestMismatch {
                expected: digest.clone(),
                actual,
            });
        }
        Ok(body.to_vec())
    }

    /// Sends a request, authenticating on demand.
    ///
    /// A registry does not say up front that it wants credentials; the first
    /// request goes out bare, and a `401` describes what is needed. The token
    /// is then cached so the rest of the pull does not repeat the exchange.
    async fn send(
        &self,
        reference: &Reference,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response> {
        let scope = pull_scope(reference.repository());

        if let Some(token) = self.tokens.lock().await.get(&scope).cloned() {
            let response = clone_request(&request)?.bearer_auth(&token).send().await?;
            if response.status() != reqwest::StatusCode::UNAUTHORIZED {
                return check_status(response, reference).await;
            }
            // Expired or scoped too narrowly; fall through and get another.
            self.tokens.lock().await.remove(&scope);
        }

        let response = clone_request(&request)?.send().await?;
        if response.status() != reqwest::StatusCode::UNAUTHORIZED {
            return check_status(response, reference).await;
        }

        let challenge = response
            .headers()
            .get(reqwest::header::WWW_AUTHENTICATE)
            .and_then(|v| v.to_str().ok())
            .and_then(Challenge::parse)
            .ok_or_else(|| {
                Error::Auth(format!(
                    "{} refused the request without saying how to authenticate",
                    reference.registry()
                ))
            })?;

        let authenticated = if challenge.is_bearer() {
            let token =
                fetch_token(&self.http, &challenge, &scope, &self.config.credentials).await?;
            self.tokens.lock().await.insert(scope, token.clone());
            request.bearer_auth(token)
        } else if challenge.is_basic() {
            match &self.config.credentials {
                Credentials::Basic { username, password } => {
                    request.basic_auth(username, Some(password))
                }
                Credentials::Anonymous => {
                    return Err(Error::Auth(format!(
                        "{} requires credentials",
                        reference.registry()
                    )))
                }
            }
        } else {
            return Err(Error::Auth(format!(
                "unsupported authentication scheme {:?}",
                challenge.scheme
            )));
        };

        check_status(authenticated.send().await?, reference).await
    }
}

/// Requests are sent more than once, so they have to be cloneable. A body
/// would make them not, but every request here is a GET.
fn clone_request(request: &reqwest::RequestBuilder) -> Result<reqwest::RequestBuilder> {
    request
        .try_clone()
        .ok_or_else(|| Error::Other("request could not be retried".into()))
}

async fn check_status(
    response: reqwest::Response,
    reference: &Reference,
) -> Result<reqwest::Response> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }

    // A registry reports both "no such repository" and "no such tag" as 404,
    // and its body usually says which.
    let body = response.text().await.unwrap_or_default();
    let detail = body.trim();
    Err(match status {
        reqwest::StatusCode::NOT_FOUND => Error::NotFound(reference.to_string()),
        reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN => Error::Auth(format!(
            "{} denied access to {}: {detail}",
            reference.registry(),
            reference.repository()
        )),
        _ => Error::Http {
            status: status.as_u16(),
            message: detail.to_string(),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_both_oci_and_docker_manifests() {
        // A registry serving Docker media types is the common case, so both
        // schemes have to be advertised or the response is a 404 or an
        // unexpected type.
        assert!(ACCEPT_MANIFEST.contains("application/vnd.oci.image.index.v1+json"));
        assert!(ACCEPT_MANIFEST.contains("application/vnd.oci.image.manifest.v1+json"));
        assert!(
            ACCEPT_MANIFEST.contains("application/vnd.docker.distribution.manifest.list.v2+json")
        );
        assert!(ACCEPT_MANIFEST.contains("application/vnd.docker.distribution.manifest.v2+json"));
    }

    #[test]
    fn builds_a_client() {
        assert!(Client::new().is_ok());
    }
}
