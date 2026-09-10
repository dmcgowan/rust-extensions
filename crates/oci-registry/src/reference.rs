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

//! Image references.

use std::fmt;

use containerd_content_store::Digest;

use crate::error::{Error, Result};

/// The registry a bare name like `alpine` refers to.
pub const DEFAULT_REGISTRY: &str = "docker.io";

/// Where Docker Hub's API actually lives.
///
/// `docker.io` is a display name; it does not serve the distribution API.
pub const DOCKER_HUB_ENDPOINT: &str = "registry-1.docker.io";

/// The namespace a single-part Docker Hub name lives in, so `alpine` means
/// `library/alpine`.
const DOCKER_HUB_LIBRARY: &str = "library";

/// The default tag when a reference names neither a tag nor a digest.
pub const DEFAULT_TAG: &str = "latest";

/// A parsed image reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reference {
    registry: String,
    repository: String,
    tag: Option<String>,
    digest: Option<Digest>,
}

impl Reference {
    /// Parses `[registry/]repository[:tag][@digest]`.
    ///
    /// Telling a registry from the first path segment is ambiguous, so the
    /// same rule Docker uses applies: it is a registry only if it contains a
    /// dot or a colon, or is exactly `localhost`. That is why `alpine/foo` is
    /// a Docker Hub repository while `example.com/foo` is not.
    pub fn parse(input: &str) -> Result<Self> {
        if input.is_empty() {
            return Err(Error::InvalidReference("empty reference".into()));
        }

        let (rest, digest) = match input.split_once('@') {
            Some((rest, d)) => (
                rest,
                Some(
                    Digest::parse(d)
                        .map_err(|e| Error::InvalidReference(format!("{input:?}: {e}")))?,
                ),
            ),
            None => (input, None),
        };

        let (registry, remainder) = match rest.split_once('/') {
            Some((first, remainder)) if is_registry(first) => (first.to_string(), remainder),
            _ => (DEFAULT_REGISTRY.to_string(), rest),
        };

        // A colon in the last segment is a tag; one earlier is a port, which
        // has already been taken as part of the registry.
        let (repository, tag) = match remainder.rsplit_once(':') {
            Some((repo, tag)) if !tag.contains('/') => (repo.to_string(), Some(tag.to_string())),
            _ => (remainder.to_string(), None),
        };

        if repository.is_empty() {
            return Err(Error::InvalidReference(format!("{input:?}: no repository")));
        }

        let repository = if registry == DEFAULT_REGISTRY && !repository.contains('/') {
            format!("{DOCKER_HUB_LIBRARY}/{repository}")
        } else {
            repository
        };

        Ok(Reference {
            registry,
            repository,
            tag,
            digest,
        })
    }

    pub fn registry(&self) -> &str {
        &self.registry
    }

    pub fn repository(&self) -> &str {
        &self.repository
    }

    /// The tag, or `latest` when the reference names neither tag nor digest.
    pub fn tag(&self) -> &str {
        match (&self.tag, &self.digest) {
            (Some(tag), _) => tag,
            (None, Some(_)) => "",
            (None, None) => DEFAULT_TAG,
        }
    }

    pub fn digest(&self) -> Option<&Digest> {
        self.digest.as_ref()
    }

    /// What to put in the URL: the digest when there is one, else the tag.
    ///
    /// A digest is more specific than a tag, so it wins when both are given.
    pub fn identifier(&self) -> String {
        match &self.digest {
            Some(d) => d.to_string(),
            None => self.tag().to_string(),
        }
    }

    /// The host to actually connect to.
    pub fn endpoint(&self) -> &str {
        if self.registry == DEFAULT_REGISTRY {
            DOCKER_HUB_ENDPOINT
        } else {
            &self.registry
        }
    }

    /// Whether to speak HTTPS.
    ///
    /// Plain HTTP only for loopback, which is the usual local-registry case
    /// and cannot be reached by an off-host attacker.
    pub fn use_tls(&self) -> bool {
        let host = self.registry.split(':').next().unwrap_or(&self.registry);
        !matches!(host, "localhost" | "127.0.0.1" | "::1")
    }

    /// The base URL of the distribution API for this repository.
    pub fn base_url(&self) -> String {
        let scheme = if self.use_tls() { "https" } else { "http" };
        format!("{scheme}://{}/v2/{}", self.endpoint(), self.repository)
    }
}

/// Whether a leading path segment names a registry rather than a namespace.
fn is_registry(segment: &str) -> bool {
    segment.contains('.') || segment.contains(':') || segment == "localhost"
}

impl fmt::Display for Reference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.registry, self.repository)?;
        if let Some(tag) = &self.tag {
            write!(f, ":{tag}")?;
        }
        if let Some(digest) = &self.digest {
            write!(f, "@{digest}")?;
        }
        Ok(())
    }
}

impl std::str::FromStr for Reference {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        Reference::parse(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DIGEST: &str = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    #[test]
    fn bare_names_are_docker_hub_library_images() {
        let r = Reference::parse("alpine").unwrap();
        assert_eq!(r.registry(), "docker.io");
        assert_eq!(r.repository(), "library/alpine");
        assert_eq!(r.tag(), "latest");
        // docker.io is a display name and does not serve the API.
        assert_eq!(r.endpoint(), "registry-1.docker.io");
        assert_eq!(
            r.base_url(),
            "https://registry-1.docker.io/v2/library/alpine"
        );
    }

    #[test]
    fn a_namespaced_hub_image_is_not_prefixed() {
        let r = Reference::parse("myorg/myimage:v1").unwrap();
        assert_eq!(r.registry(), "docker.io");
        assert_eq!(r.repository(), "myorg/myimage");
        assert_eq!(r.tag(), "v1");
    }

    #[test]
    fn a_dotted_first_segment_is_a_registry() {
        // This is the rule that makes myorg/img a Hub image but
        // example.com/img a different registry.
        let r = Reference::parse("ghcr.io/owner/repo:tag").unwrap();
        assert_eq!(r.registry(), "ghcr.io");
        assert_eq!(r.repository(), "owner/repo");
        assert_eq!(r.base_url(), "https://ghcr.io/v2/owner/repo");
    }

    #[test]
    fn a_port_makes_a_registry_and_is_not_a_tag() {
        let r = Reference::parse("localhost:5000/img:v2").unwrap();
        assert_eq!(r.registry(), "localhost:5000");
        assert_eq!(r.repository(), "img");
        assert_eq!(r.tag(), "v2");
        // Loopback is not reachable off-host, so plain HTTP is acceptable.
        assert!(!r.use_tls());
        assert_eq!(r.base_url(), "http://localhost:5000/v2/img");
    }

    #[test]
    fn localhost_without_a_port_is_still_a_registry() {
        let r = Reference::parse("localhost/img").unwrap();
        assert_eq!(r.registry(), "localhost");
        assert_eq!(r.repository(), "img");
    }

    #[test]
    fn a_digest_pins_the_reference() {
        let r = Reference::parse(&format!("alpine@{DIGEST}")).unwrap();
        assert_eq!(r.digest().unwrap().to_string(), DIGEST);
        assert_eq!(r.identifier(), DIGEST);
    }

    #[test]
    fn a_digest_wins_over_a_tag() {
        // Both can be present, and the digest is the more specific of the two.
        let r = Reference::parse(&format!("alpine:3.19@{DIGEST}")).unwrap();
        assert_eq!(r.tag(), "3.19");
        assert_eq!(r.identifier(), DIGEST);
    }

    #[test]
    fn a_deep_repository_path_is_preserved() {
        let r = Reference::parse("registry.example.com:5000/a/b/c:tag").unwrap();
        assert_eq!(r.registry(), "registry.example.com:5000");
        assert_eq!(r.repository(), "a/b/c");
        assert_eq!(r.tag(), "tag");
    }

    #[test]
    fn round_trips_through_display() {
        for input in [
            "docker.io/library/alpine:latest",
            "ghcr.io/owner/repo:v1",
            "localhost:5000/img:v2",
        ] {
            assert_eq!(Reference::parse(input).unwrap().to_string(), input);
        }
    }

    #[test]
    fn rejects_nonsense() {
        assert!(Reference::parse("").is_err());
        assert!(Reference::parse("alpine@notadigest").is_err());
        assert!(Reference::parse("example.com/").is_err());
    }
}
