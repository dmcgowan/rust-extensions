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

//! Registry authentication.
//!
//! A registry does not advertise its auth scheme up front. The first request
//! goes out unauthenticated, and a `401` carries a `WWW-Authenticate` header
//! describing what to do, which for most registries means fetching a bearer
//! token from a separate endpoint.

use std::collections::HashMap;

use serde::Deserialize;

use crate::error::{Error, Result};

/// Credentials for a registry.
#[derive(Debug, Clone, Default)]
pub enum Credentials {
    /// Fetch an anonymous token, which is what public images need.
    #[default]
    Anonymous,
    Basic {
        username: String,
        password: String,
    },
}

/// A parsed `WWW-Authenticate` challenge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Challenge {
    pub scheme: String,
    pub params: HashMap<String, String>,
}

impl Challenge {
    /// Parses a `WWW-Authenticate` header value.
    ///
    /// Only the first challenge is taken. Registries send one in practice, and
    /// picking between several would need a preference order this does not
    /// have.
    pub fn parse(header: &str) -> Option<Self> {
        let header = header.trim();
        let (scheme, rest) = match header.split_once(' ') {
            Some((s, r)) => (s.to_string(), r),
            None => {
                return Some(Challenge {
                    scheme: header.to_string(),
                    params: HashMap::new(),
                })
            }
        };

        let mut params = HashMap::new();
        for part in split_params(rest) {
            if let Some((key, value)) = part.split_once('=') {
                params.insert(
                    key.trim().to_ascii_lowercase(),
                    value.trim().trim_matches('"').to_string(),
                );
            }
        }
        Some(Challenge { scheme, params })
    }

    pub fn is_bearer(&self) -> bool {
        self.scheme.eq_ignore_ascii_case("bearer")
    }

    pub fn is_basic(&self) -> bool {
        self.scheme.eq_ignore_ascii_case("basic")
    }

    pub fn realm(&self) -> Option<&str> {
        self.params.get("realm").map(String::as_str)
    }

    pub fn service(&self) -> Option<&str> {
        self.params.get("service").map(String::as_str)
    }

    pub fn scope(&self) -> Option<&str> {
        self.params.get("scope").map(String::as_str)
    }
}

/// Splits comma-separated challenge parameters, ignoring commas inside quotes.
///
/// Scopes routinely contain commas, as in `repository:foo:pull,push`, so
/// splitting naively would corrupt them.
fn split_params(input: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    for c in input.chars() {
        match c {
            '"' => {
                in_quotes = !in_quotes;
                current.push(c);
            }
            ',' if !in_quotes => {
                parts.push(std::mem::take(&mut current));
            }
            _ => current.push(c),
        }
    }
    if !current.trim().is_empty() {
        parts.push(current);
    }
    parts
}

#[derive(Debug, Deserialize)]
struct TokenResponse {
    #[serde(default)]
    token: Option<String>,
    /// Some registries answer with `access_token` instead.
    #[serde(default)]
    access_token: Option<String>,
}

/// Fetches a bearer token for a challenge.
pub(crate) async fn fetch_token(
    http: &reqwest::Client,
    challenge: &Challenge,
    scope: &str,
    credentials: &Credentials,
) -> Result<String> {
    let realm = challenge
        .realm()
        .ok_or_else(|| Error::Auth("bearer challenge has no realm".into()))?;

    let mut query: Vec<(&str, &str)> = vec![("scope", scope)];
    if let Some(service) = challenge.service() {
        query.push(("service", service));
    }

    let mut request = http.get(realm).query(&query);
    if let Credentials::Basic { username, password } = credentials {
        request = request.basic_auth(username, Some(password));
    }

    let response = request.send().await?;
    let status = response.status();
    if !status.is_success() {
        return Err(Error::Auth(format!(
            "token request to {realm} failed with {status}"
        )));
    }

    let body: TokenResponse = response.json().await.map_err(|e| {
        Error::Auth(format!(
            "token response from {realm} was not understood: {e}"
        ))
    })?;

    body.token
        .or(body.access_token)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| Error::Auth(format!("token response from {realm} carried no token")))
}

/// The scope a pull needs.
pub(crate) fn pull_scope(repository: &str) -> String {
    format!("repository:{repository}:pull")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_bearer_challenge() {
        let c = Challenge::parse(
            r#"Bearer realm="https://auth.docker.io/token",service="registry.docker.io""#,
        )
        .unwrap();
        assert!(c.is_bearer());
        assert_eq!(c.realm(), Some("https://auth.docker.io/token"));
        assert_eq!(c.service(), Some("registry.docker.io"));
    }

    #[test]
    fn a_scope_containing_a_comma_survives() {
        // repository:foo:pull,push is normal, and splitting on every comma
        // would truncate it.
        let c = Challenge::parse(
            r#"Bearer realm="https://auth.example.com/token",service="reg",scope="repository:foo/bar:pull,push""#,
        )
        .unwrap();
        assert_eq!(c.scope(), Some("repository:foo/bar:pull,push"));
        assert_eq!(c.service(), Some("reg"));
    }

    #[test]
    fn parses_a_basic_challenge() {
        let c = Challenge::parse(r#"Basic realm="Registry""#).unwrap();
        assert!(c.is_basic());
        assert!(!c.is_bearer());
        assert_eq!(c.realm(), Some("Registry"));
    }

    #[test]
    fn scheme_matching_ignores_case() {
        assert!(Challenge::parse("bearer realm=\"x\"").unwrap().is_bearer());
        assert!(Challenge::parse("BEARER realm=\"x\"").unwrap().is_bearer());
    }

    #[test]
    fn a_bare_scheme_parses() {
        let c = Challenge::parse("Bearer").unwrap();
        assert!(c.is_bearer());
        assert_eq!(c.realm(), None);
    }

    #[test]
    fn builds_a_pull_scope() {
        assert_eq!(
            pull_scope("library/alpine"),
            "repository:library/alpine:pull"
        );
    }
}
