# OCI registry client

`containerd-oci-registry` is a pull-only client for the OCI distribution API.

```rust,no_run
# async fn run() -> Result<(), containerd_oci_registry::Error> {
use containerd_oci_registry::{Client, Reference};

let client = Client::new()?;
let reference = Reference::parse("alpine:3.19")?;

let (descriptor, manifest) = client.resolve(&reference).await?;
# Ok(())
# }
```

## Streaming

Blobs are streamed, not buffered:

```rust,no_run
# async fn run(client: &containerd_oci_registry::Client, r: &containerd_oci_registry::Reference, d: &containerd_content_store::Digest) -> Result<(), containerd_oci_registry::Error> {
let blob = client.fetch_blob(r, d).await?;
// -> decompress -> mkfs.erofs, without ever staging the tarball on disk
# Ok(())
# }
```

`fetch_blob` deliberately does not verify. A layer is far too large to hold in
memory, and its digest is only known once the last byte has been read, so the
caller must hash as it consumes and discard the result on a mismatch. Manifests
and configs are small, so `resolve` and `fetch_blob_all` do verify.

## References

Telling a registry from a namespace is ambiguous, so the same rule Docker uses
applies: the first path segment is a registry only if it contains a dot or a
colon, or is exactly `localhost`.

| Input | Registry | Repository |
|---|---|---|
| `alpine` | `docker.io` | `library/alpine` |
| `myorg/img` | `docker.io` | `myorg/img` |
| `ghcr.io/owner/repo` | `ghcr.io` | `owner/repo` |
| `localhost:5000/img` | `localhost:5000` | `img` |

`docker.io` is a display name and does not serve the API; requests go to
`registry-1.docker.io`. Loopback registries are reached over plain HTTP, since
they cannot be contacted by an off-host attacker.

## Authentication

A registry does not advertise its scheme up front. The first request goes out
bare, and a `401` carries a `WWW-Authenticate` header saying what is needed,
which for most registries means fetching a bearer token from a separate
endpoint. Tokens are cached per scope, so a pull does not repeat the exchange
for every blob.

Anonymous by default; `Credentials::Basic` supplies a username and password.

## Not included

No push. No mirrors, `hosts.toml`, `certs.d`, or `?ns=` namespacing. No
referrers or artifact discovery. No ranged parallel fetch. Each of those exists
in containerd to serve a use case a minimal runtime does not have.
