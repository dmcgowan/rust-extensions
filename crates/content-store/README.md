# Content store

`containerd-content-store` is a content addressable store of immutable blobs.

Blobs live at `<root>/sha256/<hex>`, so a blob's name is a check of its
contents. Writes are staged in a temporary file and moved into place only once
the digest matches, which means a partial or corrupt transfer can never be
mistaken for a complete one.

```rust,no_run
# async fn run() -> Result<(), containerd_content_store::Error> {
use containerd_content_store::{ContentStore, Digest};

let store = ContentStore::open("/var/lib/my-runtime/content").await?;

let digest = store.write(b"a manifest").await?;
assert_eq!(store.read_all(&digest).await?, b"a manifest");
# Ok(())
# }
```

## Verified writes

Passing an expected digest makes the store refuse content that does not match,
which is how a layer fetched from a registry is checked without ever holding
all of it in memory:

```rust,no_run
# async fn run(store: &containerd_content_store::ContentStore, expected: &containerd_content_store::Digest) -> Result<(), containerd_content_store::Error> {
let mut writer = store.writer().await?;
writer.write(b"...streamed bytes...").await?;
let digest = writer.commit(Some(expected)).await?;
# Ok(())
# }
```

A writer dropped without committing leaves nothing behind.

`adopt` takes over a file produced by an external tool, hashing it and moving
it in under its digest. It renames rather than copies where it can, which for a
layer image is worth the trouble.

## Garbage collection

The store owns no references and collects nothing by itself. Whoever holds the
references supplies the live set:

```rust,no_run
# async fn run(store: &containerd_content_store::ContentStore) -> Result<(), containerd_content_store::Error> {
# let live = Default::default();
let removed = store.sweep(&live).await?;
# Ok(())
# }
```

This is deliberate. containerd needs a graph of `gc.ref.*` labels and leases
because its content, snapshot, image and lease stores are independent, with no
schema-level references between them. A single record that names its own blobs
removes the need for all of it: the live set can be computed directly, and
mark-and-sweep replaces the reference graph.

## Digests

Only SHA-256. The OCI image spec requires it and registries use it
universally; accepting a weaker algorithm would let a manifest choose how
carefully its own content is checked.
