# Shared content store: design

A content store for containerd. It runs standalone, serving many containerd
instances as a proxy plugin, or inside one containerd as a plugin, loaded as a
library (§4). It is the basis for a peer-to-peer content store.

## Contents

1. [Goals](#1-goals)
2. [How containerd uses a content store](#2-how-containerd-uses-a-content-store)
3. [Concepts](#3-concepts)
4. [Architecture](#4-architecture)
5. [On-disk layout](#5-on-disk-layout)
6. [The index](#6-the-index)
7. [Content API semantics](#7-content-api-semantics)
8. [Sharing](#8-sharing)
9. [Concurrency](#9-concurrency)
10. [Garbage collection](#10-garbage-collection)
11. [Size limits](#11-size-limits)
12. [Crash consistency and recovery](#12-crash-consistency-and-recovery)
13. [Admin API](#13-admin-api)
14. [Direct reads](#14-direct-reads)
15. [Crate](#15-crate)
16. [Security model](#16-security-model)
17. [Cost of operations](#17-cost-of-operations)
18. [Peer-to-peer](#18-peer-to-peer)

## 1. Goals

- **Fast.** Hot paths do no unnecessary syscalls, fsyncs or copies, and
  containerd reads blobs straight from disk (§14).
- **Shared across containerd instances.** One store on disk and many
  endpoints. Each endpoint is a unix socket with its own view of the content.
- **Created at runtime.** Endpoints are created and torn down through an Admin
  API. Creating an endpoint takes effect immediately and needs no restart or
  config change.
- **Isolated by default, shared when allowed.** Content does not
  automatically appear in a new endpoint. An endpoint can take content that
  its parent or its own subtree already holds without re-uploading it. It gets
  the same fast path containerd's `shared` namespace policy gives: the ingest
  ends immediately. Anyone else must upload the full content, and then it is
  stored once on disk.
- **Hierarchical.** Endpoints form a tree, and the tree is visible in the
  filesystem. Hand an endpoint to a container and that container can manage
  its own subtree.
- **Size-limited subtrees.** Each endpoint can carry a size limit covering
  its subtree. An endpoint handed to a container then cannot be used to fill
  the host's disk (§11).
- **Keeps content labels.** Each endpoint has its own labels for the content
  it holds, kept on disk with the same crash guarantees as the content.
  containerd's metadata layer keeps its own and never sends them, but a
  client using the store without it, such as a containerd library pulling
  locally, needs them (§7).
- **Reclaims disk space synchronously.** containerd ends a garbage
  collection with `Cleanup`, and the space of deleted content is free when it
  returns. A "delete, check disk usage, repeat" loop then never over-deletes
  (§10).
- **Ready for peer-to-peer.** The data model can hold content on behalf of
  peers even when nothing local uses it.

Non-goals for the first version:

- **Namespaces.** containerd namespaces are ignored: containerd's metadata
  layer owns them (§2). The endpoint is the only isolation boundary.
- **Other digest algorithms.** Only sha256.
- **Peer-to-peer transfer and retention.** Only the data model is prepared
  (§18).
- **Remote access.** The store is reached over unix sockets on the same host.

## 2. How containerd uses a content store

The design follows from how containerd drives its content store.

**A proxy replaces the built-in store.** containerd's metadata plugin takes a
single content plugin. The built-in one is disabled, and the proxy plugin's
`exports.blobs` names the endpoint's blobs directory for direct reads (§14).

**The metadata layer sits above the store.** Every client request passes
through containerd's metadata layer, which owns namespaces, leases, labels and
GC roots. The backend sees a flat set of blobs and ingests:

- **Ingest refs are rewritten** to `<ns>/<seq>/<ref>`. The store treats refs
  as opaque strings.
- **Writers are opened without an expected digest.** The digest arrives at
  `Commit`, which checks it.
- **Sharing starts with `Info`.** Under containerd's default `shared` policy,
  a write first calls backend `Info(digest)`. When the blob is found with a
  matching size, the ingest completes and no backend writer is opened. §8
  relies on this.
- **Commit reads the digest from the response,** after a `Status`. Every
  write response therefore carries the running digest and the absolute
  offset.
- **AlreadyExists at commit is success.**
- **Labels are served from the metadata layer.** The backend's labels are
  not read.

**GC walks the backend.** While holding its content lock, which blocks every
writer and commit, containerd's GC runs backend `Walk` and sends `Delete` for
every blob it does not reference, then runs `ListStatuses` and sends `Abort`
for every ingest it does not know. These calls carry no namespace. Two
consequences:

- **Each endpoint's `Walk` returns only that endpoint's blobs.** A shared
  `Walk` would let one containerd delete another's content.
- **`Walk`, `Delete`, `ListStatuses` and `Abort` are kept cheap** (§10). Their
  latency is how long containerd's writers stay blocked.

**GC ends with `Cleanup`.** After releasing its content lock, containerd's
GC calls the backend's `Cleanup`, an RPC of the Content service, and ignores
a backend which does not implement it.

**Synchronous deletes wait for GC.** CRI image removal and
`ctr images rm --sync` delete the last reference synchronously. The call
returns once the GC it starts has finished, `Cleanup` included.

## 3. Concepts

| Term | Meaning |
|---|---|
| **Blob** | Immutable content named by its sha256 digest. Stored once, in the global blob store. |
| **Holder** | Anything that keeps blobs alive, as a directory of hardlinks to global blobs. Every endpoint view is a holder. |
| **Endpoint** | A unix socket serving the containerd Content API, plus optionally the Admin API, over one **view**. |
| **View** | The endpoint's holder directory. It is the endpoint's whole set of content, and it is laid out like containerd's local store so containerd can read from it directly. |
| **Endpoint tree** | Every endpoint except the root has a parent. The daemon creates the root endpoint at startup. |
| **Scope** | The holders an endpoint may take content from without uploading it: its **parent** and **every endpoint in its own subtree**. |
| **Policy** | Per endpoint. `shared`: `Info` takes in-scope content into the view. `isolated`: `Info` only sees the view itself. |
| **Pending** | Blobs that no holder references any more, waiting for their physical removal (§10). |
| **Limit** | Per endpoint, optional. The most bytes, and ingests, its whole subtree may be charged (§11). |

## 4. Architecture

```mermaid
graph TD
    subgraph Host["Host"]
        direction TB

        subgraph Consumers["containerd instances"]
            direction TB
            CtrP["containerd P"]
            CtrC1["containerd C1"]
            CtrC2["containerd C2 (in a container)"]
        end

        subgraph Daemon["containerd-content"]
            direction TB

            subgraph Endpoints["Endpoints (tonic servers)"]
                direction TB
                EpRoot["root: Content + Admin"]
                EpP["P: Content + Admin"]
                EpC1["C1: Content"]
                EpC2["C2: Content"]
            end

            subgraph Core["Store core"]
                direction TB
                Views["Views and holders"]
                Ingest["Ingest manager"]
                Gc["GC: pending, cleanup, drainer"]
                Index["Index (redb)"]
            end
        end

        subgraph Disk["State directory (one filesystem)"]
            direction TB
            Blobs["blobs/sha256 (global)"]
            Tree["root/endpoints/... (views, hardlinks)"]
        end
    end

    CtrP -->|content grpc| EpP
    CtrC1 -->|content grpc| EpC1
    CtrC2 -->|content grpc| EpC2
    CtrP -->|direct read| Tree
    CtrC2 -->|direct read, bind mount| Tree
    EpRoot -->|serves| Views
    EpP -->|serves| Views
    EpC1 -->|serves| Views
    EpC2 -->|serves| Views
    Views -->|updates| Index
    Ingest -->|publishes| Blobs
    Views -->|hardlinks| Tree
    Gc -->|unlinks| Blobs
    Tree -->|links to| Blobs

    %% Styles: containers
    style Host fill:#E5F2FC,stroke:#1D63ED,color:#00084D
    style Daemon fill:#f0f7ff,stroke:#7aaede,color:#00084D
    style Endpoints fill:#f8fbff,stroke:#9fc5e8,color:#00084D
    style Core fill:#f8fbff,stroke:#9fc5e8,color:#00084D
    style Consumers fill:#f0faf4,stroke:#86c5a0,color:#00084D
    style Disk fill:#f8fbff,stroke:#9fc5e8,color:#00084D

    %% Styles: consumers
    style CtrP fill:#e0f2e6,stroke:#6db88a,color:#384D54
    style CtrC1 fill:#e0f2e6,stroke:#6db88a,color:#384D54
    style CtrC2 fill:#e0f2e6,stroke:#6db88a,color:#384D54

    %% Styles: interfaces
    style EpRoot fill:#fff,stroke:#0DB7ED,color:#384D54
    style EpP fill:#fff,stroke:#0DB7ED,color:#384D54
    style EpC1 fill:#fff,stroke:#0DB7ED,color:#384D54
    style EpC2 fill:#fff,stroke:#0DB7ED,color:#384D54

    %% Styles: implementation
    style Views fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Ingest fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Gc fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Index fill:#E5F2FC,stroke:#0DB7ED,color:#384D54

    %% Styles: infrastructure
    style Blobs fill:#E5F2FC,stroke:#1D63ED,color:#00084D
    style Tree fill:#E5F2FC,stroke:#1D63ED,color:#00084D
```

- **One process owns the state directory.** It takes an exclusive `flock` on
  `<state>/lock` at startup.
- **Each endpoint is a tonic server** on its own `UnixListener`, bound to one
  view. The Content implementation knows its endpoint from the server
  instance and needs no per-request identity.
- **Blocking work runs on a dedicated pool.** Filesystem work runs in
  `spawn_blocking` closures, one closure per logical operation. No lock is
  ever held across an `.await`.

### In another process

The store also runs inside containerd, as a content plugin in a shared
library, through the ABI of [plugin-abi.md](plugin-abi.md). The library
provides one plugin, `io.containerd.content.v1.shared`. containerd
initializes it with the store's directory and options, connects to it over
socket pairs, and closes it at shutdown. containerd's content proxy takes the
host's end of a connection, and reads committed content from the blobs
directory the plugin exports. A connection's target is the path of the
endpoint it serves; "" is the root endpoint, which serves the Admin API, so
endpoints are created as in the daemon.

- **One implementation.** The TTRPC services translate to the gRPC services'
  messages and call them. Write and read data pass between the two without a
  copy. The Admin API runs on a `Host`, which the daemon and the plugin both
  implement.
- **Connections** end when containerd closes its end, when their endpoint is
  torn down, or when the plugin is closed.
- **Message size.** A TTRPC message is limited to 4 MiB. containerd's content
  proxy writes in chunks of up to 8 MiB, and its `Close` after `Commit` closes
  the stream a second time, which TTRPC reports as an error. containerd's
  client for the plugin wraps the proxy's writers: it passes on chunks of at
  most 4 MiB less 64 KiB, and its `Close` after `Commit` does nothing.

In this mode the store belongs to one containerd. Sharing a store between
containerd instances uses the daemon.

## 5. On-disk layout

Everything lives on one filesystem. Hardlinks and `rename` require it, and the
daemon checks it at startup by comparing `st_dev`.

```
<state>/
  lock                                   flock, one daemon per state dir
  index.redb                             index (§6)
  blobs/sha256/<hex>                     global blob store, mode 0444
  root/                                  root endpoint (a view)
    endpoint.json                        endpoint record
    blobs/sha256/<hex>                   hardlinks: this endpoint's content
    labels/sha256/<hex>                  this endpoint's labels for a blob, JSON
    ingest/<sha256(ref)>/                one directory per open ingest
      ref  data  total  startedat  updatedat
    endpoints/
      <id>/                              child endpoint, same layout, recursive
        endpoint.json
        blobs/sha256/<hex>
        labels/sha256/<hex>
        ingest/...
        endpoints/<id>/...
  trash/<generation>/                    removed ingests and subtrees awaiting cleanup
```

### Rules

**Blobs**
- **The global store is the only place blobs are created.** A blob is
  published by `rename` from an ingest directory, and made read-only
  afterwards.
- **A view is a set of hardlinks.** Holding a blob means having a link to it.
  A view's `blobs/` directory is in containerd's local-store layout
  (`<blobs>/<alg>/<hex>`), and `exports.blobs` for an endpoint is that
  directory.
- **A deleted blob leaves the view at once.** containerd opens blobs in
  `exports.blobs` without asking the store first, so `Delete` removes the
  view's link before it returns (§10.2).
- **Link count is the refcount.** A global blob's `st_nlink` minus 1 is the
  number of holders, counting trash links while they last. **Only the
  filesystem decides whether a blob may be deleted** (§10). The index is never
  what decides.

**Labels**
- **Labels belong to a holding.** An endpoint's labels for a blob are a JSON
  object with sorted keys in `labels/sha256/<hex>`, present only when there
  are labels. Content taken from scope arrives without labels.
- **Label files are written atomically and synced**, as durable as the link
  they describe: written to a temporary file, synced, renamed into place,
  and the directory synced.
- **A label file never outlives its link at runtime.** The rebuild after a
  crash removes label files without a link, and temporary files.

**Ingests**
- Ingest directories are named by `sha256(ref)` and hold the files of
  containerd's local store. `startedat` and `updatedat` hold nanoseconds
  since the epoch, and `updatedat` is written when a writer closes:
  filesystem timestamps are too coarse to report the time of the last write.

**Endpoint IDs and paths**
- IDs match `[A-Za-z0-9][A-Za-z0-9_.-]{0,63}`.
- An endpoint's path is the list of IDs from the root, written `a/b/c`. The
  root endpoint's path is empty.
- Children live under `endpoints/`. An ID can then never collide with
  `blobs`, `labels`, `ingest` or `endpoint.json`.
- Nesting depth is limited, 8 by default, which keeps filesystem paths well
  under `PATH_MAX`.

**Sockets and trash**
- Sockets are not in the tree because a socket path can be at most 108 bytes.
  They go at an explicit path given at creation, or by default at
  `<run>/<hex(sha256(path))[..16]>.sock`.
- `trash/` holds renamed directories until cleanup removes them. A `rename` is
  O(1) and removes a whole subtree or ingest from view immediately.

### `endpoint.json`

```json
{
  "id": "c1",
  "policy": "shared",
  "admin": false,
  "address": "/run/containerd-content/3f2a9c0d1e4b5a67.sock",
  "mode": 432,
  "uid": 0,
  "gid": 0,
  "limit_bytes": 10737418240,
  "limit_ingests": 256,
  "labels": {},
  "created_at": "2026-09-28T12:00:00Z"
}
```

- The record is written atomically (a tmp file, then `rename`, then an fsync
  of the directory).
- An endpoint exists if and only if its `endpoint.json` exists. Startup walks
  the tree and binds a socket for every record (§12).

## 6. The index

The index speeds up lookups, accounting and GC. **It is never what decides
whether a blob may be deleted.** It uses [redb](https://github.com/cberner/redb),
a pure Rust, ACID key-value store.

### Tables

| Table | Key → value | Used by |
|---|---|---|
| `blobs` | `digest` → `{size, created_at, holders: u32}` | `Info` without a `stat`, and accounting |
| `holdings` | `(holder_id, digest)` → `{updated_at}`: when linked, or when its labels last changed | `Walk` (range scan), teardown |
| `labels` | `(holder_id, digest)` → encoded labels, for holdings with labels | `Info` and `Walk` without reading label files |
| `holders_of` | `(digest, holder_id)` → `()` | scope checks (§8), exclusive-bytes accounting |
| `holders` | `holder_id` → `{bytes, exclusive_bytes, blob_count}` | `Usage`, loading size accounting (§11.2) |
| `meta` | key → value | format version (2), clean-shutdown flag |

`holder_id` is a `u64` assigned at creation, recorded in `endpoint.json` and
never reused. The endpoint tree (id → parent, children, policy) is kept in
memory, loaded from the `endpoint.json` records at startup.

### Accounting

- `bytes` is the size of everything a holder links.
- `exclusive_bytes` is the part only that holder links, which is exactly what
  removing that holder would free.
- Both are updated when links change:
  - **Holder count 0 → 1:** add `size` to the new holder's `exclusive_bytes`.
  - **1 → 2:** subtract `size` from the previous sole holder's
    `exclusive_bytes`. `holders_of` finds that holder.
  - **2 → 1:** add `size` to the remaining holder's `exclusive_bytes`.
  - **1 → 0:** subtract it, and queue the digest for removal (§10).

### Durability

- **Every write uses `Durability::None`.** It commits with no fsync, in the
  calling thread right after the filesystem change it records; redb
  serialises write transactions itself.
- **Checkpoints are durable.** A durable commit (`Durability::Immediate`)
  runs every 5 seconds while the index is dirty, and on clean shutdown.
- **Clean-shutdown flag:** set by the last checkpoint on a clean shutdown and
  cleared by the first write after startup.
- **After a crash the index is rebuilt.** redb rolls back to its last durable
  commit. After an unclean shutdown the index may not match the
  filesystem, and it is rebuilt from the filesystem (§12): links, sizes and
  label files. An index of another format version is rebuilt the same way.
- **Labels are copies.** The label files are the authority; losing the
  index loses no labels.
- **The index adds no fsync** to Write, Commit or Delete.

## 7. Content API semantics

The Content API is `containerd.services.content.v1.Content`. Each endpoint
serves it over its own view, V below.

| RPC | Behaviour |
|---|---|
| `Info(d)` | If V holds `d`, return `{digest, size, created_at, updated_at, labels}` from the index. Otherwise, under `shared` policy, apply the scope rule (§8); under `isolated`, return NotFound. Taking a blob from scope is charged against V's limits; over a limit it returns ResourceExhausted (§11.3). |
| `Update(info, fieldpaths)` | Changes V's labels for `d`, as containerd's local store with a label store does. No field paths, or `labels`, replaces every label; `labels.<key>` sets one label, and removes it when `info` has no value for it. Other paths are InvalidArgument. Sets `updated_at` to now. A blob V does not hold is taken from scope first, as `Info` does, otherwise NotFound. |
| `List(filters)` | Range scan `holdings(V, *)` and stream `Info`s, with labels, in batches of 100, keeping those the filters match (below). |
| `Delete(d)` | Logical delete (§10.2). NotFound if V does not hold `d`. |
| `Read(d, offset, size)` | V must hold `d`, otherwise NotFound. Stream `pread` chunks of 1 MiB with offsets relative to `offset`. `offset > size`: OutOfRange. `size == 0`, or a range running past the end, means read to the end. |
| `Status(ref)` | Status of V's ingest `ref`: `{ref, offset, total, started_at, updated_at}`. `expected` is not set. NotFound if there is no such ingest. |
| `ListStatuses(filters)` | Every ingest of V the filters match, on its `ref`. |
| `Write` (stream) | Described below. Written bytes and new ingests are charged against V's limits (§11.3). |
| `Commit` labels | A new holding gets the commit's labels. Content V already holds returns AlreadyExists and keeps its labels, as containerd's local store does. |
| `Abort(ref)` | Rename V's ingest directory into `trash/`; it is removed at the next cleanup. NotFound if there is no such ingest. Does not wait for the ingest lock, matching containerd. |
| `Cleanup` | Synchronous physical removal (§10.3). |

Labels are checked as containerd checks them: a label's key and value
together take at most 4096 bytes. A holding has at most 256 labels, a limit
containerd does not set: it bounds what an endpoint keeps about each blob to
1 MiB, since labels are not charged against size limits. Either check
failing returns InvalidArgument.

**Filters** use containerd's syntax (`pkg/filters`), ported in
`src/filters.rs`: comma-separated selectors that must all match, each a
field path with an optional `==`, `!=` or `~=` and a value, and any of
several filters may match. Content has `digest` and `labels.<key>`; ingests
have `ref`. A filter that does not parse returns InvalidArgument.
Regular expressions use the `regex` crate, whose syntax is close to Go's;
both run in linear time. As in containerd, one that does not compile
matches nothing. Filtering reads every holding from the index; the index
has no lookup by label.

### Write

The state machine follows containerd's content server.

1. **First message.** `ref` is required, otherwise InvalidArgument. Take the
   ingest lock `(V, ref)`; if it is already held, return Unavailable, which
   containerd retries. Open or resume the ingest:
   - A resume reads `data` to rebuild the hash state and the offset.
   - A stored `total` that conflicts with the requested one fails the resume,
     and the ingest is recreated.
   - A new ingest is counted against `limit_ingests`, and a `total` that
     cannot fit in the remaining size limit fails with ResourceExhausted
     (§11.3).
2. **Every message** gets a response with `action`, the absolute `offset`,
   `total`, `started_at`, `updated_at` and the **running `digest`**.
3. **`expected` set.** If this endpoint's `Info(expected)` succeeds, close the
   writer, abort the ingest and return AlreadyExists. This includes taking the
   blob from scope under `shared` (§8), as it does for metadata.
4. **`total > 0`** updates the stored total.
5. **STAT** changes nothing.
6. **WRITE.**
   - An `offset` other than 0 that does not match the current offset:
     OutOfRange.
   - `offset == 0` with a non-empty ingest: truncate to 0 and reset the hash.
   - Charge `len(data)` against the limits (§11.3); over a limit, return
     ResourceExhausted without writing.
   - Then `pwrite` the data and update the hash.
7. **COMMIT.** Apply any data exactly as WRITE does, then commit:
   1. fsync `data`.
   2. Check the size against `total`: FailedPrecondition on mismatch.
   3. Finalise the digest and check it against `expected`: FailedPrecondition
      on mismatch.
   4. Under the digest lock (§9):
      - If the global blob exists, drop `data`: the new data hashed to the
        same digest, and the existing blob was checked when it was committed.
      - Otherwise `rename` `data` to `blobs/sha256/<hex>`, `fchmod` it to
        0444, and fsync `blobs/sha256/`.
      - Then `linkat` it into V; EEXIST is fine. Fsync V's
        `blobs/sha256/`.
      - Update the index: add the holding, and remove the digest from
        `pending` if it was there.
   5. Remove the ingest directory and release the lock.
   6. Return the digest. If V already held the blob, return
      **AlreadyExists** instead, as containerd's local store does. A stored
      blob V did not hold is new content to V, whether another endpoint
      holds it or it was deleted and awaits cleanup (§10.1).
8. **Stream end without COMMIT.** Release the lock and leave the ingest in
   place so it can be resumed.

Each server accepts and sends messages of up to 16 MiB: containerd's proxy
writes in chunks of up to 8 MiB, above tonic's 4 MiB default.

Errors map to the gRPC codes of the same names, as containerd expects:
NotFound, AlreadyExists, FailedPrecondition, Unavailable, OutOfRange,
InvalidArgument and ResourceExhausted.

Only truncation to 0 is supported. Hash state is not persisted: a resume
re-hashes `data`, as containerd does.

### Digests

Only sha256 digests are accepted. A malformed digest, or one using another
algorithm, returns InvalidArgument.

## 8. Sharing

### The scope rule

When endpoint E, under `shared` policy, asks for a blob `d` that its view
does not hold:

```
for h in holders_of(d):                 // index range scan, usually a handful of entries
    if h == parent(E): hit
    if is_ancestor(E, h): hit           // walk h's parent chain in memory, O(depth)
if hit: link d into E's view (under the digest lock) and return Info
else:   NotFound
```

- Taking a blob from scope creates a real holding. The blob is now E's, and
  it is protected by E's reference.
- If containerd never commits the ingest (it failed, or the client went
  away), containerd's next GC runs `Walk` on E and `Delete`s the unknown blob,
  which removes the holding again. Nothing leaks.

Under `isolated` policy, `Info` never looks beyond the view. In both
policies, a full upload of a blob that already exists anywhere reuses the
stored copy at `Commit` (§7): the upload proves the client has the content.
The commit succeeds as it does for new content.

### What each endpoint can take

Example tree: root → P → {C1 → G, C2}.

| Requester | Can take from | Cannot take from |
|---|---|---|
| P | root (parent), C1, C2, G (subtree) | none |
| C1 | P (parent), G (subtree) | root, C2 |
| C2 | P | root, C1, G |
| G | C1 | root, P, C2 |

Content flows down to children and up to the parent, never across the tree.
It moves further only when some endpoint actually takes it. For example, if P
takes `d` from C1, C2 can then take `d` from P.

### Matching containerd's policies

| containerd | Here |
|---|---|
| Namespace | Endpoint |
| `content_sharing_policy = "shared"` | Endpoint `policy = "shared"`, limited to the scope rule |
| `content_sharing_policy = "isolated"` | Endpoint `policy = "isolated"` |
| `containerd.io/namespace.shareable` label | Not needed. The tree defines who shares. |

**containerd itself must keep its default `content_sharing_policy = "shared"`.**
Otherwise its metadata layer never calls the backend's `Info` before writing
(§2). Sharing between namespaces inside one containerd is still handled by
containerd.

## 9. Concurrency

- **Digest locks.** A fixed array of 4096 `parking_lot::Mutex<()>` stripes,
  chosen by the first bytes of the digest. **Every operation that links,
  unlinks or publishes a blob holds its stripe** for the whole blocking
  closure:
  - commit publish and link
  - taking a blob from scope in `Info`
  - `Delete`
  - removal during cleanup
  - teardown unlinks

  This closes every race between linking and freeing.
- **Ingest locks.** An in-memory map keyed by `(holder_id, ref)`. Holding the
  lock is what makes a writer active. A second `Write` on the same key gets
  Unavailable.
- **Endpoint lifecycle.** A per-endpoint `RwLock`. RPCs take it shared.
  Teardown takes it exclusively after the server stops accepting connections.
- **Size accounting.** One mutex guards the size and ingest-count
  accounting for the tree (§11.2). It is held only for O(depth) arithmetic
  and never across I/O.
- **Index.** Each change commits its own redb write transaction in the
  calling thread, and redb serialises them. Readers use read transactions and
  never block on a writer.
- **Lock order.** Endpoint lifecycle, then ingest lock, then digest stripe,
  then accounting, then index. No operation takes two digest stripes at
  once; cleanup and teardown take them one digest at a time.

## 10. Garbage collection

### 10.1 Design

Space is reclaimed in two phases so that containerd's lock is held as briefly
as possible, while the space is still freed synchronously:

1. **Logical removal (`Delete`, `Abort`, teardown)** only removes links and
   renames directories. These calls run inside containerd's content lock
   (§2) and are kept cheap.
2. **Physical removal (`Cleanup`)** unlinks global blobs and empties trash.
   containerd sends it at the end of GC, after releasing its content lock
   (§2).

A background drainer runs the same physical removal for callers that never
send `Cleanup`. Blobs are always removed eventually; `Cleanup` is what makes
the removal synchronous.

There is no cache of unreferenced blobs. A blob with no holders is removed at
the next cleanup or drain.

The store keeps the contract of `Cleanup` in containerd's Content service.
Between a logical removal and its physical removal, it behaves as though the
space were already released:

- Deleted content is not returned by `Info`, `Read` or `List`.
- Content with a deleted digest may be written and committed again, as new
  content: a blob awaiting cleanup is not reported as existing, and `Cleanup`
  does not release the new content.
- Deleted content does not return after a restart or a failed `Cleanup`.

The contract leaves `Abort` out. The store treats an aborted ingest the same
way: it is not returned by `Status` or `ListStatuses`, its ref may be used
again, it does not return after a restart, and the next cleanup or drain
removes its data.

A containerd without `Cleanup` in its Content service never calls it. The
drainer then frees the space, and a synchronous delete can return up to the
drainer's maximum delay before the space is free.

```mermaid
graph TD
    CtrGc(["containerd GC"])
    CtrGc -->|walk + delete, under its content lock| Logical
    CtrGc -->|cleanup, after the lock is released| Physical

    subgraph Store["Store"]
        direction TB

        subgraph Logical["Logical removal"]
            direction TB
            Unlink["unlink view link"]
            Account["index: holders -1"]
            Enqueue["holders == 0: add to pending"]
        end

        subgraph Physical["Physical removal"]
            direction TB
            Recheck["lock digest, nlink == 1?"]
            Free["unlink global blob"]
            Trash["empty trash"]
        end

        Drainer["background drainer"]
    end

    Unlink -->|then| Account
    Account -->|then| Enqueue
    Enqueue -->|queued for| Recheck
    Recheck -->|yes| Free
    Recheck -->|then| Trash
    Drainer -->|debounced| Recheck

    %% Styles: containers
    style Store fill:#E5F2FC,stroke:#1D63ED,color:#00084D
    style Logical fill:#f8fbff,stroke:#9fc5e8,color:#00084D
    style Physical fill:#f8fbff,stroke:#9fc5e8,color:#00084D

    %% Styles: nodes
    style CtrGc fill:#fff,stroke:#1D63ED,color:#00084D
    style Unlink fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Account fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Enqueue fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Recheck fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Free fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Trash fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
    style Drainer fill:#E5F2FC,stroke:#0DB7ED,color:#384D54
```

### 10.2 Logical removal

**`Delete(V, d)`**
1. Take the stripe for `d`.
2. `unlinkat(V/blobs/sha256/<hex>)`. ENOENT: return NotFound.
3. fsync `V/blobs/sha256/`.
4. `unlinkat(V/labels/sha256/<hex>)`, and when it existed, fsync
   `V/labels/sha256/`. After the link, so a crash can leave labels without a
   link, which the rebuild removes, but never a link without its labels.
5. Index: remove `(V, d)` and `(d, V)`, lower `blobs[d].holders`, and update
   accounting (§6). If `holders` reaches 0, add `d` to `pending`.
6. Release the stripe.

Cost: one `unlinkat`, one directory fsync and one non-durable index write,
and a second `unlinkat` and fsync for content with labels.
The fsync keeps deleted content from returning after a restart (§10.1).
Without it a crash could restore the link, and containerd would read the blob
through `exports.blobs` while its metadata no longer references it.

**`Abort(V, ref)`**: `renameat` the ingest directory into
`trash/<generation>`, fsync the ingest directory's parent, then record the
trash entry in memory. The fsync keeps an aborted ingest from returning after
a restart, for the same reason.

**Ingest expiry.** An ingest whose `updatedat` is older than `ingest_expiry`
(24h by default, matching containerd) and which is not locked is aborted by
the drainer. This is a backstop: containerd's GC normally aborts unknown
ingests itself.

### 10.3 Physical removal: `Cleanup`

`Cleanup` on any endpoint:

1. Note `barrier = pending.last_seq` and the current trash generation.
2. Drain every pending entry with `seq <= barrier`, in parallel on the
   blocking pool (4 workers by default). For each digest `d`:
   1. Take the stripe for `d`.
   2. If `blobs[d].holders > 0`, someone linked `d` again: drop the pending
      entry and move on.
   3. `fstatat(blobs/sha256/<hex>)`. If `st_nlink == 1`, `unlinkat` it,
      remove `blobs[d]` and remove the pending entry. If `st_nlink > 1`, a
      concurrent teardown still has a link to it in trash: keep the entry,
      and that teardown's own drain removes it.
   4. Release the stripe.
3. Remove every trash generation up to the one noted in step 1. These are
   aborted ingests, and subtrees whose links teardown has already removed.
4. Return once everything up to the barrier is done.

Notes:

- **Concurrent `Cleanup` calls share the work.** Each waits only for its own
  barrier.
- **`Cleanup` from any endpoint drains the whole queue.** The queue is global
  and draining it is cheap. Draining all of it guarantees the calling
  endpoint's entries are done.
- **No fsyncs.** If a crash undoes a physical unlink, the rebuild finds the
  blob again with link count 1 and removes it (§12). Nothing can read it in
  the meantime, because no view links it.
- **Open files free their space on close.** A blob open through direct reads
  or the daemon's own RPC reads is freed by the filesystem only when the last
  descriptor closes. Open blobs are not tracked: `pending_close_bytes` in
  `Usage` is always 0.

### 10.4 Background drainer

- The drainer runs the same drain as `Cleanup` with no barrier.
- **Triggers:** 1s after the last logical removal (debounce), or 10s after
  the oldest pending entry was added, whichever comes first. Both are
  configurable.
- The debounce keeps it out of the way while containerd's GC is sending a
  burst of `Delete`s.
- It also enforces ingest expiry.

### 10.5 Endpoint teardown

`DeleteEndpoint(path)`:

1. Stop the servers in the subtree, deepest first:
   - stop accepting connections
   - cancel in-flight streams after `drain_timeout` (5s by default)
   - unlink the socket file
   - take the endpoint's lifecycle lock exclusively
2. `renameat` the endpoint's directory into `trash/<generation>`. The
   endpoint and its subtree are gone from the tree at once, in O(1).
3. For each holder in the subtree, and for each of its holdings (from the
   index): take the stripe, `unlinkat` the link in trash, update the index and
   accounting, and add the digest to `pending` when `holders` reaches 0.
   Remove the subtree's size and ingest charges from the removed endpoint's
   ancestors (§11.2).
4. Unless `async` was requested, run `Cleanup` and return `{freed_bytes}`.

The view links share an inode with the global blob. Removing them frees no
space by itself. Only digests reaching zero holders free space, and `Usage`
reports that amount ahead of time as `exclusive_bytes`.

### 10.6 Disk-full behaviour

Removal must work when the disk is full, which is exactly when it is needed.

- The steps that free space are unlinks and renames, which need no free
  blocks.
- A redb write can fail with ENOSPC. If an index write fails, the operation
  still completes on the filesystem, which decides deletions anyway. The index
  is then marked untrusted and rebuilt at the next start (§12).
- While the index is untrusted, `Delete` finds a zero-holder blob with
  `fstatat` on the global blob (`st_nlink == 1`).

## 11. Size limits

An endpoint handed to a container must not let that container fill the host's
disk. Each endpoint can therefore carry a size limit covering its whole
subtree. Everything added anywhere in the subtree is charged its size against
the endpoint and every ancestor, and an addition that would exceed any limit
on that chain fails with ResourceExhausted.

### 11.1 What is charged

| Item | Charge | Released |
|---|---|---|
| A holding, i.e. a blob linked into a view | The blob's size, whether the blob was committed, taken from scope, or already stored on disk | When the link is removed: `Delete` or teardown |
| An ingest | The bytes written so far | On truncation, and when the ingest's data is removed from disk: `Commit`, or the cleanup after `Abort` |

- **Each holding is charged separately.** Two endpoints in one subtree holding
  the same blob are charged twice against their common ancestors. This keeps
  accounting O(depth) per change, with no per-subtree digest tracking, and it
  never under-counts: whatever a subtree pins, it pays for. Within one
  endpoint a blob is charged once because a view holds a blob at most once.
- **Content taken from scope is charged** even though it adds no data to
  disk. Holding it pins it: the parent may delete its own reference, and the
  blob then stays on disk only because of the child.
- **Not charged:** the index, directory entries, `endpoint.json`, and the
  small per-ingest metadata files. Ingest counts are limited separately
  (§11.4).

### 11.2 Accounting

Each endpoint has, in memory:

- `limit`: its configured limit in bytes, 0 for none.
- `used`: the charges of the endpoint's own holdings and ingests.
- `subtree_used`: `used` plus the `subtree_used` of every child.

**Charging `n` bytes to endpoint E** checks every endpoint A on the path from
E to the root: `A.limit == 0 || A.subtree_used + n <= A.limit`. If every check
passes, `n` is added to `E.used` and to `subtree_used` along the path. If any
check fails, nothing changes and the operation fails with ResourceExhausted.

**Releasing** subtracts along the same path and cannot fail.

**Locking.** The check-and-add runs under one accounting mutex for the whole
tree. The critical section is O(depth) integer arithmetic.

**Persistence.** None is needed. `used` is rebuilt at startup from the
index's per-holder `bytes` and the sizes of ingest `data` files, and
`subtree_used` is summed bottom-up. Limits are persisted in `endpoint.json`.

### 11.3 Where limits are enforced

| Operation | Charge | When over the limit |
|---|---|---|
| `Write`, first message with `total` | A check only: does `total - offset` fit? Nothing is reserved. | ResourceExhausted before any data is accepted. Under containerd this surfaces from `Writer()`, and a pull fails before any layer data is sent. |
| `Write`, WRITE chunk | `len(data)`, charged before the `pwrite` | ResourceExhausted. The chunk is not written, and the ingest stays resumable. |
| `Write`, truncate to 0 | Releases the written bytes | n/a |
| `Commit` | The ingest's charge becomes a holding charge of the same size, which `Commit` has already verified. If the endpoint already held the blob, the ingest's charge is only released. | Cannot fail |
| `Info` taking a blob from scope | The blob's size | ResourceExhausted. containerd's metadata layer ignores errors from this `Info` call and falls back to a full upload, which then fails the same way. The pull fails with ResourceExhausted. |
| `Delete` | Releases the blob's size | n/a |
| `Abort` | Releases the ingest's bytes when cleanup removes its data from disk | n/a |
| Teardown | Releases everything the subtree held and wrote, from the removed endpoint's ancestors | n/a |

Notes:

- **Concurrent ingests are not reserved.** Two ingests can each pass the
  check on their first message and one then fails part way through. This
  avoids holding reservations for clients that never finish. The limit itself
  is never exceeded because every chunk is charged before it is written.
- **Delete releases at logical removal.** A blob's charge is released when
  its link is removed, but its data may stay on disk until `Cleanup` or the
  drainer runs (§10). That gap is at most the drainer's maximum delay, 10s by
  default. Ingest data, which the endpoint wrote itself, stays charged until
  it is gone from disk.
- **Failed pulls release on GC.** A pull that hits the limit leaves a
  resumable ingest charged to the endpoint. containerd's pulls run under a
  lease, and when that lease is removed containerd's GC aborts the ingest,
  which releases the charge. Ingests without a lease are aborted by the 24h
  expiry (§10.2).

### 11.4 Ingest count limit

Size limits do not stop a client from opening many tiny ingests, each costing
a directory and up to five files. Each endpoint also has `limit_ingests`
covering its subtree, counted the same way as bytes. Opening a new ingest
over the limit fails with ResourceExhausted. Resuming an existing ingest is
always allowed. The default for endpoints created through the Admin API is
256; 0 means no limit.

### 11.5 Managing limits

- **Set at creation:** `CreateEndpoint` takes `limit_bytes` and
  `limit_ingests`.
- **Changed later:** `UpdateEndpoint` sets them on a strict descendant (§13).
  An endpoint can never change its own limits because those are set by
  whoever manages its parent.
- **Lowering a limit below current usage is allowed.** Nothing is evicted;
  further charges fail until usage drops below the new limit.
- **A child's limit may exceed its parent's.** It just has no effect beyond
  the parent's. What an endpoint can actually add is the minimum, over the
  path to the root, of `limit - subtree_used`.
- **Root limit:** `--root-limit-bytes` sets a limit on the root endpoint,
  which caps the whole store.
- **Free-space floor:** `--min-free-bytes` makes every charge also fail when
  the filesystem's free space, from `statvfs` cached for one second, is below
  the floor. This protects the host even where no limit is set.

### 11.6 Visibility

- **Errors do not reveal ancestors.** A ResourceExhausted error says a
  content size limit was exceeded, not which ancestor's limit or by how
  much.
- **`Usage` reports an endpoint's own subtree:** `limit_bytes`,
  `subtree_used_bytes`, and `available_bytes`, which is the minimum over the
  path described above. `available_bytes` may be lower than the endpoint's
  own headroom because of an ancestor's limit. That reveals no more than a
  failed write would.

### 11.7 After a crash

Accounting is rebuilt along with the index (§12). Every change returns
Unavailable until the rebuild ends, and containerd retries Unavailable when
opening a writer.

## 12. Crash consistency and recovery

### Order of operations

| Operation | Order | Crash in between leaves |
|---|---|---|
| Open an ingest | mkdir → write `startedat`, `total`, `data` → write `ref` by rename, none synced | An ingest without a `ref`, or with a `ref` the crash emptied. The rebuild removes it; the client did not see it committed and writes it again. |
| Commit | fsync data → rename to global → fsync dir → write label file, synced, when there are labels → link to view → fsync view dir → index → remove ingest | A global blob with no view link and link count 1, and labels without a link. The rebuild treats the blob as pending and removes the labels. The client did not see success and retries. |
| Update labels | write label file, synced → index | The old labels or the new ones, from the file. |
| Take from scope | link → index | A link the index lacks. The rebuild adds it, and containerd's GC deletes it if unused. |
| Delete | unlink → fsync view dir → unlink label file → fsync label dir → index | Either the link is still present with its labels, and the client did not see success, or it is durably gone and the rebuild removes any labels left and settles the index. |
| Abort | rename into trash → fsync parent | Trash is emptied at startup. |
| Teardown | stop → rename into trash → unlink links → cleanup | Trash is emptied at startup, and its blobs with link count 1 become pending. |
| Create endpoint | mkdir, syncing each new directory's parent → write `endpoint.json` → index → bind | A directory without `endpoint.json` is moved to trash at startup. |

Blob publication and view links are fsynced because containerd records the
content once `Commit` returns, and a lost link would leave it pointing at
content the store does not have. Logical removals are fsynced because deleted
content and aborted ingests must not return after a restart (§10.1). Label
files are fsynced because they exist nowhere else. The index is not fsynced
because the filesystem is always the authority.

### Startup

1. Take the `flock`. Check that everything is on one filesystem.
2. Empty `trash/`.
3. Walk the endpoint tree:
   - Move directories without `endpoint.json` to trash, and empty it.
   - Unlink stale socket files and bind every endpoint. Endpoints serve
     immediately.
4. **Clean shutdown flag set, or a new state directory:** load the size
   accounting from the index and run in normal mode.
5. **Unclean shutdown:** start in **degraded mode** and rebuild in the
   background, in one pass:
   1. Remove ingests without an intact `ref` file, one whose sha256 names
      the ingest directory, links whose blob is gone, and label files
      without a link.
   2. Read each holder's `blobs/sha256/` and `fstat` each linked blob, and
      read its label files, to rebuild `holdings`, `holders_of`, `labels`,
      holder counts and accounting. A labeled holding's `updated_at` is its
      label file's mtime; other holdings' is the blob's mtime.
   3. Remove stored blobs with link count 1.
   4. Load the size accounting and leave degraded mode.

The removal queue is kept in memory only. A clean shutdown drains it; after a
crash, step 3 removes what it held.

### Degraded mode

Reads are served while the index is untrusted. Changes are not, because they
could be neither recorded in the index nor charged. The rebuild reads every
view, O(blobs + links), and changes wait for it.

| RPC | In degraded mode |
|---|---|
| `Info` / `Read` | `fstatat` on the view link |
| `List` / `Walk` | Read the view directory and `fstatat` each entry |
| `Status` / `ListStatuses` | Unchanged, they read the ingest directories |
| Scope check | Skipped: content is not taken from scope, and is uploaded instead |
| `Write`, `Delete`, `Abort`, creating, updating and removing endpoints | Unavailable. containerd retries Unavailable when opening a writer; its GC fails and runs again. |
| `Cleanup` | Drains the in-memory queue, which is empty until the rebuild ends |
| `Usage` | Unavailable |

When an index write fails at runtime, lookups fall back to the filesystem in
the same way until the next start rebuilds the index; changes keep working,
as the size accounting is kept in memory and does not depend on the index.

## 13. Admin API

The Admin API is served on the same socket as the Content API when the
endpoint has `admin = true`. The root endpoint always does. It is the gRPC
service `containerd.contentstore.admin.v1.Admin`, defined in
[`proto/contentstore/admin/v1/admin.proto`](../proto/contentstore/admin/v1/admin.proto).

| RPC | Behaviour |
|---|---|
| `CreateEndpoint` | Creates an endpoint at a path below the caller, whose parents exist. Sets its policy, whether it serves Admin, its socket path, mode, owner and group, its labels and its limits (§11.5). An empty socket path picks one under the daemon's run directory. An unset `limit_ingests` uses the daemon default. |
| `DeleteEndpoint` | Tears down an endpoint and everything below it (§10.5), and returns `freed_bytes`. With `async`, returns after the logical removal and leaves the physical removal to the drainer. |
| `GetEndpoint` | Returns an endpoint's record, with `blobs`, the path of its view's `blobs/` directory. |
| `UpdateEndpoint` | Changes an endpoint's limits (§11.5). Unset fields are unchanged, and 0 removes a limit. |
| `ListEndpoints` | Lists the caller's subtree, or the subtree at a path. |
| `Usage` | Reports an endpoint's blob count, `held_bytes`, `exclusive_bytes` (what tearing it down would free), `shared_bytes` and `ingest_bytes`, summed over its subtree on request, and its subtree's size accounting (§11.6). |

- **Paths are relative to the calling endpoint,** so an Admin endpoint can
  only name its own subtree. Parent links (`..`) are not part of the syntax,
  and the empty path means the caller itself.
- **Create** only targets strict descendants. An Admin endpoint may create
  children that also have Admin.
- **Delete** only targets strict descendants. An endpoint cannot delete
  itself or any ancestor.
- **Update** only targets strict descendants. An endpoint cannot change its
  own limits or any ancestor's. A container therefore cannot raise the limit
  it was given.
- **Access control is the socket file's mode and owner.** Admin requests are
  not authenticated in v1 (§16).
- **`blobs`** in an endpoint's record is the daemon's own path to the view's
  `blobs/` directory. When it is bind-mounted into a container, the operator
  sets `exports.blobs` to the path the container sees.

## 14. Direct reads

containerd reads committed blobs from the endpoint's view, without a round
trip to the store.

- **What the store provides:** every endpoint's view has a `blobs/` directory
  in containerd's local layout, `<blobs>/sha256/<hex>`. A blob only appears
  there after it is complete and published (rename, then link), and leaves it
  as soon as the endpoint deletes it.
- **What containerd does:** the proxy plugin's `exports.blobs` names that
  directory. For a `ReaderAt`, containerd's content proxy opens
  `<blobs>/<alg>/<encoded>` without asking the store first: its metadata
  layer has already decided the namespace may read the content. When the file
  is missing or unusable, it asks the store for `Info` and reads over the
  API. Under `shared` policy that `Info` can take the blob from scope (§8). A
  containerd without support for `exports.blobs` reads every blob over the
  API.
- **Across mount namespaces:** bind-mount the endpoint's `blobs/` directory
  together with its socket, and set `exports.blobs` to the path inside the
  container. The container sees only its own view's blobs, read-only, and
  none of the store's ingests (§16).

## 15. Crate

One crate, `containerd-content`, holds the bindings, the store, the daemon
binary and the library.

The bindings are public, for other content stores written in Rust, and are
shaped like `containerd-snapshots`. A store implements the `ContentStore` and
`ContentWriter` traits (`src/lib.rs`), and `server()` serves it as a tonic
service. A store that defers removal releases deleted content in
`ContentStore::cleanup`, which serves the Content service's `Cleanup`.

**The `Wrapper` owns the protocol.** A store only implements the storage. The
`Wrapper` handles:

- the write state machine of §7: offset checks, truncating on `offset == 0`,
  the `expected` pre-check through `info`, the running digest in every
  response
- read chunking
- `List` batching
- proto conversion

## 16. Security model

- **The unit of trust is the endpoint.** Whoever can connect to an
  endpoint's socket can use everything that endpoint exposes. Socket mode,
  owner and group are set at creation.
- **`shared` policy lets anyone who knows a digest get that content, within
  scope.** Hold the digest of a blob in your parent or subtree, and you can
  take it without proving you have the bytes. This is the same property as
  containerd's `shared` namespace policy. Use `isolated` for endpoints handed
  to untrusted consumers: they then have to upload the full content, and
  learn nothing except whether the upload succeeds.
- **What the filesystem exposes is the endpoint's own content.** A
  bind-mounted `blobs/` directory contains only the blobs the endpoint holds.
  It does not contain ingests, the subtree, the parent, siblings or the
  global store.
- **Files are read-only.** Blobs are 0444 and owned by the daemon user.
  Hardlinks share the inode, and every view sees the same permissions.
  Consumers need read access to the view path.
- **Admin is limited to the caller's subtree.** Admin requests are not
  authenticated beyond socket access in v1.
- **Disk use is bounded by limits.** Give an endpoint handed to an untrusted
  consumer a `limit_bytes` and keep the default `limit_ingests` (§11). Its
  whole subtree, including endpoints it creates itself, is then bounded
  because a child can never raise the limits it was given. `--min-free-bytes`
  additionally protects the host when limits are misconfigured. The store's
  own metadata (index entries, directories) is not charged, but it is bounded
  by the number of holdings and ingests, which the limits bound.
- **Digests are validated before they touch the filesystem.** Only lowercase
  64-character hex is ever used in a path, and refs are hashed before becoming
  directory names.

## 17. Cost of operations

| Path | Work |
|---|---|
| `Info` hit | One redb read transaction, on the RPC task: it takes about a microsecond, less than a handoff to the blocking pool |
| `Info` taken from scope | Index range scan (a few entries), O(depth) ancestor walk, one `linkat`, one non-durable index write |
| `Write` | `pwrite` plus sha256 update per chunk, on the blocking pool. sha2 uses SHA-NI or ARMv8 SHA extensions when available. |
| Opening an ingest | A directory and four small files, none synced |
| `Commit` | Three fsyncs (data, `blobs/`, the view directory) plus a rename, a link and an index write |
| `Commit` with labels | Two more fsyncs, for the label file and its directory |
| `Read` (RPC) | 1 MiB `pread` into a `Bytes` buffer, streamed. Direct reads avoid this path. |
| `Delete` | One `unlinkat`, one directory fsync and a non-durable index write |
| `Delete` with labels | One more `unlinkat` and fsync, for the label file |
| `Update` | Writes the label file, synced: two fsyncs, and a non-durable index write |
| `Walk` | Index range scan, no `stat` |
| `Cleanup` | Parallel `fstatat` + `unlinkat` per freed blob, no fsyncs |

## 18. Peer-to-peer

The holder model is what a peer-to-peer store builds on. A holder is a
directory of links with an id, link counts protect any blob a holder links,
and the index and accounting work per holder id. A peer holding would be a
holder outside the endpoint tree, keeping content for the peer network when
no local endpoint uses it. The store does not create peer holdings: transfer,
retention and their visibility to endpoints belong to a peer-to-peer design.
