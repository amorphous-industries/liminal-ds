# LiminalDS

LiminalDS is a distributed, append-only data store built on top of S3 or local filesystem storage. It provides versioned storage for structured (Arrow), JSON, and binary data, with first-class support for layering, deletion markers, and microsecond-precision versioning. Versioned payloads are append-only; Python, Rust and CLI callers can also maintain replaceable prefix labels.

## Table of Contents

- [Concepts](#concepts)
- [Storage Object Schema](#storage-object-schema)
  - [`objects/` prefix](#objects-prefix)
  - [`metadata/` prefix](#metadata-prefix)
  - [`data/` prefix](#data-prefix)
  - [`events/` prefix](#events-prefix)
  - [`staging/` prefix](#staging-prefix)

- [LDS URIs](#lds-uris)
- [LDS Timestamp Format](#lds-timestamp-format)
- [Metadata Document Format](#metadata-document-format)
- [Layering](#layering)
- [API](#api)
  - [Rust](#rust)
  - [Python](#python)
  - [Prefix labels](#prefix-labels)
  - [Method Reference](#method-reference)
  - [Hard Deletion (`liminal-ds-deleter`)](#hard-deletion-liminal-ds-deleter)
- [Operating a Root](#operating-a-root)
  - [S3 permissions](#s3-permissions)
- [Development](#development)

---

## Concepts

A **store** is rooted at an S3 location such as `s3://mybucket/myapp/foo` or an absolute local filesystem location such as `file:///abs/path`. All keys written by the store are relative to this root. Both backends use the same `data/`, `metadata/`, `objects/`, `events/` and `staging/` layout; local keys map to files beneath the root.

Local stores support local disks on Unix-like systems, not NFS or other network filesystems, and not Windows. Use a case-sensitive filesystem, or avoid names that differ only by case (including directory components).

Items are identified by a **name** (a string, which may contain `/` and `.` for pseudo-folder hierarchy and file extensions, e.g. `sensors/temperature/station42`, `models/classifier.json`) and a **version** (an LDS timestamp followed by `.` and a random UUIDv4 tail of 32 lowercase hex digits). Names must contain neither `.LDS`, which marks the boundary between a name and its version in the `objects/` key scheme, nor `.LABEL`, which is reserved for prefix labels. Names are limited to 187 UTF-8 bytes per `/`-separated segment and 512 UTF-8 bytes in total on every backend.

Every published version has three objects (files on the local backend), written in order:

1. **Data blob** — the raw payload, at `data/{tail}`.
2. **Metadata blob** — the JSON metadata document, at `metadata/{tail}`.
3. **Object index key** — the commit point (empty body), at `objects/{name}.{version}`.

If a failure occurs before the object index key is written, the version is invisible to ordinary reads and listings. Explicit stream readers can read durable staging before publication. Orphaned `data/` and `metadata/` objects can be cleaned up by a garbage collection process.

---

## Storage Object Schema

All keys below are relative to the store root (e.g. `s3://mybucket/myapp/foo/` or `file:///abs/path/`).

### `objects/` prefix

The `objects/` prefix is the **index** of the store. Every committed item version, deletion marker and prefix label is represented here. It is the source of truth for publication and logical deletion; ordinary reads and listings use it, while explicit stream APIs can also read unpublished staging.

| Key pattern | Description |
|---|---|
| `objects/{name}.{version}` | A live item version. The object body is empty (0-size commit point). The version's random tail names its metadata at `metadata/{tail}` and payload at `data/{tail}`. |
| `objects/{name}.{version}.DELETED` | A deletion marker for that exact version. The object body is empty. |
| `objects/{prefix without trailing slash}.LABEL.{label}` | A replaceable label on exactly `{prefix}`. Size 0 means present; any other size means removed (LDS writes `DELETED`). |

**Key design details:**

- `{name}` may contain `/` and `.` (e.g. `sensors/temperature/station42`, `model.json`) but must not contain `.LDS` or `.LABEL`.
- `{version}` is a fixed-width timestamp and random tail (see [LDS Timestamp Format](#lds-timestamp-format)). Versions order by timestamp, then tail, in byte order.
- The `.` between `{name}` and `{version}` is the sole separator. Because versions always begin with `LDS`, a key can be unambiguously split at the last `.LDS` occurrence.
- `.DELETED` sorts lexicographically after the version tail. Within one layer, a deletion marker wins over a live entry for the same name and version.
- The `objects/` key is written **last** in a put operation, making it the atomic commit point.
- Listing all versions of a single item is done by scanning the prefix `objects/{name}.`, which is anchored with a trailing dot to avoid matching items whose names share the same string prefix.

A prefix label key with size 0 means present; a nonempty body means removed
(LDS writes `DELETED`). Unlike version index keys and deletion markers, the
label key is overwritten when changed. See [Prefix labels](#prefix-labels).

**Example keys:**

```
objects/sensors/temperature/station42.LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000
objects/sensors/temperature/station42.LDS20260308.120000.000000Z.9c21db87cf704e10baf8034d6d81c592.DELETED
objects/models/v1.LDS20260301.000000.000001Z.a1b2c3d4e5f647b88c9d0e1f2a3b4c5d
```

### `metadata/` prefix

The `metadata/` prefix stores the JSON metadata document for each item version.

| Key pattern | Description |
|---|---|
| `metadata/{tail}` | JSON metadata document named by the version's random tail. Written during `put()` before the `objects/` commit point. |

The metadata document contains all fields described in [Metadata Document Format](#metadata-document-format) — name, version, size, content type, user metadata, etc.

**Example key:**

```
metadata/550e8400e29b41d4a716446655440000
```

### `data/` prefix

| Key pattern | Description |
|---|---|
| `data/{tail}` | Raw data payload named by the version's random tail, a UUIDv4 generated at write time as 32 lowercase hex digits. |

The version tail's random distribution keeps `data/` and `metadata/` keys evenly spread, enabling efficient parallelisation of bulk operations (e.g. garbage collection, export) by key range. It also keeps writers anywhere from producing the same version, so each version names its own payload and metadata keys.

**Example key:**

```
data/550e8400e29b41d4a716446655440000
```

### `events/` prefix

`events/` holds persistent facts about versions, keyed by name and version, with
one event type per prefix (`stream` is the first).

| Key pattern | Description |
|---|---|
| `events/stream/{name}.{version}` | Stream start event containing `content_type` and `user_metadata`. Written once at creation; retained after commit and logical deletion. |

Events are not ordinary index entries. Only the deleter physically removes
start events, through hard deletion or explicit abandonment of an unpublished
stream.

### `staging/` prefix

Staging is scratch space outside the store, not published data. LDS never deletes
it; cleanup belongs to operators and `liminal-ds-deleter`.

| Key pattern | Description |
|---|---|
| `staging/{tail}/{end:020}` | Nonempty raw segment keyed by its exclusive end offset, zero-padded to 20 decimal digits. |
| `staging/{tail}.head` | JSON name, full version and length hint, initially zero; updated by sync. The hint is verified against segment listings, not trusted as authority. |

Commit composes the segments into `data/{tail}`, then writes metadata and the
index. It best-effort tags segments and the head for cleanup after publication.
See [Operating a Root](#operating-a-root).

---

## LDS URIs

An LDS URI identifies an item, optionally pinned to a version. Every absolute
URI includes a storage backend tag:

| Form | Example |
| --- | --- |
| Absolute S3, versioned | `lds://s3:mybucket/myapp/store/a/b?version=LDS20260308.143022.518734Z.550e8400e29b41d4a716446655440000` |
| Absolute S3, latest | `lds://s3:mybucket/myapp/store/a/b` |
| Absolute file, versioned | `lds://file:/data/store/a/b?version=LDS20260308.143022.518734Z.550e8400e29b41d4a716446655440000` |
| Absolute file, latest | `lds://file:/data/store/a/b` |
| Relative, versioned | `a/b?version=LDS20260308.143022.518734Z.550e8400e29b41d4a716446655440000` |
| Relative, latest | `a/b` |

For S3, the path combines the store's key prefix with the item name. For a
`File` URI, the store's absolute root path without its leading `/` plays the
same prefix role. Parsing alone cannot identify the prefix/name boundary;
resolving against a layer separates them, choosing the longest matching root.
A `File` URI embeds an absolute machine path, so it resolves only where that
path holds the store. Construct local stores with `file:///abs/path` roots;
`lds://file:/abs/path/a/b` identifies an item within that store.

Paths are literal: there is no percent-encoding, escaping or decoding. A `?`
starts the query for both backends. Omit `version` to refer to the latest item.

---

## LDS Timestamp Format

LDS timestamps are fixed-width, lexicographically sortable, microsecond-precision UTC timestamps:

```
LDS{YYYYMMDD}.{HHmmss}.{microseconds}Z
```

**Timestamp part example:** `LDS20260307.191028.123456Z` represents 2026-03-07 19:10:28.123456 UTC.

- **`LDS`** — literal prefix, identifies the format.
- **`YYYYMMDD`** — 8-digit date, zero-padded.
- **`HHmmss`** — 6-digit time, zero-padded.
- **`microseconds`** — 6-digit microsecond component, zero-padded.
- **`Z`** — UTC suffix.

Because all timestamp components are fixed-width and ordered from most to least significant, their lexicographic string ordering is equivalent to chronological ordering.

A **version** appends `.` and a random UUIDv4 tail of 32 lowercase hex digits to this 26-character timestamp:

```
LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000
```

Versions are fixed-width, 59 characters long, and order by timestamp, then tail; this is their byte order. Versions written within one microsecond order randomly. A bare timestamp is never accepted where a version is expected; malformed versions produce `InvalidVersion`. Rust represents versions with `LdsVersion`: `timestamp()` is public, while the tail is not exposed.

---

## Metadata Document Format

Each item version has a JSON metadata document stored at `metadata/{tail}` with the following fields:

| Field | Type | Description |
|---|---|---|
| `metadata_version` | integer | Schema version for this document. Always `1` currently. |
| `name` | string | Item name (dots allowed; `.LDS` and `.LABEL` substrings forbidden; slashes allowed). |
| `version` | string (LDS) | Full 59-character version: timestamp, `.`, and random tail. |
| `size` | integer | Size of the data payload in bytes. |
| `content_type` | object | Content type descriptor (see below). |
| `written_at` | string (ISO 8601) | Wall-clock UTC time at which this version was written. |
| `user_metadata` | object | Arbitrary user-supplied JSON key-value pairs. |

### `content_type` object

The `content_type` field is a flat JSON object whose shape depends on the `content_type` discriminant:

**Binary:**
```json
{
  "content_type": "binary",
  "mime_type": "application/octet-stream"
}
```

**JSON:**
```json
{
  "content_type": "json"
}
```

JSON items may optionally include a `compression` field. When absent (or `"none"`), the data is uncompressed (backward-compatible with older versions):
```json
{
  "content_type": "json",
  "compression": "lz4"
}
```

**Feather:**
```json
{
  "content_type": "feather",
  "compression": "lz4"
}
```

`compression` is one of `"lz4"`, `"zstd"`, or `"none"`. The Arrow schema is embedded in the Feather v2 file footer — no separate schema object is stored.

### Example metadata document

```json
{
  "metadata_version": 1,
  "name": "sensors/temperature/station42",
  "version": "LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000",
  "size": 1024,
  "content_type": {
    "content_type": "json"
  },
  "written_at": "2026-03-07T19:10:28.123456Z",
  "user_metadata": {
    "source": "iot-pipeline",
    "region": "us-east-1"
  }
}
```

---

## Layering

A store can consist of multiple **layers**, each an independent store root. Layers may mix S3 and local roots, for example `s3://mybucket/myapp/base` with `file:///abs/path/overlay` as the writable layer. All-local stores do not load AWS configuration or require AWS credentials; stores with S3 layers use the environment's AWS configuration.

- **Writes** always go to the last layer.
- **Reads and listings** merge each name/version across layers: the highest layer index wins for the same name and version.
- **Latest means newest live version:** unversioned reads choose the highest version whose merged winner is live. A deletion marker hides only its version; removing the newest version exposes the previous live version, even across layers. An item is missing only when no version is live.
- **Directories outlive logical deletion:** hierarchical listings show a directory while any key lies beneath it, including deletion markers. A prefix whose contents are all logically deleted therefore still appears, labeled or not, until [hard deletion](#hard-deletion-liminal-ds-deleter). Flat listings omit its deleted items by default.
- Layering enables copy-on-write clone patterns: a new store can point at the same store root as an existing store with an additional writable layer on top.

> **Note on clock skew:** Versions order by timestamp, then random tail. Version order trusts writers' clocks, which are assumed synchronized (NTP). Versions written more than a few milliseconds apart order correctly, including across machines. Writes within one microsecond order randomly, not necessarily in write order. Clock skew is an accepted limitation: the check detects gross skew but never corrects timestamps.
>
> Without a cached clock reading, opening a nonempty store consults only its write layer. Local storage supplies no measurement, performs no probe I/O and leaves the cache empty. The first measurement is cached process-wide, with a 1 s tolerance that accounts for the answer's resolution and round-trip time. Each subsequent nonempty store applies its own policy to that cached measurement without probing, even a local-only store: cached skew can therefore fail local construction under `error`. Choose `off` to bypass both probing and the cache, `warn` (default) to warn once on skew, or `error` to fail construction on skew or inability to measure the clock. A probe times out after 2 s; failed probes are not cached, so later construction retries, and in `warn` mode they are logged only at debug level.
>
> Set `LDS_CLOCK_CHECK=off|warn|error`, use Rust's `LiminalDS::with_clock_check(layers, ClockCheck::Error)`, or pass Python's `clock_check="error"` keyword to `LiminalDS(...)` or `LiminalDS.create(...)`. An explicit Rust/Python policy overrides the environment; Python's default `None` uses it. For the CLI, precedence is `lds --clock-check <off|warn|error>`, then the top-level `clock_check = "error"` key in `~/.config/liminal_ds/config.toml`, then `LDS_CLOCK_CHECK`, then `warn`. CLI warnings go to stderr, leaving stdout unchanged.

---

## API

### Rust

```rust
use liminal_ds::{LiminalDS, BatchDeleteSpec, FeatherCompression, JsonCompression, ContentType};
use bytes::Bytes;

let store = LiminalDS::new(vec!["s3://mybucket/myapp/store".to_string()]).await?;

// -- Typed methods ---------------------------------------------------------

// JSON: auto-serializes/deserializes serde_json::Value.
let meta = store.put_json("config/settings", &serde_json::json!({"key": "value"}), JsonCompression::None, serde_json::json!({})).await?;
let (data, meta, _) = store.get_json("config/settings", None).await?;

// JSON with compression — lz4 or zstd reduce storage for large payloads.
let meta = store.put_json("corpus/docs", &large_json, JsonCompression::Lz4, serde_json::json!({})).await?;
let (data, meta, _) = store.get_json("corpus/docs", None).await?;  // decompresses automatically

// Feather: put/get Arrow RecordBatches as Feather v2.
let meta = store.put_feather("models/embeddings/v1", &record_batch, FeatherCompression::Lz4, serde_json::json!({})).await?;
let (batch, meta, _) = store.get_feather("models/embeddings/v1", None).await?;

// -- Raw API ---------------------------------------------------------------

// Raw bytes with content type.
let sensor_meta = store.put(
    "sensors/temperature/station42",
    Bytes::from(b"{\"temp\": 23.5}".to_vec()),
    ContentType::Json { compression: JsonCompression::None },
    serde_json::json!({"source": "iot"}),
).await?;

let (data, meta, _) = store.get("sensors/temperature/station42", None).await?;

// Lightweight listing — returns a Stream of (ListEntry, layer_idx).
// No per-item S3 GetObject calls beyond ListObjectsV2 pagination.
use futures_util::{StreamExt, TryStreamExt};
let items: Vec<_> = store.list(Some("sensors"), false).try_collect().await?;
// Or iterate lazily:
let mut stream = store.get_history("config/settings", false)?;
while let Some((entry, layer_idx)) = stream.try_next().await? {
    println!("{} v{}", entry.name, entry.version);
}

// Full metadata listing — fetches SystemMetadata per item (size, content_type, etc.)
let items: Vec<_> = store.list_with_metadata(Some("sensors"), false).try_collect().await?;
let versions: Vec<_> = store.get_history_with_metadata("config/settings", false)?.try_collect().await?;

let (meta, _) = store.get_metadata("config/settings", None).await?;

// Batch operations — returns Vec<Result<...>> in input order.
let results = store.batch_get_raw(&[("item1", None), ("item2", None)], None).await;
let results = store.batch_get_feather(&[("embeddings/v1", None)], None).await;
let results = store.batch_get_metadata(&[("item1", None)], None).await;

// Delete the explicit version from the sensor write above:
store.delete("sensors/temperature/station42", &sensor_meta.version).await?;
let outcomes = store.batch_delete(BatchDeleteSpec {
    all_versions: vec!["item1", "item2"],
    prefixes: vec!["prefix/"],
    ..Default::default()
});
futures_util::pin_mut!(outcomes);
while let Some(outcome) = outcomes.next().await {
    println!("{} {:?}: {:?}", outcome.name, outcome.version, outcome.result);
}

// Lineage — trace data provenance across stores via user_metadata references.
let lineage = liminal_ds::get_lineage(&[&store], "item", None, None, false, None).await?;

// Item methods accept lds:// URIs in addition to bare item names.
let meta = store.put_json("lds://s3:mybucket/myapp/store/config/settings", &data, JsonCompression::None, serde_json::json!({})).await?;
```

`batch_delete` streams `DeleteOutcome { name, version, result }` as lookups and
marker writes finish, with concurrency bounded to 16 by default. It expands
sources without collecting them. In Rust and Python, `versions` accepts only
`(name, version)` pairs; each pair's merged winner is looked up so its deletion
marker targets that exact version. Each explicit `versions` tuple and each live
version actually yielded by `all_versions` or `prefixes` gets an outcome;
repeated targets are not deduplicated. Expansion and writes overlap, so later
listings may skip versions already deleted by this batch. Overlapping listings
therefore have no fixed outcome count.
`version` is absent only for invalid names or source-listing failures.

#### Append streams (Rust only)

A stream has one writer on one root. Appends stay in memory until `sync`;
`commit` publishes an ordinary version. The absolute, versioned URI lets another
consumer follow durable bytes before or after commit.

```rust
use liminal_ds::{ContentType, FollowEvent};
use futures_util::TryStreamExt;

let (mut writer, _reader) = store.create_stream(
    "logs/run",
    ContentType::Binary { mime_type: "application/octet-stream".into() },
    serde_json::json!({}),
).await?;
let uri = writer.uri().to_string();
let mut follower = store.follow_stream(&uri, 0)?;

writer.append(b"hello\n");
writer.sync().await?;
if let FollowEvent::Bytes(bytes) = follower.next().await? {
    println!("{} durable bytes", bytes.len());
}
let metadata = writer.commit().await?;

let mut chunks = store.read_range(&uri, 0..5);
while let Some(bytes) = chunks.try_next().await? {
    println!("{:?}", bytes);
}
```

`Pending` means no new bytes yet, not EOF; callers choose when to poll again.
`Committed(metadata)` means all bytes from the requested offset were read;
`Deleted` reports logical deletion. Both terminal events repeat. Once commit is
observed, following uses composed data and no longer needs staging. The paired
`StreamReader` uses writer notifications (`changed().await`) instead of polling
the index. Empty syncs do no I/O; failed or cancelled syncs retry the same segment.
Dropping a writer leaves its stream unpublished, with no reopen/resume API.

### Python

The Python client wraps the Rust library via [PyO3](https://pyo3.rs/) / [Maturin](https://www.maturin.rs/) and exposes an `asyncio`-compatible async API.

```python
import asyncio
from liminal_ds import LiminalDS, lds_to_datetime

# Two ways to create a store:
#   store = LiminalDS(["s3://..."])                # synchronous — blocks until ready
#   store = await LiminalDS.create(["s3://..."])   # async — preferred inside coroutines

async def main():
    store = await LiminalDS.create(["s3://mybucket/myapp/store"])

    # -- Typed methods -------------------------------------------------------

    # JSON: auto-serializes/deserializes Python dicts.
    meta = await store.put_json("config/settings", {"key": "value", "count": 42})
    data, meta = await store.get_json("config/settings")
    data, meta = await store.get_json("config/settings", version=meta["version"])

    # JSON with compression — lz4 or zstd reduce storage for large payloads.
    meta = await store.put_json("corpus/docs", large_dict, compression="lz4")
    data, meta = await store.get_json("corpus/docs")  # decompresses automatically

    # Feather: put/get pyarrow RecordBatches as Feather v2.
    import pyarrow as pa
    batch = pa.record_batch({"x": [1, 2, 3]})
    meta = await store.put_feather("models/embeddings/v1", batch)
    batch, meta = await store.get_feather("models/embeddings/v1")

    # DataFrame: convenience wrappers over Feather.
    import pandas as pd
    df = pd.DataFrame({"temp": [23.5, 24.1], "humidity": [0.65, 0.70]})
    meta = await store.put_dataframe("models/embeddings/v1", df)
    df, meta = await store.get_dataframe("models/embeddings/v1")

    # -- Generic API ---------------------------------------------------------

    sensor_meta = await store.put(
        "sensors/temperature/station42",
        {"temp": 23.5},
        content_type="json",
        user_metadata={"source": "iot"},
    )
    data, meta = await store.get("sensors/temperature/station42")  # data is dict

    # Lightweight listing — returns an async iterator of dicts with name, version, is_deleted, uri.
    async for item in store.list(prefix="sensors"):
        print(item["name"], item["version"])

    async for version in store.get_history("config/settings"):
        print(version["version"], version["is_deleted"])

    # Full metadata listing — adds size, content_type, written_at, user_metadata.
    async for item in store.list(prefix="sensors", fetch_metadata=True):
        print(item["name"], item["size"], item["content_type"])

    async for version in store.get_history("config/settings", fetch_metadata=True):
        print(version["version"], version["written_at"])

    meta = await store.get_metadata("lds://s3:mybucket/myapp/store/config/settings")

    # Batch operations — returns a list of (result) or Exception per slot, in input order.
    results = await store.batch_get(["lds://s3:mybucket/myapp/store/item1", "lds://s3:mybucket/myapp/store/item2"])
    results = await store.batch_get_feather(["embeddings/v1"])
    results = await store.batch_get_raw(["item1", "item2"])
    results = await store.batch_get_metadata(["lds://s3:mybucket/myapp/store/item1"])

    # Delete the explicit version from the sensor write above:
    await store.delete("sensors/temperature/station42", version=sensor_meta["version"])
    async for outcome in store.batch_delete(all_versions=["item1", "item2"], prefixes=["sensors/"]):
        print(outcome)  # name, version (or None), error (message or None)

    # Lineage — trace data provenance across stores via user_metadata references.
    from liminal_ds import get_lineage
    lineage = await get_lineage([store], "item")

    # All methods accept lds:// URIs in addition to bare item names.
    meta = await store.put_json("lds://s3:mybucket/myapp/store/config/settings", {"key": "value"})

    # Utility: extract a full version's timestamp as a Python datetime.
    dt = lds_to_datetime("LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000")

asyncio.run(main())
```

All Python version parameters accept full version strings. A bare timestamp is never a version; a malformed version raises `ValueError`, and a non-string version raises `TypeError`.

### Lineage

Record provenance in `user_metadata["parents"]` as a list of version-pinned
URI strings. Callers SHOULD use relative, versioned URIs for same-store parents,
such as `inputs/raw?version=LDS20260308.143022.518734Z.550e8400e29b41d4a716446655440000`, for portability when
copying the store to a new root, including between local storage and S3.
Cross-store parents MUST use absolute, versioned `lds://` URIs and continue to
point to the original store. The store preserves parents as written, without
rewriting or normalization. Unversioned parent references are not allowed.

`get_lineage` resolves relative parents against the store containing the child
and absolute parents against the supplied stores. Graph keys are canonical,
absolute, versioned URIs. Graph parent references become canonical only when
those parents are fetched; depth-limited, unfetched parents remain as written.
Stored metadata is unchanged.

Python's `parents_from(*metadata_dicts)` returns the absolute `uri` fields
unchanged. Callers must explicitly choose relative same-store references for
portability; neither the helper nor the store converts them.

### Prefix labels

A label such as `approved` describes **one exact prefix ending in `/`**, such as
`sensors/temperature/`. It does not apply to the root, items or versions, and
is not inherited by descendants. Use a plain store-relative prefix, not an
`lds://` URI; the part before the trailing slash must be a valid item name.

#### Python

This example works even when the prefix contains no items. Replace the absolute
local store location as needed:

```python
import asyncio
from liminal_ds import LiminalDS


async def main():
    store = await LiminalDS.create(["file:///abs/path/label-demo"])
    prefix = "sensors/temperature/"
    await store.set_prefix_labels(prefix, add=["draft", "reviewed"])
    await store.set_prefix_labels(prefix, add=["approved"], remove=["draft"])
    print(await store.get_prefix_labels(prefix))  # ['approved', 'reviewed']

    # Hierarchical: immediate children of the store root.
    async for entry in store.list(hierarchical=True, include_labels=True):
        print(entry)

    # Flat: labeled prefixes at any depth, interleaved with item versions.
    async for entry in store.list(prefix="sensors/", include_labels=True):
        print(entry)


asyncio.run(main())
```

On a fresh store, the hierarchical listing prints the unlabeled ancestor;
the flat listing prints the labeled prefix:

```python
{'type': 'directory', 'name': 'sensors/', 'labels': []}
{'type': 'directory', 'name': 'sensors/temperature/', 'labels': ['approved', 'reviewed']}
```

With `include_labels=True`, hierarchical directory entries carry `labels`
(an empty list when unlabeled). Flat listings add an entry for each labeled
prefix, including empty and nested ones, and put `type` on every entry:
`"directory"` for prefixes and `"leaf"` for item versions. Leaves retain their
ordinary fields, including `uri`, and never gain `labels`. Combine with
`fetch_metadata=True` to fetch full item metadata.

The listed prefix's own labels are not included: listing
`sensors/temperature/` lists its children, not its labels; use
`get_prefix_labels` for those. A listing shows all labels or none; Python's
`include_labels` defaults to `False`. Callers filter listing results themselves
if they need to select prefixes by label.

#### Rust

Inside an async function returning `Result`, the same operations are:

```rust
use liminal_ds::LiminalDS;
use futures_util::TryStreamExt;

let store = LiminalDS::new(vec!["file:///abs/path/label-demo".to_string()]).await?;
let prefix = "sensors/temperature/";
store.set_prefix_labels(prefix, &["draft", "reviewed"], &[]).await?;
store.set_prefix_labels(prefix, &["approved"], &["draft"]).await?;
println!("{:?}", store.get_prefix_labels(prefix).await?);

let mut children = store.list_prefixes(None, false);
while let Some(entry) = children.try_next().await? {
    println!("{entry:?}");
}
let mut flat = store.list_with_labels(Some("sensors/"), false);
while let Some(entry) = flat.try_next().await? {
    println!("{entry:?}");
}
```

`list_prefixes` always carries labels on `PrefixEntry::Directory { name, labels }`,
as does `list_prefixes_with_metadata`. Flat listings with labels are
`list_with_labels` and `list_with_labels_and_metadata`; their leaves carry the
item entry or metadata and serving layer index. Plain `list` and
`list_with_metadata` omit labeled prefixes.

#### CLI

Use `lds label PREFIX --add LABEL --remove LABEL` to change labels and
`lds label PREFIX` to read them. Each flag is repeatable and takes one label;
mutations print nothing, while queries print one label per line in byte order.
For example, on a fresh local store:

```bash
lds --store file:///abs/path/label-demo label sensors/temperature/ --add draft --add reviewed
lds --store file:///abs/path/label-demo label sensors/temperature/ --add approved --remove draft
lds --store file:///abs/path/label-demo label sensors/temperature/
# approved
# reviewed

lds --store file:///abs/path/label-demo ls --labels
# sensors/

lds --store file:///abs/path/label-demo ls --labels -R sensors/
# sensors/temperature/ [approved, reviewed]
```

`lds ls --labels` shows directory labels; with `-R` it includes labeled prefixes
among items at every depth. Unlabeled directories have no bracketed suffix.
`--labels` also works with `-l` and `--json`. With `--json`, listing directory
records include `labels`; a label query returns one object with `name` and
`labels`, and mutations remain silent.

#### Rules, cost and lifetime

- Labels contain 1–40 characters from `a-z`, `0-9`, `-` and `_`.
- Calls that add labels check that the resulting prefix has at most 16 labels.
  This check is not locked against concurrent writers; readers never truncate.
- Adds are written before removals, not atomically; an add failure prevents
  removals. Retrying the same request is safe. A label cannot be in both `add`
  and `remove` in one call.
- The last write to a label in a layer wins. For each label, the highest layer's
  state wins, including removals: an upper removal hides a lower addition.
- Cost is one PUT per label changed, plus typically one LIST per layer when
  adding to check the limit. Requested states are written even if already set.
  Listings make no extra request for labels, but every label key, including a
  removed one, occupies one of the 1,000 slots in an S3 LIST page. Prefer a small,
  reused set of labels; put values such as run IDs and dates in user metadata.

Labels outlive a prefix's contents; logical deletion does not change them. A
listed or labeled prefix may therefore have no live items:

- **Flat listings with labels** include every labeled prefix, even when all its
  contents are logically deleted. Remove its labels to drop it from them.
- **Hierarchical listings** show a prefix whose contents are all logically
  deleted whether or not it has labels, because its keys remain. Removing its
  labels does not hide it.
- **Labeling `a/b/`** makes `a/` appear in hierarchical listings even without
  items, including after the label is removed. A label alone does not make
  `a/b/` itself appear when listing `a/` hierarchically.

To find out whether a prefix has live items, list it flat without labels. See
[Hard Deletion](#hard-deletion-liminal-ds-deleter) for physical removal of its
contents and label keys.

### Method Reference

The table below lists all methods available on `LiminalDS`. Rust and Python APIs mirror each other unless noted.

| Category | Method | Description |
|---|---|---|
| **Write** | `put` | Write raw data with explicit content type |
| | `put_json` | Write JSON (auto-serializes) |
| | `put_feather` | Write Arrow RecordBatch as Feather v2 |
| | `put_dataframe` | Write pandas DataFrame as Feather v2 (Python only) |
| **Read** | `get` | Read data (auto-deserializes by content type) |
| | `get_json` | Read JSON (auto-deserializes) |
| | `get_feather` | Read Feather as RecordBatch |
| | `get_dataframe` | Read Feather as pandas DataFrame (Python only) |
| | `get_metadata` | Read metadata without fetching the data payload |
| | `stream` | Read stored bytes whole or by half-open range as lazy chunks of at most 8 MiB, with metadata and serving layer; no decoding or decompression |
| **Batch read** | `batch_get` | Batch read with auto-deserialization (Python only) |
| | `batch_get_raw` | Batch read raw bytes |
| | `batch_get_json` | Batch read JSON (Python only) |
| | `batch_get_feather` | Batch read Feather |
| | `batch_get_metadata` | Batch read metadata |
| **List** | `list` | List all versions of items matching a prefix (Stream in Rust, AsyncIterator in Python) |
| | `list_with_metadata` | List with full metadata (Rust only; use `fetch_metadata=True` in Python) |
| | `list_with_labels` / `list_with_labels_and_metadata` | Flat listings with labeled prefixes and serving layer indices (Rust; use `include_labels=True`, optionally with `fetch_metadata=True`, in Python's `list`) |
| | `get_prefix_labels` / `set_prefix_labels` | Read or change the labels of one exact prefix (Rust and Python) |
| | `get_history` | Full version history of a single item (Stream/AsyncIterator) |
| | `get_history_with_metadata` | History with full metadata (Rust only; use `fetch_metadata=True` in Python) |
| **Delete** | `delete` | Write a deletion marker for a required, specific version |
| | `batch_delete` | Stream per-version deletion outcomes for specific versions, all versions of names, and/or prefixes |
| **Streams (Rust only)** | `create_stream` | Create an unpublished stream on the write layer; returns writer and in-program reader |
| | `follow_stream` | Follow durable bytes from an offset using an absolute, versioned URI |
| | `durable_length` | Read durable byte length before or after commit on the URI's root |
| | `read_range` | Stream raw bytes in a half-open range, clipped to durable bytes; absolute, versioned URI required |
| | `stream_status` | Read `Uncommitted`, `Committed` or `Deleted` status on the URI's root |
| | `list_uncommitted_streams` | Stream unpublished versions across layers, including active writers; length unavailable if its check detects missing/malformed staging; numeric length does not guarantee earlier segments are readable |
| | `staged_streams` | Classify one layer's staging as uncommitted, committed (including deleted) or orphaned |
| | `staging_keys` | Stream the head and segment keys for one tail on one layer |
| **Lineage** | `get_lineage` | Trace data provenance across stores (free function) |

`StreamWriter` exposes `uri`, `version`, `append`, `sync` and `commit`.
`StreamReader` exposes `next` and `changed`; `StreamFollower` exposes `next`.

### CLI streams

- `lds ls --uncommitted [PREFIX]` streams unpublished versions, including active
  writers. It cannot be combined with `-l`, `-a`, `-R` or `--limit`.
- `lds cat URI` prints an unpublished stream's durable bytes when the URI is
  absolute and versioned and `--version` is absent.
- `lds cat --range START..END NAME [--version V]` accepts any item target,
  including names and `lds://` URIs, and prints stored bytes in `[START, END)`,
  clipped to payload size. An absolute, versioned URI with no `--version` can
  also read an uncommitted stream, clipped to its durable length.
- `lds get --range START..END NAME -o FILE [--version V]` writes the stored
  bytes in `[START, END)` directly to the file as chunks arrive, then prints
  the same output record as an unranged `get`. It reads committed items only.

Ranges are raw: compressed JSON stays compressed, and no content type is decoded.
Both range forms require explicit start and end offsets; suffix and open-ended
ranges are not supported. Streaming `cat` output is flushed chunk by chunk,
without JSON wrapping or added newlines. Without `--range`, `cat` keeps its
content-type rendering for committed items and `get` keeps its existing behavior.
Uncommitted discovery emits one record at a time (JSONL with `--json`). If the
length check detects missing or malformed staging, length is unavailable (`-`
in text, `null` in JSONL); other errors propagate. A numeric length does not
guarantee that all earlier segments are readable.

### CLI deletion

Logical deletion always targets explicit versions. The valid `rm` forms are:

```bash
lds rm NAME --version LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000
lds rm NAME --all-versions
lds rm -R PREFIX
lds rm --hard -R PREFIX
```

`--all-versions` and `-R` explicitly select bulk deletion. Bare `lds rm NAME`
and combinations of `--version`, `--all-versions`, or `-R` are usage
errors. `--hard` requires `-R`; `--dry-run` previews hard deletion.

Bulk logical deletion prints each outcome immediately: `deleted: NAME VERSION`
on stdout or `error: NAME[ VERSION]: message` on stderr. With `--json`, `-R`
and `--all-versions` emit one JSON object per line with `name`, `version`
(or `null`), `deleted` and `error` (message or `null`). Both modes finish with
deleted and failed counts on stderr.

### Hard Deletion (`liminal-ds-deleter`)

LiminalDS is append-only — `delete()` writes a deletion marker but never removes stored objects. Use `lds rm --hard -R` to physically remove all stored keys (S3 objects or local files) for matched items:

```bash
# Preview deletion without mutating anything.
lds --store s3://mybucket/myapp/store rm --hard -R --dry-run sensors/temperature

# Write logical deletion markers, then physically remove the matching objects.
lds --store s3://mybucket/myapp/store rm --hard -R sensors/temperature
```

The Rust `liminal_ds_deleter::hard_delete(store, target, dry_run)` API provides the same operation. The target can be a prefix, item name or unversioned `lds://` URI, and the store must have exactly one S3 or `file://` layer. It runs in two streaming phases:

1. Logically delete every live version under the prefix through `batch_delete`, with 64 marker writes in flight. This phase finishes before any physical removal begins.
2. List the prefix again, including deleted versions. Never remove a version whose merged winner is still live: report it as skipped instead. Remove marked versions in batches of at most 250, first removing all index keys and waiting, then start events, then marker, metadata and data keys. Each step proceeds only for versions whose preceding removal succeeded; retaining the marker until the event is gone prevents partial deletion from exposing staging as uncommitted.

Memory is bounded by one batch plus listing state. Local deletion prunes empty directories beneath `objects/`, `events/`, `metadata/`, and `data/`, preserving those layout roots and the store root. A dry run writes nothing and streams a planned key count for each version, including the marker that phase 1 would write for a live version.

After up-front validation, the API returns a stream of `Result<HardDeleteOutcome, HardDeleteError>`. Each version outcome identifies a name and version and reports removal (deleted and failed keys for that version), a dry-run plan, a live-version skip, or a marker-write failure. A terminal listing or request failure is yielded as an error and ends the stream. The CLI prints outcomes as they arrive: one text line per outcome, or one JSON object per line with `--json`. Failures and skips go to stderr in text mode; both modes finish with totals on stderr for removed, planned, skipped and failed versions and deleted and failed keys.

Hard deletion also removes label keys, present or removed, for every labeled
prefix that starts with the target. Hard-deleting `sensors/temperature/` removes
that prefix's labels and those of prefixes below it. **Labels go last:** if any
version was skipped as live or had a failed marker write or key removal, all
labels stay. Running the command again can remove them. Logical deletion does
not change labels.

Each label produces its own outcome: `planned`, `removed` or `failed`. Text
output prints lines such as `removed: label approved on sensors/temperature/`;
JSON Lines records have `prefix`, `label` and `status`. Version totals count
versions only; key totals include label keys.

---

#### Staging cleanup

The deleter also provides `purge_staging(store, dry_run)` and
`abandon_stream(store, uri, dry_run)`, both requiring a single-layer store:

```bash
lds --store file:///abs/path purge-staging --dry-run
lds --store file:///abs/path purge-staging
lds --store file:///abs/path abandon 'lds://file:/abs/path/logs/run?version=LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000' --dry-run
```

`purge-staging` removes only committed and orphaned staging, including anything
missed by disposal tagging; it never removes publication keys or start events.
It keeps uncommitted staging. `abandon URI [--dry-run]` explicitly removes an
uncommitted stream's start event first, then staging. The URI must be absolute
and versioned, and **the caller must know the writer is gone**. Neither command
coordinates with writers. An interrupted abandonment leaves orphaned staging
that a later purge can remove. Cleanup streams per-tail outcomes (JSONL with
`--json`) and reports totals and bounded failure samples.

## Operating a Root

- **S3:** configure an expiration lifecycle rule on `{root}/staging/`, filtered
  by the object tag `lds-staging=committed`. Commit sets this tag best-effort;
  `lds purge-staging` covers missed tags and orphaned staging. Do not expire all
  staging indiscriminately: uncommitted streams may still have active writers.
  Also configure an `AbortIncompleteMultipartUpload` lifecycle rule for the
  root's uploads. On error, composition makes a best-effort abort if it has an
  upload ID; failed aborts, cancellation or crashes can leave incomplete uploads
  for this rule to clean up. Choose retention/abort ages for your workload.
- **Local:** disposal tagging is a no-op. Run
  `lds --store file:///abs/path purge-staging` periodically (preview with
  `--dry-run`).

These operations do not collect orphaned `data/` or `metadata/` from failed
publication. Uncommitted staging remains until explicitly abandoned;
a follower cannot distinguish a slow writer from a dead one.

### S3 permissions

Grant these actions on the bucket (`s3:ListBucket`) and on the root's keys
(`arn:aws:s3:::{bucket}/{root}/*`) for the operations a principal performs:

| Operation | S3 actions |
|---|---|
| Reads: `get`, `stream`, `list`, history, `read_range`, following | `s3:ListBucket`, `s3:GetObject` |
| Writes: `put`, deletion markers, `create_stream`, `sync` | `s3:PutObject` |
| Stream `commit` | `s3:PutObject` (multipart upload and part copies), `s3:GetObject` (segment reads and HEADs), `s3:AbortMultipartUpload`, `s3:PutObjectTagging` |
| Hard delete, `lds purge-staging`, `lds abandon` | `s3:DeleteObject` |

Opening a store with an S3 write layer sends one `HeadObject` (`s3:GetObject`)
for the root-relative `objects/` key to read the HTTP `Date` header, unless the
clock check is off or a measurement is already cached. LDS never writes that
key. A denied request still answers the clock check, so no new IAM action is
required.

Two of these fail silently, because commit treats them as best-effort:

- Without `s3:PutObjectTagging`, commits succeed but staging is never tagged,
  so the lifecycle rule never expires it. It accumulates until
  `lds purge-staging` runs; the only signal is a logged warning.
- Without `s3:AbortMultipartUpload`, a failed commit leaves its upload parts
  for the `AbortIncompleteMultipartUpload` rule.

Configuring the lifecycle rules themselves (`s3:PutLifecycleConfiguration`)
is a bucket-administration task, not something LDS does. The S3 integration
tests also need `s3:GetObjectTagging` to verify tags.

## Development

### Prerequisites

- Rust (stable toolchain)
- Python 3.9+ (for the Python bindings)
- [Maturin](https://www.maturin.rs/) (`pip install maturin`)
- AWS credentials configured in the environment (for S3 integration tests; not needed for all-local stores)

### Build

```bash
# Build the Rust library and run unit tests.
cargo test

# Build the Python extension (development mode).
cd crates/liminal-ds-py
maturin develop
```

### CLI installation

Install the Rust `lds` binary with `cargo install --path crates/liminal-ds-cli`.
Add `--no-default-features` to build `lds` without S3 or the AWS SDK.

`lds history NAME` streams versions oldest first. Use `--limit N` for the
oldest N versions or `--last N` for the newest N, still oldest first. Both
counts must be at least 1, and the options are mutually exclusive.
With `--json`, `lds ls` and `lds history` stream one JSON object per line
(JSONL), without an array wrapper. Other commands keep their existing JSON output.

### Notebooks

Example notebooks live in `notebooks/` and are written as [Jupytext](https://jupytext.readthedocs.io/) percent-format `.py` files. To run them locally:

```bash
pip install liminal-ds[arrow] jupytext nbconvert ipykernel pandas matplotlib networkx
python -m ipykernel install --user --name python3

# Execute a notebook
jupytext --to notebook --execute notebooks/batch_api.py
```

The `batch_api.py` notebook requires the `[arrow]` extra (pyarrow). The `lineage_demo.py` notebook only needs the base package plus `matplotlib` and `networkx`.

**Pre-built notebooks** — CI executes all notebooks on each push to `main` and publishes the results to the [`notebooks`](https://github.com/amorphous-industries/liminal-ds/tree/notebooks) branch:

| Notebook | Link |
|---|---|
| Batch API | [batch_api.ipynb](https://github.com/amorphous-industries/liminal-ds/blob/notebooks/batch_api.ipynb) |
| Layering demo | [layering_demo.ipynb](https://github.com/amorphous-industries/liminal-ds/blob/notebooks/layering_demo.ipynb) |
| Lineage demo | [lineage_demo.ipynb](https://github.com/amorphous-industries/liminal-ds/blob/notebooks/lineage_demo.ipynb) |

### Integration Tests

Integration tests require a real S3 bucket named `test-liminal-ds` and are marked with `#[ignore]` (Rust) so they must be run explicitly:

```bash
# Rust integration tests
cargo test --test integration_put -- --ignored
cargo test --test integration_get -- --ignored
cargo test --test integration_delete -- --ignored
cargo test --test integration_list -- --ignored

# Python integration tests
cd crates/liminal-ds-py
pytest tests/test_integration.py
```
