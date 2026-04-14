# LiminalDS

LiminalDS is a distributed, append-only data store built on top of S3. It provides versioned storage for structured (Arrow), JSON, and binary data, with first-class support for layering, deletion markers, and microsecond-precision versioning.

## Table of Contents

- [Concepts](#concepts)
- [S3 Object Schema](#s3-object-schema)
  - [`objects/` prefix](#objects-prefix)
  - [`data/` prefix](#data-prefix)
  - [`metadata/` prefix](#metadata-prefix)
- [LDS Timestamp Format](#lds-timestamp-format)
- [Metadata Document Format](#metadata-document-format)
- [Layering](#layering)
- [API](#api)
  - [Rust](#rust)
  - [Python](#python)
  - [Hard Deletion (`liminal-ds-deleter`)](#hard-deletion-liminal-ds-deleter)
- [Development](#development)

---

## Concepts

A **store** is rooted at an S3 location such as `s3://mybucket/myapp/foo`. All keys written by the store are relative to this root.

Items are identified by a **name** (a string, which may contain `/` and `.` for pseudo-folder hierarchy and file extensions, e.g. `sensors/temperature/station42`, `models/classifier.json`) and a **version** (an LDS timestamp). Names must not contain the substring `.LDS`, as that pattern marks the boundary between a name and its version in the `objects/` key scheme.

Every write to the store creates three S3 objects in order:

1. **Data blob** — the raw payload, at `data/{uuid}`.
2. **Metadata blob** — a JSON document describing the item, at `metadata/{uuid}`.
3. **Object index key** — the commit point, at `objects/{name}.{version}`.

If a failure occurs before the object index key is written, the item is invisible to readers. Orphaned `data/` and `metadata/` objects can be cleaned up by a garbage collection process.

---

## S3 Object Schema

All keys below are relative to the store root (e.g. `s3://mybucket/myapp/foo/`).

### `objects/` prefix

The `objects/` prefix is the **index** of the store. Every committed item version and every deletion marker is represented here. It is the sole source of truth for listing, reading, and deletion.

| Key pattern | Description |
|---|---|
| `objects/{name}.{LDS_TIMESTAMP}` | A live item version. The object body is the JSON metadata document for that version (identical to the corresponding `metadata/{uuid}` object). |
| `objects/{name}.{LDS_TIMESTAMP}.DELETED` | A deletion marker. The object body is empty. Indicates that `{name}` was deleted at version `{LDS_TIMESTAMP}`. |

**Key design details:**

- `{name}` may contain `/` and `.` (e.g. `sensors/temperature/station42`, `model.json`) but must not contain `.LDS`.
- `{LDS_TIMESTAMP}` is a fixed-width, lexicographically sortable timestamp (see [LDS Timestamp Format](#lds-timestamp-format)).
- The `.` between `{name}` and `{LDS_TIMESTAMP}` is the sole separator. Because LDS timestamps always begin with `LDS`, a key can be unambiguously split at the last `.LDS` occurrence.
- `.DELETED` sorts lexicographically after any LDS timestamp suffix, so a forward scan naturally surfaces the latest state (live or deleted) of each item without needing a secondary index.
- The `objects/` key is written **last** in a put operation, making it the atomic commit point.
- Listing all versions of a single item is done by scanning the prefix `objects/{name}.`, which is anchored with a trailing dot to avoid matching items whose names share the same string prefix.

**Example keys:**

```
objects/sensors/temperature/station42.LDS20260307.191028.123456Z
objects/sensors/temperature/station42.LDS20260308.120000.000000Z.DELETED
objects/models/v1.LDS20260301.000000.000001Z
```

### `data/` prefix

| Key pattern | Description |
|---|---|
| `data/{uuid}` | Raw data payload for one item version. `{uuid}` is a UUIDv4 generated at write time. |

The UUID's uniform distribution across the key space ensures objects are evenly spread, enabling efficient parallelisation of bulk operations (e.g. garbage collection, export) by range-partitioning the UUID space.

**Example key:**

```
data/550e8400-e29b-41d4-a716-446655440000
```

### `metadata/` prefix

| Key pattern | Description |
|---|---|
| `metadata/{uuid}` | JSON metadata document for one item version. Same `{uuid}` as the corresponding `data/` object. |

The content of this object is identical to the body of the corresponding `objects/` index key. It exists to support future use cases (e.g. a metadata index that can scan `metadata/` directly without touching `data/`).

**Example key:**

```
metadata/550e8400-e29b-41d4-a716-446655440000
```

---

## LDS Timestamp Format

LDS timestamps are fixed-width, lexicographically sortable, microsecond-precision UTC timestamps:

```
LDS{YYYYMMDD}.{HHmmss}.{microseconds}Z
```

**Example:** `LDS20260307.191028.123456Z` represents 2026-03-07 19:10:28.123456 UTC.

- **`LDS`** — literal prefix, identifies the format.
- **`YYYYMMDD`** — 8-digit date, zero-padded.
- **`HHmmss`** — 6-digit time, zero-padded.
- **`microseconds`** — 6-digit microsecond component, zero-padded.
- **`Z`** — UTC suffix.

Because all components are fixed-width and ordered from most to least significant, lexicographic string ordering is equivalent to chronological ordering. This property is exploited throughout the store (e.g. identifying the latest version of an item via a simple string comparison).

---

## Metadata Document Format

Each item version stored in `objects/` and `metadata/` is a JSON document with the following fields:

| Field | Type | Description |
|---|---|---|
| `metadata_version` | integer | Schema version for this document. Always `1` currently. |
| `id` | string (UUID) | The UUIDv4 used as the key for the corresponding `data/` and `metadata/` objects. |
| `name` | string | Item name (no dots; slashes allowed). |
| `version` | string (LDS) | LDS timestamp of this version. |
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
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "name": "sensors/temperature/station42",
  "version": "LDS20260307.191028.123456Z",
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

A store can consist of multiple **layers**, each an independent S3 root (e.g. `s3://mybucket/myapp/layer1`, `s3://mybucket/myapp/layer2`).

- **Writes** always go to the last layer.
- **Reads and listings** merge all layers using last-writer-wins semantics: the version (or deletion marker) with the highest LDS timestamp across all layers takes precedence.
- A deletion marker in any layer hides the item in merged views, even if live versions exist in earlier layers.
- Layering enables copy-on-write clone patterns: a new store can point at the same S3 prefix as an existing store with an additional writable layer on top.

> **Note on clock skew:** Last-writer-wins is determined by LDS timestamp. Writers should use an NTP-synced time source to avoid stale writes silently winning due to clock skew. Microsecond precision provides ample collision resistance given S3 write latencies are in the millisecond range.

---

## API

### Rust

```rust
use liminal_ds::{LiminalDS, FeatherCompression, JsonCompression, ContentType};
use bytes::Bytes;

let store = LiminalDS::new(vec!["s3://mybucket/myapp/store".to_string()]).await?;

// -- Typed methods ---------------------------------------------------------

// JSON: auto-serializes/deserializes serde_json::Value.
let meta = store.put_json("config/settings", &serde_json::json!({"key": "value"}), JsonCompression::None, serde_json::json!({})).await?;
let (data, meta, _) = store.get_json("config/settings", None).await?;

// JSON with compression — lz4 or zstd reduce S3 storage for large payloads.
let meta = store.put_json("corpus/docs", &large_json, JsonCompression::Lz4, serde_json::json!({})).await?;
let (data, meta, _) = store.get_json("corpus/docs", None).await?;  // decompresses automatically

// Feather: put/get Arrow RecordBatches as Feather v2.
let meta = store.put_feather("models/embeddings/v1", &record_batch, FeatherCompression::Lz4, serde_json::json!({})).await?;
let (batch, meta, _) = store.get_feather("models/embeddings/v1", None).await?;

// -- Raw API ---------------------------------------------------------------

// Raw bytes with content type.
let meta = store.put(
    "sensors/temperature/station42",
    Bytes::from(b"{\"temp\": 23.5}".to_vec()),
    ContentType::Json { compression: JsonCompression::None },
    serde_json::json!({"source": "iot"}),
).await?;

let (data, meta, _) = store.get("sensors/temperature/station42", None).await?;

// Lightweight listing — returns (ListEntry, layer_idx) with name, version, is_deleted.
// No per-item S3 GetObject calls beyond ListObjectsV2 pagination.
let items = store.list(Some("sensors"), false).await?;
let versions = store.list_versions("config/settings").await?;

// Full metadata listing — fetches SystemMetadata per item (id, size, content_type, etc.)
let items = store.list_with_metadata(Some("sensors"), false).await?;
let versions = store.list_versions_with_metadata("config/settings").await?;

store.delete("sensors/temperature/station42").await?;

// All methods accept lds:// URIs in addition to bare item names.
let meta = store.put_json("lds://mybucket/myapp/store/config/settings", &data, JsonCompression::None, serde_json::json!({})).await?;
```

### Python

The Python client wraps the Rust library via [PyO3](https://pyo3.rs/) / [Maturin](https://www.maturin.rs/) and exposes an `asyncio`-compatible async API.

```python
import asyncio
from liminal_ds import LiminalDS, lds_to_datetime, datetime_to_lds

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

    # JSON with compression — lz4 or zstd reduce S3 storage for large payloads.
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

    meta = await store.put(
        "sensors/temperature/station42",
        {"temp": 23.5},
        content_type="json",
        user_metadata={"source": "iot"},
    )
    data, meta = await store.get("sensors/temperature/station42")  # data is dict
    # Lightweight listing — returns dicts with name, version, is_deleted, uri.
    items = await store.list(prefix="sensors")
    versions = await store.list_versions("config/settings")

    # Full metadata listing — adds id, size, content_type, written_at, user_metadata.
    items = await store.list(prefix="sensors", fetch_metadata=True)
    versions = await store.list_versions("config/settings", fetch_metadata=True)

    await store.delete("sensors/temperature/station42")

    # All methods accept lds:// URIs in addition to bare item names.
    meta = await store.put_json("lds://mybucket/myapp/store/config/settings", {"key": "value"})

    # Utility: convert between LDS strings and Python datetime objects.
    dt = lds_to_datetime("LDS20260307.191028.123456Z")
    lds = datetime_to_lds(dt)

asyncio.run(main())
```

All version parameters accept either an LDS timestamp string or a timezone-aware `datetime` object. Naive datetimes are rejected with a clear error.

### Hard Deletion (`liminal-ds-deleter`)

LiminalDS is append-only — `delete()` writes a deletion marker but never removes S3 objects. The `liminal-ds-deleter` package provides a `hard_delete` utility that physically removes all S3 objects for matched items.

```bash
pip install liminal-ds-deleter
```

```python
from liminal_ds import LiminalDS
from liminal_ds_deleter import hard_delete

store = await LiminalDS.create(["s3://mybucket/myapp/store"])

# Hard-delete all items under a prefix (logical delete + physical S3 removal).
result = await hard_delete(store, "sensors/temperature")

# Hard-delete a single item by exact name.
result = await hard_delete(store, "config/old-settings")

# Dry run — report what would be deleted without mutating anything.
result = await hard_delete(store, "sensors", dry_run=True)

print(result.total_s3_keys_deleted)  # number of S3 keys removed
print(result.items)                  # per-item details
```

`hard_delete` accepts a prefix, exact item name, or `lds://` URI. It first writes a logical deletion marker for any live items, then physically removes all associated S3 keys (`objects/`, `data/`, `metadata/`) via boto3. Partial failures are reported in `result.failed_keys`.

---

## Development

### Prerequisites

- Rust (stable toolchain)
- Python 3.9+ (for the Python bindings)
- [Maturin](https://www.maturin.rs/) (`pip install maturin`)
- AWS credentials configured in the environment (for integration tests)

### Build

```bash
# Build the Rust library and run unit tests.
cargo test

# Build the Python extension (development mode).
cd crates/liminal-ds-py
maturin develop
```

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
