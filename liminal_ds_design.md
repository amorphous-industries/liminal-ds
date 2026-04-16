# LiminalDS

This is a data store built over S3. It is a distributed append-only data store.

> **Design Review Comments**
>
> The overall architecture is reminiscent of Delta Lake / Iceberg-style lakehouse designs, which is a well-validated pattern for S3-backed stores. The separation of `objects/` and `data/` namespaces is clean. A few observations:
>
> - **Object path design**: `item_version` is a compact timestamp with microsecond precision, prefixed with `LDS` — e.g. `LDS20260307.191028.123456Z`. Dot separators between the date, time, and microsecond components improve human readability while keeping the format purely alphanumeric (dots are S3-safe), and fixed-width components preserve correct lexicographic sort order. Aligns natively with Python `datetime` and Arrow's default timestamp resolution.
>
> - **Indirection via UUID**: Storing data and metadata at a UUID path rather than at the item path is a good choice — it makes atomic replacement safe and avoids overwriting in-flight reads. The `objects/` key acts as the index, which is familiar from object stores like Delta Log.
>
> - **Layering / deletion markers**: The heap-merge listing model is solid. Conflict resolution uses **last-writer-wins by timestamp**: the entry (including deletion markers) with the highest `LDS`-prefixed version timestamp across all layers takes precedence. This is simple and deterministic. One implication worth noting: clock skew between writers could cause a stale write to silently win if its timestamp is ahead. Recommend documenting that writers should use a time source with reasonable accuracy (e.g. NTP-synced); microsecond precision provides ample collision resistance given S3 write latencies are in the millisecond range.
>
> - **Relative paths**: Good call for portability. Worth noting this also enables cheap "copy-on-write" clones (a new store pointing at the same S3 prefix with an additional writable layer on top).
>
> - **API surface**: The four-operation API (`put`, `get`, `list`, `delete`) is intentionally minimal. `get` accepts an optional `version` parameter (an `LDS` timestamp) to retrieve a specific historical version; omitting it returns the latest version per the last-writer-wins rule.
>
> - **Arrow / structured data**: First-class Arrow support is a strong differentiator. Arrow data is stored as Feather v2 (Arrow IPC file format) with optional lz4/zstd compression. The schema is embedded in the Feather v2 file footer, so no separate schema object is needed — the `schemas/` S3 prefix was superseded by this approach.
>
> - **Python client**: The Python client wraps the Rust library via PyO3/Maturin, keeping behaviour identical across both languages and avoiding a two-implementation maintenance burden. Both sides use async I/O — Rust via `tokio`, Python via `asyncio` bridged with `pyo3-asyncio`. All version parameters accept either an `LDS` timestamp string or a timezone-aware Python `datetime`; utility functions `lds_to_datetime` and `datetime_to_lds` are exposed for explicit conversion.

A store will be rooted in an s3 location such as `s3://mybucket/myapp/foo`.

When an item is written to the store, the following objects are created in order:
1. `s3://mybucket/myapp/foo/data/{id}`: contains the actual data. `id` will be a UUID that is generated when the item is written to the store.
2. `s3://mybucket/myapp/foo/objects/{item_name}.{item_version}`: contains some system metadata about the item, such as its size, content type, date written, and an id. `item_version` is a compact timestamp of the form `LDS20260307.191028.123456Z`. `item_name` may contain `/` and `.` (e.g. `sensors/temperature/station42`, `model.json`), but must not contain `.LDS` as that pattern marks the separator between name and version.

The `objects/` key is written last and acts as the commit point — if a failure occurs before it is written, the item is invisible to readers. Orphaned `data/` objects may be left behind in this case and can be cleaned up by a garbage collection process.

`id` is a UUIDv4 (random). The uniform distribution across the key space ensures `data/` objects are evenly spread, enabling efficient parallelisation of whole-store operations (e.g. garbage collection, bulk export) by range-partitioning the UUID space.

The store should support "layering":
- A store can have multiple roots, which are called "layers". Each layer is a separate s3 location, such as `s3://mybucket/myapp/foo/layer1` and `s3://mybucket/myapp/foo/layer2`.
- When an item is written, it is written to the last layer.
- Listings are merged via a heap, such that all layers appear as a single store. If an item is deleted in a later layer, it will be marked as deleted in the merged listing, even if it exists in an earlier layer.
- the logic for listing will apply when reading the latest version of an item, so that if an item is deleted in a later layer, it will not be returned when reading the latest version of the item.
- a "version priority layer" can be designated, which will be used to determine the latest version of an item when there are multiple versions across layers. When no version priority layer is set, the last-writer-wins rule applies: the version with the highest `LDS` timestamp across all layers is used.

## implementation notes
- The store should use relative paths to the root location, so that it can be easily moved to a different location if needed.
- The store should take advantage of lexicographical ordering when creating deletion markers, so that it can efficiently list all items in the store and determine which items are deleted. Deletion markers are written to the `objects/` prefix as `{name}.{version}.{id}.DELETED` where `{id}` is the UUID of the version being deleted — since `.DELETED` sorts after the normal object entry with the same `{name}.{version}.{id}` UUID suffix, a lexicographic scan naturally surfaces that version's deleted state.
- metadata will be json documents. All metadata documents include a `metadata_version` field for future schema evolution, and a `user_metadata` sub-object for arbitrary user-supplied key-value pairs (kept separate from system fields to support independent indexing). For structured (Arrow) data, the data payload is stored as Feather v2 (Arrow IPC file format) with the schema embedded in the file footer. The `content_type` field records the compression codec used:
  ```json
  {
    "metadata_version": 1,
    "content_type": "arrow",
    "compression": "lz4",
    "user_metadata": {}
  }
  ```
  `compression` is one of `"lz4"`, `"zstd"`, or `"none"`. The original design stored schemas as separate content-addressed objects at `schemas/{sha256}` and recorded `arrow_schema_ref`/`arrow_version` in metadata; this was superseded by Feather v2's embedded schema, which eliminates the extra S3 round-trip and the `schemas/` prefix entirely.
- data can be structured as in a dataframe, unstructured json documents, or binary blobs. The content type will be specified in the metadata, and the store will not enforce any particular structure on the data.

## Language Design
- The main language will be rust, but we will also provide a python client for ease of use. The python client will wrap the rust library via PyO3/Maturin.
- Both the Rust library and Python client will use async I/O. The Rust implementation will use `tokio`. The Python client will expose an async API compatible with `asyncio`, using `pyo3-asyncio` to bridge the two runtimes.
- In the Python API, all version parameters that accept an `LDS` timestamp will also accept a Python `datetime` object. Utility methods will be provided to convert between `LDS` timestamps and Python `datetime` objects:
  - `lds_to_datetime(cds: str) -> datetime`
  - `datetime_to_lds(dt: datetime) -> str`
  - Python `datetime` objects passed as version parameters must be timezone-aware; naive datetimes should be rejected with a clear error.
- arrow will be used for structured data, and the store will support writing and reading arrow tables as a first-class data type.

## Future Work
- **Metadata index**: A future metadata index will enable rich querying over the store. Key design considerations:
  - The index must be **unstructured** — metadata is schemaless, so the index must handle arbitrary JSON documents without a predefined schema. Suitable backends include DuckDB (JSON support + file-backed), SQLite with JSON1, or a purpose-built inverted index.
  - The **`objects/` prefix is the changelog** — the index is fully reconstructible by scanning all `objects/` keys. Initial builds do a full scan; incremental updates can be driven by periodic scans filtered to LDS timestamps after a watermark, or by S3 event notifications (`s3:ObjectCreated` on the `objects/` prefix via SNS/SQS).
  - The index must apply the same **last-writer-wins and deletion-marker logic** as the store, including layer-aware merging.
  - The index should only need to read **metadata documents** — never `data/` objects. All queryable fields must be present in metadata.
  - The index is a **derived view**, never the source of truth. It can always be dropped and rebuilt from the store.
- **`compile(versions?: [LDS timestamp], from_date?: LDS timestamp, to_date?: LDS timestamp, schema_merge?: SchemaMergePolicy)`** -> Arrow table — appends versions of a structured data item into a single Arrow table. If `versions` is provided, those versions are used in the given order; otherwise all versions in the store are included, optionally filtered by `from_date`/`to_date`. `schema_merge` controls how schema differences across versions are handled (e.g. strict — fail on mismatch; union — merge fields; or none — no merging, all versions must share an identical schema).

## API Design
- `put` -> metadata
- `get(version?: LDS timestamp)` -> data, metadata
- `list(prefix?: string)` -> metadata — lists all versions of all items under an optional name prefix, sorted lexicographically by name then version. Deletion markers are included. Callers that want only the latest version per item must do the reduction client-side.
- `get_history(name: string, include_deleted?: bool)` -> [metadata] — returns the full version history of a single named item in ascending version order. Deletion markers are excluded by default.
- `delete` -> ()
