# CriticalDS

This is a data store built over S3. It is a distributed append-only data store.

> **Design Review Comments**
>
> The overall architecture is reminiscent of Delta Lake / Iceberg-style lakehouse designs, which is a well-validated pattern for S3-backed stores. The separation of `objects/`, `metadata/`, and `data/` namespaces is clean. A few observations:
>
> - **Object path design**: `item_version` is a compact timestamp with microsecond precision, prefixed with `CDS` — e.g. `CDS20260307.191028.123456Z`. Dot separators between the date, time, and microsecond components improve human readability while keeping the format purely alphanumeric (dots are S3-safe), and fixed-width components preserve correct lexicographic sort order. Aligns natively with Python `datetime` and Arrow's default timestamp resolution.
>
> - **Indirection via UUID**: Storing data and metadata at a UUID path rather than at the item path is a good choice — it makes atomic replacement safe and avoids overwriting in-flight reads. The `objects/` key acts as the index, which is familiar from object stores like Delta Log.
>
> - **Layering / deletion markers**: The heap-merge listing model is solid. Conflict resolution uses **last-writer-wins by timestamp**: the entry (including deletion markers) with the highest `CDS`-prefixed version timestamp across all layers takes precedence. This is simple and deterministic. One implication worth noting: clock skew between writers could cause a stale write to silently win if its timestamp is ahead. Recommend documenting that writers should use a time source with reasonable accuracy (e.g. NTP-synced); microsecond precision provides ample collision resistance given S3 write latencies are in the millisecond range.
>
> - **Relative paths**: Good call for portability. Worth noting this also enables cheap "copy-on-write" clones (a new store pointing at the same S3 prefix with an additional writable layer on top).
>
> - **API surface**: The four-operation API (`put`, `get`, `list`, `delete`) is intentionally minimal. `get` accepts an optional `version` parameter (a `CDS` timestamp) to retrieve a specific historical version; omitting it returns the latest version per the last-writer-wins rule.
>
> - **Arrow / structured data**: First-class Arrow support is a strong differentiator. Arrow schemas are stored as separate content-addressed objects at `schemas/{sha256}`, keeping metadata documents small regardless of schema complexity and deduplicating schemas shared across versions.
>
> - **Python client**: The Python client wraps the Rust library via PyO3/Maturin, keeping behaviour identical across both languages and avoiding a two-implementation maintenance burden. Both sides use async I/O — Rust via `tokio`, Python via `asyncio` bridged with `pyo3-asyncio`. All version parameters accept either a `CDS` timestamp string or a timezone-aware Python `datetime`; utility functions `cds_to_datetime` and `datetime_to_cds` are exposed for explicit conversion.

A store will be rooted in an s3 location such as `s3://mybucket/myapp/foo`.

When an item is written to the store, the following objects are created in order:
1. `s3://mybucket/myapp/foo/data/{id}`: contains the actual data. `id` will be a UUID that is generated when the item is written to the store.
2. `s3://mybucket/myapp/foo/metadata/{id}`: contains the full metadata document.
3. `s3://mybucket/myapp/foo/objects/{item_name}.{item_version}`: contains some system metadata about the item, such as its size, content type, date written, and and id. `item_version` is a compact timestamp of the form `CDS20260307.191028.123456Z`. `item_name` may contain `/` to allow a pseudo-folder hierarchy (e.g. `sensors/temperature/station42`), but must not contain `.` as it is used as the separator between name and version.

The `objects/` key is written last and acts as the commit point — if a failure occurs before it is written, the item is invisible to readers. Orphaned `data/` and `metadata/` objects may be left behind in this case and can be cleaned up by a garbage collection process.

`id` is a UUIDv4 (random). The uniform distribution across the key space ensures `data/` and `metadata/` objects are evenly spread, enabling efficient parallelisation of whole-store operations (e.g. garbage collection, bulk export) by range-partitioning the UUID space.

The store should support "layering":
- A store can have multiple roots, which are called "layers". Each layer is a separate s3 location, such as `s3://mybucket/myapp/foo/layer1` and `s3://mybucket/myapp/foo/layer2`.
- When an item is written, it is written to the last layer.
- Listings are merged via a heap, such that all layers appear as a single store. If an item is deleted in a later layer, it will be marked as deleted in the merged listing, even if it exists in an earlier layer.
- the logic for listing will apply when reading the latest version of an item, so that if an item is deleted in a later layer, it will not be returned when reading the latest version of the item.
- a "version priority layer" can be designated, which will be used to determine the latest version of an item when there are multiple versions across layers. When no version priority layer is set, the last-writer-wins rule applies: the version with the highest `CDS` timestamp across all layers is used.

## implementation notes
- The store should use relative paths to the root location, so that it can be easily moved to a different location if needed.
- The store should take advantage of lexicographical ordering when creating deletion markers, so that it can efficiently list all items in the store and determine which items are deleted. Deletion markers are written to the `objects/` prefix as `{name}.{version}.DELETED` — since `.DELETED` sorts after any `CDS` timestamp suffix, a lexicographic scan naturally surfaces the latest state of each item.
- metadata will be json documents. All metadata documents include a `metadata_version` field for future schema evolution, and a `user_metadata` sub-object for arbitrary user-supplied key-value pairs (kept separate from system fields to support independent indexing). For structured (Arrow) data, the metadata document will include a reference to the Arrow schema stored as a separate content-addressed object at `schemas/{sha256}` under the store root (e.g. `s3://mybucket/myapp/foo/schemas/a3f9c2...`). The schema object contains the base64-encoded Arrow IPC flatbuffer. The metadata also records the Arrow version used to write the schema:
  ```json
  {
    "metadata_version": 1,
    "content_type": "arrow",
    "arrow_schema_ref": "schemas/a3f9c2...",
    "arrow_version": "18.0.0",
    "user_metadata": {}
  }
  ```
  Schemas are deduplicated by content hash — many versions sharing the same schema incur only a single S3 object.
- data can be structured as in a dataframe, unstructured json documents, or binary blobs. The content type will be specified in the metadata, and the store will not enforce any particular structure on the data.

## Language Design
- The main language will be rust, but we will also provide a python client for ease of use. The python client will wrap the rust library via PyO3/Maturin.
- Both the Rust library and Python client will use async I/O. The Rust implementation will use `tokio`. The Python client will expose an async API compatible with `asyncio`, using `pyo3-asyncio` to bridge the two runtimes.
- In the Python API, all version parameters that accept a `CDS` timestamp will also accept a Python `datetime` object. Utility methods will be provided to convert between `CDS` timestamps and Python `datetime` objects:
  - `cds_to_datetime(cds: str) -> datetime`
  - `datetime_to_cds(dt: datetime) -> str`
  - Python `datetime` objects passed as version parameters must be timezone-aware; naive datetimes should be rejected with a clear error.
- arrow will be used for structured data, and the store will support writing and reading arrow tables as a first-class data type.

## Future Work
- **Metadata index**: A future metadata index will enable rich querying over the store. Key design considerations:
  - The index must be **unstructured** — metadata is schemaless, so the index must handle arbitrary JSON documents without a predefined schema. Suitable backends include DuckDB (JSON support + file-backed), SQLite with JSON1, or a purpose-built inverted index.
  - The **`objects/` prefix is the changelog** — the index is fully reconstructible by scanning all `objects/` keys. Initial builds do a full scan; incremental updates can be driven by periodic scans filtered to CDS timestamps after a watermark, or by S3 event notifications (`s3:ObjectCreated` on the `objects/` prefix via SNS/SQS).
  - The index must apply the same **last-writer-wins and deletion-marker logic** as the store, including layer-aware merging.
  - The index should only need to read **metadata documents** — never `data/` objects. All queryable fields must be present in metadata.
  - The index is a **derived view**, never the source of truth. It can always be dropped and rebuilt from the store.
- **`compile(versions?: [CDS timestamp], from_date?: CDS timestamp, to_date?: CDS timestamp, schema_merge?: SchemaMergePolicy)`** -> Arrow table — appends versions of a structured data item into a single Arrow table. If `versions` is provided, those versions are used in the given order; otherwise all versions in the store are included, optionally filtered by `from_date`/`to_date`. `schema_merge` controls how schema differences across versions are handled (e.g. strict — fail on mismatch; union — merge fields; or none — no merging, all versions must share an identical schema).

## API Design
- `put` -> metadata
- `get(version?: CDS timestamp)` -> data, metadata
- `list(prefix?: string, latest_only?: bool)` -> metadata — lists items under an optional name prefix. Returns all versions sorted lexicographically by name then version. If `latest_only` is true, the library scans all matching versions and returns only the highest-version entry per name; this is O(total versions under the prefix) since S3 has no native "last key per group" operation. Deletion markers are respected in both modes.
- `list_versions(name: string)` -> [metadata] — returns all versions of a single named item in ascending version order, including deletion markers.
- `delete` -> metadata
