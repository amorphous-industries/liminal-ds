# Python bindings

PyO3 `cdylib` crate `liminal-ds-py` has the Rust target name `liminal_ds`.
Maturin builds the Python package `liminal_ds` from `python/liminal_ds/`,
with native extension `liminal_ds._liminal_ds`.

## Ownership and rules

- `src/lib.rs` owns Python↔Rust conversion, the tokio/asyncio bridge via
  `pyo3-async-runtimes`, and `LiminalDsError`→Python exception mapping, not store
  logic; store operations belong to the core crate.
- `python/liminal_ds/_liminal_ds.pyi` is the public typed API: update it with
  every binding change. `__init__.py` re-exports the public extension symbols;
  `lineage.py` holds `parents_from`, extracting parent URIs from metadata.
- Keep this crate's `arrow` dependency on the same major version as the core
  crate's: arrays cross the boundary through the Arrow FFI.

## Python API

Operations are awaitable except constructors, properties, URI/time helpers,
and the async iterators returned by listing/history and batch deletion.

- Construct synchronously with `LiminalDS(layers)`, or prefer
  `await LiminalDS.create(layers)` in async code. Both accept keyword-only
  `clock_check=None`: `"off"`, `"warn"` or `"error"` is parsed by core's
  `ClockCheck` and overrides the environment/default; `None` delegates to
  core's `new`. The `layers` property returns S3 root URLs.
- `put(name, data, content_type, user_metadata=None, mime_type=None,
  compression="default")` adds serialization and MIME/compression options to
  Rust's raw-byte API. Types are `json`, `feather`, and `binary`; default
  compression resolves to `"none"` for JSON and `"lz4"` for Feather.
  `get(name, version=None)` auto-deserializes to a Python object, RecordBatch,
  or bytes and returns `(data, metadata)`.
- `put_json(name, data, user_metadata=None, *, compression="none")` has
  **keyword-only compression**; `get_json` returns `(object, metadata)`.
- `put_feather` accepts a pyarrow RecordBatch/Table; `put_dataframe` accepts a
  pandas DataFrame and has `preserve_index=False`. Both default to
  `compression="lz4"` and accept `user_metadata`. `get_feather` and
  Python-only `get_dataframe` return `(value, metadata)`.
- `get_metadata(name, version=None)` fetches metadata without the data blob. Getters with a
  `version` argument accept a full 59-character LDS version string: timestamp,
  `.`, and a random UUIDv4 tail encoded as 32 lowercase hex digits. Bare
  timestamps are rejected; malformed versions raise `ValueError`.
- `stream(name, version=None, range=None)` returns metadata and an async
  iterator of raw stored byte chunks of at most 8 MiB, without decoding or
  decompression. The optional `(start, end)` byte range is half-open, with
  `end` clipped to the payload size.
- `list(prefix=None, include_deleted=False, *, fetch_metadata=False,
  hierarchical=False, include_labels=False)` yields all versions, not just latest versions.
  `fetch_metadata` selects full metadata instead of lightweight entries;
  `hierarchical` interleaves directories and leaves in one byte-ordered stream.
  `include_labels` shows exact-prefix labels on directories, and includes labeled
  prefixes and typed leaves in flat listings; it excludes the listed prefix's own labels.
- `set_prefix_labels(prefix, *, add=[], remove=[])` and
  `get_prefix_labels(prefix)` update and read exact-prefix labels, without inheritance.
  Prefixes are store-relative, non-root and `/`-terminated, not URIs. Labels use
  1–40 characters from `a-z`, `0-9`, `-` and `_`, with at most 16 when adding.
  Adds precede removals, without atomicity; invalid arguments raise `ValueError`.
- `get_history(name, fetch_metadata=False, include_deleted=False)` yields one
  item's history with the same lightweight/full-metadata choice.
- Python-only `batch_get(uris, *, concurrency=None)` auto-deserializes;
  `batch_get_json`, `batch_get_metadata`, `batch_get_raw`, and
  `batch_get_feather` select the result type. All return ordered lists with
  per-item exception objects on failure.
- `delete(name, version)` logically deletes exactly one version, named
  explicitly; deleting "the latest" or a whole name is not supported. Use
  `batch_delete(versions=..., all_versions=..., prefixes=..., concurrency=...)`
  for batches: explicit `(name, version)` pairs (checked against the merged
  winner), all live versions by name, or live items by prefix. Returns an
  async iterator of per-item outcome dicts with `name`, `version` (full version string or `None`),
  and `error` (message or `None` on success). Outcomes stream as writes finish,
  in any order, with memory bounded by concurrency (default 16); duplicate
  targets each produce an outcome.
- Module-level `get_lineage(stores, name, *, version=None, depth=None,
  check_fresh=False, concurrency=None)` returns a URI-keyed ancestry graph.
  `lds_to_datetime(version)` takes a full version and returns its timestamp
  as a Python datetime.
- `LdsUri` supports `parse`, `relative`, `relative_unversioned`, `absolute`,
  and `absolute_unversioned`; exposes `name`, `version`, `bucket`, `prefix`,
  `is_versioned`, and `is_absolute`, with string conversion, equality, hashing.

## Build and test

- From the root, `make dev` builds/installs the extension; from this directory,
  use `maturin develop`.
- `tests/test_unit.py`: `make python-test`.
- `tests/test_integration.py`: S3 tests included in `make integration-test`;
  see the [root instructions](../../AGENTS.md) for prerequisites.
- `pyrightconfig.json` limits pyright to this package's `python/` and `tests/`;
  other repository packages are not type-checked by that invocation.
