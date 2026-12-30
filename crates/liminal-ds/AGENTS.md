# Core Rust crate

`liminal-ds` is the core library, imported as `liminal_ds`. See the
[root instructions](../../AGENTS.md) for repository-wide concepts and workflow.

## Modules

- `src/lib.rs`: public modules and API re-exports.
- `src/store.rs`: `LiminalDS`, merged reads/listings, batch operations and lineage traversal.
- `src/storage/`: crate-private backend boundary. `Storage` provides four
  operations on root-relative keys: `put`, `get`, `list` and `list_delimited`.
  It deliberately has no delete operation; physical deletion belongs to the
  hard-delete crate. `S3Storage` is the only backend and the only code in this
  crate that touches the AWS SDK. It owns root-prefix mapping, pagination,
  next-page prefetch and backend errors; the store owns LDS semantics.
- `src/layer.rs`: `Layer::parse` validates and canonicalizes roots into a private
  root string and a typed `Location` (`S3 { bucket, prefix }` or `Local { path }`).
  Accepted forms are `s3://bucket[/prefix]` with a nonempty bucket and no empty
  prefix segments, and `file:///absolute/path` with no empty, `.` or `..` path
  segments. One optional trailing slash is removed; paths are literal, without
  percent-decoding. `root()` and `location()` expose the parsed result. Local
  `file://` roots parse, but no backend serves them yet. The store chooses
  backends; S3 storage and the deleter own their S3 key joining.
- `src/object_key.rs`: key-format helpers (`object_key`, `deletion_key`, `data_key`, `metadata_key`, `objects_prefix`), name validation, key parsing and listing entry types. Put new key formats here.
- `src/timestamp.rs`: `LdsTimestamp` parsing, formatting, datetime conversion and serialization.
- `src/uri.rs`: `LdsUri` parsing, construction, resolution and operation-specific target validation.
- `src/metadata.rs`: `SystemMetadata`, content types, compression enums and serialization.
- `src/feather.rs`: Feather v2/Arrow IPC encoding and decoding.
- `src/json_codec.rs`: compression and decompression of serialized JSON bytes.
- `src/error.rs`: `LiminalDsError` and error conversions.

## Public store API

`store.rs` owns these `LiminalDS` methods:

- `new`: async construction from root URLs using environment AWS configuration.
- `put`: stores `Bytes` with `ContentType` and JSON user metadata, returning
  `SystemMetadata`. It has no separate `mime_type` or `compression` arguments;
  those details belong to `ContentType`.
- `get`: raw bytes, metadata and serving layer index; `get_metadata`: metadata
  and layer index without fetching the payload. Both accept an optional version.
- `put_json` / `get_json`: serialize/compress and deserialize/decompress
  `serde_json::Value`, with explicit `JsonCompression` on writes.
- `put_feather` / `get_feather`: encode and decode `RecordBatch`, with explicit
  `FeatherCompression` on writes. Typed getters also return metadata and the
  serving layer index.
- `list` / `list_with_metadata`: streams of lightweight entries / full metadata
  with layer indices, covering all matching versions, not only the latest.
- `list_prefixes` / `list_prefixes_with_metadata`: hierarchical streams of
  `PrefixEntry` directories and leaves. Lightweight leaves carry layer indices;
  full-metadata leaves carry only `SystemMetadata`.
- `get_history` / `get_history_with_metadata`: fallible stream construction for
  one item's full history, oldest first, with lightweight entries / metadata
  and layer indices. Listing/history methods take `include_deleted`.
- `delete`: logical deletion of an explicit version, or the latest if unspecified.
- `batch_delete`: accepts `BatchDeleteSpec`; returns `BatchDeleteResult` with
  `deleted` names and per-item `errors`. Spec fields are additive: `names`
  targets latest versions; `versions` contains `(name, version, Option<Uuid>)`
  triples (a supplied ID avoids lookup); `all_versions` targets every live
  version of each name; `prefixes` discovers live versions by prefix;
  `concurrency` caps writes (default 16). Expansion is not atomic.
- `batch_get_metadata`, `batch_get_raw`, `batch_get_feather`: accept
  `(name, Option<LdsTimestamp>)` items, preserve input order and return per-item
  results, including serving layer indices. Concurrency defaults to 64.
  Batch reads and deletion panic on zero concurrency.
- `layers`: borrowed layer slice; `write_layer`: optional last layer;
  `layer`: optional layer by index; `layer_roots`: borrowed root URL strings.

The free function `get_lineage` walks `user_metadata["parents"]` across supplied
stores and returns URI-keyed `LineageNode`s, with optional depth, freshness checks
and concurrency. Rust has no `batch_get` or `put_dataframe` methods.

## Tests

Unit tests are inline `#[cfg(test)]` modules; run `make rust-test` from the root.
`tests/integration_*.rs`, supported by `tests/common/`, are `#[ignore]`d S3 tests.
Run them through `make integration-test` or individually with
`cargo test -p liminal-ds --test <name> -- --ignored`; prerequisites are in the
[root build-and-test instructions](../../AGENTS.md#build-and-test).
