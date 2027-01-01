# Core Rust crate

`liminal-ds` is the core library, imported as `liminal_ds`. See the
[root instructions](../../AGENTS.md) for repository-wide concepts and workflow.

## Features

The default `s3` feature enables the S3 backend and AWS SDK. Disable default
features for a local-only build. Without `s3`, constructing a store with an S3
root returns `LiminalDsError::InvalidRoot` with the message
`this build does not include the S3 backend`. Root and URI parsing remain
backend-neutral.

## Modules

- `src/lib.rs`: public modules and API re-exports.
- `src/store.rs`: `LiminalDS`, merged reads/listings, batch operations and lineage traversal.
- Storage boundary: the store uses `Storage` from `liminal-ds-storage`; construction selects the backend per layer.
- Private `src/clock_check.rs`: owns service-clock measurement, the 1 s tolerance,
  2 s timeout, process-wide first-measurement cache and warn-once message. It asks
  only the write layer through `Storage::service_time`; local clocks are skipped.
- Public `ClockCheck` (`Off`, `Warn`, `Error`), re-exported from `lib.rs`, owns the
  single string parser for `off`, `warn` and `error`. Clock checks detect gross
  skew; they never correct version timestamps.
- Streaming merges (see "Scale" in the [root instructions](../../AGENTS.md#key-concepts)):
  - `kway_merge` holds one head entry per layer in a `BinaryHeap`.
  - `adjacency_dedup` holds only the current `(name, version)` group.
  - A latest-version lookup consumes the merged stream and keeps only the last live winner. Deleted versions never count as latest.
  - Build new listing operations from these and keep them streaming.
  - `list_prefixes` yields leaves and directory prefixes merged in byte order, without accumulating directories. Directory entries carry byte-ordered labels. Waiting labels use a nested stack bounded by name length, never buffered listing entries.
  - Label states merge by full key before removed winners are discarded. Flat label listings hold only one prefix's labels at a time.
  - `batch_delete` expands `prefixes` and `all_versions` as it streams, in bounded batches, and its result doesn't grow with the listing.
- `src/layer.rs`: `Layer::parse` validates and canonicalizes roots into a private
  root string and a typed `Location` (`S3 { bucket, prefix }` or `Local { path }`).
  Accepted forms are `s3://bucket[/prefix]` with a nonempty bucket and no empty
  prefix segments, and `file:///absolute/path` with no empty, `.` or `..` path
  segments. One optional trailing slash is removed; paths are literal, without
  percent-decoding. `root()` and `location()` expose the parsed result.
- `src/object_key.rs`: key-format helpers (`object_key`, `deletion_key`, `data_key`, `metadata_key`, `objects_prefix`), name validation, key parsing and listing entry types. It owns prefix label keys, label/prefix validation and the removed-label body. Names reserve both `.LDS` and `.LABEL`. Put new key formats here.
- `src/timestamp.rs`: `LdsTimestamp` parsing, formatting, datetime conversion and serialization of the timestamp part of a version.
- `LdsVersion` is the 59-character timestamp-plus-random-UUIDv4-tail version. Its public `timestamp()` exposes the timestamp; the tail is not exposed. Bare timestamps are not versions; malformed versions produce `InvalidVersion`.
- `src/uri.rs`: `LdsUri` parsing, construction, resolution and operation-specific target validation.
- `src/stream.rs`: public `StreamWriter`, `StreamReader`, `StreamFollower` and
  `FollowEvent`, re-exported from `lib.rs`. Stream handles own their storage
  handles and layer information without borrowing the store.
- `src/metadata.rs`: `SystemMetadata`, content types, compression enums and serialization.
- `src/feather.rs`: Feather v2/Arrow IPC encoding and decoding.
- `src/json_codec.rs`: compression and decompression of serialized JSON bytes.
- `src/error.rs`: `LiminalDsError` and error conversions.

## Public store API

The store owns LDS semantics: key formats, version/layer merging and logical
deletion remain separate from backend byte storage. Preserve data → metadata →
zero-byte index write ordering on every backend; the index is the commit point.
Physical deletion belongs to the hard-delete crate.

`store.rs` owns these `LiminalDS` methods:

- `new`: async construction from S3 (`s3://bucket/prefix`) and local
  (`file:///abs/path`) root URLs. Layers may mix both backends; writes go to the
  last layer. Load environment AWS configuration only when an S3 layer exists;
  all-local stores need neither AWS configuration nor AWS credentials. Resolves
  `LDS_CLOCK_CHECK` with `ClockCheck::from_str`, defaulting to `Warn`, then calls
  `with_clock_check`.
- `with_clock_check`: constructs with an explicit `ClockCheck`, without reading
  the environment. Awaits the write-layer check before building the store;
  empty stores skip it. Lower layers are never probed.
- `put`: stores `Bytes` with `ContentType` and JSON user metadata, returning
  `SystemMetadata`. It has no separate `mime_type` or `compression` arguments;
  those details belong to `ContentType`.
- `create_stream`: public append-stream creation; validates like `put` and returns
  `(StreamWriter, StreamReader)` (see below).
- `follow_stream(&str, from)`: synchronously validates an absolute, versioned URI
  and returns `Result<StreamFollower>` starting at byte offset `from`.
- `get`: raw bytes, metadata and serving layer index; `get_metadata`: metadata
  and layer index without fetching the payload. Both accept an optional version.
- `stream(name, version, range)`: Rust-only async read returning metadata, serving
  layer index and a stream of stored bytes, without decoding or decompression.
  Calls `get_metadata` to resolve and pin a live version before returning the
  stream; uncommitted append streams are `ItemNotFound`. An optional half-open
  range is clipped to metadata size; `None` reads the whole payload. Empty clipped
  ranges make no data requests. Each poll requests at most one chunk, and a
  missing data object yields `ItemNotFound`; chunks do not recheck liveness.
  A private committed-read helper is shared with `read_range`. The crate-private
  committed-read chunk-size constant is 8 MiB and also governs the follower.
- `put_json` / `get_json`: serialize/compress and deserialize/decompress
  `serde_json::Value`, with explicit `JsonCompression` on writes.
- `put_feather` / `get_feather`: encode and decode `RecordBatch`, with explicit
  `FeatherCompression` on writes. Typed getters also return metadata and the
  serving layer index.
- `list` / `list_with_metadata`: streams of lightweight entries / full metadata
  with layer indices, covering all matching versions, not only the latest.
- `list_prefixes` / `list_prefixes_with_metadata`: hierarchical streams of
  `PrefixEntry` directories and leaves. Lightweight leaves carry layer indices;
  full-metadata leaves carry only `SystemMetadata`. Directories are
  `PrefixEntry::Directory { name, labels }`, with labels in byte order, empty
  when unlabeled. Label keys, including removed ones, can keep ancestor
  directories visible without items; do not filter them out.
- `list_with_labels` / `list_with_labels_and_metadata`: flat streams with the
  same leaves and leaf order as `list`, plus directories for prefixes with
  present labels, including empty and nested prefixes. Leaves retain layer
  indices; metadata fetching is ordered and bounded.
- `get_prefix_labels`: reads only an exact prefix's label keys on every layer,
  returning merged present labels in byte order, without truncation.
- `set_prefix_labels`: validates a plain store-relative non-root prefix ending
  in `/` and every label before I/O; labels are 1–40 characters from `a-z`,
  `0-9`, `-` and `_`. Reject overlapping add/remove sets. Empty requests do no
  I/O. Adding checks a resulting limit of 16 labels before writing; removal-only
  calls do not. All adds finish before removals start, and failed adds prevent
  removals. Always write requested states to the top layer. The limit is checked,
  not locked. Label keys are replaceable, unlike version index/deletion keys;
  zero size means present, any other size removed. Logical deletion (including
  `batch_delete`), `purge_staging` and `abandon_stream` do not change them.
  Hard deletion removes matching present and removed label keys last, only
  after a complete version run without live skips, failed marker writes or
  failed keys; otherwise they remain because they describe remaining contents.
- `prefix_label_keys(layer, target)`: streams physical `PrefixLabelKey { key,
  prefix, label }` entries on one layer, present or removed, whose labeled
  `/`-terminated prefix starts with the target. Keys are root-relative. A
  `/`-terminated target includes its own labels as well as descendants; an
  empty target covers every label. The store owns selection and key parsing;
  the deleter decides when removal is safe.
- `get_history` / `get_history_with_metadata`: fallible stream construction for
  one item's full history, oldest first, with lightweight entries / metadata
  and layer indices. Listing/history methods take `include_deleted`.
- `delete`: logical deletion of exactly one version, named explicitly. Deleting "the latest" or a whole name is not supported (see "Deletion markers" in the [root instructions](../../AGENTS.md#key-concepts)).
- `batch_delete`: takes `BatchDeleteSpec` by value; returns a Send stream of
  `DeleteOutcome { name, version, result }`. Version is absent for invalid names
  or failed source listings. Each explicit `versions` tuple and each live version
  actually yielded by `all_versions` or `prefixes` gets an outcome; repeated targets
  are not deduplicated. Expansion and writes overlap, so later listings may skip
  versions already deleted by this batch. Overlapping listings have no fixed
  outcome count. Spec fields are additive: `versions` contains `(name, version)`
  pairs whose merged winners are checked; `all_versions` targets every live
  version of each name; `prefixes` discovers live versions by prefix;
  `concurrency` caps in-flight lookups and marker writes (default 16). Expansion is not atomic.
- `batch_get_metadata`, `batch_get_raw`, `batch_get_feather`: accept
  `(name, Option<LdsVersion>)` items, preserve input order and return per-item
  results, including serving layer indices. Concurrency defaults to 64.
  Batch reads and deletion panic on zero concurrency.
- `layers`: borrowed layer slice; `write_layer`: optional last layer;
  `layer`: optional layer by index; `layer_roots`: borrowed root URL strings.

The free function `get_lineage` walks `user_metadata["parents"]` across supplied
stores and returns URI-keyed `LineageNode`s, with optional depth, freshness checks
and concurrency. Rust has no `batch_get` or `put_dataframe` methods.

## Append streams

- `create_stream` writes `events/stream/{name}.{version}` with `content_type`
  and `user_metadata`, then `staging/{tail}.head` with name, version and length 0.
  Key helpers belong in `object_key.rs`; staging and events never appear in
  ordinary listings.
- `create_stream` returns an independently owned writer/reader pair. The writer
  owns appends and publication; the reader can outlive the writer and store.
  `StreamReader::changed().await` returns `()`, notifying local consumers after
  successful sync and commit. Notifications may coalesce; they are hints to read
  again, not a queue of segments. A closed writer resolves `changed` immediately.
- `StreamFollower::next().await` returns `Result<FollowEvent>`. `Bytes` carries
  the next raw chunk and advances the byte cursor: one segment's remaining bytes
  while using staging, or at most 8 MiB from the composed data once publication
  is observed (not necessarily immediately when the writer commits).
  `Pending` means no more durable bytes are currently available, not EOF: the
  writer may be slow or dead. `Committed` means all committed bytes have been
  read; `Deleted` means that exact version was logically deleted. Terminal
  events repeat on subsequent calls. Followers cross publication using committed
  data even after staging is removed, preserving their byte offset.
- Following has no background polling, sleeps or timers. Callers decide when to
  retry after `Pending`; a colocated reader's `changed` notification can wake
  them. `StreamReader::next` uses the watch channel for durable length and
  committed `SystemMetadata`. Only when a staged read fails before a commit
  notification does it list the exact-version index, to detect a publication
  it was not told about (or deletion). After an abandoned writer,
  it drains synced bytes and returns `Pending`. `Committed(SystemMetadata)` and
  `Deleted` repeat forever. After initial start-event verification, followers
  seek staging strictly after the current end-offset key with one staging LIST,
  then use a ranged GET for bytes or an exact-version index LIST to detect
  publication, including marker-only deletion. No separate marker GET is made
  until committed metadata is cached.
  Closing a writer does not imply commit and cannot distinguish a dead
  writer from a slow one for remote followers.
- `StreamWriter` exposes `uri`, `version`, `append`, `sync` and `commit`.
  `append` buffers bytes without I/O. `sync` durably writes segments at
  `staging/{tail}/{end:020}` and advances the head; retain pending state across
  failures so retries neither lose nor duplicate bytes.
- `commit` flushes pending bytes and publishes an ordinary, `get`-readable
  version using the normal data → metadata → index commit order. Only after
  publication, best-effort disposal tagging marks every segment and the head for cleanup;
  cleanup failure must not undo the commit.
- `durable_length(uri)` returns the durable byte length before or after commit.
  Before commit it requires the start event, so staging left by hard deletion
  is `ItemNotFound`.
  `read_range(uri, start..end)` streams raw byte chunks, clipped to the durable
  length, holding only one segment's overlapping bytes at a time. Empty ranges
  validate the URI, then yield nothing and perform no I/O. Neither method follows
  or polls a writer.
- Both require an absolute, versioned `lds://` URI (such as `writer.uri().to_string()`).
  Relative or unversioned input is `InvalidLdsUri`; an unmatched root is
  `ReadLayerMismatch`. The longest matching layer root owns all reads; these
  operations do not merge layers. Each nonempty read first makes one narrow
  index LIST; a deletion marker returns `ItemNotFound`.
- Committed length costs that LIST plus one metadata GET. A committed range
  adds one ranged data GET per chunk of at most 8 MiB if it overlaps the payload.
  Uncommitted length adds one head GET and one segment LIST when the hint is
  correct, seeking directly to the hinted segment, regardless of earlier stream
  length. A zero or
  ahead-of-segments hint lists from the start; an ahead hint needs a second LIST.
  Listings paginate if necessary. Staged length checks validate the decoded
  head's name and full version, returning `ItemNotFound` on mismatch. A missing
  head requires an exact name/version event GET: a missing event returns
  `ItemNotFound`; an existing event returns `StagingMissing`. A staged length
  below the hint or `StagingMissing` conditionally adds one exact-version index
  recheck; publication uses metadata size, otherwise the original length or
  error is returned. The hint is never authoritative; deletion propagates.
- Nonempty staged ranged reads cost one index LIST plus one fixed exact
  name/version event GET (returning `ItemNotFound` if absent), then one segment
  LIST seeking strictly after the start-offset key and one ranged GET per
  overlapping segment. Requests depend
  on the requested segments/pages, not preceding stream length. No head read or
  scan from the beginning is needed. If staged EOF or `StagingMissing` leaves
  the range unfinished, one exact-version index recheck detects publication or
  deletion. Publication adds a metadata GET and, for a nonempty remaining span,
  one ranged data GET per chunk of at most 8 MiB from the next unread byte.
  Otherwise the original EOF or staging error is retained. There is no polling
  or replay.
- `StagingMissing { uri }` means staging segments are missing or not contiguous
  (also returned when a start event exists without its head). Length checks
  contiguity over the listed suffix; range reads check it over the requested
  span. No reopening/resuming streams is provided.

### Discovery and staging inspection

- `stream_status(uri)` requires an absolute, versioned URI and resolves its own
  layer, like `durable_length`. It returns `StreamStatus::Uncommitted`,
  `Committed` or `Deleted`; a deletion marker proves publication. Without either
  a start event or an index key, it returns `ItemNotFound`.
- `list_uncommitted_streams(prefix: Option<&str>)` streams matching start events
  in name/version key order, merging layers and reporting duplicate events only
  once from the highest layer. A merge join against the ordinary merged index
  listing **including deleted versions** excludes all published versions.
  Entries carry name, version, absolute URI, layer index, content type, user
  metadata and durable length (`None` for missing or broken staging). Metadata
  and staged length are read as each entry is yielded. Open streams are included:
  discovery cannot distinguish a slow writer from an abandoned one.
- `staged_streams(layer)` uses a delimited `staging/` listing, holding one stream
  at a time. Each entry carries its tail, optional name/version from its head,
  and `StagedStreamState`. Each distinct valid tail gets an exact head GET,
  even if only its segment directory was listed. A stream with segments and
  a confirmed absent head is orphaned; malformed heads fail closed.
  Classification GETs the start event and lists the exact name/version index
  prefix on that layer only; another layer does not determine its state.
- `staging_keys(layer, tail)` streams the head and all segment keys under
  `staging/{tail}/` in key order, after an exact head GET yields an existing
  head first. Per-tail listing never scans sibling tails.
  None of these inspection methods deletes or rewrites anything, and ordinary
  listings and history still include only committed versions.

| Start event | Index key or deletion marker | Staging state |
| --- | --- | --- |
| present | absent | `Uncommitted` |
| present | present | `Committed` |
| absent | any | `Orphaned` |

After the initial start-event verification, an uncommitted poll returning
`Pending` costs one staging LIST and one exact-version index LIST; a poll
returning bytes costs one staging LIST and one ranged GET. The index LIST detects
publication including marker-only deletion, without a separate marker GET.
Listings may paginate. Only once committed metadata is cached does a follower
use a separate deletion-marker GET before reading composed data.
Discovery and staging inspection stay streaming: one merge head per layer,
one entry from each side of the merge join, or one staging stream at a time.

## Tests

Unit tests are inline `#[cfg(test)]` modules. `tests/local_store.rs` exercises
local stores without AWS credentials. Run both with `make rust-test` from the root.
`../liminal-ds-s3-integration/tests/integration_*.rs`, supported by that package's
`tests/common/`, are `#[ignore]`d S3 tests. Run them through
`make integration-test` or individually with
`cargo test -p liminal-ds-s3-integration --test <name> -- --ignored`; prerequisites are in the
[root build-and-test instructions](../../AGENTS.md#build-and-test).
