# LiminalDS — System Design

This document explains how LiminalDS (LDS) is put together and why. It covers:
- the key layout and its commit point;
- how versions, layers and deletion interact;
- why every listing streams;
- where storage backends and physical deletion sit;
- what each read costs;
- what LDS is not good at.

It is not a module reference: the `AGENTS.md` files give the rules and the
module map, and `README.md` gives the user-facing API. This document gives the
reasons behind those rules, so a proposed change can be judged without working
out the trade-offs again.

## 1. What LDS is

LDS is an append-only, versioned object store layered over plain storage: S3
buckets or local directories. Every write creates a new version. Nothing is
overwritten. Deletion is a marker, and physical removal is a separate tool.

Three properties shape the rest of the design:

- **Storage is dumb and enormous.** A store may hold billions of objects. The only
  operations LDS needs from storage are put, get and an ordered prefix listing.
  LDS keeps no separate index, database or lock service, and it needs none to be
  correct.
- **Readers never see partial writes.** Each version has a single commit point.
  Before that point the version doesn't exist; after it the version is complete.
- **Layers compose.** A store is an ordered list of roots, read as one merged
  store and written at the top. Copy-on-write clones and overlays are just
  stores with another layer on top.

LDS deliberately provides no transactions across items and no coordination
between writers in different processes (see section 9).

## 2. Keys and the commit point

Relative to each root, a version is stored under three keys:

| Key | Contents |
|---|---|
| `data/{tail}` | the payload |
| `metadata/{tail}` | the `SystemMetadata` JSON document |
| `objects/{name}.{version}` | nothing: a zero-byte index key |

A write puts them in that order, and the index key is the commit point. A
failure before it leaves an orphaned `data/` or `metadata/` object that no
listing reaches. Orphans are invisible and cost only space. LDS has no garbage
collector yet.

**Why the version has a random tail.** The tail is a UUIDv4 encoded as 32
lowercase hex digits.
- **Independent writers:** randomness keeps writers anywhere from producing the
  same version or sharing payload and metadata keys. A tail derived from the
  name or content would let two writers share keys and overwrite data a reader
  might be in the middle of reading.
- **Spread keys:** the random tail keeps `data/` and `metadata/` evenly spread,
  so a future collector or bulk export can split work by key range.
- **Self-describing versions:** a version names its own payload and metadata
  keys through its tail. The index key carries the name and complete version;
  a listing needs no separate identity lookup.

**Deletion is a marker.** `objects/{name}.{version}.DELETED` marks that
version deleted. It sorts immediately after its index key, so a listing sees a
version and its marker next to each other and decides between them without a
second lookup. Within one layer, a marker wins over a live entry for the same
name and version.

**Deletion targets versions, never names.** A deletion names one version, by
name and version, and hides exactly that version. LDS has no
operation that deletes "an item" or "the latest version". Deleting every
version of a name, or everything under a prefix, is an explicit, separate
request: `batch_delete`'s `all_versions` or `prefixes`, and the CLI's flags for
them. There is no way to make a name stop existing, because a name is only the
versions written under it. A caller that wants to replace an item writes a new
version.

**Names cannot contain `.LDS`.** The `.LDS` before the timestamp is the separator
between name and version in index keys, so `object_key` can split any key
unambiguously. The rule also gives the adjacency property that section 5 relies
on: every key belonging to an item starts with `{name}.LDS`, and no other item's
keys can fall between them. Names are otherwise free, including `/` hierarchy and
dots. Unsafe path segments (`.`, `..`, empty) and NUL are rejected so that names
map safely onto local paths.

Names are limited to **187 UTF-8 bytes per `/`-separated segment** and
**512 UTF-8 bytes in total**. Every backend must accept the same names so that a
store can move between them. The segment limit reserves 68 bytes for the
separator, 59-character version and deletion-marker suffix within a filesystem's
255-byte component limit.
The total limit leaves 436 bytes for the root prefix within S3's 1024-byte key
limit, after `objects/` and the 68-byte suffix.

**Keys are relative.** Every key is relative to its root, so a store can be moved,
copied or layered under another root without rewriting anything.

## 3. Versions and time

A version is a 26-character LDS timestamp, a `.`, and a random UUIDv4 tail
encoded as 32 lowercase hex digits:
`LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000`.
It is fixed-width at 59 characters. The timestamp part is UTC with microsecond
precision. Versions order by timestamp, then tail; this is their byte order.
The version is part of the index key, so a listing returns an item's versions
oldest first with no sorting.

The Rust type is `LdsVersion`. Its public `timestamp()` exposes the timestamp;
the tail is not exposed. A bare timestamp is never a version and is never
accepted where one is expected. Malformed versions produce `InvalidVersion`.

**Among live versions, the highest version is the latest: last writer wins.** This makes
reads deterministic with no coordination, at a known cost: a writer whose clock
runs ahead can win over a later write. Writers are expected to use NTP-synced
clocks.

Timestamps come from the wall clock. Writes within the same microsecond have
independent random tails, so they have distinct versions and order randomly,
not necessarily in write order.

## 4. Layering and the merge

A store with several layers reads as one store:

- **Writes** go to the last layer, including deletion markers for versions that
  live in lower layers.
- **Reads and listings** merge the layers' listings into one ordered stream.

The merge (`kway_merge`) takes one ordered listing per layer and keeps one head
entry per layer in a heap. Entries come out in index-key order, so all entries
for one `(name, version)`, from every layer, arrive together. `adjacency_dedup`
then picks one winner per `(name, version)`:

1. The highest layer wins.
2. Within a layer, a deletion marker wins over a live entry.

A deleted winner is dropped unless the caller asked to include deletions.

Merge order is byte order of the full key, `{name}.LDS…` included, not just the
name. That matters for names that share a prefix, such as `a` and `a-`: storage
lists `a-.LDS…` before `a.LDS…`. Each layer's listing and the merge must agree
on the same order, or a layer's deletion stops hiding the version below it.

**The latest version is the newest live version.** Reading the latest version
of an item merges its listing, drops deleted versions and keeps the last live
winner. Deleting the newest version therefore makes the previous live version
the latest. An item reads as missing only when none of its versions is live.
Every reader agrees on this: `get`, the lineage freshness check, and a caller
reducing `list` output to one version per item.

## 5. Scale: stream, never collect

LDS assumes a listing can be arbitrarily large: billions of keys under a prefix,
millions of versions of one item, or a directory nobody has pruned. So every
operation that walks a listing processes it as a stream, holding memory bounded
by the number of layers plus one storage page or one fixed-size batch. This
covers:
- storage listings;
- the merge;
- `list`, `list_prefixes` and `get_history`;
- latest-version lookups;
- `batch_delete`'s prefix and all-version expansion;
- hard deletion.

**Why this is a hard rule, not an optimization.** Collecting a listing into a
`Vec`, map or set works in tests and on small stores, and then fails in
production by running out of memory or stalling. The failure grows with data no
test contains. It's also the natural shortcut whenever code needs to "look at
everything first", and it has repeatedly been introduced as a simplification.
The rule exists so that it isn't.

**How code stays streaming:**

- **Merge, don't sort.** Order comes from storage listing order and the k-way
  merge. Nothing sorts a listing in memory.
- **Group by adjacency.** Every key of one item, and of one version, is adjacent
  in listing order (section 2). Code that works per item or per version groups
  consecutive entries and finishes a group when the key changes, holding one
  group at a time.
- **Work in bounded batches.** Operations that act on what they list, such as
  batch deletion by prefix and hard deletion, act in fixed-size batches as the
  listing streams. They never plan the whole prefix first.
- **Bounded results too.** A result that lists every affected item grows with the
  listing just as a collection does. Per-item results are streamed, or
  summarized as counts with a bounded sample.

**Backends follow the same rule, with one exception.** The S3 backend holds the
current page and one prefetched page. The local backend is exempt: filesystems
return directory entries unordered, and producing byte order in bounded memory
would take an index, in effect a small database. The local backend is for
development and modest stores, so it reads and sorts one directory at a time in
memory instead, and stays plain files. Its listings still reach the store as one
ordered stream, so the store and everything above it keep the rule.

## 6. Storage backends

The store reaches storage only through the `Storage` trait (`liminal-ds-storage`),
which has four operations on root-relative keys:
- `put`: write, replacing any existing value;
- `get`: read, with `NotFound` for a missing key;
- `list`: every key under a prefix, in byte order;
- `list_delimited`: keys and `/`-terminated common prefixes, in byte order.

The trait knows nothing about LDS key formats. It moves opaque bytes under opaque
keys. Everything LDS-specific stays in `liminal-ds`: key formats, versions, the
merge, commit order and logical deletion.

**The trait's contract is cloud object storage.** The store is designed for
cloud object stores, and it relies on what they guarantee:
- flat keys, with no directories;
- atomic, durable writes;
- read-after-write consistency;
- listings in strict byte order, streamed a page at a time.

The trait's doc comment spells these out, and every backend must provide them
whatever its medium. A backend that isn't a cloud store emulates one: the local
backend is, in effect, a mock cloud store. The contract covers what the store
observes, such as ordering, atomicity and flat keys, not how a backend works
inside, so the local backend may sort directories in memory to produce ordered
listings. That keeps the store free of special cases for particular backends.
It also means a backend's internal workarounds never leak into LDS semantics.

**Backends:**
- **S3 (`liminal-ds-s3-backend`):**
  - It owns the AWS SDK, root-prefix mapping, pagination and next-page prefetch.
  - It is optional: the `s3` Cargo feature, on by default, so local-only builds
    compile no AWS SDK.
  - A store loads AWS configuration only when it has an S3 layer.
- **Local (`liminal-ds-local-backend`):**
  - It maps keys to files under a `file:///abs/path` root, always built.
  - Each write goes to a temporary file, is synced, renamed into place, and its
    directories are synced, so an index key that exists after a crash is
    complete.
  - Each key lives at its own relative path, with no derived state beside it,
    so a local store can be copied to cloud storage with a plain sync that
    excludes `.tmp/`.
  - Listings read and sort one directory at a time in memory (see section 5).
  - Local stores need local disks and a case-sensitive filesystem. No NFS, no
    Windows.

`LiminalDS::new` picks a backend per layer, so one store can mix S3 and local
layers.

**Physical deletion is outside the store, on purpose.** The trait has no delete,
and `liminal-ds` cannot physically remove anything. That removes a whole class
of accidents from the library that every application links. Hard deletion lives
in `liminal-ds-deleter`:
- **The deleter decides what goes in two phases:** first it consumes the store's
  `batch_delete` prefix stream to completion, marking every live version with
  64 writes in flight. Only then does it start a second listing, including
  deleted winners. It never removes a still-live version: failed marker writes
  and concurrent writes can leave versions live, which are reported as skipped.
- **Index keys go first:** deleted versions are removed in batches of at most
  250 versions. All index keys in a batch are removed and the request completes
  before any marker, metadata or data is removed. Only versions whose index
  removal succeeded enter that second step, so a failure never leaves an index
  pointing at removed data. Local empty-directory pruning stays within the
  layout roots.
- **Outcomes stream too:** validation errors are returned up front; per-version
  outcomes report removal and failed keys, plans, live skips or marker failures.
  A terminal listing or request error ends the stream. Memory stays bounded by
  one batch plus listing state. Dry runs skip marker writes and stream plans,
  including the marker that would be written for each live version.
- **The backends do the removal:** each backend crate has free functions for it,
  behind a `hard-delete` feature that only the deleter turns on. Builds of
  `liminal-ds` alone, including the Python wheel, contain no physical-deletion
  code. CI's `make feature-check` enforces this.

## 7. URIs and lineage

An LDS URI names an item, optionally at a version.
- **Relative URIs** (`a/b?version=…`) are resolved against a store's layers.
- **Absolute URIs** name their backend, so they mean the same thing whichever
  store reads them:
  - `lds://s3:{bucket}/{prefix/}{name}`
  - `lds://file:/{abs/path}/{name}`

  Parsing alone can't tell where the root ends and the name begins. Resolving
  against a store picks the layer with the longest matching root.
- **Paths are literal:** no percent-encoding.

Lineage is recorded, not inferred. A `put` may carry
`user_metadata["parents"]`: a list of versioned URIs, validated at write time.
Callers SHOULD use relative, versioned URIs for same-store parents so those
references survive copying the store to another root, including between local
storage and S3. Cross-store parents MUST use absolute, versioned URIs and still
refer to the original store. The store preserves parents as written; it does not
rewrite or normalize them. Unversioned parents are rejected.

`get_lineage` resolves relative parents against the store containing the child
and absolute parents against the supplied stores. Graph keys are canonical,
absolute, versioned URIs. Graph parent references become canonical only when
those parents are fetched; depth-limited, unfetched parents remain as written.
Stored metadata is unchanged. Python's `parents_from` extracts metadata's
absolute `uri` fields unchanged; callers must explicitly choose relative
references for portability. A cross-store local URI
embeds an absolute machine path, so it resolves only where that path holds the store.

## 8. Read costs

Requests and round trips are what reads cost on S3. On a local root each request
is a file operation, so the difference between paths matters little.

| Read | Round trips |
|---|---|
| `get(name)`, latest | 3: LIST of the item's versions → metadata GET → data GET. The LIST grows with the item's history. |
| `get(name, version)` | 3: a narrow LIST of that version's keys → metadata GET → data GET |
| `get_metadata` | the same minus the data GET |
| `list`, `get_history` | one paginated LIST per layer, merged as it streams. With metadata: one GET per entry, run concurrently. |

The batch reads run single-item reads concurrently, 64 at a time by default.

A read always confirms the version is live, by listing it, before it returns the
payload. No read path skips the deletion check.

## 9. Async runtime

LDS is async Rust on tokio and creates no runtime of its own. Its futures run on
the caller's runtime.
- **What it needs from that runtime:** I/O and time drivers enabled. LDS spawns
  tasks for batch operations and S3 list prefetch, and uses the blocking pool
  for local file I/O.
- **Python:** the bindings bridge to asyncio through `pyo3-async-runtimes`.

Two consequences for callers:
- **Keep an S3-backed store on one runtime.** The AWS SDK's connection pool
  belongs to the runtime that opened each connection.
- **Dropping a batch call's future doesn't stop work already spawned.**

## 10. What this design is not good at

- **Coordination between writers.** There are no transactions across items, no
  compare-and-set and no locks. Two processes writing one name both succeed, and
  last-writer-wins picks one. Applications that need exclusion provide it
  themselves.
- **Clock skew.** Last-writer-wins trusts writers' clocks.
- **Space reclamation.** Logical deletion frees nothing. Hard deletion is an
  explicit tool, and orphans from failed writes are never collected.
- **Long histories.** Reading an item's latest version lists all of its
  versions, so the cost grows with its history.
- **Query.** There's no index over metadata. Finding items by metadata means
  listing them.

## 11. Future work

- **Metadata index.** An index for querying metadata. It would be:
  - **Schemaless:** metadata is arbitrary JSON.
  - **A derived view:** `objects/` is its changelog, so it can be built by a
    full scan and kept current from later versions or storage event
    notifications. It never becomes the source of truth.
  - **Consistent with the store:** it applies the same merge and deletion rules,
    and reads only `metadata/`, never `data/`.
- **`compile`.** Concatenate versions of a structured item into one Arrow table,
  selected by version list or time range, with a policy for schema differences.
