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
buckets or local directories. Payload writes create new versions; their index
keys and deletion markers are never overwritten. Prefix labels are replaceable
annotations, not versions. Deletion is a marker, and physical removal is a
separate tool.

Three properties shape the rest of the design:

- **Storage is dumb and enormous.** A store may hold billions of objects. The only
  operations LDS needs from storage are byte writes, reads (including ranges),
  ordered prefix listings, streaming composition and disposal tagging.
  LDS keeps no separate index, database or lock service, and it needs none to be
  correct.
- **Readers never see partial writes.** Each version has a single commit point.
  Before that point ordinary reads and listings don't see the version; after it
  the version is complete. Explicit stream readers can read durable staging
  before publication.
- **Layers compose.** A store is an ordered list of roots, read as one merged
  store and written at the top. Copy-on-write clones and overlays are just
  stores with another layer on top.

LDS deliberately provides no transactions across items and no coordination
between writers in different processes (see section 9).

## 2. Keys and the commit point

Relative to each root, a committed version is stored under three keys:

| Key | Contents |
|---|---|
| `data/{tail}` | the payload |
| `metadata/{tail}` | the `SystemMetadata` JSON document |
| `objects/{name}.{version}` | nothing: a zero-byte index key |

A write puts them in that order, and the index key is the commit point. A
failure before it leaves an orphaned `data/` or `metadata/` object that no
listing reaches. Orphans are invisible and cost only space. LDS has no garbage
collector for these objects yet.

Append streams also use these root-relative keys:

| Key | Contents | Boundary |
|---|---|---|
| `events/stream/{name}.{version}` | start event: content type and user metadata | persistent store fact |
| `staging/{tail}/{end:020}` | nonempty segment ending at exclusive byte offset `end` | scratch space |
| `staging/{tail}.head` | JSON name, version and durable-length hint | scratch space |

`events/` holds facts about versions, keyed by `{name}.{version}`, with one
event type per prefix; `stream` is the first. Events are written once and never
hidden or deleted by publication or logical deletion. Physical removal belongs
only to the deleter: hard delete removes a version's start event, and explicit
abandonment removes an unpublished stream's start event.

**Why a separate start fact.** Creation remains true after commit, so its event
can stay forever. A start marker in `objects/` would have to be removed at
commit or stay behind saying something false. Keeping facts in `events/` also
keeps unpublished streams out of ordinary listings.

`staging/` is scratch space outside the store. LDS never deletes from it;
operators and the separate deleter reclaim it. The head is replaceable, unlike
the persistent start event.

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

**Names cannot contain `.LDS` or `.LABEL`.** The `.LDS` before the timestamp is
the separator between name and version in index keys, so `object_key` can split any key
unambiguously. The rule also gives the adjacency property that section 5 relies
on: every key belonging to an item starts with `{name}.LDS`, and no other item's
keys can fall between them. Names are otherwise free, including `/` hierarchy and
dots. Unsafe path segments (`.`, `..`, empty) and NUL are rejected so that names
map safely onto local paths. Reserving `.LABEL` similarly keeps every label key
of a prefix adjacent: an item named `a.LABEL` could otherwise sort among the
labels of `a/`.

Names are limited to **187 UTF-8 bytes per `/`-separated segment** and
**512 UTF-8 bytes in total**. Every backend must accept the same names so that a
store can move between them. The segment limit reserves 68 bytes for the
separator, 59-character version and deletion-marker suffix within a filesystem's
255-byte component limit.
The total limit leaves 436 bytes for the root prefix within S3's 1024-byte key
limit, after `objects/` and the 68-byte suffix. Label suffixes fit within the same
limits.

### Prefix labels

A label describes exactly one non-root, store-relative `/`-terminated prefix;
items and versions cannot be labeled, and labels are not inherited. For example,
`objects/sensors/temperature.LABEL.approved` labels `sensors/temperature/`.
Labels contain 1–40 characters from `a-z`, `0-9`, `-` and `_`. The prefix without
its final slash must be a valid item name; label APIs do not accept LDS URIs.
`object_key` alone formats and parses these keys. Listings skip malformed label
keys and keys containing `.LDS` rather than treating them as labels; ordinary
version listings continue to ignore label keys.

Each label has one replaceable key. A listed size of zero means present; any
nonzero size means removed, and LDS writes `DELETED` when removing it. Unlike
index keys and version deletion markers, adding and removing a label overwrites
the same key. Both flat and delimited storage listings carry sizes, so label
state needs no extra request. The layer merge keeps the highest layer's state
for each full label key, including removals; only after merging are removed
labels discarded. Logical deletion, including `batch_delete`, leaves labels alone,
as do `purge_staging` and `abandon_stream`. Hard deletion covers both present
and removed label keys whose labeled prefix, including its trailing `/`, starts
with the target. A `/`-terminated target includes its own labels and those of
all labeled prefixes below it; a partial target such as `sensors/temp` also
covers `sensors/temperature/`, while `sensors/temperature.` does not. An empty
target covers every label. Labels are removed last, only after a complete
version run without live skips, failed marker writes or failed keys. Otherwise
all labels stay because they still describe remaining contents.

`set_prefix_labels` validates the complete request before I/O and rejects labels
in both add and remove. An empty request does no I/O. When adding, it checks that
the resulting merged set has at most 16 labels before writing anything. This is
a check, not a lock: concurrent callers can exceed it, and readers return all
present labels. All addition writes finish before removals begin; an addition
failure prevents removals. Even an unchanged state is written to the top layer
to record the caller's choice. Removal-only requests do not enforce the limit.

Hierarchical listings attach sorted labels to each directory as
`PrefixEntry::Directory { name, labels }`, using an empty vector when unlabeled.
Label keys sort before their directory because `.` sorts before `/`, but an
item such as `p.json` may intervene between the labels of `p/` and `p/` itself.
Waiting labels therefore live on a stack: keep them while the next key starts
with `p.` or is the directory `p/`, and otherwise drop them. Waiting prefixes
are nested (`p`, `p.json`, and so on), bounding stack depth by name length;
listing entries are never held waiting for labels. A label with no directory
in the merged delimited listing yields no directory entry.

Storage reports a directory whenever any key lies beneath it. Labeling `a/b/`
therefore makes `a/` appear even without items, and it remains after the label
is removed. Likewise, a directory whose contents are all logically deleted stays
visible, labeled or not, because its index keys and deletion markers remain.
These directories are not filtered out: finding whether one has a live item
would take extra requests per directory. Flat label listings also keep a labeled
prefix whose contents are all logically deleted, until its labels are removed.

Flat `list_with_labels` and `list_with_labels_and_metadata` yield the same leaves
in the same order as ordinary listings, plus a directory for each prefix with
present labels, at its label-key position before its contents. Empty and nested
labeled prefixes are included, while unlabeled prefixes are not. These listings
hold only one prefix's labels at a time. Metadata fetches stay ordered and
bounded, and both flat variants retain each leaf's serving layer index.
`get_prefix_labels` lists only the exact prefix's label keys across all layers
and returns present labels in byte order.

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
reads deterministic with no coordination. Version order trusts writers' clocks,
which are assumed synchronized (NTP). Versions written more than a few
milliseconds apart order correctly, including across machines. Clock skew is an
accepted limitation: a writer whose clock runs ahead can win over a later write.

Without a cached clock reading, opening a nonempty store consults only its write
layer. Local storage supplies no measurement, performs no probe I/O and leaves
the cache empty. The first measurement is cached process-wide. Each subsequent
nonempty store applies its own policy to it without probing, even a local-only
store: cached skew can therefore fail local construction under `error`.
For local times `t0` before the probe and `t1` after it, and a service
reading in `[s, s + r)`, skew is certain only when `t0 > s + r + 1 s`
(ahead) or `t1 < s - 1 s` (behind). This accounts for round-trip time and
limited answer resolution (1 s for S3), avoiding false alarms. The policies are
`off` (bypass both probing and the cache), `warn` (default, warn once on skew),
and `error` (fail construction on skew or an unmeasurable clock). Probes time out
after 2 s; failed probes are not cached, so later construction retries, and
`warn` logs them only at debug level. The check detects gross
skew; it never corrects timestamps.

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

## 5.1. Append streams

**Lifecycle.** `create_stream` allocates a version on the write layer, writes
its start event and a zero-length head, and returns a `StreamWriter` and an
in-program `StreamReader`. `append` buffers raw bytes without I/O or an automatic
size threshold. `sync` writes one segment, then updates the head and notifies
the reader. `commit` consumes the writer, flushes pending bytes, streams the
segments into `compose` at `data/{tail}`, then writes metadata, then the
zero-byte index key. The result is an ordinary version readable by `get`.
Dropping the writer does not commit it; there is no reopen/resume API.

**Sync rules.** There is one writer per stream. Failure and cancellation both
preserve the pending segment's bytes and end-offset key. Dropping an in-flight
sync future leaves the writer holding the attempt, which the next sync resumes.
After an I/O error, the next sync starts a fresh attempt, rewriting the same
segment before updating the head, even if only the head write failed. Retrying
uses the same key, without loss or duplication of bytes. Later appends wait for
a subsequent sync. An empty sync writes nothing, and segments are never empty.
Writer memory is bounded by bytes buffered since sync plus one pending segment;
callers choose when to sync.

**Why end-offset keys.** Each segment key contains its exclusive end offset,
zero-padded to 20 decimal digits, so numeric and byte order agree. A LIST with
`start_after` equal to the requested offset's segment key finds the first
segment whose end exceeds that offset. Its listed byte size gives its start.
One seeking LIST therefore finds the containing segment without scanning any
predecessors. Range reads check contiguity across the requested span.

**The head is a hint, not authority.** Before commit, `durable_length` first
requires the start event: hard deletion removes it but leaves staging, so a
missing start event is `ItemNotFound`. It then reads the head and verifies a nonzero hint with a segment LIST whose `start_after` is the key for
hint minus one. If the hinted segment exists, it anchors a contiguous suffix;
its predecessors are not scanned. If absent, the reader lists from the start.
A zero hint also lists from the start. The head can lag or run ahead of the
segments; only listed segments establish length. A missing head with an existing
start event, or a gap in the checked span, produces `StagingMissing`.
If the staged length is shorter than the head hint or staging is missing,
`durable_length` rechecks the exact-version index once. Publication switches
to the metadata size; otherwise the original length or error is retained.
The hint never becomes an authoritative length.

**Following.** `follow_stream(uri, from)` returns an independently owned
`StreamFollower`. Its `next` yields `FollowEvent::Bytes`, `Pending`,
`Committed(SystemMetadata)` after all bytes are read, or `Deleted`.
Terminal events repeat. Callers decide when to poll again; there are no background
timers. Once publication is observed, the follower preserves its offset and
reads the composed data in chunks of at most 8 MiB, no longer needing staging.
The writing program's `StreamReader` instead learns durable length and commit
from a watch channel, without index reads while staging is readable. If a
staged read fails before the writer announces a commit (cleanup can follow a
visible index before the notification, or a cancelled commit never sends it),
one exact-version index LIST detects publication or deletion. `changed` wakes local consumers
(notifications can coalesce). After a dropped writer it drains synced bytes,
then returns `Pending`; `changed` returns immediately once the writer is gone.

**Layers.** A stream lives on one root. Its URI is absolute and versioned;
stream reads resolve the longest matching configured root, not a merge across
layers. `durable_length`, `read_range`, `stream_status` and `follow_stream`
require that URI. `read_range` yields raw chunks in `[start, end)`, clipped to
available durable bytes; it does not poll. Empty ranges validate the URI but
perform no I/O. If a staged range ends or reports `StagingMissing` before its
requested end, it rechecks the exact-version index once. On publication it
resumes from the next unread byte in the composed data, clipped to metadata
size, without replaying bytes or polling; otherwise it preserves staged EOF
or the original error. Both conditional rechecks propagate logical deletion.

**Discovery and classification.** `list_uncommitted_streams` merges start events
across layers and merge-joins them against the ordinary index, including deleted
versions, to exclude published versions. It includes active writers. Length is
unavailable when the length check detects missing or malformed staging: only
`StagingMissing`, `ItemNotFound` and `Serialization` errors from `staged_length`
map to an absent length; other errors propagate. A numeric length does not
guarantee that all earlier segments are readable: finding the hinted segment
skips its predecessors. For example, a hint of 10 and an intact segment `[5,10)`
can yield length 10 even when `[0,5)` is missing. `stream_status` reports
`Uncommitted`, `Committed` or `Deleted` on the URI's own layer.
`staged_streams(layer)` classifies one tail at a time using its head identity,
start event and index on that layer. Every discovered tail gets an exact head
GET, including tails seen only as segment directories; only an absent head
permits classification without an identity. `staging_keys(layer, tail)` GETs
the exact head and then streams the slash-terminated segment directory, never
listing sibling tails.

| Staging identity and facts | Classification |
|---|---|
| Head and start event, no index or deletion marker | Uncommitted |
| Head and start event, index or deletion marker present | Committed (including deleted versions) |
| No head, or no start event | Orphaned |

**Cleanup.** After publication, commit best-effort tags all segments and the
head as disposable; tagging failures cannot fail commit. S3 lifecycle rules can
remove tagged objects. `purge_staging` in the deleter covers what tags miss,
removing committed and orphaned staging, never publication keys or start events.
Uncommitted staging is kept, even if its writer is dead. To purge that staging,
explicitly use `abandon_stream`: it removes the start event first, then staging,
so interruption leaves orphans a later purge can remove. Both operations require
a single-layer store, support dry runs, and keep bounded cleanup batches and
failure samples. Neither coordinates with writers.

## 6. Storage backends

The store reaches storage only through the `Storage` trait (`liminal-ds-storage`),
which has these operations (keys are root-relative):
- `service_time`: the service's absolute clock reading and resolution, or `None`
  when the backend uses the local clock;
- `put`: write, replacing any existing value;
- `get`: read, with `NotFound` for a missing key;
- `get_range`: exactly the requested half-open range; an end beyond the object
  is an error, not a short read; empty ranges do no I/O;
- `compose`: atomically and durably concatenate streamed sources in supplied
  order, without collecting them; a missing source is `NotFound`, and no sources
  writes an empty object;
- `tag_disposable`: mark an existing object safe for operator cleanup; backends
  without tags may make it a no-op;
- `list`: every key and byte size under a prefix, in byte order, optionally
  strictly after an exclusive `start_after` key;
- `list_delimited`: keys with byte sizes and `/`-terminated common prefixes, in byte order.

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
  - `compose` uses multipart copy for aligned source ranges, buffering small
    pieces into 5 MiB upload parts; totals below 5 MiB use PUT. It retains at
    most 10,000 part descriptors, not a source listing. On error, it makes a
    best-effort abort if it has an upload ID. Abort failure is logged, and the
    original error is returned. An operator `AbortIncompleteMultipartUpload`
    lifecycle rule covers incomplete uploads left by failed aborts, cancellation
    or crashes.
  - `tag_disposable` replaces the tag set with `lds-staging=committed`.
- **Local (`liminal-ds-local-backend`):**
  - It maps keys to files under a `file:///abs/path` root, always built.
  - Each write goes to a temporary file, is synced, renamed into place, and its
    directories are synced, so an index key that exists after a crash is
    complete.
  - Each key lives at its own relative path, with no derived state beside it,
    so a local store can be copied to cloud storage with a plain sync that
    excludes `.tmp/`.
  - `compose` copies source files one at a time into the same atomic,
    synced temporary-file path as `put`, with bounded memory.
  - `tag_disposable` is a successful no-op; use the deleter to reclaim staging.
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
  before start events are removed. Only versions whose index removal succeeded
  proceed. The marker, metadata and data are removed only after successful
  start-event removal, so a partial deletion cannot advertise staged bytes as
  uncommitted or leave an index pointing at removed data. Local empty-directory
  pruning stays within the layout roots.
- **Labels go last:** after every version outcome, the deleter streams the
  store's physical label keys, present or removed, whose labeled `/`-terminated
  prefix starts with the target. The store owns this selection and the label
  key format; the deleter never parses or constructs label keys. It removes
  them in batches of at most 1,000 only if the version run had no live skips,
  failed marker writes or failed keys. An incomplete version run preserves all
  labels because they still describe remaining contents. Dry runs always reach
  label planning and write nothing. Logical deletion and staging cleanup do
  not touch labels.
- **Outcomes stream too:** validation errors are returned up front; per-version
  outcomes report removal and failed keys, plans, live skips or marker failures.
  A terminal listing or request error ends the stream. Memory stays bounded by
  one batch plus listing state. Dry runs skip marker writes and stream plans,
  including the marker that would be written for each live version. Each label
  key then gets its own planned, removed or failed outcome.
- **The backends do the removal:** each backend crate has free functions for it,
  behind a `hard-delete` feature that only the deleter turns on. Builds of
  `liminal-ds` alone, including the Python wheel, contain no physical-deletion
  code. CI's `make feature-check` enforces this.

`purge_staging` and `abandon_stream` also live in `liminal-ds-deleter`, not
in `Storage` or the core library (see section 5.1).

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
| `stream(name, version, range)` | `get_metadata` cost, then one ranged data GET per chunk of at most 8 MiB; empty clipped ranges make no data requests |
| `durable_length`, before commit | index LIST → start-event GET → head GET → segment LIST from hint minus one; a missing hinted segment adds a restart LIST from the beginning. A lagging hint scans the suffix. A length below the hint or `StagingMissing` adds one index recheck, then a metadata GET if published. |
| `durable_length`, after commit | index LIST → metadata GET |
| `read_range`, before commit | index LIST → start-event GET → seeking segment LIST; one ranged GET per overlapping segment. No head GET or scan of preceding segments. Unfinished staged EOF or `StagingMissing` adds one index recheck; publication adds metadata GET and one ranged data GET per chunk of at most 8 MiB, only for unread overlapping bytes. |
| `read_range`, after commit | index LIST → metadata GET → one ranged data GET per chunk of at most 8 MiB if the range overlaps the payload |
| Follower poll, before observing commit | once-only start-event GET; then staging LIST → ranged GET if bytes exist, otherwise exact-version index LIST. Publication adds metadata GET and, if needed, a ranged data GET. |
| Follower poll, after caching committed metadata | deletion-marker GET, then at most one ranged data GET; cached terminal events do no I/O |
| `list`, `get_history` | one paginated LIST per layer, merged as it streams. With metadata: one GET per entry, run concurrently. |

`stream` resolves and pins a live committed version before returning metadata,
its serving layer and a lazy stream of stored bytes. It does not decode or
decompress any content type. Its optional half-open range is clipped to metadata
size; no range means the whole payload. Each chunk is requested only when polled,
without rechecking liveness. The same private committed-read helper serves
`stream` and `read_range`; one crate-private 8 MiB chunk-size constant also
bounds committed follower reads. Uncommitted append streams have no index key
and cannot be read with `stream`.

The batch reads run single-item reads concurrently, 64 at a time by default.

Ordinary reads confirm the version is live by listing it before returning the
payload. `durable_length` and nonempty `read_range` paths also check the exact-version
index first. Stream followers may yield staged bytes before checking publication
or deletion, checking the index when staging is exhausted or missing. Once they
cache committed metadata they probe the deletion marker before reading data;
in-program readers rely on writer notifications instead. LISTs above may
paginate; empty `read_range` requests do no I/O.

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
- **Writer liveness.** A follower cannot tell a slow writer from a dead one.
  `Pending` is not EOF, and uncommitted discovery includes active writers.
  Abandoning a stream relies on the caller knowing its writer is gone; there
  is no lease or fencing to make abandonment safe against an active writer.
- **Clock skew.** LDS trusts writers' clocks and offers no ordering across
  machines beyond synchronized clocks. It detects gross skew; it doesn't correct
  it.
- **Space reclamation.** Logical deletion frees nothing. Hard deletion is an
  explicit tool. Staging has separate cleanup, but orphaned `data/` and
  `metadata/` from failed writes are not collected.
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
