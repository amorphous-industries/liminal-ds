# ---
# jupyter:
#   jupytext:
#     text_representation:
#       extension: .py
#       format_name: percent
#       format_version: '1.3'
#   kernelspec:
#     display_name: Python 3
#     language: python
#     name: python3
# ---

# %% [markdown]
# # Batch API Benchmark
#
# **Install:** `pip install liminal-ds[arrow]` (the `[arrow]` extra pulls in pyarrow)
#
# This notebook benchmarks the `batch_get_metadata` API against sequential
# single-item calls, showing how concurrency reduces wall-clock time for
# multi-item reads.
#
# ## Section 1 — Metadata-Only Benchmark
#
# `batch_get_metadata` makes exactly **1 S3 GET per item** (reads the
# `objects/` index key), vs 2 S3 GETs for a full `get()` call.  This makes
# it ideal for scanning large sets of items when only metadata is needed (e.g.
# building a catalog, checking freshness, resolving lineage).
#
# **Benchmark setup:**
# - Write N=50 binary items to a fresh S3 prefix
# - Time sequential `get_metadata` (one call per item, no concurrency)
# - Time `batch_get_metadata` (all items, default concurrency)
# - Report wall-clock speedup

# %%
import json
import logging
import logging.handlers
import queue
import time
import uuid

import liminal_ds

# %% [markdown]
# ### Enable Rust telemetry
#
# LiminalDS emits structured log events from Rust via `pyo3-log`.
# Setting the `liminal_ds` logger to `INFO` shows operation durations
# (`total_ms`). Set to `DEBUG` for per-step breakdowns (individual S3
# calls, codec timing).
#
# We use a `QueueHandler` so that Rust worker threads only enqueue log
# records (no I/O), and a single `QueueListener` thread writes them out.
# This avoids ZMQ socket exhaustion in Jupyter when many concurrent Rust
# tasks emit logs simultaneously.

# %%
_log_queue = queue.SimpleQueue()
_handler = logging.StreamHandler()
_handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
_listener = logging.handlers.QueueListener(_log_queue, _handler, respect_handler_level=True)
_listener.start()

logging.getLogger().addHandler(logging.handlers.QueueHandler(_log_queue))
logging.getLogger().setLevel(logging.WARNING)
logging.getLogger("liminal_ds").setLevel(logging.INFO)

# %%
# --- Configuration -----------------------------------------------------------
N_ITEMS = 50
TEST_ROOT = f"s3://test-liminal-ds/batch-benchmark-{uuid.uuid4()}"

# %%
store = await liminal_ds.LiminalDS.create([TEST_ROOT])

# %% [markdown]
# ### Write N items

# %%
print(f"Writing {N_ITEMS} items to {TEST_ROOT} ...")
metas = []
for i in range(N_ITEMS):
    m = await store.put(
        f"bench/item{i:03d}",
        f"payload-{i}".encode(),
        "binary",
        user_metadata={"index": i},
    )
    metas.append(m)

uris = [m["uri"] for m in metas]
print(f"Done. Example URI: {uris[0]}")

# %% [markdown]
# ### Sequential baseline: N individual `get_metadata` calls

# %%
t0 = time.perf_counter()
sequential_results = []
for uri in uris:
    result = await store.get_metadata(uri)
    sequential_results.append(result)
sequential_elapsed = time.perf_counter() - t0

print(f"Sequential ({N_ITEMS} calls): {sequential_elapsed:.3f}s")

# %% [markdown]
# ### Batch: single `batch_get_metadata` call

# %%
t0 = time.perf_counter()
batch_results = await store.batch_get_metadata(uris)
batch_elapsed = time.perf_counter() - t0

print(f"Batch ({N_ITEMS} items):       {batch_elapsed:.3f}s")

# %% [markdown]
# ### Speedup

# %%
speedup = sequential_elapsed / batch_elapsed
print(f"Speedup: {speedup:.1f}x")

# %% [markdown]
# ### Verify correctness
#
# Every batch result should be a dict matching the sequentially-fetched metadata.

# %%
errors = [r for r in batch_results if isinstance(r, Exception)]
assert errors == [], f"Expected no errors, got: {errors}"

for i, (seq, batch) in enumerate(zip(sequential_results, batch_results)):
    assert seq["version"] == batch["version"], (
        f"Version mismatch at position {i}: {seq['version']} != {batch['version']}"
    )
    assert seq["name"] == batch["name"], (
        f"Name mismatch at position {i}: {seq['name']} != {batch['name']}"
    )

print(f"All {N_ITEMS} results match. Metadata fields verified.")

# %% [markdown]
# ### Summary

# %%
print()
print("=" * 50)
print(f"  Items:       {N_ITEMS}")
print(
    f"  Sequential:  {sequential_elapsed:.3f}s  ({sequential_elapsed / N_ITEMS * 1000:.1f} ms/item)"
)
print(f"  Batch:       {batch_elapsed:.3f}s  ({batch_elapsed / N_ITEMS * 1000:.1f} ms/item)")
print(f"  Speedup:     {speedup:.1f}x")
print("=" * 50)

# %% [markdown]
# ## Section 2a — Raw Fetch Benchmark
#
# `batch_get_raw` returns `(bytes, metadata_dict)` pairs with all S3 fetches
# running concurrently inside Rust/tokio.  The number of S3 calls per item
# depends on whether the URI is version-pinned:
#
# - **Version-pinned URI**: 2 S3 GETs (objects index key + data blob)
# - **Latest-version URI**: 1+ `ListObjectsV2` requests (to resolve the latest
#   version) plus 2 S3 GETs — same as a single `get()` call
#
# The benchmark below uses version-pinned URIs (from the `metas` written in
# Section 1), so each item costs exactly 2 GETs.
#
# **Benchmark setup:**
# - Reuse the N=50 binary items written in Section 1
# - Time sequential `get` (one call per item, no concurrency)
# - Time `batch_get_raw` (all items, default concurrency)
# - Report wall-clock speedup and verify data correctness

# %% [markdown]
# ### Sequential baseline: N individual `get` calls

# %%
t0 = time.perf_counter()
sequential_raw_results = []
for m in metas:
    result = await store.get(m["name"], m["version"])
    sequential_raw_results.append(result)
sequential_raw_elapsed = time.perf_counter() - t0

print(f"Sequential get ({N_ITEMS} calls): {sequential_raw_elapsed:.3f}s")

# %% [markdown]
# ### Batch: single `batch_get_raw` call

# %%
t0 = time.perf_counter()
batch_raw_results = await store.batch_get_raw(uris)
batch_raw_elapsed = time.perf_counter() - t0

print(f"Batch get_raw ({N_ITEMS} items):  {batch_raw_elapsed:.3f}s")

# %% [markdown]
# ### Speedup

# %%
raw_speedup = sequential_raw_elapsed / batch_raw_elapsed
print(f"Speedup: {raw_speedup:.1f}x")

# %% [markdown]
# ### Verify correctness
#
# Every batch result should be a `(bytes, dict)` tuple matching the
# sequentially-fetched data.

# %%
raw_errors = [r for r in batch_raw_results if isinstance(r, Exception)]
assert raw_errors == [], f"Expected no errors, got: {raw_errors}"

for i, ((seq_data, seq_meta), batch_r) in enumerate(zip(sequential_raw_results, batch_raw_results)):
    batch_data, batch_meta = batch_r
    assert seq_data == batch_data, f"Data mismatch at position {i}"
    assert seq_meta["version"] == batch_meta["version"], (
        f"Version mismatch at position {i}: {seq_meta['version']} != {batch_meta['version']}"
    )

print(f"All {N_ITEMS} results match. Data and metadata fields verified.")

# %% [markdown]
# ### Summary

# %%
print()
print("=" * 50)
print(f"  Items:       {N_ITEMS}")
print(
    f"  Sequential:  {sequential_raw_elapsed:.3f}s  ({sequential_raw_elapsed / N_ITEMS * 1000:.1f} ms/item)"
)
print(
    f"  Batch:       {batch_raw_elapsed:.3f}s  ({batch_raw_elapsed / N_ITEMS * 1000:.1f} ms/item)"
)
print(f"  Speedup:     {raw_speedup:.1f}x")
print("=" * 50)

# %% [markdown]
# ## Section 2b — Arrow Fetch Benchmark
#
# `batch_get_feather` fetches Arrow/Feather items concurrently and deserializes
# each one inside Rust before returning a `pyarrow.RecordBatch`.  Like
# `batch_get_raw`, S3 costs depend on whether URIs are version-pinned:
#
# - **Version-pinned URI**: 2 S3 GETs (objects index key + data blob)
# - **Latest-version URI**: 1+ `ListObjectsV2` + 2 S3 GETs
#
# Deserialization (Feather → Arrow) happens concurrently in Rust/tokio before
# the GIL is re-acquired, so it adds negligible overhead beyond the raw fetch.
#
# **Benchmark setup:**
# - Write N=50 Arrow items to a fresh S3 prefix
# - Time sequential `get_feather` (one call per item)
# - Time `batch_get_feather` (all items, default concurrency)
# - Report wall-clock speedup and verify row counts

# %%
import pyarrow as pa

# %%
# --- Write N Arrow items -----------------------------------------------------
print(f"Writing {N_ITEMS} Arrow items ...")
arrow_metas = []
for i in range(N_ITEMS):
    batch = pa.record_batch({"idx": [i], "value": [float(i) * 1.5]})
    m = await store.put_feather(f"arrow/item{i:03d}", batch)
    arrow_metas.append(m)

arrow_uris = [m["uri"] for m in arrow_metas]
print(f"Done. Example URI: {arrow_uris[0]}")

# %% [markdown]
# ### Sequential baseline: N individual `get_feather` calls

# %%
t0 = time.perf_counter()
sequential_arrow_results = []
for m in arrow_metas:
    result = await store.get_feather(m["name"], m["version"])
    sequential_arrow_results.append(result)
sequential_arrow_elapsed = time.perf_counter() - t0

print(f"Sequential get_feather ({N_ITEMS} calls): {sequential_arrow_elapsed:.3f}s")

# %% [markdown]
# ### Batch: single `batch_get_feather` call

# %%
t0 = time.perf_counter()
batch_arrow_results = await store.batch_get_feather(arrow_uris)
batch_arrow_elapsed = time.perf_counter() - t0

print(f"Batch get_feather ({N_ITEMS} items):      {batch_arrow_elapsed:.3f}s")

# %% [markdown]
# ### Speedup

# %%
arrow_speedup = sequential_arrow_elapsed / batch_arrow_elapsed
print(f"Speedup: {arrow_speedup:.1f}x")

# %% [markdown]
# ### Verify correctness

# %%
arrow_errors = [r for r in batch_arrow_results if isinstance(r, Exception)]
assert arrow_errors == [], f"Expected no errors, got: {arrow_errors}"

for i, ((seq_batch, seq_meta), batch_r) in enumerate(
    zip(sequential_arrow_results, batch_arrow_results)
):
    batch_rb, batch_meta = batch_r
    assert seq_batch.equals(batch_rb), f"Data mismatch at position {i}"
    assert seq_meta["version"] == batch_meta["version"], f"Version mismatch at position {i}"

print(f"All {N_ITEMS} results match. Row counts and versions verified.")

# %% [markdown]
# ### Summary

# %%
print()
print("=" * 50)
print(f"  Items:       {N_ITEMS}")
print(
    f"  Sequential:  {sequential_arrow_elapsed:.3f}s  ({sequential_arrow_elapsed / N_ITEMS * 1000:.1f} ms/item)"
)
print(
    f"  Batch:       {batch_arrow_elapsed:.3f}s  ({batch_arrow_elapsed / N_ITEMS * 1000:.1f} ms/item)"
)
print(f"  Speedup:     {arrow_speedup:.1f}x")
print("=" * 50)

# %% [markdown]
# ## Section 2c — JSON Fetch Benchmark
#
# `batch_get_json` fetches items concurrently via `batch_get_raw` and
# deserializes each one from JSON on the Rust side (outside the GIL),
# then converts the parsed values directly into Python objects.
# Like `batch_get_raw`, S3 costs depend on whether URIs are version-pinned:
#
# - **Version-pinned URI**: 2 S3 GETs (objects index key + data blob)
# - **Latest-version URI**: 1+ `ListObjectsV2` + 2 S3 GETs
#
# **Benchmark setup:**
# - Write N=50 JSON items to a fresh S3 prefix
# - Time sequential `get` (auto-deserialized, one call per item)
# - Time `batch_get_json` (all items, default concurrency)
# - Report wall-clock speedup and verify correctness

# %%
# --- Write N JSON items -----------------------------------------------------
print(f"Writing {N_ITEMS} JSON items ...")
json_metas = []
for i in range(N_ITEMS):
    m = await store.put_json(f"json/item{i:03d}", {"idx": i, "value": float(i) * 1.5})
    json_metas.append(m)

json_uris = [m["uri"] for m in json_metas]
print(f"Done. Example URI: {json_uris[0]}")

# %% [markdown]
# ### Sequential baseline: N individual `get` calls (auto-deserialized)

# %%
t0 = time.perf_counter()
sequential_json_results = []
for m in json_metas:
    data, meta = await store.get(m["name"], m["version"])
    sequential_json_results.append((data, meta))
sequential_json_elapsed = time.perf_counter() - t0

print(f"Sequential get ({N_ITEMS} calls): {sequential_json_elapsed:.3f}s")

# %% [markdown]
# ### Batch: single `batch_get_json` call

# %%
t0 = time.perf_counter()
batch_json_results = await store.batch_get_json(json_uris)
batch_json_elapsed = time.perf_counter() - t0

print(f"Batch get_json ({N_ITEMS} items):        {batch_json_elapsed:.3f}s")

# %% [markdown]
# ### Speedup

# %%
json_speedup = sequential_json_elapsed / batch_json_elapsed
print(f"Speedup: {json_speedup:.1f}x")

# %% [markdown]
# ### Verify correctness

# %%
json_errors = [r for r in batch_json_results if isinstance(r, Exception)]
assert json_errors == [], f"Expected no errors, got: {json_errors}"

for i, ((seq_obj, seq_meta), batch_r) in enumerate(
    zip(sequential_json_results, batch_json_results)
):
    batch_obj, batch_meta = batch_r
    assert seq_obj == batch_obj, f"Data mismatch at position {i}"
    assert seq_meta["version"] == batch_meta["version"], f"Version mismatch at position {i}"

print(f"All {N_ITEMS} results match. JSON objects and versions verified.")

# %% [markdown]
# ### Summary

# %%
print()
print("=" * 50)
print(f"  Items:       {N_ITEMS}")
print(
    f"  Sequential:  {sequential_json_elapsed:.3f}s  ({sequential_json_elapsed / N_ITEMS * 1000:.1f} ms/item)"
)
print(
    f"  Batch:       {batch_json_elapsed:.3f}s  ({batch_json_elapsed / N_ITEMS * 1000:.1f} ms/item)"
)
print(f"  Speedup:     {json_speedup:.1f}x")
print("=" * 50)

# %% [markdown]
# ## Section 3 — Mixed-Type Batch Demo
#
# `batch_get` fetches items concurrently and deserializes each one
# based on its stored `content_type`:
#
# | `content_type` | Python type |
# |---|---|
# | `json` | `dict`, `list`, etc. |
# | `feather` | `pyarrow.RecordBatch` |
# | `binary` | `bytes` |
#
# This is useful when a batch spans multiple content types (e.g. fetching
# all items from a lineage graph where nodes may be Arrow tables, JSON
# configs, or binary blobs).
#
# **Demo setup:**
# - Reuse the JSON items from Section 2c and Arrow items from Section 2b
# - Interleave their URIs into a single mixed-type batch
# - Verify each result has the correct Python type

# %%
# Build a mixed-type URI list: alternate JSON and Arrow URIs.
# Both lists have N_ITEMS elements (written in Sections 2b and 2c).
assert len(json_uris) == len(arrow_uris) == N_ITEMS, (
    f"expected {N_ITEMS} URIs each, got json={len(json_uris)} arrow={len(arrow_uris)}"
)
mixed_uris = []
mixed_expected_types = []
for j_uri, a_uri in zip(json_uris, arrow_uris):
    mixed_uris.append(j_uri)
    mixed_expected_types.append(dict)
    mixed_uris.append(a_uri)
    mixed_expected_types.append(pa.RecordBatch)

n_json = sum(1 for t in mixed_expected_types if t is dict)
n_arrow = sum(1 for t in mixed_expected_types if t is pa.RecordBatch)
print(f"Mixed batch: {len(mixed_uris)} items ({n_json} JSON + {n_arrow} Arrow)")

# %% [markdown]
# ### Fetch with `batch_get`

# %%
t0 = time.perf_counter()
mixed_results = await store.batch_get(mixed_uris)
mixed_elapsed = time.perf_counter() - t0

print(f"batch_get ({len(mixed_uris)} items): {mixed_elapsed:.3f}s")

# %% [markdown]
# ### Verify types and correctness

# %%
mixed_errors = [r for r in mixed_results if isinstance(r, Exception)]
assert mixed_errors == [], f"Expected no errors, got: {mixed_errors}"

for i, (result, expected_type) in enumerate(zip(mixed_results, mixed_expected_types)):
    obj, meta = result
    assert isinstance(obj, expected_type), (
        f"Position {i}: expected {expected_type.__name__}, got {type(obj).__name__}"
    )

json_count = sum(1 for _, t in zip(mixed_results, mixed_expected_types) if t is dict)
arrow_count = sum(1 for _, t in zip(mixed_results, mixed_expected_types) if t is pa.RecordBatch)
print(f"All {len(mixed_results)} results verified: {json_count} JSON + {arrow_count} Arrow")
print(f"Wall-clock: {mixed_elapsed:.3f}s ({mixed_elapsed / len(mixed_uris) * 1000:.1f} ms/item)")

# %% [markdown]
# ## Section 4 — JSON Compression
#
# `put_json` supports optional `compression` (`"lz4"`, `"zstd"`, or `"none"`).
# Compression is applied transparently before upload and reversed on read —
# no extra arguments needed on `get_json` or `get`.
#
# This is useful for large text corpora or verbose JSON payloads where S3
# storage cost matters. LZ4 adds negligible CPU overhead; Zstd compresses
# harder at slightly more cost.

# %%
# --- Build a repetitive JSON payload (~100 KB of text) -----------------------
# Note: this payload is intentionally repetitive to show compression in action.
# Real-world JSON (mixed keys, unique values, UUIDs) will see more modest ratios.
corpus = {
    "title": "Compression Demo",
    "paragraphs": [
        f"Paragraph {i}: " + "The quick brown fox jumps over the lazy dog. " * 50 for i in range(40)
    ],
}
raw_size = len(json.dumps(corpus).encode())
print(f"Uncompressed JSON size: {raw_size:,} bytes ({raw_size / 1024:.1f} KB)")

# %% [markdown]
# ### Write the same payload with each compression option

# %%
meta_none = await store.put_json("compress/none", corpus)
meta_lz4 = await store.put_json("compress/lz4", corpus, compression="lz4")
meta_zstd = await store.put_json("compress/zstd", corpus, compression="zstd")

print(f"  none: {meta_none['size']:>8,} bytes")
print(
    f"  lz4:  {meta_lz4['size']:>8,} bytes  ({meta_lz4['size'] / meta_none['size']:.1%} of original)"
)
print(
    f"  zstd: {meta_zstd['size']:>8,} bytes  ({meta_zstd['size'] / meta_none['size']:.1%} of original)"
)

# %% [markdown]
# ### Read back — decompression is automatic
#
# `get_json` and `get` detect the compression codec from stored metadata.
# No compression argument is needed on the read side.

# %%
data_none, _ = await store.get_json("compress/none")
data_lz4, _ = await store.get_json("compress/lz4")
data_zstd, _ = await store.get_json("compress/zstd")

assert data_none == data_lz4 == data_zstd == corpus
print("All three round-trips match the original payload.")

# %% [markdown]
# ### Generic `put()` also supports JSON compression

# %%
meta_generic = await store.put(
    "compress/generic-lz4",
    corpus,
    content_type="json",
    compression="lz4",
)
data_generic, _ = await store.get("compress/generic-lz4")
assert data_generic == corpus
print(f"Generic put/get round-trip OK. Stored size: {meta_generic['size']:,} bytes")
