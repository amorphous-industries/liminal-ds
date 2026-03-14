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
import asyncio
import time
import uuid

import liminalds

# %%
# --- Configuration -----------------------------------------------------------
N_ITEMS = 50
TEST_ROOT = f"s3://test-liminal-ds/batch-benchmark-{uuid.uuid4()}"

# %%
store = await liminalds.LiminalDS.create([TEST_ROOT])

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
print(f"  Sequential:  {sequential_elapsed:.3f}s  ({sequential_elapsed/N_ITEMS*1000:.1f} ms/item)")
print(f"  Batch:       {batch_elapsed:.3f}s  ({batch_elapsed/N_ITEMS*1000:.1f} ms/item)")
print(f"  Speedup:     {speedup:.1f}x")
print("=" * 50)
