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
# # Layering in LiminalDS
#
# LiminalDS stores can be backed by **multiple S3 roots** called *layers*.
# Layers are merged at read time with **last-writer-wins** semantics (based on
# LDS timestamps), while writes always go to the **last layer** in the list.
#
# This makes layers ideal for an **experiment overlay** pattern:
#
# ```
#  Store with two layers
#  ┌─────────────────────────────────────────────┐
#  │                                             │
#  │  Layer 0 (base)        Layer 1 (overlay)    │
#  │  s3://…/production/    s3://…/experiment/   │
#  │                                             │
#  │  ┌──────────────┐      ┌──────────────┐     │
#  │  │ config  (A)  │      │ config  (B)  │──┐  │
#  │  │ model   (v1) │      │              │  │  │
#  │  │ params  (p1) │      │ params  (p2) │  │  │
#  │  └──────────────┘      └──────────────┘  │  │
#  │                                          │  │
#  │  get("config") ──────────────────────────┘  │
#  │  Returns B (overlay wins — newer timestamp) │
#  │                                             │
#  │  get("model") ── falls through to base ──▶ v1 │
#  └─────────────────────────────────────────────┘
# ```
#
# **What this notebook covers:**
#
# 1. Layer basics — creating multi-layer stores
# 2. Write-layer behavior — writes always land in the last layer
# 3. Last-writer-wins resolution — overlay version wins
# 4. Deletion markers across layers
# 5. Merged `list()` view
# 6. Experiment workflow — overlay as an ephemeral experiment

# %%
import uuid

import liminalds

# %%
# --- Unique S3 prefixes for this run ------------------------------------------
run_id = uuid.uuid4()

base_root = f"s3://test-liminal-ds/layering-demo/{run_id}/production"
overlay_root = f"s3://test-liminal-ds/layering-demo/{run_id}/experiment"

# %% [markdown]
# ## 1. Setup & Layer Basics
#
# A store is created with a list of S3 roots. Each root is a *layer*.
# The `store.layers` property returns them in order.

# %%
# Single-layer store — represents the "production" view
base_store = await liminalds.LiminalDS.create([base_root])

# Two-layer store — production base + experiment overlay
layered_store = await liminalds.LiminalDS.create([base_root, overlay_root])

print(f"base_store layers:    {base_store.layers}")
print(f"layered_store layers: {layered_store.layers}")

# %%
assert len(base_store.layers) == 1
assert len(layered_store.layers) == 2
assert layered_store.layers[0] == base_root
assert layered_store.layers[1] == overlay_root
print("✓ Layer configuration verified")

# %% [markdown]
# ### Write items to the base layer
#
# We use the single-layer `base_store` to populate production data.

# %%
await base_store.put_json("model", {"name": "linear-regression", "version": 1})
await base_store.put_json("params", {"learning_rate": 0.01, "epochs": 100})
await base_store.put_json("dataset", {"rows": 10_000, "source": "warehouse"})

print("Wrote 3 items to base layer")

# %% [markdown]
# ### Read base-layer items through the layered store
#
# Even though these items were written via `base_store`, they are visible
# through `layered_store` because it includes the base layer.

# %%
model_data, model_meta = await layered_store.get_json("model")
print(f"model (via layered store): {model_data}")
assert model_data == {"name": "linear-regression", "version": 1}

params_data, _ = await layered_store.get_json("params")
print(f"params (via layered store): {params_data}")
assert params_data == {"learning_rate": 0.01, "epochs": 100}

print("✓ Base-layer items readable through the layered store")

# %% [markdown]
# ## 2. Write-Layer Behavior
#
# `put()` always writes to the **last layer** in the list. For `layered_store`,
# that's the overlay.

# %%
new_params_meta = await layered_store.put_json(
    "params", {"learning_rate": 0.001, "epochs": 200}
)

# The new version was written to the overlay root
assert new_params_meta["uri"].startswith("lds://")
print(f"New params written — URI: {new_params_meta['uri']}")

# %%
# Reading back: the overlay version wins (it's newer)
params_data, _ = await layered_store.get_json("params")
print(f"params (layered store): {params_data}")
assert params_data == {"learning_rate": 0.001, "epochs": 200}

# The base store still sees the original
base_params, _ = await base_store.get_json("params")
print(f"params (base store):    {base_params}")
assert base_params == {"learning_rate": 0.01, "epochs": 100}

print("✓ Write landed in overlay; base is unaffected")

# %% [markdown]
# ## 3. Last-Writer-Wins Resolution
#
# When the same item exists in multiple layers, the version with the
# **newest LDS timestamp** wins — regardless of which layer it's in.
#
# ```
#  base layer:    config ── value A (written first)
#  overlay layer: config ── value B (written second)
#
#  get("config") → value B  (newer timestamp wins)
# ```

# %%
# Write "config" to the base layer (via base_store)
await base_store.put_json("config", {"env": "production", "debug": False})

# Write "config" to the overlay (via layered_store — writes go to last layer)
await layered_store.put_json("config", {"env": "experiment", "debug": True})

# %%
# The overlay version wins — it has a newer timestamp
config_data, _ = await layered_store.get_json("config")
print(f"config (layered store): {config_data}")
assert config_data == {"env": "experiment", "debug": True}

print("✓ Last-writer-wins: overlay version returned")

# %% [markdown]
# ### Version history spans layers
#
# `list_versions` returns all versions of an item across all layers, sorted
# by LDS timestamp.

# %%
config_versions = await layered_store.list_versions("config")
print(f"config versions: {len(config_versions)}")
for v in config_versions:
    print(f"  version={v['version']}  content_type={v['content_type']['type']}")

assert len(config_versions) == 2
assert all(v["content_type"]["type"] == "json" for v in config_versions)
print("✓ Both versions visible in version history")

# %% [markdown]
# ## 4. Deletion Markers Across Layers
#
# Deleting an item writes a **deletion marker** to the write layer (overlay).
# The marker has a newer timestamp, so it wins over any live versions in the
# base layer.
#
# ```
#  base layer:    dataset ── live (rows: 10000)
#  overlay layer: dataset ── DELETED (marker)
#
#  get("dataset") → KeyError (deletion marker wins)
# ```

# %%
# "dataset" currently exists in the base layer
dataset_data, _ = await layered_store.get_json("dataset")
print(f"Before delete: {dataset_data}")
assert dataset_data["rows"] == 10_000

# %%
# Delete via layered store — marker written to the overlay
await layered_store.delete("dataset")

# %%
# get() now raises KeyError — the deletion marker wins
try:
    await layered_store.get_json("dataset")
    assert False, "Expected KeyError"
except KeyError:
    print("✓ get('dataset') raises KeyError — deletion marker wins")

# %%
# list_versions shows both the live version and the deletion marker
dataset_versions = await layered_store.list_versions("dataset")
print(f"\ndataset versions: {len(dataset_versions)}")
for v in dataset_versions:
    print(f"  version={v['version']}  type={v['content_type']['type']}")

assert len(dataset_versions) == 2
assert dataset_versions[0]["content_type"]["type"] == "json"
assert dataset_versions[-1]["content_type"]["type"] == "deleted"
print("✓ Deletion marker visible in version history")

# %%
# The base store is unaffected — no deletion marker there
base_dataset, _ = await base_store.get_json("dataset")
print(f"\ndataset (base store, no overlay): {base_dataset}")
assert base_dataset["rows"] == 10_000
print("✓ Base-only store still sees the live item")

# %% [markdown]
# ## 5. Merged `list()` View
#
# `list()` returns a merged view across all layers. Items that exist in
# multiple layers appear once (latest version wins). Deleted items are
# excluded from `list()` results.

# %%
# Write an overlay-only item
await layered_store.put_json("experiment/notes", {"trial": 1, "status": "running"})

# %%
layered_items = await layered_store.list()
base_items = await base_store.list()

layered_names = sorted({m["name"] for m in layered_items if m["content_type"]["type"] != "deleted"})
base_names = sorted({m["name"] for m in base_items})

print(f"Layered store items: {layered_names}")
print(f"Base store items:    {base_names}")

# %%
# "dataset" was deleted via the overlay, so it should not appear as a live
# item in the layered store's latest view. But it's still in the base store.
assert "dataset" in base_names
# "experiment/notes" only exists in the overlay
assert "experiment/notes" in layered_names
assert "experiment/notes" not in base_names

print("✓ Merged list view reflects layered state")

# %% [markdown]
# ## 6. Experiment Workflow
#
# Layers enable a clean **experiment-overlay** pattern:
#
# 1. Production data lives in the base layer
# 2. An experiment overrides a subset of items in the overlay
# 3. Production is unaffected — it reads from the base layer only
# 4. To discard the experiment, simply drop the overlay layer
#
# ```
#  Production view            Experiment view
#  (base layer only)          (base + overlay)
#  ┌──────────────┐           ┌──────────────────────────┐
#  │ model   (v1) │           │ model   (v1)  ← base     │
#  │ params  (p1) │           │ params  (p2)  ← overlay  │
#  │ dataset (d1) │           │ dataset       ← DELETED  │
#  └──────────────┘           │ experiment/notes ← new   │
#                             └──────────────────────────┘
# ```

# %%
# Production view: single-layer store (base only)
prod_store = await liminalds.LiminalDS.create([base_root])

# Experiment view: two-layer store (base + overlay)
exp_store = await liminalds.LiminalDS.create([base_root, overlay_root])

# %%
# Production still sees the original params
prod_params, _ = await prod_store.get_json("params")
print(f"Production params: {prod_params}")
assert prod_params == {"learning_rate": 0.01, "epochs": 100}

# Experiment sees the overridden params
exp_params, _ = await exp_store.get_json("params")
print(f"Experiment params: {exp_params}")
assert exp_params == {"learning_rate": 0.001, "epochs": 200}

print("\n✓ Production and experiment views are independent")

# %%
# Override the model in the experiment
await exp_store.put_json("model", {"name": "gradient-boost", "version": 2})

# Production model is unchanged
prod_model, _ = await prod_store.get_json("model")
exp_model, _ = await exp_store.get_json("model")

print(f"Production model: {prod_model}")
print(f"Experiment model: {exp_model}")

assert prod_model == {"name": "linear-regression", "version": 1}
assert exp_model == {"name": "gradient-boost", "version": 2}
print("✓ Experiment override does not affect production")

# %% [markdown]
# ### Discarding the experiment
#
# To throw away the experiment, simply create a new store without the overlay
# layer. The overlay's S3 prefix can be cleaned up independently. No data in
# the base layer was modified.

# %%
# "Discard" the experiment by reading through a base-only store
clean_store = await liminalds.LiminalDS.create([base_root])

clean_model, _ = await clean_store.get_json("model")
clean_params, _ = await clean_store.get_json("params")
clean_dataset, _ = await clean_store.get_json("dataset")

print(f"model:   {clean_model}")
print(f"params:  {clean_params}")
print(f"dataset: {clean_dataset}")

assert clean_model == {"name": "linear-regression", "version": 1}
assert clean_params == {"learning_rate": 0.01, "epochs": 100}
assert clean_dataset["rows"] == 10_000

print("\n✓ All production data intact — experiment fully discarded")

# %% [markdown]
# ## Summary
#
# This notebook demonstrated:
#
# 1. **Layer basics** — stores can combine multiple S3 roots as layers
# 2. **Write behavior** — `put()` always writes to the last (topmost) layer
# 3. **Last-writer-wins** — reads return the version with the newest timestamp
# 4. **Deletion markers** — deletes write markers that shadow base-layer items
# 5. **Merged views** — `list()` merges items across layers
# 6. **Experiment pattern** — overlay layer for experiments, base layer for production
