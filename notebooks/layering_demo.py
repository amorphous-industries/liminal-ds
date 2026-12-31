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
import logging
import logging.handlers
import queue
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
base_store = await liminal_ds.LiminalDS.create([base_root])

# Two-layer store — production base + experiment overlay
layered_store = await liminal_ds.LiminalDS.create([base_root, overlay_root])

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
new_params_meta = await layered_store.put_json("params", {"learning_rate": 0.001, "epochs": 200})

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
# `get_history` returns all versions of an item across all layers, sorted
# by LDS timestamp.

# %%
config_versions = [v async for v in layered_store.get_history("config")]
print(f"config versions: {len(config_versions)}")
for v in config_versions:
    print(f"  version={v['version']}  is_deleted={v['is_deleted']}")

assert len(config_versions) == 2
assert all(not v["is_deleted"] for v in config_versions)
print("✓ Both versions visible in version history")

# %% [markdown]
# ## 4. Deletion Markers Across Layers
#
# Deleting a specific version writes a **deletion marker** to the write layer
# (overlay). For that version, the higher layer wins over the base layer.
# Other live versions remain readable; here dataset has only one version.
#
# ```
#  base layer:    dataset ── live (rows: 10000)
#  overlay layer: dataset ── DELETED (marker)
#
#  get("dataset") → KeyError (deletion marker wins)
# ```

# %%
# "dataset" currently exists in the base layer
dataset_data, dataset_metadata = await layered_store.get_json("dataset")
print(f"Before delete: {dataset_data}")
assert dataset_data["rows"] == 10_000

# %%
# Delete via layered store — marker written to the overlay
await layered_store.delete("dataset", dataset_metadata["version"])

# %%
# get() now raises KeyError — the deletion marker wins
try:
    await layered_store.get_json("dataset")
    assert False, "Expected KeyError"
except KeyError:
    print("✓ get('dataset') raises KeyError — deletion marker wins")

# %%
# get_history shows the deletion marker (it replaces the live version via dedup
# because they share the same version timestamp and uuid)
dataset_versions = [v async for v in layered_store.get_history("dataset", include_deleted=True)]
print(f"\ndataset versions: {len(dataset_versions)}")
for v in dataset_versions:
    print(f"  version={v['version']}  is_deleted={v['is_deleted']}")

assert len(dataset_versions) == 1
assert dataset_versions[0]["is_deleted"]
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
layered_items = [item async for item in layered_store.list()]
base_items = [item async for item in base_store.list()]

layered_names = sorted({m["name"] for m in layered_items})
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
# Layers enable a clean **experiment-overlay** pattern. The key insight:
# **the model code is identical** — only the *data* changes between layers.
#
# 1. Production training data lives in the base layer
# 2. The experiment overrides the training data in the overlay — different shape
# 3. The same fitting code produces a visibly different curve
# 4. Discard the overlay → the original data (and therefore the original curve) is restored
#
# ```
#  Same model code: np.polyfit(x, y, deg=3)
#
#  Production store          Experiment store
#  (base layer only)         (base + overlay)
#  ┌──────────────────┐      ┌──────────────────┐
#  │ training/data:   │      │ training/data:    │
#  │  gentle parabola │      │  steep sigmoid    │
#  └────────┬─────────┘      └────────┬──────────┘
#           │ polyfit                  │ polyfit
#           ▼                          ▼
#      smooth curve              sharp S-curve
# ```

# %%
import matplotlib.pyplot as plt
import numpy as np

# %%
# --- Fresh layer roots for the experiment workflow ----------------------------
exp_run_id = uuid.uuid4()
exp_base_root = f"s3://test-liminal-ds/layering-demo/{exp_run_id}/production"
exp_overlay_root = f"s3://test-liminal-ds/layering-demo/{exp_run_id}/experiment"

# %% [markdown]
# ### Step 1 — Production data in the base layer
#
# A gentle parabola with noise — the kind of signal a production model
# was trained on.

# %%
rng = np.random.default_rng(42)
x = np.linspace(-3, 3, 80)

# Production data: gentle parabola (y ≈ 0.4x² + 1)
y_prod = 0.4 * x**2 + 1.0 + rng.normal(0, 0.4, len(x))

# Experiment data: steep sigmoid-like curve (y ≈ 5·tanh(x))
y_exp = 5.0 * np.tanh(1.5 * x) + rng.normal(0, 0.4, len(x))

prod_store = await liminal_ds.LiminalDS.create([exp_base_root])
await prod_store.put_json("training/data", {"x": x.tolist(), "y": y_prod.tolist()})
print(f"Production data written to base layer ({len(x)} points)")

# %% [markdown]
# ### Step 2 — Experiment overrides only the data
#
# The experiment writes different training data to the overlay. The model
# fitting code (below) doesn't change at all.

# %%
exp_store = await liminal_ds.LiminalDS.create([exp_base_root, exp_overlay_root])
await exp_store.put_json("training/data", {"x": x.tolist(), "y": y_exp.tolist()})
print("Experiment data written to overlay layer")


# %%
def fit_and_plot(ax, store_data, title, color):
    """The model: fit a degree-3 polynomial and plot it. Identical for every view."""
    xd = np.array(store_data["x"])
    yd = np.array(store_data["y"])
    coeffs = np.polyfit(xd, yd, deg=3)
    x_smooth = np.linspace(xd.min(), xd.max(), 200)
    y_smooth = np.polyval(coeffs, x_smooth)

    ax.scatter(xd, yd, alpha=0.35, s=18, color="gray", zorder=2)
    ax.plot(x_smooth, y_smooth, color=color, linewidth=2.5, zorder=3)
    ax.set_title(title, fontsize=13, fontweight="bold")
    ax.set_ylim(-8, 8)
    ax.set_xlabel("x")
    ax.set_ylabel("y")
    ax.grid(True, alpha=0.3)


# %% [markdown]
# ### Step 3 — Same code, different results
#
# The loop below is the punch line. **The only thing that changes between
# iterations is the layer list** passed to `LiminalDS.create()`. The model
# code (`fit_and_plot`) is called identically each time — yet the results
# are visibly different because each store resolves `training/data` from
# different layers.

# %%
views = [
    ("Production (base only)", [exp_base_root], "#2196F3"),
    ("Experiment (base + overlay)", [exp_base_root, exp_overlay_root], "#FF5722"),
]

fig, axes = plt.subplots(1, len(views), figsize=(12, 4.5))

for ax, (title, layer_roots, color) in zip(axes, views):
    # Only this line differs: which layers back the store
    store = await liminal_ds.LiminalDS.create(layer_roots)
    data, _ = await store.get_json("training/data")
    fit_and_plot(ax, data, title, color)

fig.suptitle("Same Model Code, Different Data Layers", fontsize=15, fontweight="bold", y=1.02)
plt.tight_layout()
plt.show()

# %% [markdown]
# ### Step 4 — Discard the experiment
#
# Drop the overlay by creating a base-only store. The production data — and
# therefore the production curve — is fully restored. No base-layer data
# was ever modified.
#
# Same loop, three layer configurations:

# %%
lifecycle = [
    ("1. Production", [exp_base_root], "#2196F3"),
    ("2. Experiment (overlay)", [exp_base_root, exp_overlay_root], "#FF5722"),
    ("3. After Discard", [exp_base_root], "#4CAF50"),
]

fig, axes = plt.subplots(1, len(lifecycle), figsize=(17, 4.5))
store_data = []

for ax, (title, layer_roots, color) in zip(axes, lifecycle):
    store = await liminal_ds.LiminalDS.create(layer_roots)
    data, _ = await store.get_json("training/data")
    fit_and_plot(ax, data, title, color)
    store_data.append(data)

fig.suptitle(
    "Experiment Lifecycle — Override Data → Discard → Restore",
    fontsize=15,
    fontweight="bold",
    y=1.02,
)
plt.tight_layout()
plt.show()

# %%
assert store_data[0] == store_data[2]
assert store_data[0] != store_data[1]
print("✓ Panels 1 and 3 are identical — experiment discarded without touching production")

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
