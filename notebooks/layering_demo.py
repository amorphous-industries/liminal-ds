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
# 1. Production data lives in the base layer — a trained model with its coefficients
# 2. An experiment overrides the model in the overlay — new coefficients, different curve
# 3. Production is unaffected — it still sees the original model
# 4. To discard the experiment, simply drop the overlay layer — the original model is restored
#
# We'll store polynomial regression coefficients and plot the fitted curves
# so the difference between production and experiment is immediately visible.

# %%
import numpy as np
import matplotlib.pyplot as plt

# %%
# --- Fresh layer roots for the experiment workflow ----------------------------
exp_run_id = uuid.uuid4()
exp_base_root = f"s3://test-liminal-ds/layering-demo/{exp_run_id}/production"
exp_overlay_root = f"s3://test-liminal-ds/layering-demo/{exp_run_id}/experiment"


# %%
def plot_model(ax, x, y, coeffs, title, color, label):
    """Plot data points and a polynomial fit curve."""
    x_smooth = np.linspace(x.min(), x.max(), 200)
    y_smooth = np.polyval(coeffs, x_smooth)
    ax.scatter(x, y, alpha=0.4, s=20, color="gray", zorder=2)
    ax.plot(x_smooth, y_smooth, color=color, linewidth=2.5, label=label, zorder=3)
    ax.set_title(title, fontsize=13, fontweight="bold")
    ax.set_xlabel("x")
    ax.set_ylabel("y")
    ax.legend(loc="upper left")
    ax.grid(True, alpha=0.3)


# %% [markdown]
# ### Step 1 — Production model in the base layer
#
# Fit a **quadratic** (degree-2) polynomial to noisy data and store the
# coefficients in the base layer.

# %%
rng = np.random.default_rng(42)
x_data = np.linspace(-3, 3, 80)
y_data = 0.5 * x_data**2 - 0.3 * x_data + 1.0 + rng.normal(0, 0.5, len(x_data))

# Fit production model: degree-2 polynomial
prod_coeffs = list(np.polyfit(x_data, y_data, deg=2))

# Store in the base layer
prod_store = await liminalds.LiminalDS.create([exp_base_root])
await prod_store.put_json("training/data", {"x": x_data.tolist(), "y": y_data.tolist()})
await prod_store.put_json("model/coefficients", {
    "degree": 2,
    "coeffs": prod_coeffs,
    "description": "Quadratic fit (production)",
})

print(f"Production model: degree=2, coeffs={[f'{c:.3f}' for c in prod_coeffs]}")

# %% [markdown]
# ### Step 2 — Experiment: override with a higher-degree model
#
# The experiment tries a **degree-5** polynomial — a much wigglier fit.
# The override is written to the overlay layer; production is untouched.

# %%
# Create experiment view (base + overlay)
exp_store = await liminalds.LiminalDS.create([exp_base_root, exp_overlay_root])

# Fit experiment model: degree-5 polynomial (intentionally overfit)
exp_coeffs = list(np.polyfit(x_data, y_data, deg=5))

# Write to the overlay via the layered store
await exp_store.put_json("model/coefficients", {
    "degree": 5,
    "coeffs": exp_coeffs,
    "description": "Degree-5 fit (experiment — overfit)",
})

print(f"Experiment model: degree=5, coeffs={[f'{c:.3f}' for c in exp_coeffs]}")

# %% [markdown]
# ### Step 3 — Visualize: production vs experiment
#
# Side-by-side plots show the smooth production quadratic vs the wiggly
# experiment curve. Both read from the **same base data** — only the model
# coefficients differ.

# %%
# Read models from each view
prod_view = await liminalds.LiminalDS.create([exp_base_root])
exp_view = await liminalds.LiminalDS.create([exp_base_root, exp_overlay_root])

prod_model, _ = await prod_view.get_json("model/coefficients")
exp_model, _ = await exp_view.get_json("model/coefficients")

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.5), sharey=True)

plot_model(ax1, x_data, y_data, prod_model["coeffs"],
           "Production (base layer)", "#2196F3", f"degree {prod_model['degree']}")
plot_model(ax2, x_data, y_data, exp_model["coeffs"],
           "Experiment (overlay)", "#FF5722", f"degree {exp_model['degree']}")

fig.suptitle("Layer Views — Same Data, Different Models", fontsize=15, fontweight="bold", y=1.02)
plt.tight_layout()
plt.show()

# %%
# Verify the two views return different models
assert prod_model["degree"] == 2
assert exp_model["degree"] == 5
assert prod_model["coeffs"] != exp_model["coeffs"]
print("✓ Production and experiment views return different models")

# %% [markdown]
# ### Step 4 — Discard the experiment
#
# To throw away the experiment, simply create a store without the overlay.
# No data in the base layer was modified — the production model is restored.

# %%
# "Discard" the experiment — read through a base-only store
restored_store = await liminalds.LiminalDS.create([exp_base_root])
restored_model, _ = await restored_store.get_json("model/coefficients")

fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(16, 4.5), sharey=True)

plot_model(ax1, x_data, y_data, prod_model["coeffs"],
           "1. Production", "#2196F3", f"degree {prod_model['degree']}")
plot_model(ax2, x_data, y_data, exp_model["coeffs"],
           "2. Experiment (overlay)", "#FF5722", f"degree {exp_model['degree']}")
plot_model(ax3, x_data, y_data, restored_model["coeffs"],
           "3. After Discard", "#4CAF50", f"degree {restored_model['degree']}")

fig.suptitle("Experiment Lifecycle — Override → Discard → Restore",
             fontsize=15, fontweight="bold", y=1.02)
plt.tight_layout()
plt.show()

# %%
assert restored_model == prod_model
print("✓ Model fully restored — experiment discarded without touching production")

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
