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
# # Lineage Tracking with LiminalDS
#
# This notebook demonstrates lineage tracking across layered, cross-store
# LiminalDS instances. The example models a data pipeline with:
#
# - **Fan-out**: a single raw dataset feeds multiple feature extraction steps
# - **Fan-in**: multiple features are merged into a single training dataset
# - **Cross-store**: a shared store holds canonical data, a project store holds
#   derived artifacts
# - **Layered stores**: the project store has two layers (a base layer and an
#   overlay layer)
#
# ```
#  shared_store                    project_store (2 layers)
#  ┌──────────────┐               ┌──────────────────────────┐
#  │ raw/corpus   │──fan-out──┬──▶│ features/textual         │
#  └──────────────┘           │   │ features/statistical     │──fan-in──▶ training/dataset
#  ┌──────────────┐           │   │                          │
#  │ raw/labels   │───────────┘──▶│                          │
#  └──────────────┘               └──────────────────────────┘
# ```

# %%
import logging
import logging.handlers
import queue
import uuid

import matplotlib.pyplot as plt
import networkx as nx

import liminal_ds
from liminal_ds import get_lineage
from liminal_ds.lineage import parents_from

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
def draw_lineage(graph, stale_uris=None, title="Lineage Graph"):
    """Render a lineage graph as a matplotlib figure."""
    stale_uris = stale_uris or set()

    G = nx.DiGraph()
    labels = {}
    for uri, node in graph.items():
        parsed = liminal_ds.LdsUri.parse(uri)
        # Use the last path segment as a short label
        short = parsed.name.rsplit("/", 1)[-1]
        labels[uri] = short
        G.add_node(uri)
        for child_uri in node["children"]:
            G.add_edge(uri, child_uri)

    # Assign colours: blue for root nodes (no parents), green for fresh derived, red for stale
    node_colors = []
    for uri in G.nodes():
        if uri in stale_uris:
            node_colors.append("#ff6b6b")  # red — stale
        elif graph[uri]["parents"] == []:
            node_colors.append("#74b9ff")  # blue — root (no parents)
        else:
            node_colors.append("#55efc4")  # green — fresh derived

    fig, ax = plt.subplots(figsize=(10, 5))
    pos = nx.shell_layout(G)
    nx.draw(
        G,
        pos,
        ax=ax,
        labels=labels,
        with_labels=True,
        node_color=node_colors,
        node_size=2800,
        font_size=10,
        font_weight="bold",
        arrowsize=20,
        edgecolors="black",
        linewidths=1.5,
    )
    ax.set_title(title, fontsize=14)
    plt.tight_layout()
    plt.show()


# %% [markdown]
# ## 1. Create stores
#
# - `shared_store`: single-layer store for canonical/shared data
# - `project_store`: two-layer store (base + overlay) for project-specific work

# %%
run_id = uuid.uuid4()

shared_root = f"s3://test-liminal-ds/lineage-demo/{run_id}/shared"
project_base = f"s3://test-liminal-ds/lineage-demo/{run_id}/project-base"
project_overlay = f"s3://test-liminal-ds/lineage-demo/{run_id}/project-overlay"

shared_store = await liminal_ds.LiminalDS.create([shared_root])
project_store = await liminal_ds.LiminalDS.create([project_base, project_overlay])

print(f"shared_store layers: {shared_store.layers}")
print(f"project_store layers: {project_store.layers}")

# %% [markdown]
# ## 2. Write raw data to the shared store
#
# These are the root nodes of our lineage graph — they have no parents.

# %%
corpus_meta = await shared_store.put(
    "raw/corpus",
    b'[{"id": 1, "text": "The quick brown fox"}, {"id": 2, "text": "jumped over"}]',
    "json",
    user_metadata={"description": "Raw text corpus"},
)
print(f"corpus URI: {corpus_meta['uri']}")

labels_meta = await shared_store.put(
    "raw/labels",
    b'[{"id": 1, "label": "positive"}, {"id": 2, "label": "negative"}]',
    "json",
    user_metadata={"description": "Ground truth labels"},
)
print(f"labels URI: {labels_meta['uri']}")

# %% [markdown]
# ## 3. Fan-out: extract features from corpus
#
# Two different feature extraction steps, both reading from the same corpus.
# The textual features also depend on the labels.

# %%
textual_meta = await project_store.put(
    "features/textual",
    b'[{"id": 1, "tokens": 4}, {"id": 2, "tokens": 2}]',
    "json",
    user_metadata={
        "model": "tokenizer-v1",
        "parents": parents_from(corpus_meta, labels_meta),
    },
)
print(f"textual features URI: {textual_meta['uri']}")

statistical_meta = await project_store.put(
    "features/statistical",
    b'[{"id": 1, "length": 19}, {"id": 2, "length": 11}]',
    "json",
    user_metadata={
        "method": "char_count",
        "parents": parents_from(corpus_meta),
    },
)
print(f"statistical features URI: {statistical_meta['uri']}")

# %% [markdown]
# ## 4. Fan-in: merge features into training dataset
#
# Both feature sets are combined into a single training dataset.

# %%
training_meta = await project_store.put(
    "training/dataset",
    b'[{"id": 1, "tokens": 4, "length": 19}, {"id": 2, "tokens": 2, "length": 11}]',
    "json",
    user_metadata={
        "parents": parents_from(textual_meta, statistical_meta),
    },
)
print(f"training dataset URI: {training_meta['uri']}")

# %% [markdown]
# ## 5. Build the lineage graph
#
# Starting from the training dataset, walk the full ancestry.

# %%
all_stores = [shared_store, project_store]

graph = await get_lineage(all_stores, training_meta["uri"])

print(f"Nodes in graph: {len(graph)}\n")
for uri, node in graph.items():
    # Extract the post-bucket path from the URI for readability
    parsed = liminal_ds.LdsUri.parse(uri)
    print(f"  {parsed.name}")
    if node["parents"]:
        parent_names = [liminal_ds.LdsUri.parse(p).name for p in node["parents"]]
        print(f"    parents:  {parent_names}")
    if node["children"]:
        child_names = [liminal_ds.LdsUri.parse(c).name for c in node["children"]]
        print(f"    children: {child_names}")
    print()

# %%
draw_lineage(graph, title="Lineage Graph — all nodes fresh")

# %% [markdown]
# ## 6. Verify the graph structure
#
# Check that fan-out and fan-in are captured correctly.

# %%
# Fan-out: corpus should have 2 children
corpus_node = graph[corpus_meta["uri"]]
assert len(corpus_node["children"]) == 2, f"Expected 2 children, got {len(corpus_node['children'])}"
assert corpus_node["parents"] == []
print(f"✓ Fan-out: raw/corpus has {len(corpus_node['children'])} children")

# Fan-in: training/dataset should have 2 parents
training_node = graph[training_meta["uri"]]
assert len(training_node["parents"]) == 2, (
    f"Expected 2 parents, got {len(training_node['parents'])}"
)
assert training_node["children"] == []
print(f"✓ Fan-in: training/dataset has {len(training_node['parents'])} parents")

# Cross-store: shared store items are in the graph
assert corpus_meta["uri"] in graph
assert labels_meta["uri"] in graph
print("✓ Cross-store: shared store items present in graph")

# All 5 nodes present
assert len(graph) == 5
print(f"✓ Complete graph: {len(graph)} nodes")

# %% [markdown]
# ## 7. Check for staleness (none expected)
#
# With `check_fresh=True`, each node gets a `latest_version` field.
# A node is fresh when `metadata.version == latest_version`.

# %%
fresh_graph = await get_lineage(all_stores, training_meta["uri"], check_fresh=True)

stale_uris_check = {
    uri
    for uri, node in fresh_graph.items()
    if node["latest_version"] is not None and node["metadata"]["version"] != node["latest_version"]
}
assert stale_uris_check == set(), f"Expected no stale items, got {stale_uris_check}"
print("✓ No stale items — everything is up to date")

# %% [markdown]
# ## 8. Update the corpus and detect staleness
#
# When a root dataset is updated, downstream items that referenced the old
# version become stale.

# %%
corpus_v2 = await shared_store.put(
    "raw/corpus",
    b'[{"id": 1, "text": "The quick brown fox"}, {"id": 2, "text": "jumped over"}, {"id": 3, "text": "the lazy dog"}]',
    "json",
    user_metadata={"description": "Raw text corpus — expanded"},
)
print(f"Updated corpus URI: {corpus_v2['uri']}")

# %%
stale_graph = await get_lineage(all_stores, training_meta["uri"], check_fresh=True)

stale_uris = {
    uri
    for uri, node in stale_graph.items()
    if node["latest_version"] is not None and node["metadata"]["version"] != node["latest_version"]
}

print(f"Stale nodes found: {len(stale_uris)}\n")
for uri in stale_uris:
    node = stale_graph[uri]
    parsed = liminal_ds.LdsUri.parse(uri)
    print(f"  {parsed.name}")
    print(f"    used version:   {node['metadata']['version']}")
    print(f"    latest version: {node['latest_version']}")
    print()

# %%
draw_lineage(stale_graph, stale_uris=stale_uris, title="Lineage Graph — stale nodes highlighted")

# %% [markdown]
# Both `features/textual` and `features/statistical` depend on `raw/corpus`,
# which was updated. The old corpus version pinned in their parents is now stale.
# Note: the *feature items themselves* are still at their latest versions — it's
# the *corpus node* in the graph that is stale (its `metadata.version` doesn't
# match `latest_version`).

# %%
assert corpus_meta["uri"] in stale_uris, "old corpus version should be stale"
print("✓ Old corpus version detected as stale after update")

# %% [markdown]
# ## 9. Depth-limited staleness check
#
# With `depth=1`, only the training dataset's immediate parents are checked —
# not the grandparents (raw/corpus). Since the immediate parents themselves
# weren't re-written, they won't appear stale at depth 1.

# %%
shallow_graph = await get_lineage(all_stores, training_meta["uri"], depth=1, check_fresh=True)
shallow_stale = {
    uri
    for uri, node in shallow_graph.items()
    if node["latest_version"] is not None and node["metadata"]["version"] != node["latest_version"]
}
assert shallow_stale == set(), f"Expected no stale at depth=1, got {shallow_stale}"
print("✓ depth=1: no staleness (corpus not in graph at this depth)")

deep_graph = await get_lineage(all_stores, training_meta["uri"], depth=2, check_fresh=True)
deep_stale = {
    uri
    for uri, node in deep_graph.items()
    if node["latest_version"] is not None and node["metadata"]["version"] != node["latest_version"]
}
assert len(deep_stale) > 0
print(f"✓ depth=2: {len(deep_stale)} stale node(s) found (grandparent change detected)")

# %% [markdown]
# ## Summary
#
# This notebook demonstrated:
#
# 1. **Fan-out** — `raw/corpus` feeds both `features/textual` and `features/statistical`
# 2. **Fan-in** — `features/textual` + `features/statistical` merge into `training/dataset`
# 3. **Cross-store lineage** — shared store (`raw/*`) ↔ project store (`features/*`, `training/*`)
# 4. **Layered store** — project store uses two layers (base + overlay)
# 5. **Staleness detection** — updating `raw/corpus` makes the old corpus node stale
#    (`metadata.version != latest_version`); downstream items still reference the old version
# 6. **Depth-limited queries** — `depth=1` vs `depth=2` controls how far the graph extends;
#    staleness is only detected for nodes within the traversed depth
