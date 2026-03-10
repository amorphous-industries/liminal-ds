"""Integration tests for liminalds.lineage helpers.

These tests exercise parents_from, lineage_graph, and stale_items against
a real S3 bucket. They require AWS credentials in the environment.

Run with:
    pytest tests/test_lineage.py -v
"""

import uuid

import pytest
import pytest_asyncio

import liminalds
from liminalds.lineage import lineage_graph, parents_from, stale_items


pytestmark = pytest.mark.asyncio(loop_scope="function")


def make_test_root() -> str:
    return f"s3://test-liminal-ds/{uuid.uuid4()}"


@pytest_asyncio.fixture
async def store():
    ds = await liminalds.LiminalDS.create([make_test_root()])
    return ds


# ---------------------------------------------------------------------------
# parents_from
# ---------------------------------------------------------------------------


class TestParentsFrom:
    async def test_single_metadata(self, store):
        meta = await store.put("source/data", b"hello", "binary")
        uris = parents_from(store, meta)
        assert len(uris) == 1
        parsed = liminalds.LdsUri.parse(uris[0])
        assert parsed.name == "source/data"
        assert parsed.version == meta["version"]
        assert parsed.is_absolute

    async def test_multiple_metadata(self, store):
        meta_a = await store.put("input/a", b"aaa", "binary")
        meta_b = await store.put("input/b", b"bbb", "binary")
        uris = parents_from(store, meta_a, meta_b)
        assert len(uris) == 2
        names = {liminalds.LdsUri.parse(u).name for u in uris}
        assert names == {"input/a", "input/b"}

    async def test_uri_format(self, store):
        meta = await store.put("item", b"data", "binary")
        uris = parents_from(store, meta)
        # Should be an absolute lds:// URI with version query param.
        assert uris[0].startswith("lds://")
        assert "?version=" in uris[0]

    async def test_layers_property(self, store):
        layers = store.layers
        assert isinstance(layers, list)
        assert len(layers) == 1
        assert layers[0].startswith("s3://test-liminal-ds/")


# ---------------------------------------------------------------------------
# lineage_graph
# ---------------------------------------------------------------------------


class TestLineageGraph:
    async def test_no_parents(self, store):
        """Items with no parents should appear as root nodes."""
        await store.put("root/a", b"a", "binary")
        await store.put("root/b", b"b", "binary")
        graph = await lineage_graph(store)
        assert len(graph) == 2
        for node in graph.values():
            assert node["parents"] == []
            assert node["children"] == []

    async def test_simple_derivation(self, store):
        """Child declares parents, graph shows edges."""
        meta_src = await store.put("source", b"src", "binary")
        parent_uris = parents_from(store, meta_src)
        await store.put(
            "derived",
            b"out",
            "binary",
            user_metadata={"parents": parent_uris},
        )

        graph = await lineage_graph(store)
        assert len(graph) == 2

        # Find derived node.
        derived_nodes = [
            (uri, node)
            for uri, node in graph.items()
            if "derived" in uri
        ]
        assert len(derived_nodes) == 1
        derived_uri, derived_node = derived_nodes[0]
        assert len(derived_node["parents"]) == 1
        assert derived_node["children"] == []

        # Parent node should have the derived item as a child.
        parent_uri = derived_node["parents"][0]
        parent_node = graph[parent_uri]
        assert derived_uri in parent_node["children"]
        assert parent_node["parents"] == []

    async def test_depth_limit(self, store):
        """depth=1 should include only items and their immediate parents."""
        meta_a = await store.put("level/0", b"root", "binary")
        parent_a = parents_from(store, meta_a)
        meta_b = await store.put(
            "level/1", b"mid", "binary",
            user_metadata={"parents": parent_a},
        )
        parent_b = parents_from(store, meta_b)
        await store.put(
            "level/2", b"leaf", "binary",
            user_metadata={"parents": parent_b},
        )

        # depth=1: each item + immediate parents only (no grandparents fetched).
        graph = await lineage_graph(store, depth=1)
        # All 3 items are in the initial listing, but parent chains are not
        # followed beyond the items themselves. Since all items are already
        # in the store listing, they all appear. The depth limit affects
        # following parent chains that point to items NOT in the listing.
        assert len(graph) == 3

    async def test_full_depth(self, store):
        """Full graph includes all nodes in the chain."""
        meta_a = await store.put("chain/0", b"a", "binary")
        parent_a = parents_from(store, meta_a)
        meta_b = await store.put(
            "chain/1", b"b", "binary",
            user_metadata={"parents": parent_a},
        )
        parent_b = parents_from(store, meta_b)
        await store.put(
            "chain/2", b"c", "binary",
            user_metadata={"parents": parent_b},
        )

        graph = await lineage_graph(store)
        assert len(graph) == 3

        # Verify the chain structure.
        chain_2 = [n for uri, n in graph.items() if "chain/2" in uri][0]
        assert len(chain_2["parents"]) == 1
        assert chain_2["children"] == []

        chain_0 = [n for uri, n in graph.items() if "chain/0" in uri][0]
        assert chain_0["parents"] == []
        assert len(chain_0["children"]) == 1

    async def test_prefix_filter(self, store):
        """prefix= filters to items under that prefix."""
        await store.put("a/item", b"a", "binary")
        await store.put("b/item", b"b", "binary")

        graph = await lineage_graph(store, prefix="a/")
        names = {liminalds.LdsUri.parse(uri).name for uri in graph}
        assert "a/item" in names
        assert "b/item" not in names

    async def test_deleted_items_excluded(self, store):
        """Deleted items should not appear in the graph."""
        await store.put("ephemeral", b"data", "binary")
        await store.delete("ephemeral")
        await store.put("keeper", b"data", "binary")

        graph = await lineage_graph(store)
        names = {liminalds.LdsUri.parse(uri).name for uri in graph}
        assert "keeper" in names
        assert "ephemeral" not in names


# ---------------------------------------------------------------------------
# stale_items
# ---------------------------------------------------------------------------


class TestStaleItems:
    async def test_no_staleness(self, store):
        """Items with up-to-date parents should not be stale."""
        meta_src = await store.put("fresh/source", b"v1", "binary")
        parent_uris = parents_from(store, meta_src)
        await store.put(
            "fresh/derived",
            b"out",
            "binary",
            user_metadata={"parents": parent_uris},
        )

        stale = await stale_items(store)
        assert stale == []

    async def test_detects_stale_parent(self, store):
        """When a parent gets a newer version, derived item is stale."""
        meta_src = await store.put("src/data", b"v1", "binary")
        parent_uris = parents_from(store, meta_src)
        await store.put(
            "out/result",
            b"computed",
            "binary",
            user_metadata={"parents": parent_uris},
        )

        # Update the source — now the derived item is stale.
        await store.put("src/data", b"v2", "binary")

        stale = await stale_items(store)
        assert len(stale) == 1
        assert "out/result" in stale[0]["item"]
        assert len(stale[0]["stale_parents"]) == 1
        sp = stale[0]["stale_parents"][0]
        assert "src/data" in sp["parent"]
        assert sp["used_version"] == meta_src["version"]
        assert sp["latest_version"] > sp["used_version"]

    async def test_multiple_stale_parents(self, store):
        """An item can have multiple stale parents."""
        meta_a = await store.put("input/a", b"v1", "binary")
        meta_b = await store.put("input/b", b"v1", "binary")
        parent_uris = parents_from(store, meta_a, meta_b)
        await store.put(
            "output/combined",
            b"merged",
            "binary",
            user_metadata={"parents": parent_uris},
        )

        # Update both sources.
        await store.put("input/a", b"v2", "binary")
        await store.put("input/b", b"v2", "binary")

        stale = await stale_items(store)
        assert len(stale) == 1
        assert len(stale[0]["stale_parents"]) == 2

    async def test_items_without_parents_not_stale(self, store):
        """Items with no parents are never stale."""
        await store.put("standalone", b"data", "binary")
        stale = await stale_items(store)
        assert stale == []

    async def test_prefix_filter(self, store):
        """prefix= filters which items are checked for staleness."""
        meta_src = await store.put("shared/source", b"v1", "binary")
        parent_uris = parents_from(store, meta_src)
        await store.put(
            "pipeline_a/result", b"a", "binary",
            user_metadata={"parents": parent_uris},
        )
        await store.put(
            "pipeline_b/result", b"b", "binary",
            user_metadata={"parents": parent_uris},
        )

        # Update the shared source.
        await store.put("shared/source", b"v2", "binary")

        # Only check pipeline_a.
        stale = await stale_items(store, prefix="pipeline_a/")
        assert len(stale) == 1
        assert "pipeline_a/result" in stale[0]["item"]
