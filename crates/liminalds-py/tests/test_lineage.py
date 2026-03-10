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
    # Each test gets a unique S3 prefix to avoid collisions.
    # NOTE: Objects are not cleaned up after tests. The test bucket should
    # have a lifecycle policy to expire objects automatically.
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
        assert parsed.is_absolute
        # Resolve to get the bare item name.
        resolved = parsed.resolve(store.layers[-1])
        assert resolved.name == "source/data"
        assert resolved.version == meta["version"]

    async def test_multiple_metadata(self, store):
        meta_a = await store.put("input/a", b"aaa", "binary")
        meta_b = await store.put("input/b", b"bbb", "binary")
        uris = parents_from(store, meta_a, meta_b)
        assert len(uris) == 2
        names = set()
        for u in uris:
            resolved = liminalds.LdsUri.parse(u).resolve(store.layers[-1])
            names.add(resolved.name)
        assert names == {"input/a", "input/b"}

    async def test_uri_format(self, store):
        meta = await store.put("item", b"data", "binary")
        uris = parents_from(store, meta)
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

    async def test_depth_limit_cross_store(self, store):
        """depth=1 excludes a cross-store grandparent.

        Grandparent lives in a separate store. Parent references the
        grandparent's URI.  depth=1 from child should include child and
        parent but not the grandparent (2 hops away).
        """
        # Grandparent lives in a separate store.
        gp_root = make_test_root()
        gp_store = await liminalds.LiminalDS.create([gp_root])
        gp_meta = await gp_store.put("grandparent", b"gp", "binary")
        gp_uri = parents_from(gp_store, gp_meta)

        # Parent and child in the main store; parent references grandparent.
        meta_parent = await store.put(
            "parent", b"mid", "binary",
            user_metadata={"parents": gp_uri},
        )
        parent_uri = parents_from(store, meta_parent)
        await store.put(
            "child", b"leaf", "binary",
            user_metadata={"parents": parent_uri},
        )

        # depth=1: child (leaf) + its immediate parent. Grandparent is
        # 2 hops away and should be pruned by depth limiting.
        graph = await lineage_graph(store, depth=1)
        names = set()
        for uri_str in graph:
            resolved = liminalds.LdsUri.parse(uri_str).resolve(store.layers[-1])
            names.add(resolved.name)
        assert "child" in names
        assert "parent" in names
        gp_in_graph = any("grandparent" in uri for uri in graph)
        assert not gp_in_graph

    async def test_depth_limit_same_store(self, store):
        """depth=1 excludes a reachable grandparent in the same store.

        All three items live in the same store, so the grandparent *could*
        be fetched.  depth=1 must still stop after immediate parents.
        """
        gp_meta = await store.put("gp", b"gp", "binary")
        gp_uri = parents_from(store, gp_meta)

        parent_meta = await store.put(
            "mid", b"mid", "binary",
            user_metadata={"parents": gp_uri},
        )
        parent_uri = parents_from(store, parent_meta)

        await store.put(
            "leaf", b"leaf", "binary",
            user_metadata={"parents": parent_uri},
        )

        # depth=1: leaf and its immediate parent (mid). Grandparent (gp)
        # is reachable but should be excluded by the depth boundary.
        graph = await lineage_graph(store, depth=1)
        names = set()
        for uri_str in graph:
            resolved = liminalds.LdsUri.parse(uri_str).resolve(store.layers[-1])
            names.add(resolved.name)
        assert "leaf" in names
        assert "mid" in names
        assert "gp" not in names

        # depth=2 should include the grandparent.
        graph_deep = await lineage_graph(store, depth=2)
        names_deep = set()
        for uri_str in graph_deep:
            resolved = liminalds.LdsUri.parse(uri_str).resolve(store.layers[-1])
            names_deep.add(resolved.name)
        assert "gp" in names_deep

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

        graph = await lineage_graph(store, prefix="a")
        resolved_names = set()
        for uri_str in graph:
            resolved = liminalds.LdsUri.parse(uri_str).resolve(store.layers[-1])
            resolved_names.add(resolved.name)
        assert "a/item" in resolved_names
        assert "b/item" not in resolved_names

    async def test_deleted_items_excluded(self, store):
        """Deleted items should not appear in the graph."""
        await store.put("ephemeral", b"data", "binary")
        await store.delete("ephemeral")
        await store.put("keeper", b"data", "binary")

        graph = await lineage_graph(store)
        resolved_names = set()
        for uri_str in graph:
            resolved = liminalds.LdsUri.parse(uri_str).resolve(store.layers[-1])
            resolved_names.add(resolved.name)
        assert "keeper" in resolved_names
        assert "ephemeral" not in resolved_names

    async def test_self_referential_parent(self, store):
        """An item declaring itself as its own parent should not cause an infinite loop."""
        meta = await store.put("self_ref", b"data", "binary")
        self_uri = parents_from(store, meta)
        # Overwrite with a self-referential parent.
        await store.put(
            "self_ref", b"data2", "binary",
            user_metadata={"parents": self_uri},
        )

        graph = await lineage_graph(store)
        assert len(graph) >= 1
        # Should complete without hanging.

    async def test_apparent_cycle_terminates(self, store):
        """Cross-version parent references that look cyclic terminate correctly.

        True mutual cycles are impossible with immutable versioned items:
        you can't make v1 reference something written after it. However,
        overwriting an item creates a new version that can reference an
        older version of another item, forming an apparent cycle across
        versions (cycle_a v2 → cycle_b v1 → cycle_a v1). The traversal
        must handle this without looping.
        """
        # Write A v1 (no parents).
        meta_a = await store.put("cycle_a", b"a", "binary")
        uri_a = parents_from(store, meta_a)

        # Write B v1 with A v1 as parent.
        meta_b = await store.put(
            "cycle_b", b"b", "binary",
            user_metadata={"parents": uri_a},
        )
        uri_b = parents_from(store, meta_b)

        # Overwrite A (v2) with B v1 as parent.
        # Latest versions: cycle_a v2 → cycle_b v1 → cycle_a v1 (terminal).
        await store.put(
            "cycle_a", b"a2", "binary",
            user_metadata={"parents": uri_b},
        )

        graph = await lineage_graph(store)
        # Both items should be in the graph, and it should terminate.
        names = set()
        for uri_str in graph:
            resolved = liminalds.LdsUri.parse(uri_str).resolve(store.layers[-1])
            names.add(resolved.name)
        assert "cycle_a" in names
        assert "cycle_b" in names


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
        stale = await stale_items(store, prefix="pipeline_a")
        assert len(stale) == 1
        assert "pipeline_a/result" in stale[0]["item"]
