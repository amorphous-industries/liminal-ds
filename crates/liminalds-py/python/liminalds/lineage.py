"""Lineage helpers for tracking item derivation in liminal_ds.

Uses the ``user_metadata.parents`` convention: derived items declare their
inputs as a list of version-pinned ``lds://`` URIs.
"""

from __future__ import annotations

from liminalds import LdsUri

__all__ = ["parents_from", "lineage_graph", "stale_items"]


def _normalize_prefix(prefix: str | None) -> str | None:
    """Strip a trailing slash from prefix to avoid double-slash in S3 keys."""
    if prefix is not None:
        return prefix.rstrip("/") or None
    return None


def _resolve_uri_name(parsed: LdsUri, layers: list[str]) -> str | None:
    """Resolve a parsed URI to get the bare item name.

    Tries each layer in *layers* until one matches.  Returns ``None`` if the
    URI doesn't match any layer (cross-store reference).
    """
    if parsed.is_absolute:
        for layer_root in layers:
            resolved = parsed.resolve(layer_root)
            # resolve() is a no-op when bucket/prefix don't match — prefix stays None.
            if resolved.prefix is not None:
                return resolved.name
        return None
    return parsed.name


def _write_layer(store) -> str:
    """Return the store's write layer (last layer), or raise if empty."""
    layers = store.layers
    if not layers:
        raise ValueError("Store has no layers configured")
    return layers[-1]


def parents_from(store, *metadata_dicts: dict) -> list[str]:
    """Build a list of absolute parent URIs from metadata dicts.

    Each *metadata_dict* is a metadata dict as returned by ``store.get()``
    or ``store.put()``.  The store is needed to resolve the S3 bucket and
    prefix for constructing absolute URIs.

    Returns a list of ``lds://`` URI strings, one per metadata dict.
    """
    s3_root = _write_layer(store)
    uris: list[str] = []
    for meta in metadata_dicts:
        name = meta["name"]
        version = meta["version"]
        uri = LdsUri.absolute(s3_root, name, version)
        uris.append(str(uri))
    return uris


async def lineage_graph(
    store, prefix: str | None = None, depth: int | None = None
) -> dict:
    """Build a lineage DAG from ``user_metadata.parents``.

    Reads the latest version of every item in the store (or under *prefix*),
    extracts parent URIs, and returns a graph with forward and reverse edges.

    *depth* limits how many hops of the parent chain to follow.
    ``depth=None`` builds the complete graph.  ``depth=1`` includes only
    each item and its immediate parents.

    Returns a dict mapping URI strings to ``{"parents": [...], "children": [...]}``.
    """
    prefix = _normalize_prefix(prefix)
    items = await store.list(prefix)
    layers = store.layers
    # URI construction uses the write layer (last); resolution tries all layers.
    s3_root = _write_layer(store)
    latest = _latest_versions(items)

    # Build URI -> node mapping and seed with direct items.
    graph: dict[str, dict] = {}

    for meta in latest.values():
        uri_str = str(LdsUri.absolute(s3_root, meta["name"], meta["version"]))
        parents = _extract_parents(meta)
        graph[uri_str] = {"parents": list(parents), "children": []}

    # Follow parent chains to fetch metadata for non-listed parents.
    # When depth is specified, cap traversal hops to avoid fetching
    # ancestors that will be pruned by the post-processing depth limit.
    visited_uris = set(graph.keys())
    frontier = set()
    for node in graph.values():
        frontier.update(node["parents"])
    frontier -= visited_uris

    traversal_hops = 0
    max_traversal = float("inf") if depth is None else depth
    while frontier and traversal_hops < max_traversal:
        next_frontier: set[str] = set()
        for parent_uri_str in frontier:
            if parent_uri_str in graph:
                continue
            parsed = LdsUri.parse(parent_uri_str)
            if not parsed.is_versioned:
                graph[parent_uri_str] = {"parents": [], "children": []}
                continue
            item_name = _resolve_uri_name(parsed, layers)
            if item_name is None:
                # Cross-store parent — can't resolve in any layer.
                graph[parent_uri_str] = {"parents": [], "children": []}
                continue
            try:
                versions = await store.list_versions(item_name)
            except KeyError:
                graph[parent_uri_str] = {"parents": [], "children": []}
                continue
            parent_meta = next(
                (m for m in versions if m.get("version") == parsed.version),
                None,
            )
            if parent_meta is None:
                graph[parent_uri_str] = {"parents": [], "children": []}
                continue
            parent_parents = _extract_parents(parent_meta)
            graph[parent_uri_str] = {
                "parents": list(parent_parents),
                "children": [],
            }
            next_frontier.update(parent_parents)

        visited_uris.update(frontier)
        frontier = next_frontier - visited_uris
        traversal_hops += 1

    # Strip parent references that point outside the graph (cross-store URIs
    # that were not traversed).  The result is a self-contained graph where
    # every URI in a node's "parents" list is itself a key in the graph.
    for node in graph.values():
        node["parents"] = [p for p in node["parents"] if p in graph]

    # Build reverse edges (children).
    for uri_str, node in graph.items():
        for parent_uri_str in node["parents"]:
            if parent_uri_str in graph:
                graph[parent_uri_str]["children"].append(uri_str)

    # Apply depth limit by BFS from leaf nodes (items with no children).
    # depth=1 keeps leaves and their immediate parents; depth=2 adds
    # grandparents; etc.  This correctly handles same-store items where
    # all nodes come from the initial listing.
    if depth is not None:
        leaves = {uri for uri, node in graph.items() if not node["children"]}
        keep = set(leaves)
        bfs_frontier = set(leaves)
        for _ in range(depth):
            next_bfs: set[str] = set()
            for uri in bfs_frontier:
                next_bfs.update(graph[uri]["parents"])
            next_bfs -= keep
            keep.update(next_bfs)
            bfs_frontier = next_bfs
        graph = {uri: node for uri, node in graph.items() if uri in keep}
        for node in graph.values():
            node["parents"] = [p for p in node["parents"] if p in graph]
            node["children"] = [c for c in node["children"] if c in graph]

    return graph


async def stale_items(store, prefix: str | None = None) -> list[dict]:
    """Find items whose parents have newer versions than what was used.

    For each item with parents, checks whether any parent has a newer
    version.  Returns a list of dicts describing the stale relationships.
    """
    prefix = _normalize_prefix(prefix)
    items = await store.list(prefix)
    layers = store.layers
    s3_root = _write_layer(store)
    latest = _latest_versions(items)

    # Cache of latest version per item name (fetched on demand).
    latest_version_cache: dict[str, str | None] = {}
    for meta in latest.values():
        latest_version_cache[meta["name"]] = meta["version"]

    results: list[dict] = []

    for meta in latest.values():
        parents = _extract_parents(meta)
        if not parents:
            continue

        stale_parents: list[dict] = []
        for parent_uri_str in parents:
            parsed = LdsUri.parse(parent_uri_str)
            if not parsed.is_versioned:
                continue

            parent_name = _resolve_uri_name(parsed, layers)
            if parent_name is None:
                # Cross-store parent — can't check staleness.
                continue
            used_version = parsed.version

            # Look up the latest version of this parent.
            if parent_name not in latest_version_cache:
                try:
                    versions = await store.list_versions(parent_name)
                    live = [
                        v
                        for v in versions
                        if v.get("content_type", {}).get("type") != "deleted"
                    ]
                    if live:
                        live.sort(key=lambda v: v["version"])
                        latest_version_cache[parent_name] = live[-1]["version"]
                    else:
                        latest_version_cache[parent_name] = None
                except KeyError:
                    latest_version_cache[parent_name] = None

            current_latest = latest_version_cache.get(parent_name)
            if current_latest is not None and current_latest > used_version:
                stale_parents.append(
                    {
                        "parent": str(
                            LdsUri.absolute_unversioned(s3_root, parent_name)
                        ),
                        "used_version": used_version,
                        "latest_version": current_latest,
                    }
                )

        if stale_parents:
            item_uri = str(
                LdsUri.absolute(s3_root, meta["name"], meta["version"])
            )
            results.append({"item": item_uri, "stale_parents": stale_parents})

    return results


def _latest_versions(items: list[dict]) -> dict[str, dict]:
    """Return the latest non-deleted version per item name.

    LDS timestamps are fixed-width and lexicographically sortable, so
    string comparison gives chronological ordering.
    """
    latest: dict[str, dict] = {}
    for meta in items:
        if meta.get("content_type", {}).get("type") == "deleted":
            continue
        name = meta["name"]
        if name not in latest or meta["version"] > latest[name]["version"]:
            latest[name] = meta
    return latest


def _extract_parents(meta: dict) -> list[str]:
    """Extract the parents list from a metadata dict."""
    user_meta = meta.get("user_metadata", {})
    if not isinstance(user_meta, dict):
        return []
    parents = user_meta.get("parents", [])
    if not isinstance(parents, list):
        return []
    return [p for p in parents if isinstance(p, str)]
