"""Lineage convenience functions for liminal_ds.

Uses ``user_metadata.parents`` to track which items were derived from
which other items.  All functions operate on the async ``LiminalDS``
store and return plain Python data structures.
"""

from __future__ import annotations

from liminalds import LdsUri, LiminalDS


def parents_from(store: LiminalDS, *metadata_dicts: dict) -> list[str]:
    """Build a list of absolute parent URI strings from metadata dicts.

    Each *metadata_dict* should be a metadata dict as returned by
    ``store.get()`` (or any accessor's ``get()``).  The ``name`` and
    ``version`` fields are extracted and turned into absolute URIs via
    ``store.uri()``.

    >>> corpus_df, corpus_meta = await store.get_pandas("text/corpus")
    >>> problems_df, problems_meta = await store.get_pandas("canonical/problems")
    >>> parent_uris = parents_from(store, corpus_meta, problems_meta)
    """
    uris: list[str] = []
    for meta in metadata_dicts:
        uri = store.uri(meta["name"], meta["version"])
        uris.append(str(uri))
    return uris


async def lineage_graph(
    store: LiminalDS,
    prefix: str | None = None,
    depth: int | None = None,
) -> dict[str, dict]:
    """Build the lineage DAG for items in the store.

    Returns a dict mapping absolute URI strings to
    ``{"parents": [...], "children": [...]}``.

    Parameters
    ----------
    store : LiminalDS
        The store to scan.
    prefix : str, optional
        Only include items whose names start with *prefix*.
    depth : int, optional
        Maximum number of parent-chain hops to follow.  ``None`` (default)
        builds the complete graph.  ``depth=1`` includes each item and its
        immediate parents only.
    """
    all_meta = await store.list(prefix)

    # Deduplicate: keep only the latest non-deleted version per item name.
    latest: dict[str, dict] = {}
    for meta in all_meta:
        ct = meta["content_type"]
        if isinstance(ct, dict) and ct.get("type") == "deleted":
            continue
        name = meta["name"]
        if name not in latest or meta["version"] > latest[name]["version"]:
            latest[name] = meta

    # Build initial graph nodes from latest versions.
    graph: dict[str, dict] = {}
    for meta in latest.values():
        uri_str = str(store.uri(meta["name"], meta["version"]))
        user_meta = meta.get("user_metadata") or {}
        raw_parents = user_meta.get("parents", []) if isinstance(user_meta, dict) else []
        graph[uri_str] = {"parents": list(raw_parents), "children": []}

    # Follow parent chains up to `depth` levels.
    if depth is None:
        # Ensure all referenced parents exist as nodes (even if outside prefix).
        visited = set(graph.keys())
        frontier = set()
        for node in graph.values():
            for p in node["parents"]:
                if p not in visited:
                    frontier.add(p)

        while frontier:
            next_frontier: set[str] = set()
            for parent_uri_str in frontier:
                if parent_uri_str in visited:
                    continue
                visited.add(parent_uri_str)
                parent_meta = _try_fetch_meta(store, parent_uri_str)
                if parent_meta is not None:
                    parent_meta = await parent_meta
                if parent_meta is not None:
                    user_meta = parent_meta.get("user_metadata") or {}
                    raw_parents = user_meta.get("parents", []) if isinstance(user_meta, dict) else []
                    graph[parent_uri_str] = {"parents": list(raw_parents), "children": []}
                    for p in raw_parents:
                        if p not in visited:
                            next_frontier.add(p)
                else:
                    graph[parent_uri_str] = {"parents": [], "children": []}
            frontier = next_frontier
    else:
        # Depth-limited traversal.
        visited = set(graph.keys())
        frontier = set()
        for node in graph.values():
            for p in node["parents"]:
                if p not in visited:
                    frontier.add(p)

        for _ in range(depth - 1 if depth >= 1 else 0):
            if not frontier:
                break
            next_frontier: set[str] = set()
            for parent_uri_str in frontier:
                if parent_uri_str in visited:
                    continue
                visited.add(parent_uri_str)
                parent_meta = _try_fetch_meta(store, parent_uri_str)
                if parent_meta is not None:
                    parent_meta = await parent_meta
                if parent_meta is not None:
                    user_meta = parent_meta.get("user_metadata") or {}
                    raw_parents = user_meta.get("parents", []) if isinstance(user_meta, dict) else []
                    graph[parent_uri_str] = {"parents": list(raw_parents), "children": []}
                    for p in raw_parents:
                        if p not in visited:
                            next_frontier.add(p)
                else:
                    graph[parent_uri_str] = {"parents": [], "children": []}
            frontier = next_frontier

        # Add frontier nodes (at the depth boundary) as leaf nodes with no parents.
        for parent_uri_str in frontier:
            if parent_uri_str not in graph:
                graph[parent_uri_str] = {"parents": [], "children": []}

    # Build children edges from parent edges.
    for uri_str, node in graph.items():
        for parent_uri_str in node["parents"]:
            if parent_uri_str in graph:
                graph[parent_uri_str]["children"].append(uri_str)

    return graph


async def stale_items(
    store: LiminalDS,
    prefix: str | None = None,
) -> list[dict]:
    """Find items whose parents have newer versions than what was used.

    Returns a list of dicts, each with ``"item"`` (the absolute URI of the
    stale item) and ``"stale_parents"`` (a list of dicts with ``"parent"``,
    ``"used_version"``, and ``"latest_version"``).
    """
    all_meta = await store.list(prefix)

    # Deduplicate: keep only the latest non-deleted version per item name.
    latest: dict[str, dict] = {}
    for meta in all_meta:
        ct = meta["content_type"]
        if isinstance(ct, dict) and ct.get("type") == "deleted":
            continue
        name = meta["name"]
        if name not in latest or meta["version"] > latest[name]["version"]:
            latest[name] = meta

    results: list[dict] = []
    for meta in latest.values():
        user_meta = meta.get("user_metadata") or {}
        if not isinstance(user_meta, dict):
            continue
        raw_parents = user_meta.get("parents", [])
        if not raw_parents:
            continue

        item_uri_str = str(store.uri(meta["name"], meta["version"]))
        stale_parents: list[dict] = []

        for parent_uri_str in raw_parents:
            try:
                parsed = LdsUri.parse(parent_uri_str)
            except ValueError:
                continue

            parent_name = parsed.name
            used_version = parsed.version

            if used_version is None:
                continue

            try:
                latest_uri = await store.uri_latest(parent_name)
            except KeyError:
                # Parent item was deleted or doesn't exist.
                continue

            latest_version = latest_uri.version
            if latest_version is not None and latest_version > used_version:
                stale_parents.append({
                    "parent": parent_name,
                    "used_version": used_version,
                    "latest_version": latest_version,
                })

        if stale_parents:
            results.append({
                "item": item_uri_str,
                "stale_parents": stale_parents,
            })

    return results


def _try_fetch_meta(store: LiminalDS, uri_str: str):
    """Try to fetch metadata for a URI. Returns a coroutine or None."""
    try:
        parsed = LdsUri.parse(uri_str)
    except ValueError:
        return None

    name = parsed.name
    version = parsed.version

    async def _fetch():
        try:
            _, meta = await store.get(name, version)
            return meta
        except (KeyError, RuntimeError):
            return None

    return _fetch()
