"""Lineage helpers for tracking item derivation in liminal_ds.

Uses the ``user_metadata.parents`` convention: derived items declare their
inputs as a list of version-pinned ``lds://`` URIs.
"""

from __future__ import annotations

from liminalds import LdsUri

__all__ = ["parents_from", "lineage_graph", "stale_items"]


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


def _all_layers(stores: list) -> list[str]:
    """Collect all layer roots from all stores."""
    layers: list[str] = []
    for s in stores:
        layers.extend(s.layers)
    return layers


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


async def _resolve_uri(uri_str: str, stores: list) -> tuple[str, dict] | None:
    """Resolve a URI to (canonical_uri_str, metadata) using the given stores.

    For versioned URIs, fetches the exact version.  For unversioned URIs,
    resolves to the latest non-deleted version.  Returns ``None`` if the
    item cannot be found in any store.
    """
    parsed = LdsUri.parse(uri_str)
    all_layers = _all_layers(stores)

    for store in stores:
        item_name = _resolve_uri_name(parsed, store.layers)
        if item_name is None:
            continue

        try:
            versions = await store.list_versions(item_name)
        except KeyError:
            continue

        if parsed.is_versioned:
            meta = next(
                (m for m in versions if m.get("version") == parsed.version),
                None,
            )
            if meta is not None:
                s3_root = _write_layer(store)
                canonical = str(LdsUri.absolute(s3_root, meta["name"], meta["version"]))
                return canonical, meta
        else:
            # Unversioned: find latest non-deleted version.
            live = [
                v for v in versions
                if v.get("content_type", {}).get("type") != "deleted"
            ]
            if live:
                live.sort(key=lambda v: v["version"])
                meta = live[-1]
                s3_root = _write_layer(store)
                canonical = str(LdsUri.absolute(s3_root, meta["name"], meta["version"]))
                return canonical, meta

    return None


async def _find_latest_version(uri_str: str, stores: list) -> str | None:
    """Find the latest non-deleted version of an item across stores.

    *uri_str* can be versioned or unversioned; the version in the URI is
    ignored — we always return the latest.  Returns ``None`` if not found.
    """
    parsed = LdsUri.parse(uri_str)

    for store in stores:
        item_name = _resolve_uri_name(parsed, store.layers)
        if item_name is None:
            continue

        try:
            versions = await store.list_versions(item_name)
        except KeyError:
            continue

        live = [
            v for v in versions
            if v.get("content_type", {}).get("type") != "deleted"
        ]
        if live:
            live.sort(key=lambda v: v["version"])
            return live[-1]["version"]

    return None


async def lineage_graph(
    uri: str, stores: list, *, depth: int | None = None
) -> dict:
    """Build a lineage DAG by walking the parent chain from *uri*.

    *uri* is an ``lds://`` URI (versioned or unversioned).  If unversioned,
    the latest non-deleted version is used as the starting point.

    *stores* is a list of store instances to resolve URIs against.  Parent
    URIs may reference items in any of the provided stores.

    *depth* limits how many hops of the parent chain to follow.
    ``depth=None`` builds the complete ancestor graph.  ``depth=1`` includes
    the starting item and its immediate parents.

    Returns a dict mapping URI strings to ``{"parents": [...], "children": [...]}``.
    """
    result = await _resolve_uri(uri, stores)
    if result is None:
        return {}

    start_uri, start_meta = result
    graph: dict[str, dict] = {}

    parents = _extract_parents(start_meta)
    graph[start_uri] = {"parents": list(parents), "children": []}

    # BFS up the parent chain.
    frontier = set(parents) - {start_uri}
    visited = {start_uri}
    hops = 0
    max_hops = float("inf") if depth is None else depth

    while frontier and hops < max_hops:
        next_frontier: set[str] = set()
        for parent_uri_str in frontier:
            if parent_uri_str in graph:
                continue
            resolved = await _resolve_uri(parent_uri_str, stores)
            if resolved is None:
                # Unreachable parent — include as a leaf node.
                graph[parent_uri_str] = {"parents": [], "children": []}
                continue
            canonical, meta = resolved
            # Use canonical URI as key (may differ from parent_uri_str).
            if canonical != parent_uri_str and canonical in graph:
                # Already visited under canonical name.
                continue
            parent_parents = _extract_parents(meta)
            graph[canonical] = {"parents": list(parent_parents), "children": []}
            # If the URI in the graph differs from what was referenced,
            # add an alias so edge wiring finds it.
            if canonical != parent_uri_str:
                graph[parent_uri_str] = graph[canonical]
            next_frontier.update(parent_parents)

        visited.update(frontier)
        frontier = next_frontier - visited
        hops += 1

    # Strip parent references that point outside the graph.
    for node in graph.values():
        node["parents"] = [p for p in node["parents"] if p in graph]

    # Build reverse edges (children).
    for uri_str, node in graph.items():
        for parent_uri_str in node["parents"]:
            if parent_uri_str in graph:
                graph[parent_uri_str]["children"].append(uri_str)

    return graph


async def stale_items(uri: str, stores: list) -> list[dict]:
    """Check whether an item's parents have newer versions.

    *uri* is an ``lds://`` URI (versioned or unversioned).  If unversioned,
    the latest non-deleted version is used.

    *stores* is a list of store instances to resolve parent URIs against.

    Returns a list of dicts describing stale parent relationships::

        [{"parent": "lds://...", "used_version": "LDS...", "latest_version": "LDS..."}]

    Returns an empty list if no parents are stale.
    """
    result = await _resolve_uri(uri, stores)
    if result is None:
        return []

    _, meta = result
    parents = _extract_parents(meta)
    if not parents:
        return []

    stale_parents: list[dict] = []
    for parent_uri_str in parents:
        parsed = LdsUri.parse(parent_uri_str)
        if not parsed.is_versioned:
            continue

        used_version = parsed.version
        latest_version = await _find_latest_version(parent_uri_str, stores)
        if latest_version is not None and latest_version > used_version:
            # Build unversioned URI for the parent.
            # Resolve to find which store owns it.
            for store in stores:
                item_name = _resolve_uri_name(parsed, store.layers)
                if item_name is not None:
                    parent_label = str(
                        LdsUri.absolute_unversioned(_write_layer(store), item_name)
                    )
                    break
            else:
                parent_label = parent_uri_str

            stale_parents.append({
                "parent": parent_label,
                "used_version": used_version,
                "latest_version": latest_version,
            })

    return stale_parents


def _extract_parents(meta: dict) -> list[str]:
    """Extract the parents list from a metadata dict."""
    user_meta = meta.get("user_metadata", {})
    if not isinstance(user_meta, dict):
        return []
    parents = user_meta.get("parents", [])
    if not isinstance(parents, list):
        return []
    return [p for p in parents if isinstance(p, str)]
