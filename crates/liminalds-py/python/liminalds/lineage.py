"""Lineage helpers for tracking item derivation chains.

Uses the ``user_metadata.parents`` convention: derived items declare their
inputs as a list of version-pinned ``lds://`` URIs stored under the
``"parents"`` key in ``user_metadata``.
"""

from __future__ import annotations

from collections import deque
from typing import Optional

from liminalds._liminalds import LdsUri


def parents_from(*metadata_dicts: dict) -> list[str]:
    """Extract the ``"uri"`` field from each metadata dict.

    Returns a list of URI strings suitable for storing as
    ``user_metadata["parents"]``.

    Raises ``KeyError`` if any dict is missing the ``"uri"`` key.
    """
    return [d["uri"] for d in metadata_dicts]


def _parse_layer_root(layer_root: str) -> tuple[str, str]:
    """Parse an S3 root URL into (bucket, prefix)."""
    if layer_root.startswith("s3://"):
        rest = layer_root[len("s3://"):]
    else:
        rest = layer_root
    slash = rest.find("/")
    if slash == -1:
        return (rest, "")
    return (rest[:slash], rest[slash + 1 :])


def _resolve_store(stores: list, uri_str: str):
    """Match a URI string to a store and return (store, item_name).

    Parses the URI, then checks each store's layers to find one whose
    bucket and prefix match the URI. When multiple stores share a bucket,
    the most specific matching prefix (longest ``layer_prefix``) is
    selected. Bucket-only layers (empty prefix) are only used as a
    fallback if no more specific prefix matches.

    Raises ``ValueError`` if no store matches.
    """
    parsed = LdsUri.parse(uri_str)
    uri_bucket = parsed.bucket

    best_store = None
    best_item_name = None
    best_prefix_len = -1

    for store in stores:
        for layer_root in store.layers:
            layer_bucket, layer_prefix = _parse_layer_root(layer_root)
            if layer_bucket != uri_bucket:
                continue
            if layer_prefix:
                expected_prefix = f"{layer_prefix}/"
                if parsed.name.startswith(expected_prefix):
                    item_name = parsed.name[len(expected_prefix):]
                    if len(layer_prefix) > best_prefix_len:
                        best_store = store
                        best_item_name = item_name
                        best_prefix_len = len(layer_prefix)
            else:
                # Bucket-only layer: fallback if no prefixed match found.
                if best_prefix_len < 0:
                    best_store = store
                    best_item_name = parsed.name
                    best_prefix_len = 0

    if best_store is not None:
        return best_store, best_item_name

    all_layers = [l for s in stores for l in s.layers]
    raise ValueError(
        f"No store found for URI '{uri_str}'. "
        f"Available layers: {all_layers}"
    )


async def lineage_graph(
    uri: str,
    stores: list,
    depth: Optional[int] = None,
) -> dict:
    """Build a lineage DAG by walking the parent chain from *uri*.

    Parameters
    ----------
    uri:
        An absolute, versioned ``lds://`` URI string.
    stores:
        A list of ``LiminalDS`` instances. Each parent URI encountered
        is matched to the store whose layers include the URI's S3 root.
    depth:
        Maximum number of hops to follow. ``None`` (default) walks the
        complete ancestry. ``depth=1`` includes the item and its
        immediate parents; ``depth=2`` adds grandparents; and so on.

    Returns
    -------
    dict
        Keyed by URI string. Each value is a dict with ``"parents"``
        and ``"children"`` lists of URI strings.
    """
    graph: dict[str, dict] = {}
    # BFS queue: (uri_str, current_depth)
    queue: deque[tuple[str, int]] = deque()
    queue.append((uri, 0))

    while queue:
        current_uri, current_depth = queue.popleft()
        if current_uri in graph:
            continue

        store, item_name = _resolve_store(stores, current_uri)

        parsed = LdsUri.parse(current_uri)
        version = parsed.version

        _, meta = await store.get(item_name, version=version)
        user_meta = meta.get("user_metadata") or {}
        parent_uris = user_meta.get("parents", [])

        graph[current_uri] = {"parents": list(parent_uris), "children": []}

        if depth is None or current_depth < depth:
            for parent_uri in parent_uris:
                if parent_uri not in graph:
                    queue.append((parent_uri, current_depth + 1))

    # Back-fill children.
    for node_uri, node in graph.items():
        for parent_uri in node["parents"]:
            if parent_uri in graph:
                graph[parent_uri]["children"].append(node_uri)

    return graph


async def stale_items(
    uri: str,
    stores: list,
    depth: Optional[int] = None,
) -> list[dict]:
    """Check whether any ancestor of *uri* has a newer version available.

    Parameters
    ----------
    uri:
        An absolute, versioned ``lds://`` URI string.
    stores:
        A list of ``LiminalDS`` instances.
    depth:
        Maximum ancestry depth to check. ``None`` checks the entire
        ancestry. ``depth=1`` only checks immediate parents.

    Returns
    -------
    list[dict]
        Each entry has ``"item"`` (the URI whose parents are stale) and
        ``"stale_parents"`` (a list of dicts with ``"parent"``,
        ``"used_version"``, and ``"latest_version"``).
    """
    graph = await lineage_graph(uri, stores, depth=depth)

    # Cache latest version per (store identity, item_name) to avoid
    # redundant list_versions calls when the same parent appears in
    # multiple nodes.
    latest_cache: dict[tuple, str | None] = {}

    results = []
    for node_uri, node in graph.items():
        stale_parents = []
        for parent_uri in node["parents"]:
            # Only check parents that are within the traversed graph.
            # This respects the depth limit: parents beyond the depth
            # boundary are not in the graph and should not be checked.
            if parent_uri not in graph:
                continue

            parsed = LdsUri.parse(parent_uri)
            used_version = parsed.version
            if used_version is None:
                continue

            store, item_name = _resolve_store(stores, parent_uri)
            cache_key = (id(store), item_name)

            if cache_key not in latest_cache:
                versions = await store.list_versions(item_name)
                # Find latest non-deleted version.
                latest_version = None
                for v in reversed(versions):
                    if v["content_type"]["type"] != "deleted":
                        latest_version = v["version"]
                        break
                latest_cache[cache_key] = latest_version

            latest_version = latest_cache[cache_key]
            if latest_version is not None and latest_version > used_version:
                stale_parents.append(
                    {
                        "parent": item_name,
                        "used_version": used_version,
                        "latest_version": latest_version,
                    }
                )

        if stale_parents:
            results.append(
                {"item": node_uri, "stale_parents": stale_parents}
            )

    return results
