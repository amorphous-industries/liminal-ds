"""Lineage helpers for tracking item derivation chains.

Uses the ``user_metadata.parents`` convention: derived items declare their
inputs as a list of version-pinned ``lds://`` URIs stored under the
``"parents"`` key in ``user_metadata``.

For building and inspecting lineage graphs, use :func:`liminal_ds.get_lineage`
(a GIL-free Rust implementation that fetches metadata concurrently).
"""

from __future__ import annotations


def parents_from(*metadata_dicts: dict) -> list[str]:
    """Extract the ``"uri"`` field from each metadata dict.

    Returns a list of URI strings suitable for storing as
    ``user_metadata["parents"]``.

    Raises ``KeyError`` if any dict is missing the ``"uri"`` key.
    """
    return [d["uri"] for d in metadata_dicts]
