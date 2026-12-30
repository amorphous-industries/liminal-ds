"""Lineage helpers for tracking item derivation chains.

Uses the ``user_metadata.parents`` convention: derived items declare their
inputs as a list of version-pinned URIs stored under the ``"parents"`` key
in ``user_metadata``. Callers SHOULD use relative, versioned URIs for same-store
parents for portability when copying the store to another root. Cross-store
parents MUST use absolute, versioned ``lds://`` URIs. Unversioned parent
references are not allowed. The store preserves parents as written, without
rewriting or normalization.

``parents_from`` returns metadata's absolute ``"uri"`` fields unchanged.
Callers must explicitly choose relative same-store references for portability.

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
