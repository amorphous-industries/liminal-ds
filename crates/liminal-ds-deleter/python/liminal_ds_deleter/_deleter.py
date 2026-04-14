from __future__ import annotations

import asyncio
from collections import defaultdict
from typing import TYPE_CHECKING, Any

from liminal_ds import LdsUri

from liminal_ds_deleter._s3 import batch_delete_s3_keys, collect_s3_keys
from liminal_ds_deleter._types import HardDeleteResult, ItemDeleteDetail

if TYPE_CHECKING:
    from liminal_ds import LiminalDS


async def hard_delete(
    store: LiminalDS,
    target: str,
    *,
    dry_run: bool = False,
) -> HardDeleteResult:
    """Perform a hard deletion of items matching *target*.

    1. Bulk-enumerates all item versions matching *target* with a single
       ``list()`` call (plus one ``list_versions()`` for exact-name match).
    2. Writes a logical deletion marker for each live item.
    3. Physically removes all associated S3 objects (index keys, data blobs,
       metadata blobs) via boto3.

    *target* may be a prefix (``"sensors"``), an exact item name
    (``"sensors/temp"``), or an ``lds://`` URI.

    When *dry_run* is ``True``, no mutations are performed and phase 3
    is skipped entirely — the result reports what *would* be deleted.
    """
    result = HardDeleteResult(target=target, dry_run=dry_run)

    # --- Phase 1: Bulk enumerate all versions ---
    versions_by_name = await _bulk_enumerate(store, target, dry_run, result)
    if not versions_by_name:
        return result

    # --- Phase 2: Logical deletion ---
    logically_deleted = await _logical_delete(
        store,
        versions_by_name,
        dry_run,
        result,
    )

    # --- Phase 3: Physical delete (skipped for dry runs) ---
    if not dry_run:
        await _physical_delete(
            store,
            versions_by_name,
            logically_deleted,
            result,
        )

    # --- Build per-item result details ---
    layer_roots: list[str] = store.layers
    for name in sorted(versions_by_name):
        versions = versions_by_name[name]
        latest = versions[-1] if versions else None
        already_deleted = latest["is_deleted"] if latest else True

        if dry_run:
            # Live versions have 3 S3 keys (objects/, data/, metadata/).
            # Deletion markers have 1 (objects/*.DELETED).
            # A new deletion marker will also be written for live items.
            deleted = sum(1 for v in versions if v["is_deleted"])
            live = len(versions) - deleted
            s3_keys_targeted = live * 3 + deleted
            if not already_deleted:
                s3_keys_targeted += 1  # the new deletion marker
        else:
            item_keys = collect_s3_keys(versions, layer_roots)
            s3_keys_targeted = sum(len(keys) for keys in item_keys.values())
        result.items.append(
            ItemDeleteDetail(
                name=name,
                versions_found=len(versions),
                s3_keys_targeted=s3_keys_targeted,
                logical_delete_performed=(
                    name in logically_deleted
                    or (not already_deleted and dry_run)
                ),
            )
        )

    if dry_run:
        result.total_s3_keys_deleted = sum(
            item.s3_keys_targeted for item in result.items
        )

    return result


async def _bulk_enumerate(
    store: LiminalDS,
    target: str,
    dry_run: bool,
    result: HardDeleteResult,
) -> dict[str, list[dict[str, Any]]]:
    """Enumerate all versions matching *target* with bulk listing.

    Returns a dict mapping item names to their version lists (sorted
    ascending by timestamp, as returned by the store).

    In dry_run mode, uses lightweight listing (no metadata fetches).
    Otherwise, fetches full metadata needed for S3 key construction.
    """
    resolved_target = target
    if target.startswith("lds://"):
        try:
            uri = LdsUri.parse(target)
            resolved_target = uri.name
        except Exception as exc:
            result.errors.append(f"Failed to parse URI {target!r}: {exc}")
            return {}

    fetch_metadata = not dry_run
    all_versions: list[dict[str, Any]] = []

    # list(prefix=...) finds items under the prefix (name starts with target/)
    try:
        items = await store.list(
            prefix=resolved_target,
            include_deleted=True,
            fetch_metadata=fetch_metadata,
        )
        all_versions.extend(items)
    except Exception as exc:
        result.errors.append(f"list(prefix={resolved_target!r}) failed: {exc}")

    # list_versions catches exact-name match (list() appends "/" so misses it)
    try:
        exact = await store.list_versions(
            resolved_target, fetch_metadata=fetch_metadata
        )
        if exact:
            all_versions.extend(exact)
    except KeyError:
        pass  # Item not found — fine, list() may have found items
    except Exception as exc:
        result.errors.append(f"list_versions({resolved_target!r}) failed: {exc}")

    # Group by name, deduplicating versions that appear in both list() and
    # list_versions() results.
    versions_by_name: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen: set[tuple[str, str]] = set()
    for v in all_versions:
        key = (v["name"], v["version"])
        if key not in seen:
            seen.add(key)
            versions_by_name[v["name"]].append(v)

    # Sort each item's versions ascending by version string (LDS timestamps
    # are lexicographically sortable).
    for versions in versions_by_name.values():
        versions.sort(key=lambda v: v["version"])

    return dict(versions_by_name)


async def _logical_delete(
    store: LiminalDS,
    versions_by_name: dict[str, list[dict[str, Any]]],
    dry_run: bool,
    result: HardDeleteResult,
) -> set[str]:
    """Write deletion markers for items that aren't already logically deleted.

    Returns the set of item names that were logically deleted in this call.
    """
    deleted_names: set[str] = set()
    sem = asyncio.Semaphore(16)

    names_to_delete: list[str] = []
    for name, versions in versions_by_name.items():
        if not versions:
            continue
        latest = versions[-1]
        if not latest["is_deleted"]:
            names_to_delete.append(name)

    if dry_run:
        return set()

    async def _delete_one(name: str) -> str | None:
        async with sem:
            try:
                await store.delete(name)
                return name
            except Exception as exc:
                raise RuntimeError(f"Logical delete of {name!r} failed: {exc}") from exc

    tasks = [_delete_one(name) for name in names_to_delete]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    for entry in results:
        if isinstance(entry, Exception):
            result.errors.append(str(entry))
        elif entry is not None:
            deleted_names.add(entry)

    return deleted_names


async def _physical_delete(
    store: LiminalDS,
    versions_by_name: dict[str, list[dict[str, Any]]],
    logically_deleted: set[str],
    result: HardDeleteResult,
) -> None:
    """Collect all S3 keys for every version of each item and delete them.

    Items that were logically deleted in phase 2 are re-fetched so the
    new deletion marker is included in the S3 key set.
    """
    layer_roots: list[str] = store.layers
    sem = asyncio.Semaphore(16)

    # Re-fetch only items that got a new deletion marker in phase 2.
    if logically_deleted:

        async def _get_versions(name: str) -> tuple[str, list[dict[str, Any]]]:
            async with sem:
                try:
                    versions = await store.list_versions(name, fetch_metadata=True)
                except Exception as exc:
                    raise RuntimeError(
                        f"list_versions({name!r}) failed: {exc}"
                    ) from exc
                return name, versions

        tasks = [_get_versions(name) for name in logically_deleted]
        all_results = await asyncio.gather(*tasks, return_exceptions=True)

        for entry in all_results:
            if isinstance(entry, Exception):
                result.errors.append(str(entry))
                continue
            name, versions = entry
            versions_by_name[name] = versions

    all_versions_flat: list[dict[str, Any]] = []
    for name in sorted(versions_by_name):
        all_versions_flat.extend(versions_by_name[name])

    keys_by_bucket = collect_s3_keys(all_versions_flat, layer_roots)

    deleted_count, failed_keys = await batch_delete_s3_keys(keys_by_bucket)

    result.total_s3_keys_deleted = deleted_count
    result.total_s3_keys_failed = len(failed_keys)
    result.failed_keys = failed_keys
