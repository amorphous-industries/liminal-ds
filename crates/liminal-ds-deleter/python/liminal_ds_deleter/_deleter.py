from __future__ import annotations

import asyncio
from collections import defaultdict
from typing import TYPE_CHECKING, Any

from liminal_ds import LdsUri

from liminal_ds_deleter._s3 import NIL_UUID, batch_delete_s3_keys, collect_s3_keys
from liminal_ds_deleter._types import HardDeleteResult, ItemDeleteDetail

if TYPE_CHECKING:
    from liminal_ds import LiminalDS

_CHUNK_SIZE = 1008  # multiple of semaphore concurrency (16)


async def hard_delete(
    store: LiminalDS,
    target: str,
    *,
    dry_run: bool = False,
) -> HardDeleteResult:
    """Perform a hard deletion of items matching *target*.

    1. Bulk-enumerates all item versions matching *target* using
       ``list()``-based enumeration.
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
            # Live versions have 3 S3 keys (objects/, data/, metadata/)
            # unless the version has a nil UUID (only the objects/ key).
            # Deletion markers have 1 (objects/*.DELETED).
            # A new deletion marker will also be written for live items.
            s3_keys_targeted = 0
            for v in versions:
                if v["is_deleted"]:
                    s3_keys_targeted += 1
                elif v.get("id") == NIL_UUID:
                    s3_keys_targeted += 1  # objects/ key only
                else:
                    s3_keys_targeted += 3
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
                    name in logically_deleted or (not already_deleted and dry_run)
                ),
            )
        )

    if dry_run:
        result.total_s3_keys_deleted = sum(item.s3_keys_targeted for item in result.items)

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

    # list(prefix=...) returns both exact-name matches and children.
    try:
        all_versions = await store.list(
            prefix=resolved_target,
            include_deleted=True,
            fetch_metadata=fetch_metadata,
        )
    except Exception as exc:
        result.errors.append(f"list(prefix={resolved_target!r}) failed: {exc}")
        return {}

    # Group by name.
    versions_by_name: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for v in all_versions:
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

    # Process in chunks to avoid creating O(N) tasks at once.
    for i in range(0, len(names_to_delete), _CHUNK_SIZE):
        chunk = names_to_delete[i : i + _CHUNK_SIZE]
        tasks = [_delete_one(name) for name in chunk]
        chunk_results = await asyncio.gather(*tasks, return_exceptions=True)
        for entry in chunk_results:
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
                    raise RuntimeError(f"list_versions({name!r}) failed: {exc}") from exc
                return name, versions

        # Process in chunks to avoid creating O(N) tasks at once.
        deleted_list = list(logically_deleted)
        for i in range(0, len(deleted_list), _CHUNK_SIZE):
            chunk = deleted_list[i : i + _CHUNK_SIZE]
            tasks = [_get_versions(name) for name in chunk]
            chunk_results = await asyncio.gather(*tasks, return_exceptions=True)
            for entry in chunk_results:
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
