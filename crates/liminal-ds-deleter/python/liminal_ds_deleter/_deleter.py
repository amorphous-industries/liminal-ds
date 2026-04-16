from __future__ import annotations

import asyncio
from collections import defaultdict
from typing import TYPE_CHECKING, Any

from liminal_ds import LdsUri

from liminal_ds_deleter._s3 import NIL_UUID, batch_delete_s3_keys, s3_keys_for_deletion
from liminal_ds_deleter._types import HardDeleteResult, ItemDeleteDetail

if TYPE_CHECKING:
    from liminal_ds import LiminalDS

_CHUNK_SIZE = 1008  # limits task creation in _physical_delete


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
    if len(store.layers) != 1:
        raise ValueError(f"hard_delete requires exactly 1 layer, got {len(store.layers)}")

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
    for name in sorted(versions_by_name):
        versions = versions_by_name[name]
        latest = versions[-1] if versions else None
        already_deleted = latest["is_deleted"] if latest else True

        if dry_run:
            # Live versions have 3 S3 keys (objects/, metadata/, data/)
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
            _, item_keys = s3_keys_for_deletion(versions, store.layers[0])
            s3_keys_targeted = len(item_keys)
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

    Uses lightweight listing without metadata fetches — the deleter
    constructs S3 keys directly from version fields.
    """
    resolved_target = target
    if target.startswith("lds://"):
        try:
            uri = LdsUri.parse(target)
            resolved_target = uri.name
        except Exception as exc:
            result.errors.append(f"Failed to parse URI {target!r}: {exc}")
            return {}

    fetch_metadata = False

    # list(prefix=...) returns only the latest version per item.  We use
    # it to discover item *names*, then call list_versions() for each
    # name to collect every version (including older ones).
    try:
        latest_entries = [
            v
            async for v in store.list(
                prefix=resolved_target,
                include_deleted=True,
                fetch_metadata=fetch_metadata,
            )
        ]
    except Exception as exc:
        result.errors.append(f"list(prefix={resolved_target!r}) failed: {exc}")
        return {}

    # Deduplicate names (list already deduplicates, but be safe).
    unique_names = list(dict.fromkeys(v["name"] for v in latest_entries))

    # Fetch all versions for each discovered name.
    sem = asyncio.Semaphore(16)

    async def _fetch_versions(name: str) -> tuple[str, list[dict[str, Any]]]:
        async with sem:
            return name, [
                v async for v in store.list_versions(name, fetch_metadata=fetch_metadata)
            ]

    tasks = [_fetch_versions(name) for name in unique_names]
    task_results = await asyncio.gather(*tasks, return_exceptions=True)

    versions_by_name: dict[str, list[dict[str, Any]]] = {}
    for entry in task_results:
        if isinstance(entry, Exception):
            result.errors.append(f"list_versions failed: {entry}")
            continue
        name, versions = entry
        # Sort ascending by version string (LDS timestamps are
        # lexicographically sortable).
        versions.sort(key=lambda v: v["version"])
        versions_by_name[name] = versions

    return versions_by_name


async def _logical_delete(
    store: LiminalDS,
    versions_by_name: dict[str, list[dict[str, Any]]],
    dry_run: bool,
    result: HardDeleteResult,
) -> set[str]:
    """Write deletion markers for items that aren't already logically deleted.

    Returns the set of item names that were logically deleted in this call.
    """
    names_to_delete: list[str] = []
    for name, versions in versions_by_name.items():
        if not versions:
            continue
        latest = versions[-1]
        if not latest["is_deleted"]:
            names_to_delete.append(name)

    if dry_run or not names_to_delete:
        return set()

    try:
        batch_result = await store.batch_delete(names=names_to_delete)
    except Exception as exc:
        result.errors.append(f"Logical delete batch failed: {exc}")
        return set()

    for name, message in batch_result["errors"]:
        result.errors.append(f"Logical delete of {name!r} failed: {message}")

    return set(batch_result["deleted"])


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
    sem = asyncio.Semaphore(16)

    # Re-fetch only items that got a new deletion marker in phase 2.
    if logically_deleted:

        async def _get_versions(name: str) -> tuple[str, list[dict[str, Any]]]:
            async with sem:
                try:
                    versions = [v async for v in store.list_versions(name)]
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

    bucket, keys = s3_keys_for_deletion(all_versions_flat, store.layers[0])
    keys_by_bucket = {bucket: keys}

    deleted_count, failed_keys = await batch_delete_s3_keys(keys_by_bucket)

    result.total_s3_keys_deleted = deleted_count
    result.total_s3_keys_failed = len(failed_keys)
    result.failed_keys = failed_keys
