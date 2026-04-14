from __future__ import annotations

import asyncio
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

    1. Enumerates all items (and their versions) matching *target*.
    2. Writes a logical deletion marker for each live item.
    3. Physically removes all associated S3 objects (index keys, data blobs,
       metadata blobs) via boto3.

    *target* may be a prefix (``"sensors"``), an exact item name
    (``"sensors/temp"``), or an ``lds://`` URI.

    When *dry_run* is ``True``, no mutations are performed — the result
    reports what *would* be deleted.
    """
    result = HardDeleteResult(target=target, dry_run=dry_run)

    # --- Phase 1: Enumerate items ---
    item_names = await _enumerate_items(store, target, result)
    if not item_names:
        return result

    # --- Phase 2: Logical deletion (also caches versions for phase 3) ---
    logically_deleted, versions_by_name = await _logical_delete(
        store,
        item_names,
        dry_run,
        result,
    )

    # --- Phase 3: Collect S3 keys and physically delete ---
    await _physical_delete(
        store,
        item_names,
        logically_deleted,
        dry_run,
        result,
        versions_by_name,
    )

    return result


async def _enumerate_items(
    store: LiminalDS,
    target: str,
    result: HardDeleteResult,
) -> list[str]:
    """Find all unique item names matching *target*."""
    resolved_target = target
    if target.startswith("lds://"):
        try:
            uri = LdsUri.parse(target)
            resolved_target = uri.name
        except Exception as exc:
            result.errors.append(f"Failed to parse URI {target!r}: {exc}")
            return []

    names: set[str] = set()

    # list(prefix=...) finds items under the prefix (name starts with target/)
    try:
        items = await store.list(prefix=resolved_target, include_deleted=True)
        names.update(m["name"] for m in items)
    except Exception as exc:
        result.errors.append(f"list(prefix={resolved_target!r}) failed: {exc}")

    # list_versions catches exact-name match (list() appends "/" so misses it)
    try:
        versions = await store.list_versions(resolved_target)
        if versions:
            names.add(versions[0]["name"])
    except KeyError:
        pass  # Item not found — fine, list() may have found items
    except Exception as exc:
        result.errors.append(f"list_versions({resolved_target!r}) failed: {exc}")

    return sorted(names)


async def _logical_delete(
    store: LiminalDS,
    item_names: list[str],
    dry_run: bool,
    result: HardDeleteResult,
) -> tuple[set[str], dict[str, list[dict[str, Any]]]]:
    """Write deletion markers for items that aren't already logically deleted.

    Returns ``(deleted_names, versions_by_name)`` where *versions_by_name*
    caches the ``list_versions`` results so phase 3 can skip re-fetching.
    """
    deleted_names: set[str] = set()
    versions_by_name: dict[str, list[dict[str, Any]]] = {}
    sem = asyncio.Semaphore(16)

    async def _delete_one(
        name: str,
    ) -> tuple[str | None, str, list[dict[str, Any]]]:
        async with sem:
            try:
                versions = await store.list_versions(name)
                if not versions:
                    return None, name, versions
                latest = versions[-1]  # sorted ascending by timestamp
                already_deleted = latest["content_type"]["type"] == "deleted"
                if already_deleted or dry_run:
                    return None, name, versions
                await store.delete(name)
                return name, name, versions
            except Exception as exc:
                raise RuntimeError(
                    f"Logical delete of {name!r} failed: {exc}"
                ) from exc

    tasks = [_delete_one(name) for name in item_names]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    for entry in results:
        if isinstance(entry, Exception):
            result.errors.append(str(entry))
        else:
            deleted_name, name, versions = entry
            versions_by_name[name] = versions
            if deleted_name is not None:
                deleted_names.add(deleted_name)

    return deleted_names, versions_by_name


async def _physical_delete(
    store: LiminalDS,
    item_names: list[str],
    logically_deleted: set[str],
    dry_run: bool,
    result: HardDeleteResult,
    cached_versions: dict[str, list[dict[str, Any]]],
) -> None:
    """Collect all S3 keys for every version of each item and delete them.

    *cached_versions* from phase 2 is reused where possible.  Items that
    were logically deleted in phase 2 are re-fetched so the new deletion
    marker is included.
    """
    layer_roots: list[str] = store.layers
    sem = asyncio.Semaphore(16)

    # Re-fetch items whose version list changed (new deletion marker), and
    # also any items missing from the phase-2 cache so physical deletion can
    # still attempt best-effort cleanup after earlier errors.
    names_to_fetch = [
        n for n in item_names if n in logically_deleted or n not in cached_versions
    ]

    async def _get_versions(name: str) -> tuple[str, list[dict[str, Any]]]:
        async with sem:
            try:
                versions = await store.list_versions(name)
            except Exception as exc:
                raise RuntimeError(f"list_versions({name!r}) failed: {exc}") from exc
            return name, versions

    tasks = [_get_versions(name) for name in names_to_fetch]
    all_results = await asyncio.gather(*tasks, return_exceptions=True)

    versions_by_name: dict[str, list[dict[str, Any]]] = dict(cached_versions)
    for entry in all_results:
        if isinstance(entry, Exception):
            result.errors.append(str(entry))
            continue
        name, versions = entry
        versions_by_name[name] = versions

    all_versions_flat: list[dict[str, Any]] = []
    for name in item_names:
        all_versions_flat.extend(versions_by_name.get(name, []))

    keys_by_bucket = collect_s3_keys(all_versions_flat, layer_roots)

    deleted_count, failed_keys = await batch_delete_s3_keys(keys_by_bucket, dry_run=dry_run)

    result.total_s3_keys_deleted = deleted_count
    result.total_s3_keys_failed = len(failed_keys)
    result.failed_keys = failed_keys

    for name in item_names:
        versions = versions_by_name.get(name, [])
        item_keys = collect_s3_keys(versions, layer_roots)
        item_key_count = sum(len(keys) for keys in item_keys.values())

        result.items.append(
            ItemDeleteDetail(
                name=name,
                versions_found=len(versions),
                s3_keys_targeted=item_key_count,
                logical_delete_performed=name in logically_deleted,
            )
        )
