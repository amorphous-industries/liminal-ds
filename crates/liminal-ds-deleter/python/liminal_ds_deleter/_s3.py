from __future__ import annotations

import asyncio
from collections import defaultdict
from typing import Any
from urllib.parse import urlparse

import boto3

NIL_UUID = "00000000-0000-0000-0000-000000000000"


def parse_s3_root(s3_url: str) -> tuple[str, str]:
    """Parse ``s3://bucket/prefix`` into ``(bucket, prefix)``.

    The returned prefix has no trailing slash.
    """
    rest = s3_url.removeprefix("s3://")
    slash = rest.find("/")
    if slash == -1:
        return rest, ""
    return rest[:slash], rest[slash + 1 :].rstrip("/")


def parse_lds_uri(uri: str) -> tuple[str, str, str | None]:
    """Parse ``lds://bucket/path?version=...`` into ``(bucket, path, version|None)``."""
    parsed = urlparse(uri)
    bucket = parsed.netloc
    path = parsed.path.lstrip("/")
    version = None
    if parsed.query.startswith("version="):
        version = parsed.query[len("version=") :]
    return bucket, path, version


def _join_prefix(prefix: str, relative_key: str) -> str:
    if prefix:
        return f"{prefix}/{relative_key}"
    return relative_key


def s3_keys_for_version(
    version_meta: dict[str, Any],
    layer_roots: list[str],
) -> tuple[str, list[str]]:
    """Construct S3 keys to delete for a single version.

    Returns ``(bucket, [full_s3_keys])``.
    """
    uri: str = version_meta["uri"]
    name: str = version_meta["name"]
    version: str = version_meta["version"]
    item_id: str = version_meta["id"]
    is_deleted = version_meta["content_type"]["type"] == "deleted"

    bucket, path_after_bucket, _ = parse_lds_uri(uri)
    prefix = _find_prefix_for_uri(bucket, path_after_bucket, name, layer_roots)

    keys: list[str] = []
    if is_deleted:
        keys.append(_join_prefix(prefix, f"objects/{name}.{version}.DELETED"))
    else:
        keys.append(_join_prefix(prefix, f"objects/{name}.{version}"))
        if item_id != NIL_UUID:
            keys.append(_join_prefix(prefix, f"data/{item_id}"))
            keys.append(_join_prefix(prefix, f"metadata/{item_id}"))

    return bucket, keys


def _find_prefix_for_uri(
    bucket: str,
    path_after_bucket: str,
    name: str,
    layer_roots: list[str],
) -> str:
    """Determine the S3 key prefix by matching the URI against known layer roots."""
    for root in layer_roots:
        root_bucket, root_prefix = parse_s3_root(root)
        if root_bucket != bucket:
            continue
        if path_after_bucket.endswith(name):
            candidate = path_after_bucket[: -(len(name))].rstrip("/")
            if candidate == root_prefix:
                return root_prefix
    # Fallback: derive prefix from path
    if path_after_bucket.endswith(name):
        return path_after_bucket[: -(len(name))].rstrip("/")
    return ""


def collect_s3_keys(
    all_versions: list[dict[str, Any]],
    layer_roots: list[str],
) -> dict[str, list[str]]:
    """Collect S3 keys to delete, grouped by bucket."""
    keys_by_bucket: dict[str, list[str]] = defaultdict(list)
    for meta in all_versions:
        bucket, keys = s3_keys_for_version(meta, layer_roots)
        keys_by_bucket[bucket].extend(keys)
    return dict(keys_by_bucket)


async def batch_delete_s3_keys(
    keys_by_bucket: dict[str, list[str]],
    *,
    dry_run: bool = False,
) -> tuple[int, list[str]]:
    """Delete S3 keys in batches of 1000 per bucket, concurrently.

    Returns ``(deleted_count, list_of_failed_key_urls)``.
    """
    if dry_run:
        total = sum(len(keys) for keys in keys_by_bucket.values())
        return total, []

    s3 = boto3.client("s3")
    sem = asyncio.Semaphore(16)

    async def _delete_batch(
        bucket: str,
        batch: list[str],
    ) -> tuple[int, list[str]]:
        async with sem:
            objects = [{"Key": k} for k in batch]
            response = await asyncio.to_thread(
                s3.delete_objects,
                Bucket=bucket,
                Delete={"Objects": objects, "Quiet": True},
            )
            errors = response.get("Errors", [])
            batch_failed = [f"s3://{bucket}/{e['Key']}" for e in errors]
            return len(batch) - len(errors), batch_failed

    tasks = [
        _delete_batch(bucket, keys[i : i + 1000])
        for bucket, keys in keys_by_bucket.items()
        for i in range(0, len(keys), 1000)
    ]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    deleted = 0
    failed: list[str] = []
    for entry in results:
        if isinstance(entry, Exception):
            raise entry
        d, f = entry
        deleted += d
        failed.extend(f)
    return deleted, failed
