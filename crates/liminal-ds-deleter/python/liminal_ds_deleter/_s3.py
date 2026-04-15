from __future__ import annotations

import asyncio
from typing import Any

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


def _join_prefix(prefix: str, relative_key: str) -> str:
    if prefix:
        return f"{prefix}/{relative_key}"
    return relative_key


def s3_keys_for_deletion(
    versions: list[dict[str, Any]],
    layer_root: str,
) -> tuple[str, list[str]]:
    """Construct all S3 keys to delete for a list of versions.

    Takes the single layer root and returns ``(bucket, [full_s3_keys])``.
    """
    bucket, prefix = parse_s3_root(layer_root)
    keys: list[str] = []
    for v in versions:
        id_hex = v["id"].replace("-", "")
        name, version = v["name"], v["version"]
        if v["is_deleted"]:
            keys.append(_join_prefix(prefix, f"objects/{name}.{version}.{id_hex}.DELETED"))
        else:
            keys.append(_join_prefix(prefix, f"objects/{name}.{version}.{id_hex}"))
            if v["id"] != NIL_UUID:
                keys.append(_join_prefix(prefix, f"metadata/{id_hex}"))
                keys.append(_join_prefix(prefix, f"data/{id_hex}"))
    return bucket, keys


async def batch_delete_s3_keys(
    keys_by_bucket: dict[str, list[str]],
) -> tuple[int, list[str]]:
    """Delete S3 keys in batches of 1000 per bucket, concurrently.

    Returns ``(deleted_count, list_of_failed_key_urls)``.
    """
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
