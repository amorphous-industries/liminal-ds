"""Integration tests for liminal_ds_deleter against a real S3 bucket.

These tests create orphaned tombstones — `objects/{name}.{version}.DELETED`
keys in S3 whose corresponding live-version objects/ keys, data/ blobs, and
metadata/ blobs have already been removed — and verify that liminal-ds
listing still works and that the deleter can clean them up.

Requires AWS credentials in the environment.

Run with:
    pytest tests/test_integration.py -v
"""

import uuid

import boto3
import liminal_ds
import pytest
import pytest_asyncio

from liminal_ds_deleter import hard_delete
from liminal_ds_deleter._s3 import parse_s3_root

pytestmark = pytest.mark.asyncio(loop_scope="function")

TEST_BUCKET = "test-liminal-ds"


def make_test_root() -> str:
    return f"s3://{TEST_BUCKET}/{uuid.uuid4()}"


@pytest_asyncio.fixture
async def store():
    ds = await liminal_ds.LiminalDS.create([make_test_root()])
    yield ds
    # Clean up all S3 keys under this store's prefix on teardown.
    _, prefix = parse_s3_root(ds.layers[0])
    _delete_all_under_prefix(TEST_BUCKET, prefix)


def _delete_s3_keys(bucket: str, keys: list[str]) -> None:
    s3 = boto3.client("s3")
    if not keys:
        return
    s3.delete_objects(
        Bucket=bucket, Delete={"Objects": [{"Key": k} for k in keys], "Quiet": True}
    )


def _list_s3_keys(bucket: str, prefix: str) -> list[str]:
    s3 = boto3.client("s3")
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return keys


def _delete_all_under_prefix(bucket: str, prefix: str) -> None:
    keys = _list_s3_keys(bucket, prefix)
    for i in range(0, len(keys), 1000):
        _delete_s3_keys(bucket, keys[i : i + 1000])


async def test_orphaned_tombstones(store):
    """Create 5 orphaned tombstones in a row and verify:
    1. liminal-ds list/list_versions work without error
    2. The deleter can discover and clean them up
    """
    root = store.layers[0]
    _, prefix = parse_s3_root(root)
    item_names = [f"orphan/item-{i}" for i in range(5)]

    # --- Put items, then logically delete them (creates tombstones) ---
    put_metas = []
    for name in item_names:
        meta = await store.put(name, b"payload", "binary")
        put_metas.append(meta)

    for name in item_names:
        await store.delete(name)

    # --- Physically remove everything EXCEPT the .DELETED tombstone keys ---
    # This leaves orphaned tombstones: deletion markers under objects/ with
    # no corresponding live-version objects/ key, data/ blob, or metadata/ blob.
    for name, meta in zip(item_names, put_metas):
        _delete_s3_keys(
            TEST_BUCKET,
            [
                f"{prefix}/objects/{name}.{meta['version']}",
                f"{prefix}/data/{meta['id']}",
                f"{prefix}/metadata/{meta['id']}",
            ],
        )

    # Verify only the .DELETED keys remain under objects/
    for name in item_names:
        keys = _list_s3_keys(TEST_BUCKET, f"{prefix}/objects/{name}.")
        assert len(keys) == 1 and keys[0].endswith(".DELETED"), (
            f"Expected exactly 1 .DELETED key for {name}, got {keys}"
        )

    # --- liminal-ds listing works with orphaned tombstones ---

    # Default list: orphans hidden (tombstones excluded by default)
    assert await store.list(prefix="orphan") == []

    # include_deleted: orphaned tombstones are visible
    all_items = await store.list(prefix="orphan", include_deleted=True)
    assert {m["name"] for m in all_items} == set(item_names)
    assert all(m["content_type"]["type"] == "deleted" for m in all_items)

    # list_versions: each item shows only its tombstone
    for name in item_names:
        versions = await store.list_versions(name)
        assert len(versions) == 1
        assert versions[0]["content_type"]["type"] == "deleted"

    # --- Deleter cleans up the orphaned tombstones ---
    result = await hard_delete(store, "orphan")

    assert not result.errors, f"Unexpected errors: {result.errors}"
    assert result.total_s3_keys_failed == 0
    assert result.total_s3_keys_deleted == 5  # one .DELETED key per item
    assert len(result.items) == 5

    # --- Nothing remains ---
    assert _list_s3_keys(TEST_BUCKET, f"{prefix}/objects/orphan/") == []
    assert await store.list(prefix="orphan", include_deleted=True) == []
    for name in item_names:
        assert await store.list_versions(name) == []
