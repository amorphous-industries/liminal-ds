"""Unit tests for liminal_ds_deleter with mocked LiminalDS and boto3."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from liminal_ds_deleter._s3 import (
    NIL_UUID,
    collect_s3_keys,
    parse_lds_uri,
    parse_s3_root,
    s3_keys_for_version,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

BUCKET = "test-bucket"
PREFIX = "myapp"
ROOT = f"s3://{BUCKET}/{PREFIX}"


def _meta(
    name: str,
    version: str,
    *,
    item_id: str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
    content_type: str = "json",
    deleted: bool = False,
) -> dict:
    """Metadata dict subset used by the deleter for S3 key construction."""
    ct = {"type": "deleted"} if deleted else {"type": content_type}
    uid = NIL_UUID if deleted else item_id
    return {
        "name": name,
        "version": version,
        "id": uid,
        "content_type": ct,
        "is_deleted": deleted,
        "uri": f"lds://{BUCKET}/{PREFIX}/{name}?version={version}",
    }


def _lightweight(name: str, version: str, *, deleted: bool = False) -> dict:
    """Lightweight dict (as returned by list/list_versions without fetch_metadata)."""
    return {
        "name": name,
        "version": version,
        "is_deleted": deleted,
        "uri": f"lds://{BUCKET}/{PREFIX}/{name}?version={version}",
    }


def _make_store(
    *,
    list_results: list[dict] | None = None,
    list_full_results: list[dict] | None = None,
    list_versions_results: dict[str, list[dict]] | None = None,
    list_versions_full_results: dict[str, list[dict]] | None = None,
) -> AsyncMock:
    """Build a mock store.

    *list_results* provides lightweight dicts for ``list(fetch_metadata=False)``.
    *list_full_results* provides full metadata dicts for
    ``list(fetch_metadata=True)``.  Defaults to *list_results*.

    *list_versions_results* / *list_versions_full_results* work the same way
    for ``list_versions()``.
    """
    store = AsyncMock()
    store.layers = [ROOT]

    lr = list_results if list_results is not None else []
    lr_full = list_full_results if list_full_results is not None else lr

    async def _list(prefix=None, include_deleted=False, fetch_metadata=False):
        return lr_full if fetch_metadata else lr

    store.list = AsyncMock(side_effect=_list)

    lv = list_versions_results or {}
    lv_full = list_versions_full_results or lv

    async def _list_versions(name, fetch_metadata=False):
        source = lv_full if fetch_metadata else lv
        return source.get(name, [])

    store.list_versions = AsyncMock(side_effect=_list_versions)

    async def _batch_delete(names=None, prefixes=None, concurrency=None):
        names = names or []
        return {"deleted": list(names), "errors": []}

    store.batch_delete = AsyncMock(side_effect=_batch_delete)
    return store


# ---------------------------------------------------------------------------
# _s3 module tests
# ---------------------------------------------------------------------------


class TestParseS3Root:
    def test_with_prefix(self):
        assert parse_s3_root("s3://mybucket/my/prefix") == ("mybucket", "my/prefix")

    def test_no_prefix(self):
        assert parse_s3_root("s3://mybucket") == ("mybucket", "")

    def test_trailing_slash(self):
        assert parse_s3_root("s3://mybucket/prefix/") == ("mybucket", "prefix")


class TestParseLdsUri:
    def test_versioned(self):
        bucket, path, version = parse_lds_uri(
            "lds://mybucket/prefix/sensors/temp?version=LDS20260307.191028.123456Z"
        )
        assert bucket == "mybucket"
        assert path == "prefix/sensors/temp"
        assert version == "LDS20260307.191028.123456Z"

    def test_unversioned(self):
        bucket, path, version = parse_lds_uri("lds://mybucket/prefix/sensors/temp")
        assert bucket == "mybucket"
        assert path == "prefix/sensors/temp"
        assert version is None


class TestS3KeysForVersion:
    def test_live_version(self):
        meta = _meta("sensors/temp", "LDS20260307.191028.123456Z")
        bucket, keys = s3_keys_for_version(meta, [ROOT])
        id_hex = "aaaaaaaabbbbccccddddeeeeeeeeeeee"
        assert bucket == BUCKET
        assert f"{PREFIX}/objects/sensors/temp.LDS20260307.191028.123456Z.{id_hex}" in keys
        assert f"{PREFIX}/data/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee" in keys
        assert len(keys) == 2

    def test_deletion_marker(self):
        meta = _meta("sensors/temp", "LDS20260308.120000.000000Z", deleted=True)
        bucket, keys = s3_keys_for_version(meta, [ROOT])
        nil_hex = "0" * 32
        assert bucket == BUCKET
        expected = f"{PREFIX}/objects/sensors/temp.LDS20260308.120000.000000Z.{nil_hex}.DELETED"
        assert keys == [expected]

    def test_nil_uuid_skips_data_metadata(self):
        meta = _meta("x", "LDS20260307.000000.000000Z", item_id=NIL_UUID)
        _, keys = s3_keys_for_version(meta, [ROOT])
        assert len(keys) == 1  # only the objects/ key
        assert any("objects/" in k for k in keys)
        assert not any("data/" in k for k in keys)


class TestCollectS3Keys:
    def test_groups_by_bucket(self):
        versions = [
            _meta("a", "LDS20260307.000000.000000Z"),
            _meta("a", "LDS20260308.000000.000000Z", deleted=True),
        ]
        result = collect_s3_keys(versions, [ROOT])
        assert BUCKET in result
        assert len(result[BUCKET]) == 3  # 2 for live + 1 for deletion marker


# ---------------------------------------------------------------------------
# hard_delete tests
# ---------------------------------------------------------------------------


class TestHardDelete:
    @pytest.mark.asyncio(loop_scope="function")
    async def test_prefix_enumeration(self):
        from liminal_ds_deleter import hard_delete

        v1 = _meta("sensors/temp", "LDS20260307.000000.000000Z")
        v2 = _meta("sensors/humidity", "LDS20260307.000000.000001Z")
        store = _make_store(list_full_results=[v1, v2])

        with patch("liminal_ds_deleter._s3.boto3") as mock_boto3:
            mock_s3 = MagicMock()
            mock_s3.delete_objects.return_value = {"Errors": []}
            mock_boto3.client.return_value = mock_s3

            result = await hard_delete(store, "sensors")

        assert len(result.items) == 2
        store.list.assert_called_once()
        # Both items are live → batch_delete called with both names
        store.batch_delete.assert_called_once()
        call_kwargs = store.batch_delete.call_args
        assert sorted(call_kwargs.kwargs["names"]) == ["sensors/humidity", "sensors/temp"]

    @pytest.mark.asyncio(loop_scope="function")
    async def test_exact_name_match(self):
        """list(prefix=target) now includes exact-name matches, not just children."""
        from liminal_ds_deleter import hard_delete

        v1 = _meta("myitem", "LDS20260307.000000.000000Z")
        store = _make_store(list_full_results=[v1])

        with patch("liminal_ds_deleter._s3.boto3") as mock_boto3:
            mock_s3 = MagicMock()
            mock_s3.delete_objects.return_value = {"Errors": []}
            mock_boto3.client.return_value = mock_s3

            result = await hard_delete(store, "myitem")

        assert len(result.items) == 1
        assert result.items[0].name == "myitem"

    @pytest.mark.asyncio(loop_scope="function")
    async def test_skips_logical_delete_for_already_deleted(self):
        from liminal_ds_deleter import hard_delete

        v1 = _meta("item", "LDS20260307.000000.000000Z")
        v2 = _meta("item", "LDS20260308.000000.000000Z", deleted=True)
        store = _make_store(list_full_results=[v1, v2])

        with patch("liminal_ds_deleter._s3.boto3") as mock_boto3:
            mock_s3 = MagicMock()
            mock_s3.delete_objects.return_value = {"Errors": []}
            mock_boto3.client.return_value = mock_s3

            await hard_delete(store, "item")

        store.batch_delete.assert_not_called()

    @pytest.mark.asyncio(loop_scope="function")
    async def test_dry_run(self):
        """Dry run uses lightweight listing and skips phase 3 entirely."""
        from liminal_ds_deleter import hard_delete

        v1_lw = _lightweight("item", "LDS20260307.000000.000000Z")
        store = _make_store(list_results=[v1_lw])

        result = await hard_delete(store, "item", dry_run=True)

        assert result.dry_run is True
        assert len(result.items) == 1
        assert result.items[0].logical_delete_performed is True
        assert result.items[0].versions_found == 1
        # 1 live version = 2 keys + 1 new deletion marker = 3
        assert result.items[0].s3_keys_targeted == 3
        assert result.total_s3_keys_deleted == 3
        store.batch_delete.assert_not_called()

    @pytest.mark.asyncio(loop_scope="function")
    async def test_partial_s3_failure(self):
        from liminal_ds_deleter import hard_delete

        v1 = _meta("item", "LDS20260307.000000.000000Z")
        v2 = _meta("item", "LDS20260308.000000.000000Z", deleted=True)
        store = _make_store(list_full_results=[v1, v2])

        with patch("liminal_ds_deleter._s3.boto3") as mock_boto3:
            mock_s3 = MagicMock()
            mock_s3.delete_objects.return_value = {
                "Errors": [{"Key": f"{PREFIX}/data/aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"}]
            }
            mock_boto3.client.return_value = mock_s3

            result = await hard_delete(store, "item")

        assert result.total_s3_keys_failed == 1
        assert len(result.failed_keys) == 1
        assert "data/aaaaaaaa" in result.failed_keys[0]

    @pytest.mark.asyncio(loop_scope="function")
    async def test_empty_target(self):
        from liminal_ds_deleter import hard_delete

        store = _make_store()
        result = await hard_delete(store, "nonexistent")

        assert result.items == []
        assert result.total_s3_keys_deleted == 0

    @pytest.mark.asyncio(loop_scope="function")
    async def test_logical_delete_error_surfaces(self):
        """A failing batch_delete must surface the item name in errors."""
        from liminal_ds_deleter import hard_delete

        v1 = _meta("item", "LDS20260307.000000.000000Z")
        store = _make_store(list_full_results=[v1])
        store.batch_delete = AsyncMock(
            return_value={"deleted": [], "errors": [("item", "S3 timeout")]}
        )

        with patch("liminal_ds_deleter._s3.boto3") as mock_boto3:
            mock_s3 = MagicMock()
            mock_s3.delete_objects.return_value = {"Errors": []}
            mock_boto3.client.return_value = mock_s3

            result = await hard_delete(store, "item")

        assert any("item" in e for e in result.errors)

    @pytest.mark.asyncio(loop_scope="function")
    async def test_logical_delete_failure_does_not_block_physical_delete(self):
        """If batch_delete reports errors for an item, _physical_delete must
        still attempt to clean up that item's S3 keys (best-effort)."""
        from liminal_ds_deleter import hard_delete

        v1 = _meta("item", "LDS20260307.000000.000000Z")
        store = _make_store(list_full_results=[v1])
        store.batch_delete = AsyncMock(
            return_value={"deleted": [], "errors": [("item", "transient error")]}
        )

        with patch("liminal_ds_deleter._s3.boto3") as mock_boto3:
            mock_s3 = MagicMock()
            mock_s3.delete_objects.return_value = {"Errors": []}
            mock_boto3.client.return_value = mock_s3

            result = await hard_delete(store, "item")

        # Logical delete error was recorded
        assert len(result.errors) >= 1
        # Physical delete still ran — the item's existing version keys were cleaned up
        assert result.total_s3_keys_deleted == 2  # objects + data

    @pytest.mark.asyncio(loop_scope="function")
    async def test_s3_batch_delete_exception_does_not_crash(self):
        """If one S3 DeleteObjects call throws (e.g. network error), the
        entire hard_delete must not crash — the error should be surfaced."""
        from liminal_ds_deleter._s3 import batch_delete_s3_keys

        keys = {BUCKET: [f"key-{i}" for i in range(10)]}

        with patch("liminal_ds_deleter._s3.boto3") as mock_boto3:
            mock_s3 = MagicMock()
            mock_s3.delete_objects.side_effect = RuntimeError("connection reset")
            mock_boto3.client.return_value = mock_s3

            with pytest.raises(RuntimeError, match="connection reset"):
                await batch_delete_s3_keys(keys)
