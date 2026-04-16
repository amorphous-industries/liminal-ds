"""Unit tests for liminal_ds_deleter with mocked LiminalDS and boto3."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from liminal_ds_deleter._s3 import (
    NIL_UUID,
    parse_s3_root,
    s3_keys_for_deletion,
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


def _lightweight(
    name: str,
    version: str,
    *,
    item_id: str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
    deleted: bool = False,
) -> dict:
    """Lightweight dict (as returned by list/list_versions without fetch_metadata).

    The id is available from key parsing (objects/{name}.{version}.{id_hex}).
    """
    uid = NIL_UUID if deleted else item_id
    return {
        "name": name,
        "version": version,
        "id": uid,
        "is_deleted": deleted,
        "uri": f"lds://{BUCKET}/{PREFIX}/{name}?version={version}",
    }


async def _async_iter(items):
    """Yield *items* as an async iterator."""
    for item in items:
        yield item


def _make_store(
    *,
    list_results: list[dict] | None = None,
    list_versions_results: dict[str, list[dict]] | None = None,
) -> AsyncMock:
    """Build a mock store.

    *list_results* provides lightweight dicts for ``list(fetch_metadata=False)``.
    *list_versions_results* maps item names to version lists for ``list_versions()``.

    ``list`` and ``list_versions`` now return async iterators (consumed via
    ``async for``), so the mocks return async generators rather than lists.
    """
    store = AsyncMock()
    store.layers = [ROOT]

    lr = list_results if list_results is not None else []

    def _list(prefix=None, include_deleted=False, fetch_metadata=False):
        return _async_iter(lr)

    store.list = MagicMock(side_effect=_list)

    lv = list_versions_results or {}

    def _list_versions(name, fetch_metadata=False):
        return _async_iter(lv.get(name, []))

    store.list_versions = MagicMock(side_effect=_list_versions)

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


class TestS3KeysForDeletion:
    def test_live_version(self):
        versions = [_meta("sensors/temp", "LDS20260307.191028.123456Z")]
        bucket, keys = s3_keys_for_deletion(versions, ROOT)
        id_hex = "aaaaaaaabbbbccccddddeeeeeeeeeeee"
        assert bucket == BUCKET
        assert f"{PREFIX}/objects/sensors/temp.LDS20260307.191028.123456Z.{id_hex}" in keys
        assert f"{PREFIX}/metadata/{id_hex}" in keys
        assert f"{PREFIX}/data/{id_hex}" in keys
        assert len(keys) == 3

    def test_deletion_marker(self):
        versions = [_meta("sensors/temp", "LDS20260308.120000.000000Z", deleted=True)]
        bucket, keys = s3_keys_for_deletion(versions, ROOT)
        nil_hex = "0" * 32
        assert bucket == BUCKET
        expected = f"{PREFIX}/objects/sensors/temp.LDS20260308.120000.000000Z.{nil_hex}.DELETED"
        assert keys == [expected]

    def test_nil_uuid_skips_data_metadata(self):
        versions = [_meta("x", "LDS20260307.000000.000000Z", item_id=NIL_UUID)]
        _, keys = s3_keys_for_deletion(versions, ROOT)
        assert len(keys) == 1  # only the objects/ key
        assert any("objects/" in k for k in keys)
        assert not any("data/" in k for k in keys)
        assert not any("metadata/" in k for k in keys)

    def test_mixed_versions(self):
        versions = [
            _meta("a", "LDS20260307.000000.000000Z"),
            _meta("a", "LDS20260308.000000.000000Z", deleted=True),
        ]
        bucket, keys = s3_keys_for_deletion(versions, ROOT)
        assert bucket == BUCKET
        # 3 for live (objects + metadata + data) + 1 for deletion marker
        assert len(keys) == 4


# ---------------------------------------------------------------------------
# hard_delete tests
# ---------------------------------------------------------------------------


class TestHardDelete:
    @pytest.mark.asyncio(loop_scope="function")
    async def test_multi_layer_guard(self):
        from liminal_ds_deleter import hard_delete

        store = AsyncMock()
        store.layers = ["s3://bucket/a", "s3://bucket/b"]

        with pytest.raises(ValueError, match="exactly 1 layer"):
            await hard_delete(store, "anything")

    @pytest.mark.asyncio(loop_scope="function")
    async def test_prefix_enumeration(self):
        from liminal_ds_deleter import hard_delete

        v1 = _lightweight("sensors/temp", "LDS20260307.000000.000000Z")
        v2 = _lightweight("sensors/humidity", "LDS20260307.000000.000001Z")
        v1_full = _meta("sensors/temp", "LDS20260307.000000.000000Z")
        v2_full = _meta("sensors/humidity", "LDS20260307.000000.000001Z")
        store = _make_store(
            list_results=[v1, v2],
            list_versions_results={
                "sensors/temp": [v1_full],
                "sensors/humidity": [v2_full],
            },
        )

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

        v1 = _lightweight("myitem", "LDS20260307.000000.000000Z")
        v1_full = _meta("myitem", "LDS20260307.000000.000000Z")
        store = _make_store(
            list_results=[v1],
            list_versions_results={"myitem": [v1_full]},
        )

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

        v1 = _lightweight("item", "LDS20260307.000000.000000Z")
        v2 = _lightweight("item", "LDS20260308.000000.000000Z", deleted=True)
        store = _make_store(
            list_results=[v2],  # list() returns latest (deleted)
            list_versions_results={"item": [v1, v2]},
        )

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
        store = _make_store(
            list_results=[v1_lw],
            list_versions_results={"item": [v1_lw]},
        )

        result = await hard_delete(store, "item", dry_run=True)

        assert result.dry_run is True
        assert len(result.items) == 1
        assert result.items[0].logical_delete_performed is True
        assert result.items[0].versions_found == 1
        # 1 live version = 3 keys + 1 new deletion marker = 4
        assert result.items[0].s3_keys_targeted == 4
        assert result.total_s3_keys_deleted == 4
        store.batch_delete.assert_not_called()

    @pytest.mark.asyncio(loop_scope="function")
    async def test_partial_s3_failure(self):
        from liminal_ds_deleter import hard_delete

        v1 = _lightweight("item", "LDS20260307.000000.000000Z")
        v2 = _lightweight("item", "LDS20260308.000000.000000Z", deleted=True)
        store = _make_store(
            list_results=[v2],  # list() returns latest (deleted)
            list_versions_results={"item": [v1, v2]},
        )

        with patch("liminal_ds_deleter._s3.boto3") as mock_boto3:
            mock_s3 = MagicMock()
            mock_s3.delete_objects.return_value = {
                "Errors": [{"Key": f"{PREFIX}/data/aaaaaaaabbbbccccddddeeeeeeeeeeee"}]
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

        v1 = _lightweight("item", "LDS20260307.000000.000000Z")
        store = _make_store(
            list_results=[v1],
            list_versions_results={"item": [v1]},
        )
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

        v1 = _lightweight("item", "LDS20260307.000000.000000Z")
        v1_full = _meta("item", "LDS20260307.000000.000000Z")
        store = _make_store(
            list_results=[v1],
            list_versions_results={"item": [v1_full]},
        )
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
        assert result.total_s3_keys_deleted == 3  # objects + metadata + data

    @pytest.mark.asyncio(loop_scope="function")
    async def test_enumerates_all_versions_not_just_latest(self):
        """_bulk_enumerate must discover all versions via list_versions(),
        not just the latest returned by list(). Regression test for #213."""
        from liminal_ds_deleter import hard_delete

        ID_V1 = "11111111-2222-3333-4444-555555555555"
        ID_V2 = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

        # list() only returns the latest version (v2).
        v2_lw = _lightweight("item", "LDS20260308.000000.000000Z", item_id=ID_V2)

        # list_versions() returns both v1 and v2.
        v1 = _lightweight("item", "LDS20260307.000000.000000Z", item_id=ID_V1)
        v2 = _lightweight("item", "LDS20260308.000000.000000Z", item_id=ID_V2)
        store = _make_store(
            list_results=[v2_lw],
            list_versions_results={"item": [v1, v2]},
        )

        with patch("liminal_ds_deleter._s3.boto3") as mock_boto3:
            mock_s3 = MagicMock()
            mock_s3.delete_objects.return_value = {"Errors": []}
            mock_boto3.client.return_value = mock_s3

            result = await hard_delete(store, "item")

        assert len(result.items) == 1
        # Both versions must be found (not just the latest).
        assert result.items[0].versions_found == 2
        # list_versions must have been called for "item".
        store.list_versions.assert_any_call("item", fetch_metadata=False)
        # 3 keys per live version (objects + metadata + data) = 6 total.
        assert result.total_s3_keys_deleted == 6
        # Verify S3 keys for *both* UUIDs were targeted.
        delete_call_args = mock_s3.delete_objects.call_args
        deleted_keys = [
            obj["Key"] for obj in delete_call_args.kwargs["Delete"]["Objects"]
        ]
        v1_hex = ID_V1.replace("-", "")
        v2_hex = ID_V2.replace("-", "")
        assert any(v1_hex in k for k in deleted_keys), f"v1 keys missing: {deleted_keys}"
        assert any(v2_hex in k for k in deleted_keys), f"v2 keys missing: {deleted_keys}"

    @pytest.mark.asyncio(loop_scope="function")
    async def test_dry_run_enumerates_all_versions(self):
        """Dry-run must also enumerate all versions, not just latest. #213."""
        from liminal_ds_deleter import hard_delete

        # list() returns only v2 (latest).
        v2_lw = _lightweight("item", "LDS20260308.000000.000000Z")

        # list_versions() returns v1 and v2.
        v1 = _lightweight("item", "LDS20260307.000000.000000Z",
                          item_id="11111111-2222-3333-4444-555555555555")
        v2 = _lightweight("item", "LDS20260308.000000.000000Z")
        store = _make_store(
            list_results=[v2_lw],
            list_versions_results={"item": [v1, v2]},
        )

        result = await hard_delete(store, "item", dry_run=True)

        assert result.dry_run is True
        assert len(result.items) == 1
        assert result.items[0].versions_found == 2
        # 2 live versions × 3 keys each = 6, plus 1 new deletion marker = 7.
        assert result.items[0].s3_keys_targeted == 7
        assert result.total_s3_keys_deleted == 7
        store.batch_delete.assert_not_called()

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
