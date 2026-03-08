"""Integration tests for the liminalds Python bindings.

These tests exercise the full LiminalDS API against a real S3 bucket.
They require AWS credentials in the environment and are skipped otherwise.

Run with:
    pytest tests/test_integration.py -v
"""

import datetime
import uuid

import pytest
import pytest_asyncio

import liminalds

try:
    import pyarrow as pa
    HAS_PYARROW = True
except ImportError:
    HAS_PYARROW = False

try:
    import pandas as pd
    HAS_PANDAS = True
except ImportError:
    HAS_PANDAS = False


pytestmark = pytest.mark.asyncio(loop_scope="function")


def make_test_root() -> str:
    return f"s3://test-liminal-ds/{uuid.uuid4()}"


@pytest_asyncio.fixture
async def store():
    ds = await liminalds.LiminalDS.create([make_test_root()])
    return ds


# ---------------------------------------------------------------------------
# put / get round-trip
# ---------------------------------------------------------------------------

class TestPutGet:
    async def test_put_and_get_binary(self, store):
        meta = await store.put("my/item", b"hello world", "binary")

        assert meta["name"] == "my/item"
        assert meta["size"] == 11
        assert meta["content_type"]["type"] == "binary"
        assert meta["content_type"]["mime_type"] == "application/octet-stream"
        assert isinstance(meta["written_at"], datetime.datetime)
        assert meta["written_at"].tzinfo is not None
        assert meta["metadata_version"] == 1

        data, got_meta = await store.get("my/item")
        assert data == b"hello world"
        assert got_meta["name"] == "my/item"
        assert got_meta["version"] == meta["version"]

    async def test_put_and_get_json(self, store):
        meta = await store.put("data/record", b'{"key": "value"}', "json")
        assert meta["content_type"]["type"] == "json"

        data, _ = await store.get("data/record")
        assert data == b'{"key": "value"}'

    async def test_put_with_user_metadata(self, store):
        user_meta = {"author": "test", "priority": 1, "tags": ["a", "b"]}
        meta = await store.put("item", b"data", "binary", user_metadata=user_meta)
        assert meta["user_metadata"] == user_meta

    async def test_get_latest_returns_newest_version(self, store):
        await store.put("versioned/item", b"v1", "binary")
        await store.put("versioned/item", b"v2", "binary")

        data, _ = await store.get("versioned/item")
        assert data == b"v2"

    async def test_get_specific_version(self, store):
        meta_v1 = await store.put("v/item", b"v1", "binary")
        await store.put("v/item", b"v2", "binary")

        data, _ = await store.get("v/item", version=meta_v1["version"])
        assert data == b"v1"

    async def test_get_specific_version_as_datetime(self, store):
        meta_v1 = await store.put("v/item", b"v1", "binary")
        await store.put("v/item", b"v2", "binary")

        dt = liminalds.lds_to_datetime(meta_v1["version"])
        data, _ = await store.get("v/item", version=dt)
        assert data == b"v1"

    async def test_get_not_found_raises_key_error(self, store):
        with pytest.raises(KeyError):
            await store.get("nonexistent/item")

    async def test_put_invalid_name_raises_runtime_error(self, store):
        with pytest.raises(Exception):
            await store.put("bad.name", b"data", "binary")

    async def test_put_unknown_content_type_raises_value_error(self, store):
        with pytest.raises(ValueError):
            await store.put("item", b"data", "unknown_type")


# ---------------------------------------------------------------------------
# list
# ---------------------------------------------------------------------------

class TestList:
    async def test_list_returns_all_items(self, store):
        await store.put("a/item", b"data", "binary")
        await store.put("b/item", b"data", "binary")

        results = await store.list()
        names = [m["name"] for m in results]
        assert "a/item" in names
        assert "b/item" in names

    async def test_list_with_prefix(self, store):
        await store.put("sensors/temp", b"1", "binary")
        await store.put("sensors/humidity", b"2", "binary")
        await store.put("logs/app", b"3", "binary")

        results = await store.list(prefix="sensors")
        names = [m["name"] for m in results]
        assert all(n.startswith("sensors/") for n in names)
        assert "logs/app" not in names

    async def test_list_includes_deletion_markers(self, store):
        await store.put("item", b"data", "binary")
        await store.delete("item")

        results = await store.list()
        content_types = [m["content_type"]["type"] for m in results]
        assert "deleted" in content_types

    async def test_list_empty_store(self, store):
        results = await store.list()
        assert results == []


# ---------------------------------------------------------------------------
# list_versions
# ---------------------------------------------------------------------------

class TestListVersions:
    async def test_list_versions_ascending_order(self, store):
        await store.put("item", b"v1", "binary")
        await store.put("item", b"v2", "binary")
        await store.put("item", b"v3", "binary")

        versions = await store.list_versions("item")
        assert len(versions) == 3
        # Versions should be in ascending LDS timestamp order
        cds_versions = [v["version"] for v in versions]
        assert cds_versions == sorted(cds_versions)

    async def test_list_versions_includes_deletion_marker(self, store):
        await store.put("item", b"data", "binary")
        await store.delete("item")

        versions = await store.list_versions("item")
        assert len(versions) == 2
        assert versions[-1]["content_type"]["type"] == "deleted"


# ---------------------------------------------------------------------------
# delete
# ---------------------------------------------------------------------------

class TestDelete:
    async def test_delete_makes_get_raise_key_error(self, store):
        await store.put("item", b"data", "binary")
        await store.delete("item")

        with pytest.raises(KeyError):
            await store.get("item")

    async def test_delete_returns_none(self, store):
        await store.put("item", b"data", "binary")
        result = await store.delete("item")
        # PyO3 maps Rust () -> Python empty tuple
        assert result == () or result is None

    async def test_delete_nonexistent_is_ok(self, store):
        # Unconditional delete — no error even if item never existed
        await store.delete("ghost/item")


# ---------------------------------------------------------------------------
# put_arrow / get_arrow
# ---------------------------------------------------------------------------

@pytest.mark.skipif(not HAS_PYARROW, reason="pyarrow not installed")
class TestArrow:
    async def test_put_get_arrow_round_trip(self, store):
        batch = pa.record_batch(
            {"x": [1, 2, 3], "name": ["alice", "bob", "carol"]},
        )
        meta = await store.put_arrow("arrow/data", batch, compression="lz4")
        assert meta["content_type"]["type"] == "arrow"
        assert meta["content_type"]["compression"] == "lz4"

        result, got_meta = await store.get_arrow("arrow/data")
        assert result.equals(batch)
        assert got_meta["version"] == meta["version"]

    async def test_put_get_arrow_zstd(self, store):
        batch = pa.record_batch({"v": [10, 20]})
        meta = await store.put_arrow("arrow/zstd", batch, compression="zstd")
        assert meta["content_type"]["compression"] == "zstd"

        result, _ = await store.get_arrow("arrow/zstd")
        assert result.equals(batch)

    async def test_put_get_arrow_no_compression(self, store):
        batch = pa.record_batch({"v": [10, 20]})
        meta = await store.put_arrow("arrow/none", batch, compression="none")
        assert meta["content_type"]["compression"] == "none"

        result, _ = await store.get_arrow("arrow/none")
        assert result.equals(batch)

    async def test_get_arrow_on_non_arrow_raises(self, store):
        await store.put("json/item", b"{}", "json")
        with pytest.raises(ValueError, match="expected arrow"):
            await store.get_arrow("json/item")

    async def test_get_arrow_not_found_raises(self, store):
        with pytest.raises(KeyError):
            await store.get_arrow("nonexistent/arrow")


# ---------------------------------------------------------------------------
# put_pandas / get_pandas
# ---------------------------------------------------------------------------

@pytest.mark.skipif(not HAS_PANDAS or not HAS_PYARROW, reason="pandas/pyarrow not installed")
class TestPandas:
    async def test_put_get_pandas_round_trip(self, store):
        df = pd.DataFrame({"x": [1, 2, 3], "y": ["a", "b", "c"]})
        meta = await store.put_pandas("pandas/data", df)
        assert meta["content_type"]["type"] == "arrow"
        assert meta["content_type"]["compression"] == "lz4"

        result, got_meta = await store.get_pandas("pandas/data")
        pd.testing.assert_frame_equal(result, df)
        assert got_meta["version"] == meta["version"]

    async def test_put_pandas_preserve_index(self, store):
        df = pd.DataFrame({"x": [1, 2]}, index=pd.Index([10, 20], name="id"))
        await store.put_pandas("pandas/indexed", df, preserve_index=True)
        result, _ = await store.get_pandas("pandas/indexed")
        # pyarrow preserves the index via Arrow metadata and restores it
        assert result.index.name == "id"
        assert list(result.index) == [10, 20]

    async def test_put_pandas_no_preserve_index(self, store):
        df = pd.DataFrame({"x": [1, 2]}, index=pd.Index([10, 20], name="id"))
        await store.put_pandas("pandas/no_idx", df, preserve_index=False)
        result, _ = await store.get_pandas("pandas/no_idx")
        assert "id" not in result.columns

    async def test_get_pandas_reads_arrow_data(self, store):
        """Data written via put_arrow should be readable via get_pandas."""
        batch = pa.record_batch({"a": [1, 2], "b": [3.0, 4.0]})
        await store.put_arrow("pandas/from_arrow", batch)
        df, _ = await store.get_pandas("pandas/from_arrow")
        assert list(df.columns) == ["a", "b"]
        assert len(df) == 2

    async def test_get_pandas_on_non_arrow_raises(self, store):
        await store.put("pandas/json", b"{}", "json")
        with pytest.raises(ValueError, match="expected arrow"):
            await store.get_pandas("pandas/json")

    async def test_put_pandas_compression_zstd(self, store):
        df = pd.DataFrame({"x": range(100)})
        meta = await store.put_pandas("pandas/zstd", df, compression="zstd")
        assert meta["content_type"]["compression"] == "zstd"
        result, _ = await store.get_pandas("pandas/zstd")
        pd.testing.assert_frame_equal(result, df)
