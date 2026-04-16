"""Integration tests for the liminal_ds Python bindings.

These tests exercise the full LiminalDS API against a real S3 bucket.
They require AWS credentials in the environment and are skipped otherwise.

Run with:
    pytest tests/test_integration.py -v          # sequential
    pytest tests/test_integration.py -v -n auto   # parallel (requires pytest-xdist)
"""

import asyncio
import datetime
import uuid

import pytest
import pytest_asyncio

import liminal_ds
from liminal_ds import get_lineage
from liminal_ds.lineage import parents_from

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
    ds = await liminal_ds.LiminalDS.create([make_test_root()])
    return ds


# ---------------------------------------------------------------------------
# Direct (synchronous) instantiation
# ---------------------------------------------------------------------------


class TestDirectInstantiation:
    async def test_sync_constructor_works(self):
        """LiminalDS(layers) should create a working store."""
        store = liminal_ds.LiminalDS([make_test_root()])
        meta = await store.put("sync/test", b'{"ok": true}', "json")
        assert meta["name"] == "sync/test"
        data, meta2 = await store.get("sync/test")
        assert data == {"ok": True}
        assert meta2["version"] == meta["version"]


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
        assert data == {"key": "value"}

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

        dt = liminal_ds.lds_to_datetime(meta_v1["version"])
        data, _ = await store.get("v/item", version=dt)
        assert data == b"v1"

    async def test_get_not_found_raises_key_error(self, store):
        with pytest.raises(KeyError):
            await store.get("nonexistent/item")

    async def test_put_invalid_name_raises_runtime_error(self, store):
        with pytest.raises(Exception):
            await store.put("bad.LDS.name", b"data", "binary")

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

        results = [item async for item in store.list()]
        names = [m["name"] for m in results]
        assert "a/item" in names
        assert "b/item" in names

    async def test_list_with_prefix(self, store):
        await store.put("sensors/temp", b"1", "binary")
        await store.put("sensors/humidity", b"2", "binary")
        await store.put("logs/app", b"3", "binary")

        results = [item async for item in store.list(prefix="sensors")]
        names = [m["name"] for m in results]
        assert all(n.startswith("sensors/") for n in names)
        assert "logs/app" not in names

    async def test_list_excludes_deletion_markers_by_default(self, store):
        await store.put("item", b"data", "binary")
        await store.delete("item")

        results = [item async for item in store.list()]
        assert all(not m["is_deleted"] for m in results)

    async def test_list_include_deleted(self, store):
        await store.put("item", b"data", "binary")
        await store.delete("item")

        results = [item async for item in store.list(include_deleted=True)]
        assert any(m["is_deleted"] for m in results)

    async def test_list_empty_store(self, store):
        results = [item async for item in store.list()]
        assert results == []


# ---------------------------------------------------------------------------
# list_prefixes
# ---------------------------------------------------------------------------


class TestListPrefixes:
    async def test_list_prefixes_returns_dirs_and_leaves(self, store):
        """list_prefixes streams directory prefixes (ending in /) and leaf items."""
        await store.put("alpha/item", b"data", "binary")
        await store.put("beta", b"data", "binary")

        results = [entry async for entry in store.list_prefixes()]
        dirs = [r for r in results if r.endswith("/")]
        leaves = [r for r in results if not r.endswith("/")]
        assert "alpha/" in dirs
        assert "beta" in leaves

    async def test_list_prefixes_with_prefix(self, store):
        await store.put("sensors/temp", b"1", "binary")
        await store.put("sensors/humidity", b"2", "binary")
        await store.put("logs/app", b"3", "binary")

        results = [entry async for entry in store.list_prefixes(prefix="sensors/")]
        assert "temp" in results or "sensors/temp" in results or any("temp" in r for r in results)
        assert all("logs" not in r for r in results)

    async def test_list_prefixes_empty_store(self, store):
        results = [entry async for entry in store.list_prefixes()]
        assert results == []


# ---------------------------------------------------------------------------
# get_history
# ---------------------------------------------------------------------------


class TestGetHistory:
    async def test_get_history_ascending_order(self, store):
        await store.put("item", b"v1", "binary")
        await store.put("item", b"v2", "binary")
        await store.put("item", b"v3", "binary")

        versions = [v async for v in store.get_history("item")]
        assert len(versions) == 3
        # Versions should be in ascending LDS timestamp order
        cds_versions = [v["version"] for v in versions]
        assert cds_versions == sorted(cds_versions)

    async def test_get_history_includes_deletion_marker(self, store):
        await store.put("item", b"data", "binary")
        await store.delete("item")

        # Deletion marker reuses the same (version, uuid) as the live version,
        # so dedup collapses them into one entry — the deletion marker wins.
        versions = [v async for v in store.get_history("item", include_deleted=True)]
        assert len(versions) == 1
        assert versions[0]["is_deleted"]

    async def test_get_history_excludes_deleted_by_default(self, store):
        """Default include_deleted=False should omit deletion markers."""
        await store.put("item", b"data", "binary")
        await store.delete("item")

        # Without include_deleted (defaults to False), history should be empty
        # because the only entry is a deletion marker.
        versions = [v async for v in store.get_history("item")]
        assert len(versions) == 0

    async def test_get_history_versioned_uri_raises(self, store):
        """get_history with a versioned URI should raise ValueError synchronously."""
        with pytest.raises(ValueError, match="[Vv]ersioned"):
            store.get_history("item?version=LDS20260308.143022.518734Z")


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

    async def test_delete_nonexistent_raises_key_error(self, store):
        with pytest.raises(KeyError):
            await store.delete("ghost/item")


# ---------------------------------------------------------------------------
# put_feather / get_feather
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not HAS_PYARROW, reason="pyarrow not installed")
class TestFeather:
    async def test_put_get_feather(self, store):
        batch = pa.record_batch(
            {"x": [1, 2, 3], "name": ["alice", "bob", "carol"]},
        )
        meta = await store.put_feather("feather/data", batch, compression="lz4")
        assert meta["content_type"]["type"] == "feather"
        assert meta["content_type"]["compression"] == "lz4"

        result, got_meta = await store.get_feather("feather/data")
        assert result.equals(batch)
        assert got_meta["version"] == meta["version"]

    async def test_put_get_feather_zstd(self, store):
        batch = pa.record_batch({"v": [10, 20]})
        meta = await store.put_feather("feather/zstd", batch, compression="zstd")
        assert meta["content_type"]["compression"] == "zstd"

        result, _ = await store.get_feather("feather/zstd")
        assert result.equals(batch)

    async def test_put_get_feather_no_compression(self, store):
        batch = pa.record_batch({"v": [10, 20]})
        meta = await store.put_feather("feather/none", batch, compression="none")
        assert meta["content_type"]["compression"] == "none"

        result, _ = await store.get_feather("feather/none")
        assert result.equals(batch)

    async def test_get_feather_on_non_feather_raises(self, store):
        await store.put("json/item", b"{}", "json")
        with pytest.raises(ValueError, match="expected feather"):
            await store.get_feather("json/item")

    async def test_get_feather_not_found_raises(self, store):
        with pytest.raises(KeyError):
            await store.get_feather("nonexistent/arrow")


# ---------------------------------------------------------------------------
# put_dataframe / get_dataframe
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not HAS_PANDAS or not HAS_PYARROW, reason="pandas/pyarrow not installed")
class TestDataFrame:
    async def test_put_get_dataframe(self, store):
        df = pd.DataFrame({"x": [1, 2, 3], "y": ["a", "b", "c"]})
        meta = await store.put_dataframe("pandas/data", df)
        assert meta["content_type"]["type"] == "feather"
        assert meta["content_type"]["compression"] == "lz4"

        result, got_meta = await store.get_dataframe("pandas/data")
        pd.testing.assert_frame_equal(result, df)
        assert got_meta["version"] == meta["version"]

    async def test_put_dataframe_preserve_index(self, store):
        df = pd.DataFrame({"x": [1, 2]}, index=pd.Index([10, 20], name="id"))
        await store.put_dataframe("pandas/indexed", df, preserve_index=True)
        result, _ = await store.get_dataframe("pandas/indexed")
        # pyarrow preserves the index via Arrow metadata and restores it
        assert result.index.name == "id"
        assert list(result.index) == [10, 20]

    async def test_put_dataframe_no_preserve_index(self, store):
        df = pd.DataFrame({"x": [1, 2]}, index=pd.Index([10, 20], name="id"))
        await store.put_dataframe("pandas/no_idx", df, preserve_index=False)
        result, _ = await store.get_dataframe("pandas/no_idx")
        assert "id" not in result.columns

    async def test_get_dataframe_reads_feather_data(self, store):
        """Data written via put_feather should be readable via get_dataframe."""
        batch = pa.record_batch({"a": [1, 2], "b": [3.0, 4.0]})
        await store.put_feather("pandas/from_arrow", batch)
        df, _ = await store.get_dataframe("pandas/from_arrow")
        assert list(df.columns) == ["a", "b"]
        assert len(df) == 2

    async def test_get_dataframe_on_non_feather_raises(self, store):
        await store.put("pandas/json", b"{}", "json")
        with pytest.raises(ValueError, match="expected feather"):
            await store.get_dataframe("pandas/json")

    async def test_put_dataframe_compression_zstd(self, store):
        df = pd.DataFrame({"x": range(100)})
        meta = await store.put_dataframe("pandas/zstd", df, compression="zstd")
        assert meta["content_type"]["compression"] == "zstd"
        result, _ = await store.get_dataframe("pandas/zstd")
        pd.testing.assert_frame_equal(result, df)

    async def test_put_get_multi_chunk_table(self, store):
        """Multi-chunk pyarrow Table round-trips without combine_chunks()."""
        df = pd.DataFrame(
            {"a": [1, 2, 3, 4], "b": ["w", "x", "y", "z"]},
            index=pd.Index([10, 20, 30, 40], name="id"),
        )
        # Build a chunked Table (2 chunks of 2 rows each)
        table = pa.Table.from_pandas(df, preserve_index=True)
        chunk1 = table.slice(0, 2)
        chunk2 = table.slice(2, 2)
        chunked = pa.concat_tables([chunk1, chunk2])
        assert chunked.column("a").num_chunks == 2  # sanity: actually chunked

        await store.put_feather("pandas/chunked", chunked)
        result, _ = await store.get_dataframe("pandas/chunked")
        pd.testing.assert_frame_equal(result, df)


# ---------------------------------------------------------------------------
# JSON methods: store.put_json() / store.get_json()
# ---------------------------------------------------------------------------


class TestJsonMethods:
    async def test_put_get_round_trip(self, store):
        meta = await store.put_json("config/settings", {"key": "value", "count": 42})
        assert meta["content_type"]["type"] == "json"
        assert meta["name"] == "config/settings"

        data, got_meta = await store.get_json("config/settings")
        assert data == {"key": "value", "count": 42}
        assert got_meta["version"] == meta["version"]

    async def test_get_specific_version(self, store):
        meta_v1 = await store.put_json("config/versioned", {"v": 1})
        await store.put_json("config/versioned", {"v": 2})

        data, _ = await store.get_json("config/versioned", version=meta_v1["version"])
        assert data == {"v": 1}

    async def test_get_not_found_raises(self, store):
        with pytest.raises(KeyError):
            await store.get_json("nonexistent/item")

    async def test_get_wrong_type_raises(self, store):
        await store.put("typed/binary_item", b"hello", "binary")
        with pytest.raises(ValueError, match="expected json"):
            await store.get_json("typed/binary_item")

    async def test_get_history(self, store):
        await store.put_json("config/multi", {"v": 1})
        await store.put_json("config/multi", {"v": 2})

        versions = [v async for v in store.get_history("config/multi")]
        assert len(versions) == 2
        v_strs = [v["version"] for v in versions]
        assert v_strs == sorted(v_strs)

    async def test_delete(self, store):
        await store.put_json("config/deletable", {"v": 1})
        await store.delete("config/deletable")

        with pytest.raises(KeyError):
            await store.get_json("config/deletable")

    async def test_user_metadata(self, store):
        meta = await store.put_json("config/meta", {"data": True}, user_metadata={"author": "test"})
        assert meta["user_metadata"] == {"author": "test"}


# ---------------------------------------------------------------------------
# Feather methods: store.put_feather() / store.get_feather()
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not HAS_PYARROW, reason="pyarrow not installed")
class TestFeatherMethods:
    async def test_put_get_round_trip(self, store):
        batch = pa.record_batch({"x": [1, 2, 3]})
        meta = await store.put_feather("typed/arrow_data", batch)
        assert meta["content_type"]["type"] == "feather"
        assert meta["content_type"]["compression"] == "lz4"

        result, got_meta = await store.get_feather("typed/arrow_data")
        assert result.equals(batch)
        assert got_meta["version"] == meta["version"]

    async def test_custom_compression(self, store):
        batch = pa.record_batch({"v": [10, 20]})
        meta = await store.put_feather("typed/arrow_zstd", batch, compression="zstd")
        assert meta["content_type"]["compression"] == "zstd"

        result, _ = await store.get_feather("typed/arrow_zstd")
        assert result.equals(batch)

    async def test_get_wrong_type_raises(self, store):
        await store.put("typed/json_for_arrow", b"{}", "json")
        with pytest.raises(ValueError, match="expected feather"):
            await store.get_feather("typed/json_for_arrow")

    async def test_get_history_and_delete(self, store):
        batch = pa.record_batch({"x": [1]})
        await store.put_feather("typed/arrow_versions", batch)
        await store.put_feather("typed/arrow_versions", batch)

        versions = [v async for v in store.get_history("typed/arrow_versions")]
        assert len(versions) == 2

        await store.delete("typed/arrow_versions")
        with pytest.raises(KeyError):
            await store.get_feather("typed/arrow_versions")


@pytest.mark.skipif(not HAS_PANDAS or not HAS_PYARROW, reason="pandas/pyarrow not installed")
class TestFeatherDataFrameMethods:
    async def test_put_get_dataframe(self, store):
        df = pd.DataFrame({"x": [1, 2, 3], "y": ["a", "b", "c"]})

        meta = await store.put_dataframe("typed/pandas_data", df)
        assert meta["content_type"]["type"] == "feather"

        result, got_meta = await store.get_dataframe("typed/pandas_data")
        pd.testing.assert_frame_equal(result, df)
        assert got_meta["version"] == meta["version"]

    async def test_preserve_index(self, store):
        df = pd.DataFrame({"x": [1, 2]}, index=pd.Index([10, 20], name="id"))

        await store.put_dataframe("typed/pandas_idx", df, preserve_index=True)
        result, _ = await store.get_dataframe("typed/pandas_idx")
        assert result.index.name == "id"
        assert list(result.index) == [10, 20]

    async def test_interop_feather_dataframe(self, store):
        """Data written via put_feather() should be readable via get_dataframe()."""
        batch = pa.record_batch({"a": [1, 2], "b": [3.0, 4.0]})
        await store.put_feather("typed/arrow_to_pandas", batch)

        df, _ = await store.get_dataframe("typed/arrow_to_pandas")
        assert list(df.columns) == ["a", "b"]
        assert len(df) == 2


# ---------------------------------------------------------------------------
# Binary methods: store.put() / store.get() with "binary" content type
# ---------------------------------------------------------------------------


class TestBinaryMethods:
    async def test_put_get_round_trip(self, store):
        meta = await store.put("typed/bin_data", b"hello world", "binary")
        assert meta["content_type"]["type"] == "binary"
        assert meta["content_type"]["mime_type"] == "application/octet-stream"

        data, got_meta = await store.get("typed/bin_data")
        assert data == b"hello world"
        assert got_meta["version"] == meta["version"]

    async def test_custom_mime_type(self, store):
        meta = await store.put("typed/pdf", b"%PDF-1.4", "binary", mime_type="application/pdf")
        assert meta["content_type"]["mime_type"] == "application/pdf"

    async def test_get_history_and_delete(self, store):
        await store.put("typed/bin_versions", b"v1", "binary")
        await store.put("typed/bin_versions", b"v2", "binary")

        versions = [v async for v in store.get_history("typed/bin_versions")]
        assert len(versions) == 2

        await store.delete("typed/bin_versions")
        with pytest.raises(KeyError):
            await store.get("typed/bin_versions")

    async def test_user_metadata(self, store):
        meta = await store.put(
            "typed/bin_meta", b"data", "binary", user_metadata={"source": "test"}
        )
        assert meta["user_metadata"] == {"source": "test"}


# ---------------------------------------------------------------------------
# put() with Python objects (auto-serialization)
# ---------------------------------------------------------------------------


class TestPutAutoSerialization:
    async def test_put_json_object(self, store):
        """put() with content_type='json' and a Python dict auto-serializes."""
        obj = {"temp": 23.5, "tags": ["a", "b"]}
        meta = await store.put("auto/json_dict", obj, "json")
        assert meta["content_type"]["type"] == "json"

        data, _ = await store.get("auto/json_dict")
        assert data == obj

    async def test_put_json_list(self, store):
        """put() with content_type='json' and a Python list auto-serializes."""
        obj = [1, 2, 3]
        meta = await store.put("auto/json_list", obj, "json")
        assert meta["content_type"]["type"] == "json"

        data, _ = await store.get("auto/json_list")
        assert data == obj

    async def test_put_json_bytes_passthrough(self, store):
        """put() with content_type='json' and bytes stores directly (backwards compat)."""
        meta = await store.put("auto/json_bytes", b'{"raw": true}', "json")
        assert meta["content_type"]["type"] == "json"

        data, _ = await store.get("auto/json_bytes")
        assert data == {"raw": True}

    @pytest.mark.skipif(not HAS_PYARROW, reason="pyarrow not installed")
    async def test_put_feather_recordbatch(self, store):
        """put() with content_type='feather' and a RecordBatch auto-serializes."""
        batch = pa.record_batch({"x": [1, 2, 3], "y": [4.0, 5.0, 6.0]})
        meta = await store.put("auto/feather_rb", batch, "feather")
        assert meta["content_type"]["type"] == "feather"

        got_batch, _ = await store.get("auto/feather_rb")
        assert got_batch.num_rows == 3
        assert got_batch.column_names == ["x", "y"]

    @pytest.mark.skipif(not HAS_PYARROW or not HAS_PANDAS, reason="pyarrow/pandas not installed")
    async def test_put_feather_dataframe(self, store):
        """put() with content_type='feather' and a DataFrame auto-serializes."""
        df = pd.DataFrame({"a": [10, 20], "b": [0.1, 0.2]})
        meta = await store.put("auto/feather_df", df, "feather")
        assert meta["content_type"]["type"] == "feather"

        got_batch, _ = await store.get("auto/feather_df")
        assert got_batch.num_rows == 2

    async def test_put_binary_requires_bytes(self, store):
        """put() with content_type='binary' rejects non-bytes data."""
        with pytest.raises((TypeError, ValueError)):
            await store.put("auto/bad_binary", {"not": "bytes"}, "binary")


# ---------------------------------------------------------------------------
# get() auto-deserialization
# ---------------------------------------------------------------------------


class TestGetAutoDeserialization:
    async def test_get_binary_returns_bytes(self, store):
        await store.put("deser/bin", b"\x00\x01\x02", "binary")
        data, meta = await store.get("deser/bin")
        assert isinstance(data, bytes)
        assert data == b"\x00\x01\x02"

    async def test_get_json_returns_object(self, store):
        await store.put_json("deser/json", {"key": "value"})
        data, meta = await store.get("deser/json")
        assert data == {"key": "value"}
        assert isinstance(data, dict)

    @pytest.mark.skipif(not HAS_PYARROW, reason="pyarrow not installed")
    async def test_get_feather_returns_recordbatch(self, store):
        batch = pa.record_batch({"x": [1, 2, 3]})
        await store.put_feather("deser/feather", batch)
        data, meta = await store.get("deser/feather")
        assert data.num_rows == 3
        assert data.column_names == ["x"]


# ---------------------------------------------------------------------------
# Metadata URI injection
# ---------------------------------------------------------------------------


class TestMetadataUri:
    """Verify the 'uri' field in metadata dicts."""

    async def test_put_returns_uri(self, store):
        meta = await store.put("items/foo", b"data", "binary")
        assert "uri" in meta
        assert meta["uri"].startswith("lds://")
        assert "items/foo" in meta["uri"]
        assert f"?version={meta['version']}" in meta["uri"]

    async def test_get_returns_uri(self, store):
        put_meta = await store.put("items/foo", b"data", "binary")
        _, got_meta = await store.get("items/foo")
        assert "uri" in got_meta
        assert got_meta["uri"] == put_meta["uri"]

    async def test_list_returns_uri(self, store):
        await store.put("items/foo", b"data", "binary")
        items = [item async for item in store.list()]
        assert all("uri" in m for m in items)
        assert all(m["uri"].startswith("lds://") for m in items)

    async def test_get_history_returns_uri(self, store):
        await store.put("items/foo", b"v1", "binary")
        await store.put("items/foo", b"v2", "binary")
        versions = [v async for v in store.get_history("items/foo")]
        assert all("uri" in m for m in versions)
        # Each version should have a distinct URI
        uris = [m["uri"] for m in versions]
        assert len(set(uris)) == len(uris)

    async def test_uri_round_trips_through_parse(self, store):
        meta = await store.put("items/foo", b"data", "binary")
        parsed = liminal_ds.LdsUri.parse(meta["uri"])
        assert parsed.is_absolute is True
        assert parsed.is_versioned is True

    async def test_put_json_returns_uri(self, store):
        meta = await store.put_json("items/j", {"key": "val"})
        assert "uri" in meta
        assert meta["uri"].startswith("lds://")

        data, got_meta = await store.get_json("items/j")
        assert "uri" in got_meta
        assert got_meta["uri"] == meta["uri"]

    async def test_put_binary_returns_uri(self, store):
        meta = await store.put("items/b", b"data", "binary")
        assert "uri" in meta
        assert meta["uri"].startswith("lds://")

        data, got_meta = await store.get("items/b")
        assert "uri" in got_meta
        assert got_meta["uri"] == meta["uri"]

    @pytest.mark.skipif(not HAS_PYARROW, reason="pyarrow not installed")
    async def test_put_feather_returns_uri(self, store):
        batch = pa.record_batch({"x": [1, 2, 3]})
        meta = await store.put_feather("items/a", batch)
        assert "uri" in meta
        assert meta["uri"].startswith("lds://")

        result, got_meta = await store.get_feather("items/a")
        assert "uri" in got_meta
        assert got_meta["uri"] == meta["uri"]


# ---------------------------------------------------------------------------
# URI validation
# ---------------------------------------------------------------------------


class TestUriValidation:
    async def test_put_json_with_absolute_uri(self, store):
        """put_json should accept an absolute lds:// URI matching the write layer."""
        meta = await store.put_json("uri_test/abs_write", {"v": 1})
        uri = meta["uri"]
        # Strip the version query param to get an unversioned absolute URI.
        abs_uri = uri.split("?")[0]

        meta2 = await store.put_json(abs_uri, {"v": 2})
        assert meta2["name"] == "uri_test/abs_write"

    async def test_get_json_with_absolute_uri(self, store):
        """get_json should accept an absolute lds:// URI."""
        meta = await store.put_json("uri_test/abs_read", {"v": 1})
        abs_uri = meta["uri"].split("?")[0]

        data, got_meta = await store.get_json(abs_uri)
        assert data == {"v": 1}

    async def test_put_json_versioned_uri_raises(self, store):
        """put_json with a versioned URI should raise ValueError."""
        with pytest.raises(ValueError, match="[Vv]ersioned"):
            await store.put_json(
                "uri_test/no_version?version=LDS20260308.143022.518734Z",
                {"v": 1},
            )

    async def test_put_json_wrong_scheme_raises(self, store):
        """put_json with a non-lds:// scheme should raise ValueError."""
        with pytest.raises(ValueError, match="lds://"):
            await store.put_json("s3://bucket/prefix/name", {"v": 1})

    async def test_get_json_wrong_layer_uri_raises(self, store):
        """get_json with an absolute URI that doesn't match any layer should raise ValueError."""
        with pytest.raises(ValueError, match="does not match"):
            await store.get_json("lds://nonexistent-bucket/prefix/name")

    async def test_delete_versioned_uri_targets_version(self, store):
        """delete with a versioned URI should target that specific version."""
        # The item doesn't exist, so we expect ItemNotFound (KeyError), not ValueError.
        with pytest.raises(KeyError):
            await store.delete("uri_test/x?version=LDS20260308.143022.518734Z")


# ---------------------------------------------------------------------------
# Lineage helpers
# ---------------------------------------------------------------------------


class TestLineage:
    async def test_parents_from_with_real_metadata(self, store):
        meta1 = await store.put("data/a", b"aaa", "binary")
        meta2 = await store.put("data/b", b"bbb", "binary")
        uris = parents_from(meta1, meta2)
        assert len(uris) == 2
        assert uris[0] == meta1["uri"]
        assert uris[1] == meta2["uri"]

    async def test_get_lineage_single_item_no_parents(self, store):
        meta = await store.put("root/item", b"data", "binary")
        graph = await get_lineage([store], meta["uri"])
        assert meta["uri"] in graph
        assert graph[meta["uri"]]["parents"] == []
        assert graph[meta["uri"]]["children"] == []
        assert graph[meta["uri"]]["metadata"]["name"] == "root/item"

    async def test_get_lineage_with_parents(self, store):
        parent_meta = await store.put("raw/corpus", b"corpus", "binary")
        child_meta = await store.put(
            "derived/features",
            b"features",
            "binary",
            user_metadata={"parents": parents_from(parent_meta)},
        )

        graph = await get_lineage([store], child_meta["uri"])

        # Child should list parent
        assert graph[child_meta["uri"]]["parents"] == [parent_meta["uri"]]
        # Parent should list child
        assert graph[parent_meta["uri"]]["children"] == [child_meta["uri"]]
        # Parent is a root node
        assert graph[parent_meta["uri"]]["parents"] == []
        # latest_version is None when check_fresh is False (default)
        assert graph[child_meta["uri"]]["latest_version"] is None
        assert_all_uris_versioned(graph)

    async def test_get_lineage_depth_limit(self, store):
        grandparent = await store.put("level/0", b"gp", "binary")
        parent = await store.put(
            "level/1",
            b"p",
            "binary",
            user_metadata={"parents": parents_from(grandparent)},
        )
        child = await store.put(
            "level/2",
            b"c",
            "binary",
            user_metadata={"parents": parents_from(parent)},
        )

        # depth=1: child + immediate parent only
        graph = await get_lineage([store], child["uri"], depth=1)
        assert child["uri"] in graph
        assert parent["uri"] in graph
        assert grandparent["uri"] not in graph

        # depth=None: full ancestry
        full_graph = await get_lineage([store], child["uri"])
        assert grandparent["uri"] in full_graph
        assert_all_uris_versioned(full_graph)

    async def test_get_lineage_multiple_parents(self, store):
        p1 = await store.put("input/a", b"a", "binary")
        p2 = await store.put("input/b", b"b", "binary")
        child = await store.put(
            "output/merged",
            b"merged",
            "binary",
            user_metadata={"parents": parents_from(p1, p2)},
        )

        graph = await get_lineage([store], child["uri"])
        assert set(graph[child["uri"]]["parents"]) == {p1["uri"], p2["uri"]}
        assert graph[p1["uri"]]["children"] == [child["uri"]]
        assert graph[p2["uri"]]["children"] == [child["uri"]]
        assert_all_uris_versioned(graph)

    async def test_check_fresh_no_staleness(self, store):
        parent = await store.put("stable/input", b"data", "binary")
        child = await store.put(
            "stable/output",
            b"result",
            "binary",
            user_metadata={"parents": parents_from(parent)},
        )

        graph = await get_lineage([store], child["uri"], check_fresh=True)
        # Parent is fresh: version == latest_version
        node = graph[parent["uri"]]
        assert node["latest_version"] == parent["version"]
        assert_all_uris_versioned(graph)

    async def test_check_fresh_detects_updated_parent(self, store):
        parent_v1 = await store.put("changing/input", b"v1", "binary")
        child = await store.put(
            "derived/output",
            b"result",
            "binary",
            user_metadata={"parents": parents_from(parent_v1)},
        )

        # Update the parent — now the child's reference is stale
        parent_v2 = await store.put("changing/input", b"v2", "binary")

        graph = await get_lineage([store], child["uri"], check_fresh=True)
        node = graph[parent_v1["uri"]]
        assert node["metadata"]["version"] == parent_v1["version"]
        assert node["latest_version"] == parent_v2["version"]
        assert node["latest_version"] != node["metadata"]["version"]

    async def test_check_fresh_depth_limit(self, store):
        grandparent = await store.put("stale/gp", b"gp", "binary")
        parent = await store.put(
            "stale/p",
            b"p",
            "binary",
            user_metadata={"parents": parents_from(grandparent)},
        )
        child = await store.put(
            "stale/c",
            b"c",
            "binary",
            user_metadata={"parents": parents_from(parent)},
        )

        # Update grandparent
        gp_v2 = await store.put("stale/gp", b"gp_v2", "binary")

        # depth=1: grandparent not in graph, can't detect its staleness
        graph_shallow = await get_lineage([store], child["uri"], depth=1, check_fresh=True)
        assert grandparent["uri"] not in graph_shallow

        # depth=None: finds the stale grandparent
        graph_deep = await get_lineage([store], child["uri"], check_fresh=True)
        gp_node = graph_deep[grandparent["uri"]]
        assert gp_node["latest_version"] == gp_v2["version"]
        assert gp_node["latest_version"] != gp_node["metadata"]["version"]

    async def test_cross_store_lineage(self):
        """Two stores with different S3 roots, items referencing each other."""
        store_a = await liminal_ds.LiminalDS.create([make_test_root()])
        store_b = await liminal_ds.LiminalDS.create([make_test_root()])

        parent = await store_a.put("shared/input", b"data", "binary")
        child = await store_b.put(
            "local/output",
            b"result",
            "binary",
            user_metadata={"parents": parents_from(parent)},
        )

        graph = await get_lineage([store_a, store_b], child["uri"])
        assert child["uri"] in graph
        assert parent["uri"] in graph
        assert graph[child["uri"]]["parents"] == [parent["uri"]]
        assert graph[parent["uri"]]["children"] == [child["uri"]]
        assert_all_uris_versioned(graph)

    async def test_get_lineage_null_user_metadata(self, store):
        """Items with no user_metadata (None in the dict) must not crash."""
        meta = await store.put("null_meta/item", b"data", "binary")
        graph = await get_lineage([store], meta["uri"])
        assert graph[meta["uri"]]["parents"] == []

    async def test_get_lineage_unversioned_seed(self, store):
        """An unversioned seed URI should resolve to the latest version."""
        meta_v1 = await store.put("unver/seed", b"v1", "binary")
        meta_v2 = await store.put("unver/seed", b"v2", "binary")
        unversioned_uri = meta_v2["uri"].split("?")[0]

        graph = await get_lineage([store], unversioned_uri)
        assert meta_v2["uri"] in graph
        assert meta_v1["uri"] not in graph
        assert_all_uris_versioned(graph)

    async def test_get_lineage_bare_name(self, store):
        """Bare item name (no lds:// prefix) resolves to the item."""
        parent = await store.put("bare/parent", b"p", "binary")
        child = await store.put(
            "bare/child",
            b"c",
            "binary",
            user_metadata={"parents": parents_from(parent)},
        )

        # Use bare name instead of full URI.
        graph = await get_lineage([store], "bare/child")
        assert child["uri"] in graph
        assert parent["uri"] in graph
        assert_all_uris_versioned(graph)

    async def test_get_lineage_bare_name_with_version(self, store):
        """Bare name + explicit version kwarg pins to specific version."""
        meta_v1 = await store.put("barever/item", b"v1", "binary")
        meta_v2 = await store.put("barever/item", b"v2", "binary")

        graph = await get_lineage([store], "barever/item", version=meta_v1["version"])
        assert meta_v1["uri"] in graph
        assert meta_v2["uri"] not in graph

    async def test_check_fresh_cross_store_same_item_name(self):
        """check_fresh must not confuse items with the same name in different stores."""
        store_a = await liminal_ds.LiminalDS.create([make_test_root()])
        store_b = await liminal_ds.LiminalDS.create([make_test_root()])

        # Both stores have an item called "shared/data"
        parent_a = await store_a.put("shared/data", b"a_v1", "binary")
        parent_b = await store_b.put("shared/data", b"b_v1", "binary")

        # Child depends on BOTH parents (same item name, different stores)
        child = await store_b.put(
            "derived/output",
            b"result",
            "binary",
            user_metadata={"parents": parents_from(parent_a, parent_b)},
        )

        # Update only store_a's "shared/data" — store_b's is unchanged
        parent_a_v2 = await store_a.put("shared/data", b"a_v2", "binary")

        graph = await get_lineage([store_a, store_b], child["uri"], check_fresh=True)
        # store_a's parent should be stale
        node_a = graph[parent_a["uri"]]
        assert node_a["latest_version"] == parent_a_v2["version"]
        assert node_a["latest_version"] != node_a["metadata"]["version"]
        # store_b's parent should be fresh
        node_b = graph[parent_b["uri"]]
        assert node_b["latest_version"] == parent_b["version"]

    async def test_overlapping_prefix_resolves_to_longest_match(self):
        """Two stores with overlapping prefixes in the same bucket.

        store_short has layer s3://bucket/app, store_long has s3://bucket/app/data.
        A parent URI under /app/data must resolve to store_long regardless of
        the order stores are passed in.
        """
        bucket = f"test-liminal-ds/lineage-overlap/{uuid.uuid4()}"
        store_short = await liminal_ds.LiminalDS.create([f"s3://{bucket}/app"])
        store_long = await liminal_ds.LiminalDS.create([f"s3://{bucket}/app/data"])

        parent = await store_long.put("items/parent", b"p", "binary")
        child = await store_short.put(
            "items/child",
            b"c",
            "binary",
            user_metadata={"parents": parents_from(parent)},
        )

        # stores passed in short-first order
        graph = await get_lineage([store_short, store_long], child["uri"])
        assert parent["uri"] in graph
        assert child["uri"] in graph

        # stores passed in long-first order — same result
        graph2 = await get_lineage([store_long, store_short], child["uri"])
        assert parent["uri"] in graph2
        assert child["uri"] in graph2

    async def test_get_lineage_rejects_zero_concurrency(self, store):
        with pytest.raises(ValueError, match="concurrency.*must be >= 1"):
            await get_lineage([store], "any/item", concurrency=0)


# ---------------------------------------------------------------------------
# Parent URI validation
# ---------------------------------------------------------------------------


def assert_all_uris_versioned(graph):
    """Every key, parent, and child URI must be absolute + versioned."""
    for uri_key, node in graph.items():
        parsed = liminal_ds.LdsUri.parse(uri_key)
        assert parsed.is_absolute, f"graph key not absolute: {uri_key}"
        assert parsed.is_versioned, f"graph key not versioned: {uri_key}"
        for p in node["parents"]:
            pp = liminal_ds.LdsUri.parse(p)
            assert pp.is_absolute, f"parent not absolute: {p}"
            assert pp.is_versioned, f"parent not versioned: {p}"
        for c in node["children"]:
            cp = liminal_ds.LdsUri.parse(c)
            assert cp.is_absolute, f"child not absolute: {c}"
            assert cp.is_versioned, f"child not versioned: {c}"


class TestParentValidation:
    async def test_put_rejects_unversioned_parent(self, store):
        with pytest.raises(ValueError, match="[Ii]nvalid parent URI"):
            await store.put(
                "val/child",
                b"data",
                "binary",
                user_metadata={"parents": ["lds://bucket/prefix/name"]},
            )

    async def test_put_rejects_relative_parent(self, store):
        with pytest.raises(ValueError, match="[Ii]nvalid parent URI"):
            await store.put(
                "val/child",
                b"data",
                "binary",
                user_metadata={"parents": ["name?version=LDS20260308.143022.518734Z"]},
            )

    async def test_put_rejects_non_string_parent(self, store):
        with pytest.raises(ValueError, match="[Ii]nvalid parent URI"):
            await store.put(
                "val/child",
                b"data",
                "binary",
                user_metadata={"parents": [42]},
            )

    async def test_put_rejects_parents_not_array(self, store):
        with pytest.raises(ValueError, match="[Ii]nvalid parent URI"):
            await store.put(
                "val/child",
                b"data",
                "binary",
                user_metadata={"parents": "not-an-array"},
            )

    async def test_put_accepts_empty_parents(self, store):
        meta = await store.put(
            "val/child",
            b"data",
            "binary",
            user_metadata={"parents": []},
        )
        assert meta["name"] == "val/child"

    async def test_put_accepts_null_parents(self, store):
        meta = await store.put(
            "val/child",
            b"data",
            "binary",
            user_metadata={"parents": None},
        )
        assert meta["name"] == "val/child"


# ---------------------------------------------------------------------------
# batch_get_metadata
# ---------------------------------------------------------------------------


class TestBatchGetMetadata:
    async def test_all_found_returns_dicts(self, store):
        meta_a, meta_b = await asyncio.gather(
            store.put("batch/a", b"aaa", "binary"),
            store.put("batch/b", b"{}", "json"),
        )

        results = await store.batch_get_metadata([meta_a["uri"], meta_b["uri"]])

        assert len(results) == 2
        assert isinstance(results[0], dict)
        assert isinstance(results[1], dict)
        assert results[0]["name"] == "batch/a"
        assert results[0]["version"] == meta_a["version"]
        assert results[1]["name"] == "batch/b"
        assert results[1]["version"] == meta_b["version"]

    async def test_partial_failure_returns_exception_object(self, store):
        meta = await store.put("batch/exists", b"data", "binary")

        results = await store.batch_get_metadata([meta["uri"], "batch/missing"])

        assert len(results) == 2
        assert isinstance(results[0], dict), "found item should be a dict"
        assert results[0]["version"] == meta["version"]
        assert isinstance(results[1], Exception), "missing item should be an exception object"

    async def test_ordering_preserved(self, store):
        n = 8
        metas = await asyncio.gather(
            *(store.put(f"batch/order{i:02d}", f"data{i}".encode(), "binary") for i in range(n))
        )

        uris = [m["uri"] for m in metas]
        results = await store.batch_get_metadata(uris)

        assert len(results) == n
        for i, result in enumerate(results):
            assert isinstance(result, dict), f"position {i} should be a dict"
            assert result["version"] == metas[i]["version"], f"version at position {i} should match"

    async def test_metadata_fields_match_put(self, store):
        meta = await store.put(
            "batch/fields",
            b"payload",
            "binary",
            user_metadata={"source": "test", "count": 42},
        )

        results = await store.batch_get_metadata([meta["uri"]])

        got = results[0]
        assert isinstance(got, dict)
        assert got["name"] == meta["name"]
        assert got["version"] == meta["version"]
        assert got["size"] == meta["size"]
        assert got["id"] == meta["id"]
        assert got["content_type"] == meta["content_type"]
        assert got["user_metadata"] == {"source": "test", "count": 42}
        assert "uri" in got

    async def test_versioned_uri_pinned(self, store):
        v1 = await store.put("batch/ver", b"v1", "binary")
        v2 = await store.put("batch/ver", b"v2", "binary")

        results = await store.batch_get_metadata([v1["uri"], v2["uri"]])

        assert len(results) == 2
        assert results[0]["version"] == v1["version"]
        assert results[1]["version"] == v2["version"]

    async def test_empty_batch_returns_empty_list(self, store):
        results = await store.batch_get_metadata([])
        assert results == []

    async def test_concurrency_kwarg_accepted(self, store):
        meta = await store.put("batch/conc", b"data", "binary")
        results = await store.batch_get_metadata([meta["uri"]], concurrency=5)
        assert len(results) == 1
        assert isinstance(results[0], dict)

    async def test_relative_uri_accepted(self, store):
        meta = await store.put("batch/rel", b"data", "binary")
        versioned_rel = f"batch/rel?version={meta['version']}"

        results = await store.batch_get_metadata([versioned_rel])
        assert len(results) == 1
        assert isinstance(results[0], dict)
        assert results[0]["version"] == meta["version"]


# ---------------------------------------------------------------------------
# batch_get_raw
# ---------------------------------------------------------------------------


class TestBatchGetRaw:
    async def test_all_found_returns_tuples(self, store):
        meta_a, meta_b = await asyncio.gather(
            store.put("raw/a", b"alpha", "binary"),
            store.put("raw/b", b"beta", "json"),
        )

        results = await store.batch_get_raw([meta_a["uri"], meta_b["uri"]])

        assert len(results) == 2
        data_a, dict_a = results[0]
        assert isinstance(data_a, bytes)
        assert data_a == b"alpha"
        assert dict_a["name"] == "raw/a"
        assert dict_a["version"] == meta_a["version"]

        data_b, dict_b = results[1]
        assert data_b == b"beta"
        assert dict_b["name"] == "raw/b"
        assert dict_b["version"] == meta_b["version"]

    async def test_partial_failure_returns_exception_object(self, store):
        meta = await store.put("raw/exists", b"data", "binary")

        results = await store.batch_get_raw([meta["uri"], "raw/missing"])

        assert len(results) == 2
        data, meta_dict = results[0]
        assert data == b"data"
        assert meta_dict["version"] == meta["version"]
        assert isinstance(results[1], Exception), "missing item should be an exception object"

    async def test_ordering_preserved(self, store):
        n = 8
        metas = await asyncio.gather(
            *(store.put(f"raw/order{i:02d}", f"payload{i}".encode(), "binary") for i in range(n))
        )

        uris = [m["uri"] for m in metas]
        results = await store.batch_get_raw(uris)

        assert len(results) == n
        for i, result in enumerate(results):
            data, meta_dict = result
            assert data == f"payload{i}".encode(), f"data at position {i} should match"
            assert meta_dict["version"] == metas[i]["version"], (
                f"version at position {i} should match"
            )

    async def test_versioned_uri_pinned(self, store):
        v1 = await store.put("raw/ver", b"v1", "binary")
        v2 = await store.put("raw/ver", b"v2", "binary")

        results = await store.batch_get_raw([v1["uri"], v2["uri"]])

        assert len(results) == 2
        data_v1, dict_v1 = results[0]
        assert data_v1 == b"v1"
        assert dict_v1["version"] == v1["version"]

        data_v2, dict_v2 = results[1]
        assert data_v2 == b"v2"
        assert dict_v2["version"] == v2["version"]

    async def test_empty_batch_returns_empty_list(self, store):
        results = await store.batch_get_raw([])
        assert results == []

    async def test_concurrency_kwarg_accepted(self, store):
        meta = await store.put("raw/conc", b"data", "binary")
        results = await store.batch_get_raw([meta["uri"]], concurrency=5)
        assert len(results) == 1
        data, _ = results[0]
        assert data == b"data"

    async def test_relative_uri_accepted(self, store):
        meta = await store.put("raw/rel", b"hello", "binary")
        versioned_rel = f"raw/rel?version={meta['version']}"

        results = await store.batch_get_raw([versioned_rel])
        assert len(results) == 1
        data, meta_dict = results[0]
        assert data == b"hello"
        assert meta_dict["version"] == meta["version"]

    async def test_metadata_fields_present(self, store):
        meta = await store.put(
            "raw/fields",
            b"payload",
            "binary",
            user_metadata={"src": "test"},
        )

        results = await store.batch_get_raw([meta["uri"]])

        data, got = results[0]
        assert data == b"payload"
        assert got["name"] == meta["name"]
        assert got["version"] == meta["version"]
        assert got["size"] == meta["size"]
        assert got["id"] == meta["id"]
        assert got["content_type"] == meta["content_type"]
        assert got["user_metadata"] == {"src": "test"}
        assert "uri" in got


# ---------------------------------------------------------------------------
# batch_get_feather
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not HAS_PYARROW, reason="pyarrow not installed")
class TestBatchGetFeather:
    async def test_all_found_returns_tuples(self, store):
        batch = pa.record_batch({"col": [1, 2, 3]})
        meta_a, meta_b = await asyncio.gather(
            store.put_feather("feather/a", batch),
            store.put_feather("feather/b", batch),
        )

        results = await store.batch_get_feather([meta_a["uri"], meta_b["uri"]])

        assert len(results) == 2

        got_a, dict_a = results[0]
        assert isinstance(got_a, pa.RecordBatch)
        assert got_a.equals(batch)
        assert dict_a["name"] == "feather/a"
        assert dict_a["version"] == meta_a["version"]

        got_b, dict_b = results[1]
        assert got_b.equals(batch)
        assert dict_b["name"] == "feather/b"
        assert dict_b["version"] == meta_b["version"]

    async def test_partial_failure_returns_exception_object(self, store):
        batch = pa.record_batch({"col": [1, 2, 3]})
        meta = await store.put_feather("feather/exists", batch)

        results = await store.batch_get_feather([meta["uri"], "feather/missing"])

        assert len(results) == 2
        got, meta_dict = results[0]
        assert got.equals(batch)
        assert meta_dict["version"] == meta["version"]
        assert isinstance(results[1], Exception), "missing item should be an exception object"

    async def test_ordering_preserved(self, store):
        batch = pa.record_batch({"col": [1, 2, 3]})
        n = 5
        metas = await asyncio.gather(
            *(store.put_feather(f"feather/order{i:02d}", batch) for i in range(n))
        )

        uris = [m["uri"] for m in metas]
        results = await store.batch_get_feather(uris)

        assert len(results) == n
        for i, result in enumerate(results):
            got, meta_dict = result
            assert isinstance(got, pa.RecordBatch), f"position {i} should be a RecordBatch"
            assert meta_dict["version"] == metas[i]["version"], (
                f"version at position {i} should match"
            )
            assert meta_dict["name"] == f"feather/order{i:02d}", (
                f"name at position {i} should match"
            )

    async def test_versioned_uri_pinned(self, store):
        batch_v1 = pa.record_batch({"col": [1]})
        batch_v2 = pa.record_batch({"col": [2]})
        v1 = await store.put_feather("feather/ver", batch_v1)
        v2 = await store.put_feather("feather/ver", batch_v2)

        results = await store.batch_get_feather([v1["uri"], v2["uri"]])

        assert len(results) == 2
        got_v1, dict_v1 = results[0]
        assert got_v1.equals(batch_v1)
        assert dict_v1["version"] == v1["version"]

        got_v2, dict_v2 = results[1]
        assert got_v2.equals(batch_v2)
        assert dict_v2["version"] == v2["version"]

    async def test_empty_batch_returns_empty_list(self, store):
        results = await store.batch_get_feather([])
        assert results == []

    async def test_concurrency_kwarg_accepted(self, store):
        batch = pa.record_batch({"col": [1, 2, 3]})
        meta = await store.put_feather("feather/conc", batch)
        results = await store.batch_get_feather([meta["uri"]], concurrency=5)
        assert len(results) == 1
        got, _ = results[0]
        assert got.equals(batch)

    async def test_relative_uri_accepted(self, store):
        batch = pa.record_batch({"col": [1, 2, 3]})
        meta = await store.put_feather("feather/rel", batch)
        versioned_rel = f"feather/rel?version={meta['version']}"

        results = await store.batch_get_feather([versioned_rel])
        assert len(results) == 1
        got, meta_dict = results[0]
        assert got.equals(batch)
        assert meta_dict["version"] == meta["version"]

    async def test_wrong_content_type_returns_exception(self, store):
        await store.put("feather/binary-item", b"not arrow data", "binary")

        results = await store.batch_get_feather(["feather/binary-item"])

        assert len(results) == 1
        assert isinstance(results[0], Exception), (
            "binary item fetched via batch_get_feather should return an exception"
        )


# ---------------------------------------------------------------------------
# batch_get_json
# ---------------------------------------------------------------------------


class TestBatchGetJson:
    async def test_all_found_returns_tuples(self, store):
        meta_a, meta_b = await asyncio.gather(
            store.put_json("json_batch/a", {"x": 1}),
            store.put_json("json_batch/b", {"y": 2}),
        )

        results = await store.batch_get_json([meta_a["uri"], meta_b["uri"]])

        assert len(results) == 2
        obj_a, dict_a = results[0]
        assert obj_a == {"x": 1}
        assert dict_a["name"] == "json_batch/a"
        assert dict_a["version"] == meta_a["version"]

        obj_b, dict_b = results[1]
        assert obj_b == {"y": 2}
        assert dict_b["name"] == "json_batch/b"
        assert dict_b["version"] == meta_b["version"]

    async def test_partial_failure_returns_exception_object(self, store):
        meta = await store.put_json("json_batch/exists", {"ok": True})

        results = await store.batch_get_json([meta["uri"], "json_batch/missing"])

        assert len(results) == 2
        obj, meta_dict = results[0]
        assert obj == {"ok": True}
        assert meta_dict["version"] == meta["version"]
        assert isinstance(results[1], Exception), "missing item should be an exception object"

    async def test_ordering_preserved(self, store):
        n = 8
        metas = await asyncio.gather(
            *(store.put_json(f"json_batch/order{i:02d}", {"i": i}) for i in range(n))
        )

        uris = [m["uri"] for m in metas]
        results = await store.batch_get_json(uris)

        assert len(results) == n
        for i, result in enumerate(results):
            obj, meta_dict = result
            assert obj == {"i": i}, f"data at position {i} should match"
            assert meta_dict["version"] == metas[i]["version"], (
                f"version at position {i} should match"
            )

    async def test_versioned_uri_pinned(self, store):
        v1 = await store.put_json("json_batch/ver", {"v": 1})
        v2 = await store.put_json("json_batch/ver", {"v": 2})

        results = await store.batch_get_json([v1["uri"], v2["uri"]])

        assert len(results) == 2
        obj_v1, dict_v1 = results[0]
        assert obj_v1 == {"v": 1}
        assert dict_v1["version"] == v1["version"]

        obj_v2, dict_v2 = results[1]
        assert obj_v2 == {"v": 2}
        assert dict_v2["version"] == v2["version"]

    async def test_empty_batch_returns_empty_list(self, store):
        results = await store.batch_get_json([])
        assert results == []

    async def test_concurrency_kwarg_accepted(self, store):
        meta = await store.put_json("json_batch/conc", {"c": True})
        results = await store.batch_get_json([meta["uri"]], concurrency=5)
        assert len(results) == 1
        obj, _ = results[0]
        assert obj == {"c": True}

    async def test_relative_uri_accepted(self, store):
        meta = await store.put_json("json_batch/rel", {"rel": True})
        versioned_rel = f"json_batch/rel?version={meta['version']}"

        results = await store.batch_get_json([versioned_rel])
        assert len(results) == 1
        obj, meta_dict = results[0]
        assert obj == {"rel": True}
        assert meta_dict["version"] == meta["version"]

    async def test_wrong_content_type_returns_exception(self, store):
        await store.put("json_batch/binary-item", b"not json", "binary")

        results = await store.batch_get_json(["json_batch/binary-item"])

        assert len(results) == 1
        assert isinstance(results[0], Exception), (
            "binary item fetched via batch_get_json should return an exception"
        )


# ---------------------------------------------------------------------------
# batch_get
# ---------------------------------------------------------------------------


class TestBatchGet:
    async def test_json_item_returns_deserialized(self, store):
        meta = await store.put_json("auto/json_item", {"key": "value"})

        results = await store.batch_get([meta["uri"]])

        assert len(results) == 1
        obj, meta_dict = results[0]
        assert obj == {"key": "value"}
        assert meta_dict["name"] == "auto/json_item"

    async def test_binary_item_returns_bytes(self, store):
        meta = await store.put("auto/bin_item", b"raw bytes", "binary")

        results = await store.batch_get([meta["uri"]])

        assert len(results) == 1
        data, meta_dict = results[0]
        assert isinstance(data, bytes)
        assert data == b"raw bytes"
        assert meta_dict["name"] == "auto/bin_item"

    @pytest.mark.skipif(not HAS_PYARROW, reason="pyarrow not installed")
    async def test_arrow_item_returns_recordbatch(self, store):
        batch = pa.record_batch({"col": [1, 2, 3]})
        meta = await store.put_feather("auto/arrow_item", batch)

        results = await store.batch_get([meta["uri"]])

        assert len(results) == 1
        got, meta_dict = results[0]
        assert isinstance(got, pa.RecordBatch)
        assert got.equals(batch)
        assert meta_dict["name"] == "auto/arrow_item"

    @pytest.mark.skipif(not HAS_PYARROW, reason="pyarrow not installed")
    async def test_mixed_types_in_single_batch(self, store):
        meta_json = await store.put_json("auto/mixed_json", {"x": 1})
        meta_bin = await store.put("auto/mixed_bin", b"hello", "binary")
        batch = pa.record_batch({"v": [10, 20]})
        meta_arrow = await store.put_feather("auto/mixed_arrow", batch)

        results = await store.batch_get(
            [
                meta_json["uri"],
                meta_bin["uri"],
                meta_arrow["uri"],
            ]
        )

        assert len(results) == 3

        obj_json, dict_json = results[0]
        assert obj_json == {"x": 1}
        assert dict_json["content_type"]["type"] == "json"

        obj_bin, dict_bin = results[1]
        assert isinstance(obj_bin, bytes)
        assert obj_bin == b"hello"
        assert dict_bin["content_type"]["type"] == "binary"

        obj_arrow, dict_arrow = results[2]
        assert isinstance(obj_arrow, pa.RecordBatch)
        assert obj_arrow.equals(batch)
        assert dict_arrow["content_type"]["type"] == "feather"

    async def test_partial_failure_returns_exception_object(self, store):
        meta = await store.put_json("auto/exists", {"ok": True})

        results = await store.batch_get([meta["uri"], "auto/missing"])

        assert len(results) == 2
        obj, _ = results[0]
        assert obj == {"ok": True}
        assert isinstance(results[1], Exception), "missing item should be an exception object"

    async def test_ordering_preserved(self, store):
        n = 6
        metas = await asyncio.gather(
            *(store.put_json(f"auto/order{i:02d}", {"i": i}) for i in range(n))
        )

        uris = [m["uri"] for m in metas]
        results = await store.batch_get(uris)

        assert len(results) == n
        for i, result in enumerate(results):
            obj, meta_dict = result
            assert obj == {"i": i}, f"data at position {i} should match"
            assert meta_dict["version"] == metas[i]["version"]

    async def test_empty_batch_returns_empty_list(self, store):
        results = await store.batch_get([])
        assert results == []

    async def test_concurrency_kwarg_accepted(self, store):
        meta = await store.put_json("auto/conc", {"c": True})
        results = await store.batch_get([meta["uri"]], concurrency=5)
        assert len(results) == 1
        obj, _ = results[0]
        assert obj == {"c": True}

    async def test_relative_uri_accepted(self, store):
        meta = await store.put_json("auto/rel", {"rel": True})
        versioned_rel = f"auto/rel?version={meta['version']}"

        results = await store.batch_get([versioned_rel])
        assert len(results) == 1
        obj, meta_dict = results[0]
        assert obj == {"rel": True}
        assert meta_dict["version"] == meta["version"]
