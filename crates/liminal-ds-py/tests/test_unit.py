"""Unit tests for the liminal_ds Python bindings.

These tests exercise lds_to_datetime and local validation. They do not
require AWS credentials or a real S3 bucket.
"""

import datetime
import logging

import pytest

import liminal_ds
from liminal_ds import LdsUri
from liminal_ds._liminal_ds import _reset_log_filter_cache, _resolve_uri
from liminal_ds.lineage import parents_from

VERSION = "LDS20260308.143022.518734Z.0123456789abcdef0123456789abcdef"


# ---------------------------------------------------------------------------
# LdsUri
# ---------------------------------------------------------------------------


class TestLdsUri:
    def test_parse_relative_versioned(self):
        uri = LdsUri.parse(f"features/extraction?version={VERSION}")
        assert uri.name == "features/extraction"
        assert uri.version == VERSION
        assert uri.is_absolute is False
        assert uri.is_versioned is True

    def test_parse_relative_unversioned(self):
        uri = LdsUri.parse("features/extraction")
        assert uri.name == "features/extraction"
        assert uri.version is None
        assert uri.is_absolute is False
        assert uri.is_versioned is False

    def test_parse_absolute_versioned(self):
        uri = LdsUri.parse(f"lds://s3:my-bucket/relatrix/features/extraction?version={VERSION}")
        assert uri.is_absolute is True
        assert uri.is_versioned is True
        assert uri.bucket == "my-bucket"
        # prefix is None for parsed absolute URIs (not yet resolved)
        assert uri.prefix is None
        assert uri.name == "relatrix/features/extraction"

    def test_relative_constructor(self):
        uri = LdsUri.relative("features/extraction", VERSION)
        assert str(uri) == f"features/extraction?version={VERSION}"
        assert uri.is_absolute is False

    def test_relative_unversioned_constructor(self):
        uri = LdsUri.relative_unversioned("features/extraction")
        assert str(uri) == "features/extraction"
        assert uri.is_versioned is False

    @pytest.mark.parametrize(
        ("root", "uri_root", "bucket", "prefix"),
        [
            ("s3://my-bucket/relatrix", "lds://s3:my-bucket/relatrix", "my-bucket", "relatrix"),
            ("file:///data/store", "lds://file:/data/store", None, "data/store"),
        ],
    )
    def test_absolute_constructor(self, root, uri_root, bucket, prefix):
        uri = LdsUri.absolute(
            root=root,
            name="features/extraction",
            version=VERSION,
        )
        assert str(uri) == f"{uri_root}/features/extraction?version={VERSION}"
        assert uri.is_absolute is True
        assert uri.bucket == bucket
        assert uri.prefix == prefix

    @pytest.mark.parametrize(
        ("root", "expected"),
        [
            ("s3://my-bucket/relatrix", "lds://s3:my-bucket/relatrix/features/extraction"),
            ("file:///data/store", "lds://file:/data/store/features/extraction"),
        ],
    )
    def test_absolute_unversioned_constructor(self, root, expected):
        uri = LdsUri.absolute_unversioned(root=root, name="features/extraction")
        assert str(uri) == expected
        assert uri.is_versioned is False

    def test_absolute_invalid_root_raises(self):
        with pytest.raises(ValueError, match="Invalid store root 'not-s3://foo':"):
            LdsUri.absolute("not-s3://foo", "name", VERSION)

    def test_absolute_unversioned_invalid_root_raises(self):
        with pytest.raises(ValueError, match="Invalid store root 'not-s3://foo':"):
            LdsUri.absolute_unversioned("not-s3://foo", "name")

    def test_repr(self):
        uri = LdsUri.relative("features/extraction", VERSION)
        assert repr(uri) == f"LdsUri('features/extraction?version={VERSION}')"

    def test_equality(self):
        a = LdsUri.relative("features/extraction", VERSION)
        b = LdsUri.relative("features/extraction", VERSION)
        assert a == b

    def test_hash(self):
        a = LdsUri.relative("features/extraction", VERSION)
        b = LdsUri.relative("features/extraction", VERSION)
        assert hash(a) == hash(b)
        # Usable in sets/dicts
        s = {a, b}
        assert len(s) == 1

    def test_absolute_empty_bucket_raises(self):
        with pytest.raises(ValueError):
            LdsUri.absolute("s3://", "name", VERSION)
        with pytest.raises(ValueError):
            LdsUri.absolute("s3:///relatrix", "name", VERSION)

    def test_absolute_unversioned_empty_bucket_raises(self):
        with pytest.raises(ValueError):
            LdsUri.absolute_unversioned("s3://", "name")
        with pytest.raises(ValueError):
            LdsUri.absolute_unversioned("s3:///relatrix", "name")

    def test_parse_invalid_raises_value_error(self):
        with pytest.raises(ValueError):
            LdsUri.parse("lds://")

    def test_parse_bad_version_raises_value_error(self):
        with pytest.raises(ValueError):
            LdsUri.parse("features/extraction?version=not-a-timestamp")

    def test_relative_bad_version_raises_value_error(self):
        with pytest.raises(ValueError):
            LdsUri.relative("features/extraction", "not-a-timestamp")


# ---------------------------------------------------------------------------
# lds_to_datetime
# ---------------------------------------------------------------------------


class TestLdsToDatetime:
    def test_extracts_fixed_timestamp(self):
        version = "LDS20260307.191028.123456Z.0123456789abcdef0123456789abcdef"
        dt = liminal_ds.lds_to_datetime(version)
        assert dt.year == 2026
        assert dt.month == 3
        assert dt.day == 7
        assert dt.hour == 19
        assert dt.minute == 10
        assert dt.second == 28
        assert dt.microsecond == 123456

    def test_returns_utc_aware_datetime(self):
        dt = liminal_ds.lds_to_datetime(VERSION)
        assert dt.tzinfo is not None
        assert dt.utcoffset() == datetime.timedelta(0)

    def test_invalid_version_raises_value_error(self):
        with pytest.raises(ValueError):
            liminal_ds.lds_to_datetime("not-an-lds-timestamp")


def test_clock_check_policy(tmp_path):
    local_root = tmp_path.as_uri()
    with pytest.raises(ValueError, match="clock_check"):
        liminal_ds.LiminalDS([local_root], clock_check="bogus")  # type: ignore[arg-type]
    store = liminal_ds.LiminalDS([local_root], clock_check="error")
    assert store.layers == [local_root]


# ---------------------------------------------------------------------------
# String-only version arguments (local store; no AWS required)
# ---------------------------------------------------------------------------


class TestVersionedReads:
    @pytest.mark.asyncio
    async def test_stream_stored_bytes(self, tmp_path):
        store = await liminal_ds.LiminalDS.create([tmp_path.as_uri()])
        first = b"first version"
        v1 = await store.put("item", first, "binary")
        chunk_size = 8 * 1024 * 1024
        payload = bytes(range(256)) * (chunk_size * 2 // 256) + b"final"
        v2 = await store.put("item", payload, "binary")

        meta, stream = await store.stream("item")
        assert meta == await store.get_metadata("item", version=v2["version"])
        chunks = [chunk async for chunk in stream]
        assert [len(chunk) for chunk in chunks] == [chunk_size, chunk_size, 5]
        assert b"".join(chunks) == payload

        _, stream = await store.stream("item", range=(3, 10))
        assert b"".join([chunk async for chunk in stream]) == payload[3:10]
        _, stream = await store.stream("item", range=(len(payload) - 3, len(payload) + 10))
        assert b"".join([chunk async for chunk in stream]) == payload[-3:]
        _, stream = await store.stream("item", version=v1["version"], range=(0, 4))
        assert b"".join([chunk async for chunk in stream]) == first[:4]

        await store.delete("item", v2["version"])
        with pytest.raises(KeyError):
            await store.stream("item", version=v2["version"])

    @pytest.mark.asyncio
    async def test_versioned_local_read(self, tmp_path):
        store = await liminal_ds.LiminalDS.create([tmp_path.as_uri()])
        meta = await store.put("item", b"value", "binary")
        assert "id" not in meta
        data, retrieved = await store.get("item", version=meta["version"])
        assert data == b"value"
        assert retrieved["version"] == meta["version"]
        assert "id" not in retrieved
        with pytest.raises(TypeError):
            await store.get(
                "item",
                version=datetime.datetime.now(datetime.timezone.utc),  # type: ignore[arg-type]
            )


@pytest.mark.asyncio
async def test_prefix_labels(tmp_path):
    store = await liminal_ds.LiminalDS.create([tmp_path.as_uri()])
    prefix = "sensors/temperature/"
    await store.put_json(f"{prefix}reading", {"value": 21})
    await store.put_json("sensors/humidity/reading", {"value": 45})
    await store.set_prefix_labels(prefix, add=["draft", "keep"])
    await store.set_prefix_labels(prefix, add=["approved"], remove=["draft"])
    assert await store.get_prefix_labels(prefix) == ["approved", "keep"]

    labeled_directory = {
        "type": "directory",
        "name": prefix,
        "labels": ["approved", "keep"],
    }
    for fetch_metadata in (False, True):
        hierarchical = [
            entry
            async for entry in store.list(
                "sensors/",
                hierarchical=True,
                fetch_metadata=fetch_metadata,
                include_labels=True,
            )
        ]
        assert hierarchical == [
            {"type": "directory", "name": "sensors/humidity/", "labels": []},
            labeled_directory,
        ]
        flat = [
            entry
            async for entry in store.list(
                "sensors/", fetch_metadata=fetch_metadata, include_labels=True
            )
        ]
        assert [entry for entry in flat if entry["type"] == "directory"] == [labeled_directory]
        leaves = [
            {key: value for key, value in entry.items() if key != "type"}
            for entry in flat
            if entry["type"] == "leaf"
        ]
        if fetch_metadata:
            assert leaves == [entry async for entry in store.list("sensors/", fetch_metadata=True)]
        else:
            assert leaves == [entry async for entry in store.list("sensors/")]

    with pytest.raises(ValueError):
        await store.set_prefix_labels(prefix, add=["Invalid label"])


# ---------------------------------------------------------------------------
# LiminalDS.layers property
# ---------------------------------------------------------------------------


class TestLayers:
    def test_layers_attribute_exists(self):
        assert hasattr(liminal_ds.LiminalDS, "layers")

    @pytest.mark.asyncio
    async def test_layers_returns_configured_roots(self, monkeypatch):
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "dummy")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "dummy")
        monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")

        store = await liminal_ds.LiminalDS.create(
            ["s3://bucket-a/prefix1", "s3://bucket-b/prefix2"]
        )
        assert store.layers == ["s3://bucket-a/prefix1", "s3://bucket-b/prefix2"]

    @pytest.mark.asyncio
    async def test_layers_read_only(self, monkeypatch):
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "dummy")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "dummy")
        monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")

        store = await liminal_ds.LiminalDS.create(["s3://bucket/prefix"])
        with pytest.raises(AttributeError):
            store.layers = []  # type: ignore[misc]  # intentionally testing read-only property


# ---------------------------------------------------------------------------
# lineage.parents_from
# ---------------------------------------------------------------------------


class TestParentsFrom:
    def test_extracts_uris(self):
        meta1 = {
            "uri": "lds://s3:bucket/prefix/item1?version=LDS20260308.140000.000000Z.0123456789abcdef0123456789abcdef",
            "name": "item1",
        }
        meta2 = {
            "uri": "lds://s3:bucket/prefix/item2?version=LDS20260307.120000.000000Z.0123456789abcdef0123456789abcdef",
            "name": "item2",
        }
        result = parents_from(meta1, meta2)
        assert result == [
            "lds://s3:bucket/prefix/item1?version=LDS20260308.140000.000000Z.0123456789abcdef0123456789abcdef",
            "lds://s3:bucket/prefix/item2?version=LDS20260307.120000.000000Z.0123456789abcdef0123456789abcdef",
        ]

    def test_empty_input(self):
        assert parents_from() == []

    def test_missing_uri_raises_key_error(self):
        with pytest.raises(KeyError):
            parents_from({"name": "item1"})


# ---------------------------------------------------------------------------
# _resolve_uri
# ---------------------------------------------------------------------------


class TestResolveUri:
    VERSION = "LDS20260308.143022.518734Z.0123456789abcdef0123456789abcdef"

    def test_relative_unversioned(self):
        name, version = _resolve_uri("features/extraction", ["s3://my-bucket/prefix"])
        assert name == "features/extraction"
        assert version is None

    def test_relative_versioned(self):
        name, version = _resolve_uri(
            f"features/extraction?version={self.VERSION}",
            ["s3://my-bucket/prefix"],
        )
        assert name == "features/extraction"
        assert version == self.VERSION

    @pytest.mark.parametrize(
        ("uri_root", "root"),
        [
            ("lds://s3:my-bucket/prefix", "s3://my-bucket/prefix"),
            ("lds://file:/data/store", "file:///data/store"),
        ],
    )
    def test_absolute_strips_prefix(self, uri_root, root):
        name, version = _resolve_uri(
            f"{uri_root}/features/extraction?version={self.VERSION}",
            [root],
        )
        assert name == "features/extraction"
        assert version == self.VERSION

    def test_absolute_no_prefix(self):
        name, version = _resolve_uri(
            f"lds://s3:my-bucket/features/extraction?version={self.VERSION}",
            ["s3://my-bucket"],
        )
        assert name == "features/extraction"
        assert version == self.VERSION

    def test_unmatched_layer_raises(self):
        with pytest.raises(KeyError):
            _resolve_uri(
                f"lds://s3:other-bucket/prefix/features/extraction?version={self.VERSION}",
                ["s3://my-bucket/prefix"],
            )


# ---------------------------------------------------------------------------
# Logging bridge
# ---------------------------------------------------------------------------


class TestLogging:
    @pytest.mark.asyncio
    async def test_logging_emits_records(self, caplog, monkeypatch):
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "dummy")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "dummy")
        monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")

        with caplog.at_level(logging.DEBUG):
            _reset_log_filter_cache()
            await liminal_ds.LiminalDS.create(["s3://nonexistent/bucket"])
        assert any("store created" in r.message for r in caplog.records)
