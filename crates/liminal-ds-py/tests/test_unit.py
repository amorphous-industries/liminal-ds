"""Unit tests for the liminal_ds Python bindings.

These tests exercise the module-level functions (lds_to_datetime,
datetime_to_lds) and stub-level validation. They do not require AWS
credentials or a real S3 bucket.
"""

import datetime
import logging

import pytest

import liminal_ds
from liminal_ds import LdsUri
from liminal_ds._liminal_ds import _reset_log_filter_cache, _resolve_uri
from liminal_ds.lineage import parents_from

# ---------------------------------------------------------------------------
# LdsUri
# ---------------------------------------------------------------------------


class TestLdsUri:
    def test_parse_relative_versioned(self):
        uri = LdsUri.parse("features/extraction?version=LDS20260308.143022.518734Z")
        assert uri.name == "features/extraction"
        assert uri.version == "LDS20260308.143022.518734Z"
        assert uri.is_absolute is False
        assert uri.is_versioned is True

    def test_parse_relative_unversioned(self):
        uri = LdsUri.parse("features/extraction")
        assert uri.name == "features/extraction"
        assert uri.version is None
        assert uri.is_absolute is False
        assert uri.is_versioned is False

    def test_parse_absolute_versioned(self):
        uri = LdsUri.parse(
            "lds://s3:my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z"
        )
        assert uri.is_absolute is True
        assert uri.is_versioned is True
        assert uri.bucket == "my-bucket"
        # prefix is None for parsed absolute URIs (not yet resolved)
        assert uri.prefix is None
        assert uri.name == "relatrix/features/extraction"

    def test_relative_constructor(self):
        uri = LdsUri.relative("features/extraction", "LDS20260308.143022.518734Z")
        assert str(uri) == "features/extraction?version=LDS20260308.143022.518734Z"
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
            version="LDS20260308.143022.518734Z",
        )
        assert str(uri) == f"{uri_root}/features/extraction?version=LDS20260308.143022.518734Z"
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
            LdsUri.absolute("not-s3://foo", "name", "LDS20260308.143022.518734Z")

    def test_absolute_unversioned_invalid_root_raises(self):
        with pytest.raises(ValueError, match="Invalid store root 'not-s3://foo':"):
            LdsUri.absolute_unversioned("not-s3://foo", "name")

    def test_repr(self):
        uri = LdsUri.relative("features/extraction", "LDS20260308.143022.518734Z")
        assert repr(uri) == "LdsUri('features/extraction?version=LDS20260308.143022.518734Z')"

    def test_equality(self):
        a = LdsUri.relative("features/extraction", "LDS20260308.143022.518734Z")
        b = LdsUri.relative("features/extraction", "LDS20260308.143022.518734Z")
        assert a == b

    def test_hash(self):
        a = LdsUri.relative("features/extraction", "LDS20260308.143022.518734Z")
        b = LdsUri.relative("features/extraction", "LDS20260308.143022.518734Z")
        assert hash(a) == hash(b)
        # Usable in sets/dicts
        s = {a, b}
        assert len(s) == 1

    def test_absolute_empty_bucket_raises(self):
        with pytest.raises(ValueError):
            LdsUri.absolute("s3://", "name", "LDS20260308.143022.518734Z")
        with pytest.raises(ValueError):
            LdsUri.absolute("s3:///relatrix", "name", "LDS20260308.143022.518734Z")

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


class TestCdsToDatetime:
    def test_round_trip_fixed_timestamp(self):
        cds = "LDS20260307.191028.123456Z"
        dt = liminal_ds.lds_to_datetime(cds)
        assert dt.year == 2026
        assert dt.month == 3
        assert dt.day == 7
        assert dt.hour == 19
        assert dt.minute == 10
        assert dt.second == 28
        assert dt.microsecond == 123456

    def test_returns_utc_aware_datetime(self):
        dt = liminal_ds.lds_to_datetime("LDS20260307.191028.123456Z")
        assert dt.tzinfo is not None
        assert dt.utcoffset() == datetime.timedelta(0)

    def test_invalid_cds_raises_value_error(self):
        with pytest.raises(ValueError):
            liminal_ds.lds_to_datetime("not-an-lds-timestamp")

    def test_missing_prefix_raises_value_error(self):
        with pytest.raises(ValueError):
            liminal_ds.lds_to_datetime("20260307.191028.123456Z")


# ---------------------------------------------------------------------------
# datetime_to_lds
# ---------------------------------------------------------------------------


class TestDatetimeToCds:
    def test_round_trip_utc_datetime(self):
        dt = datetime.datetime(2026, 3, 7, 19, 10, 28, 123456, tzinfo=datetime.timezone.utc)
        cds = liminal_ds.datetime_to_lds(dt)
        assert cds == "LDS20260307.191028.123456Z"

    def test_non_utc_timezone_converted(self):
        # +01:00 — should be converted to UTC before formatting
        tz = datetime.timezone(datetime.timedelta(hours=1))
        dt = datetime.datetime(2026, 3, 7, 20, 10, 28, 123456, tzinfo=tz)
        cds = liminal_ds.datetime_to_lds(dt)
        assert cds == "LDS20260307.191028.123456Z"

    def test_naive_datetime_raises_value_error(self):
        dt = datetime.datetime(2026, 3, 7, 19, 10, 28)  # no tzinfo
        with pytest.raises(ValueError, match="timezone-aware"):
            liminal_ds.datetime_to_lds(dt)


# ---------------------------------------------------------------------------
# lds_to_datetime / datetime_to_lds round-trip
# ---------------------------------------------------------------------------


class TestRoundTrip:
    def test_lds_to_datetime_to_lds(self):
        original = "LDS20260307.191028.123456Z"
        dt = liminal_ds.lds_to_datetime(original)
        back = liminal_ds.datetime_to_lds(dt)
        assert back == original

    def test_datetime_to_lds_to_datetime(self):
        original = datetime.datetime(2026, 3, 7, 19, 10, 28, 123456, tzinfo=datetime.timezone.utc)
        cds = liminal_ds.datetime_to_lds(original)
        back = liminal_ds.lds_to_datetime(cds)
        assert back == original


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
            "uri": "lds://s3:bucket/prefix/item1?version=LDS20260308.140000.000000Z",
            "name": "item1",
        }
        meta2 = {
            "uri": "lds://s3:bucket/prefix/item2?version=LDS20260307.120000.000000Z",
            "name": "item2",
        }
        result = parents_from(meta1, meta2)
        assert result == [
            "lds://s3:bucket/prefix/item1?version=LDS20260308.140000.000000Z",
            "lds://s3:bucket/prefix/item2?version=LDS20260307.120000.000000Z",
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
    VERSION = "LDS20260308.143022.518734Z"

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
