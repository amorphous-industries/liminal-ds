"""Unit tests for the liminalds Python bindings.

These tests exercise the module-level functions (lds_to_datetime,
datetime_to_lds), stub-level validation, and pure lineage helpers.
They do not require AWS credentials or a real S3 bucket.
"""

import datetime
import pytest

import liminalds
from liminalds import LdsUri
from liminalds.lineage import _extract_parents, _normalize_prefix, _resolve_uri_name, parents_from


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
        uri = LdsUri.parse("lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z")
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

    def test_absolute_constructor(self):
        uri = LdsUri.absolute("s3://my-bucket/relatrix", "features/extraction", "LDS20260308.143022.518734Z")
        assert str(uri) == "lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z"
        assert uri.is_absolute is True
        assert uri.bucket == "my-bucket"
        assert uri.prefix == "relatrix"

    def test_absolute_unversioned_constructor(self):
        uri = LdsUri.absolute_unversioned("s3://my-bucket/relatrix", "features/extraction")
        assert str(uri) == "lds://my-bucket/relatrix/features/extraction"
        assert uri.is_versioned is False

    def test_absolute_invalid_s3_root_raises(self):
        with pytest.raises(ValueError, match="Invalid S3 root URL"):
            LdsUri.absolute("not-s3://foo", "name", "LDS20260308.143022.518734Z")

    def test_absolute_unversioned_invalid_s3_root_raises(self):
        with pytest.raises(ValueError, match="Invalid S3 root URL"):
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
        dt = liminalds.lds_to_datetime(cds)
        assert dt.year == 2026
        assert dt.month == 3
        assert dt.day == 7
        assert dt.hour == 19
        assert dt.minute == 10
        assert dt.second == 28
        assert dt.microsecond == 123456

    def test_returns_utc_aware_datetime(self):
        dt = liminalds.lds_to_datetime("LDS20260307.191028.123456Z")
        assert dt.tzinfo is not None
        assert dt.utcoffset() == datetime.timedelta(0)

    def test_invalid_cds_raises_value_error(self):
        with pytest.raises(ValueError):
            liminalds.lds_to_datetime("not-an-lds-timestamp")

    def test_missing_prefix_raises_value_error(self):
        with pytest.raises(ValueError):
            liminalds.lds_to_datetime("20260307.191028.123456Z")


# ---------------------------------------------------------------------------
# datetime_to_lds
# ---------------------------------------------------------------------------

class TestDatetimeToCds:
    def test_round_trip_utc_datetime(self):
        dt = datetime.datetime(2026, 3, 7, 19, 10, 28, 123456, tzinfo=datetime.timezone.utc)
        cds = liminalds.datetime_to_lds(dt)
        assert cds == "LDS20260307.191028.123456Z"

    def test_non_utc_timezone_converted(self):
        # +01:00 — should be converted to UTC before formatting
        tz = datetime.timezone(datetime.timedelta(hours=1))
        dt = datetime.datetime(2026, 3, 7, 20, 10, 28, 123456, tzinfo=tz)
        cds = liminalds.datetime_to_lds(dt)
        assert cds == "LDS20260307.191028.123456Z"

    def test_naive_datetime_raises_value_error(self):
        dt = datetime.datetime(2026, 3, 7, 19, 10, 28)  # no tzinfo
        with pytest.raises(ValueError, match="timezone-aware"):
            liminalds.datetime_to_lds(dt)


# ---------------------------------------------------------------------------
# lds_to_datetime / datetime_to_lds round-trip
# ---------------------------------------------------------------------------

class TestRoundTrip:
    def test_lds_to_datetime_to_lds(self):
        original = "LDS20260307.191028.123456Z"
        dt = liminalds.lds_to_datetime(original)
        back = liminalds.datetime_to_lds(dt)
        assert back == original

    def test_datetime_to_lds_to_datetime(self):
        original = datetime.datetime(2026, 3, 7, 19, 10, 28, 123456, tzinfo=datetime.timezone.utc)
        cds = liminalds.datetime_to_lds(original)
        back = liminalds.lds_to_datetime(cds)
        assert back == original


# ---------------------------------------------------------------------------
# lineage: _extract_parents
# ---------------------------------------------------------------------------

class TestExtractParents:
    def test_extracts_string_list(self):
        meta = {"user_metadata": {"parents": ["lds://b/p/a?version=LDS20260308.143022.518734Z"]}}
        assert _extract_parents(meta) == ["lds://b/p/a?version=LDS20260308.143022.518734Z"]

    def test_empty_when_no_user_metadata(self):
        assert _extract_parents({}) == []

    def test_empty_when_no_parents_key(self):
        assert _extract_parents({"user_metadata": {"other": 1}}) == []

    def test_empty_when_user_metadata_not_dict(self):
        assert _extract_parents({"user_metadata": "string"}) == []

    def test_empty_when_parents_not_list(self):
        assert _extract_parents({"user_metadata": {"parents": "not-a-list"}}) == []

    def test_filters_non_string_entries(self):
        meta = {"user_metadata": {"parents": ["valid", 123, None, "also-valid"]}}
        assert _extract_parents(meta) == ["valid", "also-valid"]

    def test_empty_parents_list(self):
        assert _extract_parents({"user_metadata": {"parents": []}}) == []


# ---------------------------------------------------------------------------
# lineage: _normalize_prefix
# ---------------------------------------------------------------------------

class TestNormalizePrefix:
    def test_none_passthrough(self):
        assert _normalize_prefix(None) is None

    def test_strips_trailing_slash(self):
        assert _normalize_prefix("foo/") == "foo"

    def test_strips_multiple_trailing_slashes(self):
        assert _normalize_prefix("foo///") == "foo"

    def test_no_trailing_slash(self):
        assert _normalize_prefix("foo") == "foo"

    def test_empty_string_becomes_none(self):
        assert _normalize_prefix("") is None

    def test_slash_only_becomes_none(self):
        assert _normalize_prefix("/") is None


# ---------------------------------------------------------------------------
# lineage: _resolve_uri_name
# ---------------------------------------------------------------------------

class TestResolveUriName:
    def test_resolves_matching_layer(self):
        parsed = LdsUri.parse("lds://my-bucket/prefix/items/foo?version=LDS20260308.143022.518734Z")
        assert _resolve_uri_name(parsed, ["s3://my-bucket/prefix"]) == "items/foo"

    def test_returns_none_for_no_matching_layer(self):
        parsed = LdsUri.parse("lds://other-bucket/prefix/items/foo?version=LDS20260308.143022.518734Z")
        assert _resolve_uri_name(parsed, ["s3://my-bucket/prefix"]) is None

    def test_tries_multiple_layers(self):
        parsed = LdsUri.parse("lds://bucket-a/pfx-a/item?version=LDS20260308.143022.518734Z")
        layers = ["s3://bucket-a/pfx-a", "s3://bucket-b/pfx-b"]
        assert _resolve_uri_name(parsed, layers) == "item"

    def test_second_layer_matches(self):
        parsed = LdsUri.parse("lds://bucket-b/pfx-b/item?version=LDS20260308.143022.518734Z")
        layers = ["s3://bucket-a/pfx-a", "s3://bucket-b/pfx-b"]
        assert _resolve_uri_name(parsed, layers) == "item"

    def test_relative_uri_returns_name_directly(self):
        parsed = LdsUri.parse("items/foo?version=LDS20260308.143022.518734Z")
        assert _resolve_uri_name(parsed, ["s3://any-bucket/any-prefix"]) == "items/foo"

    def test_returns_none_for_empty_layers(self):
        parsed = LdsUri.parse("lds://bucket/prefix/item?version=LDS20260308.143022.518734Z")
        assert _resolve_uri_name(parsed, []) is None


# ---------------------------------------------------------------------------
# lineage: parents_from (synchronous, no S3 needed)
# ---------------------------------------------------------------------------

class TestParentsFromUnit:
    def test_builds_absolute_uris(self):
        class FakeStore:
            layers = ["s3://my-bucket/my-prefix"]

        meta = {"name": "items/foo", "version": "LDS20260308.143022.518734Z"}
        uris = parents_from(FakeStore(), meta)
        assert len(uris) == 1
        assert uris[0] == "lds://my-bucket/my-prefix/items/foo?version=LDS20260308.143022.518734Z"

    def test_multiple_metadata_dicts(self):
        class FakeStore:
            layers = ["s3://b/p"]

        meta_a = {"name": "a", "version": "LDS20260308.143022.518734Z"}
        meta_b = {"name": "b", "version": "LDS20260308.143022.518735Z"}
        uris = parents_from(FakeStore(), meta_a, meta_b)
        assert len(uris) == 2
        assert "a" in uris[0]
        assert "b" in uris[1]

    def test_no_metadata_returns_empty(self):
        class FakeStore:
            layers = ["s3://b/p"]

        assert parents_from(FakeStore()) == []

    def test_uses_last_layer(self):
        class FakeStore:
            layers = ["s3://read-only/base", "s3://write/layer"]

        meta = {"name": "item", "version": "LDS20260308.143022.518734Z"}
        uris = parents_from(FakeStore(), meta)
        assert "write" in uris[0]
        assert "read-only" not in uris[0]
