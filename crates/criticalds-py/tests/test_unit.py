"""Unit tests for the criticalds Python bindings.

These tests exercise the module-level functions (cds_to_datetime,
datetime_to_cds) and stub-level validation. They do not require AWS
credentials or a real S3 bucket.
"""

import datetime
import pytest

import criticalds


# ---------------------------------------------------------------------------
# cds_to_datetime
# ---------------------------------------------------------------------------

class TestCdsToDatetime:
    def test_round_trip_fixed_timestamp(self):
        cds = "CDS20260307.191028.123456Z"
        dt = criticalds.cds_to_datetime(cds)
        assert dt.year == 2026
        assert dt.month == 3
        assert dt.day == 7
        assert dt.hour == 19
        assert dt.minute == 10
        assert dt.second == 28
        assert dt.microsecond == 123456

    def test_returns_utc_aware_datetime(self):
        dt = criticalds.cds_to_datetime("CDS20260307.191028.123456Z")
        assert dt.tzinfo is not None
        assert dt.utcoffset() == datetime.timedelta(0)

    def test_invalid_cds_raises_value_error(self):
        with pytest.raises(ValueError):
            criticalds.cds_to_datetime("not-a-cds-timestamp")

    def test_missing_prefix_raises_value_error(self):
        with pytest.raises(ValueError):
            criticalds.cds_to_datetime("20260307.191028.123456Z")


# ---------------------------------------------------------------------------
# datetime_to_cds
# ---------------------------------------------------------------------------

class TestDatetimeToCds:
    def test_round_trip_utc_datetime(self):
        dt = datetime.datetime(2026, 3, 7, 19, 10, 28, 123456, tzinfo=datetime.timezone.utc)
        cds = criticalds.datetime_to_cds(dt)
        assert cds == "CDS20260307.191028.123456Z"

    def test_non_utc_timezone_converted(self):
        # +01:00 — should be converted to UTC before formatting
        tz = datetime.timezone(datetime.timedelta(hours=1))
        dt = datetime.datetime(2026, 3, 7, 20, 10, 28, 123456, tzinfo=tz)
        cds = criticalds.datetime_to_cds(dt)
        assert cds == "CDS20260307.191028.123456Z"

    def test_naive_datetime_raises_value_error(self):
        dt = datetime.datetime(2026, 3, 7, 19, 10, 28)  # no tzinfo
        with pytest.raises(ValueError, match="timezone-aware"):
            criticalds.datetime_to_cds(dt)


# ---------------------------------------------------------------------------
# cds_to_datetime / datetime_to_cds round-trip
# ---------------------------------------------------------------------------

class TestRoundTrip:
    def test_cds_to_datetime_to_cds(self):
        original = "CDS20260307.191028.123456Z"
        dt = criticalds.cds_to_datetime(original)
        back = criticalds.datetime_to_cds(dt)
        assert back == original

    def test_datetime_to_cds_to_datetime(self):
        original = datetime.datetime(2026, 3, 7, 19, 10, 28, 123456, tzinfo=datetime.timezone.utc)
        cds = criticalds.datetime_to_cds(original)
        back = criticalds.cds_to_datetime(cds)
        assert back == original
