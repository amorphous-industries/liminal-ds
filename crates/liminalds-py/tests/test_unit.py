"""Unit tests for the liminalds Python bindings.

These tests exercise the module-level functions (lds_to_datetime,
datetime_to_lds) and stub-level validation. They do not require AWS
credentials or a real S3 bucket.
"""

import datetime
import pytest

import liminalds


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
