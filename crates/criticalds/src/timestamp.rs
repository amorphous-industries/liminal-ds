use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::CriticalDsError;

/// A CDS-format timestamp, e.g. `CDS20260307.191028.123456Z`.
///
/// Fixed-width, lexicographically sortable, microsecond precision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CdsTimestamp(DateTime<Utc>);

impl CdsTimestamp {
    pub fn now() -> Self {
        Self::from_datetime(Utc::now())
    }

    pub fn from_datetime(dt: DateTime<Utc>) -> Self {
        use chrono::Timelike;
        // CDS format stores microsecond precision only; truncate sub-microsecond
        // digits so that round-trip through format/parse is lossless.
        let micros = dt.timestamp_subsec_micros();
        let dt = dt.with_nanosecond(micros * 1_000).unwrap_or(dt);
        CdsTimestamp(dt)
    }

    pub fn as_datetime(&self) -> &DateTime<Utc> {
        &self.0
    }
}

impl fmt::Display for CdsTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let dt = &self.0;
        let micros = dt.timestamp_subsec_micros();
        write!(
            f,
            "CDS{}.{}.{:06}Z",
            dt.format("%Y%m%d"),
            dt.format("%H%M%S"),
            micros
        )
    }
}

impl FromStr for CdsTimestamp {
    type Err = CriticalDsError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let err = |reason: &str| CriticalDsError::InvalidCdsTimestamp {
            value: s.to_string(),
            reason: reason.to_string(),
        };

        // Expected format: CDS20260307.191028.123456Z
        let s = s.strip_prefix("CDS").ok_or_else(|| err("missing 'CDS' prefix"))?;
        let s = s.strip_suffix('Z').ok_or_else(|| err("missing 'Z' suffix"))?;

        // Split into three parts: YYYYMMDD, HHmmss, microseconds
        let parts: Vec<&str> = s.splitn(3, '.').collect();
        if parts.len() != 3 {
            return Err(err("expected format CDS{YYYYMMDD}.{HHmmss}.{microseconds}Z"));
        }

        let date_str = parts[0];
        let time_str = parts[1];
        let micros_str = parts[2];

        if date_str.len() != 8 {
            return Err(err("date component must be 8 digits (YYYYMMDD)"));
        }
        if time_str.len() != 6 {
            return Err(err("time component must be 6 digits (HHmmss)"));
        }
        if micros_str.len() != 6 {
            return Err(err("microseconds component must be 6 digits"));
        }

        let micros: u32 = micros_str
            .parse()
            .map_err(|_| err("microseconds component is not a valid integer"))?;

        let naive_str = format!("{}{}", date_str, time_str);
        let naive = NaiveDateTime::parse_from_str(&naive_str, "%Y%m%d%H%M%S")
            .map_err(|e| err(&format!("could not parse date/time: {e}")))?;

        let dt = naive
            .and_utc();
        // chrono's with_nanosecond takes the full subsecond value in nanoseconds.
        // We store only microsecond precision, so multiply by 1_000.
        use chrono::Timelike;
        let dt = dt
            .with_nanosecond(micros * 1_000)
            .ok_or_else(|| err("could not set subsecond component"))?;

        Ok(CdsTimestamp(dt))
    }
}

impl PartialOrd for CdsTimestamp {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CdsTimestamp {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.cmp(&other.0)
    }
}

impl Serialize for CdsTimestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for CdsTimestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixed_ts() -> CdsTimestamp {
        // 2026-03-07 19:10:28.123456 UTC
        let dt = chrono::NaiveDate::from_ymd_opt(2026, 3, 7)
            .unwrap()
            .and_hms_micro_opt(19, 10, 28, 123_456)
            .unwrap()
            .and_utc();
        CdsTimestamp::from_datetime(dt)
    }

    #[test]
    fn now_formats_correctly() {
        let ts = CdsTimestamp::now();
        let s = ts.to_string();
        assert!(s.starts_with("CDS"), "expected 'CDS' prefix, got: {s}");
        assert!(s.ends_with('Z'), "expected 'Z' suffix, got: {s}");
        // Strip CDS prefix and Z suffix, split into 3 dot-separated segments.
        let inner = s.strip_prefix("CDS").unwrap().strip_suffix('Z').unwrap();
        let parts: Vec<&str> = inner.split('.').collect();
        assert_eq!(parts.len(), 3, "expected 3 segments, got: {parts:?}");
        assert_eq!(parts[0].len(), 8, "date segment must be 8 chars");
        assert_eq!(parts[1].len(), 6, "time segment must be 6 chars");
        assert_eq!(parts[2].len(), 6, "microseconds segment must be 6 chars");
    }

    #[test]
    fn round_trip_to_string_and_parse() {
        let ts = fixed_ts();
        let s = ts.to_string();
        let parsed: CdsTimestamp = s.parse().expect("parse should succeed");
        assert_eq!(ts, parsed);
    }

    #[test]
    fn round_trip_now() {
        let ts = CdsTimestamp::now();
        let s = ts.to_string();
        let parsed: CdsTimestamp = s.parse().expect("parse should succeed");
        assert_eq!(ts, parsed);
    }

    #[test]
    fn ordering_earlier_less_than_later() {
        let ts1 = CdsTimestamp::from_datetime(
            chrono::NaiveDate::from_ymd_opt(2025, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
                .and_utc(),
        );
        let ts2 = CdsTimestamp::from_datetime(
            chrono::NaiveDate::from_ymd_opt(2026, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
                .and_utc(),
        );
        assert!(ts1 < ts2, "earlier timestamp must be less than later one");
        assert!(ts2 > ts1);
        assert_eq!(ts1, ts1);
    }

    #[test]
    fn from_str_rejects_missing_cds_prefix() {
        let result = "20260307.191028.123456Z".parse::<CdsTimestamp>();
        assert!(result.is_err(), "should reject string without 'CDS' prefix");
    }

    #[test]
    fn from_str_rejects_wrong_date_length() {
        // date part is 7 chars instead of 8
        let result = "CDS2026030.191028.123456Z".parse::<CdsTimestamp>();
        assert!(result.is_err(), "should reject date with wrong length");
    }

    #[test]
    fn from_str_rejects_wrong_time_length() {
        // time part is 5 chars instead of 6
        let result = "CDS20260307.19102.123456Z".parse::<CdsTimestamp>();
        assert!(result.is_err(), "should reject time with wrong length");
    }

    #[test]
    fn from_str_rejects_wrong_micros_length() {
        // micros part is 5 chars instead of 6
        let result = "CDS20260307.191028.12345Z".parse::<CdsTimestamp>();
        assert!(result.is_err(), "should reject micros with wrong length");
    }

    #[test]
    fn serde_json_round_trip() {
        let ts = fixed_ts();
        let json = serde_json::to_string(&ts).expect("serialize");
        // Should be a JSON string like `"CDS20260307.191028.123456Z"`
        assert!(json.starts_with('"'), "expected JSON string, got: {json}");
        let parsed: CdsTimestamp = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(ts, parsed);
    }
}

