use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::CriticalDsError;

/// A CDS-format timestamp, e.g. `CDS20260307.191028.123456Z`.
///
/// Fixed-width, lexicographically sortable, microsecond precision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CdsTimestamp(DateTime<Utc>);

impl CdsTimestamp {
    pub fn now() -> Self {
        CdsTimestamp(Utc::now())
    }

    pub fn from_datetime(dt: DateTime<Utc>) -> Self {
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
        // Set the subsecond component in nanoseconds (micros * 1000).
        use chrono::Timelike;
        let dt = dt
            .with_nanosecond(micros * 1_000)
            .ok_or_else(|| err("could not set nanoseconds"))?;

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

