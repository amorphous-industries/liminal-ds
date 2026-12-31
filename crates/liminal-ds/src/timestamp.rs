use std::fmt;

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Serialize, Serializer};

/// A microsecond-precision UTC datetime helper for LDS versions.
///
/// Public parsing is provided by `LdsVersion`, not this helper.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LdsTimestamp(DateTime<Utc>);

impl LdsTimestamp {
    pub fn now() -> Self {
        Self::from_datetime(Utc::now())
    }

    pub fn from_datetime(dt: DateTime<Utc>) -> Self {
        use chrono::Timelike;
        // Truncate sub-microsecond digits, preserving the existing datetime API.
        let micros = dt.timestamp_subsec_micros();
        let dt = dt.with_nanosecond(micros * 1_000).unwrap_or(dt);
        LdsTimestamp(dt)
    }

    pub fn as_datetime(&self) -> &DateTime<Utc> {
        &self.0
    }

    /// Parse only the fixed-width timestamp component of a canonical version.
    pub(crate) fn parse(s: &str) -> Result<Self, String> {
        if s.len() != 26 || !s.is_ascii() {
            return Err("timestamp must be exactly 26 ASCII bytes".into());
        }
        let bytes = s.as_bytes();
        if &bytes[..3] != b"LDS" || bytes[11] != b'.' || bytes[18] != b'.' || bytes[25] != b'Z' {
            return Err("expected timestamp format LDSYYYYMMDD.HHMMSS.ffffffZ".into());
        }
        if !bytes[3..11]
            .iter()
            .chain(&bytes[12..18])
            .chain(&bytes[19..25])
            .all(u8::is_ascii_digit)
        {
            return Err("timestamp components must contain only ASCII digits".into());
        }
        // Every component is now known to contain only ASCII digits.
        let number = |start: usize, end: usize| -> u32 {
            bytes[start..end]
                .iter()
                .fold(0, |n, digit| n * 10 + u32::from(digit - b'0'))
        };
        let second = number(16, 18);
        if second > 59 {
            return Err(
                "seconds must be between 00 and 59 (leap seconds are not supported)".into(),
            );
        }
        let date = NaiveDate::from_ymd_opt(number(3, 7) as i32, number(7, 9), number(9, 11))
            .ok_or_else(|| "invalid calendar date".to_string())?;
        let dt = date
            .and_hms_micro_opt(number(12, 14), number(14, 16), second, number(19, 25))
            .ok_or_else(|| "invalid time".to_string())?;
        Ok(Self(dt.and_utc()))
    }
}

impl Serialize for LdsTimestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl fmt::Display for LdsTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let dt = &self.0;
        write!(
            f,
            "LDS{}.{}.{:06}Z",
            dt.format("%Y%m%d"),
            dt.format("%H%M%S"),
            dt.timestamp_subsec_micros()
        )
    }
}
