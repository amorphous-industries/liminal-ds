use std::{fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

use crate::{error::LiminalDsError, timestamp::LdsTimestamp};

/// Whether a tail is exactly 32 lowercase ASCII hexadecimal bytes.
pub(crate) fn is_valid_tail(tail: &str) -> bool {
    tail.len() == 32 && tail.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// A full, canonical LDS version: `{timestamp}.{tail}`.
///
/// Example: `LDS20260307.191028.123456Z.0123456789abcdef0123456789abcdef`.
/// Ordering compares the timestamp first, then the tail, matching canonical
/// token ordering and the existing physical object-key suffix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LdsVersion {
    timestamp: LdsTimestamp,
    tail: Uuid,
}

impl LdsVersion {
    pub fn new() -> Self {
        Self {
            timestamp: LdsTimestamp::now(),
            tail: Uuid::new_v4(),
        }
    }

    pub fn timestamp(&self) -> &LdsTimestamp {
        &self.timestamp
    }

    pub(crate) fn tail(&self) -> impl fmt::Display {
        self.tail.simple()
    }
}

impl fmt::Display for LdsVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.timestamp, self.tail())
    }
}

impl FromStr for LdsVersion {
    type Err = LiminalDsError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let err = |reason: &str| LiminalDsError::InvalidVersion {
            value: value.to_owned(),
            reason: reason.to_owned(),
        };
        // Check ASCII before byte-indexed string slicing, including on errors.
        if value.len() != 59 || !value.is_ascii() {
            return Err(err("version must be exactly 59 ASCII bytes"));
        }
        if value.as_bytes()[26] != b'.' {
            return Err(err("expected '.' between timestamp and tail"));
        }
        let timestamp = LdsTimestamp::parse(&value[..26]).map_err(|reason| err(&reason))?;
        let tail = &value[27..];
        if !is_valid_tail(tail) {
            return Err(err(
                "tail must contain exactly 32 lowercase hexadecimal digits",
            ));
        }
        let tail = Uuid::parse_str(tail).map_err(|_| err("invalid tail"))?;
        Ok(Self { timestamp, tail })
    }
}

impl Serialize for LdsVersion {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for LdsVersion {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_round_trip_order_and_validate() {
        let ordered = [
            "LDS20260307.191028.123456Z.00000000000000000000000000000001",
            "LDS20260307.191028.123456Z.ffffffffffffffffffffffffffffffff",
            "LDS20260307.191028.123457Z.00000000000000000000000000000000",
        ];
        let mut previous = None;
        for text in ordered {
            let version: LdsVersion = text.parse().unwrap();
            assert_eq!(version.to_string(), text);
            assert_eq!(
                serde_json::from_str::<LdsVersion>(&serde_json::to_string(&version).unwrap())
                    .unwrap(),
                version
            );
            if let Some(previous) = previous {
                assert!(previous < version);
            }
            previous = Some(version);
        }
        for text in [
            "LDS20260307.191028.123456Z",
            "LDS20260307.191028.123456Z.01234567-89ab-cdef-0123-456789abcdef",
            "LDS20260307.191028.123456Z.0123456789ABCDEF0123456789ABCDEF",
            "LDS20260307.191028.123456Z.0123456789abcdef",
        ] {
            assert!(matches!(
                text.parse::<LdsVersion>(),
                Err(LiminalDsError::InvalidVersion { .. })
            ));
        }
    }
}
