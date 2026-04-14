use uuid::Uuid;

use crate::error::LiminalDsError;
use crate::timestamp::LdsTimestamp;

/// Validates that an item name does not contain `.LDS` (the separator between
/// name and version in S3 object keys). Dots are otherwise allowed.
pub fn validate_item_name(name: &str) -> Result<(), LiminalDsError> {
    if name.contains(".LDS") {
        return Err(LiminalDsError::InvalidItemName {
            name: name.to_string(),
        });
    }
    Ok(())
}

/// Returns the S3 key prefix for listing all versions of an item.
/// e.g. `objects/my/item.`
pub fn objects_prefix(name: &str) -> String {
    format!("objects/{name}.")
}

/// Returns the S3 object key for a versioned item.
/// e.g. `objects/my/item.LDS20260307.191028.123456Z`
pub fn object_key(name: &str, version: &LdsTimestamp) -> String {
    format!("objects/{name}.{version}")
}

/// Returns the S3 key for a deletion marker.
/// e.g. `objects/my/item.LDS20260307.191028.123456Z.DELETED`
pub fn deletion_key(name: &str, version: &LdsTimestamp) -> String {
    format!("objects/{name}.{version}.DELETED")
}

/// Returns the S3 key for a data blob identified by UUID.
/// e.g. `data/550e8400-e29b-41d4-a716-446655440000`
pub fn data_key(id: &Uuid) -> String {
    format!("data/{id}")
}

/// Returns the S3 key for a metadata blob identified by UUID.
/// e.g. `metadata/550e8400-e29b-41d4-a716-446655440000`
pub fn metadata_key(id: &Uuid) -> String {
    format!("metadata/{id}")
}

/// A parsed object key, representing either a live version or a deletion marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedObjectKey {
    Version {
        name: String,
        version: LdsTimestamp,
    },
    Deletion {
        name: String,
        version: LdsTimestamp,
    },
}

impl ParsedObjectKey {
    /// Returns the item name for this key.
    pub fn name(&self) -> &str {
        match self {
            ParsedObjectKey::Version { name, .. } => name,
            ParsedObjectKey::Deletion { name, .. } => name,
        }
    }

    /// Returns the version timestamp for this key.
    pub fn version(&self) -> &LdsTimestamp {
        match self {
            ParsedObjectKey::Version { version, .. } => version,
            ParsedObjectKey::Deletion { version, .. } => version,
        }
    }

    /// Returns `true` if this key represents a deletion marker.
    pub fn is_deleted(&self) -> bool {
        matches!(self, ParsedObjectKey::Deletion { .. })
    }

    /// Parses an S3 object key (relative to a store root) into a `ParsedObjectKey`.
    ///
    /// Expects keys of the form:
    /// - `objects/{name}.{CDS_TIMESTAMP}`
    /// - `objects/{name}.{CDS_TIMESTAMP}.DELETED`
    pub fn parse(key: &str) -> Option<ParsedObjectKey> {
        let rest = key.strip_prefix("objects/")?;

        // A LDS timestamp looks like `LDS20260307.191028.123456Z` — 3 dot-separated segments
        // after the `LDS` prefix. The full key suffix is `{name}.{ts}` or `{name}.{ts}.DELETED`.
        //
        // Strategy: find the `LDS` marker that starts the timestamp.
        let cds_pos = rest.find(".LDS")?;
        let name = &rest[..cds_pos];
        let after_name = &rest[cds_pos + 1..]; // strip the leading dot

        if let Some(ts_str) = after_name.strip_suffix(".DELETED") {
            let version: LdsTimestamp = ts_str.parse().ok()?;
            Some(ParsedObjectKey::Deletion {
                name: name.to_string(),
                version,
            })
        } else {
            let version: LdsTimestamp = after_name.parse().ok()?;
            Some(ParsedObjectKey::Version {
                name: name.to_string(),
                version,
            })
        }
    }
}

/// A lightweight listing entry derived from an S3 object key, without
/// fetching the full [`crate::SystemMetadata`] blob.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListEntry {
    pub name: String,
    pub version: LdsTimestamp,
    pub is_deleted: bool,
}

impl From<ParsedObjectKey> for ListEntry {
    fn from(key: ParsedObjectKey) -> Self {
        ListEntry {
            is_deleted: key.is_deleted(),
            name: key.name().to_string(),
            version: *key.version(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixed_ts() -> LdsTimestamp {
        let dt = chrono::NaiveDate::from_ymd_opt(2026, 3, 7)
            .unwrap()
            .and_hms_micro_opt(19, 10, 28, 123_456)
            .unwrap()
            .and_utc();
        LdsTimestamp::from_datetime(dt)
    }

    #[test]
    fn validate_valid_name() {
        assert!(validate_item_name("valid/name").is_ok());
    }

    #[test]
    fn validate_name_with_dot_ok() {
        assert!(validate_item_name("config.json").is_ok());
        assert!(validate_item_name("a.b.c").is_ok());
    }

    #[test]
    fn validate_name_with_lds_marker_errors() {
        let result = validate_item_name("foo.LDS.bar");
        assert!(result.is_err());
        match result.unwrap_err() {
            crate::error::LiminalDsError::InvalidItemName { name } => {
                assert_eq!(name, "foo.LDS.bar");
            }
            other => panic!("expected InvalidItemName, got: {other:?}"),
        }
    }

    #[test]
    fn validate_empty_name_ok() {
        assert!(validate_item_name("").is_ok());
    }

    #[test]
    fn object_key_format() {
        let ts = fixed_ts();
        let key = object_key("my/item", &ts);
        assert_eq!(key, format!("objects/my/item.{ts}"));
    }

    #[test]
    fn deletion_key_format() {
        let ts = fixed_ts();
        let key = deletion_key("my/item", &ts);
        assert_eq!(key, format!("objects/my/item.{ts}.DELETED"));
    }

    #[test]
    fn data_key_format() {
        let id = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        assert_eq!(data_key(&id), "data/550e8400-e29b-41d4-a716-446655440000");
    }

    #[test]
    fn metadata_key_format() {
        let id = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        assert_eq!(
            metadata_key(&id),
            "metadata/550e8400-e29b-41d4-a716-446655440000"
        );
    }

    #[test]
    fn parse_version_key() {
        let ts = fixed_ts();
        let key = object_key("my/item", &ts);
        let parsed = ParsedObjectKey::parse(&key).expect("should parse");
        match parsed {
            ParsedObjectKey::Version { name, version } => {
                assert_eq!(name, "my/item");
                assert_eq!(version, ts);
            }
            other => panic!("expected Version, got: {other:?}"),
        }
    }

    #[test]
    fn parse_deletion_key() {
        let ts = fixed_ts();
        let key = deletion_key("my/item", &ts);
        let parsed = ParsedObjectKey::parse(&key).expect("should parse");
        match parsed {
            ParsedObjectKey::Deletion { name, version } => {
                assert_eq!(name, "my/item");
                assert_eq!(version, ts);
            }
            other => panic!("expected Deletion, got: {other:?}"),
        }
    }

    #[test]
    fn parse_returns_none_for_wrong_prefix() {
        let ts = fixed_ts();
        let key = format!("data/my/item.{ts}");
        assert!(ParsedObjectKey::parse(&key).is_none());
    }

    #[test]
    fn parse_returns_none_for_no_cds_component() {
        // No LDS timestamp in the key
        let key = "objects/my/item.notacdskey";
        assert!(ParsedObjectKey::parse(key).is_none());
    }

    #[test]
    fn parse_dotted_name() {
        let ts = fixed_ts();
        let key = object_key("models/classifier.json", &ts);
        let parsed = ParsedObjectKey::parse(&key).expect("should parse dotted name");
        match parsed {
            ParsedObjectKey::Version { name, version } => {
                assert_eq!(name, "models/classifier.json");
                assert_eq!(version, ts);
            }
            other => panic!("expected Version, got: {other:?}"),
        }
    }

    #[test]
    fn parse_multi_dotted_name() {
        let ts = fixed_ts();
        let key = object_key("a.b.c", &ts);
        let parsed = ParsedObjectKey::parse(&key).expect("should parse multi-dotted name");
        assert_eq!(parsed.name(), "a.b.c");
    }
}
