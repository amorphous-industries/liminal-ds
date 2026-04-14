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
/// e.g. `objects/my/item.LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000`
pub fn object_key(name: &str, version: &LdsTimestamp, id: &Uuid) -> String {
    format!("objects/{name}.{version}.{}", id.as_simple())
}

/// Returns the S3 key for a deletion marker.
/// e.g. `objects/my/item.LDS20260307.191028.123456Z.00000000000000000000000000000000.DELETED`
pub fn deletion_key(name: &str, version: &LdsTimestamp, id: &Uuid) -> String {
    format!("objects/{name}.{version}.{}.DELETED", id.as_simple())
}

/// Returns the S3 key for a data blob identified by UUID.
/// e.g. `data/550e8400-e29b-41d4-a716-446655440000`
pub fn data_key(id: &Uuid) -> String {
    format!("data/{id}")
}

/// A parsed object key, representing either a live version or a deletion marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedObjectKey {
    Version {
        name: String,
        version: LdsTimestamp,
        id: Option<Uuid>,
    },
    Deletion {
        name: String,
        version: LdsTimestamp,
        id: Option<Uuid>,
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

    /// Returns the item UUID if present (new-format keys only).
    pub fn id(&self) -> Option<Uuid> {
        match self {
            ParsedObjectKey::Version { id, .. } => *id,
            ParsedObjectKey::Deletion { id, .. } => *id,
        }
    }

    /// Parses an S3 object key (relative to a store root) into a `ParsedObjectKey`.
    ///
    /// Expects keys of the form:
    /// - `objects/{name}.{LDS_TIMESTAMP}` (old format, no UUID)
    /// - `objects/{name}.{LDS_TIMESTAMP}.{UUID_HEX}` (new format)
    /// - `objects/{name}.{LDS_TIMESTAMP}.DELETED`
    pub fn parse(key: &str) -> Option<ParsedObjectKey> {
        let rest = key.strip_prefix("objects/")?;

        // A LDS timestamp looks like `LDS20260307.191028.123456Z` — 3 dot-separated segments
        // after the `LDS` prefix. The full key suffix is `{name}.{ts}` or `{name}.{ts}.DELETED`
        // or `{name}.{ts}.{UUID_HEX}`.
        //
        // Strategy: find the `LDS` marker that starts the timestamp.
        let cds_pos = rest.find(".LDS")?;
        let name = &rest[..cds_pos];
        let after_name = &rest[cds_pos + 1..]; // strip the leading dot

        // The LDS timestamp is fixed-width: `LDS{YYYYMMDD}.{HHmmss}.{µs}Z` = 26 chars
        let ts_len = 26; // LDS(3) + 8 + .(1) + 6 + .(1) + 6 + Z(1)

        if let Some(before_deleted) = after_name.strip_suffix(".DELETED") {
            // New format: `{LDS_TIMESTAMP}.{UUID_HEX}.DELETED`
            // Old format: `{LDS_TIMESTAMP}.DELETED`
            if before_deleted.len() > ts_len && before_deleted.as_bytes()[ts_len] == b'.' {
                let ts_str = &before_deleted[..ts_len];
                let uuid_hex = &before_deleted[ts_len + 1..];
                let version: LdsTimestamp = ts_str.parse().ok()?;
                let id = Uuid::parse_str(uuid_hex).ok()?;
                Some(ParsedObjectKey::Deletion {
                    name: name.to_string(),
                    version,
                    id: Some(id),
                })
            } else {
                let version: LdsTimestamp = before_deleted.parse().ok()?;
                Some(ParsedObjectKey::Deletion {
                    name: name.to_string(),
                    version,
                    id: None,
                })
            }
        } else {
            // New format: `{LDS_TIMESTAMP}.{UUID_HEX}`
            // Old format: `{LDS_TIMESTAMP}`
            if after_name.len() > ts_len && after_name.as_bytes()[ts_len] == b'.' {
                let ts_str = &after_name[..ts_len];
                let uuid_hex = &after_name[ts_len + 1..];
                let version: LdsTimestamp = ts_str.parse().ok()?;
                let id = Uuid::parse_str(uuid_hex).ok()?;
                Some(ParsedObjectKey::Version {
                    name: name.to_string(),
                    version,
                    id: Some(id),
                })
            } else {
                // Old format: no UUID
                let version: LdsTimestamp = after_name.parse().ok()?;
                Some(ParsedObjectKey::Version {
                    name: name.to_string(),
                    version,
                    id: None,
                })
            }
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
    pub id: Option<Uuid>,
}

impl From<ParsedObjectKey> for ListEntry {
    fn from(key: ParsedObjectKey) -> Self {
        ListEntry {
            is_deleted: key.is_deleted(),
            id: key.id(),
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

    fn fixed_uuid() -> Uuid {
        Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap()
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
        let id = fixed_uuid();
        let key = object_key("my/item", &ts, &id);
        assert_eq!(key, format!("objects/my/item.{ts}.{}", id.as_simple()));
    }

    #[test]
    fn deletion_key_format() {
        let ts = fixed_ts();
        let id = Uuid::nil();
        let key = deletion_key("my/item", &ts, &id);
        assert_eq!(
            key,
            format!("objects/my/item.{ts}.{}.DELETED", id.as_simple())
        );
    }

    #[test]
    fn data_key_format() {
        let id = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        assert_eq!(data_key(&id), "data/550e8400-e29b-41d4-a716-446655440000");
    }

    #[test]
    fn parse_version_key_with_uuid() {
        let ts = fixed_ts();
        let id = fixed_uuid();
        let key = object_key("my/item", &ts, &id);
        let parsed = ParsedObjectKey::parse(&key).expect("should parse");
        match parsed {
            ParsedObjectKey::Version { name, version, id: parsed_id } => {
                assert_eq!(name, "my/item");
                assert_eq!(version, ts);
                assert_eq!(parsed_id, Some(id));
            }
            other => panic!("expected Version, got: {other:?}"),
        }
    }

    #[test]
    fn parse_version_key_old_format_no_uuid() {
        let ts = fixed_ts();
        // Old format: no UUID segment
        let key = format!("objects/my/item.{ts}");
        let parsed = ParsedObjectKey::parse(&key).expect("should parse old format");
        match parsed {
            ParsedObjectKey::Version { name, version, id } => {
                assert_eq!(name, "my/item");
                assert_eq!(version, ts);
                assert_eq!(id, None);
            }
            other => panic!("expected Version, got: {other:?}"),
        }
    }

    #[test]
    fn parse_deletion_key_with_uuid() {
        let ts = fixed_ts();
        let id = Uuid::nil();
        let key = deletion_key("my/item", &ts, &id);
        let parsed = ParsedObjectKey::parse(&key).expect("should parse");
        match parsed {
            ParsedObjectKey::Deletion { name, version, id: parsed_id } => {
                assert_eq!(name, "my/item");
                assert_eq!(version, ts);
                assert_eq!(parsed_id, Some(id));
            }
            other => panic!("expected Deletion, got: {other:?}"),
        }
    }

    #[test]
    fn parse_deletion_key_old_format() {
        let ts = fixed_ts();
        let key = format!("objects/my/item.{ts}.DELETED");
        let parsed = ParsedObjectKey::parse(&key).expect("should parse old deletion format");
        match parsed {
            ParsedObjectKey::Deletion { name, version, id } => {
                assert_eq!(name, "my/item");
                assert_eq!(version, ts);
                assert_eq!(id, None);
            }
            other => panic!("expected Deletion, got: {other:?}"),
        }
    }

    #[test]
    fn parse_returns_none_for_wrong_prefix() {
        let ts = fixed_ts();
        let id = fixed_uuid();
        let key = format!("data/my/item.{ts}.{}", id.as_simple());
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
        let id = fixed_uuid();
        let key = object_key("models/classifier.json", &ts, &id);
        let parsed = ParsedObjectKey::parse(&key).expect("should parse dotted name");
        match parsed {
            ParsedObjectKey::Version { name, version, id: parsed_id } => {
                assert_eq!(name, "models/classifier.json");
                assert_eq!(version, ts);
                assert_eq!(parsed_id, Some(id));
            }
            other => panic!("expected Version, got: {other:?}"),
        }
    }

    #[test]
    fn parse_multi_dotted_name() {
        let ts = fixed_ts();
        let id = fixed_uuid();
        let key = object_key("a.b.c", &ts, &id);
        let parsed = ParsedObjectKey::parse(&key).expect("should parse multi-dotted name");
        assert_eq!(parsed.name(), "a.b.c");
        assert_eq!(parsed.id(), Some(id));
    }

    #[test]
    fn list_entry_from_version_key_has_id() {
        let ts = fixed_ts();
        let id = fixed_uuid();
        let key = object_key("item", &ts, &id);
        let parsed = ParsedObjectKey::parse(&key).unwrap();
        let entry = ListEntry::from(parsed);
        assert_eq!(entry.name, "item");
        assert_eq!(entry.version, ts);
        assert!(!entry.is_deleted);
        assert_eq!(entry.id, Some(id));
    }

    #[test]
    fn list_entry_from_old_format_has_no_id() {
        let ts = fixed_ts();
        let key = format!("objects/item.{ts}");
        let parsed = ParsedObjectKey::parse(&key).unwrap();
        let entry = ListEntry::from(parsed);
        assert_eq!(entry.id, None);
    }

    #[test]
    fn list_entry_from_deletion_has_id() {
        let ts = fixed_ts();
        let id = Uuid::nil();
        let key = deletion_key("item", &ts, &id);
        let parsed = ParsedObjectKey::parse(&key).unwrap();
        let entry = ListEntry::from(parsed);
        assert!(entry.is_deleted);
        assert_eq!(entry.id, Some(id));
    }
}
