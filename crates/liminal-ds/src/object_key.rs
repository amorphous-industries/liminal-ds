use uuid::Uuid;

use crate::error::LiminalDsError;
use crate::timestamp::LdsTimestamp;

/// Validates that an item name is nonempty, contains neither `.LDS` (the
/// separator between name and version in object keys) nor NUL, and has no
/// empty, `.` or `..` slash-separated segments. Dots within segments and
/// leading dots (e.g. `.hidden`) are otherwise allowed. Names are limited to
/// 187 UTF-8 bytes per segment and 512 UTF-8 bytes in total.
pub fn validate_item_name(name: &str) -> Result<(), LiminalDsError> {
    let reason = if name.contains(".LDS") {
        "item names must not contain '.LDS'"
    } else if name.is_empty() {
        "item names must not be empty"
    } else if name.split('/').any(|segment| matches!(segment, "" | "." | "..")) {
        "item names must not contain empty, '.' or '..' slash-separated segments"
    } else if name.contains('\0') {
        "item names must not contain NUL characters"
    } else if name.split('/').any(|segment| segment.len() > 187) {
        "item name segments must not exceed 187 UTF-8 bytes"
    } else if name.len() > 512 {
        "item names must not exceed 512 UTF-8 bytes in total"
    } else {
        return Ok(());
    };
    Err(LiminalDsError::InvalidItemName {
        name: name.to_string(),
        reason: reason.to_string(),
    })
}

/// Returns the S3 key prefix for listing all versions of an item.
/// e.g. `objects/my/item.`
pub fn objects_prefix(name: &str) -> String {
    format!("objects/{name}.")
}

/// Returns the key prefix for listing one version across layers.
pub(crate) fn version_prefix(name: &str, version: &LdsTimestamp) -> String {
    format!("objects/{name}.{version}.")
}

/// Returns the S3 object key for a versioned item.
/// e.g. `objects/my/item.LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000`
pub fn object_key(name: &str, version: &LdsTimestamp, id: &Uuid) -> String {
    format!("objects/{name}.{version}.{}", id.as_simple())
}

/// Returns the S3 key for a deletion marker.
///
/// Deletion markers conventionally use `Uuid::nil()` for the UUID segment
/// since they don't represent a real item version — the UUID is only needed
/// to maintain the expected key format.
///
/// e.g. `objects/my/item.LDS20260307.191028.123456Z.00000000000000000000000000000000.DELETED`
pub fn deletion_key(name: &str, version: &LdsTimestamp, id: &Uuid) -> String {
    format!("objects/{name}.{version}.{}.DELETED", id.as_simple())
}

/// Returns the S3 key for a data blob identified by UUID.
/// e.g. `data/550e8400e29b41d4a716446655440000`
pub fn data_key(id: &Uuid) -> String {
    format!("data/{}", id.as_simple())
}

/// Returns the S3 key for a metadata blob identified by UUID.
/// e.g. `metadata/550e8400e29b41d4a716446655440000`
pub fn metadata_key(id: &Uuid) -> String {
    format!("metadata/{}", id.as_simple())
}

/// A parsed object key, representing either a live version or a deletion marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedObjectKey {
    Version {
        name: String,
        version: LdsTimestamp,
        id: Uuid,
    },
    Deletion {
        name: String,
        version: LdsTimestamp,
        id: Uuid,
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

    /// Returns the item UUID.
    pub fn id(&self) -> Uuid {
        match self {
            ParsedObjectKey::Version { id, .. } => *id,
            ParsedObjectKey::Deletion { id, .. } => *id,
        }
    }

    /// Parses an S3 object key (relative to a store root) into a `ParsedObjectKey`.
    ///
    /// Expects keys of the form:
    /// - `objects/{name}.{LDS_TIMESTAMP}.{UUID_HEX}`
    /// - `objects/{name}.{LDS_TIMESTAMP}.{UUID_HEX}.DELETED`
    pub fn parse(key: &str) -> Option<ParsedObjectKey> {
        let rest = key.strip_prefix("objects/")?;

        // Strategy: find the `LDS` marker that starts the timestamp.
        let lds_pos = rest.find(".LDS")?;
        let name = &rest[..lds_pos];
        let after_name = &rest[lds_pos + 1..]; // strip the leading dot

        // The LDS timestamp is fixed-width: `LDS{YYYYMMDD}.{HHmmss}.{µs}Z` = 26 chars
        let ts_len = 26; // LDS(3) + 8 + .(1) + 6 + .(1) + 6 + Z(1)

        if let Some(before_deleted) = after_name.strip_suffix(".DELETED") {
            // `{LDS_TIMESTAMP}.{UUID_HEX}.DELETED`
            if before_deleted.len() <= ts_len || before_deleted.as_bytes()[ts_len] != b'.' {
                return None;
            }
            let ts_str = &before_deleted[..ts_len];
            let uuid_hex = &before_deleted[ts_len + 1..];
            let version: LdsTimestamp = ts_str.parse().ok()?;
            let id = Uuid::parse_str(uuid_hex).ok()?;
            Some(ParsedObjectKey::Deletion {
                name: name.to_string(),
                version,
                id,
            })
        } else {
            // `{LDS_TIMESTAMP}.{UUID_HEX}`
            if after_name.len() <= ts_len || after_name.as_bytes()[ts_len] != b'.' {
                return None;
            }
            let ts_str = &after_name[..ts_len];
            let uuid_hex = &after_name[ts_len + 1..];
            let version: LdsTimestamp = ts_str.parse().ok()?;
            let id = Uuid::parse_str(uuid_hex).ok()?;
            Some(ParsedObjectKey::Version {
                name: name.to_string(),
                version,
                id,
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
    pub id: Uuid,
}

impl PartialOrd for ListEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ListEntry {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.name
            .cmp(&other.name)
            .then(self.version.cmp(&other.version))
            .then(self.is_deleted.cmp(&other.is_deleted))
            .then(self.id.cmp(&other.id))
    }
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

/// An entry from a delimiter-based prefix listing that distinguishes
/// directory prefixes from leaf items.
///
/// Generic over the leaf payload: `PrefixEntry<(ListEntry, usize)>` for
/// lightweight listings, `PrefixEntry<SystemMetadata>` when full metadata
/// is fetched.
#[derive(Debug, Clone)]
pub enum PrefixEntry<T> {
    /// A directory prefix (trailing `/`). No metadata — synthetic grouping.
    Directory(String),
    /// A leaf item.
    Leaf(T),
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
    fn validate_item_names() {
        let cases = [
            ("", false),
            ("/a", false),
            ("a/", false),
            ("a//b", false),
            ("./a", false),
            ("a/./b", false),
            ("a/..", false),
            ("../a", false),
            ("a\0b", false),
            ("foo.LDS.bar", false),
            ("a", true),
            ("a/b/c", true),
            ("config.json", true),
            ("a.b.c", true),
            ("a..b", true),
            (".hidden/x", true),
            (&"a".repeat(187), true),
            (&"é".repeat(94), false),
            (
                &format!("{}/{}/{}", "a".repeat(187), "b".repeat(187), "c".repeat(136)),
                true,
            ),
            (
                &format!("{}/{}/{}", "a".repeat(187), "b".repeat(187), "c".repeat(137)),
                false,
            ),
        ];
        for (name, valid) in cases {
            match validate_item_name(name) {
                Ok(()) => assert!(valid, "expected rejection for {name:?}"),
                Err(LiminalDsError::InvalidItemName { name: rejected, reason }) => {
                    assert!(!valid, "unexpected rejection for {name:?}: {reason}");
                    assert_eq!(rejected, name);
                    assert!(!reason.is_empty());
                }
                Err(other) => panic!("expected InvalidItemName for {name:?}, got: {other:?}"),
            }
        }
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
        assert_eq!(data_key(&id), "data/550e8400e29b41d4a716446655440000");
    }

    #[test]
    fn metadata_key_format() {
        let id = fixed_uuid();
        assert_eq!(metadata_key(&id), "metadata/550e8400e29b41d4a716446655440000");
    }

    #[test]
    fn parse_version_key() {
        let ts = fixed_ts();
        let id = fixed_uuid();
        let key = object_key("my/item", &ts, &id);
        let parsed = ParsedObjectKey::parse(&key).expect("should parse");
        match parsed {
            ParsedObjectKey::Version { name, version, id: parsed_id } => {
                assert_eq!(name, "my/item");
                assert_eq!(version, ts);
                assert_eq!(parsed_id, id);
            }
            other => panic!("expected Version, got: {other:?}"),
        }
    }

    #[test]
    fn parse_deletion_key() {
        let ts = fixed_ts();
        let id = Uuid::nil();
        let key = deletion_key("my/item", &ts, &id);
        let parsed = ParsedObjectKey::parse(&key).expect("should parse");
        match parsed {
            ParsedObjectKey::Deletion { name, version, id: parsed_id } => {
                assert_eq!(name, "my/item");
                assert_eq!(version, ts);
                assert_eq!(parsed_id, id);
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
    fn parse_returns_none_for_no_lds_component() {
        let key = "objects/my/item.notaldskey";
        assert!(ParsedObjectKey::parse(key).is_none());
    }

    #[test]
    fn parse_returns_none_for_missing_uuid() {
        let ts = fixed_ts();
        // Key without UUID segment should not parse
        let key = format!("objects/my/item.{ts}");
        assert!(ParsedObjectKey::parse(&key).is_none());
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
                assert_eq!(parsed_id, id);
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
        assert_eq!(parsed.id(), id);
    }

    #[test]
    fn list_entry_from_version_key() {
        let ts = fixed_ts();
        let id = fixed_uuid();
        let key = object_key("item", &ts, &id);
        let parsed = ParsedObjectKey::parse(&key).unwrap();
        let entry = ListEntry::from(parsed);
        assert_eq!(entry.name, "item");
        assert_eq!(entry.version, ts);
        assert!(!entry.is_deleted);
        assert_eq!(entry.id, id);
    }

    #[test]
    fn list_entry_from_deletion_key() {
        let ts = fixed_ts();
        let id = Uuid::nil();
        let key = deletion_key("item", &ts, &id);
        let parsed = ParsedObjectKey::parse(&key).unwrap();
        let entry = ListEntry::from(parsed);
        assert!(entry.is_deleted);
        assert_eq!(entry.id, id);
    }
}
