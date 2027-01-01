use crate::error::LiminalDsError;
use crate::version::{LdsVersion, is_valid_tail};

pub(crate) const STREAM_EVENT_ROOT: &str = "events/stream/";
pub(crate) const STAGING_ROOT: &str = "staging/";
pub(crate) const REMOVED_LABEL_BODY: &[u8] = b"DELETED";

/// Validates that an item name is nonempty, contains neither `.LDS` (the
/// version separator), `.LABEL` (the prefix-label separator), nor NUL, and has no
/// empty, `.` or `..` slash-separated segments. Dots within segments and
/// leading dots (e.g. `.hidden`) are otherwise allowed. Names are limited to
/// 187 UTF-8 bytes per segment and 512 UTF-8 bytes in total.
pub fn validate_item_name(name: &str) -> Result<(), LiminalDsError> {
    let reason = if name.contains(".LDS") {
        "item names must not contain '.LDS'"
    } else if name.contains(".LABEL") {
        "item names must not contain '.LABEL'"
    } else if name.is_empty() {
        "item names must not be empty"
    } else if name
        .split('/')
        .any(|segment| matches!(segment, "" | "." | ".."))
    {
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

/// Validates a short, lowercase prefix label.
pub(crate) fn validate_label(label: &str) -> Result<(), LiminalDsError> {
    if !(1..=40).contains(&label.len())
        || !label.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
    {
        return Err(LiminalDsError::InvalidParameter {
            name: "label".to_string(),
            reason: "labels must contain 1–40 characters from a-z, 0-9, '-' and '_'".to_string(),
        });
    }
    Ok(())
}

/// Validates a non-root, store-relative prefix ending in `/`.
pub(crate) fn validate_labeled_prefix(prefix: &str) -> Result<(), LiminalDsError> {
    let name = prefix.strip_suffix('/').ok_or_else(|| LiminalDsError::InvalidParameter {
        name: "prefix".to_string(),
        reason: "a labeled prefix must end in '/'".to_string(),
    })?;
    validate_item_name(name).map_err(|error| LiminalDsError::InvalidParameter {
        name: "prefix".to_string(),
        reason: error.to_string(),
    })
}

/// Returns the listing prefix for all labels of one validated prefix.
pub(crate) fn prefix_labels_prefix(prefix: &str) -> String {
    let name = prefix.strip_suffix('/').expect("validated labeled prefix");
    format!("objects/{name}.LABEL.")
}

/// Returns the replaceable key for a validated prefix and label.
pub(crate) fn label_key(prefix: &str, label: &str) -> String {
    format!("{}{label}", prefix_labels_prefix(prefix))
}

/// Parses a label key into (trailing-slash prefix, label, key relative to `objects/`).
pub(crate) fn parse_label_key(key: &str) -> Option<(String, &str, &str)> {
    if key.contains(".LDS") {
        return None;
    }
    let relative_key = key.strip_prefix("objects/")?;
    let (name, label) = relative_key.split_once(".LABEL.")?;
    validate_label(label).ok()?;
    let prefix = format!("{name}/");
    validate_labeled_prefix(&prefix).ok()?;
    Some((prefix, label, relative_key))
}

/// Returns the S3 key prefix for listing all versions of an item.
/// e.g. `objects/my/item.`
pub fn objects_prefix(name: &str) -> String {
    format!("objects/{name}.")
}

/// Returns the exact full-token prefix for listing one version across layers.
/// Matches both the live key and its `.DELETED` marker.
pub(crate) fn version_prefix(name: &str, version: &LdsVersion) -> String {
    format!("objects/{name}.{version}")
}

/// Returns the S3 object key for a versioned item.
/// e.g. `objects/my/item.LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000`
pub fn object_key(name: &str, version: &LdsVersion) -> String {
    format!("objects/{name}.{version}")
}

/// Returns the S3 key for a deletion marker.
///
/// e.g. `objects/my/item.LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000.DELETED`
pub fn deletion_key(name: &str, version: &LdsVersion) -> String {
    format!("objects/{name}.{version}.DELETED")
}

/// Returns the S3 key for a data blob located by its version tail.
/// e.g. `data/550e8400e29b41d4a716446655440000`
pub fn data_key(version: &LdsVersion) -> String {
    format!("data/{}", version.tail())
}

/// Returns the S3 key for a metadata blob located by its version tail.
/// e.g. `metadata/550e8400e29b41d4a716446655440000`
pub fn metadata_key(version: &LdsVersion) -> String {
    format!("metadata/{}", version.tail())
}

/// Returns the start-event key for an append stream.
pub fn stream_event_key(name: &str, version: &LdsVersion) -> String {
    format!("{STREAM_EVENT_ROOT}{name}.{version}")
}

/// Parses a stream start-event key into its name and version.
pub(crate) fn parse_stream_event_key(key: &str) -> Option<ListEntry> {
    let rest = key.strip_prefix(STREAM_EVENT_ROOT)?;
    let (name, token) = rest.split_once(".LDS")?;
    Some(ListEntry {
        name: name.to_string(),
        version: format!("LDS{token}").parse().ok()?,
        is_deleted: false,
    })
}

/// Returns the segment directory prefix for one validated tail.
pub(crate) fn staging_tail_prefix(tail: &str) -> Option<String> {
    if is_valid_tail(tail) {
        Some(format!("{STAGING_ROOT}{tail}/"))
    } else {
        None
    }
}

/// Parses a head key or segment directory from a delimited staging listing.
pub(crate) fn staging_entry_tail(key: &str) -> Option<&str> {
    let rest = key.strip_prefix(STAGING_ROOT)?;
    let tail = rest.strip_suffix(".head").or_else(|| rest.strip_suffix('/'))?;
    if !is_valid_tail(tail) {
        return None;
    }
    Some(tail)
}

/// Returns the staging identifier for an append stream.
pub fn staging_tail(version: &LdsVersion) -> String {
    version.tail().to_string()
}

/// Returns the prefix containing a stream's ordered segments.
pub fn staging_prefix(version: &LdsVersion) -> String {
    format!("{STAGING_ROOT}{}/", version.tail())
}

/// Returns a segment key, ordered by its exclusive end offset.
pub fn staging_segment_key(version: &LdsVersion, end: u64) -> String {
    format!("{}{end:020}", staging_prefix(version))
}

/// Parses a stream segment's exclusive end offset.
pub(crate) fn staging_segment_end(version: &LdsVersion, key: &str) -> Option<u64> {
    let prefix = staging_prefix(version);
    let end = key.strip_prefix(&prefix)?;
    if end.len() != 20 || !end.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    end.parse().ok()
}

/// Returns the durable head key for an append stream.
pub fn staging_head_key(version: &LdsVersion) -> String {
    staging_head_key_for_tail(&staging_tail(version)).expect("version has a valid tail")
}

/// Returns the exact head key for a validated staging tail.
pub(crate) fn staging_head_key_for_tail(tail: &str) -> Option<String> {
    if is_valid_tail(tail) {
        Some(format!("{STAGING_ROOT}{tail}.head"))
    } else {
        None
    }
}

/// A parsed object key, representing either a live version or a deletion marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedObjectKey {
    Version {
        name: String,
        version: LdsVersion,
    },
    Deletion {
        name: String,
        version: LdsVersion,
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

    /// Returns the full version token for this key.
    pub fn version(&self) -> &LdsVersion {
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
    /// - `objects/{name}.{version}`
    /// - `objects/{name}.{version}.DELETED`
    pub fn parse(key: &str) -> Option<ParsedObjectKey> {
        let rest = key.strip_prefix("objects/")?;

        let (name, _) = rest.split_once(".LDS")?;
        // The delimiter ends at a character boundary, including for Unicode
        // names. Delegate strict full-token validation to LdsVersion.
        let token = &rest[name.len() + 1..];
        let (token, deleted) = match token.strip_suffix(".DELETED") {
            Some(token) => (token, true),
            None => (token, false),
        };
        let version: LdsVersion = token.parse().ok()?;
        if deleted {
            Some(ParsedObjectKey::Deletion {
                name: name.to_string(),
                version,
            })
        } else {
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
    pub version: LdsVersion,
    pub is_deleted: bool,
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
    }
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

/// An entry from a delimiter-based prefix listing that distinguishes
/// directory prefixes from leaf items.
///
/// Generic over the leaf payload: `PrefixEntry<(ListEntry, usize)>` for
/// lightweight listings, `PrefixEntry<SystemMetadata>` when full metadata
/// is fetched.
#[derive(Debug, Clone)]
pub enum PrefixEntry<T> {
    /// A directory prefix (trailing `/`) with its exact-prefix labels in byte order.
    Directory { name: String, labels: Vec<String> },
    /// A leaf item.
    Leaf(T),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixed_ts() -> LdsVersion {
        "LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000".parse().unwrap()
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
            ("foo.LABEL.bar", false),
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
    fn label_keys_and_validation() {
        let invalid = [
            ("label", ""),
            ("label", "Approved"),
            ("label", "a/b"),
            ("label", "a.b"),
            ("label", "é"),
            ("label", &"a".repeat(41)),
            ("prefix", ""),
            ("prefix", "/"),
            ("prefix", "sensors"),
            ("prefix", "sensors//"),
            ("prefix", "lds://store/sensors/"),
            ("prefix", "a.LABEL/"),
        ];
        for (parameter, value) in invalid {
            let result = match parameter {
                "label" => validate_label(value),
                _ => validate_labeled_prefix(value),
            };
            assert!(matches!(result, Err(LiminalDsError::InvalidParameter { name, .. }) if name == parameter));
        }
        let prefix = "sensors/temperature.json/";
        let label = "approved-2026_v1";
        validate_labeled_prefix(prefix).unwrap();
        validate_label(label).unwrap();
        let key = label_key(prefix, label);
        assert_eq!(key, "objects/sensors/temperature.json.LABEL.approved-2026_v1");
        assert!(parse_label_key("objects/a.LABEL.Bad").is_none());
        assert!(parse_label_key("objects/a.LDSx.LABEL.approved").is_none());
    }

    #[test]
    fn object_key_format() {
        let ts = fixed_ts();
        let key = object_key("my/item", &ts);
        assert_eq!(key, "objects/my/item.LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000");
    }

    #[test]
    fn deletion_key_format() {
        let ts = fixed_ts();
        let key = deletion_key("my/item", &ts);
        assert_eq!(
            key,
            "objects/my/item.LDS20260307.191028.123456Z.550e8400e29b41d4a716446655440000.DELETED"
        );
    }

    #[test]
    fn data_key_format() {
        assert_eq!(data_key(&fixed_ts()), "data/550e8400e29b41d4a716446655440000");
    }

    #[test]
    fn metadata_key_format() {
        assert_eq!(metadata_key(&fixed_ts()), "metadata/550e8400e29b41d4a716446655440000");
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
    fn parse_returns_none_for_no_lds_component() {
        let key = "objects/my/item.notaldskey";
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

    #[test]
    fn list_entry_from_version_key() {
        let ts = fixed_ts();
        let key = object_key("item", &ts);
        let parsed = ParsedObjectKey::parse(&key).unwrap();
        let entry = ListEntry::from(parsed);
        assert_eq!(entry.name, "item");
        assert_eq!(entry.version, ts);
        assert!(!entry.is_deleted);
    }

    #[test]
    fn list_entry_from_deletion_key() {
        let ts = fixed_ts();
        let key = deletion_key("item", &ts);
        let parsed = ParsedObjectKey::parse(&key).unwrap();
        let entry = ListEntry::from(parsed);
        assert!(entry.is_deleted);
    }
}
