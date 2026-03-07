use uuid::Uuid;

use crate::error::CriticalDsError;
use crate::timestamp::CdsTimestamp;

/// Validates that an item name does not contain `.`.
pub fn validate_item_name(name: &str) -> Result<(), CriticalDsError> {
    if name.contains('.') {
        return Err(CriticalDsError::InvalidItemName {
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
/// e.g. `objects/my/item.CDS20260307.191028.123456Z`
pub fn object_key(name: &str, version: &CdsTimestamp) -> String {
    format!("objects/{name}.{version}")
}

/// Returns the S3 key for a deletion marker.
/// e.g. `objects/my/item.CDS20260307.191028.123456Z.DELETED`
pub fn deletion_key(name: &str, version: &CdsTimestamp) -> String {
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

/// Returns the S3 key for a schema blob identified by its SHA-256 hex digest.
/// e.g. `schemas/abc123...`
pub fn schema_key(sha256_hex: &str) -> String {
    format!("schemas/{sha256_hex}")
}

/// A parsed object key, representing either a live version or a deletion marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedObjectKey {
    Version {
        name: String,
        version: CdsTimestamp,
    },
    Deletion {
        name: String,
        version: CdsTimestamp,
    },
}

impl ParsedObjectKey {
    /// Parses an S3 object key (relative to a store root) into a `ParsedObjectKey`.
    ///
    /// Expects keys of the form:
    /// - `objects/{name}.{CDS_TIMESTAMP}`
    /// - `objects/{name}.{CDS_TIMESTAMP}.DELETED`
    pub fn parse(key: &str) -> Option<ParsedObjectKey> {
        let rest = key.strip_prefix("objects/")?;

        // A CDS timestamp looks like `CDS20260307.191028.123456Z` — 3 dot-separated segments
        // after the `CDS` prefix. The full key suffix is `{name}.{ts}` or `{name}.{ts}.DELETED`.
        //
        // Strategy: find the `CDS` marker that starts the timestamp.
        let cds_pos = rest.find(".CDS")?;
        let name = &rest[..cds_pos];
        let after_name = &rest[cds_pos + 1..]; // strip the leading dot

        if let Some(ts_str) = after_name.strip_suffix(".DELETED") {
            let version: CdsTimestamp = ts_str.parse().ok()?;
            Some(ParsedObjectKey::Deletion {
                name: name.to_string(),
                version,
            })
        } else {
            let version: CdsTimestamp = after_name.parse().ok()?;
            Some(ParsedObjectKey::Version {
                name: name.to_string(),
                version,
            })
        }
    }
}
