use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::timestamp::CdsTimestamp;

/// Describes the content type and format-specific metadata of a stored item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContentType {
    Arrow {
        /// Reference to a schema stored in `schemas/` (SHA-256 hex digest).
        schema_ref: String,
        /// The Arrow IPC format version string.
        arrow_version: String,
    },
    Json,
    Binary {
        /// A MIME type string, e.g. `application/octet-stream`.
        mime_type: String,
    },
}

/// Serialization helper for `ContentType`. We flatten type-specific fields
/// into the parent JSON object alongside a `content_type` discriminant string.
impl Serialize for ContentType {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        match self {
            ContentType::Arrow {
                schema_ref,
                arrow_version,
            } => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry("content_type", "arrow")?;
                map.serialize_entry("schema_ref", schema_ref)?;
                map.serialize_entry("arrow_version", arrow_version)?;
                map.end()
            }
            ContentType::Json => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("content_type", "json")?;
                map.end()
            }
            ContentType::Binary { mime_type } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("content_type", "binary")?;
                map.serialize_entry("mime_type", mime_type)?;
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for ContentType {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let map = serde_json::Value::deserialize(deserializer)?;
        let ct = map
            .get("content_type")
            .and_then(|v| v.as_str())
            .ok_or_else(|| serde::de::Error::missing_field("content_type"))?;

        match ct {
            "arrow" => {
                let schema_ref = map
                    .get("schema_ref")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| serde::de::Error::missing_field("schema_ref"))?
                    .to_string();
                let arrow_version = map
                    .get("arrow_version")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| serde::de::Error::missing_field("arrow_version"))?
                    .to_string();
                Ok(ContentType::Arrow {
                    schema_ref,
                    arrow_version,
                })
            }
            "json" => Ok(ContentType::Json),
            "binary" => {
                let mime_type = map
                    .get("mime_type")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| serde::de::Error::missing_field("mime_type"))?
                    .to_string();
                Ok(ContentType::Binary { mime_type })
            }
            other => Err(serde::de::Error::unknown_variant(
                other,
                &["arrow", "json", "binary"],
            )),
        }
    }
}

/// System-managed metadata stored alongside each item version.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemMetadata {
    /// Schema version for this metadata format. Always 1 for now.
    pub metadata_version: u32,
    /// UUID of the metadata blob itself (used as its S3 key under `metadata/`).
    pub id: Uuid,
    /// Item name (no dots allowed; slashes are fine for hierarchy).
    pub name: String,
    /// CDS version timestamp for this item version.
    pub version: CdsTimestamp,
    /// Size of the data payload in bytes.
    pub size: u64,
    /// Content type and format details.
    pub content_type: ContentType,
    /// Wall-clock time at which this version was written.
    pub written_at: DateTime<Utc>,
    /// Arbitrary user-supplied JSON metadata.
    pub user_metadata: serde_json::Value,
}
