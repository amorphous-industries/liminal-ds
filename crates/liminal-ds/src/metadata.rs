use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::timestamp::LdsTimestamp;

/// Compression codec used for Arrow IPC (Feather v2) data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FeatherCompression {
    #[default]
    Lz4,
    Zstd,
    None,
}

impl fmt::Display for FeatherCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FeatherCompression::Lz4 => write!(f, "lz4"),
            FeatherCompression::Zstd => write!(f, "zstd"),
            FeatherCompression::None => write!(f, "none"),
        }
    }
}

impl FromStr for FeatherCompression {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "lz4" => Ok(FeatherCompression::Lz4),
            "zstd" => Ok(FeatherCompression::Zstd),
            "none" => Ok(FeatherCompression::None),
            other => Err(format!("unknown feather compression: '{other}'")),
        }
    }
}

/// Compression codec applied to JSON data by liminal-ds before storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum JsonCompression {
    #[default]
    None,
    Lz4,
    Zstd,
}

impl fmt::Display for JsonCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JsonCompression::None => write!(f, "none"),
            JsonCompression::Lz4 => write!(f, "lz4"),
            JsonCompression::Zstd => write!(f, "zstd"),
        }
    }
}

impl FromStr for JsonCompression {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "none" => Ok(JsonCompression::None),
            "lz4" => Ok(JsonCompression::Lz4),
            "zstd" => Ok(JsonCompression::Zstd),
            other => Err(format!("unknown json compression: '{other}'")),
        }
    }
}

/// Describes the content type and format-specific metadata of a stored item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContentType {
    Feather {
        compression: FeatherCompression,
    },
    Json {
        compression: JsonCompression,
    },
    Binary {
        /// A MIME type string, e.g. `application/octet-stream`.
        mime_type: String,
    },
    /// Sentinel variant used in `list` / `list_versions` results to represent
    /// a deletion marker.  Never stored in real metadata blobs.
    Deleted,
}

/// Serialization helper for `ContentType`. We flatten type-specific fields
/// into the parent JSON object alongside a `content_type` discriminant string.
impl Serialize for ContentType {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        match self {
            ContentType::Feather { compression } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("content_type", "feather")?;
                map.serialize_entry("compression", &compression.to_string())?;
                map.end()
            }
            ContentType::Json { compression } => {
                if *compression == JsonCompression::None {
                    let mut map = serializer.serialize_map(Some(1))?;
                    map.serialize_entry("content_type", "json")?;
                    map.end()
                } else {
                    let mut map = serializer.serialize_map(Some(2))?;
                    map.serialize_entry("content_type", "json")?;
                    map.serialize_entry("compression", &compression.to_string())?;
                    map.end()
                }
            }
            ContentType::Binary { mime_type } => {
                let mut map = serializer.serialize_map(Some(2))?;
                map.serialize_entry("content_type", "binary")?;
                map.serialize_entry("mime_type", mime_type)?;
                map.end()
            }
            ContentType::Deleted => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("content_type", "deleted")?;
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
            "feather" => {
                let compression = map
                    .get("compression")
                    .and_then(|v| v.as_str())
                    .unwrap_or("lz4")
                    .parse::<FeatherCompression>()
                    .map_err(|e| serde::de::Error::custom(e))?;
                Ok(ContentType::Feather { compression })
            }
            "json" => {
                let compression = map
                    .get("compression")
                    .and_then(|v| v.as_str())
                    .unwrap_or("none")
                    .parse::<JsonCompression>()
                    .map_err(|e| serde::de::Error::custom(e))?;
                Ok(ContentType::Json { compression })
            }
            "binary" => {
                let mime_type = map
                    .get("mime_type")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| serde::de::Error::missing_field("mime_type"))?
                    .to_string();
                Ok(ContentType::Binary { mime_type })
            }
            "deleted" => Ok(ContentType::Deleted),
            other => Err(serde::de::Error::unknown_variant(
                other,
                &["feather", "json", "binary", "deleted"],
            )),
        }
    }
}

/// System-managed metadata stored alongside each item version.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemMetadata {
    /// Schema version for this metadata format. Always 1 for now.
    pub metadata_version: u32,
    /// UUID used as the S3 key for the data blob under `data/`.
    pub id: Uuid,
    /// Item name (dots allowed; `.LDS` substring forbidden; slashes are fine for hierarchy).
    pub name: String,
    /// LDS version timestamp for this item version.
    pub version: LdsTimestamp,
    /// Size of the data payload in bytes.
    pub size: u64,
    /// Content type and format details.
    pub content_type: ContentType,
    /// Wall-clock time at which this version was written.
    pub written_at: DateTime<Utc>,
    /// Arbitrary user-supplied JSON metadata.
    pub user_metadata: serde_json::Value,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_type_deleted_round_trip() {
        let ct = ContentType::Deleted;
        let json = serde_json::to_string(&ct).expect("serialize");
        assert_eq!(json, r#"{"content_type":"deleted"}"#);
        let parsed: ContentType = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(ct, parsed);
    }

    #[test]
    fn content_type_binary_round_trip() {
        let ct = ContentType::Binary {
            mime_type: "application/octet-stream".to_string(),
        };
        let json = serde_json::to_string(&ct).expect("serialize");
        let parsed: ContentType = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(ct, parsed);
    }

    #[test]
    fn content_type_json_round_trip() {
        let ct = ContentType::Json { compression: JsonCompression::None };
        let json = serde_json::to_string(&ct).expect("serialize");
        let parsed: ContentType = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(ct, parsed);
    }

    #[test]
    fn content_type_json_lz4_round_trip() {
        let ct = ContentType::Json { compression: JsonCompression::Lz4 };
        let json = serde_json::to_string(&ct).expect("serialize");
        let parsed: ContentType = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(ct, parsed);
    }

    #[test]
    fn content_type_json_zstd_round_trip() {
        let ct = ContentType::Json { compression: JsonCompression::Zstd };
        let json = serde_json::to_string(&ct).expect("serialize");
        let parsed: ContentType = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(ct, parsed);
    }

    #[test]
    fn content_type_json_backward_compat_no_compression_field() {
        // Old metadata format: {"content_type":"json"} with no compression field
        let json = r#"{"content_type":"json"}"#;
        let parsed: ContentType = serde_json::from_str(json).expect("deserialize");
        assert_eq!(
            parsed,
            ContentType::Json { compression: JsonCompression::None }
        );
    }

    #[test]
    fn content_type_json_none_serializes_without_compression() {
        // Uncompressed JSON should serialize identically to the old format
        let ct = ContentType::Json { compression: JsonCompression::None };
        let json = serde_json::to_string(&ct).expect("serialize");
        assert_eq!(json, r#"{"content_type":"json"}"#);
    }

    #[test]
    fn json_compression_display_parse_round_trip() {
        for c in [JsonCompression::None, JsonCompression::Lz4, JsonCompression::Zstd] {
            let s = c.to_string();
            let parsed: JsonCompression = s.parse().expect("parse");
            assert_eq!(c, parsed);
        }
    }

    #[test]
    fn content_type_feather_round_trip() {
        let ct = ContentType::Feather {
            compression: FeatherCompression::Lz4,
        };
        let json = serde_json::to_string(&ct).expect("serialize");
        let parsed: ContentType = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(ct, parsed);
    }

    #[test]
    fn content_type_feather_zstd_round_trip() {
        let ct = ContentType::Feather {
            compression: FeatherCompression::Zstd,
        };
        let json = serde_json::to_string(&ct).expect("serialize");
        let parsed: ContentType = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(ct, parsed);
    }

    #[test]
    fn content_type_feather_none_round_trip() {
        let ct = ContentType::Feather {
            compression: FeatherCompression::None,
        };
        let json = serde_json::to_string(&ct).expect("serialize");
        let parsed: ContentType = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(ct, parsed);
    }

    #[test]
    fn content_type_feather_flat_json_structure() {
        let ct = ContentType::Feather {
            compression: FeatherCompression::Lz4,
        };
        let json = serde_json::to_string(&ct).expect("serialize");
        let v: serde_json::Value = serde_json::from_str(&json).expect("parse json");
        assert_eq!(v.get("content_type").and_then(|v| v.as_str()), Some("feather"));
        assert_eq!(v.get("compression").and_then(|v| v.as_str()), Some("lz4"));
        assert!(v.is_object());
        assert_eq!(v.as_object().unwrap().len(), 2);
    }

    #[test]
    fn content_type_feather_defaults_to_lz4() {
        // Deserializing without a compression field should default to lz4.
        let json = r#"{"content_type":"feather"}"#;
        let parsed: ContentType = serde_json::from_str(json).expect("deserialize");
        assert_eq!(
            parsed,
            ContentType::Feather {
                compression: FeatherCompression::Lz4
            }
        );
    }

    #[test]
    fn feather_compression_display_parse_round_trip() {
        for c in [FeatherCompression::Lz4, FeatherCompression::Zstd, FeatherCompression::None] {
            let s = c.to_string();
            let parsed: FeatherCompression = s.parse().expect("parse");
            assert_eq!(c, parsed);
        }
    }

    #[test]
    fn system_metadata_round_trip() {
        use uuid::Uuid;
        let ts = {
            let dt = chrono::NaiveDate::from_ymd_opt(2026, 3, 7)
                .unwrap()
                .and_hms_micro_opt(19, 10, 28, 123_456)
                .unwrap()
                .and_utc();
            LdsTimestamp::from_datetime(dt)
        };
        let meta = SystemMetadata {
            metadata_version: 1,
            id: Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap(),
            name: "my/item".to_string(),
            version: ts,
            size: 42,
            content_type: ContentType::Json { compression: JsonCompression::None },
            written_at: chrono::Utc::now(),
            user_metadata: serde_json::json!({ "author": "test" }),
        };
        let json = serde_json::to_string(&meta).expect("serialize");
        let parsed: SystemMetadata = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(parsed.metadata_version, meta.metadata_version);
        assert_eq!(parsed.id, meta.id);
        assert_eq!(parsed.name, meta.name);
        assert_eq!(parsed.version, meta.version);
        assert_eq!(parsed.size, meta.size);
        assert_eq!(parsed.content_type, meta.content_type);
        assert_eq!(parsed.user_metadata, meta.user_metadata);
    }

    #[test]
    fn system_metadata_user_metadata_accepts_arbitrary_json_object() {
        use uuid::Uuid;
        let ts = {
            let dt = chrono::NaiveDate::from_ymd_opt(2026, 3, 7)
                .unwrap()
                .and_hms_micro_opt(19, 10, 28, 0)
                .unwrap()
                .and_utc();
            LdsTimestamp::from_datetime(dt)
        };
        let user_meta = serde_json::json!({
            "department": "engineering",
            "priority": 1,
            "tags": ["a", "b"],
            "nested": { "key": "value" }
        });
        let meta = SystemMetadata {
            metadata_version: 1,
            id: Uuid::new_v4(),
            name: "item".to_string(),
            version: ts,
            size: 0,
            content_type: ContentType::Binary {
                mime_type: "application/octet-stream".to_string(),
            },
            written_at: chrono::Utc::now(),
            user_metadata: user_meta.clone(),
        };
        let json = serde_json::to_string(&meta).expect("serialize");
        let parsed: SystemMetadata = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(parsed.user_metadata, user_meta);
    }
}
