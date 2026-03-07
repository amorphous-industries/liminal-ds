use thiserror::Error;

#[derive(Debug, Error)]
pub enum CriticalDsError {
    #[error("S3 error: {0}")]
    S3(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Invalid item name '{name}': item names must not contain '.'")]
    InvalidItemName { name: String },

    #[error("Invalid CDS timestamp '{value}': {reason}")]
    InvalidCdsTimestamp { value: String, reason: String },

    #[error("Item not found: '{name}'")]
    ItemNotFound { name: String },

    #[error("Schema not found: '{sha256_hex}'")]
    SchemaNotFound { sha256_hex: String },

    #[error("Unsupported content type: '{content_type}'")]
    UnsupportedContentType { content_type: String },
}

impl From<serde_json::Error> for CriticalDsError {
    fn from(e: serde_json::Error) -> Self {
        CriticalDsError::Serialization(e.to_string())
    }
}
