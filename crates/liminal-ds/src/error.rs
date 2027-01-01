use thiserror::Error;

#[derive(Debug, Error)]
pub enum LiminalDsError {
    #[error("Storage error: {0}")]
    Storage(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Invalid store root '{root}': {reason}")]
    InvalidRoot { root: String, reason: String },

    #[error("Invalid item name '{name}': {reason}")]
    InvalidItemName { name: String, reason: String },

    #[error("Invalid LDS version '{value}': {reason}")]
    InvalidVersion { value: String, reason: String },

    #[error("Item not found: '{name}'")]
    ItemNotFound { name: String },

    #[error("Stream staging is missing or not contiguous: '{uri}'")]
    StagingMissing { uri: String },

    #[error("Unsupported content type: '{content_type}'")]
    UnsupportedContentType { content_type: String },

    #[error("Arrow error: {0}")]
    Arrow(String),

    #[error("Invalid LDS URI '{value}': {reason}")]
    InvalidLdsUri { value: String, reason: String },

    #[error("Cannot write to versioned URI '{uri}': writes always create a new version")]
    VersionedWriteUri { uri: String },

    #[error("URI '{uri}' does not match write layer '{write_layer}'")]
    WriteLayerMismatch { uri: String, write_layer: String },

    #[error("Invalid URI scheme in '{uri}': only 'lds://' is supported")]
    InvalidUriScheme { uri: String },

    #[error("Conflicting version: URI '{uri}' contains a version and a version parameter was also provided")]
    ConflictingVersion { uri: String },

    #[error("URI '{uri}' does not match any configured layer")]
    ReadLayerMismatch { uri: String },

    #[error("Versioned URI '{uri}' not accepted: this operation applies to all versions")]
    VersionedUriNotAccepted { uri: String },

    #[error("Invalid parent URI '{uri}': {reason}")]
    InvalidParentUri { uri: String, reason: String },

    #[error("Clock check failed for '{root}': {reason}")]
    ClockCheckFailed { root: String, reason: String },

    #[error("Invalid parameter '{name}': {reason}")]
    InvalidParameter { name: String, reason: String },
}

impl From<serde_json::Error> for LiminalDsError {
    fn from(e: serde_json::Error) -> Self {
        LiminalDsError::Serialization(e.to_string())
    }
}

impl From<arrow::error::ArrowError> for LiminalDsError {
    fn from(e: arrow::error::ArrowError) -> Self {
        LiminalDsError::Arrow(e.to_string())
    }
}
