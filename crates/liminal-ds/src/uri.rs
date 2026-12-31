use std::fmt;
use std::str::FromStr;

use crate::error::LiminalDsError;
use crate::layer::{Layer, Location};
use crate::object_key::validate_item_name;
use crate::version::LdsVersion;

/// The storage backend named by an absolute LDS URI.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum UriBackend {
    S3 { bucket: String },
    File,
}

/// A parsed liminal_ds URI identifying an item (optionally at a specific version).
///
/// ## URI Formats
///
/// | Form | Example |
/// |------|---------|
/// | S3, versioned | `lds://s3:my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z.00112233445566778899aabbccddeeff` |
/// | S3, unversioned | `lds://s3:my-bucket/relatrix/features/extraction` |
/// | File, versioned | `lds://file:/data/store/a/b?version=LDS20260308.143022.518734Z.00112233445566778899aabbccddeeff` |
/// | File, unversioned | `lds://file:/data/store/a/b` |
/// | Relative + versioned | `features/extraction?version=LDS20260308.143022.518734Z.00112233445566778899aabbccddeeff` |
/// | Relative, unversioned | `features/extraction` |
///
/// Versions require the full `{timestamp}.{tail}` token: an LDS timestamp followed
/// by a dot and exactly 32 lowercase hexadecimal tail digits (no hyphens).
/// Timestamp-only versions and malformed tokens are rejected as
/// [`LiminalDsError::InvalidLdsUri`].
///
/// A File URI embeds an absolute machine path, so it resolves only where that
/// path holds the store. Paths are literal, without percent-encoding or decoding;
/// `?` starts the query for both backends.
///
/// ## Prefix / name boundary
///
/// For URIs **constructed** via [`LdsUri::absolute`] or **resolved** via
/// [`LdsUri::resolve`], `prefix` is `Some` and `name` is the bare item name
/// (e.g. `"features/extraction"`).
///
/// For URIs **parsed** from a string, `prefix` is `None` and `name` contains
/// the full path without a leading `/` (e.g. `"relatrix/features/extraction"`).
/// The boundary between the store's root prefix and the item name cannot be
/// determined from the string alone; call [`LdsUri::resolve`] with the relevant
/// [`Layer`] to split them correctly.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LdsUri {
    /// Storage backend. `None` exactly for relative URIs.
    pub backend: Option<UriBackend>,
    /// S3 key prefix, or the File store's absolute root path without its leading `/`.
    /// `None` for relative URIs and for absolute URIs that were parsed from
    /// a string but not yet resolved against a [`Layer`].
    pub prefix: Option<String>,
    /// Item name.
    ///
    /// For relative URIs and for URIs constructed/resolved with a [`Layer`],
    /// this is the bare item name (e.g. `"features/extraction"`).
    ///
    /// For absolute URIs *parsed* from a string this contains the full path
    /// component without a leading `/` (e.g. `"relatrix/features/extraction"`).
    /// Call [`LdsUri::resolve`] to extract the bare name.
    pub name: String,
    /// Version.  `None` means "latest" / unspecified.
    pub version: Option<LdsVersion>,
}

impl LdsUri {
    /// Parse a URI string (absolute or relative).
    ///
    /// For absolute URIs, `prefix` is set to `None` because the boundary
    /// between the store's key prefix and the item name is ambiguous without
    /// a [`Layer`].  Call [`LdsUri::resolve`] to fill it in.
    pub fn parse(s: &str) -> Result<Self, LiminalDsError> {
        s.parse()
    }

    /// Create a relative URI from an item name and version.
    pub fn relative(name: &str, version: &LdsVersion) -> Self {
        LdsUri {
            backend: None,
            prefix: None,
            name: name.to_string(),
            version: Some(*version),
        }
    }

    /// Create a relative URI referring to the latest version of an item (no version pinned).
    pub fn relative_unversioned(name: &str) -> Self {
        LdsUri {
            backend: None,
            prefix: None,
            name: name.to_string(),
            version: None,
        }
    }

    /// Map a store root to its URI backend and root-relative prefix.
    fn layer_target(layer: &Layer) -> (UriBackend, String) {
        match layer.location() {
            Location::S3 { bucket, prefix } => (
                UriBackend::S3 { bucket: bucket.to_string() },
                prefix.to_string(),
            ),
            Location::Local { path } => (UriBackend::File, path[1..].to_string()),
        }
    }

    /// Create an absolute URI from a layer, item name, and version.
    pub fn absolute(layer: &Layer, name: &str, version: &LdsVersion) -> Self {
        Self {
            version: Some(*version),
            ..Self::absolute_unversioned(layer, name)
        }
    }

    /// Create an absolute URI referring to the latest version of an item (no version pinned).
    pub fn absolute_unversioned(layer: &Layer, name: &str) -> Self {
        let (backend, prefix) = Self::layer_target(layer);
        LdsUri {
            backend: Some(backend),
            prefix: Some(prefix),
            name: name.to_string(),
            version: None,
        }
    }

    /// True when this absolute URI names the layer's root exactly.
    pub fn names_root(&self, layer: &Layer) -> bool {
        let (backend, prefix) = Self::layer_target(layer);
        self.backend.as_ref() == Some(&backend) && self.full_path() == prefix
    }

    /// Resolve a URI against a [`Layer`].
    ///
    /// - **Relative URI**: fills in `backend` and `prefix` from the layer.
    /// - **Absolute, unresolved** (`prefix == None`): if the URI's backend
    ///   matches the layer's backend and the full path starts with the layer's
    ///   prefix, strips the prefix and sets the `prefix` field correctly.
    ///   If the backend or prefix does not match the layer, the URI is returned
    ///   unchanged so a mismatched layer cannot corrupt the name silently.
    /// - **Already resolved**: returned unchanged.
    pub fn resolve(self, layer: &Layer) -> Self {
        let (layer_backend, layer_prefix) = Self::layer_target(layer);

        match (&self.backend, &self.prefix) {
            // Relative → absolute.
            (None, _) => LdsUri {
                backend: Some(layer_backend),
                prefix: Some(layer_prefix.to_string()),
                ..self
            },
            // Absolute but unresolved: verify backend and prefix match before splitting.
            (Some(uri_backend), None) => {
                if *uri_backend != layer_backend {
                    // Different backend — cannot apply this layer's prefix.
                    return self;
                }
                let name = if layer_prefix.is_empty() {
                    self.name.clone()
                } else {
                    let strip = format!("{layer_prefix}/");
                    match self.name.strip_prefix(strip.as_str()) {
                        Some(bare) => bare.to_string(),
                        // Path doesn't start with the layer prefix — leave unchanged.
                        None => return self,
                    }
                };
                LdsUri {
                    prefix: Some(layer_prefix.to_string()),
                    name,
                    ..self
                }
            }
            // Already fully resolved.
            (Some(_), Some(_)) => self,
        }
    }

    /// Resolve an absolute URI against a slice of layers, returning the
    /// longest-prefix match.
    ///
    /// Returns `Some((prefix_len, bare_name))` for the best matching layer,
    /// or `None` if no layer matches this URI's backend/prefix.
    ///
    /// `prefix_len` is taken from the resolved prefix (after
    /// [`resolve`](LdsUri::resolve) strips it from the name). A longer
    /// layer prefix always produces a longer resolved prefix, so comparing
    /// resolved prefix lengths is equivalent to comparing layer prefix
    /// lengths.
    pub fn resolve_best(&self, layers: &[Layer]) -> Option<(usize, String)> {
        self.resolve_best_layer(layers).map(|(_, prefix_len, name)| (prefix_len, name))
    }

    /// Longest-root resolution, retaining the owning layer index.
    pub(crate) fn resolve_best_layer(&self, layers: &[Layer]) -> Option<(usize, usize, String)> {
        if !self.is_absolute() {
            return None;
        }
        let unresolved;
        let uri = if self.prefix.is_none() {
            self
        } else {
            unresolved = LdsUri {
                backend: self.backend.clone(),
                prefix: None,
                name: self.full_path(),
                version: self.version,
            };
            &unresolved
        };
        let mut best: Option<(usize, usize, String)> = None;
        for (index, layer) in layers.iter().enumerate() {
            let resolved = uri.clone().resolve(layer);
            if let Some(prefix) = &resolved.prefix {
                let prefix_len = prefix.len();
                if best.as_ref().map_or(true, |(_, best_len, _)| prefix_len > *best_len) {
                    best = Some((index, prefix_len, resolved.name));
                }
            }
        }
        best
    }

    /// True if this URI specifies a version.
    pub fn is_versioned(&self) -> bool {
        self.version.is_some()
    }

    /// True if this is an absolute URI (has a backend).
    pub fn is_absolute(&self) -> bool {
        self.backend.is_some()
    }

    /// Full path for display: `{prefix}/{name}` (or just `{name}` when prefix
    /// is absent or empty).
    fn full_path(&self) -> String {
        match &self.prefix {
            Some(p) if !p.is_empty() => format!("{p}/{}", self.name),
            _ => self.name.clone(),
        }
    }
}

/// Reject non-`lds://` URI schemes. Returns `Ok(())` for bare names (no `://`)
/// and for `lds://` URIs.
pub(crate) fn reject_non_lds_scheme(input: &str) -> Result<(), LiminalDsError> {
    if let Some(pos) = input.find("://") {
        if &input[..pos] != "lds" {
            return Err(LiminalDsError::InvalidUriScheme {
                uri: input.to_string(),
            });
        }
    }
    Ok(())
}

/// Validate and normalize input for write operations (put, delete).
///
/// Accepts bare item names or absolute `lds://` URIs. Returns the bare item
/// name after validation:
/// - Non-`lds://` URI schemes are rejected (`InvalidUriScheme`)
/// - Versioned URIs are rejected (`VersionedWriteUri`)
/// - Absolute URIs must match the write layer's backend/prefix (`WriteLayerMismatch`)
/// - The resulting item name is validated via `validate_item_name` (`.LDS` forbidden)
pub fn validate_write_target(
    input: &str,
    write_layer: &Layer,
) -> Result<String, LiminalDsError> {
    reject_non_lds_scheme(input)?;

    let name = if input.contains("://") {
        let uri = LdsUri::parse(input)?;

        if uri.is_versioned() {
            return Err(LiminalDsError::VersionedWriteUri {
                uri: input.to_string(),
            });
        }

        // Absolute URI — resolve against write layer and verify match.
        let resolved = uri.resolve(write_layer);
        if resolved.prefix.is_none() {
            // resolve() returns prefix=None when backend or prefix didn't match.
            return Err(LiminalDsError::WriteLayerMismatch {
                uri: input.to_string(),
                write_layer: write_layer.root().to_string(),
            });
        }
        resolved.name
    } else {
        // Bare names are parsed through LdsUri to catch ?version= query params
        // that would be invalid on a write target (e.g. "foo?version=...").
        let uri = LdsUri::parse(input)?;
        if uri.is_versioned() {
            return Err(LiminalDsError::VersionedWriteUri {
                uri: input.to_string(),
            });
        }
        uri.name
    };

    validate_item_name(&name)?;
    Ok(name)
}

/// Resolve input for delete operations.
///
/// Like [`resolve_read_target`] but validates against the write layer instead
/// of scanning all layers. Returns `(name, effective_version)`.
pub fn resolve_delete_target(
    input: &str,
    version: Option<&LdsVersion>,
    write_layer: &Layer,
) -> Result<(String, Option<LdsVersion>), LiminalDsError> {
    reject_non_lds_scheme(input)?;

    let uri = LdsUri::parse(input)?;

    // Check for conflicting versions.
    if uri.is_versioned() && version.is_some() {
        return Err(LiminalDsError::ConflictingVersion {
            uri: input.to_string(),
        });
    }

    let effective_version = uri.version.or_else(|| version.copied());

    let name = if uri.is_absolute() {
        let resolved = uri.resolve(write_layer);
        if resolved.prefix.is_none() {
            return Err(LiminalDsError::WriteLayerMismatch {
                uri: input.to_string(),
                write_layer: write_layer.root().to_string(),
            });
        }
        resolved.name
    } else {
        uri.name
    };

    validate_item_name(&name)?;
    Ok((name, effective_version))
}

/// Resolve input for read operations (get, get_metadata, get_history).
///
/// Accepts bare item names or absolute `lds://` URIs. Returns `(name, effective_version)`:
/// - Non-`lds://` URI schemes are rejected (`InvalidUriScheme`)
/// - If both the URI and `version` param specify a version, returns `ConflictingVersion`
/// - Absolute URIs are resolved against the provided layers; errors if no layer matches
/// - The effective version is whichever of URI version or `version` param is set
pub fn resolve_read_target(
    input: &str,
    version: Option<&LdsVersion>,
    layers: &[Layer],
) -> Result<(String, Option<LdsVersion>), LiminalDsError> {
    reject_non_lds_scheme(input)?;

    let uri = LdsUri::parse(input)?;

    // Check for conflicting versions.
    if uri.is_versioned() && version.is_some() {
        return Err(LiminalDsError::ConflictingVersion {
            uri: input.to_string(),
        });
    }

    let effective_version = uri.version.or_else(|| version.copied());

    let name = if uri.is_absolute() {
        match uri.resolve_best(layers) {
            Some((_, name)) => name,
            None => {
                return Err(LiminalDsError::ReadLayerMismatch {
                    uri: input.to_string(),
                });
            }
        }
    } else {
        uri.name
    };

    Ok((name, effective_version))
}

impl fmt::Display for LdsUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.backend {
            Some(UriBackend::S3 { bucket }) => write!(f, "lds://s3:{}/{}", bucket, self.full_path())?,
            Some(UriBackend::File) => write!(f, "lds://file:/{}", self.full_path())?,
            None => write!(f, "{}", self.name)?,
        }
        if let Some(v) = &self.version {
            write!(f, "?version={v}")?;
        }
        Ok(())
    }
}

impl FromStr for LdsUri {
    type Err = LiminalDsError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let err = |reason: &str| LiminalDsError::InvalidLdsUri {
            value: s.to_string(),
            reason: reason.to_string(),
        };

        if let Some(rest) = s.strip_prefix("lds://") {
            let forms = "absolute URI must be lds://s3:{bucket}/{path} or lds://file:/{path}, with a non-empty bucket and path";
            let (backend, path_with_query) = if let Some(s3) = rest.strip_prefix("s3:") {
                let (bucket, path) = s3.split_once('/').ok_or_else(|| err(forms))?;
                if bucket.is_empty() {
                    return Err(err(forms));
                }
                (UriBackend::S3 { bucket: bucket.to_string() }, path)
            } else if let Some(path) = rest.strip_prefix("file:/") {
                if path.starts_with('/') {
                    return Err(err(forms));
                }
                (UriBackend::File, path)
            } else {
                return Err(err(forms));
            };
            let (path, version) = split_path_and_query(path_with_query, &err)?;
            if path.is_empty() {
                return Err(err(forms));
            }

            Ok(LdsUri {
                backend: Some(backend),
                prefix: None, // boundary unknown without a Layer
                name: path,
                version,
            })
        } else {
            // Relative URI: {item_name}[?version={v}]
            let (name, version) = split_path_and_query(s, &err)?;

            if name.is_empty() {
                return Err(err("item name must not be empty"));
            }

            Ok(LdsUri {
                backend: None,
                prefix: None,
                name,
                version,
            })
        }
    }
}

/// Split `"some/path[?key=val&...]"` into `("some/path", version)`.
///
/// Parses `&`-separated `key=value` query parameters.  The `version` key is
/// extracted as an [`LdsVersion`]; all other keys are silently ignored,
/// allowing future parameters to be added without breaking existing URIs.
fn split_path_and_query(
    s: &str,
    err: &impl Fn(&str) -> LiminalDsError,
) -> Result<(String, Option<LdsVersion>), LiminalDsError> {
    match s.split_once('?') {
        Some((path, query)) => {
            let mut version: Option<LdsVersion> = None;
            for pair in query.split('&') {
                if let Some(v) = pair.strip_prefix("version=") {
                    let parsed_version = v
                        .parse::<LdsVersion>()
                        .map_err(|_| err(&format!("invalid version string '{v}'")))?;
                    version = Some(parsed_version);
                }
                // Unknown keys are ignored for forward-compatibility.
            }
            Ok((path.to_string(), version))
        }
        None => Ok((s.to_string(), None)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(s: &str) -> LdsVersion {
        s.parse().unwrap()
    }

    fn layer(root: &str) -> Layer {
        Layer::parse(root).unwrap()
    }

    // -----------------------------------------------------------------------
    // Display / round-trip
    // -----------------------------------------------------------------------

    #[test]
    fn relative_versioned_display() {
        let uri = LdsUri::relative("features/extraction", &ts("LDS20260308.143022.518734Z.00000000000000000000000000000001"));
        assert_eq!(
            uri.to_string(),
            "features/extraction?version=LDS20260308.143022.518734Z.00000000000000000000000000000001"
        );
    }

    #[test]
    fn absolute_versioned_display() {
        for (root, expected) in [
            ("s3://my-bucket/relatrix", "lds://s3:my-bucket/relatrix/a/b?version=LDS20260308.143022.518734Z.00000000000000000000000000000001"),
            ("file:///data/store", "lds://file:/data/store/a/b?version=LDS20260308.143022.518734Z.00000000000000000000000000000001"),
        ] {
            let uri = LdsUri::absolute(&layer(root), "a/b", &ts("LDS20260308.143022.518734Z.00000000000000000000000000000001"));
            assert_eq!(uri.to_string(), expected);
        }
    }

    #[test]
    fn absolute_no_prefix_display() {
        let l = layer("s3://my-bucket");
        let uri = LdsUri::absolute(&l, "features/extraction", &ts("LDS20260308.143022.518734Z.00000000000000000000000000000001"));
        assert_eq!(
            uri.to_string(),
            "lds://s3:my-bucket/features/extraction?version=LDS20260308.143022.518734Z.00000000000000000000000000000001"
        );
    }

    #[test]
    fn absolute_unversioned_display() {
        let l = layer("s3://my-bucket/relatrix");
        let uri = LdsUri::absolute_unversioned(&l, "features/extraction");
        assert_eq!(
            uri.to_string(),
            "lds://s3:my-bucket/relatrix/features/extraction"
        );
    }

    #[test]
    fn relative_unversioned_display() {
        let uri = LdsUri::relative_unversioned("features/extraction");
        assert_eq!(uri.to_string(), "features/extraction");
        assert!(!uri.is_versioned());
        assert!(!uri.is_absolute());
    }

    // -----------------------------------------------------------------------
    // Parse
    // -----------------------------------------------------------------------

    #[test]
    fn parse_relative_versioned() {
        let uri: LdsUri = "features/extraction?version=LDS20260308.143022.518734Z.00000000000000000000000000000001"
            .parse()
            .unwrap();
        assert!(!uri.is_absolute());
        assert!(uri.is_versioned());
        assert_eq!(uri.name, "features/extraction");
        assert_eq!(
            uri.version.unwrap().to_string(),
            "LDS20260308.143022.518734Z.00000000000000000000000000000001"
        );
    }

    #[test]
    fn parse_relative_unversioned() {
        let uri: LdsUri = "features/extraction".parse().unwrap();
        assert!(!uri.is_absolute());
        assert!(!uri.is_versioned());
        assert_eq!(uri.name, "features/extraction");
    }

    #[test]
    fn parse_absolute_versioned() {
        let uri: LdsUri =
            "lds://s3:my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z.00000000000000000000000000000001"
                .parse()
                .unwrap();
        assert!(uri.is_absolute());
        assert!(uri.is_versioned());
        assert_eq!(uri.backend, Some(UriBackend::S3 { bucket: "my-bucket".into() }));
        assert!(uri.prefix.is_none()); // not resolved yet
        assert_eq!(uri.name, "relatrix/features/extraction");
    }

    #[test]
    fn parse_absolute_unversioned() {
        let uri: LdsUri = "lds://s3:my-bucket/relatrix/features/extraction"
            .parse()
            .unwrap();
        assert!(uri.is_absolute());
        assert!(!uri.is_versioned());
        assert_eq!(uri.name, "relatrix/features/extraction");
    }

    // -----------------------------------------------------------------------
    // Round-trip
    // -----------------------------------------------------------------------

    #[test]
    fn round_trip_relative() {
        let s = "features/extraction?version=LDS20260308.143022.518734Z.00000000000000000000000000000001";
        let uri: LdsUri = s.parse().unwrap();
        assert_eq!(uri.to_string(), s);
    }

    #[test]
    fn round_trip_absolute() {
        for (s, path) in [
            (
                "lds://s3:my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z.00000000000000000000000000000001",
                "relatrix/features/extraction",
            ),
            (
                "lds://file:/data/store/a/b?version=LDS20260308.143022.518734Z.00000000000000000000000000000001",
                "data/store/a/b",
            ),
        ] {
            let uri: LdsUri = s.parse().unwrap();
            assert!(uri.prefix.is_none());
            assert_eq!(uri.name, path);
            assert_eq!(uri.to_string(), s);
        }
    }

    // -----------------------------------------------------------------------
    // resolve()
    // -----------------------------------------------------------------------

    #[test]
    fn resolve_relative_to_absolute() {
        let l = layer("s3://my-bucket/relatrix");
        let uri = LdsUri::relative("features/extraction", &ts("LDS20260308.143022.518734Z.00000000000000000000000000000001"))
            .resolve(&l);
        assert!(uri.is_absolute());
        assert_eq!(uri.backend, Some(UriBackend::S3 { bucket: "my-bucket".into() }));
        assert_eq!(uri.prefix.as_deref(), Some("relatrix"));
        assert_eq!(uri.name, "features/extraction");
    }

    #[test]
    fn resolve_absolute_parsed_strips_prefix() {
        for (input, root, expected_prefix) in [
            ("lds://s3:my-bucket/relatrix/a/b", "s3://my-bucket/relatrix", "relatrix"),
            ("lds://file:/data/store/a/b", "file:///data/store", "data/store"),
        ] {
            let uri = LdsUri::parse(input).unwrap();
            let resolved = uri.resolve(&layer(root));
            assert_eq!(resolved.prefix.as_deref(), Some(expected_prefix));
            assert_eq!(resolved.name, "a/b");
        }
    }

    #[test]
    fn resolve_already_resolved_is_noop() {
        let l = layer("s3://my-bucket/relatrix");
        let uri = LdsUri::absolute(&l, "features/extraction", &ts("LDS20260308.143022.518734Z.00000000000000000000000000000001"));
        let uri2 = uri.clone().resolve(&l);
        assert_eq!(uri, uri2);
    }

    #[test]
    fn resolve_layer_no_prefix() {
        let l = layer("s3://my-bucket");
        let uri =
            LdsUri::relative("features/extraction", &ts("LDS20260308.143022.518734Z.00000000000000000000000000000001")).resolve(&l);
        assert_eq!(uri.backend, Some(UriBackend::S3 { bucket: "my-bucket".into() }));
        assert_eq!(uri.prefix.as_deref(), Some(""));
        assert_eq!(uri.name, "features/extraction");
    }

    #[test]
    fn resolve_mismatch_is_noop() {
        for (input, root) in [
            (
                "lds://s3:my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z.00000000000000000000000000000001",
                "s3://other-bucket/relatrix",
            ),
            (
                "lds://s3:my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z.00000000000000000000000000000001",
                "s3://my-bucket/other-prefix",
            ),
            ("lds://file:/data/store/a/b", "file:///data/other"),
            ("lds://file:/data/store/a/b", "file:///data/stor"),
            ("lds://file:/data/store/a/b", "s3://bucket/data/store"),
        ] {
            let uri = LdsUri::parse(input).unwrap();
            assert_eq!(uri.clone().resolve(&layer(root)), uri);
        }
    }

    #[test]
    fn resolve_best_rematches_constructed_uri() {
        let uri = LdsUri::absolute_unversioned(&layer("s3://bucket/data"), "store/x");
        assert_eq!(uri.resolve_best(&[layer("file:///data/store")]), None);
        assert_eq!(
            uri.resolve_best(&[layer("s3://bucket/data/store")]).map(|(_, name)| name),
            Some("x".into()),
        );
    }

    // -----------------------------------------------------------------------
    // Error cases
    // -----------------------------------------------------------------------

    #[test]
    fn rejected_absolute_forms() {
        for input in [
            "lds://bucket/x",
            "lds://gs:b/x",
            "lds://s3:/x",
            "lds://file:x",
            "lds://file://x",
            "lds://file:/",
            "lds://s3:my-bucket",
            "lds:///some/path",
        ] {
            assert!(matches!(LdsUri::parse(input), Err(LiminalDsError::InvalidLdsUri { .. })), "{input}");
        }
    }

    #[test]
    fn names_store_root() {
        for (input, root, expected) in [
            ("lds://s3:bucket/data/store", "s3://bucket/data/store", true),
            ("lds://file:/data/store", "file:///data/store", true),
            ("lds://file:/data/store", "file:///data/other", false),
            ("lds://file:/data/store", "s3://bucket/data/store", false),
            ("data/store", "file:///data/store", false),
        ] {
            assert_eq!(LdsUri::parse(input).unwrap().names_root(&layer(root)), expected);
        }
    }

    #[test]
    fn unknown_query_params_are_ignored() {
        // Unknown keys are tolerated for forward-compatibility.
        let uri: LdsUri = "features/extraction?foo=bar&version=LDS20260308.143022.518734Z.00000000000000000000000000000001"
            .parse()
            .unwrap();
        assert_eq!(uri.name, "features/extraction");
        assert!(uri.is_versioned());
    }

    #[test]
    fn unknown_only_query_params_produce_unversioned_uri() {
        let uri: LdsUri = "features/extraction?foo=bar".parse().unwrap();
        assert_eq!(uri.name, "features/extraction");
        assert!(!uri.is_versioned());
    }

    #[test]
    fn parse_error_bad_version() {
        assert!("features/extraction?version=not-a-timestamp"
            .parse::<LdsUri>()
            .is_err());
    }

    #[test]
    fn parse_error_empty_name() {
        assert!("?version=LDS20260308.143022.518734Z.00000000000000000000000000000001"
            .parse::<LdsUri>()
            .is_err());
    }

    // -----------------------------------------------------------------------
    // validate_write_target
    // -----------------------------------------------------------------------

    #[test]
    fn write_target_bare_name() {
        let l = layer("s3://my-bucket/relatrix");
        let name = validate_write_target("config/settings", &l).unwrap();
        assert_eq!(name, "config/settings");
    }

    #[test]
    fn write_target_absolute_uri_matching_layer() {
        let l = layer("s3://my-bucket/relatrix");
        let name =
            validate_write_target("lds://s3:my-bucket/relatrix/config/settings", &l).unwrap();
        assert_eq!(name, "config/settings");
    }

    #[test]
    fn write_target_rejects_versioned_uri() {
        let l = layer("s3://my-bucket/relatrix");
        let err = validate_write_target(
            "lds://s3:my-bucket/relatrix/config/settings?version=LDS20260308.143022.518734Z.00000000000000000000000000000001",
            &l,
        )
        .unwrap_err();
        assert!(matches!(err, LiminalDsError::VersionedWriteUri { .. }));
    }

    #[test]
    fn write_target_rejects_versioned_bare_name() {
        let l = layer("s3://my-bucket/relatrix");
        let err = validate_write_target(
            "config/settings?version=LDS20260308.143022.518734Z.00000000000000000000000000000001",
            &l,
        )
        .unwrap_err();
        assert!(matches!(err, LiminalDsError::VersionedWriteUri { .. }));
    }

    #[test]
    fn write_target_rejects_wrong_bucket() {
        let l = layer("s3://my-bucket/relatrix");
        let err =
            validate_write_target("lds://s3:other-bucket/relatrix/config/settings", &l).unwrap_err();
        assert!(matches!(err, LiminalDsError::WriteLayerMismatch { .. }));
    }

    #[test]
    fn write_target_rejects_wrong_prefix() {
        let l = layer("s3://my-bucket/relatrix");
        let err =
            validate_write_target("lds://s3:my-bucket/other-prefix/config/settings", &l).unwrap_err();
        assert!(matches!(err, LiminalDsError::WriteLayerMismatch { .. }));
    }

    #[test]
    fn write_target_rejects_non_lds_scheme() {
        let l = layer("s3://my-bucket/relatrix");
        let err = validate_write_target("s3://my-bucket/relatrix/config/settings", &l).unwrap_err();
        assert!(matches!(err, LiminalDsError::InvalidUriScheme { .. }));
    }

    #[test]
    fn write_target_allows_dots_in_name() {
        let l = layer("s3://my-bucket/relatrix");
        let name = validate_write_target("config/settings.json", &l).unwrap();
        assert_eq!(name, "config/settings.json");
    }

    #[test]
    fn write_target_rejects_lds_marker_in_name() {
        let l = layer("s3://my-bucket/relatrix");
        let err = validate_write_target("config/settings.LDS.json", &l).unwrap_err();
        assert!(matches!(err, LiminalDsError::InvalidItemName { .. }));
    }

    #[test]
    fn write_target_no_prefix_layer() {
        let l = layer("s3://my-bucket");
        let name = validate_write_target("lds://s3:my-bucket/config/settings", &l).unwrap();
        assert_eq!(name, "config/settings");
    }

    // -----------------------------------------------------------------------
    // resolve_read_target
    // -----------------------------------------------------------------------

    #[test]
    fn read_target_bare_name_no_version() {
        let layers = vec![layer("s3://my-bucket/relatrix")];
        let (name, version) = resolve_read_target("config/settings", None, &layers).unwrap();
        assert_eq!(name, "config/settings");
        assert!(version.is_none());
    }

    #[test]
    fn read_target_bare_name_with_param_version() {
        let layers = vec![layer("s3://my-bucket/relatrix")];
        let v = ts("LDS20260308.143022.518734Z.00000000000000000000000000000001");
        let (name, version) = resolve_read_target("config/settings", Some(&v), &layers).unwrap();
        assert_eq!(name, "config/settings");
        assert_eq!(version.unwrap(), v);
    }

    #[test]
    fn read_target_uri_with_version() {
        let layers = vec![layer("s3://my-bucket/relatrix")];
        let (name, version) = resolve_read_target(
            "lds://s3:my-bucket/relatrix/config/settings?version=LDS20260308.143022.518734Z.00000000000000000000000000000001",
            None,
            &layers,
        )
        .unwrap();
        assert_eq!(name, "config/settings");
        assert_eq!(
            version.unwrap().to_string(),
            "LDS20260308.143022.518734Z.00000000000000000000000000000001"
        );
    }

    #[test]
    fn read_target_conflicting_version() {
        let layers = vec![layer("s3://my-bucket/relatrix")];
        let v = ts("LDS20260308.143022.518734Z.00000000000000000000000000000001");
        let err = resolve_read_target(
            "config/settings?version=LDS20260308.143022.518734Z.00000000000000000000000000000001",
            Some(&v),
            &layers,
        )
        .unwrap_err();
        assert!(matches!(err, LiminalDsError::ConflictingVersion { .. }));
    }

    #[test]
    fn read_target_absolute_uri_resolves_against_layers() {
        let layers = vec![
            layer("s3://other-bucket/prefix"),
            layer("s3://my-bucket/relatrix"),
        ];
        let (name, _) = resolve_read_target(
            "lds://s3:my-bucket/relatrix/config/settings",
            None,
            &layers,
        )
        .unwrap();
        assert_eq!(name, "config/settings");
    }

    #[test]
    fn read_target_rejects_non_lds_scheme() {
        let layers = vec![layer("s3://my-bucket/relatrix")];
        let err =
            resolve_read_target("s3://my-bucket/relatrix/config/settings", None, &layers)
                .unwrap_err();
        assert!(matches!(err, LiminalDsError::InvalidUriScheme { .. }));
    }

    #[test]
    fn read_target_unmatched_absolute_uri_errors() {
        let layers = vec![layer("s3://other-bucket/other-prefix")];
        let err = resolve_read_target(
            "lds://s3:my-bucket/relatrix/config/settings",
            None,
            &layers,
        )
        .unwrap_err();
        assert!(matches!(err, LiminalDsError::ReadLayerMismatch { .. }));
    }

    #[test]
    fn read_target_prefers_longest_prefix_match() {
        // Two layers in the same bucket with nested prefixes.
        let layers = vec![
            layer("s3://my-bucket/app"),
            layer("s3://my-bucket/app/nested"),
        ];
        let (name, _) = resolve_read_target(
            "lds://s3:my-bucket/app/nested/config/settings",
            None,
            &layers,
        )
        .unwrap();
        // Should resolve against the longer prefix "app/nested", not "app".
        assert_eq!(name, "config/settings");
    }

}
