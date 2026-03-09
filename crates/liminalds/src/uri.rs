use std::fmt;
use std::str::FromStr;

use crate::error::LiminalDsError;
use crate::layer::Layer;
use crate::timestamp::LdsTimestamp;

/// A parsed liminal_ds URI identifying an item (optionally at a specific version).
///
/// ## URI Formats
///
/// | Form | Example |
/// |------|---------|
/// | Absolute + versioned | `lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z` |
/// | Absolute, unversioned | `lds://my-bucket/relatrix/features/extraction` |
/// | Relative + versioned | `features/extraction?version=LDS20260308.143022.518734Z` |
/// | Relative, unversioned | `features/extraction` |
///
/// ## Prefix / name boundary
///
/// For URIs **constructed** via [`LdsUri::absolute`] or **resolved** via
/// [`LdsUri::resolve`], `prefix` is `Some` and `name` is the bare item name
/// (e.g. `"features/extraction"`).
///
/// For URIs **parsed** from a string, `prefix` is `None` and `name` contains
/// the full path after the bucket (e.g. `"relatrix/features/extraction"`).
/// The boundary between the store's key prefix and the item name cannot be
/// determined from the string alone; call [`LdsUri::resolve`] with the relevant
/// [`Layer`] to split them correctly.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LdsUri {
    /// S3 bucket.  `None` for relative URIs.
    pub bucket: Option<String>,
    /// S3 key prefix (the store's root path within the bucket).
    /// `None` for relative URIs and for absolute URIs that were parsed from
    /// a string but not yet resolved against a [`Layer`].
    pub prefix: Option<String>,
    /// Item name.
    ///
    /// For relative URIs and for URIs constructed/resolved with a [`Layer`],
    /// this is the bare item name (e.g. `"features/extraction"`).
    ///
    /// For absolute URIs *parsed* from a string this contains the full path
    /// component after the bucket (e.g. `"relatrix/features/extraction"`).
    /// Call [`LdsUri::resolve`] to extract the bare name.
    pub name: String,
    /// Version.  `None` means "latest" / unspecified.
    pub version: Option<LdsTimestamp>,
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
    pub fn relative(name: &str, version: &LdsTimestamp) -> Self {
        LdsUri {
            bucket: None,
            prefix: None,
            name: name.to_string(),
            version: Some(*version),
        }
    }

    /// Create a relative URI referring to the latest version of an item (no version pinned).
    pub fn relative_unversioned(name: &str) -> Self {
        LdsUri {
            bucket: None,
            prefix: None,
            name: name.to_string(),
            version: None,
        }
    }

    /// Create an absolute URI from a layer, item name, and version.
    ///
    /// # Panics
    ///
    /// Panics if `layer` does not have a valid `s3://` root URL.  All
    /// [`Layer`] values constructed from well-formed S3 roots satisfy this.
    pub fn absolute(layer: &Layer, name: &str, version: &LdsTimestamp) -> Self {
        let (bucket, prefix) = layer
            .bucket_and_prefix()
            .expect("Layer must have a valid s3:// root URL to construct an absolute LdsUri");
        LdsUri {
            bucket: Some(bucket.to_string()),
            prefix: Some(prefix.to_string()),
            name: name.to_string(),
            version: Some(*version),
        }
    }

    /// Create an absolute URI referring to the latest version of an item (no version pinned).
    ///
    /// # Panics
    ///
    /// Panics if `layer` does not have a valid `s3://` root URL.
    pub fn absolute_unversioned(layer: &Layer, name: &str) -> Self {
        let (bucket, prefix) = layer
            .bucket_and_prefix()
            .expect("Layer must have a valid s3:// root URL to construct an absolute LdsUri");
        LdsUri {
            bucket: Some(bucket.to_string()),
            prefix: Some(prefix.to_string()),
            name: name.to_string(),
            version: None,
        }
    }

    /// Resolve a URI against a [`Layer`].
    ///
    /// - **Relative URI**: fills in `bucket` and `prefix` from the layer.
    /// - **Absolute, unresolved** (`prefix == None`): if the URI's bucket
    ///   matches the layer's bucket and the full path starts with the layer's
    ///   prefix, strips the prefix and sets the `prefix` field correctly.
    ///   If the bucket or prefix does not match the layer, the URI is returned
    ///   unchanged so a mismatched layer cannot corrupt the name silently.
    /// - **Already resolved**: returned unchanged.
    pub fn resolve(self, layer: &Layer) -> Self {
        let Some((layer_bucket, layer_prefix)) = layer.bucket_and_prefix() else {
            return self;
        };

        match (&self.bucket, &self.prefix) {
            // Relative → absolute.
            (None, _) => LdsUri {
                bucket: Some(layer_bucket.to_string()),
                prefix: Some(layer_prefix.to_string()),
                ..self
            },
            // Absolute but unresolved: verify bucket and prefix match before splitting.
            (Some(uri_bucket), None) => {
                if uri_bucket != layer_bucket {
                    // Different bucket — cannot apply this layer's prefix.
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

    /// True if this URI specifies a version.
    pub fn is_versioned(&self) -> bool {
        self.version.is_some()
    }

    /// True if this is an absolute URI (has a bucket).
    pub fn is_absolute(&self) -> bool {
        self.bucket.is_some()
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

impl fmt::Display for LdsUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.bucket {
            Some(bucket) => write!(f, "lds://{}/{}", bucket, self.full_path())?,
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
            // Absolute URI: lds://{bucket}/{path}[?version={v}]
            let (bucket_str, path_with_query) = rest
                .split_once('/')
                .ok_or_else(|| err("absolute URI must have at least one '/' after 'lds://{bucket}'"))?;

            if bucket_str.is_empty() {
                return Err(err("bucket must not be empty"));
            }

            let (path, version) = split_path_and_version(path_with_query, &err)?;

            if path.is_empty() {
                return Err(err("path must not be empty"));
            }

            Ok(LdsUri {
                bucket: Some(bucket_str.to_string()),
                prefix: None, // boundary unknown without a Layer
                name: path,
                version,
            })
        } else {
            // Relative URI: {item_name}[?version={v}]
            let (name, version) = split_path_and_version(s, &err)?;

            if name.is_empty() {
                return Err(err("item name must not be empty"));
            }

            Ok(LdsUri {
                bucket: None,
                prefix: None,
                name,
                version,
            })
        }
    }
}

/// Split `"some/path[?key=val&...]"` into `("some/path", Some(LdsTimestamp))`.
///
/// Parses `&`-separated `key=value` query parameters.  The `version` key is
/// extracted as an `LdsTimestamp`; all other keys are silently ignored,
/// allowing future parameters to be added without breaking existing URIs.
fn split_path_and_version(
    s: &str,
    err: &impl Fn(&str) -> LiminalDsError,
) -> Result<(String, Option<LdsTimestamp>), LiminalDsError> {
    match s.split_once('?') {
        Some((path, query)) => {
            let mut version: Option<LdsTimestamp> = None;
            for pair in query.split('&') {
                if let Some(v) = pair.strip_prefix("version=") {
                    let ts = v
                        .parse::<LdsTimestamp>()
                        .map_err(|_| err(&format!("invalid version string '{v}'")))?;
                    version = Some(ts);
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

    fn ts(s: &str) -> LdsTimestamp {
        s.parse().unwrap()
    }

    fn layer(root: &str) -> Layer {
        Layer::new(root)
    }

    // -----------------------------------------------------------------------
    // Display / round-trip
    // -----------------------------------------------------------------------

    #[test]
    fn relative_versioned_display() {
        let uri = LdsUri::relative("features/extraction", &ts("LDS20260308.143022.518734Z"));
        assert_eq!(
            uri.to_string(),
            "features/extraction?version=LDS20260308.143022.518734Z"
        );
    }

    #[test]
    fn absolute_versioned_display() {
        let l = layer("s3://my-bucket/relatrix");
        let uri = LdsUri::absolute(&l, "features/extraction", &ts("LDS20260308.143022.518734Z"));
        assert_eq!(
            uri.to_string(),
            "lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z"
        );
    }

    #[test]
    fn absolute_no_prefix_display() {
        let l = layer("s3://my-bucket");
        let uri = LdsUri::absolute(&l, "features/extraction", &ts("LDS20260308.143022.518734Z"));
        assert_eq!(
            uri.to_string(),
            "lds://my-bucket/features/extraction?version=LDS20260308.143022.518734Z"
        );
    }

    #[test]
    fn absolute_unversioned_display() {
        let l = layer("s3://my-bucket/relatrix");
        let uri = LdsUri::absolute_unversioned(&l, "features/extraction");
        assert_eq!(
            uri.to_string(),
            "lds://my-bucket/relatrix/features/extraction"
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
        let uri: LdsUri = "features/extraction?version=LDS20260308.143022.518734Z"
            .parse()
            .unwrap();
        assert!(!uri.is_absolute());
        assert!(uri.is_versioned());
        assert_eq!(uri.name, "features/extraction");
        assert_eq!(
            uri.version.unwrap().to_string(),
            "LDS20260308.143022.518734Z"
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
            "lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z"
                .parse()
                .unwrap();
        assert!(uri.is_absolute());
        assert!(uri.is_versioned());
        assert_eq!(uri.bucket.as_deref(), Some("my-bucket"));
        assert!(uri.prefix.is_none()); // not resolved yet
        assert_eq!(uri.name, "relatrix/features/extraction");
    }

    #[test]
    fn parse_absolute_unversioned() {
        let uri: LdsUri = "lds://my-bucket/relatrix/features/extraction"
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
        let s = "features/extraction?version=LDS20260308.143022.518734Z";
        let uri: LdsUri = s.parse().unwrap();
        assert_eq!(uri.to_string(), s);
    }

    #[test]
    fn round_trip_absolute() {
        let s = "lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z";
        let uri: LdsUri = s.parse().unwrap();
        assert_eq!(uri.to_string(), s);
    }

    // -----------------------------------------------------------------------
    // resolve()
    // -----------------------------------------------------------------------

    #[test]
    fn resolve_relative_to_absolute() {
        let l = layer("s3://my-bucket/relatrix");
        let uri = LdsUri::relative("features/extraction", &ts("LDS20260308.143022.518734Z"))
            .resolve(&l);
        assert!(uri.is_absolute());
        assert_eq!(uri.bucket.as_deref(), Some("my-bucket"));
        assert_eq!(uri.prefix.as_deref(), Some("relatrix"));
        assert_eq!(uri.name, "features/extraction");
    }

    #[test]
    fn resolve_absolute_parsed_strips_prefix() {
        let l = layer("s3://my-bucket/relatrix");
        let uri: LdsUri =
            "lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z"
                .parse()
                .unwrap();
        let resolved = uri.resolve(&l);
        assert_eq!(resolved.prefix.as_deref(), Some("relatrix"));
        assert_eq!(resolved.name, "features/extraction");
    }

    #[test]
    fn resolve_already_resolved_is_noop() {
        let l = layer("s3://my-bucket/relatrix");
        let uri = LdsUri::absolute(&l, "features/extraction", &ts("LDS20260308.143022.518734Z"));
        let uri2 = uri.clone().resolve(&l);
        assert_eq!(uri, uri2);
    }

    #[test]
    fn resolve_layer_no_prefix() {
        let l = layer("s3://my-bucket");
        let uri =
            LdsUri::relative("features/extraction", &ts("LDS20260308.143022.518734Z")).resolve(&l);
        assert_eq!(uri.bucket.as_deref(), Some("my-bucket"));
        assert_eq!(uri.prefix.as_deref(), Some(""));
        assert_eq!(uri.name, "features/extraction");
    }

    #[test]
    fn resolve_bucket_mismatch_is_noop() {
        // Resolving against a layer with a different bucket must not corrupt the URI.
        let different_layer = layer("s3://other-bucket/relatrix");
        let uri: LdsUri =
            "lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z"
                .parse()
                .unwrap();
        let original = uri.clone();
        let resolved = uri.resolve(&different_layer);
        assert_eq!(resolved, original);
    }

    #[test]
    fn resolve_prefix_mismatch_is_noop() {
        // Path doesn't start with the layer's prefix → leave unchanged.
        let wrong_prefix_layer = layer("s3://my-bucket/other-prefix");
        let uri: LdsUri =
            "lds://my-bucket/relatrix/features/extraction?version=LDS20260308.143022.518734Z"
                .parse()
                .unwrap();
        let original = uri.clone();
        let resolved = uri.resolve(&wrong_prefix_layer);
        assert_eq!(resolved, original);
    }

    // -----------------------------------------------------------------------
    // Error cases
    // -----------------------------------------------------------------------

    #[test]
    fn parse_error_empty_bucket() {
        assert!("lds:///some/path?version=LDS20260308.143022.518734Z"
            .parse::<LdsUri>()
            .is_err());
    }

    #[test]
    fn parse_error_no_path_after_bucket() {
        assert!("lds://my-bucket".parse::<LdsUri>().is_err());
    }

    #[test]
    fn unknown_query_params_are_ignored() {
        // Unknown keys are tolerated for forward-compatibility.
        let uri: LdsUri = "features/extraction?foo=bar&version=LDS20260308.143022.518734Z"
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
        assert!("?version=LDS20260308.143022.518734Z"
            .parse::<LdsUri>()
            .is_err());
    }
}
