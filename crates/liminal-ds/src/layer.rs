use crate::error::LiminalDsError;

/// A parsed storage location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    /// An S3 bucket and key prefix, without leading or trailing slashes.
    S3 { bucket: String, prefix: String },
    /// A literal absolute path, without a trailing slash.
    Local { path: String },
}

/// A storage root forming one layer of a `LiminalDS`.
#[derive(Debug, Clone)]
pub struct Layer {
    root: String,
    location: Location,
}

impl Layer {
    /// Parses an S3 or absolute local root. Paths are not percent-decoded.
    pub fn parse(root: &str) -> Result<Self, LiminalDsError> {
        let invalid = |reason: &str| LiminalDsError::InvalidRoot {
            root: root.to_owned(),
            reason: reason.to_owned(),
        };
        // Strip one optional slash; any remaining empty segment is invalid.
        let canonical = root.strip_suffix('/').unwrap_or(root);
        let location = if let Some(rest) = canonical.strip_prefix("s3://") {
            let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
            if bucket.is_empty() {
                return Err(invalid("S3 bucket must not be empty"));
            }
            if rest.contains('/') && prefix.split('/').any(str::is_empty) {
                return Err(invalid("S3 prefix must not contain empty segments"));
            }
            Location::S3 { bucket: bucket.to_owned(), prefix: prefix.to_owned() }
        } else if let Some(path) = canonical.strip_prefix("file://") {
            if path.contains('?') {
                return Err(invalid("reserved query delimiter"));
            }
            let Some(segments) = path.strip_prefix('/') else {
                return Err(invalid("local path must be absolute"));
            };
            if segments.split('/').any(|segment| matches!(segment, "" | "." | "..")) {
                return Err(invalid("local path must contain nonempty segments other than '.' or '..'"));
            }
            Location::Local { path: path.to_owned() }
        } else {
            return Err(invalid("expected s3://bucket[/prefix] or file:///absolute/path"));
        };
        Ok(Self { root: canonical.to_owned(), location })
    }

    pub fn root(&self) -> &str {
        &self.root
    }

    pub fn location(&self) -> &Location {
        &self.location
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_roots() {
        for (root, canonical, location) in [
            ("s3://b", "s3://b", Location::S3 { bucket: "b".into(), prefix: "".into() }),
            ("s3://b/p", "s3://b/p", Location::S3 { bucket: "b".into(), prefix: "p".into() }),
            ("s3://b/p/q/", "s3://b/p/q", Location::S3 { bucket: "b".into(), prefix: "p/q".into() }),
            ("file:///data/store", "file:///data/store", Location::Local { path: "/data/store".into() }),
            ("file:///data/store/", "file:///data/store", Location::Local { path: "/data/store".into() }),
        ] {
            let layer = Layer::parse(root).unwrap();
            assert_eq!(layer.root(), canonical);
            assert_eq!(layer.location(), &location);
        }
        for root in [
            "s3://", "s3:///p", "s3://b//p", "file://rel/path", "file:///",
            "file:///a/../b", "file:///tmp/store?blue", "gs://b", "/abs/path",
        ] {
            assert!(matches!(Layer::parse(root), Err(LiminalDsError::InvalidRoot { .. })), "{root}");
        }
    }
}
