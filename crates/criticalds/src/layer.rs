/// A single S3-backed storage root that forms one layer of a `CriticalDS`.
///
/// A `CriticalDS` may have multiple layers; writes go to the last layer while
/// listings merge all layers together.
#[derive(Debug, Clone)]
pub struct Layer {
    /// The S3 root URL, e.g. `s3://mybucket/myapp/foo`.
    /// No trailing slash.
    pub root: String,
}

impl Layer {
    /// Creates a new `Layer` with the given root.
    ///
    /// Any trailing slash on `root` is stripped for consistency.
    pub fn new(root: impl Into<String>) -> Self {
        let root = root.into();
        Layer {
            root: root.trim_end_matches('/').to_string(),
        }
    }

    /// Returns the (bucket, key_prefix) pair parsed from the root URL.
    ///
    /// e.g. `s3://mybucket/myapp/foo` -> `("mybucket", "myapp/foo")`
    pub fn bucket_and_prefix(&self) -> Option<(&str, &str)> {
        let rest = self.root.strip_prefix("s3://")?;
        if let Some(slash) = rest.find('/') {
            let bucket = &rest[..slash];
            let prefix = &rest[slash + 1..];
            Some((bucket, prefix))
        } else {
            // Root is just the bucket with no prefix path.
            Some((rest, ""))
        }
    }

    /// Builds a full S3 URL by joining the root with a relative key.
    ///
    /// e.g. `layer.s3_url("objects/foo.CDS...")` -> `s3://mybucket/myapp/foo/objects/foo.CDS...`
    pub fn s3_url(&self, relative_key: &str) -> String {
        format!("{}/{}", self.root, relative_key)
    }

    /// Returns the full S3 object key (without the `s3://bucket/` prefix)
    /// by joining the layer's key prefix with a relative key.
    pub fn full_key(&self, relative_key: &str) -> String {
        match self.bucket_and_prefix() {
            Some((_, prefix)) if !prefix.is_empty() => {
                format!("{prefix}/{relative_key}")
            }
            _ => relative_key.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_and_prefix_simple() {
        let layer = Layer::new("s3://mybucket/myprefix");
        assert_eq!(layer.bucket_and_prefix(), Some(("mybucket", "myprefix")));
    }

    #[test]
    fn bucket_and_prefix_deep() {
        let layer = Layer::new("s3://mybucket/deep/prefix");
        assert_eq!(layer.bucket_and_prefix(), Some(("mybucket", "deep/prefix")));
    }

    #[test]
    fn full_key_no_prefix() {
        let layer = Layer::new("s3://mybucket");
        assert_eq!(layer.full_key("objects/foo"), "objects/foo");
    }

    #[test]
    fn full_key_with_prefix() {
        let layer = Layer::new("s3://mybucket/myprefix");
        assert_eq!(layer.full_key("objects/foo"), "myprefix/objects/foo");
    }

    #[test]
    fn new_strips_trailing_slash() {
        let layer = Layer::new("s3://mybucket/myprefix/");
        assert_eq!(layer.root, "s3://mybucket/myprefix");
    }
}
