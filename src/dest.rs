//! The destination of a copy: a bucket, and an optional path inside it.

use anyhow::Result;

/// Parse a destination: `org/name`, or `hf://buckets/org/name[/path]`.
pub fn parse_dest(s: &str) -> Result<BucketRef> {
    let (s, allow_prefix) = match s.strip_prefix("hf://buckets/") {
        Some(s) => (s.trim_matches('/'), true),
        None if s.starts_with("hf://") => {
            anyhow::bail!("destination HF URI must use the buckets/ type: {s}")
        }
        None => (s, false),
    };
    let mut parts = s.split('/');
    let org = parts.next().unwrap_or_default();
    let name = parts.next().unwrap_or_default();
    let path: Vec<_> = parts.collect();
    if org.is_empty() || name.is_empty() || (!allow_prefix && !path.is_empty()) {
        anyhow::bail!("bucket dest must be org/name or hf://buckets/org/name[/path], got: {s}");
    }
    if org.contains('@') || name.contains('@') {
        anyhow::bail!("bucket destinations do not support a revision marker ('@'): {s}");
    }
    if path.iter().any(|segment| segment.is_empty()) {
        anyhow::bail!("destination path must not contain empty segments: {s}");
    }
    Ok(BucketRef {
        org: org.to_string(),
        name: name.to_string(),
        path: path.join("/"),
    })
}

#[derive(Debug, Clone)]
pub struct BucketRef {
    pub org: String,
    pub name: String,
    /// Optional path inside the bucket, parsed from a canonical HF bucket URI.
    pub path: String,
}

impl BucketRef {
    pub fn id(&self) -> String {
        format!("{}/{}", self.org, self.name)
    }

    /// The `hf://buckets/org/name[/path]` form, for commands printed back.
    pub fn uri(&self) -> String {
        match self.path.as_str() {
            "" => format!("hf://buckets/{}", self.id()),
            path => format!("hf://buckets/{}/{path}", self.id()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_legacy_bucket_id() {
        let dest = parse_dest("my-org/my-bucket").unwrap();
        assert_eq!(dest.id(), "my-org/my-bucket");
        assert_eq!(dest.path, "");
        assert_eq!(dest.uri(), "hf://buckets/my-org/my-bucket");
    }

    #[test]
    fn parses_hf_bucket_uri_with_path() {
        let dest = parse_dest("hf://buckets/my-org/my-bucket/path/to/dest/").unwrap();
        assert_eq!(dest.id(), "my-org/my-bucket");
        assert_eq!(dest.path, "path/to/dest");
        assert_eq!(dest.uri(), "hf://buckets/my-org/my-bucket/path/to/dest");
    }

    #[test]
    fn rejects_non_bucket_or_malformed_destinations() {
        assert!(parse_dest("hf://datasets/my-org/my-bucket/path").is_err());
        assert!(parse_dest("hf://buckets/my-org/my-bucket/path//file").is_err());
        assert!(parse_dest("hf://buckets/my-org/my-bucket@main/path").is_err());
        assert!(parse_dest("my-org/my-bucket/path").is_err());
    }
}
