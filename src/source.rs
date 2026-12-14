//! The source of a copy: an S3 bucket (`s3://`), or a Google Cloud Storage
//! bucket (`gs://`) read through the XML API of Cloud Storage, which works
//! like S3.
//!
//! A gs:// source uses the same two clients as S3 (aws-sdk-s3 lists,
//! object_store reads). Only three things change: the endpoint, the region in
//! the signature, and the credentials. Cloud Storage signs S3-style requests
//! with an HMAC key, which gcloud keeps in the properties
//! `storage/gs_xml_access_key_id` and `storage/gs_xml_secret_access_key`: so
//! the binary reads them from the env vars gcloud uses for these properties.

use anyhow::{bail, Context, Result};
use url::Url;

/// The XML API of Cloud Storage, which answers S3 requests.
pub(crate) const GCS_XML_ENDPOINT: &str = "https://storage.googleapis.com";

/// The region in the signature of a Cloud Storage request. Google's own S3
/// samples use `auto`.
pub(crate) const GCS_SIGNING_REGION: &str = "auto";

/// gcloud's env var for the property `storage/gs_xml_access_key_id`.
pub(crate) const GCS_HMAC_ID_ENV: &str = "CLOUDSDK_STORAGE_GS_XML_ACCESS_KEY_ID";
/// gcloud's env var for the property `storage/gs_xml_secret_access_key`.
pub(crate) const GCS_HMAC_SECRET_ENV: &str = "CLOUDSDK_STORAGE_GS_XML_SECRET_ACCESS_KEY";

/// The env var that points an s3:// source at another S3-compatible service.
/// Both S3 clients read it themselves; the planner forwards it to its copiers.
pub(crate) const S3_ENDPOINT_ENV: &str = "AWS_ENDPOINT_URL";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Provider {
    S3,
    Gcs,
}

impl Provider {
    /// The name people know the service by, for logs and messages.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Provider::S3 => "S3",
            Provider::Gcs => "Google Cloud Storage",
        }
    }

    /// The endpoint of the S3 API to call, when it is not AWS.
    pub(crate) fn endpoint(self) -> Option<String> {
        match self {
            Provider::Gcs => Some(GCS_XML_ENDPOINT.to_string()),
            Provider::S3 => custom_s3_endpoint(),
        }
    }
}

/// A parsed source URL: `s3://bucket/prefix` or `gs://bucket/prefix`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceUrl {
    pub provider: Provider,
    pub bucket: String,
    pub prefix: String,
}

impl SourceUrl {
    pub(crate) fn parse(url: &str) -> Result<Self> {
        let parsed = Url::parse(url).with_context(|| format!("parse {url}"))?;
        let provider = match parsed.scheme() {
            "s3" => Provider::S3,
            "gs" => Provider::Gcs,
            _ => bail!("the source must be s3://bucket/prefix/ or gs://bucket/prefix/, got {url}"),
        };
        let bucket = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .with_context(|| format!("source URL missing bucket: {url}"))?
            .to_string();
        let prefix = parsed.path().trim_start_matches('/').to_string();
        Ok(Self {
            provider,
            bucket,
            prefix,
        })
    }
}

/// The S3-compatible endpoint set for an s3:// source, if any (non-empty).
pub(crate) fn custom_s3_endpoint() -> Option<String> {
    std::env::var(S3_ENDPOINT_ENV)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// An HMAC key of Cloud Storage. No `Debug`: the secret must not reach a log.
pub(crate) struct Hmac {
    pub access_id: String,
    pub secret: String,
}

/// The HMAC key for a gs:// source, from the environment.
pub(crate) fn gcs_hmac() -> Option<Hmac> {
    gcs_hmac_from(|name| std::env::var(name).ok())
}

/// gcloud's variables first. Else the AWS variables, where Google's own docs
/// put an HMAC key for S3 tools, but only when the access ID is a Cloud
/// Storage one (`GOOG…`): AWS keys set in the same shell never go to Google.
pub(crate) fn gcs_hmac_from(get: impl Fn(&str) -> Option<String>) -> Option<Hmac> {
    let pair = |id: &str, secret: &str| {
        let access_id = get(id)?.trim().to_string();
        let secret = get(secret)?.trim().to_string();
        (!access_id.is_empty() && !secret.is_empty()).then_some(Hmac { access_id, secret })
    };
    pair(GCS_HMAC_ID_ENV, GCS_HMAC_SECRET_ENV).or_else(|| {
        pair("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")
            .filter(|h| h.access_id.starts_with("GOOG"))
    })
}

/// Fails early, with what to do, when a gs:// source has nothing to sign with.
pub(crate) fn check_credentials(source: &SourceUrl, anonymous: bool) -> Result<()> {
    if source.provider == Provider::Gcs && !anonymous && gcs_hmac().is_none() {
        bail!(
            "a gs:// source needs an HMAC key of Cloud Storage: set {GCS_HMAC_ID_ENV} and \
             {GCS_HMAC_SECRET_ENV} (create the key with `gcloud storage hmac create \
             SERVICE_ACCOUNT_EMAIL`), or pass --no-sign-request for a public bucket"
        );
    }
    Ok(())
}

/// What a person can do about an error from a gs:// source, when its cause
/// is known: the AWS-style error codes and object_store messages do not say
/// it in Cloud Storage terms. Every hint starts with "Cloud Storage ": the CLI
/// and the Space show the first error line as the hint only then.
fn gcs_hint(error_text: &str, anonymous: bool) -> Option<&'static str> {
    if error_text.contains("Content-Length Header missing") {
        Some(
            "Cloud Storage serves an object stored with Content-Encoding: gzip \
             decompressed, without its size, so it cannot be copied as it is stored; \
             skip it with --exclude",
        )
    } else if error_text.contains("NoSuchBucket") {
        Some("Cloud Storage has no such bucket: check the name in gs://BUCKET/")
    } else if error_text.contains("SignatureDoesNotMatch")
        || error_text.contains("InvalidAccessKeyId")
    {
        Some(
            "Cloud Storage refused the HMAC key: check the access ID and the secret \
             (a new key can take up to a minute to work)",
        )
    } else if error_text.contains("AccessDenied") && anonymous {
        Some(
            "Cloud Storage refused an anonymous read: this bucket is not public; read it \
             with an HMAC key instead of --no-sign-request",
        )
    } else if error_text.contains("AccessDenied") {
        Some(
            "Cloud Storage refused the read: the service account of the HMAC key needs \
             the role Storage Object Viewer on the bucket",
        )
    } else {
        None
    }
}

/// Puts the hint for a gs:// error in front of the error, when there is one.
/// `anonymous`: the source was read with --no-sign-request.
pub(crate) fn explain(provider: Provider, anonymous: bool, error: anyhow::Error) -> anyhow::Error {
    if provider != Provider::Gcs {
        return error;
    }
    match gcs_hint(&format!("{error:#}"), anonymous) {
        Some(hint) => error.context(hint),
        None => error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn parses_s3_and_gs_urls() {
        let s3 = SourceUrl::parse("s3://my-bucket/a/b/").unwrap();
        assert_eq!(
            s3,
            SourceUrl {
                provider: Provider::S3,
                bucket: "my-bucket".into(),
                prefix: "a/b/".into()
            }
        );
        let gs = SourceUrl::parse("gs://my-bucket").unwrap();
        assert_eq!(gs.provider, Provider::Gcs);
        assert_eq!(gs.bucket, "my-bucket");
        assert_eq!(gs.prefix, "");
        // A domain-named bucket (dots are allowed on Cloud Storage).
        assert_eq!(
            SourceUrl::parse("gs://data.example.com/x/").unwrap().bucket,
            "data.example.com"
        );
        assert!(SourceUrl::parse("https://my-bucket/a/").is_err());
        assert!(SourceUrl::parse("gcs://my-bucket/a/").is_err());
        assert!(SourceUrl::parse("gs:///a/").is_err());
    }

    #[test]
    fn a_gs_source_calls_the_gcs_xml_api() {
        assert_eq!(Provider::Gcs.endpoint().as_deref(), Some(GCS_XML_ENDPOINT));
        assert_eq!(Provider::Gcs.name(), "Google Cloud Storage");
    }

    fn env(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| m.get(k).cloned()
    }

    #[test]
    fn the_hmac_key_comes_from_gcloud_names_then_from_aws_names_if_it_is_a_gcs_key() {
        let both = env(&[
            (GCS_HMAC_ID_ENV, "GOOG1EGCLOUD"),
            (GCS_HMAC_SECRET_ENV, "s1"),
            ("AWS_ACCESS_KEY_ID", "GOOG1EAWS"),
            ("AWS_SECRET_ACCESS_KEY", "s2"),
        ]);
        let h = gcs_hmac_from(both).unwrap();
        assert_eq!(
            (h.access_id.as_str(), h.secret.as_str()),
            ("GOOG1EGCLOUD", "s1")
        );

        let aws_names = env(&[
            ("AWS_ACCESS_KEY_ID", "GOOG1EAWS"),
            ("AWS_SECRET_ACCESS_KEY", "s2"),
        ]);
        assert_eq!(gcs_hmac_from(aws_names).unwrap().access_id, "GOOG1EAWS");

        // Real AWS keys in the same shell are not an HMAC key of Cloud Storage.
        let aws_keys = env(&[
            ("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE"),
            ("AWS_SECRET_ACCESS_KEY", "s"),
        ]);
        assert!(gcs_hmac_from(aws_keys).is_none());
        // Half a pair, or empty values, is no key.
        assert!(gcs_hmac_from(env(&[(GCS_HMAC_ID_ENV, "GOOG1E")])).is_none());
        assert!(
            gcs_hmac_from(env(&[(GCS_HMAC_ID_ENV, " "), (GCS_HMAC_SECRET_ENV, "s")])).is_none()
        );
    }

    #[test]
    fn gcs_errors_get_a_hint_in_gcs_terms() {
        let gzip = "upload gz/a.gz: read S3 chunk: Generic S3 error: Content-Length Header missing from response";
        assert!(gcs_hint(gzip, false)
            .unwrap()
            .contains("Content-Encoding: gzip"));
        let denied = "Error { code: \"AccessDenied\" }";
        assert!(gcs_hint(denied, false)
            .unwrap()
            .contains("Storage Object Viewer"));
        assert!(gcs_hint(denied, true).unwrap().contains("not public"));
        assert!(gcs_hint("unhandled error (SignatureDoesNotMatch)", false)
            .unwrap()
            .contains("HMAC key"));
        assert!(gcs_hint("code: \"NoSuchBucket\"", false)
            .unwrap()
            .contains("no such bucket"));
        // Every hint starts the same way: the CLI and the Space rely on it.
        for (text, anonymous) in [
            (gzip, false),
            (denied, false),
            (denied, true),
            ("NoSuchBucket", false),
            ("SignatureDoesNotMatch", false),
        ] {
            assert!(gcs_hint(text, anonymous)
                .unwrap()
                .starts_with("Cloud Storage "));
        }
        assert_eq!(gcs_hint("connection reset", false), None);
        // An S3 error is left as it is.
        let e = explain(Provider::S3, false, anyhow::anyhow!("AccessDenied"));
        assert_eq!(format!("{e:#}"), "AccessDenied");
        let e = explain(Provider::Gcs, false, anyhow::anyhow!("AccessDenied"));
        assert!(format!("{e}").contains("Storage Object Viewer"));
    }
}
