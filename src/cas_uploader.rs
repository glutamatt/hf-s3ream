//! CAS upload pipeline for HF Buckets.
//!
//! Mirrors hf-mount's `src/xet.rs` streaming-writer pattern, but plumbs the
//! bucket-specific xet-write-token endpoint instead of the repo one.
//!
//! Per file:
//!   1. `FileUploadSession::new(config)` — fresh session per file (matches
//!      hf-mount's `create_streaming_writer` for parallel safety).
//!   2. `session.start_clean(None, None, Sha256Policy::Skip)` →
//!      `(file_id, SingleFileCleaner)`.
//!   3. Drive the cleaner with `cleaner.add_data(&chunk).await` per S3 chunk.
//!   4. `cleaner.finish()` returns `(XetFileInfo, dedup_metrics)` — the
//!      `XetFileInfo.hash` is the `xetHash` we need for `BatchOp::AddFile`.
//!   5. `session.finalize()` to flush any pending xorbs/shards.

use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use tracing::info;

use xet_client::cas_client::auth::{AuthError, TokenInfo, TokenRefresher};
use xet_data::deduplication::DeduplicationMetrics;
use xet_data::processing::data_client::default_config;
use xet_data::processing::{FileUploadSession, Sha256Policy, XetFileInfo};

use crate::brake::Limiter;
use crate::bucket_client::{BucketClient, CasTokenInfo};
use crate::BucketRef;

/// Most xorb uploads one copier keeps in flight. xet's high-performance mode
/// (HF_XET_HP, set by the planner on small-file ranges) raises it to 124. Each
/// one stays open at CAS until its commit ends, so when commits slow down, a
/// fleet keeps many requests open there. 64 (xet's own default) still leaves
/// room: a busy copier needs ~30 (~15 xorbs/s, each ~2 s from grant to
/// commit). An explicit HF_XET_CLIENT_AC_MAX_UPLOAD_CONCURRENCY
/// still wins.
const MAX_XORB_UPLOADS: usize = 64;

/// The xet configuration of every CAS session of this process.
fn xet_config() -> xet_runtime::config::XetConfig {
    let mut config = xet_runtime::config::XetConfig::new();
    if std::env::var_os("HF_XET_CLIENT_AC_MAX_UPLOAD_CONCURRENCY").is_none() {
        let client = &mut config.client;
        client.ac_max_upload_concurrency = client.ac_max_upload_concurrency.min(MAX_XORB_UPLOADS);
        client.ac_initial_upload_concurrency = client
            .ac_initial_upload_concurrency
            .min(client.ac_max_upload_concurrency);
    }
    config
}

/// One-time CAS plumbing shared by every commit session: the `XetContext`,
/// the `TranslatorConfig` (CAS endpoint + auto-refreshing write token), and —
/// critically — xet-core's adaptive-concurrency state, which is keyed per
/// (context, endpoint) since xet-core#871. Building a fresh context per
/// session would reset the learned upload concurrency back to its floor on
/// every rotation; sharing one factory lets the ramp persist across the run.
pub struct CasUploaderFactory {
    config: Arc<xet_data::processing::configurations::TranslatorConfig>,
    /// The brake's token bucket, shared by every session (`brake.rs`).
    limiter: Arc<Limiter>,
}

impl CasUploaderFactory {
    /// Fetch the initial CAS write token from the Hub and build the shared
    /// `TranslatorConfig` with a refresher that re-fetches when the JWT
    /// expires. Wraps the caller's tokio runtime via
    /// `XetContext::from_external` so we share a single runtime.
    pub async fn new(
        bucket_client: Arc<BucketClient>,
        bucket: BucketRef,
        limiter: Arc<Limiter>,
    ) -> Result<Self> {
        Self::build(bucket_client, bucket, limiter, None).await
    }

    /// As [`CasUploaderFactory::new`], and every request to CAS carries the
    /// `User-Agent` of `bucket_client` (see [`BucketClient::with_user_agent`]),
    /// so CAS's logs can tell the tool's traffic apart. Without it, xet's
    /// client sends no `User-Agent` at all.
    pub async fn with_user_agent(
        bucket_client: Arc<BucketClient>,
        bucket: BucketRef,
        limiter: Arc<Limiter>,
    ) -> Result<Self> {
        let headers = user_agent_headers(bucket_client.user_agent())?;
        Self::build(bucket_client, bucket, limiter, Some(Arc::new(headers))).await
    }

    async fn build(
        bucket_client: Arc<BucketClient>,
        bucket: BucketRef,
        limiter: Arc<Limiter>,
        headers: Option<Arc<reqwest::header::HeaderMap>>,
    ) -> Result<Self> {
        let initial = bucket_client
            .get_cas_write_token(&bucket)
            .await
            .context("fetch initial CAS write token")?;
        info!(cas_url = %initial.cas_url, exp = initial.exp, "got CAS write token");

        let refresher: Arc<dyn TokenRefresher> = Arc::new(BucketTokenRefresher {
            client: bucket_client,
            bucket,
        });

        // Use the existing tokio runtime (we're called from #[tokio::main]).
        // XetContext::default() would try to detect/create one; we hand it
        // the current handle explicitly to avoid runtime nesting surprises.
        let ctx = xet_runtime::core::XetContext::from_external(
            tokio::runtime::Handle::current(),
            xet_config(),
        );

        let config = default_config(
            &ctx,
            initial.cas_url.clone(),
            Some((initial.access_token, initial.exp)),
            Some(refresher),
            headers,
        )
        .map_err(|e| anyhow::anyhow!("default_config: {e}"))?;

        Ok(Self {
            config: Arc::new(config),
            limiter,
        })
    }

    /// Open a fresh `FileUploadSession` on the shared config — one per
    /// rotating commit session. Cheap: no token fetch, no new context.
    pub async fn new_uploader(&self) -> Result<CasUploader> {
        let session = FileUploadSession::new(self.config.clone())
            .await
            .map_err(|e| anyhow::anyhow!("FileUploadSession::new: {e}"))?;
        Ok(CasUploader {
            session,
            limiter: self.limiter.clone(),
        })
    }
}

/// The headers xet's client adds to every CAS request: only `User-Agent`.
fn user_agent_headers(user_agent: &str) -> Result<reqwest::header::HeaderMap> {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::USER_AGENT,
        reqwest::header::HeaderValue::from_str(user_agent)
            .with_context(|| format!("User-Agent {user_agent:?}"))?,
    );
    Ok(headers)
}

/// Most xorb uploads the xet client runs at once, from the same config
/// [`CasUploaderFactory::new`] builds (env overrides and high-performance mode
/// included). The memory sizing reserves room for them.
pub fn max_xorb_uploads() -> usize {
    xet_config().client.ac_max_upload_concurrency
}

/// Uploads bytes to CAS and returns `XetFileInfo` (hash + size + optional sha256).
///
/// Owns a single shared `FileUploadSession` for the whole batch — multiple
/// parallel files share one session so xet-data can dedup xorbs across files
/// and emit a single shard upload at finalize. Mirrors the PR #72 batched-flush
/// model that hf-mount uses in `--advanced-writes`, but with no FUSE in the loop.
pub struct CasUploader {
    session: Arc<FileUploadSession>,
    limiter: Arc<Limiter>,
}

impl CasUploader {
    /// Upload one file's bytes from an async byte stream into the shared
    /// session. Returns the `XetFileInfo` whose `.hash` is the `xetHash` for
    /// `BatchOp::AddFile`. Safe to call concurrently across parallel files —
    /// `start_clean` takes `&Arc<Self>` and each cleaner is independent.
    ///
    /// `on_ingest(len)` fires after each chunk is ACCEPTED by `add_data` —
    /// distinct from the S3-read credit, so metrics can tell "S3 delivering
    /// but CAS blocked" from "S3 stalled".
    ///
    /// `expected_size` is the source object's byte length. INTEGRITY GUARD: the
    /// stream may be fed by a decoupled reader task (multipart path) whose death
    /// closes the channel — which this loop would otherwise see as a clean
    /// end-of-stream and finalize a TRUNCATED file with a self-consistent (but
    /// wrong) hash. We refuse to finalize unless the whole object was ingested,
    /// turning any short read (reader panic, partial S3 response, mutated
    /// source) into a retryable error instead of silent corruption.
    pub async fn upload_stream<S, F>(
        &self,
        mut chunks: S,
        expected_size: u64,
        mut on_ingest: F,
    ) -> Result<(XetFileInfo, DeduplicationMetrics)>
    where
        S: Stream<Item = Result<Bytes>> + Unpin,
        F: FnMut(u64),
    {
        let (_id, mut cleaner) = self
            .session
            .start_clean(None, None, Sha256Policy::Skip)
            .map_err(|e| anyhow::anyhow!("start_clean: {e}"))?;

        let mut total: u64 = 0;
        while let Some(chunk) = chunks.next().await {
            let buf = chunk.context("read S3 chunk")?;
            // The brake: wait for the bytes/s CAS can take now.
            self.limiter.acquire(buf.len() as u64).await;
            cleaner
                .add_data(&buf)
                .await
                .map_err(|e| anyhow::anyhow!("add_data: {e}"))?;
            total += buf.len() as u64;
            on_ingest(buf.len() as u64);
        }

        if total != expected_size {
            anyhow::bail!(
                "read truncated: ingested {total} of {expected_size} bytes before end-of-stream \
                 — refusing to finalize (reader died, partial S3 response, or source mutated)"
            );
        }

        let (info, metrics) = cleaner
            .finish()
            .await
            .map_err(|e| anyhow::anyhow!("cleaner.finish: {e}"))?;

        Ok((info, metrics))
    }

    /// Flush any pending xorbs/shards and close the upload session.
    /// Call once after all `upload_stream` calls have completed.
    pub async fn finalize(&self) -> Result<()> {
        self.session
            .clone()
            .finalize()
            .await
            .map_err(|e| anyhow::anyhow!("session.finalize: {e}"))?;
        Ok(())
    }
}

/// Re-fetches the CAS write token from the Hub when the JWT is about to expire.
struct BucketTokenRefresher {
    client: Arc<BucketClient>,
    bucket: BucketRef,
}

#[async_trait]
impl TokenRefresher for BucketTokenRefresher {
    async fn refresh(&self) -> std::result::Result<TokenInfo, AuthError> {
        let info: CasTokenInfo = self
            .client
            .get_cas_write_token(&self.bucket)
            .await
            .map_err(|e| AuthError::TokenRefreshFailure(e.to_string()))?;
        Ok((info.access_token, info.exp))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_user_agent_is_the_only_header() {
        let h = user_agent_headers("other-tool/1.0 hf-s3ream/0.3.16").unwrap();
        assert_eq!(h.len(), 1);
        assert_eq!(
            h.get(reqwest::header::USER_AGENT).unwrap(),
            "other-tool/1.0 hf-s3ream/0.3.16"
        );
        assert!(user_agent_headers("bad\nagent").is_err());
    }
}
