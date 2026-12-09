//! CAS upload pipeline for HF Buckets, on the `xet_session` API of the public
//! `hf-xet` crate.
//!
//! One `XetSession` per process. One `XetUploadCommit` per rotating commit
//! session (`sync.rs`). Per file:
//!   1. `commit.upload_stream(None, Sha256Policy::Skip)` → a stream handle.
//!   2. `handle.write(chunk)` for each S3 chunk (no copy: xet keeps the `Bytes`).
//!   3. `handle.finish()` → `XetFileMetadata`; its `xet_info.hash` is the
//!      `xetHash` of `BatchOp::AddFile`.
//!   4. An attempt that ends any other way (S3 error, short read, stall-abort
//!      that drops the attempt) aborts its handle: the commit leaves that
//!      stream out, so the file can be retried on a new stream of the same
//!      commit (xet-core#992, fixed by xet-core#1098).
//!   5. `commit.commit()` flushes the pending xorbs and the shard to CAS. The
//!      files reach the bucket later, through the `/batch` call of `sync.rs`.

use std::sync::Arc;

use anyhow::{Context, Result};
use bytes::Bytes;
use futures::{Stream, StreamExt};
use tracing::info;

use xet::xet_session::{
    DeduplicationMetrics, HeaderMap, Sha256Policy, XetConfig, XetFileInfo, XetSession,
    XetSessionBuilder, XetStreamUpload, XetUploadCommit,
};

use crate::brake::Limiter;
use crate::bucket_client::BucketClient;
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
fn xet_config() -> XetConfig {
    let mut config = XetConfig::new();
    if std::env::var_os("HF_XET_CLIENT_AC_MAX_UPLOAD_CONCURRENCY").is_none() {
        let client = &mut config.client;
        client.ac_max_upload_concurrency = client.ac_max_upload_concurrency.min(MAX_XORB_UPLOADS);
        client.ac_initial_upload_concurrency = client
            .ac_initial_upload_concurrency
            .min(client.ac_max_upload_concurrency);
    }
    config
}

/// Where each commit uploads, and how it authenticates.
struct CommitAuth {
    endpoint: String,
    /// The first CAS token and its expiry (Unix seconds).
    token: Option<(String, u64)>,
    /// The route xet calls for a new CAS token, and its headers.
    refresh: Option<(String, HeaderMap)>,
}

/// One-time CAS plumbing shared by every commit session: one `XetSession`
/// (one xet context on our tokio runtime), the CAS endpoint and the token
/// route. xet keeps its adaptive-concurrency state per context and endpoint
/// (since xet-core#871), so all the commits of the run share the learned
/// upload concurrency instead of starting again from its floor at each
/// rotation.
pub struct CasUploaderFactory {
    session: XetSession,
    auth: CommitAuth,
    /// The brake's token bucket, shared by every session (`brake.rs`).
    limiter: Arc<Limiter>,
}

impl CasUploaderFactory {
    /// Fetch the first CAS write token from the Hub, for the CAS endpoint and
    /// the first JWT. xet refreshes the token itself through the same bucket
    /// route when it nears its expiry.
    pub async fn new(
        bucket_client: Arc<BucketClient>,
        bucket: BucketRef,
        limiter: Arc<Limiter>,
    ) -> Result<Self> {
        let initial = bucket_client
            .get_cas_write_token(&bucket)
            .await
            .context("fetch initial CAS write token")?;
        info!(cas_url = %initial.cas_url, exp = initial.exp, "got CAS write token");
        let refresh = bucket_client.xet_write_token_route(&bucket)?;
        Self::build(
            CommitAuth {
                endpoint: initial.cas_url,
                token: Some((initial.access_token, initial.exp)),
                refresh: Some(refresh),
            },
            limiter,
        )
    }

    /// The session runs on the caller's tokio runtime (we're called from
    /// `#[tokio::main]`), so xet polls our futures inline: dropping one (the
    /// stall-abort, the finalize timeout) drops xet's work with it.
    fn build(auth: CommitAuth, limiter: Arc<Limiter>) -> Result<Self> {
        let session = XetSessionBuilder::new_with_config(xet_config())
            .with_tokio_handle(tokio::runtime::Handle::current())
            .build()
            .map_err(|e| anyhow::anyhow!("XetSession build: {e}"))?;
        Ok(Self {
            session,
            auth,
            limiter,
        })
    }

    /// Open a fresh upload commit on the shared session — one per rotating
    /// commit session. Cheap: no token fetch (the endpoint is given), no new
    /// context.
    pub async fn new_uploader(&self) -> Result<CasUploader> {
        let mut builder = self
            .session
            .new_upload_commit()
            .map_err(|e| anyhow::anyhow!("new_upload_commit: {e}"))?
            .with_endpoint(self.auth.endpoint.clone());
        if let Some((token, exp)) = &self.auth.token {
            builder = builder.with_token_info(token.clone(), *exp);
        }
        if let Some((url, headers)) = &self.auth.refresh {
            builder = builder.with_token_refresh_url(url.clone(), headers.clone());
        }
        let commit = builder
            .build()
            .await
            .map_err(|e| anyhow::anyhow!("XetUploadCommit build: {e}"))?;
        Ok(CasUploader {
            commit,
            limiter: self.limiter.clone(),
        })
    }
}

/// Most xorb uploads the xet client runs at once, from the same config
/// [`CasUploaderFactory::new`] builds (env overrides and high-performance mode
/// included). The memory sizing reserves room for them.
pub fn max_xorb_uploads() -> usize {
    xet_config().client.ac_max_upload_concurrency
}

/// Uploads bytes to CAS and returns `XetFileInfo` (hash + size + optional sha256).
///
/// Owns one `XetUploadCommit` for the whole batch: the parallel files of the
/// batch share it, so xet can dedup xorbs across files and upload a single
/// shard at finalize.
pub struct CasUploader {
    commit: XetUploadCommit,
    limiter: Arc<Limiter>,
}

impl CasUploader {
    /// Upload one file's bytes from an async byte stream into the shared
    /// commit. Returns the `XetFileInfo` whose `.hash` is the `xetHash` for
    /// `BatchOp::AddFile`. Safe to call concurrently across parallel files:
    /// each stream handle is independent.
    ///
    /// `on_ingest(len)` fires after each chunk is ACCEPTED by `write` —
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
    ///
    /// On any error, or if the caller drops this future, the stream is
    /// aborted, so it does not fail the commit (see [`AbortOnDrop`]).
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
        let stream = AbortOnDrop(
            self.commit
                .upload_stream(None, Sha256Policy::Skip)
                .await
                .map_err(|e| anyhow::anyhow!("upload_stream: {e}"))?,
        );

        let mut total: u64 = 0;
        while let Some(chunk) = chunks.next().await {
            let buf = chunk.context("read S3 chunk")?;
            let len = buf.len() as u64;
            // The brake: wait for the bytes/s CAS can take now.
            self.limiter.acquire(len).await;
            stream
                .0
                .write(buf)
                .await
                .map_err(|e| anyhow::anyhow!("stream write: {e}"))?;
            total += len;
            on_ingest(len);
        }

        if total != expected_size {
            anyhow::bail!(
                "read truncated: ingested {total} of {expected_size} bytes before end-of-stream \
                 — refusing to finalize (reader died, partial S3 response, or source mutated)"
            );
        }

        let meta = stream
            .0
            .finish()
            .await
            .map_err(|e| anyhow::anyhow!("stream finish: {e}"))?;

        Ok((meta.xet_info, meta.dedup_metrics))
    }

    /// Flush any pending xorbs/shards to CAS and close the commit.
    /// Call once after all `upload_stream` calls have completed.
    pub async fn finalize(&self) -> Result<()> {
        self.commit
            .commit()
            .await
            .map_err(|e| anyhow::anyhow!("commit: {e}"))?;
        Ok(())
    }
}

/// A stream upload that is aborted when dropped, unless its `finish()` has
/// started. xet's commit fails on a stream that was neither finished nor
/// aborted, so every way out of an attempt must abort: an error, a short
/// read, or the drop of the attempt by the stall-abort. An aborted stream is
/// left out of the commit, and the retry uses a new stream.
///
/// Known limit: once `finish()` has started, `abort()` does nothing. So an
/// attempt dropped DURING `finish()` (a stall-abort while xet completes the
/// file) still fails the commit; the copier then exits with that error and
/// the planner runs the range again, as for a wedged finalize.
struct AbortOnDrop(XetStreamUpload);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        // A no-op once finish() has started or succeeded.
        self.0.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A factory that uploads to a local CAS in `dir`: xet's `local://`
    /// endpoint, no network, no token.
    fn local_factory(dir: &std::path::Path) -> CasUploaderFactory {
        CasUploaderFactory::build(
            CommitAuth {
                endpoint: format!("local://{}", dir.join("cas").display()),
                token: None,
                refresh: None,
            },
            Arc::new(Limiter::new(false)),
        )
        .unwrap()
    }

    fn chunks(data: &[u8]) -> impl Stream<Item = Result<Bytes>> + Unpin {
        let parts: Vec<Result<Bytes>> = data
            .chunks(1000)
            .map(|c| Ok(Bytes::copy_from_slice(c)))
            .collect();
        futures::stream::iter(parts)
    }

    /// A byte stream that fails after its first chunk, like an S3 read that
    /// breaks mid-file.
    fn broken_after_one_chunk(data: &[u8]) -> impl Stream<Item = Result<Bytes>> + Unpin {
        futures::stream::iter(vec![
            Ok(Bytes::copy_from_slice(&data[..1000])),
            Err(anyhow::anyhow!("S3 connection reset")),
        ])
    }

    fn file(seed: u8, len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| (i as u8).wrapping_mul(31) ^ seed)
            .collect()
    }

    /// A file whose first attempt fails, then succeeds on retry in the same
    /// commit, as `sync::upload_one` does. xet-core#992: the commit failed
    /// with "stream upload not finished before commit".
    #[tokio::test(flavor = "multi_thread")]
    async fn a_retried_file_does_not_fail_the_commit() {
        let dir = tempfile::tempdir().unwrap();
        let factory = local_factory(dir.path());
        let uploader = factory.new_uploader().await.unwrap();
        let a = file(1, 50_000);
        let b = file(2, 70_000);

        let first = uploader
            .upload_stream(broken_after_one_chunk(&a), a.len() as u64, |_| {})
            .await;
        assert!(first.is_err());
        let (info_a, _) = uploader
            .upload_stream(chunks(&a), a.len() as u64, |_| {})
            .await
            .unwrap();
        let (info_b, _) = uploader
            .upload_stream(chunks(&b), b.len() as u64, |_| {})
            .await
            .unwrap();

        uploader.finalize().await.unwrap();
        assert_eq!(info_a.file_size, Some(a.len() as u64));
        assert_eq!(info_b.file_size, Some(b.len() as u64));
        assert_ne!(info_a.hash, info_b.hash);
    }

    /// A short read (the reader died, the stream ended early) is refused
    /// before finish, and does not fail the commit either.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_short_read_does_not_fail_the_commit() {
        let dir = tempfile::tempdir().unwrap();
        let factory = local_factory(dir.path());
        let uploader = factory.new_uploader().await.unwrap();
        let a = file(3, 50_000);

        let short = uploader
            .upload_stream(chunks(&a[..20_000]), a.len() as u64, |_| {})
            .await;
        assert!(format!("{:#}", short.unwrap_err()).contains("read truncated"));
        uploader
            .upload_stream(chunks(&a), a.len() as u64, |_| {})
            .await
            .unwrap();
        uploader.finalize().await.unwrap();
    }

    /// The stall-abort of `sync::upload_one` drops the attempt future in the
    /// middle of the file. The dropped stream must not fail the commit.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_attempt_does_not_fail_the_commit() {
        let dir = tempfile::tempdir().unwrap();
        let factory = local_factory(dir.path());
        let uploader = factory.new_uploader().await.unwrap();
        let a = file(4, 50_000);

        // One chunk, then the source never answers again.
        let stalled = futures::stream::iter(vec![Ok(Bytes::copy_from_slice(&a[..1000]))])
            .chain(futures::stream::pending());
        let attempt = uploader.upload_stream(Box::pin(stalled), a.len() as u64, |_| {});
        let timed_out = tokio::time::timeout(std::time::Duration::from_millis(200), attempt).await;
        assert!(
            timed_out.is_err(),
            "the stalled attempt must still be running"
        );

        uploader
            .upload_stream(chunks(&a), a.len() as u64, |_| {})
            .await
            .unwrap();
        uploader.finalize().await.unwrap();
    }

    /// Without our abort, a stream dropped before finish still fails the
    /// commit: that is xet's contract (xet-core#1098), and the reason for
    /// [`AbortOnDrop`]. If xet changes it, this test says so.
    #[tokio::test(flavor = "multi_thread")]
    async fn xet_fails_the_commit_on_a_stream_left_open() {
        let dir = tempfile::tempdir().unwrap();
        let factory = local_factory(dir.path());
        let uploader = factory.new_uploader().await.unwrap();

        let open = uploader
            .commit
            .upload_stream(None, Sha256Policy::Skip)
            .await
            .unwrap();
        open.write(Bytes::from_static(b"some bytes")).await.unwrap();
        drop(open);

        let err = uploader.finalize().await.unwrap_err();
        assert!(
            format!("{err:#}").contains("not finished before commit"),
            "{err:#}"
        );
    }

    /// The known limit of [`AbortOnDrop`]: a `finish()` dropped before it
    /// ends leaves the stream "finalizing", `abort()` does nothing, and the
    /// commit fails. If xet changes this, this test says so, and the limit in
    /// the doc of [`AbortOnDrop`] can go.
    #[tokio::test(flavor = "multi_thread")]
    async fn xet_fails_the_commit_on_a_finish_dropped_midway() {
        let dir = tempfile::tempdir().unwrap();
        let factory = local_factory(dir.path());
        let uploader = factory.new_uploader().await.unwrap();

        let stream = uploader
            .commit
            .upload_stream(None, Sha256Policy::Skip)
            .await
            .unwrap();
        stream.write(Bytes::from(file(5, 3_000_000))).await.unwrap();
        let mut finish = Box::pin(stream.finish());
        assert!(
            futures::poll!(finish.as_mut()).is_pending(),
            "finish() must still be running to test its drop"
        );
        drop(finish);
        stream.abort();

        let err = uploader.finalize().await.unwrap_err();
        assert!(
            format!("{err:#}").contains("not finished before commit"),
            "{err:#}"
        );
    }
}
