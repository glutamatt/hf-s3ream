//! Top-level sync orchestrator.
//!
//! Phase 2: object_store streams S3 → CasUploader (hf-xet CAS pipeline) →
//! collects XetFileInfo per file → pipelined batch commits on
//! /api/buckets/{id}/batch (one per commit_chunk files, running in the
//! background while later files keep uploading).

use anyhow::{anyhow, bail, Context, Result};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::DateTime;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{ClientOptions, ObjectStore, ObjectStoreExt};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, Mutex};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::bucket_client::{BatchOp, BucketClient};
use crate::cas_uploader::{CasUploader, CasUploaderFactory};
use crate::fleet::{Fleet, Stages};
use crate::jobs_client::{JobInfo, JobSpec, JobStatus, JobsClient};
use crate::memory::{self, PartPool, PartSlot};
use crate::progress::{self, InflightFile, Metrics, Phase};
use crate::source::{self as src, Provider, SourceUrl};
use crate::stop::{self, PlannerLink};
use crate::verify::{self, ListedPages, PlannedRange, Source};
use crate::BucketRef;

pub struct Config {
    pub source_s3_url: String,
    pub dest_bucket: BucketRef,
    pub hub_endpoint: String,
    pub hf_token: String,
    /// Explicit source-bucket region. `None` → auto-detect via HeadBucket.
    pub aws_region: Option<String>,
    pub parallel_files: usize,
    /// Parallel ranged GETs per file (1 = single GET).
    pub s3_part_concurrency: usize,
    /// Part size in bytes for multipart reads.
    pub s3_part_size: u64,
    /// XOR every byte from S3 with this constant before chunking. 0 = no-op.
    /// Used to defeat CAS dedup for upload-bandwidth benchmarks.
    pub xor_byte: u8,
    /// Stop adding files to the work-list once total bytes reaches this. 0 = unlimited.
    pub limit_bytes: u64,
    /// Glob patterns to exclude (matched against the full S3 key). Multiple
    /// patterns OR'd; any match excludes the object. Empty = no exclusion.
    pub exclude_globs: Vec<String>,
    /// Skip source keys the destination already has at the same path with the
    /// same size (one bucket paths-info lookup per S3 list page).
    pub skip_existing: bool,
    /// Worker range lower bound (exclusive): S3 `start-after`. None = from the
    /// start of the prefix. Set by the lister when spawning a per-range copier.
    pub start_after: Option<String>,
    /// Worker range upper bound (inclusive): stop listing once a key sorts past
    /// it. None = to the end of the prefix. Adjacent ranges share a boundary
    /// (range i's stop_at == range i+1's start_after) → gap-free, overlap-free.
    pub stop_at: Option<String>,
    pub dry_run: bool,
    /// Dry run only: stop listing after this long and size the copy from the
    /// listed part (`"partial": true` in DRYRUN_STATS and DRYRUN_PLAN).
    pub dry_run_max: Option<Duration>,
    /// Check the destination after `DONE` (see `verify.rs`).
    pub verify: bool,
    /// Files committed per bucket batch (the "minibatch"). Lower = more frequent
    /// commits + lower peak memory; higher = fewer, larger commits. Bounds memory
    /// (ops Vec + in-flight files) so this scales to hundreds of millions of
    /// objects without holding the whole listing in RAM or POSTing one giant batch.
    pub commit_chunk: usize,
    /// ALSO rotate/commit once the current session holds this many source
    /// bytes (whichever of commit_chunk/commit_bytes trips first). Spreads
    /// commits along the run for big-file ranges whose file count never
    /// reaches commit_chunk. 0 disables the byte trigger.
    pub commit_bytes: u64,
    /// The adaptive brake toward CAS (`brake.rs`): started for a real copy.
    pub brake: Arc<crate::brake::Brake>,
}

pub async fn run(cfg: Config) -> Result<()> {
    // Resolve the source-bucket region BEFORE building the S3 clients: an
    // explicit --aws-region/$AWS_REGION wins, else auto-detect from the bucket
    // (HeadBucket). Using the wrong region makes list/get fail, so this
    // removes the #1 "S3 access failed" footgun for non-us-east-1 buckets.
    let source_url = SourceUrl::parse(&cfg.source_s3_url)?;
    let region = resolve_region(&source_url, cfg.aws_region.as_deref()).await;

    // Fit the copy into this container's memory limit: size the part pool
    // shared by all files, and lower --parallel-files if even that does not
    // fit. The planner sets the values without knowing the RAM of the machine
    // a copier lands on. A dry run moves no data, so it reports nothing.
    let part_size = cfg.s3_part_size.max(1);
    let sizing = memory::fit(
        memory::cgroup_memory_limit(),
        crate::cas_uploader::max_xorb_uploads(),
        cfg.parallel_files,
        cfg.s3_part_concurrency,
        part_size,
    );
    if !cfg.dry_run {
        sizing.report(part_size);
    }
    let parallel = sizing.parallel_files;
    let parts = PartReads {
        concurrency: sizing.s3_part_concurrency,
        size: part_size,
        pool: PartPool::new(sizing.part_pool),
    };

    let store = build_s3_store(&source_url, &region, parts.concurrency)?;
    let (bucket_name, prefix) = (source_url.bucket.clone(), source_url.prefix.clone());
    info!(source = source_url.provider.name(), bucket = %bucket_name, prefix = %prefix, region = %region, endpoint = source_url.provider.endpoint().as_deref().unwrap_or("AWS"), "scanning source (streaming)");

    let bucket_http = Arc::new(BucketClient::new(
        cfg.hub_endpoint.clone(),
        cfg.hf_token.clone(),
    ));

    // Build the --exclude globset once.
    let exclude = build_globset(&cfg.exclude_globs)?;

    // aws-sdk-s3 client for the listing (raw String keys, no Path validation).
    // When many range copiers list the bucket at once (disjoint slices, but the
    // same bucket), S3 connections can saturate and the SDK's ~3.1s default
    // connect timeout then fails list pages. Give connections more headroom +
    // enable SDK retries; we ALSO retry each page ourselves (list_page_with_retry)
    // so a transient list failure never kills the copier.
    let client = build_list_client(&source_url, &region).await;

    let started = Instant::now();
    let xor_byte = cfg.xor_byte;
    if xor_byte != 0 {
        warn!(
            xor_byte = format!("0x{xor_byte:02x}"),
            "XOR transform active: data uploaded will NOT match source. Benchmark mode."
        );
    }

    // Shared live metrics (real copy): distinct S3-read vs CAS-ingest byte
    // counters, in-flight file registry, consumer phase — plus the 5s stats
    // loop with its stall watchdog (see progress.rs).
    let metrics = Metrics::new();

    let stats_handle = if cfg.dry_run {
        None
    } else {
        Some(progress::spawn_stats_loop(
            metrics.clone(),
            parts.pool.clone(),
            cfg.brake.clone(),
        ))
    };
    let brake_handle = if cfg.dry_run { None } else { cfg.brake.spawn() };

    // Real copy: spawn the uploader as a SEPARATE task fed by a bounded channel, so
    // uploading OVERLAPS listing. The listing loop below just filters + sends; the
    // consumer uploads/commits concurrently and back-pressures listing (bounded
    // channel) if uploads fall behind, keeping memory flat. Uploads start on the
    // first object listed — no waiting to buffer a whole commit_chunk first.
    let (tx, consumer) = if cfg.dry_run {
        (None, None)
    } else {
        let cap = cfg.commit_chunk.clamp(256, 100_000);
        let (tx, rx) = mpsc::channel::<S3Object>(cap);
        let handle = tokio::spawn(upload_consumer(
            rx,
            store.clone(),
            bucket_http.clone(),
            cfg.dest_bucket.clone(),
            prefix.clone(),
            parallel,
            parts,
            xor_byte,
            cfg.commit_chunk,
            cfg.commit_bytes,
            metrics.clone(),
            cfg.brake.limiter.clone(),
        ));
        (Some(tx), Some(handle))
    };

    // Streaming state.
    let part16 = 16u64 * 1024 * 1024; // matches default --s3-part-size-mib
    let mut listed = 0u64;
    let mut kept = 0u64;
    let mut skipped_invalid = 0u64;
    let mut skipped_existing = 0u64; // --skip-existing: same path + size at the destination
    let mut skipped_existing_bytes = 0u64;
    let mut last_planned: Option<String> = None; // last key copied or skipped as existing
    let mut pages = ListedPages::default(); // those keys, page by page (`verify.rs`)
    let mut acc_bytes = 0u64; // for --limit-gib; also the "bytes so far" in LISTING
    let mut kept_le16 = 0u64; // kept files ≤16 MiB so far (small-file share for tuning)
                              // dry-run stat accumulators (streaming — no per-object retention).
    let (mut d_count, mut d_total, mut d_min, mut d_max) = (0u64, 0u64, u64::MAX, 0u64);
    let mut hist = [0u64; 64]; // size buckets by bit-length → approximate median
    let mut limit_hit = false;
    // --dry-run-max-secs: when the listing must stop, and whether it did.
    let list_deadline = cfg
        .dry_run_max
        .filter(|_| cfg.dry_run)
        .map(|d| Instant::now() + d);
    let mut partial = false;

    // Manual pagination with per-page retry (instead of the auto-paginator, which
    // ends the stream on the first error). A transient list failure — connect
    // timeout / throttling when many copiers list the same bucket at once — must
    // NOT kill the copier, so we retry each page with backoff.
    let mut continuation: Option<String> = None;
    'outer: loop {
        let page = list_page_with_retry(
            &client,
            &bucket_name,
            &prefix,
            continuation.as_deref(),
            // `start-after` is honored only on the first request; once we have a
            // continuation token S3 pages from there. It's our range lower bound.
            cfg.start_after.as_deref(),
        )
        .await?;
        let listed_before_page = listed;
        // Pass 1: filter the page down to the keys to copy. --skip-existing then
        // looks up exactly these keys, so it cannot disagree with the filters.
        let mut page_keys: Vec<(String, Path, u64, Option<DateTime>)> = Vec::new();
        let mut range_end = false;
        for obj in page.contents() {
            let raw_key = match obj.key() {
                Some(k) => k.to_string(),
                None => continue,
            };
            // Range upper bound (inclusive). S3 lists ascending, so the first key
            // past stop_at means this range is fully consumed — stop after this page.
            if let Some(stop) = cfg.stop_at.as_deref() {
                if raw_key.as_str() > stop {
                    range_end = true;
                    break;
                }
            }
            listed += 1;
            let path = match filter_key(&raw_key, &prefix, exclude.as_ref()) {
                KeyFilter::Keep(path) => path,
                KeyFilter::Skip => continue,
                // We can't pre-scan in a stream, so skip+count (was: refuse
                // the whole clone).
                KeyFilter::Invalid => {
                    skipped_invalid += 1;
                    if skipped_invalid <= 10 {
                        warn!(key = %raw_key, "skipping S3 key that object_store cannot address (empty, `.` or `..` path segment, or a control character)");
                    }
                    continue;
                }
            };
            let size = obj.size().unwrap_or(0).max(0) as u64;
            page_keys.push((raw_key, path, size, obj.last_modified().copied()));
        }
        // --skip-existing: one destination lookup per list page (≤1000 keys), so
        // the check streams with the listing — no index of the whole destination.
        // A page with no key left sends no request.
        let existing: Vec<bool> = if cfg.skip_existing {
            let dest_paths: Vec<String> = page_keys
                .iter()
                .map(|(key, _, _, _)| {
                    destination_path(&cfg.dest_bucket.path, &relative_key_path(key, &prefix))
                })
                .collect();
            let dest_sizes = bucket_http
                .paths_info(&cfg.dest_bucket, &dest_paths)
                .await
                .context("destination paths-info (--skip-existing)")?;
            dest_paths
                .iter()
                .zip(&page_keys)
                .map(|(path, (_, _, size, _))| is_existing(&dest_sizes, path, *size))
                .collect()
        } else {
            vec![false; page_keys.len()]
        };
        // Pass 2: queue what is left.
        for ((raw_key, path, size, modified), exists) in page_keys.into_iter().zip(existing) {
            // Before the --limit-gib accounting: a skipped file is neither kept
            // nor queued, so it must not eat the byte budget.
            if exists {
                skipped_existing += 1;
                skipped_existing_bytes += size;
                pages.keep(&raw_key, modified);
                last_planned = Some(raw_key);
                continue;
            }
            if cfg.limit_bytes > 0 && acc_bytes >= cfg.limit_bytes {
                limit_hit = true;
                break 'outer;
            }
            acc_bytes = acc_bytes.saturating_add(size);
            kept += 1;
            last_planned = Some(raw_key.clone());
            pages.keep(&raw_key, modified);
            metrics.kept_total.store(kept, Ordering::Relaxed);
            if size <= part16 {
                kept_le16 += 1;
            }

            if cfg.dry_run {
                d_count += 1;
                d_total = d_total.saturating_add(size);
                d_min = d_min.min(size);
                d_max = d_max.max(size);
                let b = (64 - size.max(1).leading_zeros()) as usize;
                hist[b.min(63)] += 1;
            } else {
                let obj = S3Object {
                    key: raw_key,
                    path,
                    size,
                };
                // Hand off to the uploader. send().await blocks (back-pressure) only
                // if the channel is full — i.e. uploads are behind — bounding memory.
                // An Err means the consumer died (a hard upload/commit error); stop
                // listing and let the error surface when we await the consumer below.
                if tx
                    .as_ref()
                    .expect("tx set for real copy")
                    .send(obj)
                    .await
                    .is_err()
                {
                    break 'outer;
                }
            }
        }
        pages.end_page();
        // Progress about every 100k listed keys (at most one line per page).
        if listed / 100_000 > listed_before_page / 100_000 {
            info!(listed, kept, skipped_invalid, skipped_existing, "listing…");
            println!(
                "LISTING {}",
                serde_json::json!({
                    "listed": listed, "kept": kept,
                    "bytes": acc_bytes, "le16": kept_le16,
                    "skipped_existing": skipped_existing,
                    "skipped_existing_bytes": skipped_existing_bytes,
                })
            );
        }
        if range_end {
            break;
        }
        // Advance to the next page, or stop when S3 says there are no more.
        match page.next_continuation_token() {
            Some(_) if list_deadline.is_some_and(|d| Instant::now() >= d) => {
                partial = true;
                break 'outer;
            }
            Some(t) => continuation = Some(t.to_string()),
            None => break 'outer,
        }
    }
    println!(
        "LISTING {}",
        serde_json::json!({
            "listed": listed, "kept": kept,
            "bytes": acc_bytes, "le16": kept_le16, "done": !partial,
            "skipped_existing": skipped_existing,
            "skipped_existing_bytes": skipped_existing_bytes,
        })
    );
    if partial {
        warn!(
            listed,
            kept,
            "dry run: --dry-run-max-secs reached, listing stopped; sizing from the listed part"
        );
    } else {
        info!(
            listed,
            kept, skipped_invalid, skipped_existing, limit_hit, "listing complete"
        );
    }

    if cfg.dry_run {
        let pct_le_16mib = if d_count == 0 {
            0.0
        } else {
            (kept_le16 as f64 * 1000.0 / d_count as f64).round() / 10.0
        };
        // Approximate median from the bit-length histogram (order-of-magnitude).
        let mut cum = 0u64;
        let mut median = 0u64;
        for (b, c) in hist.iter().enumerate() {
            cum += c;
            if d_count > 0 && cum * 2 >= d_count {
                median = if b == 0 { 0 } else { 1u64 << (b - 1) };
                break;
            }
        }
        let stats = serde_json::json!({
            "count": d_count,
            "total_bytes": d_total,
            "min": if d_count > 0 { d_min } else { 0 },
            "median": median,
            "max": d_max,
            "pct_le_16mib": pct_le_16mib,
            "region": region,
            "skipped_invalid": skipped_invalid,
            "skipped_existing": skipped_existing,
            // The listing was cut short: the figures count the listed part only.
            "partial": partial,
        });
        println!("DRYRUN_STATS {stats}");
        // The plan a client launches for this source (`reco.rs`): one sizing
        // for the Space and the CLI, shipped with the image it sizes.
        println!(
            "DRYRUN_PLAN {}",
            crate::reco::dry_run_plan_line(d_total, d_count, partial)
        );
        // Access smoke test for the HF side: can this token mint a CAS write
        // token for the destination bucket? Non-fatal (CLI dry-run without a
        // bucket still exits 0).
        match bucket_http.get_cas_write_token(&cfg.dest_bucket).await {
            Ok(_) => {
                info!("dry run: destination bucket write-token OK");
                println!("DRYRUN_BUCKET ok");
            }
            Err(e) => {
                warn!("dry run: destination bucket write-token FAILED (bucket not created yet, or no write access?): {e:#}");
                println!("DRYRUN_BUCKET error");
            }
        }
        return Ok(());
    }

    // Listing done: close the channel so the consumer drains its last partial
    // chunk and finishes, then surface any upload/commit error it hit.
    drop(tx);
    if let Some(h) = consumer {
        h.await.context("upload consumer task panicked")??;
    }
    if let Some(h) = stats_handle {
        h.abort();
    }
    if let Some(h) = brake_handle {
        h.abort();
    }

    let files = metrics.files_done.load(Ordering::Relaxed);
    let committed = metrics.committed_files.load(Ordering::Relaxed);
    let bytes = metrics.s3_bytes.load(Ordering::Relaxed);
    let hf_bytes = metrics.hf_bytes.load(Ordering::Relaxed);
    let s3_part_retries = metrics.s3_part_retries.load(Ordering::Relaxed);
    let file_retries = metrics.file_retries.load(Ordering::Relaxed);
    let elapsed = started.elapsed().as_secs_f64();
    let throughput_mibps = (bytes as f64 / (1024.0 * 1024.0)) / elapsed.max(0.001);
    // Two counters kept by different code that must agree: `files_done`
    // advances once per op queued for commit, `committed_files` by what
    // batch() confirmed landed. A gap is a chunk that returned Ok without
    // covering every op — the shape of the 2026-09-18 loss — and it has to
    // fail the job: the planner keys off the job stage alone and never reads
    // the DONE line, so anything short of a non-zero exit still ends in
    // `PLAN_RESULT failed:0`. 404-skipped sources push no op and count in
    // neither, so they cannot trip this.
    if committed != files {
        bail!(
            "destination confirmed {committed} of {files} uploaded files; \
             refusing to report this range complete"
        );
    }
    info!(
        files,
        kept,
        skipped_existing,
        elapsed_s = elapsed,
        bytes,
        hf_bytes,
        s3_part_retries,
        file_retries,
        throughput_mibps,
        "done"
    );
    println!(
        "DONE {}",
        serde_json::json!({
            "files": files,
            "committed": committed,
            "bytes": bytes,
            "elapsed_s": elapsed,
            "throughput_mibps": throughput_mibps,
            "hf_bytes": hf_bytes,
            "s3_part_retries": s3_part_retries,
            "file_retries": file_retries,
            "skipped_existing": skipped_existing,
            "skipped_existing_bytes": skipped_existing_bytes,
        })
    );

    if !cfg.verify {
        return Ok(());
    }
    let range = copied_window(
        cfg.start_after.clone(),
        cfg.stop_at.clone(),
        limit_hit.then_some(last_planned).flatten(),
        (kept, acc_bytes),
        (skipped_existing, skipped_existing_bytes),
        pages,
    );
    let source = Source {
        url: cfg.source_s3_url.clone(),
        bucket: bucket_name.clone(),
        prefix: prefix.clone(),
        exclude_globs: cfg.exclude_globs.clone(),
    };
    let report =
        verify::verify_destination(&bucket_http, &cfg.dest_bucket, &client, &source, &[range])
            .await?;
    if !report.ok {
        bail!("{}", report.failure());
    }
    Ok(())
}

/// The window a single-process copy checks, and what it must find there: the
/// keys it copied plus the keys --skip-existing found already present, as
/// (files, bytes), and the listing pages they came in. When --limit-gib cut
/// the listing, the window ends at the last of those keys.
fn copied_window(
    start_after: Option<String>,
    stop_at: Option<String>,
    limit_cut: Option<String>,
    copied: (u64, u64),
    existing: (u64, u64),
    pages: ListedPages,
) -> PlannedRange {
    PlannedRange {
        start_after,
        stop_at: limit_cut.or(stop_at),
        files: copied.0 + existing.0,
        bytes: copied.1 + existing.1,
        pages,
    }
}

/// Configuration for the planner (`--plan`): list the source ONCE, cut the
/// sorted keyspace into byte/key-balanced contiguous ranges, spawn a copier job
/// per range (pipelined — as each range closes), then monitor and re-spawn any
/// that fail. All orchestration lives here; the web Space only observes.
pub struct PlanConfig {
    pub source_s3_url: String,
    /// Raw destination string ("org/name" or "hf://buckets/org/name[/path]"),
    /// forwarded verbatim to each copier's argv.
    pub dest: String,
    pub hub_endpoint: String,
    /// Token used to spawn copiers AND injected as each copier's HF_TOKEN secret.
    /// In the Space flow this is the user's OAuth token (carries `jobs` scope).
    pub hf_token: String,
    pub aws_region: Option<String>,
    pub exclude_globs: Vec<String>,
    /// Forwarded to every copier as `--skip-existing`. The planner itself does
    /// not filter: ranges are still cut over the full source keyspace, and a
    /// range that is already fully copied costs one short no-op copier.
    pub skip_existing: bool,
    /// Check the destination once every copier is done (see `verify.rs`).
    pub verify: bool,
    /// Stop planning after this many source bytes (0 = unlimited). Testing knob.
    pub limit_bytes: u64,
    /// Cut a new range once it reaches this many bytes (0 = no byte limit)...
    pub range_bytes: u64,
    /// ...or this many keys (0 = no key limit), whichever comes first. Both 0 =
    /// one range = one copier (degenerate, == unsharded).
    pub range_keys: u64,
    pub copier_image: String,
    pub copier_flavor: String,
    /// Namespace to POST jobs under. None/empty → resolve via whoami.
    pub jobs_namespace: Option<String>,
    /// Cap on concurrently-active (spawned, non-terminal) copiers.
    pub max_inflight: usize,
    /// Minimum delay between consecutive copier launches (spreads image pulls).
    pub launch_stagger: Duration,
    /// Value of the `hf-s3ream-run` label stamped on every copier (tab re-attach).
    pub run_label: String,
    /// Follow the copiers' logs and print their live sums in PLAN_PROGRESS
    /// (`fleet.rs`). The planner's brakes read those logs too.
    pub live_progress: bool,
    /// Forwarded to every copier (`brake.rs`).
    pub brake_mode: crate::brake::Mode,
    pub commit_chunk: usize,
    /// Forwarded to each copier as --commit-gib (byte-based commit trigger).
    pub commit_gib: u64,
    pub s3_part_concurrency: usize,
    pub s3_part_size_mib: usize,
    /// Forwarded to each copier as --xor-byte (0 = off). Benchmark knob: a
    /// non-zero value scrambles content so the whole fleet does REAL uploads
    /// (defeats CAS dedup against prior runs) — used to measure the true
    /// destination ingest ceiling, not dedup fast-forward.
    pub xor_byte: u8,
    /// Secrets (AWS_*, HF_TOKEN) read from the planner's own env, re-injected
    /// into every copier via the encrypted `secrets` channel.
    pub copier_secrets: BTreeMap<String, String>,
    /// Non-secret env (e.g. RUST_LOG) forwarded to every copier.
    pub copier_env: BTreeMap<String, String>,
}

/// One planned range and the copier job that owns it.
struct Copier {
    idx: u64,
    /// Range lower bound (exclusive); None for the first range.
    start_after: Option<String>,
    /// Range upper bound (inclusive) = the last key that fell into this range.
    stop_at: String,
    files: u64,
    bytes: u64,
    /// The listing pages that kept keys in this range (`verify.rs`).
    pages: ListedPages,
    /// --parallel-files chosen for this range from its own small-file share.
    pf: usize,
    /// Small-file-majority range → run the copier with xet high-performance
    /// mode (HF_XET_HP=1: file-ingestion 8→100, ac upload 64→124, initial
    /// 2→16). Unblocks the default ingestion cap of 8 that otherwise throttles
    /// our high --parallel-files. Left off for big-file ranges: they gain
    /// nothing (few files in flight) and the extra upload concurrency would
    /// only add finalize/commit pressure at fleet scale.
    high_perf: bool,
    /// Average file size ≤ [`COMMIT_HEAVY_AVG_FILE_BYTES`] — this copier can
    /// sustain hundreds of file registrations/s and counts against the
    /// per-destination commit budget ([`MAX_INFLIGHT_SMALL_FILE_COPIERS`]).
    /// Distinct from `high_perf` (file-count majority), which misfires on
    /// few-file mixed ranges.
    commit_heavy: bool,
    /// Ranged-GET concurrency for this range's copier. Big-file ranges get a
    /// high value so the decoupled reader can feed the cleaner near its ~500
    /// MiB/s ceiling (single-file read was starved at ~230 before); small-file
    /// ranges keep the configured default — their files are single-GET, so
    /// part concurrency doesn't apply.
    s3_part_concurrency: usize,
    job_id: Option<String>,
    attempts: u32,
    /// Last observed job stage ("" before the first spawn/poll).
    stage: String,
}

const MAX_COPIER_ATTEMPTS: u32 = 3;

/// The destination accepts ~1000 file registrations/s PER DESTINATION REPO —
/// a server-side rate limit (measured; requests beyond it are throttled/429).
/// One small-file copier commits ~500-600 files/s, so two saturate the
/// budget; beyond that, extra copiers add zero throughput and only buy
/// throttling. Big-file ranges commit few files and don't count against
/// this cap.
const MAX_INFLIGHT_SMALL_FILE_COPIERS: usize = 2;

/// A range whose average file size is at or below this is "commit-heavy":
/// its copier can sustain hundreds of registrations/s (~1 GiB/s ÷ 600 f/s
/// ≈ 2 MiB) and must count against the commit budget. Above it, the copier
/// spends its life moving bytes and its commit rate is noise.
const COMMIT_HEAVY_AVG_FILE_BYTES: u64 = 4 * 1024 * 1024;

/// Stages that mean a copier didn't finish its range and should be re-spawned
/// (if attempts remain): ERROR only — a crash, or the copier's timeout (HF
/// Jobs ends a timed-out Job ERROR, "Job timeout"). CANCELED is a person's
/// decision: HF Jobs gives that stage only to a Job someone canceled (no
/// copier of any load test ever ended CANCELED on its own), so a re-spawn
/// would undo the cancel. A canceled range is counted and reported instead
/// ([`Planner::monitor`]). DELETED is left out too (the job record is gone).
fn is_retryable_failure(stage: &str) -> bool {
    stage == "ERROR"
}

/// Log a copier that has just failed or been canceled (`prev` → `now`).
fn warn_on_copier_end(job: &str, range: u64, prev: &str, now: &JobStatus) {
    if now.stage == prev {
        return;
    }
    if is_retryable_failure(&now.stage) {
        warn!(job, range, stage = %now.stage, msg = ?now.message, "copier failed (will retry if attempts remain)");
    } else if now.stage == "CANCELED" {
        warn!(
            job,
            range, "copier canceled: its range is not copied and will not be retried"
        );
    }
}

/// Streaming range accumulator + copier fleet. Fields prefixed `cur_` describe
/// the range currently being filled by the listing loop in [`plan`].
struct Planner {
    cfg: PlanConfig,
    jobs: JobsClient,
    namespace: String,
    region: String,
    /// S3 or Google Cloud Storage: a gs:// copier finds its own endpoint and
    /// region, so it gets no `--aws-region`.
    provider: Provider,
    /// This planner's own Job, handed to every copier so it stops once the
    /// planner has ended (`stop.rs`). None outside HF Jobs.
    link: Option<PlannerLink>,
    copiers: Vec<Copier>,
    range_idx: u64,
    cur_start_after: Option<String>,
    cur_files: u64,
    cur_bytes: u64,
    cur_le16: u64,
    cur_pages: ListedPages,
    /// The live view printed as `PLAN_PROGRESS` (`fleet.rs`).
    fleet: Fleet,
    /// Prints `PLAN_PROGRESS` every few seconds; aborted before the last line.
    reporter: Option<tokio::task::JoinHandle<()>>,
    /// When [`Planner::refresh`] last read the copiers' stages.
    refreshed_at: Option<std::time::Instant>,
}

/// How often the planner reads the copiers' stages while it launches them.
const STAGE_POLL: Duration = Duration::from_secs(5);

/// Where a fleet of copiers stands now, from their Job stages.
fn fleet_progress(copiers: &[Copier]) -> Stages {
    let mut p = Stages {
        ranges: copiers.len(),
        ..Stages::default()
    };
    for c in copiers {
        p.files_planned += c.files;
        p.bytes_planned += c.bytes;
        match c.stage.as_str() {
            "COMPLETED" => {
                p.done += 1;
                p.files_done += c.files;
                p.bytes_done += c.bytes;
            }
            "ERROR" => p.error += 1,
            "CANCELED" | "DELETED" => p.canceled += 1,
            "RUNNING" if c.job_id.is_some() => {
                p.active += 1;
                p.running += 1;
            }
            _ if c.job_id.is_some() => {
                p.active += 1;
                p.scheduling += 1;
            }
            _ => {}
        }
    }
    p
}

/// The size of range `idx`, as a share of `range_bytes` / `range_keys`: from
/// ½ to 1½, fixed by the index (a re-run cuts the same ranges), 1 on
/// average. Copiers launched together on ranges of one size end together,
/// and their next copiers wait for a machine together: the fleet throughput
/// fell by up to half at each such wave on a real run. Mixed sizes spread
/// the ends.
fn range_share(idx: u64) -> f64 {
    let u = (crate::brake::splitmix64(idx) >> 11) as f64 / (1u64 << 53) as f64;
    0.5 + u
}

impl Planner {
    /// Fold one listed object into the current range; cut+spawn if it's now full.
    async fn add(&mut self, key: &str, size: u64, modified: Option<DateTime>) -> Result<()> {
        self.cur_files += 1;
        self.cur_bytes = self.cur_bytes.saturating_add(size);
        self.cur_pages.keep(key, modified);
        if size <= 16 * 1024 * 1024 {
            self.cur_le16 += 1;
        }
        let share = range_share(self.range_idx);
        let by_bytes = self.cfg.range_bytes > 0
            && self.cur_bytes as f64 >= self.cfg.range_bytes as f64 * share;
        let by_keys =
            self.cfg.range_keys > 0 && self.cur_files as f64 >= self.cfg.range_keys as f64 * share;
        if by_bytes || by_keys {
            self.cut(key.to_string()).await?;
        }
        Ok(())
    }

    /// Close the current range at `stop_at`, spawn its copier, advance to the next.
    async fn cut(&mut self, stop_at: String) -> Result<()> {
        // Small-file majority → higher --parallel-files (per-file-overhead-bound);
        // big-file majority → lower (multipart RAM). Matches run()'s guidance.
        let small_files = self.cur_le16 * 2 >= self.cur_files.max(1);
        let pf = if small_files { 128 } else { 32 };
        // Commit-budget classifier — average file size, NOT the file-count
        // majority above. A copier only pressures the destination's ~1k
        // files/s registration ceiling if it sustains hundreds of commits/s,
        // which requires genuinely tiny files (~1 GiB/s ÷ 600 f/s ≈ 2 MiB).
        // The count-majority heuristic misfires on few-file ranges: 2 files =
        // one 157 GiB jsonl + one tiny sidecar counted as "small-file
        // majority" and froze the whole listing behind the 2-copier budget
        // (2026-07-17 run) while committing 2 files total.
        let commit_heavy = self.cur_bytes / self.cur_files.max(1) <= COMMIT_HEAVY_AVG_FILE_BYTES;
        // Big-file ranges: crank ranged-GET concurrency so the decoupled reader
        // keeps the cleaner fed near its ~500 MiB/s ceiling. Small-file ranges
        // read each file with a single GET, so part concurrency is irrelevant —
        // leave the configured default (never downgrade an explicit override).
        let s3_part_concurrency = if small_files {
            self.cfg.s3_part_concurrency
        } else {
            self.cfg
                .s3_part_concurrency
                .max(BIG_FILE_S3_PART_CONCURRENCY)
        };
        let mut c = Copier {
            idx: self.range_idx,
            start_after: self.cur_start_after.clone(),
            stop_at: stop_at.clone(),
            files: self.cur_files,
            bytes: self.cur_bytes,
            // The page goes on in the next range, as a page of its own.
            pages: std::mem::take(&mut self.cur_pages),
            pf,
            high_perf: small_files,
            commit_heavy,
            s3_part_concurrency,
            job_id: None,
            attempts: 0,
            stage: String::new(),
        };
        println!(
            "RANGE {}",
            serde_json::json!({
                "idx": c.idx, "start_after": c.start_after, "stop_at": c.stop_at,
                "files": c.files, "bytes": c.bytes, "pf": c.pf, "hp": c.high_perf,
                "ch": c.commit_heavy, "s3pc": c.s3_part_concurrency,
            })
        );
        // Back-pressure: never exceed max_inflight active copiers, and never
        // run more commit-heavy copiers than the commit budget supports.
        self.wait_for_slot(commit_heavy).await;
        c.attempts += 1;
        let (job_id, stage) = self.spawn(&c).await?;
        println!(
            "COPIER {}",
            serde_json::json!({
                "idx": c.idx, "job_id": job_id, "start_after": c.start_after,
                "stop_at": c.stop_at, "attempt": c.attempts,
            })
        );
        self.fleet.follow(c.idx, &job_id);
        c.job_id = Some(job_id);
        c.stage = stage;
        self.copiers.push(c);
        self.fleet.set_stages(fleet_progress(&self.copiers));
        self.refresh_if_due().await;
        // Spread image pulls: pause before the next launch.
        if !self.cfg.launch_stagger.is_zero() {
            tokio::time::sleep(self.cfg.launch_stagger).await;
        }
        self.range_idx += 1;
        self.cur_start_after = Some(stop_at);
        self.cur_files = 0;
        self.cur_bytes = 0;
        self.cur_le16 = 0;
        Ok(())
    }

    /// POST one copier job. Returns (job_id, initial stage). Does not mutate `c`.
    async fn spawn(&self, c: &Copier) -> Result<(String, String)> {
        let region = (self.provider == Provider::S3).then_some(self.region.as_str());
        let spec = build_copier_spec(&self.cfg, region, self.link.as_ref(), c);
        let info = self
            .jobs
            .run_job(&self.namespace, &spec)
            .await
            .with_context(|| format!("spawn copier for range {}", c.idx))?;
        let stage = info
            .status
            .map(|s| s.stage)
            .unwrap_or_else(|| "RUNNING".to_string());
        Ok((info.id, stage))
    }

    /// How many copiers may be active now: --max-inflight, or less while the
    /// fleet size from throughput and CAS latency is smaller (`growth.rs`).
    fn cap(&self) -> usize {
        let max = self.cfg.max_inflight.max(1);
        self.fleet.target().map_or(max, |t| t.clamp(1, max))
    }

    /// Number of spawned copiers not yet in a terminal stage.
    fn active(&self) -> usize {
        self.copiers
            .iter()
            .filter(|c| c.job_id.is_some() && !JobInfo::is_terminal(&c.stage))
            .count()
    }

    /// Active commit-heavy copiers — the ones that consume the per-destination
    /// commit budget.
    fn active_commit_heavy(&self) -> usize {
        self.copiers
            .iter()
            .filter(|c| c.commit_heavy && c.job_id.is_some() && !JobInfo::is_terminal(&c.stage))
            .count()
    }

    /// Poll the current stage of every spawned, non-terminal copier. Uses ONE
    /// `list_jobs` call (active copiers are always among the most-recent jobs, so
    /// they show up there) and only falls back to a per-copier `job_status` for a
    /// copier missing from that window — keeping status polling O(1) in requests
    /// per cycle regardless of copier count, which matters for the Hub API rate
    /// limit at high copier counts.
    async fn refresh(&mut self) {
        let map: HashMap<String, JobStatus> = match self.jobs.list_jobs(&self.namespace).await {
            Ok(jobs) => jobs
                .into_iter()
                .filter_map(|j| j.status.map(|s| (j.id, s)))
                .collect(),
            Err(e) => {
                warn!("list_jobs failed; falling back to per-copier polls: {e:#}");
                HashMap::new()
            }
        };
        let mut missing: Vec<usize> = Vec::new();
        for (i, c) in self.copiers.iter_mut().enumerate() {
            if c.job_id.is_none() || JobInfo::is_terminal(&c.stage) {
                continue;
            }
            let id = c.job_id.as_ref().unwrap();
            match map.get(id) {
                Some(st) => {
                    warn_on_copier_end(id, c.idx, &c.stage, st);
                    c.stage = st.stage.clone();
                }
                None => missing.push(i),
            }
        }
        for i in missing {
            let id = self.copiers[i]
                .job_id
                .clone()
                .expect("missing copier has job_id");
            match self.jobs.job_status(&self.namespace, &id).await {
                Ok(Some(st)) => {
                    warn_on_copier_end(&id, self.copiers[i].idx, &self.copiers[i].stage, &st);
                    self.copiers[i].stage = st.stage;
                }
                Ok(None) => {}
                Err(e) => warn!(job = %id, "status poll failed: {e:#}"),
            }
        }
        self.fleet.set_stages(fleet_progress(&self.copiers));
        self.refreshed_at = Some(std::time::Instant::now());
    }

    /// [`Planner::refresh`], at most every [`STAGE_POLL`]. While copiers are
    /// being launched (below the cap) nothing else reads their stages, and a
    /// copier can stay SCHEDULING for a minute or more: without this, the
    /// running / scheduling counts would stay at the launch-time stage.
    async fn refresh_if_due(&mut self) {
        if self.refreshed_at.is_some_and(|t| t.elapsed() < STAGE_POLL) {
            return;
        }
        self.refresh().await;
    }

    /// The last `PLAN_PROGRESS`, then no more: printed before the planner's
    /// final line (PLAN_RESULT or PLAN_STOPPED).
    fn last_progress(&mut self) {
        if let Some(r) = self.reporter.take() {
            r.abort();
        }
        self.fleet.set_stages(fleet_progress(&self.copiers));
        self.fleet.report(true);
    }

    /// Block until fewer copiers are active than the cap ([`Planner::cap`])
    /// — and, for a commit-heavy range, until the fleet is under the commit
    /// budget ([`MAX_INFLIGHT_SMALL_FILE_COPIERS`]). (Errors are the copiers'
    /// own business, `brake.rs`; the fleet size follows the power,
    /// `growth.rs`.) Only frees slots as jobs go terminal (COMPLETED or
    /// ERROR); ERROR'd ones are re-spawned later in [`Planner::monitor`], not
    /// here (that would consume the slot we're waiting for, stalling the
    /// listing).
    async fn wait_for_slot(&mut self, commit_heavy: bool) {
        let blocked = |s: &Self| {
            s.active() >= s.cap()
                || (commit_heavy && s.active_commit_heavy() >= MAX_INFLIGHT_SMALL_FILE_COPIERS)
        };
        let mut logged = false;
        while blocked(self) {
            if !logged {
                info!(
                    active = self.active(),
                    active_commit_heavy = self.active_commit_heavy(),
                    cap = self.cap(),
                    commit_heavy,
                    next_range = self.range_idx,
                    "back-pressure: no copier launch for now (cap reached), pausing listing"
                );
                logged = true;
            }
            self.refresh().await;
            if !blocked(self) {
                break;
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    /// Cancel every copier not yet seen terminal, all requests at once: after
    /// a stop signal the container has ~2 s left. Returns how many cancels HF
    /// Jobs accepted; a copier missed here stops on its own (`stop.rs`).
    async fn cancel_active(&self) -> usize {
        let ids: Vec<&str> = self
            .copiers
            .iter()
            .filter(|c| !JobInfo::is_terminal(&c.stage))
            .filter_map(|c| c.job_id.as_deref())
            .collect();
        let results = futures::future::join_all(
            ids.iter()
                .map(|id| self.jobs.cancel_job(&self.namespace, id)),
        )
        .await;
        let mut canceled = 0;
        for (id, r) in ids.iter().zip(results) {
            match r {
                Ok(()) => canceled += 1,
                Err(e) => warn!(job = %id, "cancel failed: {e:#}"),
            }
        }
        canceled
    }

    /// A stop signal reached the planner (its Job was canceled or timed out,
    /// or Ctrl-C): nothing more is listed or spawned, every running copier is
    /// canceled, and the planner exits non-zero.
    async fn stop(&mut self, signal: &str) -> Result<()> {
        warn!(
            signal,
            running = self.active(),
            "stop requested: canceling every running copier"
        );
        let canceled = self.cancel_active().await;
        self.last_progress();
        println!(
            "PLAN_STOPPED {}",
            serde_json::json!({
                "signal": signal, "ranges": self.copiers.len(), "canceled": canceled,
            })
        );
        bail!("stopped by {signal}: {canceled} running copier(s) canceled")
    }

    /// Re-spawn every failed copier (ERROR) that still has attempts left
    /// (idempotent — xet CAS dedups anything an earlier attempt committed).
    async fn respawn_failed(&mut self) -> Result<()> {
        let to_respawn: Vec<usize> = self
            .copiers
            .iter()
            .enumerate()
            .filter(|(_, c)| is_retryable_failure(&c.stage) && c.attempts < MAX_COPIER_ATTEMPTS)
            .map(|(i, _)| i)
            .collect();
        for i in to_respawn {
            let prev = self.copiers[i].stage.clone();
            self.copiers[i].attempts += 1;
            let attempt = self.copiers[i].attempts;
            let (job_id, stage) = self.spawn(&self.copiers[i]).await?;
            println!(
                "COPIER {}",
                serde_json::json!({
                    "idx": self.copiers[i].idx, "job_id": job_id,
                    "start_after": self.copiers[i].start_after,
                    "stop_at": self.copiers[i].stop_at, "attempt": attempt, "prev": prev,
                })
            );
            self.fleet.follow(self.copiers[i].idx, &job_id);
            self.copiers[i].job_id = Some(job_id);
            self.copiers[i].stage = stage;
        }
        self.fleet.set_stages(fleet_progress(&self.copiers));
        Ok(())
    }

    /// After the plan is complete: poll + re-spawn failures until every copier is
    /// terminal (COMPLETED / CANCELED / DELETED, or ERROR with attempts exhausted).
    /// Then, over a fleet with no failed range, check the destination.
    async fn monitor(&mut self, s3: &aws_sdk_s3::Client, source: &Source) -> Result<()> {
        loop {
            self.refresh().await;
            self.respawn_failed().await?;
            // "pending" = still running, or ERROR'd but re-spawnable next cycle.
            let pending = self
                .copiers
                .iter()
                .filter(|c| {
                    !JobInfo::is_terminal(&c.stage)
                        || (is_retryable_failure(&c.stage) && c.attempts < MAX_COPIER_ATTEMPTS)
                })
                .count();
            if pending == 0 {
                break;
            }
            info!(active = self.active(), pending, "monitoring copiers");
            tokio::time::sleep(Duration::from_secs(15)).await;
        }
        let completed = self
            .copiers
            .iter()
            .filter(|c| c.stage == "COMPLETED")
            .count();
        // Retryable failures that exhausted their attempts = real, unrecovered
        // range losses.
        let failed = self
            .copiers
            .iter()
            .filter(|c| is_retryable_failure(&c.stage) && c.attempts >= MAX_COPIER_ATTEMPTS)
            .count();
        // Ranges whose copier someone canceled: not copied, on purpose.
        let canceled = self
            .copiers
            .iter()
            .filter(|c| c.stage == "CANCELED")
            .count();
        let retried: u32 = self
            .copiers
            .iter()
            .map(|c| c.attempts.saturating_sub(1))
            .sum();
        // A failed or canceled range is already red and known to be absent:
        // no check.
        let verdict = if failed == 0 && canceled == 0 && self.cfg.verify {
            let ranges: Vec<PlannedRange> = self
                .copiers
                .iter()
                .map(|c| PlannedRange {
                    start_after: c.start_after.clone(),
                    stop_at: Some(c.stop_at.clone()),
                    files: c.files,
                    bytes: c.bytes,
                    pages: c.pages.clone(),
                })
                .collect();
            let bucket =
                BucketClient::new(self.cfg.hub_endpoint.clone(), self.cfg.hf_token.clone());
            let dest = crate::parse_dest(&self.cfg.dest)?;
            Some(verify::verify_destination(&bucket, &dest, s3, source, &ranges).await)
        } else {
            None
        };
        // Printed after VERIFY: the Space ends the run on this line.
        let verified = verdict.as_ref().map(|v| v.as_ref().is_ok_and(|r| r.ok));
        self.last_progress();
        println!(
            "PLAN_RESULT {}",
            serde_json::json!({
                "ranges": self.copiers.len(), "completed": completed,
                "failed": failed, "canceled": canceled, "retried": retried,
                "verified": verified,
            })
        );
        if failed > 0 {
            bail!(
                "{failed}/{} copier(s) failed after {MAX_COPIER_ATTEMPTS} attempts",
                self.copiers.len()
            );
        }
        if canceled > 0 {
            bail!(
                "{canceled}/{} copier(s) canceled: their ranges were not copied",
                self.copiers.len()
            );
        }
        match verdict {
            Some(Ok(report)) if !report.ok => bail!("{}", report.failure()),
            Some(Err(e)) => Err(e.context("destination check")),
            _ => Ok(()),
        }
    }
}

pub async fn plan(cfg: PlanConfig) -> Result<()> {
    let source_url = SourceUrl::parse(&cfg.source_s3_url)?;
    let (bucket_name, prefix) = (source_url.bucket.clone(), source_url.prefix.clone());
    let region = resolve_region(&source_url, cfg.aws_region.as_deref()).await;
    let client = build_list_client(&source_url, &region).await;
    let jobs = JobsClient::new(cfg.hub_endpoint.clone(), cfg.hf_token.clone());
    let namespace = match &cfg.jobs_namespace {
        Some(ns) if !ns.trim().is_empty() => ns.trim().to_string(),
        _ => jobs
            .whoami()
            .await
            .context("resolve jobs namespace via whoami (pass --jobs-namespace to skip)")?,
    };
    let exclude = build_globset(&cfg.exclude_globs)?;
    let link = stop::planner_link(&jobs, &namespace, cfg.max_inflight).await;
    let fleet = Fleet::new(
        &cfg.hub_endpoint,
        &cfg.hf_token,
        &namespace,
        cfg.live_progress,
    )
    .with_growth(cfg.max_inflight);
    info!(source = source_url.provider.name(), bucket = %bucket_name, prefix = %prefix, region = %region, endpoint = source_url.provider.endpoint().as_deref().unwrap_or("AWS"), namespace = %namespace, planner_job = ?link.as_ref().map(|l| &l.job_id), "planning: streaming list → ranges → copiers");

    let source = Source {
        url: cfg.source_s3_url.clone(),
        bucket: bucket_name,
        prefix,
        exclude_globs: cfg.exclude_globs.clone(),
    };
    let mut p = Planner {
        cfg,
        jobs,
        namespace,
        region,
        provider: source_url.provider,
        link,
        copiers: Vec::new(),
        range_idx: 0,
        cur_start_after: None,
        cur_files: 0,
        cur_bytes: 0,
        cur_le16: 0,
        cur_pages: ListedPages::default(),
        fleet,
        reporter: None,
        refreshed_at: None,
    };
    p.reporter = Some(p.fleet.spawn_reporter());

    // Cancelling the planner Job stops the whole copy (`stop.rs`): the signal
    // drops the listing or the monitoring wherever it is, then `stop` cancels
    // the copiers. A planner that fails leaves no copier behind either.
    let signal = tokio::select! {
        r = p.run(&client, &source, exclude.as_ref()) => {
            if r.is_err() {
                p.cancel_active().await;
            }
            return r;
        }
        s = stop::shutdown_signal() => s,
    };
    p.stop(signal).await
}

impl Planner {
    /// List the source once, cutting ranges and spawning their copiers as it
    /// goes, then monitor the fleet to the end.
    async fn run(
        &mut self,
        client: &aws_sdk_s3::Client,
        source: &Source,
        exclude: Option<&globset::GlobSet>,
    ) -> Result<()> {
        let mut listed = 0u64;
        let mut kept = 0u64;
        let mut kept_bytes = 0u64;
        let mut skipped_invalid = 0u64;
        let mut limit_hit = false;
        let mut last_key: Option<String> = None;

        let mut continuation: Option<String> = None;
        'outer: loop {
            let page = list_page_with_retry(
                client,
                &source.bucket,
                &source.prefix,
                continuation.as_deref(),
                None,
            )
            .await?;
            for obj in page.contents() {
                let raw_key = match obj.key() {
                    Some(k) => k.to_string(),
                    None => continue,
                };
                listed += 1;
                match filter_key(&raw_key, &source.prefix, exclude) {
                    KeyFilter::Keep(_) => {}
                    KeyFilter::Skip => continue,
                    KeyFilter::Invalid => {
                        skipped_invalid += 1;
                        continue;
                    }
                }
                if self.cfg.limit_bytes > 0 && kept_bytes >= self.cfg.limit_bytes {
                    limit_hit = true;
                    break 'outer;
                }
                let size = obj.size().unwrap_or(0).max(0) as u64;
                kept += 1;
                kept_bytes = kept_bytes.saturating_add(size);
                last_key = Some(raw_key.clone());
                self.add(&raw_key, size, obj.last_modified().copied())
                    .await?;

                if listed.is_multiple_of(100_000) {
                    println!(
                        "PLANNING {}",
                        serde_json::json!({
                            "listed": listed, "kept": kept, "bytes": kept_bytes, "ranges": self.range_idx,
                        })
                    );
                }
            }
            self.cur_pages.end_page();
            match page.next_continuation_token() {
                Some(t) => continuation = Some(t.to_string()),
                None => break 'outer,
            }
        }

        // Close the final (partial) range.
        if self.cur_files > 0 {
            if let Some(stop) = last_key {
                self.cut(stop).await?;
            }
        }

        let total_bytes: u64 = self.copiers.iter().map(|c| c.bytes).sum();
        let total_files: u64 = self.copiers.iter().map(|c| c.files).sum();
        self.fleet.set_listing_done();
        println!(
            "PLAN_DONE {}",
            serde_json::json!({
                "ranges": self.copiers.len(), "files": total_files, "bytes": total_bytes,
                "skipped_invalid": skipped_invalid, "limit_hit": limit_hit, "region": self.region,
            })
        );
        info!(
            ranges = self.copiers.len(),
            files = total_files,
            bytes = total_bytes,
            skipped_invalid,
            "plan complete; monitoring copiers"
        );

        self.monitor(client, source).await
    }
}

/// Ranged-GET concurrency assigned to big-file ranges. With the decoupled
/// reader (see `upload_one_attempt`), this many parallel 16 MiB GETs feed the
/// xet cleaner near its ~500 MiB/s ceiling; the old default of 8 starved a
/// single big file to ~230. Read-parallelism sweep (2026-07-15) on a 34 GiB
/// shard: 8→~230, 128→~500 MiB/s. Small parts (16 MiB) beat larger ones.
/// On a copier whose memory limit is too small for 32 files × 128 parts, the
/// files share a smaller part pool (`memory.rs`), and one file alone still
/// gets 128. The planner cannot know that limit.
const BIG_FILE_S3_PART_CONCURRENCY: usize = 128;

/// Build the argv + env + secrets + timeout for one copier job.
fn build_copier_spec(
    cfg: &PlanConfig,
    region: Option<&str>,
    planner: Option<&PlannerLink>,
    c: &Copier,
) -> JobSpec {
    let mut command = vec![
        "hf-s3ream".to_string(),
        cfg.source_s3_url.clone(),
        cfg.dest.clone(),
        "--hub-endpoint".to_string(),
        cfg.hub_endpoint.clone(),
        "--stop-at".to_string(),
        c.stop_at.clone(),
        "--parallel-files".to_string(),
        c.pf.to_string(),
        "--s3-part-concurrency".to_string(),
        c.s3_part_concurrency.to_string(),
        "--s3-part-size-mib".to_string(),
        cfg.s3_part_size_mib.to_string(),
        "--commit-chunk".to_string(),
        cfg.commit_chunk.to_string(),
        "--commit-gib".to_string(),
        cfg.commit_gib.to_string(),
    ];
    if let Some(region) = region {
        command.push("--aws-region".to_string());
        command.push(region.to_string());
    }
    if cfg.xor_byte != 0 {
        command.push("--xor-byte".to_string());
        command.push(format!("0x{:02x}", cfg.xor_byte));
    }
    if let Some(sa) = &c.start_after {
        command.push("--start-after".to_string());
        command.push(sa.clone());
    }
    for g in &cfg.exclude_globs {
        command.push("--exclude".to_string());
        command.push(g.clone());
    }
    if cfg.skip_existing {
        command.push("--skip-existing".to_string());
    }
    let mut labels = BTreeMap::new();
    labels.insert("hf-s3ream-run".to_string(), cfg.run_label.clone());
    // High-performance mode is opt-in per range: small-file copiers get it to
    // lift the xet ingestion cap; big-file copiers keep the default config.
    let mut environment = cfg.copier_env.clone();
    if c.high_perf {
        environment.insert("HF_XET_HP".to_string(), "1".to_string());
    }
    // The planner checks the whole destination itself. Sent as an env var, not
    // `--no-verify`, so an older copier image ignores it instead of failing.
    environment.insert("HF_S3REAM_NO_VERIFY".to_string(), "1".to_string());
    // The brake, the same way (an older image ignores it).
    environment.insert(
        "HF_S3REAM_BRAKE".to_string(),
        cfg.brake_mode.name().to_string(),
    );
    // The copier stops once this planner's Job has ended (`stop.rs`).
    if let Some(link) = planner {
        environment.extend(link.env());
    }
    JobSpec {
        command,
        arguments: vec![],
        environment,
        flavor: cfg.copier_flavor.clone(),
        docker_image: cfg.copier_image.clone(),
        secrets: cfg.copier_secrets.clone(),
        timeout_seconds: Some(copier_timeout_s(c.bytes, c.files)),
        labels,
    }
}

/// A generous per-copier timeout. HF Jobs bill the minutes a Job runs and kill only AT the
/// cap, so over-provisioning is free while under-provisioning kills a copy
/// mid-commit. Big-file ranges are bandwidth-bound (~80 MiB/s floor); small-file
/// ranges are per-file-overhead-bound (~300 files/s pessimistic). Take the
/// binding constraint + fixed overhead (image pull + finalize tail).
fn copier_timeout_s(bytes: u64, files: u64) -> u64 {
    let by_bytes = bytes / (80 * 1024 * 1024);
    let by_files = files / 300;
    (600 + by_bytes.max(by_files)).max(900)
}

/// True when the source bucket is read anonymously (`--no-sign-request` /
/// AWS_NO_SIGN_REQUEST=1): skip the credential chain and send unsigned requests.
pub(crate) fn no_sign_request() -> bool {
    matches!(
        std::env::var("AWS_NO_SIGN_REQUEST").as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE") | Ok("yes")
    )
}

/// Build the aws-sdk-s3 client used for listing (shared by run + plan): generous
/// connect timeout + SDK retries so many concurrent listers don't trip on a
/// transient connect failure.
///
/// A gs:// source: the Cloud Storage endpoint, path-style requests (a bucket
/// name may hold dots, which no TLS certificate of a virtual host covers), and
/// the HMAC key, never the AWS credential chain. An s3:// source on another
/// S3-compatible service (AWS_ENDPOINT_URL): path-style requests too.
async fn build_list_client(source: &SourceUrl, region: &str) -> aws_sdk_s3::Client {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_sdk_s3::config::Region::new(region.to_string()));
    let gcs = source.provider == Provider::Gcs;
    if no_sign_request() {
        loader = loader.no_credentials();
    } else if gcs {
        if let Some(key) = src::gcs_hmac() {
            loader = loader.credentials_provider(aws_sdk_s3::config::Credentials::new(
                key.access_id,
                key.secret,
                None,
                None,
                "gcs-hmac",
            ));
        }
    }
    if gcs {
        loader = loader.endpoint_url(src::GCS_XML_ENDPOINT);
    }
    let sdk = loader
        .retry_config(aws_sdk_s3::config::retry::RetryConfig::standard().with_max_attempts(5))
        .timeout_config(
            aws_sdk_s3::config::timeout::TimeoutConfig::builder()
                .connect_timeout(Duration::from_secs(15))
                // A list page is ~1 MB: an attempt still running after 60s is
                // a stalled connection. Fail it so the SDK retries (and our
                // list_page_with_retry above that) instead of hanging the
                // listing loop silently.
                .operation_attempt_timeout(Duration::from_secs(60))
                .build(),
        )
        .load()
        .await;
    // Path style for any endpoint that is not AWS, as object_store does: a
    // service such as MinIO answers no virtual host per bucket.
    let config = aws_sdk_s3::config::Builder::from(&sdk)
        .force_path_style(gcs || src::custom_s3_endpoint().is_some())
        .build();
    aws_sdk_s3::Client::from_conf(config)
}

/// Compile the --exclude globs into a GlobSet (None when empty). Any match
/// excludes the object.
pub(crate) fn build_globset(patterns: &[String]) -> Result<Option<globset::GlobSet>> {
    if patterns.is_empty() {
        return Ok(None);
    }
    let mut builder = globset::GlobSetBuilder::new();
    for pat in patterns {
        builder.add(
            globset::Glob::new(pat).with_context(|| format!("invalid --exclude glob: {pat}"))?,
        );
    }
    Ok(Some(builder.build().context("build globset")?))
}

/// Cap on commit tasks (finalize + /batch POST) running concurrently. A session
/// ready to commit beyond this waits for the oldest commit to land — back-
/// pressuring the pipeline instead of stacking unbounded pending-commit state.
///
/// 2 is safe ONLY because sessions are small (--commit-chunk 1000): the
/// 2026-07-13 48 GiB wall was 2 pending finalizes + 1 filling session, all
/// sharing ONE xet-core upload-permit pool (AC controller cached per
/// context+endpoint since xet-core#871; we share one CasUploaderFactory for
/// the ramp), each finalize registering a 20k-file shard that write-throttled
/// the destination's file registration — the timeout-less shard
/// POST then held its shared permit for minutes and starved the pool. With
/// 1000-file shards each POST is small/fast and permits recycle; a wedged
/// finalize still stalls the pipeline until FINALIZE_TIMEOUT converts it to a
/// copier error (→ planner respawn), with at most ~2 small sessions buffered.
/// Serializing (cap 1) instead would block the driver at every seal (~every
/// 2s at fleet speed) for the full finalize+batch latency — a large
/// throughput hit for no extra safety (the timeout is the guard either way).
const MAX_PENDING_COMMITS: usize = 2;

/// Hard cap on one session's `finalize()` (xet xorb/shard flush), scaled with
/// the session's source bytes. Healthy multi-file sessions finalize in
/// single-digit seconds even under full fleet load (observed ≤3.3s at 64
/// copiers); minutes means the flush is wedged, and xet-core imposes no
/// deadline of its own — the 300s floor converts that into a copier error
/// (→ planner respawn). But a session built from ONE giant file can't be
/// split by --commit-gib, and its finalize legitimately does more work
/// (registration scales with session size): on the 2026-07-17 run every
/// single-file ~200-220 GiB range hit a flat 300s cap mid-finalize while
/// every multi-file range finalized in ~5s. Killing a legitimate slow
/// finalize is the worst outcome — the respawn re-reads the whole range from
/// S3 (~11 min for 200 GiB) just to retry the same finalize — so sessions get
/// ~3s/GiB of extra budget (220 GiB → ~16 min) on top of the tight floor.
const FINALIZE_TIMEOUT_FLOOR: Duration = Duration::from_secs(300);
const FINALIZE_TIMEOUT_PER_GIB: Duration = Duration::from_secs(3);

fn finalize_timeout(session_bytes: u64) -> Duration {
    FINALIZE_TIMEOUT_FLOOR + FINALIZE_TIMEOUT_PER_GIB * (session_bytes >> 30) as u32
}

/// One rotating CAS commit session. A file's commit must ride the session that
/// chunked it (`finalize()` flushes that session's shard), so "commit every N
/// completed files" is implemented as rotate-at-assignment: files are assigned
/// to the CURRENT session as they're pulled from the channel, and after
/// `commit_chunk` assignments the session is sealed and a fresh one becomes
/// current. When the last in-flight file of a sealed session completes, its
/// finalize + batch runs as a background task while uploads continue on later
/// sessions — a straggler file only delays its own session's commit, never the
/// pipeline.
struct SessionSlot {
    uploader: Arc<CasUploader>,
    ops: Arc<Mutex<Vec<BatchOp>>>,
    /// Files handed to this session (driver-task bookkeeping, no atomics needed).
    assigned: usize,
    /// Source bytes (listed sizes) handed to this session — the byte-based
    /// rotation trigger for big-file ranges whose file count never reaches
    /// `commit_chunk`.
    bytes: u64,
    /// Files that finished uploading (success or skip).
    completed: usize,
    /// True once no more files will be assigned; the commit fires when
    /// `completed` catches up to `assigned`.
    sealed: bool,
}

/// Drains listed objects from `rx` and uploads them through the CAS pipeline,
/// keeping `parallel` files in flight CONTINUOUSLY across commit boundaries.
/// Runs concurrently with the listing loop that feeds `rx`, so uploading
/// overlaps listing AND committing: sealed sessions finalize + POST /batch in
/// the background (see [`SessionSlot`]) instead of the old stop-the-world
/// barrier (drain uploads → finalize → POST → new session). Commits landing
/// out of order across sessions is safe: ops are AddFile-only on disjoint keys.
///
/// The watchdog phase is derived from pipeline state: `Uploading` while any
/// file is in flight (commits may be running behind it), `Committing` when
/// only background commits remain (the tail), `Idle` when starved by listing.
/// Per-session finalize/commit timings are logged by each commit task.
#[allow(clippy::too_many_arguments)]
async fn upload_consumer(
    mut rx: mpsc::Receiver<S3Object>,
    store: Arc<dyn ObjectStore>,
    bucket_http: Arc<BucketClient>,
    dest: BucketRef,
    key_prefix: String,
    parallel: usize,
    parts: PartReads,
    xor_byte: u8,
    commit_chunk: usize,
    commit_bytes: u64,
    metrics: Arc<Metrics>,
    limiter: Arc<crate::brake::Limiter>,
) -> Result<()> {
    let chunk = commit_chunk.max(1);
    let parallel = parallel.max(1);

    // Upload tasks are SPAWNED (not just buffered) so they keep making progress
    // while the driver below awaits elsewhere (session init, commit back-pressure).
    let mut inflight: JoinSet<(u64, Result<UploadOutcome>)> = JoinSet::new();
    let mut commits: JoinSet<Result<()>> = JoinSet::new();
    let mut sessions: HashMap<u64, SessionSlot> = HashMap::new();
    let mut cur_id: u64 = 0;
    // Shared CAS plumbing (context, config, token refresher, adaptive-
    // concurrency state) across all rotating sessions; built lazily on the
    // first file so an empty range never fetches a token.
    let mut cas_factory: Option<CasUploaderFactory> = None;
    let mut rx_open = true;
    let mut last_phase = Phase::Idle;

    loop {
        if !rx_open && inflight.is_empty() && commits.is_empty() {
            break;
        }
        // Derive the coarse phase for the stall watchdog (only on change, so
        // phase_age stays meaningful).
        let phase = if !inflight.is_empty() {
            Phase::Uploading
        } else if !commits.is_empty() {
            Phase::Committing
        } else {
            Phase::Idle
        };
        if phase != last_phase {
            metrics.set_phase(phase);
            last_phase = phase;
        }
        tokio::select! {
            // Pull the next object only when an upload slot is free — a full
            // `inflight` leaves the bounded channel to back-pressure the lister.
            obj = rx.recv(), if rx_open && inflight.len() < parallel => {
                match obj {
                    Some(obj) => {
                        // Rotate: seal a full current session (its commit fires
                        // when its last in-flight file completes) and open a
                        // fresh one for this and subsequent files. Full = file
                        // count OR byte threshold, whichever trips first — the
                        // byte trigger keeps commits flowing through big-file
                        // ranges instead of one giant finalize at the very end.
                        if sessions.get(&cur_id).is_some_and(|s| {
                            s.assigned >= chunk || (commit_bytes > 0 && s.bytes >= commit_bytes)
                        }) {
                            seal_session(&mut sessions, cur_id, &mut commits, &bucket_http, &dest, &metrics).await?;
                            cur_id += 1;
                        }
                        if let std::collections::hash_map::Entry::Vacant(e) = sessions.entry(cur_id) {
                            let factory = match &cas_factory {
                                Some(f) => f,
                                None => cas_factory.insert(
                                    CasUploaderFactory::new(
                                        bucket_http.clone(),
                                        dest.clone(),
                                        limiter.clone(),
                                    )
                                    .await
                                        .context("init CAS uploader factory")?,
                                ),
                            };
                            let uploader = Arc::new(
                                factory.new_uploader().await.context("open CAS session")?,
                            );
                            e.insert(SessionSlot {
                                uploader,
                                ops: Arc::new(Mutex::new(Vec::new())),
                                assigned: 0,
                                bytes: 0,
                                completed: 0,
                                sealed: false,
                            });
                        }
                        let slot = sessions.get_mut(&cur_id).expect("current session exists");
                        slot.assigned += 1;
                        slot.bytes = slot.bytes.saturating_add(obj.size);
                        let sid = cur_id;
                        let store = store.clone();
                        let uploader = slot.uploader.clone();
                        let ops = slot.ops.clone();
                        let key_prefix = key_prefix.clone();
                        let dest_prefix = dest.path.clone();
                        let metrics = metrics.clone();
                        let parts = parts.clone();
                        inflight.spawn(async move {
                            let r = upload_one(
                                store, uploader, ops, key_prefix, dest_prefix, obj,
                                parts, xor_byte, metrics,
                            )
                            .await;
                            (sid, r)
                        });
                    }
                    None => {
                        // Listing done: seal the last (partial) session so its
                        // commit fires once its in-flight files drain.
                        rx_open = false;
                        if sessions.contains_key(&cur_id) {
                            seal_session(&mut sessions, cur_id, &mut commits, &bucket_http, &dest, &metrics).await?;
                        }
                    }
                }
            }
            Some(joined) = inflight.join_next(), if !inflight.is_empty() => {
                let (sid, result) = joined.context("upload task panicked")?;
                match result {
                    Ok(UploadOutcome::Uploaded) => {}
                    Ok(UploadOutcome::Skipped { key, reason }) => {
                        warn!(key = %key, reason = %reason, "skipped");
                    }
                    // Hard error → abort the whole copier (dropping the JoinSets
                    // cancels sibling uploads and pending commits; dropping `rx`
                    // stops the lister).
                    Err(e) => return Err(e.context("file failed (non-recoverable); aborting")),
                }
                let ready = {
                    let slot = sessions.get_mut(&sid).expect("session of in-flight file");
                    slot.completed += 1;
                    slot.sealed && slot.completed == slot.assigned
                };
                if ready {
                    spawn_commit(&mut sessions, sid, &mut commits, &bucket_http, &dest, &metrics).await?;
                }
            }
            // Surface background commit failures promptly instead of only at exit.
            Some(res) = commits.join_next(), if !commits.is_empty() => {
                res.context("commit task panicked")??;
            }
        }
    }
    debug_assert!(sessions.is_empty(), "every session committed at exit");
    metrics.set_phase(Phase::Idle);
    info!(
        committed_total = metrics.committed_files.load(Ordering::Relaxed),
        "all commits complete"
    );
    Ok(())
}

/// Mark session `sid` as done receiving files; if all its files already
/// completed, its commit can fire right now (otherwise the last in-flight
/// completion triggers it in the driver loop).
async fn seal_session(
    sessions: &mut HashMap<u64, SessionSlot>,
    sid: u64,
    commits: &mut JoinSet<Result<()>>,
    bucket_http: &Arc<BucketClient>,
    dest: &BucketRef,
    metrics: &Arc<Metrics>,
) -> Result<()> {
    let (ready, assigned) = {
        let slot = sessions.get_mut(&sid).expect("sealing unknown session");
        slot.sealed = true;
        (slot.completed == slot.assigned, slot.assigned as u64)
    };
    // From seal on, this session's metadata is queued at the destination's
    // door: one shard awaiting its CAS ack, `assigned` files awaiting /batch.
    metrics.shards_pending.fetch_add(1, Ordering::Relaxed);
    metrics
        .files_pending_ack
        .fetch_add(assigned, Ordering::Relaxed);
    if ready {
        spawn_commit(sessions, sid, commits, bucket_http, dest, metrics).await?;
    }
    Ok(())
}

/// Move session `sid` out of the map and finalize + /batch it as a background
/// task, waiting first if MAX_PENDING_COMMITS are already in flight (that wait
/// is the pipeline's commit back-pressure; spawned uploads keep running).
/// Finalize and commit move no S3 bytes, so each is timed and logged — a slow
/// one is visible in the logs instead of looking like a dead job.
async fn spawn_commit(
    sessions: &mut HashMap<u64, SessionSlot>,
    sid: u64,
    commits: &mut JoinSet<Result<()>>,
    bucket_http: &Arc<BucketClient>,
    dest: &BucketRef,
    metrics: &Arc<Metrics>,
) -> Result<()> {
    while commits.len() >= MAX_PENDING_COMMITS {
        commits
            .join_next()
            .await
            .expect("commits non-empty")
            .context("commit task panicked")??;
    }
    let slot = sessions.remove(&sid).expect("committing unknown session");
    let bucket_http = bucket_http.clone();
    let dest = dest.clone();
    let metrics = metrics.clone();
    commits.spawn(async move {
        let t = Instant::now();
        // finalize() flushes the session's last xorbs + shard through xet-core,
        // which has NO overall deadline of its own — observed wedging >10 min
        // when a whole fleet finalizes against the CAS at once. Cap it (scaled
        // with session size, see finalize_timeout) so a wedged flush becomes a
        // copier error (→ planner respawn; CAS dedup makes the retry cheap)
        // instead of an indefinite RUNNING hang.
        let cap = finalize_timeout(slot.bytes);
        // Bracket the finalize in the metrics so the UI can show "finalizing
        // Xs of Ys budget" instead of a dead-looking 0 MiB/s. Ended in both
        // outcomes; on the error path the copier exits right after anyway.
        metrics.finalize_started(sid, cap.as_secs());
        let finalized = tokio::time::timeout(cap, slot.uploader.finalize()).await;
        metrics.finalize_ended(sid);
        finalized
            .map_err(|_| {
                anyhow::anyhow!(
                    "CAS session finalize wedged (> {}s for a {} GiB session)",
                    cap.as_secs(),
                    slot.bytes >> 30
                )
            })?
            .context("CAS session finalize")?;
        // Shard acked — it leaves the pending-metadata queue.
        metrics.shards_pending.fetch_sub(1, Ordering::Relaxed);
        let finalize_ms = t.elapsed().as_millis() as u64;
        let ops = slot.ops.lock().await.split_off(0);
        let n = ops.len() as u64;
        let t = Instant::now();
        // batch() returns what the destination CONFIRMED, not what we handed it:
        // a 200 can still report per-path failures (batch() re-sends those and
        // errors if any survive, or if its report does not add up). Meter the
        // confirmed count so PROGRESS/DONE cannot overstate what landed —
        // 2026-09-18, a 500,009-file copy reported every file committed while
        // 3 were missing at the destination.
        let confirmed = bucket_http
            .batch(&dest, &ops)
            .await
            .context("bucket batch commit")?;
        let commit_ms = t.elapsed().as_millis() as u64;
        // Files acked by the bucket — they leave the pending-metadata queue. All
        // `n` leave it: batch() returns Ok only once nothing of this chunk is
        // still in flight, and its error path takes the copier down with it.
        metrics.files_pending_ack.fetch_sub(n, Ordering::Relaxed);
        let total = metrics
            .committed_files
            .fetch_add(confirmed, Ordering::Relaxed)
            + confirmed;
        if confirmed != n {
            // batch() returns Ok only for reports that covered every op it was
            // handed, so this fires only if that contract breaks — and then a
            // WARN would let the copier exit 0 with files it cannot account
            // for. Fail the chunk; the planner re-copies the range.
            bail!(
                "bucket confirmed {confirmed} of {n} ops in session {sid}; \
                 refusing to count the chunk as committed"
            );
        }
        info!(
            session = sid,
            committed = confirmed,
            committed_total = total,
            finalize_ms,
            commit_ms,
            "committed chunk"
        );
        Ok(())
    });
    Ok(())
}

/// Result of trying to upload one file.
pub enum UploadOutcome {
    Uploaded,
    /// Source object was 404 / vanished / phantom — skip without failing the batch.
    Skipped {
        key: String,
        reason: String,
    },
}

/// Transfer attempts per file before giving up (the failure then hard-fails
/// the chunk → the copier → the planner re-spawns the range).
const MAX_FILE_ATTEMPTS: u32 = 4;
/// Attempts per ranged GET (multipart path) before failing the file attempt.
const MAX_PART_ATTEMPTS: u32 = 3;

/// Abort a file-transfer attempt after this many seconds with ZERO bytes moved
/// on BOTH sides (S3 read and CAS ingest). Observed failure mode at fleet
/// scale (64 copiers × ~1 GiB/s): an established xorb-upload connection wedges
/// silently — no error, no deadline inside xet-core — while fresh CAS requests
/// from the same process keep succeeding (a concurrent finalize+commit landed
/// in seconds). Dropping the attempt and re-running it over fresh connections
/// unwedges the file; CAS dedup fast-forwards whatever the dead attempt already
/// pushed. Legitimately slow transfers still trickle bytes and never trip this.
const STALL_ABORT_SECS: u64 = 120;

/// Aborts a spawned task when dropped. Used to tear down the decoupled S3
/// reader task if its file-upload attempt is dropped (e.g. the zero-progress
/// stall-abort), so the reader's in-flight ranged GETs don't outlive the
/// attempt they belong to.
struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Cap on the decoupled reader's channel depth (completed S3 parts queued ahead
/// of the cleaner). Bounds read-ahead memory when part concurrency is high —
/// each queued chunk is one part (part_size). The parallel GETs themselves stay
/// `part_concurrency`-wide via `buffered()`; this only caps the extra queue.
const MAX_READ_AHEAD_CHUNKS: usize = 32;

/// Depth of the decoupled reader's channel for a given part concurrency.
/// Also used by the memory sizing (`memory.rs`): these parts hold slots of
/// the part pool too.
pub(crate) fn read_ahead_depth(part_concurrency: usize) -> usize {
    part_concurrency.clamp(1, MAX_READ_AHEAD_CHUNKS)
}

/// How files larger than one part are read: `concurrency` ranged GETs of
/// `size` bytes at a time, each part holding a slot of the `pool` shared by
/// all files (sized by `memory::fit`).
#[derive(Clone)]
struct PartReads {
    concurrency: usize,
    size: u64,
    pool: PartPool,
}

/// The ordered parts of one object, as read by [`read_parts`].
type PartStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>;

/// Read one object as its `ranges`, in offset order, with up to
/// `parts.concurrency` ranged GETs in flight. `fetch(start, end)` reads one
/// range; `on_part` sees each part as it leaves the GETs, before it is queued.
///
/// A dedicated task drives the GETs and hands finished parts to the consumer
/// (the xet cleaner) over a bounded channel, so reads keep flowing while the
/// consumer is busy with the previous part. Feeding `buffered()` straight into
/// the cleaner loop only advanced the in-flight GETs when the consumer polled
/// the stream — i.e. they stalled inside every add_data() — so read and
/// compute alternated instead of overlapping (single-file read plateaued ~230
/// MiB/s regardless of part count). Same idea hf_transfer uses: fetch on
/// independent tasks. `buffered()` yields in input order, so the consumer sees
/// a contiguous stream even when parts complete out of order.
///
/// Every part takes a slot of `parts.pool` before its GET starts, and gives
/// it back when the consumer asks for the next part (it is done with this one
/// then). Slots are taken one at a time, in part order: the part the consumer
/// needs next always holds one, so files sharing the pool cannot block each
/// other, however small it is. A file takes no new slot while it holds its
/// fair share of the pool (see `PartPool`).
///
/// Dropping the returned guard stops the reader task; dropping the stream
/// frees the queued parts. Together they free every slot of this read.
fn read_parts<F, Fut, P>(
    ranges: Vec<(u64, u64)>,
    fetch: F,
    on_part: P,
    parts: PartReads,
) -> (PartStream, AbortOnDrop)
where
    F: Fn(u64, u64) -> Fut + Send + 'static,
    Fut: Future<Output = Result<Bytes>> + Send + 'static,
    P: Fn(Bytes) -> Bytes + Send + 'static,
{
    // Registered for as long as this read takes slots; the reader task drops
    // it when the last part has left the GETs.
    let share = Arc::new(parts.pool.reader());
    let slotted = futures::stream::iter(ranges)
        .then(move |range| {
            let share = share.clone();
            async move { (range, share.acquire().await) }
        })
        .map(move |((start, end), slot)| {
            let get = fetch(start, end);
            async move { get.await.map(|part| (part, slot)) }
        })
        .buffered(parts.concurrency)
        .map(move |r| r.map(|(part, slot)| (on_part(part), slot)));
    let (tx, rx) = mpsc::channel::<Result<(Bytes, PartSlot)>>(read_ahead_depth(parts.concurrency));
    let reader = tokio::spawn(async move {
        let mut slotted = std::pin::pin!(slotted);
        while let Some(item) = slotted.next().await {
            if tx.send(item).await.is_err() {
                break; // consumer dropped (error / stall-abort) — stop reading
            }
        }
    });
    // The slot of the part last handed out is kept in the state and dropped
    // when the consumer asks for the next one.
    let stream = futures::stream::unfold((rx, None::<PartSlot>), |(mut rx, used)| async move {
        drop(used);
        match rx.recv().await? {
            Ok((part, slot)) => Some((Ok(part), (rx, Some(slot)))),
            Err(e) => Some((Err(e), (rx, None))),
        }
    });
    (Box::pin(stream), AbortOnDrop(reader))
}

/// Upload one file, retrying the WHOLE transfer on any error except source-404
/// (skipped). This is the recovery layer that turns a stalled/aborted request
/// — surfaced by the S3 request timeout or the zero-progress stall-abort —
/// into a fresh attempt over fresh connections. Re-uploaded bytes are cheap:
/// xet CAS dedups chunks an earlier attempt already pushed.
#[allow(clippy::too_many_arguments)]
async fn upload_one(
    store: Arc<dyn ObjectStore>,
    uploader: Arc<CasUploader>,
    ops_collector: Arc<Mutex<Vec<BatchOp>>>,
    key_prefix: String,
    dest_prefix: String,
    obj: S3Object,
    parts: PartReads,
    xor_byte: u8,
    metrics: Arc<Metrics>,
) -> Result<UploadOutcome> {
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        // Register this attempt so the stall watchdog can name it if it
        // freezes; the guard unregisters on drop (success OR failure), so a
        // retry re-registers fresh.
        let track = metrics.track(&obj.key, obj.size);
        let file = track.file();
        let fut = upload_one_attempt(
            &store,
            &uploader,
            &ops_collector,
            &key_prefix,
            &dest_prefix,
            &obj,
            parts.clone(),
            xor_byte,
            &metrics,
            &file,
        );
        tokio::pin!(fut);
        // Race the attempt against a zero-progress poller. Dropping the
        // attempt future tears down its S3 stream and xet cleaner.
        let result = loop {
            tokio::select! {
                r = &mut fut => break r,
                _ = tokio::time::sleep(Duration::from_secs(15)) => {
                    let idle = metrics.file_idle_s(&file);
                    if idle >= STALL_ABORT_SECS {
                        break Err(anyhow::anyhow!(
                            "no bytes moved for {idle}s (wedged connection?); aborting attempt"
                        ));
                    }
                }
            }
        };
        drop(track);
        match result {
            Ok(outcome) => return Ok(outcome),
            Err(e) if attempt < MAX_FILE_ATTEMPTS => {
                metrics.file_retries.fetch_add(1, Ordering::Relaxed);
                // 2s, 4s, 8s.
                let backoff = Duration::from_secs(1u64 << attempt.min(3));
                warn!(
                    key = %obj.key,
                    attempt,
                    max_attempts = MAX_FILE_ATTEMPTS,
                    ?backoff,
                    "file transfer failed, retrying: {e:#}"
                );
                tokio::time::sleep(backoff).await;
            }
            Err(e) => return Err(e),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn upload_one_attempt(
    store: &Arc<dyn ObjectStore>,
    uploader: &Arc<CasUploader>,
    ops_collector: &Arc<Mutex<Vec<BatchOp>>>,
    key_prefix: &str,
    dest_prefix: &str,
    obj: &S3Object,
    parts: PartReads,
    xor_byte: u8,
    metrics: &Arc<Metrics>,
    // This attempt's in-flight registration, owned by upload_one (which also
    // uses it for the zero-progress stall-abort).
    file: &Arc<InflightFile>,
) -> Result<UploadOutcome> {
    // The Path made at list time by `s3_path`: see there why it is never
    // rebuilt from the key with `Path::from`.
    let path = &obj.path;

    // Choose between single-GET stream and multipart parallel ranged reads.
    // For files no larger than one part or when part concurrency is 1, a
    // single GET is simpler and avoids extra overhead.
    let xet_info = if parts.concurrency <= 1 || obj.size <= parts.size {
        let result = match store.get(path).await {
            Ok(r) => r,
            Err(object_store::Error::NotFound { .. }) => {
                return Ok(UploadOutcome::Skipped {
                    key: obj.key.clone(),
                    reason: "S3 GET returned 404 (likely a phantom listing entry)".into(),
                });
            }
            Err(e) => {
                return Err(anyhow::Error::from(e)).with_context(|| format!("S3 get {}", obj.key))
            }
        };
        let m = metrics.clone();
        let f = file.clone();
        let stream = result
            .into_stream()
            .map(move |r| {
                r.map_err(map_object_store_error)
                    .map(|c| xor_chunk(c, xor_byte))
            })
            .inspect(move |r| {
                // Credit source bytes AS they stream (not once at file completion),
                // so the throughput graph is a smooth, honest real-time rate even
                // with GB-scale files.
                if let Ok(c) = r {
                    m.on_s3_chunk(&f, c.len() as u64);
                }
            });
        let m = metrics.clone();
        let f = file.clone();
        uploader
            .upload_stream(stream, obj.size, move |n| m.on_ingest(&f, n))
            .await
    } else {
        // Multipart: ranged GETs in parallel, fed to the cleaner in offset
        // order by a decoupled reader task (see `read_parts`), each part
        // holding a slot of the shared part pool.
        //
        // Each ranged GET is idempotent, so it gets its own retry loop: a part
        // killed by the request timeout (stalled connection) is re-fetched on a
        // fresh connection instead of failing — and re-reading — the whole file.
        let path_arc = Arc::new(path.clone());
        let key_arc: Arc<str> = Arc::from(obj.key.as_str());
        let store_for_parts = store.clone();
        let metrics_for_parts = metrics.clone();
        let fetch = move |start: u64, end: u64| {
            let store = store_for_parts.clone();
            let path = path_arc.clone();
            let key = key_arc.clone();
            let metrics = metrics_for_parts.clone();
            async move {
                let mut attempt = 0u32;
                loop {
                    match store.get_range(&path, start..end).await {
                        Ok(b) => return Ok(b),
                        Err(e @ object_store::Error::NotFound { .. }) => {
                            return Err(map_object_store_error(e));
                        }
                        Err(e) if attempt + 1 < MAX_PART_ATTEMPTS => {
                            attempt += 1;
                            metrics.s3_part_retries.fetch_add(1, Ordering::Relaxed);
                            // 1s, 2s.
                            let backoff = Duration::from_millis(500u64 << attempt.min(4));
                            warn!(
                                key = %key,
                                range_start = start,
                                attempt,
                                ?backoff,
                                "ranged GET failed, retrying: {e}"
                            );
                            tokio::time::sleep(backoff).await;
                        }
                        Err(e) => return Err(map_object_store_error(e)),
                    }
                }
            }
        };
        let m = metrics.clone();
        let f = file.clone();
        let on_part = move |part: bytes::Bytes| {
            let part = xor_chunk(part, xor_byte);
            m.on_s3_chunk(&f, part.len() as u64);
            part
        };
        let (parts_stream, _reader_guard) =
            read_parts(split_ranges(obj.size, parts.size), fetch, on_part, parts);
        let m = metrics.clone();
        let f = file.clone();
        uploader
            .upload_stream(parts_stream, obj.size, move |n| m.on_ingest(&f, n))
            .await
    };
    let (xet_info, dedup) = match xet_info {
        Ok(pair) => pair,
        Err(e) if e.downcast_ref::<SourceNotFound>().is_some() => {
            return Ok(UploadOutcome::Skipped {
                key: obj.key.clone(),
                reason: "S3 GET returned 404 (likely a phantom listing entry)".into(),
            });
        }
        Err(e) => return Err(e).with_context(|| format!("upload {}", obj.key)),
    };

    let rel_path = relative_key_path(&obj.key, key_prefix);
    let dest_path = destination_path(dest_prefix, &rel_path);

    let mtime_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    // Per-file dedup outcome — the ground truth for "why was this file slow":
    // a big file with deduped≈total flew through as pure chunk+hash+match; one
    // with new_bytes≈total silently RE-uploaded (dedup miss or hysteresis —
    // `defrag_prevented` counts bytes the fragmentation control refused to
    // dedup). Big files at info (few, decisive); the small-file flood at debug.
    if obj.size >= 1 << 30 {
        info!(
            path = %dest_path,
            size = obj.size,
            deduped = dedup.deduped_bytes,
            global_dedup = dedup.deduped_bytes_by_global_dedup,
            new = dedup.new_bytes,
            defrag_prevented = dedup.defrag_prevented_dedup_bytes,
            xorb_uploaded = dedup.xorb_bytes_uploaded,
            "uploaded"
        );
    } else {
        debug!(
            path = %dest_path,
            size = obj.size,
            deduped = dedup.deduped_bytes,
            new = dedup.new_bytes,
            xet_hash = %xet_info.hash,
            "uploaded"
        );
    }

    ops_collector.lock().await.push(BatchOp::AddFile {
        path: dest_path,
        xet_hash: xet_info.hash,
        mtime: mtime_ms,
        content_type: None,
    });

    // Bytes were credited per-chunk while streaming (above); here we only mark
    // the file itself complete.
    metrics.files_done.fetch_add(1, Ordering::Relaxed);

    Ok(UploadOutcome::Uploaded)
}

#[derive(Debug, Clone)]
pub struct S3Object {
    /// Decoded key: original raw characters as they appear in S3, used for the
    /// dest-bucket file path and human-readable logs.
    pub key: String,
    /// The object_store Path of the key, from [`s3_path`]: store.get and
    /// get_range use it as it is.
    pub path: Path,
    pub size: u64,
}

/// The region S3-compatible services accept when the user names none: Google
/// Cloud Storage, Cloudflare R2 and MinIO all take `us-east-1` in the
/// signature.
const CUSTOM_ENDPOINT_DEFAULT_REGION: &str = "us-east-1";

/// The region to use when no probe is needed: the explicit value if given
/// (and non-empty), else the default region for a custom endpoint. `None`
/// means: ask AWS where the bucket lives.
fn region_without_probe(explicit: Option<&str>, endpoint: Option<&str>) -> Option<String> {
    if let Some(r) = explicit.map(str::trim).filter(|r| !r.is_empty()) {
        return Some(r.to_string());
    }
    endpoint.map(|_| CUSTOM_ENDPOINT_DEFAULT_REGION.to_string())
}

/// Resolve the region to use. A gs:// source signs with the Cloud Storage
/// region, whatever --aws-region / AWS_REGION say. An s3:// source: the
/// explicit value if given (and non-empty), else the default region when the
/// source is another S3-compatible endpoint (the AWS probe would ask AWS
/// about a bucket that is not on AWS), else auto-detect from the bucket, else
/// fall back to us-east-1.
async fn resolve_region(source: &SourceUrl, explicit: Option<&str>) -> String {
    if source.provider == Provider::Gcs {
        if explicit.is_some_and(|r| !r.trim().is_empty()) {
            info!("--aws-region / AWS_REGION is not used for a gs:// source");
        }
        return src::GCS_SIGNING_REGION.to_string();
    }
    if let Some(r) = region_without_probe(explicit, src::custom_s3_endpoint().as_deref()) {
        return r;
    }
    let bucket = source.bucket.as_str();
    match detect_bucket_region(bucket).await {
        Ok(r) => {
            info!(bucket = %bucket, region = %r, "auto-detected S3 bucket region");
            r
        }
        // Say why: "no region" covers a bucket that does not exist (404, no
        // header) as well as a probe that never reached S3 (DNS, timeout), and
        // the listing about to run on us-east-1 fails differently for each.
        // `{:#}` prints the whole cause chain on one line.
        Err(e) => {
            let cause = format!("{e:#}");
            warn!(
                bucket = %bucket,
                cause = %cause,
                "could not auto-detect region; defaulting to us-east-1 — \
                 pass --aws-region if this is wrong"
            );
            "us-east-1".to_string()
        }
    }
}

/// S3's global endpoint. Addressed virtual-host style (`<bucket>.s3.amazonaws.com`)
/// it answers for a bucket in ANY region — which is what makes it usable before
/// we know the region.
const S3_GLOBAL_ENDPOINT: &str = "https://s3.amazonaws.com";

/// The header S3 stamps on a bucket response naming that bucket's home region.
const BUCKET_REGION_HEADER: &str = "x-amz-bucket-region";

/// Detect a bucket's region by asking S3 where the bucket lives.
///
/// S3 reports the home region in the `x-amz-bucket-region` response header, and
/// it sets that header on the *failure* responses too: a HeadBucket aimed at the
/// wrong place answers `301 Moved Permanently` and still names the right region
/// in the header. So one HeadBucket against the global endpoint answers for a
/// bucket in any region, signed or anonymous.
///
/// This used to ask GetBucketLocation from a plain `Region::new("us-east-1")`
/// client, on the assumption that GetBucketLocation is a global operation that
/// resolves buckets in any region. Under `BehaviorVersion::latest()` that client
/// addresses the *regional* endpoint `s3.us-east-1.amazonaws.com`, which refuses a bucket
/// living anywhere else (`403 AccessDenied` for GetBucketLocation, `301` for the
/// rest). Detection could therefore only ever confirm the us-east-1 it was about
/// to fall back to: every bucket outside us-east-1 silently got the wrong region,
/// and the listing then died on `PermanentRedirect`.
///
/// Fails when the probe got no region to work with — S3 answered without the
/// header (a bucket that does not exist) or nothing answered at all (DNS,
/// timeout) — and says which, for the caller's fallback warning.
async fn detect_bucket_region(bucket: &str) -> Result<String> {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_sdk_s3::config::Region::new("us-east-1"))
        .endpoint_url(S3_GLOBAL_ENDPOINT);
    if no_sign_request() {
        loader = loader.no_credentials();
    }
    // A probe, not the workload: it either answers quickly or we fall back to
    // the default. Failing costs a warning; hanging would stall every job before
    // its first list page.
    let sdk = loader
        .retry_config(aws_sdk_s3::config::retry::RetryConfig::standard().with_max_attempts(2))
        .timeout_config(
            aws_sdk_s3::config::timeout::TimeoutConfig::builder()
                .connect_timeout(Duration::from_secs(5))
                .operation_timeout(Duration::from_secs(20))
                .build(),
        )
        .load()
        .await;
    let client = aws_sdk_s3::Client::new(&sdk);

    match client.head_bucket().bucket(bucket).send().await {
        // The modelled output binds the same header.
        Ok(out) => {
            sanitize_region(out.bucket_region()).context("HeadBucket succeeded but named no region")
        }
        // 301/400/403 still carry it, so read the raw response instead of
        // treating every error as "region unknown".
        Err(err) => {
            let answer = err.raw_response();
            if let Some(region) =
                sanitize_region(answer.and_then(|resp| resp.headers().get(BUCKET_REGION_HEADER)))
            {
                return Ok(region);
            }
            // No header to read. S3 answers without one when the bucket does
            // not exist (404) or its name is invalid (400): the status is the
            // whole story, since a HEAD carries no error body. No answer at all
            // is the network's doing (DNS, connect/operation timeout), and the
            // SDK error's cause chain says which.
            Err(match answer.map(|resp| resp.status().as_u16()) {
                Some(status) => {
                    anyhow!("HeadBucket answered HTTP {status} without naming a region")
                }
                None => anyhow::Error::new(err).context("HeadBucket got no answer"),
            })
        }
    }
}

/// S3 reports a region as a plain code (`us-west-2`). Treat absent-or-blank as
/// "not reported", so a header that is present but empty never becomes a region
/// we then try to address.
fn sanitize_region(raw: Option<&str>) -> Option<String> {
    let region = raw?.trim();
    if region.is_empty() {
        None
    } else {
        Some(region.to_string())
    }
}

/// S3 error codes that no retry can change: the credentials, the bucket or the
/// permissions are wrong. Retrying them only delays the failure (by ~40 s over
/// the 8 attempts), in the dry-run and in every copier. Throttling and server
/// errors (`SlowDown`, `InternalError`, 5xx) are not in the list.
fn is_permanent_list_error(code: Option<&str>) -> bool {
    matches!(
        code,
        Some(
            "NoSuchBucket"
                | "InvalidBucketName"
                | "InvalidAccessKeyId"
                | "SignatureDoesNotMatch"
                | "AccessDenied"
                | "AllAccessDisabled"
                | "AccountProblem"
                | "ExpiredToken"
                | "InvalidToken"
        )
    )
}

/// Fetch one ListObjectsV2 page, retrying transient failures with backoff. Many
/// concurrent copiers listing (disjoint slices of) the same bucket can saturate
/// S3 and trip connect timeouts / throttling; a single such hiccup must not kill
/// the copier (the old auto-paginator ended the stream on the first error), so we
/// retry the page — the SDK also retries per attempt — before giving up.
pub(crate) async fn list_page_with_retry(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    prefix: &str,
    continuation: Option<&str>,
    start_after: Option<&str>,
) -> Result<aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output> {
    const MAX_ATTEMPTS: u32 = 8;
    let mut attempt = 0u32;
    loop {
        let mut req = client.list_objects_v2().bucket(bucket).prefix(prefix);
        // A continuation token pages from a prior response; `start-after` seeds the
        // FIRST request only (the range lower bound). They're mutually exclusive —
        // once we're paging, the token carries the position.
        if let Some(t) = continuation {
            req = req.continuation_token(t);
        } else if let Some(sa) = start_after {
            req = req.start_after(sa);
        }
        match req.send().await {
            Ok(out) => return Ok(out),
            Err(e) => {
                let code = e.as_service_error().and_then(|s| s.code());
                if is_permanent_list_error(code) {
                    return Err(e).context("aws-sdk-s3 list_objects_v2 (not retried)");
                }
                attempt += 1;
                if attempt >= MAX_ATTEMPTS {
                    return Err(e).context("aws-sdk-s3 list_objects_v2 (exhausted retries)");
                }
                // 500ms, 1s, 2s, 4s, 8s, 10s, 10s … (capped).
                let backoff = Duration::from_millis((250u64 << attempt.min(6)).min(10_000));
                warn!(
                    attempt,
                    ?backoff,
                    "list page failed (transient?), retrying: {e}"
                );
                tokio::time::sleep(backoff).await;
            }
        }
    }
}

fn build_s3_store(
    source: &SourceUrl,
    region: &str,
    part_concurrency: usize,
) -> Result<Arc<dyn ObjectStore>> {
    let bucket = source.bucket.as_str();

    // Per-request cap. With multipart reads (part_concurrency > 1) every GET
    // moves at most part_size bytes (~16 MiB), so a request still running after
    // 3 minutes is a stalled connection, not a slow transfer — fail it and let
    // the part/file retry recover on a fresh connection. (The old 1h cap meant
    // a black-holed connection pinned the copier at 0 MiB/s, silently, for up
    // to an hour: no error → no retry → only `progress` lines.) Trade-off: if
    // the CAS side back-pressures a small-file stream for >3 min, the GET is
    // sacrificed and the file retried — acceptable, since a CAS stall that
    // long is itself pathological. With part_concurrency == 1 a single GET
    // streams an entire (possibly huge) file, so keep the generous cap there.
    let request_timeout = if part_concurrency > 1 {
        Duration::from_secs(180)
    } else {
        Duration::from_secs(3600)
    };
    let client_opts = ClientOptions::new()
        .with_timeout(request_timeout)
        .with_connect_timeout(Duration::from_secs(30))
        // Don't reuse long-idle pooled connections: an idle conn silently
        // dropped by a NAT/middlebox hangs the next request on it until the
        // request timeout. 20s keeps reuse for steady traffic only.
        .with_pool_idle_timeout(Duration::from_secs(20))
        // These options replace the ones `from_env` read: keep its
        // AWS_ALLOW_HTTP, for an S3-compatible endpoint on plain HTTP
        // (AWS_ENDPOINT), such as the local bench (bench/brake_bench.py).
        .with_allow_http(env_flag("AWS_ALLOW_HTTP"));

    // A gs:// source starts from an empty builder, not from the environment:
    // no AWS setting (session token, endpoint, credential chain) applies to it.
    let builder = match source.provider {
        Provider::S3 => AmazonS3Builder::from_env(),
        Provider::Gcs => {
            let mut b = AmazonS3Builder::new().with_endpoint(src::GCS_XML_ENDPOINT);
            if let Some(key) = src::gcs_hmac() {
                b = b
                    .with_access_key_id(key.access_id)
                    .with_secret_access_key(key.secret);
            }
            b
        }
    };
    let store = builder
        .with_bucket_name(bucket)
        .with_region(region)
        .with_client_options(client_opts)
        .with_skip_signature(no_sign_request())
        .build()
        .with_context(|| {
            format!(
                "build the {} client for bucket {bucket}",
                source.provider.name()
            )
        })?;

    Ok(Arc::new(store))
}

/// An env var set to true (`1`, `true`, `yes`, any case).
fn env_flag(name: &str) -> bool {
    std::env::var(name)
        .is_ok_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

/// XOR every byte of `chunk` with `byte`. Passthrough when `byte == 0`.
/// Used for upload-bandwidth benchmarks: defeats CAS dedup while preserving
/// chunk length and offsets, so CDC behaves identically to the un-XOR'd path.
fn xor_chunk(chunk: bytes::Bytes, byte: u8) -> bytes::Bytes {
    if byte == 0 {
        return chunk;
    }
    let mut buf = bytes::BytesMut::with_capacity(chunk.len());
    buf.extend(chunk.iter().map(|b| b ^ byte));
    buf.freeze()
}

/// Split [0, total_size) into half-open `(start, end)` ranges of `part_size` bytes each.
fn split_ranges(total_size: u64, part_size: u64) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    let mut start = 0u64;
    while start < total_size {
        let end = (start + part_size).min(total_size);
        out.push((start, end));
        start = end;
    }
    out
}

#[derive(Debug)]
struct SourceNotFound;

impl fmt::Display for SourceNotFound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("source object not found")
    }
}

impl std::error::Error for SourceNotFound {}

fn map_object_store_error(e: object_store::Error) -> anyhow::Error {
    match e {
        object_store::Error::NotFound { .. } => anyhow::Error::new(SourceNotFound),
        e => anyhow::Error::from(e),
    }
}

/// What the listing does with a key. One rule for the copier, the planner and
/// the destination check, so all three agree on what is planned.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum KeyFilter {
    /// To copy, with the object_store Path that reads it ([`s3_path`]).
    Keep(Path),
    /// Outside the prefix, or matched by --exclude.
    Skip,
    /// Valid in S3, but object_store cannot address it ([`s3_path`]).
    /// Skipped and counted.
    Invalid,
}

pub(crate) fn filter_key(key: &str, prefix: &str, exclude: Option<&globset::GlobSet>) -> KeyFilter {
    if !key_belongs_to_prefix(key, prefix) {
        return KeyFilter::Skip;
    }
    let Some(path) = s3_path(key) else {
        return KeyFilter::Invalid;
    };
    if exclude.is_some_and(|set| set.is_match(key)) {
        return KeyFilter::Skip;
    }
    KeyFilter::Keep(path)
}

/// The object_store Path that reads `key` from S3, or None when object_store
/// cannot address the key: an empty path segment (`a//b`, a `/` at the start
/// or the end, as in a folder marker), a `.` or `..` segment, or a control
/// character.
///
/// `Path::parse` keeps the characters of the key as they are, and the S3
/// client percent-encodes them once, in the request URL. `Path::from` and
/// `Path::from_iter` percent-encode some characters first (`{`, `}`, `%`, `#`,
/// `[`, `]`, `~`, `^`, `|`, `<`, `>`, `\`, `` ` ``, `"`, `*`, `?`), so the
/// client encodes them a second time: the request then names another key
/// (`{` becomes `%257B`, read by S3 as `%7B`), and S3 answers 404.
pub(crate) fn s3_path(key: &str) -> Option<Path> {
    // Path::parse removes one `/` at the start and at the end of the key: the
    // path would then name another key.
    if key.split('/').any(str::is_empty) {
        return None;
    }
    Path::parse(key).ok()
}

fn key_belongs_to_prefix(key: &str, prefix: &str) -> bool {
    if prefix.is_empty() {
        return true;
    }
    if prefix.ends_with('/') {
        key.starts_with(prefix)
    } else {
        key == prefix
            || key
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('/'))
    }
}

pub(crate) fn relative_key_path(key: &str, prefix: &str) -> String {
    if prefix.is_empty() {
        return key.to_string();
    }
    if prefix.ends_with('/') {
        return key.strip_prefix(prefix).unwrap_or(key).to_string();
    }
    match key.strip_prefix(prefix) {
        Some("") => key.to_string(),
        Some(rest) if rest.starts_with('/') => rest.trim_start_matches('/').to_string(),
        _ => key.to_string(),
    }
}

/// --skip-existing predicate: the destination already holds `dest_path` with
/// exactly this size. A different size (or no entry) means copy — the commit
/// is an upsert, so a stale destination file gets overwritten.
fn is_existing(existing: &HashMap<String, u64>, dest_path: &str, size: u64) -> bool {
    existing.get(dest_path) == Some(&size)
}

pub(crate) fn destination_path(prefix: &str, relative_path: &str) -> String {
    if prefix.is_empty() {
        relative_path.to_string()
    } else {
        format!("{prefix}/{relative_path}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_explicit_region_wins_then_a_custom_endpoint_skips_the_probe() {
        let gcs = Some("https://storage.googleapis.com");
        assert_eq!(
            region_without_probe(Some("auto"), gcs).as_deref(),
            Some("auto")
        );
        assert_eq!(
            region_without_probe(Some(" eu-west-1 "), None).as_deref(),
            Some("eu-west-1")
        );
        assert_eq!(
            region_without_probe(None, gcs).as_deref(),
            Some("us-east-1")
        );
        assert_eq!(
            region_without_probe(Some("  "), gcs).as_deref(),
            Some("us-east-1")
        );
        // AWS itself: no region given → probe.
        assert_eq!(region_without_probe(None, None), None);
        assert_eq!(region_without_probe(Some(""), None), None);
    }

    fn copier(idx: u64, files: u64, bytes: u64, job: Option<&str>, stage: &str) -> Copier {
        Copier {
            idx,
            start_after: None,
            stop_at: format!("k{idx}"),
            files,
            bytes,
            pages: ListedPages::default(),
            pf: 32,
            high_perf: false,
            commit_heavy: false,
            s3_part_concurrency: 8,
            job_id: job.map(str::to_string),
            attempts: 1,
            stage: stage.to_string(),
        }
    }

    #[test]
    fn fleet_progress_counts_only_completed_ranges_as_done() {
        let fleet = [
            copier(0, 10, 1000, Some("a"), "COMPLETED"),
            copier(1, 20, 2000, Some("b"), "RUNNING"),
            copier(2, 30, 3000, Some("c"), "SCHEDULING"),
            copier(3, 40, 4000, Some("d"), "ERROR"),
            copier(4, 50, 5000, Some("e"), "CANCELED"),
            copier(5, 60, 6000, None, ""),
        ];
        let p = fleet_progress(&fleet);
        assert_eq!(
            p,
            Stages {
                ranges: 6,
                done: 1,
                active: 2,
                running: 1,
                scheduling: 1,
                error: 1,
                canceled: 1,
                files_done: 10,
                bytes_done: 1000,
                files_planned: 210,
                bytes_planned: 21000,
            }
        );
    }

    #[test]
    fn a_wrong_key_or_bucket_is_not_listed_again() {
        // Seen on HF Jobs (2026-11-04): 8 attempts and ~40 s before the error.
        for code in [
            "NoSuchBucket",
            "InvalidAccessKeyId",
            "AccessDenied",
            "ExpiredToken",
        ] {
            assert!(is_permanent_list_error(Some(code)), "{code}");
        }
        for code in [
            "SlowDown",
            "InternalError",
            "ServiceUnavailable",
            "RequestTimeout",
        ] {
            assert!(!is_permanent_list_error(Some(code)), "{code}");
        }
        // No code (a timeout, a dropped connection): transient.
        assert!(!is_permanent_list_error(None));
    }

    #[test]
    fn only_a_failed_copier_is_retried_not_a_canceled_one() {
        assert!(is_retryable_failure("ERROR"));
        for stage in ["CANCELED", "COMPLETED", "DELETED", "RUNNING", "SCHEDULING"] {
            assert!(!is_retryable_failure(stage), "{stage}");
        }
    }

    #[test]
    fn blank_bucket_region_is_not_a_region() {
        assert_eq!(
            sanitize_region(Some("us-west-2")).as_deref(),
            Some("us-west-2")
        );
        assert_eq!(
            sanitize_region(Some("  eu-west-1 ")).as_deref(),
            Some("eu-west-1")
        );
        assert_eq!(sanitize_region(Some("")), None);
        assert_eq!(sanitize_region(Some("   ")), None);
        assert_eq!(sanitize_region(None), None);
    }

    #[test]
    fn prefix_with_trailing_slash_does_not_match_siblings() {
        assert!(key_belongs_to_prefix("foo/a", "foo/"));
        assert!(key_belongs_to_prefix("foo/bar/a", "foo/"));
        assert!(!key_belongs_to_prefix("foobar/a", "foo/"));
        assert!(!key_belongs_to_prefix("foo", "foo/"));
    }

    #[test]
    fn prefix_without_trailing_slash_matches_exact_or_child_only() {
        assert!(key_belongs_to_prefix("foo", "foo"));
        assert!(key_belongs_to_prefix("foo/a", "foo"));
        assert!(!key_belongs_to_prefix("foobar/a", "foo"));
    }

    #[test]
    fn relative_paths_respect_prefix_boundaries() {
        assert_eq!(relative_key_path("foo/a", "foo/"), "a");
        assert_eq!(relative_key_path("foo/bar/a", "foo/"), "bar/a");
        assert_eq!(relative_key_path("foo/a", "foo"), "a");
        assert_eq!(relative_key_path("foo", "foo"), "foo");
        assert_eq!(relative_key_path("foobar/a", "foo"), "foobar/a");
        assert_eq!(relative_key_path("foo/a", ""), "foo/a");
    }

    #[test]
    fn destination_prefix_is_prepended_to_relative_path() {
        assert_eq!(destination_path("", "foo/a"), "foo/a");
        assert_eq!(
            destination_path("path/to/dest", "foo/a"),
            "path/to/dest/foo/a"
        );
    }

    #[test]
    fn existing_means_same_destination_path_and_same_size() {
        let existing =
            HashMap::from([("dest/a".to_string(), 10u64), ("dest/empty".to_string(), 0)]);
        assert!(is_existing(&existing, "dest/a", 10));
        assert!(is_existing(&existing, "dest/empty", 0));
        assert!(!is_existing(&existing, "dest/a", 11));
        assert!(!is_existing(&existing, "dest/missing", 10));
        assert!(!is_existing(&HashMap::new(), "dest/a", 10));
    }

    #[test]
    fn filter_key_checks_prefix_then_segments_then_excludes() {
        let exclude = build_globset(&["*decay*".to_string()]).unwrap();
        let ex = exclude.as_ref();
        let keep = |key: &str| KeyFilter::Keep(Path::parse(key).unwrap());
        assert_eq!(filter_key("foo/a", "foo/", ex), keep("foo/a"));
        assert_eq!(filter_key("foobar/a", "foo", ex), KeyFilter::Skip);
        assert_eq!(filter_key("foo//a", "foo/", ex), KeyFilter::Invalid);
        // Invalid wins over excluded: it is counted as skipped_invalid.
        assert_eq!(filter_key("foo//decay", "foo/", ex), KeyFilter::Invalid);
        assert_eq!(filter_key("foo/decay-1", "foo/", ex), KeyFilter::Skip);
        assert_eq!(filter_key("foo/decay-1", "foo/", None), keep("foo/decay-1"));
    }

    /// The Path keeps the key as it is: the S3 client encodes it once, in the
    /// request URL. A key with `{ }` was skipped as a 404 when the Path
    /// encoded these characters a first time.
    #[test]
    fn the_s3_path_keeps_the_characters_of_the_key() {
        for key in [
            "nouamane/dummy_checkpoint_{local_rank}_{world_rank}.pt",
            "a/Batch_%23128",
            "a/[x]~y#z|w^v<u>t\\s`r\"q*p?o",
            "a/espace et é.bin",
        ] {
            assert_eq!(s3_path(key).unwrap().as_ref(), key);
        }
    }

    /// The GET that S3 receives names the key of the listing: each special
    /// character is percent-encoded once. A local server stands in for S3
    /// and records the request line.
    #[tokio::test]
    async fn the_s3_get_asks_for_the_listed_key() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (seen_tx, mut seen_rx) = mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut req = vec![0u8; 8192];
                let n = sock.read(&mut req).await.unwrap();
                let head = String::from_utf8_lossy(&req[..n]).to_string();
                let line = head.lines().next().unwrap_or_default().to_string();
                seen_tx.send(line).unwrap();
                let body = "x";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nlast-modified: Thu, 10 Dec 2026 00:00:00 GMT\r\netag: \"e\"\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });
        let store = AmazonS3Builder::new()
            .with_bucket_name("b")
            .with_region("us-east-1")
            .with_endpoint(format!("http://{addr}"))
            .with_allow_http(true)
            .with_skip_signature(true)
            .build()
            .unwrap();
        let key = "nouamane/dummy_checkpoint_{local_rank}_{world_rank}.pt";
        let KeyFilter::Keep(path) = filter_key(key, "", None) else {
            panic!("{key} must be kept");
        };
        store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            seen_rx.recv().await.unwrap(),
            "GET /b/nouamane/dummy_checkpoint_%7Blocal_rank%7D_%7Bworld_rank%7D.pt HTTP/1.1"
        );
    }

    /// Keys that the Path cannot name as they are: skipped as invalid, never
    /// read as another key.
    #[test]
    fn keys_object_store_cannot_address_have_no_s3_path() {
        for key in ["a//b", "/a", "folder/", "a/./b", "a/../b", "a/b\nc", ""] {
            assert_eq!(s3_path(key), None, "{key:?}");
        }
        assert_eq!(filter_key("fmom/", "", None), KeyFilter::Invalid);
    }

    /// A re-run with --skip-existing copies few keys, but the destination
    /// holds all of them: the check must expect copied + already present.
    #[test]
    fn a_copied_window_counts_the_keys_already_present() {
        let w = copied_window(
            None,
            Some("p/z".into()),
            None,
            (2, 20),
            (5, 50),
            ListedPages::default(),
        );
        assert_eq!((w.files, w.bytes), (7, 70));
        assert_eq!(w.stop_at.as_deref(), Some("p/z"));
        // --limit-gib cut the listing: the window ends at the last key planned.
        let w = copied_window(
            Some("p/a".into()),
            None,
            Some("p/m".into()),
            (1, 1),
            (0, 0),
            ListedPages::default(),
        );
        assert_eq!(w.start_after.as_deref(), Some("p/a"));
        assert_eq!(w.stop_at.as_deref(), Some("p/m"));
    }

    /// A fake source for `read_parts`: object `id` has byte `i` = `(id + i) % 251`.
    /// Each GET waits a pseudo-random 0–2 ms, and counts GETs in flight and
    /// parts alive (fetched, not yet used by the consumer).
    #[derive(Default)]
    struct FakeSource {
        gets: std::sync::atomic::AtomicUsize,
        max_gets: std::sync::atomic::AtomicUsize,
        alive: std::sync::atomic::AtomicUsize,
        max_alive: std::sync::atomic::AtomicUsize,
    }

    fn fake_byte(id: u64, i: u64) -> u8 {
        ((id + i) % 251) as u8
    }

    fn jitter(id: u64, start: u64) -> Duration {
        Duration::from_millis((id.wrapping_mul(31) ^ start.wrapping_mul(17)) % 3)
    }

    fn bump_max(counter: &std::sync::atomic::AtomicUsize, max: &std::sync::atomic::AtomicUsize) {
        let now = counter.fetch_add(1, Ordering::SeqCst) + 1;
        max.fetch_max(now, Ordering::SeqCst);
    }

    /// Read object `id` of `size` bytes through `read_parts`, the way the
    /// copier does, and return its bytes. The consumer waits `consume` per part.
    async fn read_fake(
        src: Arc<FakeSource>,
        id: u64,
        size: u64,
        parts: PartReads,
        consume: Duration,
        fail_at: Option<u64>,
    ) -> Result<Vec<u8>> {
        let fetch_src = src.clone();
        let fetch = move |start: u64, end: u64| {
            let src = fetch_src.clone();
            async move {
                bump_max(&src.gets, &src.max_gets);
                tokio::time::sleep(jitter(id, start)).await;
                src.gets.fetch_sub(1, Ordering::SeqCst);
                if fail_at == Some(start) {
                    bail!("injected failure at {start}");
                }
                bump_max(&src.alive, &src.max_alive);
                Ok(Bytes::from(
                    (start..end).map(|i| fake_byte(id, i)).collect::<Vec<u8>>(),
                ))
            }
        };
        let (mut stream, _guard) = read_parts(split_ranges(size, parts.size), fetch, |b| b, parts);
        let mut out = Vec::with_capacity(size as usize);
        while let Some(part) = stream.next().await {
            let part = part?;
            out.extend_from_slice(&part);
            tokio::time::sleep(consume).await;
            src.alive.fetch_sub(1, Ordering::SeqCst);
        }
        Ok(out)
    }

    fn expected(id: u64, size: u64) -> Vec<u8> {
        (0..size).map(|i| fake_byte(id, i)).collect()
    }

    fn part_reads(concurrency: usize, size: u64, pool: usize) -> PartReads {
        PartReads {
            concurrency,
            size,
            pool: PartPool::new(pool),
        }
    }

    /// Guards every pool test: a deadlock fails the test instead of hanging it.
    const NO_DEADLOCK: Duration = Duration::from_secs(60);

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn parts_come_out_in_order_with_the_last_part_short() {
        let src = Arc::new(FakeSource::default());
        let parts = part_reads(8, 10, 1000);
        let got = tokio::time::timeout(
            NO_DEADLOCK,
            read_fake(src, 7, 1005, parts.clone(), Duration::ZERO, None),
        )
        .await
        .expect("no deadlock")
        .unwrap();
        assert_eq!(got, expected(7, 1005));
        assert_eq!(parts.pool.in_use(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn files_sharing_a_small_pool_all_complete_and_stay_inside_it() {
        // 16 files × 60 parts, 8 GETs each: one file alone could hold 18
        // slots, and the pool has 10 for all of them.
        let src = Arc::new(FakeSource::default());
        let parts = part_reads(8, 100, 10);
        let mut files = JoinSet::new();
        for id in 0..16u64 {
            let (src, parts) = (src.clone(), parts.clone());
            let consume = Duration::from_millis(id % 3);
            files.spawn(async move { (id, read_fake(src, id, 6000, parts, consume, None).await) });
        }
        let all = tokio::time::timeout(NO_DEADLOCK, async {
            let mut done = Vec::new();
            while let Some(r) = files.join_next().await {
                done.push(r.unwrap());
            }
            done
        })
        .await
        .expect("no deadlock");
        assert_eq!(all.len(), 16);
        for (id, got) in all {
            assert_eq!(got.unwrap(), expected(id, 6000), "file {id}");
        }
        assert!(src.max_alive.load(Ordering::SeqCst) <= 10);
        assert!(src.max_gets.load(Ordering::SeqCst) <= 10);
        assert_eq!(parts.pool.in_use(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_pool_of_one_slot_still_moves_every_file() {
        let src = Arc::new(FakeSource::default());
        let parts = part_reads(8, 50, 1);
        let mut files = JoinSet::new();
        for id in 0..4u64 {
            let (src, parts) = (src.clone(), parts.clone());
            files.spawn(async move {
                (
                    id,
                    read_fake(src, id, 2000, parts, Duration::ZERO, None).await,
                )
            });
        }
        tokio::time::timeout(NO_DEADLOCK, async {
            while let Some(r) = files.join_next().await {
                let (id, got) = r.unwrap();
                assert_eq!(got.unwrap(), expected(id, 2000));
            }
        })
        .await
        .expect("no deadlock");
        assert_eq!(src.max_alive.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_file_alone_runs_its_full_part_concurrency() {
        // A slow consumer lets the GETs run ahead: 8 in flight, plus the
        // queue and the parts in hand, which is exactly `parts_per_file`.
        let src = Arc::new(FakeSource::default());
        let parts = part_reads(8, 10, 1000);
        let got = tokio::time::timeout(
            NO_DEADLOCK,
            read_fake(src.clone(), 1, 2000, parts, Duration::from_millis(2), None),
        )
        .await
        .expect("no deadlock")
        .unwrap();
        assert_eq!(got, expected(1, 2000));
        assert_eq!(src.max_gets.load(Ordering::SeqCst), 8);
        assert!(src.max_alive.load(Ordering::SeqCst) <= memory::parts_per_file(8));
        assert!(src.max_alive.load(Ordering::SeqCst) > 8);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_pool_smaller_than_the_concurrency_caps_the_gets() {
        let src = Arc::new(FakeSource::default());
        let parts = part_reads(8, 10, 5);
        tokio::time::timeout(
            NO_DEADLOCK,
            read_fake(src.clone(), 2, 2000, parts, Duration::from_millis(1), None),
        )
        .await
        .expect("no deadlock")
        .unwrap();
        assert!(src.max_gets.load(Ordering::SeqCst) <= 5);
        assert!(src.max_alive.load(Ordering::SeqCst) <= 5);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dropping_a_read_midway_frees_every_slot() {
        let parts = part_reads(8, 10, 100);
        let fetch = |start: u64, end: u64| async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            Ok(Bytes::from(vec![0u8; (end - start) as usize]))
        };
        let (mut stream, guard) = read_parts(split_ranges(10_000, 10), fetch, |b| b, parts.clone());
        for _ in 0..3 {
            stream.next().await.unwrap().unwrap();
        }
        // Let the reader fill its GETs and queue before it is torn down.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(parts.pool.in_use() > 1);
        drop(stream);
        drop(guard);
        tokio::time::timeout(NO_DEADLOCK, async {
            while parts.pool.in_use() > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("every slot is freed");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_failed_part_reaches_the_consumer_and_frees_its_slots() {
        let src = Arc::new(FakeSource::default());
        let parts = part_reads(4, 10, 100);
        let err = tokio::time::timeout(
            NO_DEADLOCK,
            read_fake(src, 3, 1000, parts.clone(), Duration::ZERO, Some(500)),
        )
        .await
        .expect("no deadlock")
        .unwrap_err();
        assert!(err.to_string().contains("injected failure at 500"), "{err}");
        tokio::time::timeout(NO_DEADLOCK, async {
            while parts.pool.in_use() > 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("every slot is freed");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_file_with_a_slow_cleaner_does_not_starve_a_fast_one() {
        // The slow file starts first and could keep all 20 slots with its
        // finished parts (it may hold 34). Its fair share keeps it at 10, so
        // the fast file reads at once instead of one slot per slow part.
        let src = Arc::new(FakeSource::default());
        let parts = part_reads(16, 100, 20);
        let started = Instant::now();
        let slow = {
            let (src, parts) = (src.clone(), parts.clone());
            tokio::spawn(async move {
                let r = read_fake(src, 1, 6000, parts, Duration::from_millis(20), None).await;
                (r, started.elapsed())
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        let fast = {
            let (src, parts) = (src.clone(), parts.clone());
            tokio::spawn(async move {
                let r = read_fake(src, 2, 20_000, parts, Duration::ZERO, None).await;
                (r, started.elapsed())
            })
        };
        let ((slow, slow_t), (fast, fast_t)) = tokio::time::timeout(NO_DEADLOCK, async {
            (slow.await.unwrap(), fast.await.unwrap())
        })
        .await
        .expect("no deadlock");
        assert_eq!(slow.unwrap(), expected(1, 6000));
        assert_eq!(fast.unwrap(), expected(2, 20_000));
        // 60 slow parts take ≥ 1.2 s; the fast file must be done well before.
        assert!(fast_t * 2 < slow_t, "fast {fast_t:?}, slow {slow_t:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn many_files_many_parts_random_timing_stress() {
        // 64 files of 0.3–1.2 MB in 4 KiB parts, 32 GETs each, pool of 200:
        // the copier's big-file shape at small scale.
        let src = Arc::new(FakeSource::default());
        let parts = part_reads(32, 4096, 200);
        let mut files = JoinSet::new();
        for id in 0..64u64 {
            let (src, parts) = (src.clone(), parts.clone());
            let size = 300_000 + id * 14_000;
            let consume = Duration::from_micros((id * 137) % 500);
            files.spawn(async move {
                (
                    id,
                    size,
                    read_fake(src, id, size, parts, consume, None).await,
                )
            });
        }
        tokio::time::timeout(NO_DEADLOCK, async {
            while let Some(r) = files.join_next().await {
                let (id, size, got) = r.unwrap();
                assert_eq!(got.unwrap(), expected(id, size), "file {id}");
            }
        })
        .await
        .expect("no deadlock");
        assert!(src.max_alive.load(Ordering::SeqCst) <= 200);
        assert_eq!(parts.pool.in_use(), 0);
    }

    #[test]
    fn range_sizes_vary_from_half_to_one_and_a_half_and_stay_the_same() {
        let shares: Vec<f64> = (0..1000).map(range_share).collect();
        assert!(shares.iter().all(|s| (0.5..1.5).contains(s)));
        // 1 on average: the same number of ranges, give or take.
        let mean = shares.iter().sum::<f64>() / shares.len() as f64;
        assert!((mean - 1.0).abs() < 0.03, "{mean}");
        // Spread: a quarter of them under 0.75, a quarter over 1.25.
        let low = shares.iter().filter(|s| **s < 0.75).count();
        let high = shares.iter().filter(|s| **s > 1.25).count();
        assert!(
            (200..300).contains(&low) && (200..300).contains(&high),
            "{low} {high}"
        );
        // Fixed by the index: a re-run cuts the same ranges.
        assert_eq!(range_share(42), range_share(42));
    }
}
