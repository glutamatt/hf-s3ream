//! hf-s3ream — stream S3 prefixes into HuggingFace Buckets.
//!
//! Architecture: object_store streams S3 GETs into the CAS upload pipeline of
//! the hf-xet crate (one stream upload per file, `cas_uploader.rs`); each
//! commit chunk of files is then sent in one batch to /api/buckets/{id}/batch.
//!
//! No disk staging in the hot path. Memory per active file: the S3 parts being
//! read or queued for the cleaner, plus the xorb formation window (~64-128
//! MiB). A part pool shared by all files keeps both inside the container's
//! memory limit (memory.rs).

use anyhow::{Context, Result};
use clap::Parser;
use std::collections::BTreeMap;
use std::time::Duration;
use tracing::info;

mod brake;
mod bucket_client;
mod cas_uploader;
mod fleet;
mod growth;
mod jobs_client;
mod memory;
mod progress;
mod reco;
mod source;
mod stop;
mod sync;
mod verify;

#[derive(Parser, Debug)]
#[command(name = "hf-s3ream", version, about, long_about = None)]
struct Cli {
    /// Source: s3://bucket/prefix/, or gs://bucket/prefix/ for Google Cloud
    /// Storage (read with an HMAC key from CLOUDSDK_STORAGE_GS_XML_ACCESS_KEY_ID
    /// and CLOUDSDK_STORAGE_GS_XML_SECRET_ACCESS_KEY).
    source: String,

    /// Destination HF bucket or prefix: hf://buckets/org/name[/path] (org/name also accepted)
    dest: String,

    /// HF Hub endpoint
    #[arg(long, default_value = "https://huggingface.co", env = "HF_ENDPOINT")]
    hub_endpoint: String,

    /// HF token. Defaults to HF_TOKEN env var or ~/.cache/huggingface/token
    #[arg(long, env = "HF_TOKEN")]
    hf_token: Option<String>,

    /// AWS region of the SOURCE bucket (s3:// only). If unset, it is auto-detected
    /// from the bucket: S3 names it in its HeadBucket response (falling back to
    /// us-east-1). Not used for a gs:// source.
    #[arg(long, env = "AWS_REGION")]
    aws_region: Option<String>,

    /// Read the SOURCE bucket anonymously (public buckets, e.g. the AWS Open
    /// Data registry): no AWS credentials are looked up and S3 requests are
    /// sent unsigned. Same semantics as `aws s3 --no-sign-request`. Also
    /// enabled by AWS_NO_SIGN_REQUEST=1; forwarded to spawned copiers.
    #[arg(
        long,
        env = "AWS_NO_SIGN_REQUEST",
        // Env-backed bool: accept 1/true/yes (aws-cli style), not only true/false.
        value_parser = clap::builder::FalseyValueParser::new()
    )]
    no_sign_request: bool,

    /// Number of files uploaded concurrently. 32 saturates a typical 25 Gbps
    /// cloud VM NIC; 64-128 are within 5% of optimal. See README for the sweep.
    /// Lowered at startup only if the container's memory limit has no room
    /// for this many files at full part concurrency (see docs/ARCHITECTURE.md).
    #[arg(long, default_value_t = 32)]
    parallel_files: usize,

    /// Number of parallel ranged S3 GETs per file (multipart download).
    /// 1 = single GET (one TCP connection per file). Higher saturates the NIC
    /// faster on a single file, at the cost of more memory. The parts of all
    /// files share one pool sized from the container's memory limit (see
    /// docs/ARCHITECTURE.md): a file alone gets this many GETs, files in
    /// parallel share.
    #[arg(long, default_value_t = 8)]
    s3_part_concurrency: usize,

    /// Part size in MiB for multipart S3 reads. Files smaller than this are
    /// downloaded with a single GET regardless of --s3-part-concurrency.
    #[arg(long, default_value_t = 16)]
    s3_part_size_mib: usize,

    /// XOR every byte of the S3 stream with this constant before feeding it
    /// to the xet pipeline. 0 = passthrough (default, real sync). Any non-zero
    /// value defeats CAS dedup against existing data — use only for benchmarking
    /// upload-side throughput.
    #[arg(long, default_value_t = 0, value_parser = parse_u8_hex_or_dec)]
    xor_byte: u8,

    /// Stop after this many GiB of source bytes have been queued for upload.
    /// 0 = unlimited (default). Use for shorter benchmark runs.
    #[arg(long, default_value_t = 0)]
    limit_gib: u64,

    /// Exclude S3 keys matching the given glob (matched against the FULL key,
    /// so `*decay*` matches anywhere in the path). Repeat for multiple patterns;
    /// any match excludes the object. Filtering is client-side after listing
    /// (S3 ListObjectsV2 has no native exclude).
    #[arg(long = "exclude", value_name = "GLOB")]
    exclude: Vec<String>,

    /// Skip source keys already present at the destination with the SAME path
    /// and size — no S3 read, no re-commit. Anything missing or of a different
    /// size is copied (the commit is an upsert, so it overwrites). Content is
    /// not compared: S3 ETags and xet hashes aren't comparable. Costs one
    /// bucket `paths-info` request per S3 list page (≤1000 keys). With --plan
    /// the flag is forwarded to every copier, so --copier-image must point at
    /// a build that knows it.
    #[arg(long)]
    skip_existing: bool,

    /// Worker range LOWER bound (exclusive): only copy keys strictly greater
    /// than this. Maps to S3 ListObjectsV2 `start-after`. Set by the lister when
    /// it spawns a per-range copier; unset = start from the beginning of the
    /// prefix. Adjacent ranges share a boundary (this == the previous range's
    /// --stop-at) so the partition is gap-free and overlap-free.
    #[arg(long)]
    start_after: Option<String>,

    /// Worker range UPPER bound (inclusive): stop once a listed key sorts after
    /// this. Since S3 returns keys in ascending order, listing halts entirely at
    /// that point. Unset = list to the end of the prefix.
    #[arg(long)]
    stop_at: Option<String>,

    /// Files committed per bucket batch (the "minibatch"). Lower = more frequent
    /// commits + lower peak memory; higher = fewer, larger commits. The listing
    /// streams, so this bounds memory regardless of total object count.
    ///
    /// Default 1000 (was 20000): each finalize registers every file in the
    /// session with the destination, so a fleet finalizing 20k-file sessions
    /// at once write-throttled it (2026-07-13) — the server then holds shard
    /// POSTs open for minutes and copiers eat FINALIZE_TIMEOUT. Smaller
    /// sessions spread the same writes along the run and let each shard POST
    /// finish fast. Official clients commit ≤256–1000 files
    /// (upload_large_folder UPLOAD_BATCH_SIZE_XET=256).
    #[arg(long, default_value_t = 1_000, env = "COMMIT_CHUNK")]
    commit_chunk: usize,

    /// ALSO commit once the current session reaches this many GiB of source
    /// bytes, whichever of --commit-chunk / --commit-gib trips first. Spreads
    /// commits along the run for big-file ranges where the file count never
    /// reaches --commit-chunk (otherwise one giant finalize+commit lands at the
    /// very end — and a whole fleet doing that simultaneously stampedes the
    /// CAS). 0 disables the byte trigger.
    #[arg(long, default_value_t = 16, env = "COMMIT_GIB")]
    commit_gib: u64,

    /// Dry run: list source and destination, plan diff, but don't transfer
    #[arg(long)]
    dry_run: bool,

    /// With --dry-run: stop listing after this many seconds, and size the
    /// copy from what was listed (DRYRUN_STATS and DRYRUN_PLAN then say
    /// `"partial": true`). For a source too big to list in a short preflight.
    /// 0 = list everything (default).
    #[arg(long, default_value_t = 0, requires = "dry_run")]
    dry_run_max_secs: u64,

    /// Skip the destination check after the copy: list the destination, diff
    /// it against the plan, exit non-zero on a missing or short file.
    /// --dry-run never checks.
    #[arg(long, env = "HF_S3REAM_NO_VERIFY", value_parser = clap::builder::FalseyValueParser::new())]
    no_verify: bool,

    // ── Planner mode (`--plan`) ────────────────────────────────────────────
    /// Planner mode: list the source ONCE, cut the sorted keyspace into ranges,
    /// and spawn a copier Job per range (each runs a normal --start-after/
    /// --stop-at worker). This is how the web Space drives a full copy.
    #[arg(long)]
    plan: bool,

    /// Cut a new range once it reaches this many GiB (0 = no byte limit).
    /// Each range takes ½ to 1½ of it (fixed by its index, 1 on average), so
    /// copiers launched together do not all end together.
    #[arg(long, default_value_t = 250)]
    range_gib: u64,

    /// ...or this many keys, whichever comes first (0 = no key limit).
    #[arg(long, default_value_t = reco::RANGE_KEYS)]
    range_keys: u64,

    /// Container image the spawned copiers run (should match this binary's build).
    #[arg(long, default_value = "ghcr.io/glutamatt/hf-s3ream:v0.3.20")]
    copier_image: String,

    /// HF Jobs flavor for spawned copiers.
    #[arg(long, default_value = "cpu-upgrade")]
    copier_flavor: String,

    /// Namespace to spawn copier Jobs under. Unset → resolved via whoami.
    #[arg(long)]
    jobs_namespace: Option<String>,

    /// Cap on concurrently-active (spawned, non-terminal) copiers.
    #[arg(long, default_value_t = 32)]
    max_inflight: usize,

    /// Minimum delay between consecutive copier launches (spreads image pulls).
    #[arg(long, default_value_t = 750)]
    launch_stagger_ms: u64,

    /// Value of the `hf-s3ream-run` label stamped on every copier (the Space
    /// puts it on the planner too), so all the Jobs of a run are one list:
    /// `hf jobs ps --label hf-s3ream-run=<value>`.
    #[arg(long, default_value = "hf-s3ream")]
    run_label: String,

    /// Do not follow the copiers' logs from the planner. PLAN_PROGRESS then
    /// carries the Job stages only: no live throughput, files or bytes until
    /// a range completes. A way out if the log streams ever cause trouble.
    /// The fleet size (from throughput and CAS latency) needs those logs: it
    /// is off too, and the planner starts up to --max-inflight copiers at
    /// once.
    #[arg(long)]
    no_live_progress: bool,

    // ── Adaptive brake toward CAS (`brake.rs`) ─────────────────────────────
    /// The brake on the bytes/s each copier feeds to xet: `on` adapts it to
    /// CAS (slow start with no ceiling, cut to 70 % on 429/5xx/timeouts,
    /// climb back), `shadow` computes and logs it without applying it, `off`
    /// disables it. `on` and `shadow` also time CAS calls for the planner
    /// (`off` does not: the fleet then sizes on throughput alone). The
    /// planner forwards it to its copiers.
    #[arg(long, value_enum, default_value = "on", env = "HF_S3REAM_BRAKE")]
    brake: brake::Mode,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // The brake of a copy: its tracing layer must be in place before xet
    // emits anything.
    let brake = brake::Brake::new(cli.brake);

    // Default to a quiet log: our own start/progress/done lines (hf_s3ream=info)
    // plus only WARN+ from the xet stack, which otherwise emits an INFO line per
    // CAS request (retry-wrapper, http-client config, adaptive-concurrency,
    // per-request success). Override with RUST_LOG=… for the full firehose,
    // e.g. RUST_LOG=hf_s3ream=debug,xet_client=info,xet_data=info.
    // The brake reads xet's commit and retry events through its own layer and
    // filter: what the log shows does not change what the brake sees.
    {
        use tracing_subscriber::prelude::*;
        let log_filter = tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| "hf_s3ream=info,xet_data=warn,xet_client=warn".into());
        let signals = (!cli.plan && !cli.dry_run).then(|| brake.layer()).flatten();
        tracing_subscriber::registry()
            .with(tracing_subscriber::fmt::layer().with_filter(log_filter))
            .with(signals)
            .init();
    }
    let token = resolve_token(cli.hf_token.clone()).context("resolve HF token")?;

    info!(
        source = %cli.source,
        dest = %cli.dest,
        endpoint = %cli.hub_endpoint,
        parallel = cli.parallel_files,
        dry_run = cli.dry_run,
        plan = cli.plan,
        "starting clone",
    );

    if cli.no_sign_request {
        // Single source of truth for the S3 client builders in sync.rs and for
        // the env forwarded to copiers. AWS_SKIP_SIGNATURE is object_store's
        // own from_env() knob for the transfer client.
        std::env::set_var("AWS_NO_SIGN_REQUEST", "1");
        std::env::set_var("AWS_SKIP_SIGNATURE", "true");
    }

    // The source URL decides the service (S3 or Google Cloud Storage); a gs://
    // source without a key fails here, with what to do.
    let source_url = source::SourceUrl::parse(&cli.source)?;
    source::check_credentials(&source_url, cli.no_sign_request)?;
    let provider = source_url.provider;
    let anonymous = cli.no_sign_request;

    if cli.plan {
        // Validate the dest parses (copiers re-parse it), then run the planner.
        let _ = parse_dest(&cli.dest)?;
        let copier_secrets = copier_secrets(&token, provider, anonymous);
        let copier_env = copier_env(provider);
        return sync::plan(sync::PlanConfig {
            source_s3_url: cli.source,
            dest: cli.dest,
            hub_endpoint: cli.hub_endpoint,
            hf_token: token,
            aws_region: cli.aws_region,
            exclude_globs: cli.exclude,
            skip_existing: cli.skip_existing,
            verify: !cli.no_verify,
            limit_bytes: cli.limit_gib.saturating_mul(1024 * 1024 * 1024),
            range_bytes: cli.range_gib.saturating_mul(1024 * 1024 * 1024),
            range_keys: cli.range_keys,
            copier_image: cli.copier_image,
            copier_flavor: cli.copier_flavor,
            jobs_namespace: cli.jobs_namespace,
            max_inflight: cli.max_inflight,
            launch_stagger: Duration::from_millis(cli.launch_stagger_ms),
            run_label: cli.run_label,
            live_progress: !cli.no_live_progress,
            brake_mode: cli.brake,
            commit_chunk: cli.commit_chunk,
            commit_gib: cli.commit_gib,
            s3_part_concurrency: cli.s3_part_concurrency,
            s3_part_size_mib: cli.s3_part_size_mib,
            xor_byte: cli.xor_byte,
            copier_secrets,
            copier_env,
        })
        .await
        .map_err(|e| source::explain(provider, anonymous, e));
    }

    // A copier spawned by a planner stops once the planner's Job has ended
    // (`stop.rs`). A run started by hand has no planner to watch.
    let watch = stop::PlannerLink::from_env().map(|link| {
        let jobs = jobs_client::JobsClient::new(cli.hub_endpoint.clone(), token.clone());
        (jobs, link)
    });
    let copy = sync::run(sync::Config {
        source_s3_url: cli.source,
        dest_bucket: parse_dest(&cli.dest)?,
        hub_endpoint: cli.hub_endpoint,
        hf_token: token,
        aws_region: cli.aws_region,
        parallel_files: cli.parallel_files,
        s3_part_concurrency: cli.s3_part_concurrency,
        s3_part_size: (cli.s3_part_size_mib as u64) * 1024 * 1024,
        xor_byte: cli.xor_byte,
        limit_bytes: cli.limit_gib.saturating_mul(1024 * 1024 * 1024),
        exclude_globs: cli.exclude,
        skip_existing: cli.skip_existing,
        start_after: cli.start_after,
        stop_at: cli.stop_at,
        commit_chunk: cli.commit_chunk,
        commit_bytes: cli.commit_gib.saturating_mul(1024 * 1024 * 1024),
        dry_run: cli.dry_run,
        dry_run_max: (cli.dry_run_max_secs > 0).then(|| Duration::from_secs(cli.dry_run_max_secs)),
        verify: !cli.no_verify,
        brake,
    });
    let copy = async {
        copy.await
            .map_err(|e| source::explain(provider, anonymous, e))
    };
    let Some((jobs, link)) = watch else {
        return copy.await;
    };
    tokio::select! {
        r = copy => r,
        stage = stop::watch_planner(&jobs, &link) => stop::cancel_self(&jobs, &link, &stage).await,
    }
}

fn resolve_token(cli_token: Option<String>) -> Result<String> {
    if let Some(t) = cli_token {
        return Ok(t);
    }
    let home = std::env::var("HOME").context("HOME not set")?;
    let path = format!("{home}/.cache/huggingface/token");
    std::fs::read_to_string(&path)
        .map(|s| s.trim().to_string())
        .with_context(|| format!("no --hf-token / HF_TOKEN set and {path} not readable"))
}

/// Secrets forwarded to every copier: the HF token, so the copier can mint a
/// CAS write token, and the source credentials the planner itself signs with —
/// only those: AWS keys for an s3:// source (SSO temp creds also carry a
/// session token), the HMAC key for a gs:// source (always under gcloud's
/// names, wherever the planner found it), none for an anonymous read. Sent via
/// the encrypted `secrets` channel — never on argv.
fn copier_secrets(
    hf_token: &str,
    provider: source::Provider,
    anonymous: bool,
) -> BTreeMap<String, String> {
    copier_secrets_from(hf_token, provider, anonymous, |k| std::env::var(k).ok())
}

fn copier_secrets_from(
    hf_token: &str,
    provider: source::Provider,
    anonymous: bool,
    get: impl Fn(&str) -> Option<String>,
) -> BTreeMap<String, String> {
    let mut m = BTreeMap::new();
    m.insert("HF_TOKEN".to_string(), hf_token.to_string());
    if anonymous {
        return m;
    }
    match provider {
        source::Provider::S3 => {
            for k in [
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_SESSION_TOKEN",
            ] {
                if let Some(v) = get(k).filter(|v| !v.is_empty()) {
                    m.insert(k.to_string(), v);
                }
            }
        }
        source::Provider::Gcs => {
            if let Some(key) = source::gcs_hmac_from(get) {
                m.insert(source::GCS_HMAC_ID_ENV.to_string(), key.access_id);
                m.insert(source::GCS_HMAC_SECRET_ENV.to_string(), key.secret);
            }
        }
    }
    m
}

/// Non-secret env forwarded to every copier. Forward RUST_LOG if set, else the
/// same quiet default this binary uses so copier logs aren't a xet firehose.
fn copier_env(provider: source::Provider) -> BTreeMap<String, String> {
    let mut m = BTreeMap::new();
    let rust_log = std::env::var("RUST_LOG")
        .unwrap_or_else(|_| "hf_s3ream=info,xet_data=warn,xet_client=warn".to_string());
    m.insert("RUST_LOG".to_string(), rust_log);
    // Anonymous-source mode must reach every copier too (no AWS secrets are
    // forwarded in that case, so without this the copiers would hit the
    // credential chain and fail).
    if std::env::var("AWS_NO_SIGN_REQUEST").as_deref() == Ok("1") {
        m.insert("AWS_NO_SIGN_REQUEST".to_string(), "1".to_string());
        m.insert("AWS_SKIP_SIGNATURE".to_string(), "true".to_string());
    }
    // An s3:// source on another S3-compatible service (AWS_ENDPOINT_URL):
    // without it the copiers would read AWS. AWS_ALLOW_HTTP goes with it, for
    // an endpoint on plain HTTP. A gs:// source has its own endpoint.
    if provider == source::Provider::S3 {
        if let Some(endpoint) = source::custom_s3_endpoint() {
            m.insert(source::S3_ENDPOINT_ENV.to_string(), endpoint);
            if let Ok(v) = std::env::var("AWS_ALLOW_HTTP") {
                m.insert("AWS_ALLOW_HTTP".to_string(), v);
            }
        }
    }
    m
}

fn parse_dest(s: &str) -> Result<BucketRef> {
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

fn parse_u8_hex_or_dec(s: &str) -> std::result::Result<u8, String> {
    let s = s.trim();
    let parsed = if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        u8::from_str_radix(hex, 16)
    } else {
        s.parse::<u8>()
    };
    parsed.map_err(|e| format!("invalid u8 (0..=255 or 0xNN): {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copiers_get_only_the_credentials_of_the_source() {
        let env = |k: &str| {
            let v = match k {
                "AWS_ACCESS_KEY_ID" => "AKIAEXAMPLE",
                "AWS_SECRET_ACCESS_KEY" => "aws-secret",
                "AWS_SESSION_TOKEN" => "aws-session",
                source::GCS_HMAC_ID_ENV => "GOOG1EKEY",
                source::GCS_HMAC_SECRET_ENV => "gcs-secret",
                _ => return None,
            };
            Some(v.to_string())
        };
        let names = |m: BTreeMap<String, String>| m.into_keys().collect::<Vec<_>>();
        assert_eq!(
            names(copier_secrets_from("hf", source::Provider::S3, false, env)),
            [
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_SESSION_TOKEN",
                "HF_TOKEN"
            ]
        );
        assert_eq!(
            names(copier_secrets_from("hf", source::Provider::Gcs, false, env)),
            [
                source::GCS_HMAC_ID_ENV,
                source::GCS_HMAC_SECRET_ENV,
                "HF_TOKEN"
            ]
        );
        assert_eq!(
            names(copier_secrets_from("hf", source::Provider::Gcs, true, env)),
            ["HF_TOKEN"]
        );
        // An HMAC key found under the AWS names reaches the copiers under gcloud's.
        let aws_names = |k: &str| match k {
            "AWS_ACCESS_KEY_ID" => Some("GOOG1EKEY".to_string()),
            "AWS_SECRET_ACCESS_KEY" => Some("gcs-secret".to_string()),
            _ => None,
        };
        let m = copier_secrets_from("hf", source::Provider::Gcs, false, aws_names);
        assert_eq!(m[source::GCS_HMAC_ID_ENV], "GOOG1EKEY");
        assert!(!m.contains_key("AWS_ACCESS_KEY_ID"));
    }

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
