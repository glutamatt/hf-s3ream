// hf-s3ream Space — fully client-side. OAuth (Sign in with HF) → call the HF
// Jobs/Buckets API directly (CORS-enabled). AWS keys stay in the browser and go
// only into the Job's encrypted `secrets`.
//
// Run model: launch ONE *planner* job (`--plan`). The planner lists the source
// once, cuts the keyspace into ranges, and spawns a copier job per range — ALL
// orchestration happens in the planner. The Space only OBSERVES: it follows the
// planner's log for RANGE/COPIER/PLAN_DONE/VERIFY/PLAN_RESULT, then follows each
// discovered copier's log for LISTING/PROGRESS/DONE to draw the aggregate graph.
import {
  oauthLoginUrl, oauthHandleRedirectIfPresent,
  runJob as hubRunJob, streamJobLogs, getJob,
} from "https://esm.sh/@huggingface/hub@2";

const HF = "https://huggingface.co";
// Released image the planner and copiers run. Bump alongside each vX.Y.Z tag.
const IMAGE = "ghcr.io/glutamatt/hf-s3ream:v0.3.21";
const RUST_LOG = "hf_s3ream=info,xet_data=warn,xet_client=warn";
const PART_BYTES = 16 * 1024 * 1024;
// The dry-run only lists metadata: a normal bucket finishes in seconds. The
// Job stops listing by itself after DRY_RUN_LIST_S and sizes the copy from
// what it listed (`--dry-run-max-secs`; the planner then lists the whole
// source). The Job's timeout leaves room for scheduling, the image pull and
// the bucket check around that; billed per started minute.
const DRY_RUN_LIST_S = 120;
const DRY_RUN_TIMEOUT_S = 300;
// The planner staggers its own copier launches; the Space no longer launches
// shards, so no wave logic here.

let token = null;
let tokenExpiresAt = null; // ms since epoch, from the sign-in result
let userNs = null;

const $ = (id) => document.getElementById(id);
const show = (id) => $(id).classList.remove("hidden");
const hide = (id) => $(id).classList.add("hidden");

// ---------- the address of a copy ----------
// ?run=<namespace>/<planner Job id> names the copy on the page: the same
// reference as `hf s3ream attach`. Reload the page, or open the link later, and
// the page follows that copy again (HF Jobs keeps the logs about 30 days).
// The Space runs in an iframe of the HF page. That page gives its query to the
// Space on the first load only, and changes its own address when the Space
// asks with postMessage. Each change adds an entry to the history, and Back
// does not tell the Space (measured 2026-12-02): so the page asks only once,
// when it starts a copy.
const JOB_ID_RE = /^[0-9a-f]{24}$/;
const NAMESPACE_RE = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;
// {ns, id} of a reference, or null.
function parseRunRef(ref) {
  const [ns, id, more] = String(ref).split("/");
  return more === undefined && NAMESPACE_RE.test(ns || "") && JOB_ID_RE.test(id || "") ? { ns, id } : null;
}
// The address of the Space (path and query), without the parameters in
// `drop`, with `add` ("key=value") at the end. The parameters HF puts in the
// address of a private Space stay.
function spaceAddress(drop, add = "") {
  const q = new URLSearchParams(location.search);
  for (const k of drop) q.delete(k);
  const all = [q.toString(), add].filter(Boolean).join("&");
  return location.pathname + (all ? `?${all}` : "");
}
// The copy the page shows, in the address of the Space; `announce`: also in
// the address of the HF page around it.
function setRunAddress(ref, announce) {
  history.replaceState(null, "", spaceAddress(["run", "code", "state"], `run=${ref}`));
  if (announce && window.parent !== window) window.parent.postMessage({ queryString: `run=${ref}` }, HF);
}

// ---------- auth ----------
// The copy named by the address, until the sign-in: the sign-in leaves the
// page, and the reference comes back in the OAuth state.
let signinRunRef = null;
async function init() {
  // ?demo=1 → drive the live view with synthetic data through the real code
  // paths (chart, tiles, range map). For UI work without launching jobs.
  const query = new URLSearchParams(location.search);
  if (query.has("demo")) return startDemo();
  let res = null;
  try { res = await oauthHandleRedirectIfPresent(); } catch (e) { console.warn(e); }
  if (res && res.accessToken) {
    token = res.accessToken;
    const exp = new Date(res.accessTokenExpiresAt).getTime();
    tokenExpiresAt = Number.isFinite(exp) ? exp : null;
    const u = res.userInfo || {};
    userNs = u.preferred_username || u.name || u.sub;
    $("who-name").textContent = userNs;
    if (u.picture) $("who-pic").src = u.picture;
    show("who"); show("form");
    $("dst").value = userNs ? `${userNs}/s3ream` : "";
    readAccount();
    // The address still holds the OAuth code: attachRun puts back the copy.
    history.replaceState(null, "", spaceAddress(["code", "state", "run"]));
    if (res.state) attachRun(res.state);
  } else {
    signinRunRef = query.get("run");
    if (signinRunRef) {
      $("signin-run").textContent = `Sign in to follow the copy ${signinRunRef}.`;
      show("signin-run");
    }
    show("signin");
  }
}
// The page comes back to its own address, without `run`: the copy to show
// travels in the OAuth state.
$("login").onclick = async () => {
  window.location.href = await oauthLoginUrl({
    redirectUrl: location.origin + spaceAddress(["run"]),
    state: signinRunRef || undefined,
  });
};
$("logout").onclick = (e) => {
  e.preventDefault();
  try { localStorage.clear(); sessionStorage.clear(); } catch {}
  window.location.href = window.location.origin + window.location.pathname;
};

// The sign-in token is the HF_TOKEN of every Job: the planner and its copiers
// use it until the planner ends. It expires a fixed time after sign-in
// (hf_oauth_expiration_minutes in README.md), not after Run. The page keeps it
// in memory only — a reload shows the sign-in button again — so the expiry
// read at sign-in is the one that applies. A Job that could outlive the token
// is not launched: past the expiry, the planner can no longer watch or
// respawn its copiers, and the copiers can no longer write to the bucket.
const TOKEN_MARGIN_S = 3600; // spare life past the Job timeout
// True when the token outlives a Job of `timeoutSeconds` plus the margin.
// Otherwise says why in #form-msg: `what` names the Job, `alt` is a second
// way out besides a new sign-in.
function tokenOutlives(timeoutSeconds, what, alt = "") {
  if (tokenExpiresAt == null) return true;
  const leftS = (tokenExpiresAt - Date.now()) / 1000;
  if (leftS >= timeoutSeconds + TOKEN_MARGIN_S) return true;
  $("form-msg").textContent = leftS > 0
    ? `Your Hugging Face sign-in expires in ${fmtDur(leftS)}. The Jobs use it until they end, and ${what} ` +
      `can run for up to ${fmtDur(timeoutSeconds)}, plus ${fmtDur(TOKEN_MARGIN_S)} of margin. ` +
      `Sign out (top right) and sign in again${alt ? `, or ${alt}` : ""}.`
    : "Your Hugging Face sign-in has expired. Sign out (top right) and sign in again.";
  $("form-msg").className = "msg err";
  return false;
}
const SHORTER_TIMEOUT = "set a shorter “Planner timeout” under Advanced";

// Jobs need a positive credit balance. whoami-v2 says whether the account can
// pay (no balance figure is exposed): true / false, or null when unknown —
// unknown never blocks. Read again before each launch, so credits added in
// another tab count without a new sign-in.
let canPay = null;
async function readAccount() {
  try {
    const r = await hf("/api/whoami-v2");
    if (!r.ok) return;
    const w = await r.json();
    if (typeof w.canPay === "boolean") canPay = w.canPay;
  } catch { /* unknown stays null */ }
}
// True unless the account is known to be unable to pay; then says so in #form-msg.
async function accountCanRunJobs() {
  await readAccount();
  if (canPay !== false) return true;
  $("form-msg").innerHTML = `Your account cannot run Jobs yet: Jobs need a positive credit balance. ` +
    `<a href="${HF}/settings/billing" target="_blank" rel="noopener">Add credits</a>, then try again.`;
  $("form-msg").className = "msg err";
  return false;
}

// ---------- HF API helpers ----------
async function hf(path, opts = {}) {
  return fetch(`${HF}${path}`, {
    ...opts,
    headers: { Authorization: `Bearer ${token}`, ...(opts.headers || {}) },
  });
}

function splitBucketDestination(dst) {
  const value = dst.trim();
  if (value.startsWith("hf://") && !value.startsWith("hf://buckets/")) {
    throw new Error("destination HF URI must use the buckets/ type");
  }
  const isUri = value.startsWith("hf://buckets/");
  const parts = (isUri ? value.slice("hf://buckets/".length) : value).replace(/^\/+|\/+$/g, "").split("/");
  if (!isUri && parts.length === 1 && parts[0]) return [userNs, parts[0]];
  if (parts.length < 2 || !parts[0] || !parts[1] || parts[0].includes("@") || parts[1].includes("@")) {
    throw new Error("destination must be org/name or hf://buckets/org/name[/path]");
  }
  if (!isUri && parts.length > 2) throw new Error("destination prefixes require an hf://buckets/ URI");
  if (parts.slice(2).some((part) => !part)) throw new Error("destination path must not contain empty segments");
  return [parts[0], parts[1]];
}

// A missing destination bucket is created private: the source may be private
// data, and the Hub creates a bucket public when `private` is not sent. An
// existing bucket keeps its visibility; we read it only to show it.
async function ensureBucket(dst) {
  let ns, name;
  try {
    [ns, name] = splitBucketDestination(dst);
  } catch (e) {
    return { ok: false, error: e.message };
  }
  const r = await hf(`/api/buckets/${ns}/${name}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ private: true }),
  });
  if (r.ok) return { ok: true, created: true, private: true };
  if (r.status === 409) return { ok: true, created: false, private: await bucketIsPrivate(ns, name) };
  const body = await r.text();
  return { ok: false, error: `HTTP ${r.status}: ${body.slice(0, 200)}` };
}

// true / false, or null when the visibility could not be read.
async function bucketIsPrivate(ns, name) {
  try {
    const r = await hf(`/api/buckets/${ns}/${name}`);
    if (!r.ok) return null;
    const info = await r.json();
    return typeof info.private === "boolean" ? info.private : null;
  } catch {
    return null;
  }
}

function bucketCheckText(dst, b) {
  if (b.created) return `bucket <b>${dst}</b> created, <b>private</b> — write OK`;
  const visibility =
    b.private === true ? ", private"
    : b.private === false ? ", <b>public</b> (anyone can read the copied files)"
    : "";
  return `bucket <b>${dst}</b> exists${visibility} — write OK`;
}

function toSeconds(t) {
  const m = String(t).trim().match(/^([\d.]+)\s*([smhd])?$/);
  if (!m) return 12 * 3600;
  return Math.round(parseFloat(m[1]) * { s: 1, m: 60, h: 3600, d: 86400 }[m[2] || "s"]);
}

// ---------- source access mode ----------
// "Public bucket": the Jobs read S3 anonymously (`--no-sign-request`, as in
// aws-cli) and no AWS credential is sent at all. The switch is the single
// source of truth; this projects it onto the form — the .cred inputs (access
// key, secret, session token) are disabled, so they leave the tab order and
// are never read, and `#form.public` drives the dimmed look, the hint and the
// withdrawn required markers.
const publicSource = () => $("public").checked;
function applySourceMode() {
  const on = publicSource();
  $("form").classList.toggle("public", on);
  for (const el of document.querySelectorAll(".cred input")) el.disabled = on;
}
$("public").addEventListener("change", () => {
  applySourceMode();
  // The pre-flight message described the form as it was — notably the "keys
  // are required" one this switch answers — so it no longer applies.
  $("form-msg").textContent = ""; $("form-msg").className = "msg";
});
// Browsers restore form-control state across a soft reload: project it once
// at load so the switch and the fields never disagree.
applySourceMode();

// ---------- source service ----------
// The source scheme picks the service, as in the binary (src/source.rs):
// s3:// is S3, gs:// is Google Cloud Storage, read through its S3-compatible
// API with an HMAC key. `#form.gcs` swaps the credential labels and hides the
// AWS-only fields (style.css); the two key inputs stay the same.
const isGcs = (src) => /^gs:\/\//.test(src.trim());
const gcsSource = () => isGcs($("src").value);
const sourceName = (src) => (isGcs(src) ? "Cloud Storage" : "S3");
// gcloud's env vars for the HMAC key (properties storage/gs_xml_*).
const GCS_HMAC_ID = "CLOUDSDK_STORAGE_GS_XML_ACCESS_KEY_ID";
const GCS_HMAC_SECRET = "CLOUDSDK_STORAGE_GS_XML_SECRET_ACCESS_KEY";
function applySourceService() { $("form").classList.toggle("gcs", gcsSource()); }
$("src").addEventListener("input", applySourceService);
applySourceService();

// A plan is for the source, the access mode and the keys it was checked with.
// Change any of them and Run waits for a new Analyze: a Run must never send
// the keys of one service to the other (s3:// analyzed, then gs:// typed).
// `planInputs` counts the changes: an Analyze or a Run that started before
// one ends without using its result.
let planInputs = 0;
const INPUTS_CHANGED = "the source, the access mode or the keys changed meanwhile — run Analyze again";
function planOutdated() { planInputs++; lastPlan = null; $("run").disabled = true; }
for (const id of ["src", "public", "ak", "sk", "st"]) {
  $(id).addEventListener(id === "public" ? "change" : "input", planOutdated);
}

// Launch one Job via @huggingface/hub. `extra` = extra hf-s3ream args.
// Returns {id, createdAt}: the Job id, and its creation in ms (null if unknown).
async function runJob({ src, dst, extra = [], flavor, timeoutSeconds, secrets, labels, dryRun = false }) {
  const command = ["hf-s3ream", src, dst, ...extra];
  if (dryRun) command.push("--dry-run");
  // Public source: read S3 unsigned. Goes on the command line, not in the
  // environment, so the mode is legible on the Job's page; the planner
  // forwards it to every copier it spawns.
  if (publicSource()) command.push("--no-sign-request");
  // Only pin AWS_REGION when the user typed one; otherwise the Job auto-detects
  // the bucket's region (HeadBucket, see detect_bucket_region in src/sync.rs).
  // The planner forwards the resolved region to its copiers via --aws-region.
  const environment = { RUST_LOG };
  const region = $("region").value.trim();
  if (region && !isGcs(src)) environment.AWS_REGION = region;
  const job = await hubRunJob({
    accessToken: token,
    namespace: userNs,
    dockerImage: IMAGE,
    command,
    environment,
    secrets,
    flavor,
    timeoutSeconds,
    labels,
  });
  return { id: job.id || job._id || job.jobId, createdAt: Date.parse(job.createdAt) || null };
}

// Job secrets: the HF token always; the source credentials only when the
// source is read with them — a public source sends none. A gs:// source (the
// `src` the Job reads) sends its HMAC key under gcloud's names, the ones the
// binary reads.
function collectSecrets(src) {
  const s = { HF_TOKEN: token };
  if (publicSource()) return s;
  if (isGcs(src)) {
    s[GCS_HMAC_ID] = $("ak").value.trim();
    s[GCS_HMAC_SECRET] = $("sk").value.trim();
    return s;
  }
  s.AWS_ACCESS_KEY_ID = $("ak").value.trim();
  s.AWS_SECRET_ACCESS_KEY = $("sk").value.trim();
  if ($("st").value.trim()) s.AWS_SESSION_TOKEN = $("st").value.trim();
  return s;
}

// Job stages that never change again.
const TERMINAL = ["COMPLETED", "ERROR", "CANCELED", "DELETED"];

async function jobStage(ns, id) {
  try {
    const j = await getJob({ accessToken: token, namespace: ns, jobId: id });
    return (j.status && j.status.stage) || j.stage || null;
  } catch { return null; }
}

async function cancelJob(ns, id) {
  try {
    await fetch(`${HF}/api/jobs/${encodeURIComponent(ns)}/${id}/cancel`, {
      method: "POST", headers: { Authorization: `Bearer ${token}` },
    });
  } catch (e) { console.warn("cancelJob failed", e); }
}

// Follow a Job's logs via @huggingface/hub's streamJobLogs async generator (it
// unwraps the SSE envelope and yields {message, timestamp}). The stream starts
// from the first line of the log, and `onLine(message, ms)` gets the time the
// log gives the line. Reconnect until a terminal stage (covers "logs not ready
// just after submit" + dropped streams); a reconnect replays the log from the
// start. `ended`: the Job's terminal stage, when already known — then a
// stream read to its end is the whole log, with no stage check after it.
// `signal` (an AbortSignal) stops the follow, and closes its stream.
async function followJob(ns, id, onLine, { signal, ended } = {}) {
  const fetchJob = signal ? (url, init) => fetch(url, { ...init, signal }) : undefined;
  for (let attempt = 0; attempt < 100000; attempt++) {
    if (signal && signal.aborted) return "ABORTED";
    let dropped = false;
    try {
      for await (const ev of streamJobLogs({ accessToken: token, namespace: ns, jobId: id, fetch: fetchJob })) {
        if (signal && signal.aborted) return "ABORTED";
        // The /logs SSE emits a synthetic "===== Job started" banner + an empty
        // line IMMEDIATELY — even while the job is still SCHEDULING. The python
        // client filters it (hf_api.fetch_job_logs); the JS SDK does not. Skip
        // it so "a line arrived" reliably means "the container is running"
        // (followCopier promotes scheduling→running on the first line).
        if (!ev.message || ev.message.startsWith("===== Job started")) continue;
        const ms = ev.timestamp instanceof Date ? ev.timestamp.getTime() : NaN;
        onLine(ev.message, Number.isFinite(ms) ? ms : Date.now());
      }
    } catch (e) { dropped = true; }
    if (signal && signal.aborted) return "ABORTED";
    // A Job that has ended: a stream read to its end was the whole log; a
    // dropped one is read again, a few times.
    const st = ended || await jobStage(ns, id);
    if (st && TERMINAL.includes(st) && (!dropped || attempt >= 3)) return st;
    await new Promise((r) => setTimeout(r, 2000));
  }
  return await jobStage(ns, id);
}

// A marker line's JSON object (`PROGRESS {...}`), each value of the type the
// page expects. A copy opened from its address may be anyone's Job, and the
// values of its log go into the page: numbers stay finite numbers, booleans
// and null stay; the strings named in `strings` stay strings; anything else
// is dropped.
function marker(line, strings = []) {
  const o = JSON.parse(line.slice(line.indexOf(" ") + 1));
  const out = {};
  for (const [k, v] of Object.entries(o && typeof o === "object" ? o : {})) {
    if ((typeof v === "number" && Number.isFinite(v)) || typeof v === "boolean" || v === null) out[k] = v;
    else if (typeof v === "string" && strings.includes(k)) out[k] = v;
  }
  return out;
}

// ---------- formatting ----------
function fmtMMSS(s) { s = Math.max(0, Math.round(s)); return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`; }
// Auto-scaled data size (950 MiB / 128.1 GiB / 3.7 PiB) — delegates to
// fmtData (defined below) so multi-TiB totals never print as "25414.7 GiB".
function fmtSize(bytes) { return fmtData(bytes); }

// ---------- dry-run countdown ----------
let dryTimer = null;
function startDryCountdown(seconds) {
  stopDryCountdown();
  const deadline = performance.now() + seconds * 1000;
  const el = $("dry-timer");
  const tick = () => {
    const left = (deadline - performance.now()) / 1000;
    el.textContent = left > 0 ? `max remaining ~${fmtMMSS(left)}` : "max time reached — wrapping up…";
  };
  el.classList.remove("hidden"); tick();
  dryTimer = setInterval(tick, 1000);
}
function stopDryCountdown() {
  if (dryTimer) { clearInterval(dryTimer); dryTimer = null; }
  $("dry-timer").classList.add("hidden");
}

// ---------- the plan ----------
// The dry-run prints the plan it proposes (DRYRUN_PLAN, src/reco.rs): copier
// flavor, range size, copiers at once, planner timeout, and what the copy
// should take and cost. The sizing ships with the image it sizes, so the
// Space and the `hf s3ream` CLI always propose the same plan; this page only
// shows it. `partial`: the listing was cut short (DRY_RUN_LIST_S), the size
// of the copy is unknown, and min_* give the figures for the listed part.
// The planner runs on cheap cpu-basic: it only lists and orchestrates.
const PLANNER_FLAVOR = "cpu-basic";
function fmtEstimate(usd) { return usd < 1 ? `$${usd.toFixed(2)}` : `$${usd.toFixed(usd < 20 ? 1 : 0)}`; }
function fmtWall(s) { return s < 90 ? `${Math.ceil(s)}s` : s < 5400 ? `${Math.ceil(s / 60)} min` : `${(s / 3600).toFixed(1)}h`; }
function applyPlan(p) {
  $("flavor").value = p.copier_flavor;
  $("rangegib").value = p.range_gib;
  $("inflight").value = p.max_inflight;
  $("timeout").value = `${Math.ceil(p.timeout_s / 3600)}h`;
  // Warn now when the sign-in would not last that long; Run checks again.
  tokenOutlives(p.timeout_s, "the copy", SHORTER_TIMEOUT);
}
// The settings under Advanced are still the plan proposed: its estimate holds.
// (The timeout changes neither the time nor the cost of the copy.)
function settingsArePlan(p, flavor, rangeGib, inflight) {
  return p.copier_flavor === flavor && p.range_gib === rangeGib && p.max_inflight === inflight;
}

// Stat cells [label, value, sub?] for a .band container.
function statCells(cells) {
  return cells.map(([k, v, sub]) =>
    `<div class="stat"><span class="k">${k}</span><span class="v">${v}</span>${sub ? `<span class="s">${sub}</span>` : ""}</div>`).join("");
}
// Flavor names short enough for a stat cell.
const FLAVOR_SHORT = { "cpu-performance": "cpu-perf" };
const flavorShort = (f) => FLAVOR_SHORT[f] || f;

function checkLine(state, text) {
  const cls = state === "ok" ? "ok" : state === "err" ? "err" : "run";
  const sym = state === "ok" ? "✓" : state === "err" ? "✗" : "…";
  return `<div class="check"><span class="dot ${cls}">${sym}</span><span>${text}</span></div>`;
}

// {src, plan} of the last Analyze: the Run shows the plan's estimate while the
// settings under Advanced are still that plan.
let lastPlan = null;

// The root cause of a Job's error, short (`: NoSuchBucket: The specified bucket
// does not exist`), or "" when the log had none. An AWS error shows as
// `Error { code: "…", message: "…", … }`.
function failureCause(lines) {
  if (!lines || !lines.length) return "";
  const root = lines[lines.length - 1];
  const m = root.match(/code: "([^"]+)", message: "([^"]*)"/);
  const text = m ? `${m[1]}: ${m[2]}` : root;
  return `: <b>${text.replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" })[c])}</b>`;
}

// A missing source bucket also fails the region probe: the name is the problem.
function noSuchBucket(lines) { return !!lines && lines.some((l) => l.startsWith("NoSuchBucket")); }

// Why a dry-run came back without stats, for the access mode it was launched
// with (`anon`). A region probe that came back empty means the Job assumed
// us-east-1, and on a bucket that lives elsewhere every list call then fails:
// the fix is the "AWS region" field under Advanced, so name it instead of
// sending people back to their keys.
// A gs:// source: the binary says why in Cloud Storage terms, in the first
// line of its error, which then starts with "Cloud Storage " (src/source.rs);
// else the key is the usual suspect.
function gcsFailureHint(lines, anon) {
  if (lines && lines.length > 1 && lines[0].startsWith("Cloud Storage ")) return lines[0].replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" })[c]);
  return anon ? "the bucket must allow anonymous reads" : "check the HMAC key";
}

function s3FailureHint(anon, regionFallback) {
  if (regionFallback) {
    return "region could not be auto-detected, so us-east-1 was assumed — set “AWS region” under Advanced if the bucket lives elsewhere" +
      (anon ? "; the bucket must also allow anonymous reads" : "; otherwise check keys");
  }
  return anon
    ? "the bucket must allow anonymous reads; check the region"
    : "check keys/region; VPC-locked buckets are unreachable from HF Jobs";
}

$("analyze").onclick = async () => {
  const gen = planInputs;
  const src = $("src").value.trim();
  const dst = $("dst").value.trim();
  $("form-msg").textContent = "";
  if (!/^(s3|gs):\/\//.test(src)) return (($("form-msg").textContent = "source must be s3://bucket/prefix/ or gs://bucket/prefix/"), ($("form-msg").className = "msg err"));
  const keys = isGcs(src) ? "HMAC access ID + secret are" : "AWS access key + secret are";
  if (!publicSource() && (!$("ak").value.trim() || !$("sk").value.trim())) return (($("form-msg").textContent = `${keys} required — or switch on “Public bucket” for a source that allows anonymous reads`), ($("form-msg").className = "msg err"));
  if (!tokenOutlives(DRY_RUN_TIMEOUT_S, "the dry-run")) return;
  if (!(await accountCanRunJobs())) return;

  show("analysis"); hide("live"); $("stats").classList.add("hidden"); $("stats").classList.remove("cols-3"); $("reco").classList.add("hidden");
  stopDryCountdown();
  const checks = $("checks");
  const lines = {
    bucket: checkLine("run", "creating / checking destination bucket…"),
    billing: canPay ? checkLine("ok", `billing — Jobs run on <b>${userNs}</b>'s account, billed per started minute`) : "",
    job: checkLine("run", `launching dry-run (${publicSource() ? "anonymous " : ""}${sourceName(src)} read${isGcs(src) ? "" : " + region"} + size)…`),
  };
  const render = () => (checks.innerHTML = lines.bucket + lines.billing + lines.job);
  render();
  $("analyze").disabled = true; $("run").disabled = true;

  // 1. bucket
  const b = await ensureBucket(dst);
  lines.bucket = b.ok ? checkLine("ok", bucketCheckText(dst, b)) : checkLine("err", `bucket: ${b.error}`);
  render();
  if (!b.ok) { $("analyze").disabled = false; return; }

  // 2. dry-run job → DRYRUN_STATS / DRYRUN_BUCKET / LISTING progress
  let stats = null, plan = null, bucketOk = null, regionFallback = false, errLines = null;
  // The switch stays live while the dry-run runs (up to the full timeout), so
  // remember the mode this run was launched with: the failure hint must
  // describe the run that happened, not the switch as it is now. Read in the
  // same synchronous step as collectSecrets() and runJob() just below.
  const anon = publicSource();
  if (gen !== planInputs) {
    lines.job = checkLine("err", INPUTS_CHANGED); render();
    $("analyze").disabled = false; return;
  }
  try {
    const { id } = await runJob({
      src, dst, extra: ["--dry-run-max-secs", String(DRY_RUN_LIST_S)], flavor: "cpu-basic",
      timeoutSeconds: DRY_RUN_TIMEOUT_S, secrets: collectSecrets(src), dryRun: true,
    });
    lines.job = checkLine("run", `dry-run job <code>${id}</code> starting…`); render();
    const follow_ = new AbortController();
    let running = false;
    const follow = followJob(userNs, id, (line) => {
      // The listing budget starts with the container: count down from its first line.
      if (!running) {
        running = true; startDryCountdown(DRY_RUN_LIST_S);
        lines.job = checkLine("run", `dry-run job <code>${id}</code> running…`); render();
      }
      if (line.startsWith("DRYRUN_STATS ")) { try { stats = JSON.parse(line.slice(13)); } catch {} }
      else if (line.startsWith("DRYRUN_PLAN ")) { try { plan = JSON.parse(line.slice(12)); } catch {} }
      else if (line.startsWith("DRYRUN_BUCKET ")) bucketOk = line.slice(14).trim() === "ok";
      // The Job's own region warning — the `warn!` in resolve_region()
      // (src/sync.rs) — matched as a plain log line like `back-pressure` in
      // the planner follow: the HeadBucket probe named no region (the bucket
      // does not exist, or S3 was unreachable) and us-east-1 was assumed. Kept
      // to explain a listing failure.
      else if (line.includes("could not auto-detect region")) regionFallback = true;
      // The Job's own error, as anyhow prints it: `Error: …`, then numbered
      // causes, the root cause last. Kept to say why the source is unreadable.
      else if (line.startsWith("Error: ")) errLines = [line.slice(7)];
      else if (errLines && /^\s+\d+: /.test(line)) errLines.push(line.replace(/^\s+\d+: /, ""));
      else if (line.startsWith("LISTING ")) {
        let l = null;
        try { l = JSON.parse(line.slice(8)); } catch {}
        if (l && !l.done) {
          const sz = l.bytes ? ` · <b>${fmtSize(l.bytes)}</b> so far` : "";
          lines.job = checkLine("run", `listing… <b>${(l.listed || 0).toLocaleString()}</b> objects scanned${sz}`); render();
        }
      }
    }, { signal: follow_.signal });
    // The Job stops its own listing after DRY_RUN_LIST_S; this is the net for
    // a Job that never gets that far (stuck scheduling, S3 hanging).
    const deadline = new Promise((res) => setTimeout(res, DRY_RUN_TIMEOUT_S * 1000, "deadline"));
    const winner = await Promise.race([follow.then(() => "done"), deadline]);
    if (winner === "deadline" && !plan) { follow_.abort(); await cancelJob(userNs, id); }
    stopDryCountdown();
  } catch (e) {
    stopDryCountdown();
    lines.job = checkLine("err", `dry-run failed: ${e.message}`); render();
    $("analyze").disabled = false; return;
  }

  if (!stats || !plan) {
    lines.job = checkLine("err", stats
      ? `the image ${IMAGE} prints no plan (DRYRUN_PLAN): it is older than this page`
      : `dry-run returned no stats — ${sourceName(src)} access failed${failureCause(errLines)} (${isGcs(src) ? gcsFailureHint(errLines, anon) : noSuchBucket(errLines) ? "check the bucket name" : s3FailureHint(anon, regionFallback)}).`);
    render();
    $("analyze").disabled = false; return;
  }
  // The form changed during the dry-run: its result is not for these inputs.
  if (gen !== planInputs) {
    lines.job = checkLine("err", INPUTS_CHANGED); render();
    $("analyze").disabled = false; return;
  }
  lines.job = plan.partial
    ? checkLine("ok", `${sourceName(src)} read OK — listed <b>${stats.count.toLocaleString()}+</b> objects in ${DRY_RUN_LIST_S / 60} min, then stopped: the planner lists the rest`)
    : checkLine("ok", `${sourceName(src)} read OK — listed <b>${stats.count.toLocaleString()}</b> objects`);
  render();
  showPlan(stats, plan, src, bucketOk);
  $("analyze").disabled = false; $("run").disabled = false;
};

// The sized source and the plan proposed for it: the dry-run's DRYRUN_STATS
// and DRYRUN_PLAN. `bucketOk` false = the write-token check failed inside the Job.
function showPlan(stats, p, src, bucketOk) {
  applyPlan(p);
  if (stats.region && !isGcs(src) && !$("region").value.trim()) $("region").value = stats.region;
  lastPlan = { src, plan: p };
  const more = p.partial ? "+" : "";
  $("stats").innerHTML = statCells([
    ["Files", `${stats.count.toLocaleString()}${more}`, p.partial ? "listing not finished" : ""],
    ["Size", `${fmtSize(stats.total_bytes)}${more}`],
    ["Avg file", stats.count ? fmtSize(stats.total_bytes / stats.count) : "—", `median ${fmtSize(stats.median)}`],
    ["Limited by", p.commit_bound ? "commits" : "bandwidth"],
  ]);
  $("stats").classList.remove("hidden");

  const why = p.commit_bound
    ? `<b>Commit-bound:</b> the destination registers ~1k files/s per repo, so extra copiers or a faster NIC wouldn't finish sooner.`
    : p.copier_flavor === "cpu-performance"
      ? `~1.3 GiB/s per copier on ${p.copier_flavor}: the fastest <i>and</i> the cheapest per TiB.`
      : `A copy this small is startup-dominated: a pricier flavor wouldn't finish sooner.`;
  const price = p.copier_usd_hr != null ? `$${p.copier_usd_hr.toFixed(2)} / h` : "";
  const hours = Math.ceil(p.timeout_s / 3600);
  const bmsg = bucketOk === false ? ` <span class="dot err">✗ bucket write-token failed inside the job</span>` : "";
  const band = p.partial
    ? [
      ["Copiers", `${p.min_copiers.toLocaleString()}+`, `${p.range_gib} GiB each`],
      ["Flavor", flavorShort(p.copier_flavor), price],
      ["Time", `> ${fmtWall(p.min_wall_s)}`, `${p.max_inflight} at once`],
      ["Cost", `> ${fmtEstimate(p.min_usd)}`, "for the part listed"],
    ]
    : [
      ["Copiers", p.copiers.toLocaleString(), `${p.range_gib} GiB each`],
      ["Flavor", flavorShort(p.copier_flavor), price],
      ["Time", `≈ ${fmtWall(p.wall_s)}`, `${p.max_inflight} at once`],
      ["Cost", `≈ ${fmtEstimate(p.usd)}`, "on your account"],
    ];
  const note = p.partial
    ? `<b>Very large bucket.</b> The dry-run stopped listing after ${DRY_RUN_LIST_S / 60} min; the planner lists the whole source itself. ` +
      `Time and cost grow with the part not listed yet: the figures above are for the part listed. ${why} ` +
      `Planner timeout ${hours}h: it stays alive until every copier finishes, so raise it under “Advanced” if the copy may take longer.${bmsg}`
    : `${why} Jobs are billed per started minute; the estimate counts that and the planner. ` +
      `Planner timeout ${hours}h. Adjust under “Advanced”, then Run.${bmsg}`;
  $("reco").innerHTML = `<h2>Plan</h2><div class="band">${statCells(band)}</div>` +
    `<p class="plan-note">${note}</p>` +
    `<p id="plan-changed" class="plan-note hidden">Changed by hand under “Advanced”: no estimate for this plan.</p>`;
  $("reco").classList.remove("hidden");
  planChanged();
}
// Say when the settings under Advanced no longer are the plan shown.
function planChanged() {
  const el = $("plan-changed");
  if (!el || !lastPlan) return;
  const same = settingsArePlan(lastPlan.plan, $("flavor").value, parseInt($("rangegib").value, 10), parseInt($("inflight").value, 10));
  el.classList.toggle("hidden", same);
}
for (const id of ["flavor", "rangegib", "inflight"]) $(id).addEventListener("input", planChanged);

// ---------- Run: one planner → observe ----------
const series = [];              // aggregate samples {t, s3, hf, cr}
const copierState = {};         // copier job_id -> live state (see followCopier)
const ranges = {};              // range idx -> {idx, files, bytes, jobId, attempts}
let runDone = false;            // PLAN_RESULT landed — live view is terminal
let verifyResult = null;        // the VERIFY line: the planner's destination check
let hasHf = false;              // any copier emitted hf_mibps_5s (new image)
let hasCommit = false;          // any copier emitted `committed` (newer image)
let planTotalFiles = 0, planTotalBytes = 0, rangesCut = 0, planDone = false;
let planText = "", pausedNote = "";
// The run's clock, in ms since the epoch, as the Hub gives it: the planner
// Job's creation, then the time of its last line. A copy opened from its link
// shows the same times as one followed from its start.
let runStartEpoch = 0;  // the planner Job's creation: the origin of every duration
let runEndEpoch = 0;    // the end of the run (freezes the clock); 0 while it runs
let lastLogEpoch = 0;   // the time of the newest log line of the run
let peakSpeed = 0;      // max aggregate S3 rate of the run, MiB/s (from the chart)
let peakCrate = 0;      // max aggregate commit rate of the run, files/s (from the chart)
let lastCommitted = 0, lastCommitMs = 0; // when the committed count last grew (page time)
let runNs = null;       // the namespace of the run's Jobs
let plannerId = null, plannerStage = null;
let planResult = null, planResultEpoch = 0; // the PLAN_RESULT line and its time
// Aborts the follows of the run shown, and closes their streams, when the
// page shows another one.
let runAbort = new AbortController();
// Ranges already counted. followJob reconnects when the log stream drops, and
// the stream then replays from the start: without this, every RANGE line of a
// long plan would count twice.
const rangesSeen = new Set();
let runFlavor = "";     // copier flavor of this run
let runDst = "";        // destination of this run (the banner links to the bucket)
let runSrc = "";        // source of this run (S3 or Cloud Storage, in the labels)
let runEstimate = null; // {usd, usdNum} of the launched plan; null when there is none (see Run)
// The person's pick on the Bytes/s ↔ Files/s switch; null = follow the regime.
let metricChoice = null;

// Status kicker in the hero ("Ready" → "Copying…" → "Done").
function setKicker(t) { const el = $("kicker"); if (el) el.textContent = t; }

function renderPlan() { $("plan-status").innerHTML = planText + (pausedNote ? ` <span class="paused">${pausedNote}</span>` : ""); }
function setPlan(html) { planText = html; renderPlan(); }

// Compact data sizes with an auto unit (12 KiB / 950 MiB / 128.1 GiB / 3.7 PiB)
// so petabyte-scale runs never blow out their stat cell.
function fmtData(bytes) {
  if (bytes < 2 ** 20) return `${Math.max(bytes > 0 ? 1 : 0, Math.round(bytes / 1024))} KiB`;
  const units = ["MiB", "GiB", "TiB", "PiB"];
  let v = bytes / 2 ** 20, i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  return `${v >= 100 ? Math.round(v).toLocaleString() : v.toFixed(1)} ${units[i]}`;
}
// Compact file counts: 1.2M / 180k / 950. Rates reuse it (files/s).
function fmtCount(v) {
  v = Math.max(0, Math.round(v));
  if (v >= 1e6) return `${(v / 1e6).toFixed(v >= 1e7 ? 0 : 1)}M`;
  if (v >= 1e4) return `${Math.round(v / 1e3)}k`;
  if (v >= 1e3) return `${(v / 1e3).toFixed(1)}k`;
  return v.toLocaleString();
}
function fmtDur(s) {
  s = Math.max(0, Math.round(s));
  if (s < 90) return `${s}s`;
  const m = Math.round(s / 60);
  if (m < 90) return `${m}m`;
  return `${Math.floor(m / 60)}h ${String(m % 60).padStart(2, "0")}m`;
}
// Local clock time (14:52) for an epoch in ms.
function fmtClock(ms) { return new Date(ms).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }); }
function fmtUsd(v) {
  if (v === 0) return "$0.00";
  if (v < 0.01) return "< $0.01";
  return v < 1000 ? `$${v.toFixed(2)}` : `$${Math.round(v).toLocaleString()}`;
}

// Byte rates use ONE unit across a readout: GiB/s once the run has peaked past
// 1000 MiB/s, so the figures don't flip units as they move (and never print
// four-digit MiB).
const GIB_FROM_MIBPS = 1000;
function byteUnit() { return peakSpeed >= GIB_FROM_MIBPS ? "GiB/s" : "MiB/s"; }
function fmtRate(mibps, unit = byteUnit()) {
  const v = unit === "GiB/s" ? mibps / 1024 : mibps;
  if (v === 0) return "0";
  return v >= 100 ? Math.round(v).toLocaleString() : v >= 1 ? v.toFixed(1) : v.toFixed(2);
}
// One copier's rate, in the unit that suits it.
function fmtRateAuto(mibps) { const u = mibps >= GIB_FROM_MIBPS ? "GiB/s" : "MiB/s"; return `${fmtRate(mibps, u)} ${u}`; }

// Commit-heavy = an average file of 4 MiB or less: the planner's own
// classifier. Such a copy is paced by commits, so files/s is the figure that
// matters, not bytes/s.
function commitHeavy() { return planTotalFiles > 0 && planTotalBytes / planTotalFiles <= 4 * 2 ** 20; }
function heroMetric() {
  if (metricChoice === "files" && hasCommit) return "files";
  if (metricChoice === "bytes") return "bytes";
  return hasCommit && commitHeavy() ? "files" : "bytes";
}
for (const b of document.querySelectorAll(".seg [data-metric]")) {
  b.addEventListener("click", () => { metricChoice = b.dataset.metric; scheduleRender(); });
}

// The Hub's clock, seen from the page. A log line carries the Hub's time of
// the line, and the page gets it after that time: a line from the future
// means the page's clock is behind, by that much at least.
let clockLagMs = 0;
function noteLogTime(at) {
  if (at > lastLogEpoch) lastLogEpoch = at;
  if (at - Date.now() > clockLagMs) clockLagMs = at - Date.now();
}
const hubNow = () => Date.now() + clockLagMs;
// The run's "now": its end, once known; for a planner that has ended (a copy
// opened after its end, while its logs replay), its last line; else the
// Hub's now.
function runNowEpoch() {
  if (runEndEpoch) return runEndEpoch;
  if (TERMINAL.includes(String(plannerStage).toUpperCase())) return Math.max(lastLogEpoch, runStartEpoch);
  return hubNow();
}
function runElapsedS() {
  if (!runStartEpoch) return 0;
  return Math.max(0, (runNowEpoch() - runStartEpoch) / 1000);
}

// ---------- billing ----------
// What the copy costs, from the account's Jobs usage: one call lists every Job
// of the current billing period, a running one included (listed ~2 s after it
// starts, its cost grows once per minute). Each Job turns its minute at its own
// time, so a read once a minute could lag ~2 minutes behind (seen live: $0.67
// on the page, $1.05 in the API); every 30 s keeps it ~30 s behind at most.
// Needs the read-billing scope.
const BILLING_POLL_MS = 30_000;
const jobCost = {};          // job id -> {minutes, usd, flavor}
let billingState = "off";    // off | pending | ok | unavailable
let billingFinal = false;    // the last read after the run has landed
let billingTimer = null;

async function readBilling() {
  try {
    const r = await hf("/api/settings/billing/usage/jobs");
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    const d = await r.json();
    if (d.hasAccess === false) throw new Error("no access to billing");
    for (const j of (d.usage && d.usage.jobDetails) || []) {
      const usd = (j.totalCostMicroUsd || 0) / 1e6;
      // The list only covers the current period: a Job of last month leaves it
      // on the 1st. Keep the most seen, never let a figure go down.
      const prev = jobCost[j.jobId];
      if (!prev || usd >= prev.usd) jobCost[j.jobId] = { minutes: j.totalMinutes || 0, usd, flavor: j.hardwareFlavor };
    }
    billingState = "ok";
  } catch (e) {
    console.warn("billing:", e.message);
    // Once read, keep the last figures through a failed poll.
    if (billingState !== "ok") { billingState = "unavailable"; stopBilling(); }
  }
  scheduleRender();
}
// At Run the planner is not listed yet (it is still scheduling): read again
// soon after, so the first billed minute shows up early, then once a minute.
const BILLING_EARLY_MS = [15_000, 35_000];
let billingEarly = [];
function startBilling() {
  stopBilling();
  billingState = "pending"; billingFinal = false;
  readBilling();
  billingEarly = BILLING_EARLY_MS.map((ms) => setTimeout(readBilling, ms));
  billingTimer = setInterval(readBilling, BILLING_POLL_MS);
}
function stopBilling() {
  for (const t of billingEarly) clearTimeout(t);
  billingEarly = [];
  if (billingTimer) { clearInterval(billingTimer); billingTimer = null; }
}
// After the run: one read soon, one when the last started minute is billed,
// about a minute after the end. A run that ended earlier than that (opened
// from its link) is read once, final.
const BILLED_AFTER_END_MS = 70_000;
function finishBilling() {
  stopBilling();
  if (demo || billingState === "unavailable" || billingState === "off") return;
  const finalIn = (runEndEpoch || hubNow()) + BILLED_AFTER_END_MS - hubNow();
  if (finalIn <= 0) { billingFinal = true; readBilling(); return; }
  billingEarly = [
    setTimeout(readBilling, Math.min(5_000, finalIn)),
    setTimeout(() => { billingFinal = true; readBilling(); }, finalIn),
  ];
}
// The run's Jobs: the planner and every copier attempt (respawns included).
function runJobIds() { return [plannerId, ...Object.keys(copierState)].filter(Boolean); }
function runCost() {
  let usd = 0, minutes = 0, listed = 0;
  for (const id of runJobIds()) { const c = jobCost[id]; if (c) { usd += c.usd; minutes += c.minutes; listed++; } }
  return { usd, minutes, listed };
}

// ---------- the fleet's rates over time ----------
// The chart comes from the copiers' PROGRESS lines, each placed at the time
// its log gives it, not at the time it reaches the page: a copy opened from
// its link draws the same curve as a copy followed from its start. A copier's
// rate is a step: it holds from one of its lines to the next, and goes to 0
// when the copier ends. The fleet's rate is the sum of the steps, read every
// BUCKET_S seconds from the start of the run.
const BUCKET_S = 5;         // the copiers report every 5 s
const rateSteps = [];       // bucket -> the change of the fleet's rates in it {s3, hf, cr}
const rateLast = {};        // step key (a copier Job id) -> its last step {s3, hf, cr}
let rateEndEpoch = 0;       // the time of the newest step

// The rates of `key` from `epoch` on.
function stepRate(key, epoch, s3, hf, cr) {
  const prev = rateLast[key] || { s3: 0, hf: 0, cr: 0 };
  if (s3 === prev.s3 && hf === prev.hf && cr === prev.cr) return;
  const k = Math.max(0, Math.floor((epoch - runStartEpoch) / 1000 / BUCKET_S));
  const d = rateSteps[k] || (rateSteps[k] = { s3: 0, hf: 0, cr: 0 });
  d.s3 += s3 - prev.s3; d.hf += hf - prev.hf; d.cr += cr - prev.cr;
  rateLast[key] = { s3, hf, cr };
  if (epoch > rateEndEpoch) rateEndEpoch = epoch;
}

// series = the fleet's rates from the start of the run to `endEpoch`, and
// the peaks of the run.
function buildSeries(endEpoch) {
  series.length = 0; peakSpeed = 0; peakCrate = 0;
  const endS = Math.max(0, (endEpoch - runStartEpoch) / 1000);
  let s3 = 0, hf = 0, cr = 0;
  series.push({ t: 0, s3, hf, cr });
  for (let k = 0; k * BUCKET_S < endS; k++) {
    const d = rateSteps[k];
    if (d) { s3 += d.s3; hf += d.hf; cr += d.cr; }
    // Sums of differences: round off the float noise around 0.
    const p = { t: Math.min((k + 1) * BUCKET_S, endS), s3: Math.max(0, s3), hf: Math.max(0, hf), cr: Math.max(0, cr) };
    series.push(p);
    if (p.s3 > peakSpeed) peakSpeed = p.s3;
    if (p.cr > peakCrate) peakCrate = p.cr;
  }
}

// ---------- chart ----------
function chartColors() {
  const css = getComputedStyle(document.documentElement);
  const v = (n, fb) => css.getPropertyValue(n).trim() || fb;
  return {
    line: v("--line", "#ffd21e"), fill: v("--line-fill", "rgba(255,210,30,0.22)"),
    s1: v("--s1", "#b28d00"), s2: v("--s2", "#4a80e8"),
    grid: v("--border", "rgba(245,242,234,0.12)"), muted: v("--muted", "#9b948a"),
    bg: v("--surface", "#14110e"),
  };
}
// Grid step for ~3 lines: 1/2/5 × 10^k.
function niceStep(max) {
  const raw = max / 3, p = 10 ** Math.floor(Math.log10(raw || 1)), m = raw / p;
  return (m <= 1 ? 1 : m <= 2 ? 2 : m <= 5 ? 5 : 10) * p;
}

// One series: the main figure (bytes/s or files/s committed) over the run.
// Area wash, faint grid with its values on the right, an emphasized endpoint,
// crosshair + tooltip on hover. The tooltip names every series at that time.
let chartGeom = null; // scales captured by drawChart, reused by the hover layer
let hoverIdx = null;  // index into `series` under the pointer (null = no hover)

function drawChart() {
  const c = $("chart");
  const cw = c.clientWidth || 640, ch = c.clientHeight || 150;
  const dpr = window.devicePixelRatio || 1;
  if (c.width !== Math.round(cw * dpr) || c.height !== Math.round(ch * dpr)) {
    c.width = Math.round(cw * dpr); c.height = Math.round(ch * dpr);
  }
  const ctx = c.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, cw, ch);
  if (series.length < 2) { chartGeom = null; return; }
  const C = chartColors();
  const metric = heroMetric();
  const unit = byteUnit();
  const val = metric === "files" ? (p) => p.cr || 0 : (p) => (unit === "GiB/s" ? p.s3 / 1024 : p.s3);
  const unitLabel = metric === "files" ? "files/s" : unit;
  // padR keeps the endpoint's halo inside the canvas.
  const padT = 14, padB = 8, padR = 10;
  const tMax = Math.max(series[series.length - 1].t, 30);
  const vPeak = series.reduce((m, p) => Math.max(m, val(p)), 0) * 1.08;
  const step = niceStep(Math.max(vPeak, metric === "files" ? 10 : unit === "GiB/s" ? 1 : 10));
  const vTop = Math.max(step, Math.ceil(vPeak / step) * step);
  const x = (t) => (cw - padR) * (t / tMax);
  const y = (v) => padT + (1 - v / vTop) * (ch - padT - padB);
  chartGeom = { x, tMax, cw, padR };

  // Faint grid, values on the left: the live endpoint sits on the right edge.
  ctx.font = '10px "IBM Plex Mono", ui-monospace, Menlo, Consolas, monospace';
  ctx.textAlign = "left"; ctx.textBaseline = "bottom";
  for (let v = step; v <= vTop + 1e-9; v += step) {
    const yy = Math.round(y(v)) + 0.5;
    ctx.strokeStyle = C.grid; ctx.lineWidth = 1;
    ctx.beginPath(); ctx.moveTo(0, yy); ctx.lineTo(cw, yy); ctx.stroke();
    ctx.fillStyle = C.muted;
    ctx.fillText(`${v >= 10 || Number.isInteger(v) ? Math.round(v).toLocaleString() : v.toFixed(1)} ${unitLabel}`, 18, yy - 3);
  }

  // Area wash + line.
  const grad = ctx.createLinearGradient(0, padT, 0, ch);
  grad.addColorStop(0, C.fill); grad.addColorStop(1, "rgba(0,0,0,0)");
  ctx.beginPath(); ctx.moveTo(x(series[0].t), y(0));
  for (const p of series) ctx.lineTo(x(p.t), y(val(p)));
  ctx.lineTo(x(series[series.length - 1].t), ch); ctx.lineTo(x(series[0].t), ch); ctx.closePath();
  ctx.fillStyle = grad; ctx.fill();
  ctx.beginPath();
  series.forEach((p, i) => (i ? ctx.lineTo(x(p.t), y(val(p))) : ctx.moveTo(x(p.t), y(val(p)))));
  ctx.strokeStyle = C.line; ctx.lineWidth = 1.75; ctx.lineJoin = "round"; ctx.lineCap = "round"; ctx.stroke();

  // Endpoint: a dot with a soft halo.
  const ring = (p) => {
    const px = x(p.t), py = y(val(p));
    ctx.beginPath(); ctx.arc(px, py, 7, 0, 7); ctx.strokeStyle = C.fill; ctx.lineWidth = 2; ctx.stroke();
    ctx.beginPath(); ctx.arc(px, py, 3.5, 0, 7); ctx.fillStyle = C.line; ctx.fill();
  };
  ring(series[series.length - 1]);

  // Hover: crosshair snapped to the sample.
  if (hoverIdx != null && series[hoverIdx]) {
    const p = series[hoverIdx], hx = Math.round(x(p.t)) + 0.5;
    ctx.strokeStyle = C.muted; ctx.lineWidth = 1;
    ctx.beginPath(); ctx.moveTo(hx, padT); ctx.lineTo(hx, ch - padB); ctx.stroke();
    ring(p);
  }
}

// Tooltip: every series at the hovered time; values lead, labels follow.
// Built with textContent.
function updateTip() {
  const tip = $("chart-tip");
  if (hoverIdx == null || !chartGeom || !series[hoverIdx]) { tip.classList.add("hidden"); return; }
  const p = series[hoverIdx];
  const C = chartColors();
  tip.innerHTML = "";
  const t = document.createElement("div");
  t.className = "t"; t.textContent = `t+${fmtDur(p.t)}`;
  tip.appendChild(t);
  const row = (color, text, label) => {
    const r = document.createElement("div"); r.className = "row";
    const k = document.createElement("i"); k.className = "key"; k.style.background = color;
    const b = document.createElement("b"); b.textContent = text;
    const l = document.createElement("span"); l.className = "lbl"; l.textContent = label;
    r.append(k, b, l); tip.appendChild(r);
  };
  const unit = byteUnit();
  row(heroMetric() === "bytes" ? C.line : C.s1, `${fmtRate(p.s3, unit)} ${unit}`, `${sourceName(runSrc)} read`);
  if (hasHf) row(C.s2, `${fmtRate(p.hf || 0, unit)} ${unit}`, "upload");
  if (hasCommit) row(heroMetric() === "files" ? C.line : C.muted, `${fmtCount(p.cr || 0)} files/s`, "committed");
  tip.classList.remove("hidden");
  const px = chartGeom.x(p.t);
  const left = px + 14 + tip.offsetWidth > chartGeom.cw ? px - 14 - tip.offsetWidth : px + 14;
  tip.style.left = `${Math.max(0, left)}px`;
}

{
  const c = $("chart");
  c.addEventListener("pointermove", (e) => {
    if (!chartGeom || series.length < 2) return;
    const r = c.getBoundingClientRect();
    const t = ((e.clientX - r.left) / (r.width - chartGeom.padR)) * chartGeom.tMax;
    // Snap to the nearest sample (samples are BUCKET_S apart and sorted by t).
    let lo = 0, hi = series.length - 1;
    while (hi - lo > 1) { const mid = (lo + hi) >> 1; (series[mid].t < t ? (lo = mid) : (hi = mid)); }
    hoverIdx = Math.abs(series[lo].t - t) <= Math.abs(series[hi].t - t) ? lo : hi;
    drawChart(); updateTip();
  });
  c.addEventListener("pointerleave", () => { hoverIdx = null; drawChart(); updateTip(); });
}
window.addEventListener("resize", () => drawChart());
matchMedia("(prefers-color-scheme: light)").addEventListener("change", () => drawChart());

// ---------- ranges and copiers ----------
// Range state helpers: a range's live stage/progress comes from its CURRENT
// copier attempt (respawns re-point jobId).
function rangeView(r) {
  const s = (r.jobId && copierState[r.jobId]) || {};
  const stage = (s.stage || (r.jobId ? "scheduling" : "planned")).toLowerCase();
  const done = (s.bytes || 0) + (s.skippedBytes || 0);
  const pct = r.bytes > 0 && done ? Math.min(100, Math.round((100 * done) / r.bytes)) : null;
  // ≥4 flat PROGRESS ticks (~20s) with the job still running = probable stall
  // (mirrors the copier's own watchdog). Finalize/commit move no S3 bytes by
  // design, so in those phases the state already says what's happening — only
  // flag a stall there after a much longer flat window (~2min, past which the
  // copier's own finalize timeout is closing in).
  const flatCap = s.phase === "committing" || s.phase === "finalizing" ? 24 : 4;
  const stalled = stage === "running" && (s.zeroTicks || 0) >= flatCap;
  return { stage, pct, stalled, s };
}

// The live view is drawn at most once a frame: a copy opened from its link
// replays thousands of log lines in a few seconds.
let renderQueued = false;
function scheduleRender() {
  if (renderQueued) return;
  renderQueued = true;
  requestAnimationFrame(() => { renderQueued = false; updateLive(); renderRangeMap(); renderJobs(); });
}

function renderRangeMap() {
  $("rangemap").innerHTML = Object.values(ranges)
    .sort((a, b) => a.idx - b.idx)
    .map((r) => {
      const v = rangeView(r);
      const title = `range ${r.idx} · ${fmtSize(r.bytes || 0)} · ${v.stage}` +
        (v.pct != null ? ` ${v.pct}%` : "") +
        (v.stalled ? " · ⚠ no progress" : "") +
        ((r.attempts || 1) > 1 ? ` · attempt ${r.attempts}` : "");
      const cls = `cell ${v.stage}${v.stalled ? " stalled" : ""}`;
      const style = v.pct != null ? ` style="--p:${v.pct}%"` : "";
      return r.jobId
        ? `<a class="${cls}"${style} title="${title}" href="${HF}/jobs/${runNs}/${r.jobId}" target="_blank" rel="noopener"></a>`
        : `<span class="${cls}" title="${title}"></span>`;
    }).join("");
}

// A copier's state as a tag. Stalled is a state of its own (it implies
// running); a finalize shows its clock against its budget (it moves no tracked
// bytes — without the clock it would look dead).
function stateTag(v) {
  const s = v.s;
  if (v.stage === "running") {
    if (v.stalled) return ["stall", "Stalled"];
    if (s.finS != null) return ["copy", `Finalizing ${fmtDur(s.finS)} / ${fmtDur(s.finB || 300)}`];
    return ["copy", s.phase === "committing" ? "Committing" : "Copying"];
  }
  if (v.stage === "completed") return ["done", "Done"];
  if (v.stage === "error") return ["fail", "Failed"];
  if (v.stage === "canceled" || v.stage === "deleted") return ["", "Canceled"];
  return ["", "Waiting"];
}
// While copying: what needs a look first — failed, then stalled, then the
// least advanced.
const STAGE_RANK = { error: 0, running: 2, scheduling: 3, planned: 3, completed: 4 };
const JOB_ROWS = 40;

function renderJobs() {
  const all = Object.values(ranges).filter((r) => r.jobId).map((r) => ({ r, v: rangeView(r) }));
  const billed = billingState === "ok";
  const costOf = (r) => (jobCost[r.jobId] ? jobCost[r.jobId].usd : null);
  const files = heroMetric() === "files";
  // The range links to its Job; the id itself only in the tooltip (ids of one
  // run share their first characters, so a column of them tells nothing).
  const link = (r) => `<a href="${HF}/jobs/${runNs}/${r.jobId}" target="_blank" rel="noopener" title="Job ${r.jobId}">#${r.idx}</a>`;
  const cost = (r) => (costOf(r) != null ? fmtUsd(costOf(r)) : "–");
  const time = (s) => (s.elapsed != null ? fmtDur(s.elapsed) : "–");
  // A copier's speed: live while it runs, its average once it is done.
  const speed = (v) => {
    const s = v.s;
    if (v.stage === "running") return files ? `${fmtCount(s.crate || 0)} files/s` : fmtRateAuto(s.speed || 0);
    if (v.stage === "completed" && s.elapsed > 0) {
      return files ? `${fmtCount((s.committed || s.files || 0) / s.elapsed)} files/s` : fmtRateAuto((s.bytes || 0) / 2 ** 20 / s.elapsed);
    }
    return "–";
  };
  // Row title: the rare diagnostics that would crowd the table.
  const title = (r, v) => {
    const s = v.s, bits = [];
    if ((r.attempts || 1) > 1) bits.push(`attempt ${r.attempts}`);
    if ((s.retries || 0) > 0) bits.push(`${s.retries} retries`);
    if (v.stalled) bits.push("no progress for a while");
    if (v.stage === "running" && (s.inflightN || 0) <= 4 && (s.tailSz || 0) >= 2 ** 33 && s.tailR != null) {
      bits.push(`last file ${Math.min(100, Math.round((100 * s.tailR) / s.tailSz))}% of ${fmtData(s.tailSz)}`);
    }
    return bits.length ? ` title="${bits.join(" · ")}"` : "";
  };

  // Once the run is over, a row per copier tells nothing more: one flavor for
  // the whole fleet, so its cost follows its time. The recap says what the
  // fleet cost, and the key-range map shows any range that failed.
  if (runDone) {
    renderFleetRecap(billed);
    return;
  }
  all.sort((a, b) => {
    const ra = a.v.stalled ? 1 : STAGE_RANK[a.v.stage] ?? 5, rb = b.v.stalled ? 1 : STAGE_RANK[b.v.stage] ?? 5;
    return ra - rb || (a.v.pct ?? 0) - (b.v.pct ?? 0) || a.r.idx - b.r.idx;
  });
  const rows = all.slice(0, JOB_ROWS).map(({ r, v }) => {
    const [cls, text] = stateTag(v);
    const pct = v.stage === "completed" ? 100 : v.pct;
    const bar = v.stalled ? "stall" : v.stage === "completed" ? "done" : v.stage === "error" ? "fail" : "";
    return `<tr${v.stalled ? ' class="hl"' : ""}${title(r, v)}>` +
      `<td>${link(r)}</td><td><span class="tag ${cls}">${text}</span></td>` +
      `<td class="pc"><span class="pbar ${bar}"><i style="width:${pct ?? 0}%"></i></span></td>` +
      `<td class="n">${pct != null ? `${pct} %` : "–"}</td>` +
      `<td class="n${v.stalled ? " warn" : ""}">${speed(v)}</td><td class="n">${time(v.s)}</td><td class="n">${cost(r)}</td></tr>`;
  });
  const head = `<tr><th>Range</th><th>State</th><th class="pc">Progress</th><th class="n"></th>` +
    `<th class="n">Speed</th><th class="n">Time</th><th class="n">Cost</th></tr>`;
  $("jobs-h").textContent = "Copiers · least advanced first";
  $("jobs-sub").textContent = billed ? `${runFlavor} · billed so far` : runFlavor;
  $("jobs").innerHTML = all.length ? `<thead>${head}</thead><tbody>${rows.join("")}</tbody>` : "";
  const more = all.length > JOB_ROWS ? `+ ${(all.length - JOB_ROWS).toLocaleString()} more copiers` : "";
  const planner = plannerId
    ? `<a href="${HF}/jobs/${runNs}/${plannerId}" target="_blank" rel="noopener" title="Job ${plannerId}">planner</a> · ` +
      `${(plannerStage || "running").toLowerCase()} · ${fmtDur(runElapsedS())}` +
      (jobCost[plannerId] ? ` · ${fmtUsd(jobCost[plannerId].usd)}` : "")
    : "";
  $("jobs-more").innerHTML = [more, planner].filter(Boolean).join(" · ");
}

// The fleet once the run is over: its Jobs, the ranges run again, what it
// cost and per TiB copied (the figure to compare runs and tools by).
function renderFleetRecap(billed) {
  const jobs = Object.keys(copierState).length;
  const rerun = Object.values(ranges).filter((r) => (r.attempts || 1) > 1).length;
  // Per TiB copied: the bytes of each range once, the cost of every attempt.
  const bytes = lastAttempts().reduce((a, s) => a + (s.bytes || 0), 0);
  const parts = [`<b>${jobs.toLocaleString()}</b> copier Job${jobs > 1 ? "s" : ""}` +
    (rerun ? ` (${rerun.toLocaleString()} range${rerun > 1 ? "s" : ""} run again)` : "")];
  if (billed) {
    const { usd, minutes } = runCost();
    parts.push(`<b>${minutes.toLocaleString()}</b> billed min`, `<b>${fmtUsd(usd)}</b>`);
    if (bytes > 0) parts.push(`<b>${fmtUsd(usd / (bytes / 2 ** 40))}</b> per TiB copied`);
  }
  if (plannerId) {
    parts.push(`<a href="${HF}/jobs/${runNs}/${plannerId}" target="_blank" rel="noopener" title="Job ${plannerId}">planner</a>`);
  }
  $("jobs-h").textContent = "Copiers";
  $("jobs-sub").textContent = `${runFlavor}${billed ? (billingFinal ? " · final, from your billing" : " · from your billing, final in a minute") : ""}`;
  $("jobs").innerHTML = "";
  $("jobs-more").innerHTML = parts.join(" · ");
}

// ---------- the live view ----------
const COMMIT_STALL_S = 60; // no commit for this long while data flows = finalize stalled
function setStat(n, k, v, sub) {
  if (k != null) $(`c${n}-k`).textContent = k;
  $(`c${n}-v`).innerHTML = v;
  $(`c${n}-s`).textContent = sub || "";
}

function renderCost() {
  const est = runEstimate;
  const meter = $("cost-meter");
  meter.classList.add("hidden");
  if (billingState === "ok" && runCost().listed === 0) {
    // Read, but no Job of this run is billed: "$0.00" would read as a fact.
    // The billing lists the current period only: an older copy is not in it.
    if (runDone && billingFinal) setStat(4, null, "–", "not in this billing period");
    else setStat(4, null, "…", "not billed yet");
  } else if (billingState === "ok") {
    const { usd } = runCost();
    const sub = !runDone
      ? (est ? `of ≈ ${est.usd}` : "billed so far")
      : (est ? `estimate ≈ ${est.usd}` : billingFinal ? "final" : "final in a minute");
    setStat(4, null, fmtUsd(usd), sub);
    if (est && est.usdNum > 0) {
      meter.classList.remove("hidden");
      meter.classList.toggle("over", usd > est.usdNum * 1.2);
      meter.firstElementChild.style.width = `${Math.min(100, (100 * usd) / est.usdNum).toFixed(1)}%`;
    }
  } else if (billingState === "pending") {
    setStat(4, null, est ? `≈ ${est.usd}` : "…", "reading your billing…");
  } else {
    setStat(4, null, est ? `≈ ${est.usd}` : "–", est ? "estimate · billing not readable" : "billing not readable");
  }
}

// The copier of each range now: its last attempt. What the copy has done
// (progress, the banner, the ETA, the cost per TiB copied) counts each range
// once, from it: a range run again reads its keys again, and its earlier
// attempts would count them twice. What the fleet does (the rates, the
// chart, the averages) counts every attempt: their bytes were read.
function lastAttempts() {
  return Object.values(ranges).map((r) => r.jobId && copierState[r.jobId]).filter(Boolean);
}

function updateLive() {
  const cs = Object.values(copierState);
  const last = lastAttempts();
  const filesDone = last.reduce((a, s) => a + (s.files || 0), 0);
  const bytes = last.reduce((a, s) => a + (s.bytes || 0), 0);
  // Bytes read by every attempt: the traffic of the fleet.
  const bytesRead = cs.reduce((a, s) => a + (s.bytes || 0), 0);
  // --skip-existing: files already at the destination count as done, but not
  // in the rates (nothing was read).
  const skippedFiles = last.reduce((a, s) => a + (s.skipped || 0), 0);
  const skippedBytes = last.reduce((a, s) => a + (s.skippedBytes || 0), 0);
  const landedFiles = filesDone + skippedFiles, landedBytes = bytes + skippedBytes;
  // Aggregate instant rate = sum of per-copier 5s rates (they run concurrently,
  // so their instantaneous rates ARE additive).
  const s3Speed = cs.reduce((a, s) => a + (s.speed || 0), 0);
  const hfSpeed = cs.reduce((a, s) => a + (s.hf || 0), 0);
  // Commit stage (files landed in the bucket). committedFiles trails filesDone;
  // the gap is the backlog. Aggregate rate = sum of per-copier rates (additive,
  // same as throughput — copiers commit concurrently).
  const committedFiles = last.reduce((a, s) => a + (s.committed || 0), 0);
  const committedAll = cs.reduce((a, s) => a + (s.committed || 0), 0);
  const commitRate = cs.reduce((a, s) => a + (s.crate || 0), 0);
  const backlog = Math.max(0, filesDone - committedFiles);
  // Fleet metadata pressure: sealed shards awaiting the destination's ack.
  const shardsPending = cs.reduce((a, s) => a + (s.shards || 0), 0);
  // Monotonic wall-clock since Run — NOT max(copier.elapsed). Each copier's
  // elapsed is relative to its own staggered start, so that max jumps around and
  // decreases as copiers finish → the chart line crossed back on itself.
  const elapsed = runElapsedS();
  // True aggregate averages = totals / wall-clock. (Summing per-copier avgs
  // over-counts — copiers don't each span the full wall-clock.) The fleet's
  // averages, like its chart: every attempt.
  const avgMiB = elapsed > 0 ? bytesRead / 2 ** 20 / elapsed : 0;
  const avgCrate = elapsed > 0 ? committedAll / elapsed : 0;

  // Fleet count, top right.
  const counts = { running: 0, done: 0, failed: 0, canceled: 0, pending: 0 };
  for (const r of Object.values(ranges)) {
    const st = rangeView(r).stage;
    if (st === "running") counts.running++;
    else if (st === "completed") counts.done++;
    else if (st === "error") counts.failed++;
    else if (st === "canceled" || st === "deleted") counts.canceled++;
    else counts.pending++;
  }
  // Every range copied: the planner is checking the destination (or about to
  // report). Live rates are 0 from here on, which would read as a stall, so
  // the readout switches to averages and the chart stops at the real end.
  const copyDone = runDone || (planDone && rangesCut > 0 && counts.done === rangesCut);
  // The chart runs to the run's now, or to the last change of rate once the
  // copy is done.
  buildSeries(copyDone ? Math.max(rateEndEpoch, runStartEpoch) : runNowEpoch());
  $("fleet").innerHTML = rangesCut
    ? `<b>${counts.done}</b> done · <b>${counts.running}</b> running` +
      (counts.pending ? ` · <b>${counts.pending}</b> ${runDone ? "not started" : "waiting"}` : "") +
      (counts.failed ? ` · <span class="bad">${counts.failed} failed</span>` : "") +
      (counts.canceled ? ` · ${counts.canceled} canceled` : "")
    : "";

  // Main figure: bytes/s, or files/s committed for a commit-bound copy. The
  // switch overrides the regime; Files/s needs an image that reports commits.
  const metric = heroMetric();
  $("metric-files").disabled = !hasCommit;
  for (const b of document.querySelectorAll(".seg [data-metric]")) b.setAttribute("aria-pressed", String(b.dataset.metric === metric));
  $("regime-chip").classList.toggle("hidden", !(hasCommit && commitHeavy()));
  const unit = byteUnit();
  const avgFile = planTotalFiles ? ` · avg file ${fmtData(planTotalBytes / planTotalFiles)}` : "";
  if (metric === "bytes") {
    $("r-hero").textContent = fmtRate(copyDone ? avgMiB : s3Speed, unit);
    $("r-hero-unit").textContent = copyDone ? `${unit} average` : unit;
    $("r-hero-sub").innerHTML = copyDone
      ? `peak <b>${fmtRate(peakSpeed, unit)}</b> · ${fmtDur(elapsed)}`
      : `peak <b>${fmtRate(peakSpeed, unit)}</b> · avg <b>${fmtRate(avgMiB, unit)}</b> · ${sourceName(runSrc)} → bucket`;
  } else {
    $("r-hero").textContent = fmtCount(copyDone ? avgCrate : commitRate);
    $("r-hero-unit").textContent = copyDone ? "files/s average" : "files/s committed";
    $("r-hero-sub").innerHTML = copyDone
      ? `peak <b>${fmtCount(peakCrate)}</b> · ${fmtDur(elapsed)}${avgFile}`
      : `peak <b>${fmtCount(peakCrate)}</b> · avg <b>${fmtCount(avgCrate)}</b>${avgFile}`;
  }

  // Progress track + the first stat: whichever the main figure counts on the
  // track, the other one in the band, so both are always in view.
  const toCommit = planTotalFiles - skippedFiles;
  const filesLanded = hasCommit ? committedFiles + skippedFiles : landedFiles;
  const more = planDone ? "" : "+";
  let pct;
  if (metric === "bytes") {
    pct = planTotalBytes > 0 ? Math.min(100, (100 * landedBytes) / planTotalBytes) : 0;
    $("track-left").innerHTML = planTotalBytes > 0
      ? `<b>${fmtData(landedBytes)}</b> of ${fmtData(planTotalBytes)}${more}${planDone || runDone ? "" : " · listing…"}`
      : "listing…";
    setStat(1, "Files", landedFiles.toLocaleString(), planTotalFiles ? `of ${planTotalFiles.toLocaleString()}${more}` : "");
  } else {
    pct = planTotalFiles > 0 ? Math.min(100, (100 * filesLanded) / planTotalFiles) : 0;
    $("track-left").innerHTML = planTotalFiles > 0
      ? `<b>${fmtCount(filesLanded)}</b> of ${fmtCount(planTotalFiles)}${more} files${planDone || runDone ? "" : " · listing…"}`
      : "listing…";
    setStat(1, "Data", fmtData(landedBytes), planTotalBytes ? `of ${fmtData(planTotalBytes)}${more}` : "");
  }
  if (runDone && !$("live").classList.contains("fail") && !$("live").classList.contains("stopped")) pct = 100;
  $("bar").style.width = `${pct.toFixed(1)}%`;
  $("track-right").innerHTML = `<b>${pct >= 10 || pct === 0 ? Math.floor(pct) : pct.toFixed(1)}</b> %`;

  // ETA from the aggregate averages once the plan total is known: max of the
  // byte-based and commit-based (files landed) extrapolations. Tiny-file runs
  // are commit-bound — bytes-only ETA read 26m on a run whose true bound was
  // the ~1k files/s CAS ceiling (~7m).
  const bytesPerSec = elapsed > 0 ? bytes / elapsed : 0;
  const byteEtaS = planDone && planTotalBytes > landedBytes && bytesPerSec > 0
    ? (planTotalBytes - landedBytes) / bytesPerSec : 0;
  const commitPerSec = elapsed > 0 ? committedFiles / elapsed : 0;
  const fileEtaS = planDone && hasCommit && toCommit > committedFiles && commitPerSec > 0
    ? (toCommit - committedFiles) / commitPerSec : 0;
  const etaS = Math.max(byteEtaS, fileEtaS);
  if (!runDone && copyDone) {
    setStat(2, "ETA", "–", "verifying the destination");
    setStat(3, "Elapsed", fmtDur(elapsed), runStartEpoch ? `since ${fmtClock(runStartEpoch)}` : "");
  } else if (!runDone) {
    setStat(2, "ETA", etaS > 0 ? fmtDur(etaS) : "–", etaS > 0 ? `at ${fmtClock(Date.now() + etaS * 1000)}` : "");
    setStat(3, "Elapsed", fmtDur(elapsed), runStartEpoch ? `since ${fmtClock(runStartEpoch)}` : "");
  } else {
    setStat(2, "Time", fmtDur(elapsed), `ended ${fmtClock(runStartEpoch + elapsed * 1000)}`);
    const billedMin = runCost().minutes;
    if (billingState === "ok" && billedMin > 0) {
      setStat(3, "Compute", billedMin >= 90 ? `${(billedMin / 60).toFixed(1)} h` : `${billedMin} min`, "Job time billed");
    } else {
      setStat(3, "Copiers", Object.keys(ranges).length.toLocaleString(),
        counts.failed ? `${counts.failed} failed` : counts.canceled ? `${counts.canceled} canceled` : "all done");
    }
  }
  renderCost();

  // Details: commit pipeline — only once a copier has reported `committed`.
  if (hasCommit) {
    const denom = toCommit || filesDone || 1;
    const cPct = Math.min(100, (100 * committedFiles) / denom);
    const bPct = Math.min(100 - cPct, (100 * backlog) / denom);
    // "Behind": the backlog isn't draining — no commit has landed for a minute
    // while files are still flowing in. This is the wedge signature, ~300s
    // before an error. A 5 s commit rate of 0 is not enough: with big files a
    // copier commits once per --commit-gib, so the fleet's rate drops to 0
    // between commits, and every copier starts with a backlog.
    if (committedFiles > lastCommitted) { lastCommitted = committedFiles; lastCommitMs = performance.now(); }
    const sinceCommitS = (performance.now() - lastCommitMs) / 1000;
    const behind = !runDone && sinceCommitS > COMMIT_STALL_S && backlog > 0 && (s3Speed > 0 || hfSpeed > 0);
    show("commits");
    $("pl-committed").style.width = `${cPct.toFixed(1)}%`;
    $("pl-backlog").style.left = `${cPct.toFixed(1)}%`;
    $("pl-backlog").style.width = `${bPct.toFixed(1)}%`;
    $("pipeline").classList.toggle("behind", behind);
    $("pipeline-label").classList.toggle("behind", behind);
    $("pipeline-label").innerHTML =
      `<b>${fmtCount(committedFiles)}</b> committed · <span class="pl-backlog-v">${fmtCount(backlog)}</span> uploaded, ${$("live").classList.contains("stopped") ? "not committed" : "waiting"}` +
      (shardsPending > 0 ? ` · ${fmtCount(shardsPending)} shard${shardsPending > 1 ? "s" : ""} in ack` : "") +
      (runDone ? "" : ` · <b>${fmtCount(commitRate)}</b> files/s`) +
      (behind ? " — finalize stalled" : "");
  }
  $("ranges-h").textContent = rangesCut ? `${rangesCut.toLocaleString()} key ranges` : "Key ranges";
  $("ranges-sub").textContent = rangesCut && planDone ? `≈ ${fmtData(planTotalBytes / rangesCut)} each` : rangesCut && !runDone ? "listing…" : "";
  drawChart();
}

// [TRANSFER COMPLETE] — flip the live view into its terminal state: banner with
// the final tallies above the card, averages in the readout, final costs.
// Paths from the planner's log go into innerHTML.
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);

// The destination check's failure, in full (PLAN_RESULT.verified is null when
// it did not run, true when it passed).
function verifyFailure(r, v) {
  if (r.verified !== false) return "";
  if (!v || v.error) return `<p>✗ The destination check could not run${v ? ` — ${esc(v.error)}` : ""}.</p>`;
  return `<p>✗ <b class="errtxt">${fmtCount(v.missing)} missing · ${fmtCount(v.short)} short</b>` +
    ` in range ${v.failed_ranges.join(", ")} (${fmtCount(v.dest_files)} files listed / ${fmtCount(v.planned_files)} planned)</p>` +
    `<div class="paths">${v.sample.map(esc).join("<br>")}</div>`;
}

// Keys that arrived in the source after the listing: not copied, not a
// failure (the check compares with the listing).
function verifyAdded(v) {
  const n = v?.added || 0;
  if (!n) return "";
  return `<p>${fmtCount(n)} file${n > 1 ? "s" : ""} arrived in the source after the listing: not copied.` +
    ` To copy ${n > 1 ? "them" : "it"}, run the copy again with “Skip existing” on.</p>`;
}

function bucketUrl(dst) {
  try { const [ns, name] = splitBucketDestination(dst); return `${HF}/buckets/${ns}/${name}`; } catch { return null; }
}

// The banner's tallies: files and bytes copied, in how long, then `note`.
// After a stop, a file uploaded but not yet committed is not in the bucket:
// `stopped` counts the committed files (when the image reports them).
function copiedLine(note = "", stopped = false) {
  const cs = lastAttempts();
  const bytes = cs.reduce((a, s) => a + (s.bytes || 0), 0);
  const files = cs.reduce((a, s) => a + (s.files || 0), 0);
  const committed = cs.reduce((a, s) => a + (s.committed || 0), 0);
  const skipped = cs.reduce((a, s) => a + (s.skipped || 0), 0);
  const skippedBytes = cs.reduce((a, s) => a + (s.skippedBytes || 0), 0);
  const already = skipped ? ` · <b>${skipped.toLocaleString()}</b> already there (${fmtSize(skippedBytes)})` : "";
  const url = bucketUrl(runDst);
  const head = stopped && hasCommit
    ? `<b>${committed.toLocaleString()}</b> files committed · <b>${fmtSize(bytes)}</b> read in <b>${fmtDur(runElapsedS())}</b>`
    : `<b>${files.toLocaleString()}</b> files · <b>${fmtSize(bytes)}</b> in <b>${fmtDur(runElapsedS())}</b>`;
  return `<p>${head}${already}${note}` +
    `${url ? ` · <a href="${esc(url)}" target="_blank" rel="noopener">Open the bucket</a>` : ""}</p>`;
}

// `endEpoch`: the time of the PLAN_RESULT line.
function finishRun(r, endEpoch) {
  runDone = true; runEndEpoch = endEpoch || hubNow();
  hide("stop");
  const ok = !r.failed && !r.canceled && r.verified !== false;
  $("live").classList.add("done");
  $("live").classList.toggle("fail", !ok);
  $("live-h2").textContent = ok ? "Transfer complete" : "Transfer complete — failures";
  document.querySelector(".kicker .dot")?.classList.add(ok ? "ok" : "err");
  const title = r.failed
    ? `<span class="tick">✗</span> ${r.failed} of ${r.ranges} ranges failed`
    : r.canceled ? `<span class="tick">✗</span> ${r.canceled} of ${r.ranges} ranges canceled`
    : r.verified === false ? `<span class="tick">✗</span> Copied, but the destination check failed`
    : r.verified ? `<span class="tick">✓</span> Copied and verified`
    : `<span class="tick">✓</span> Copied`;
  const checked = r.verified ? ", checked against the source" : r.verified == null && ok ? " · destination not verified" : "";
  const banner = $("done-banner");
  banner.classList.remove("hidden");
  banner.classList.toggle("fail", !ok);
  banner.innerHTML = `<div class="t">${title}</div>` + copiedLine(checked) + verifyFailure(r, verifyResult) + verifyAdded(verifyResult);
  finishBilling();
  scheduleRender();
}

// ---------- stop ----------
// Stopping a copy = cancelling its planner Job: the planner then cancels its
// copiers, and a copier whose planner has ended cancels itself (src/stop.rs).
// The page does not count on that alone. It then cancels, itself, every Job
// of the run still running — found by the run's label — until none is left.
let runLabel = "";   // the hf-s3ream-run label of this run's Jobs
let stopping = null; // the stop in progress (a promise): it runs once
const STOP_POLL_MS = 3000;
const STOP_ROUNDS = 40; // ~2 min, far more than a canceled Job needs to end
// A copier's log reaches the page a few seconds after it is written, and a
// copy opened from its address reads its copiers' logs after its planner's:
// once the run has ended, the final view waits this long at most for the
// copiers' last lines, or its tallies would be older than the figures that
// follow them.
const COPIER_LOGS_MS = 30_000;
const copierFollows = {}; // copier job id -> its followCopier promise
const copierReplays = new Set(); // copiers already ended when the page opened the copy
const REPLAYS_MS = 5 * 60_000;
async function copierLogsRead() {
  const ids = Object.keys(copierFollows);
  // A replay ends by itself, with the copier's whole log; a stream that hangs
  // does not hold the final view past REPLAYS_MS.
  await Promise.race([
    Promise.allSettled(ids.filter((id) => copierReplays.has(id)).map((id) => copierFollows[id])),
    new Promise((res) => setTimeout(res, REPLAYS_MS)),
  ]);
  await Promise.race([
    Promise.allSettled(ids.map((id) => copierFollows[id])),
    new Promise((res) => setTimeout(res, COPIER_LOGS_MS)),
  ]);
}

// The Jobs of this run (`active`: only those not ended yet), from the label
// filter, which pages by 100.
async function listRunJobs(active) {
  const q = new URLSearchParams({ label: `hf-s3ream-run=${runLabel}` });
  if (active) { q.append("stage", "RUNNING"); q.append("stage", "SCHEDULING"); }
  const jobs = [];
  let url = `${HF}/api/jobs/${encodeURIComponent(runNs)}?${q}`;
  while (url) {
    const r = await fetch(url, { headers: { Authorization: `Bearer ${token}` } });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    jobs.push(...(await r.json()));
    const next = (r.headers.get("Link") || "").match(/<([^>]+)>;\s*rel="next"/);
    url = next ? next[1] : null;
  }
  return jobs;
}

// Stop the whole copy, then show how it ended. Also run when the planner
// ends CANCELED on its own — canceled from the Jobs page, say.
function stopCopy() {
  // After PLAN_RESULT the copy has ended: the final view comes from it.
  if (planResult) return Promise.resolve();
  stopping ||= (async () => {
    $("stop-confirm").classList.add("hidden");
    $("stop-ask").disabled = true;
    setKicker("Stopping…");
    pausedNote = "";
    setPlan("Stopping: canceling the planner…");
    let left = 0; // Jobs of the run still running at the end; null = unknown
    if (demo) {
      for (const s of Object.values(copierState)) if (!TERMINAL.includes(s.stage.toUpperCase())) s.stage = "CANCELED";
    } else {
      // A planner already ended (canceled from the Jobs page, or a stopped
      // copy opened from its address) needs no cancel.
      if (!TERMINAL.includes(String(plannerStage).toUpperCase())) await cancelJob(runNs, plannerId);
      for (let round = 0; round < STOP_ROUNDS; round++) {
        try { left = await listRunJobs(true); } catch (e) { console.warn("stop:", e.message); left = null; }
        if (left && left.length === 0) break;
        if (left) {
          setPlan(`Stopping: canceling <b>${left.length}</b> Job${left.length > 1 ? "s" : ""} still running…`);
          await Promise.all(left.map((j) => cancelJob(runNs, j.id)));
        }
        await new Promise((res) => setTimeout(res, STOP_POLL_MS));
      }
      left = left && left.length;
      // The final stages, for the tallies: the copiers' own log streams can
      // take a few more seconds to notice.
      try {
        for (const j of await listRunJobs(false)) if (copierState[j.id] && j.status) copierState[j.id].stage = j.status.stage;
      } catch (e) { console.warn("stop:", e.message); }
      setPlan("Stopping: reading the last copier logs…");
      await copierLogsRead();
    }
    finishStopped(left);
  })();
  return stopping;
}

// The terminal view of a stopped copy. `left`: Jobs of the run that did not
// end (0 when all did, null when unknown).
function finishStopped(left) {
  runDone = true; runEndEpoch = lastLogEpoch || hubNow();
  hide("stop");
  for (const [id, s] of Object.entries(copierState)) {
    s.speed = 0; s.hf = 0; s.crate = 0; s.zeroTicks = 0;
    s.shards = 0; s.fack = 0; s.finS = null; s.tailR = null;
    stepRate(id, s.lastAt || runEndEpoch, 0, 0, 0);
  }
  const done = Object.values(ranges).filter((r) => rangeView(r).stage === "completed").length;
  $("live").classList.add("done", "stopped");
  $("live-h2").textContent = "Transfer stopped";
  document.querySelector(".kicker .dot")?.classList.add("warn");
  setKicker("Stopped");
  const jobsPage = `<a href="${HF}/jobs" target="_blank" rel="noopener">Jobs page</a>`;
  setPlan(left === 0 ? "Stopped: no Job of this copy is running." : `Stopped — check your ${jobsPage}.`);
  const banner = $("done-banner");
  banner.classList.remove("hidden");
  banner.classList.add("stopped");
  banner.innerHTML = `<div class="t"><span class="tick">■</span> Stopped — ${done} of ${rangesCut} ranges finished</div>` +
    copiedLine("", true) +
    `<p>Files already in the bucket stay there. To finish the copy, run it again with “Skip existing” on.</p>` +
    (left === 0 ? ""
      : left ? `<p class="errtxt">${left} Job${left > 1 ? "s" : ""} did not stop: cancel ${left > 1 ? "them" : "it"} on your ${jobsPage}.</p>`
      : `<p class="errtxt">Could not check that every Job has stopped: look at your ${jobsPage}.</p>`);
  finishBilling();
  scheduleRender();
}

$("stop-ask").onclick = () => {
  $("stop-ask").classList.add("hidden");
  $("stop-confirm").classList.remove("hidden");
  $("stop-no").focus();
};
$("stop-no").onclick = () => {
  $("stop-confirm").classList.add("hidden");
  $("stop-ask").classList.remove("hidden");
  $("stop-ask").focus();
};
$("stop-yes").onclick = () => { stopCopy(); };

// Copiers already ended when the page opened a copy replay their whole log,
// then close: a few at a time, not a hundred streams at once.
const REPLAY_AT_ONCE = 8;
let replaying = 0;
const replayQueue = [];
function replayLimited(read) {
  return new Promise((resolve) => {
    const run = () => {
      replaying++;
      const done = () => { replaying--; resolve(); const next = replayQueue.shift(); if (next) next(); };
      read().then(done, done);
    };
    if (replaying < REPLAY_AT_ONCE) run(); else replayQueue.push(run);
  });
}

// Follow one copier's own log for LISTING/PROGRESS/DONE → aggregate graph +
// range map. `ended`: its terminal stage, when the page knows it already.
function followCopier(jobId, ended) {
  const signal = runAbort.signal;
  const read = () => followJob(runNs, jobId, (line, at) => {
    const cs = copierState[jobId];
    if (!cs) return;
    noteLogTime(at);
    if (!(cs.lastAt >= at)) cs.lastAt = at; // the time of its newest line
    if (cs.stage === "scheduling") { cs.stage = "running"; scheduleRender(); }
    if (line.startsWith("PROGRESS ")) {
      // A reconnect replays the log from its start: a line already read
      // changes nothing (it would rewind the copier, and count its flat
      // ticks twice).
      if (at <= (cs.progAt || 0)) return;
      try {
        const p = marker(line, ["phase"]);
        // Committing files counts as progress: tiny-file runs read well below
        // 1 MiB/s, so byte rates alone would flag a live copier as stalled.
        // A finalize within its budget also counts — it moves no tracked
        // bytes by design (the state shows its own elapsed/budget clock).
        const finalizing = p.finalizing_s != null && p.finalizing_s <= (p.finalize_budget_s || 300);
        const flat = (p.mibps_5s || 0) === 0 && (p.hf_mibps_5s || 0) === 0
          && (p.committed_fps_5s || 0) === 0 && !finalizing;
        if (p.hf_mibps_5s != null) hasHf = true;
        if (p.committed != null) hasCommit = true;
        copierState[jobId] = {
          ...cs,
          progAt: at,
          files: p.files, bytes: p.bytes_done,
          speed: p.mibps_5s, hf: p.hf_mibps_5s || 0,
          committed: p.committed, crate: p.committed_fps_5s || 0,
          avg: p.mibps_avg, elapsed: p.elapsed_s,
          phase: p.phase, inflightN: p.inflight,
          // Metadata queue + phase-internal progress (newer image).
          shards: p.shards_pending, fack: p.files_pending_ack,
          finS: p.finalizing_s, finB: p.finalize_budget_s,
          tailR: p.tail_read, tailSz: p.tail_size,
          retries: (p.s3_part_retries || 0) + (p.file_retries || 0),
          zeroTicks: flat ? (cs.zeroTicks || 0) + 1 : 0,
        };
        stepRate(jobId, at, p.mibps_5s || 0, p.hf_mibps_5s || 0, p.committed_fps_5s || 0);
        scheduleRender();
      } catch {}
    } else if (line.startsWith("LISTING ")) {
      try {
        const l = marker(line);
        copierState[jobId] = { ...cs, skipped: l.skipped_existing || 0, skippedBytes: l.skipped_existing_bytes || 0 };
        scheduleRender();
      } catch {}
    } else if (line.startsWith("DONE ")) {
      try {
        const d = marker(line);
        copierState[jobId] = {
          // The last PROGRESS line is up to 5 s old: files finished after it
          // count only from here (#23).
          ...cs, files: d.files != null ? d.files : cs.files,
          bytes: d.bytes, speed: 0, hf: 0, crate: 0, zeroTicks: 0,
          skipped: d.skipped_existing || 0, skippedBytes: d.skipped_existing_bytes || 0,
          shards: 0, fack: 0, finS: null, tailR: null, tailSz: null,
          committed: d.committed != null ? d.committed : cs.committed,
        };
        stepRate(jobId, at, 0, 0, 0);
        scheduleRender();
      } catch {}
    }
  }, { signal, ended }).then((st) => {
    if (signal.aborted) return;
    const cs = copierState[jobId];
    if (cs) {
      cs.stage = st || "completed";
      cs.speed = 0; cs.hf = 0; cs.crate = 0; cs.zeroTicks = 0;
      // A dead job holds no pending metadata — don't let stale gauges linger
      // in the fleet sums (an ERROR'd copier never reports them back to 0).
      cs.shards = 0; cs.fack = 0;
      cs.finS = null; cs.tailR = null;
      // A copier that ended without DONE (failed, canceled) stops at its last line.
      stepRate(jobId, cs.lastAt || hubNow(), 0, 0, 0);
    }
    scheduleRender();
  });
  if (ended) copierReplays.add(jobId);
  copierFollows[jobId] = ended ? replayLimited(read) : read();
}

// Clear the previous run's state and terminal look. The follows of the
// previous run stop: their late lines must not land in this one.
function resetLive() {
  runAbort.abort(); runAbort = new AbortController();
  replayQueue.length = 0;
  series.length = 0;
  rateSteps.length = 0;
  for (const k in rateLast) delete rateLast[k];
  rateEndEpoch = 0;
  for (const k in copierState) delete copierState[k];
  for (const k in copierFollows) delete copierFollows[k];
  copierReplays.clear();
  for (const k in ranges) delete ranges[k];
  planTotalFiles = 0; planTotalBytes = 0; rangesCut = 0; planDone = false; pausedNote = "";
  rangesSeen.clear();
  hasHf = false; hasCommit = false; hoverIdx = null; peakSpeed = 0; peakCrate = 0;
  lastCommitted = 0; lastCommitMs = performance.now();
  runDone = false; verifyResult = null; plannerId = null; plannerStage = null;
  planResult = null; planResultEpoch = 0;
  runStartEpoch = 0; runEndEpoch = 0; lastLogEpoch = 0;
  metricChoice = null; stopBilling(); billingState = "off"; billingFinal = false;
  runLabel = ""; stopping = null;
  hide("stop"); $("stop-confirm").classList.add("hidden");
  $("stop-ask").classList.remove("hidden"); $("stop-ask").disabled = false;
  $("live").classList.remove("done", "fail", "stopped");
  $("live-h2").textContent = "Transfer";
  $("done-banner").classList.add("hidden"); $("done-banner").classList.remove("fail", "stopped"); $("done-banner").innerHTML = "";
  document.querySelector(".kicker .dot")?.classList.remove("ok", "err", "warn");
  $("jobs").innerHTML = ""; $("jobs-more").innerHTML = ""; $("rangemap").innerHTML = "";
  $("chart-tip").classList.add("hidden"); hide("commits");
}

// ---------- a copy on the page ----------
// Started here (Run copy) or opened from its address (?run=…), a copy shows
// the same way: the page reads the planner's log from its first line, and
// the log of each copier the planner names.
const RUN_LABEL = "hf-s3ream-run";
// The plan's estimate, on the planner Job: a page that opens the copy later
// shows it too. In micro-USD, as the billing counts: digits only, a label
// value that needs no escaping.
const ESTIMATE_LABEL = "hf-s3ream-estimate-micro-usd";

// Show a new copy. `estimate`: {usd, usdNum} of the plan, or null.
function startRunView({ ns, flavor, src, dst, estimate, startEpoch }) {
  $("run").disabled = true; $("analyze").disabled = true;
  show("live");
  resetLive();
  billingState = "pending"; // until the first read answers
  runNs = ns; runFlavor = flavor; runSrc = src; runDst = dst; runEstimate = estimate;
  runStartEpoch = startEpoch;
  setKicker("Copying…");
  scheduleRender();
}

// Read the planner's log until its Job ends, then show how the copy ended.
// `ended`: copier Job id -> its terminal stage, for the copiers already ended.
async function followRun(ended = {}) {
  const signal = runAbort.signal;
  if (!TERMINAL.includes(String(plannerStage).toUpperCase())) show("stop");
  // The billing lists the Jobs of the user's own account: an organization's
  // copy has no cost there.
  if (runNs === userNs) startBilling(); else billingState = "unavailable";
  let lines = 0;
  const stage = await followJob(runNs, plannerId, (line, at) => {
    lines++;
    noteLogTime(at);
    // After PLAN_RESULT, a replayed log could only rewind the view.
    if (planResult) return;
    if (line.startsWith("PLANNING ")) {
      try { const p = marker(line); pausedNote = ""; setPlan(`Planner listing… <b>${(p.listed || 0).toLocaleString()}</b> objects · <b>${p.ranges || 0}</b> ranges · ${fmtSize(p.bytes || 0)}`); } catch {}
    } else if (line.startsWith("RANGE ")) {
      try {
        const r = marker(line);
        if (!Number.isInteger(r.idx) || rangesSeen.has(r.idx)) return;
        rangesSeen.add(r.idx);
        rangesCut++; planTotalFiles += r.files || 0; planTotalBytes += r.bytes || 0;
        ranges[r.idx] = { ...ranges[r.idx], idx: r.idx, files: r.files || 0, bytes: r.bytes || 0 };
        scheduleRender();
      } catch {}
    } else if (line.startsWith("COPIER ")) {
      try {
        const c = marker(line, ["job_id"]);
        if (JOB_ID_RE.test(c.job_id || "") && Number.isInteger(c.idx) && !copierState[c.job_id]) {
          // A respawn re-points the range at its new copier attempt.
          ranges[c.idx] = { ...ranges[c.idx], idx: c.idx, jobId: c.job_id, attempts: c.attempt || 1 };
          copierState[c.job_id] = { idx: c.idx, stage: ended[c.job_id] || "scheduling" };
          scheduleRender(); followCopier(c.job_id, ended[c.job_id]);
        }
      } catch {}
    } else if (line.includes("back-pressure")) {
      pausedNote = "⏸ max in-flight reached — pausing listing"; renderPlan();
    } else if (line.startsWith("PLAN_DONE ")) {
      try { const d = marker(line); planDone = true; planTotalFiles = d.files || planTotalFiles; planTotalBytes = d.bytes || planTotalBytes; pausedNote = ""; setPlan(`Plan complete: <b>${d.ranges}</b> ranges · <b>${(d.files || 0).toLocaleString()}</b> files · ${fmtSize(d.bytes || 0)} — copying…`); scheduleRender(); } catch {}
    } else if (line.startsWith("VERIFYING ")) {
      try { const v = marker(line); pausedNote = ""; setKicker("Verifying…"); setPlan(`Copy done — verifying the destination… <b>${fmtCount(v.dest_files)}</b> / ${fmtCount(v.planned_files)} files listed`); } catch {}
    } else if (line.startsWith("VERIFY ")) {
      try {
        // Its lists, item by item: the failed ranges, the first paths.
        const raw = JSON.parse(line.slice(7));
        verifyResult = {
          ...marker(line, ["error"]),
          failed_ranges: Array.isArray(raw.failed_ranges) ? raw.failed_ranges.filter(Number.isInteger) : [],
          sample: Array.isArray(raw.sample) ? raw.sample.filter((x) => typeof x === "string") : [],
        };
      } catch {}
    } else if (line.startsWith("PLAN_STOPPED ")) {
      try {
        const s = marker(line);
        pausedNote = "";
        setKicker("Stopping…");
        setPlan(`Stopping: the planner canceled <b>${s.canceled}</b> running copier${s.canceled === 1 ? "" : "s"}…`);
      } catch {}
    } else if (line.startsWith("PLAN_RESULT ")) {
      try {
        const r = marker(line);
        const bad = r.failed ? ` · <b class="errtxt">${r.failed} failed</b>` : "";
        const canceled = r.canceled ? ` · <b class="errtxt">${r.canceled} canceled</b>` : "";
        const ret = r.retried ? ` · ${r.retried} retried` : "";
        setPlan(`Done: <b>${r.completed}</b>/${r.ranges} ranges completed${bad}${canceled}${ret}.`);
        setKicker(r.failed || r.canceled ? "Done — with failures" : r.verified === false ? "Done — destination check failed" : "Done");
        planResult = r; planResultEpoch = at; runEndEpoch = at;
        // The copy has ended: nothing left to stop.
        hide("stop");
      } catch {}
    }
  }, { signal });
  if (signal.aborted) return;
  plannerStage = stage;
  const plannerLink = `<a href="${HF}/jobs/${runNs}/${plannerId}" target="_blank" rel="noopener">planner</a>`;
  if (planResult) {
    // The copiers' last lines, before the tallies of the final view.
    await copierLogsRead();
    if (!signal.aborted) finishRun(planResult, planResultEpoch);
  } else if (stopping || (stage === "CANCELED" && lines)) {
    // A canceled planner — the Stop button, even before the planner's first
    // line, or a cancel on the Jobs page — stops the whole copy: make sure no
    // Job of it is left, and say so.
    await stopCopy();
  } else if (!lines) {
    // Nothing to show: the planner ended before its first line, or its log
    // is gone.
    runEndEpoch = runStartEpoch; // nothing ran: the clock stays at 0
    hide("live"); stopBilling(); setKicker("Ready");
    const old = Date.now() - runStartEpoch > 86_400_000 ? " HF Jobs keeps the logs about 30 days." : "";
    $("form-msg").innerHTML = `The ${plannerLink} of this copy ended <b>${esc(String(stage).toLowerCase())}</b>, and its log is empty.${old}`;
    $("form-msg").className = "msg err";
  } else {
    // A planner that ends without PLAN_RESULT (timeout, crash): the copy
    // ended there, and the cost polling stops after its last minute is billed.
    runEndEpoch = lastLogEpoch || hubNow();
    hide("stop"); finishBilling();
    pausedNote = "";
    setKicker("Ended — no result");
    setPlan(`The ${plannerLink} ended <b>${esc(String(stage).toLowerCase())}</b> before its result: see its log.`);
    scheduleRender();
  }
}

$("run").onclick = async () => {
  const src = $("src").value.trim(), dst = $("dst").value.trim();
  const flavor = $("flavor").value;
  const rangeGib = Math.max(1, parseInt($("rangegib").value, 10) || 25);
  const inflight = Math.min(256, Math.max(1, parseInt($("inflight").value, 10) || 16));
  const timeoutSeconds = toSeconds($("timeout").value);
  // The plan was checked for this source, mode and keys (see planOutdated),
  // and they must not change while the account check below runs.
  const checked = lastPlan;
  const stale = () => !checked || checked.src !== src || lastPlan !== checked;
  const refuse = () => { $("form-msg").textContent = INPUTS_CHANGED; $("form-msg").className = "msg err"; };
  if (stale()) return refuse();
  if (!tokenOutlives(timeoutSeconds, "the copy", SHORTER_TIMEOUT)) return;
  if (!(await accountCanRunJobs())) return;
  if (stale()) return refuse();
  $("form-msg").textContent = ""; $("form-msg").className = "msg";
  const secrets = collectSecrets(src);

  // The plan's estimate, while the settings launched are that plan and its
  // size is known; none for a plan changed by hand or a listing cut short.
  const lp = checked.plan;
  const estimate = lp && !lp.partial && lp.usd != null && settingsArePlan(lp, flavor, rangeGib, inflight)
    ? { usd: fmtEstimate(lp.usd), usdNum: lp.usd } : null;
  startRunView({ ns: userNs, flavor, src, dst, estimate, startEpoch: hubNow() });

  runLabel = `s3ream-${Date.now().toString(36)}`;
  const extra = [
    "--plan",
    "--range-gib", String(rangeGib),
    "--max-inflight", String(inflight),
    "--launch-stagger-ms", "1500",
    "--copier-image", IMAGE,
    "--copier-flavor", flavor,
    "--jobs-namespace", userNs,
    "--run-label", runLabel,
  ];
  if ($("skip-existing").checked) extra.push("--skip-existing");
  // The planner carries the run label like its copiers: the whole run is one list.
  const labels = { [RUN_LABEL]: runLabel };
  if (estimate) labels[ESTIMATE_LABEL] = String(Math.round(estimate.usdNum * 1e6));

  try {
    // The planner runs on cheap cpu-basic — it only lists + orchestrates.
    const job = await runJob({ src, dst, extra, flavor: PLANNER_FLAVOR, timeoutSeconds, secrets, labels });
    plannerId = job.id; plannerStage = "running";
    if (job.createdAt) runStartEpoch = job.createdAt;
  } catch (e) {
    hide("stop");
    $("plan-status").insertAdjacentHTML("beforeend", `<div class="msg err">planner launch failed: ${esc(e.message)}</div>`);
    $("analyze").disabled = false;
    return;
  }
  setRunAddress(`${runNs}/${plannerId}`, true);
  setPlan(`Planner <a href="${HF}/jobs/${runNs}/${plannerId}" target="_blank" rel="noopener">${plannerId}</a> starting…`);
  await followRun();
  $("analyze").disabled = false;
};

// Show the copy that `ref` names (namespace/planner Job id): the copy of an
// address, after the sign-in.
async function attachRun(ref) {
  $("run").disabled = true; $("analyze").disabled = true;
  const fail = (html) => { $("form-msg").innerHTML = html; $("form-msg").className = "msg err"; $("analyze").disabled = false; };
  const r = parseRunRef(ref);
  if (!r) return fail(`The address names no copy: <code>run=${esc(ref)}</code> must be <code>namespace/planner-job-id</code>.`);
  let job;
  try {
    job = await getJob({ accessToken: token, namespace: r.ns, jobId: r.id });
  } catch (e) {
    return fail(`Cannot open the copy <code>${esc(ref)}</code>: ${esc(e.message)}. Is it a Job of your account?`);
  }
  const cmd = job.command || [];
  const label = job.labels && job.labels[RUN_LABEL];
  if (!cmd.includes("--plan") || !label) return fail(`The Job <code>${esc(ref)}</code> is not the planner of an hf-s3ream copy.`);
  setRunAddress(ref, false);
  fillForm(job);
  const arg = (flag) => { const i = cmd.indexOf(flag); return i >= 0 ? cmd[i + 1] : null; };
  const usd = parseInt((job.labels || {})[ESTIMATE_LABEL], 10) / 1e6;
  startRunView({
    ns: r.ns, flavor: arg("--copier-flavor") || "", src: cmd[1] || "", dst: cmd[2] || "",
    estimate: usd > 0 ? { usd: fmtEstimate(usd), usdNum: usd } : null,
    startEpoch: Date.parse(job.createdAt) || Date.now(),
  });
  plannerId = job.id; plannerStage = (job.status && job.status.stage) || null; runLabel = label;
  setPlan(`Planner <a href="${HF}/jobs/${runNs}/${plannerId}" target="_blank" rel="noopener">${plannerId}</a> · reading its log…`);
  // The copiers already ended: their logs are read a few at a time.
  const ended = {};
  try {
    for (const j of await listRunJobs(false)) {
      const st = j.status && j.status.stage;
      if (TERMINAL.includes(st)) ended[j.id] = st;
    }
  } catch (e) { console.warn("attach:", e.message); }
  await followRun(ended);
  $("analyze").disabled = false;
}

// The form shows the copy on the page, as after Run: its source, destination
// and settings. The keys are not in the Job: to run the copy again, enter
// them and Analyze.
function fillForm(job) {
  const cmd = job.command || [];
  const arg = (flag) => { const i = cmd.indexOf(flag); return i >= 0 ? cmd[i + 1] : null; };
  $("src").value = cmd[1] || "";
  $("dst").value = cmd[2] || "";
  $("public").checked = cmd.includes("--no-sign-request");
  applySourceMode();
  applySourceService();
  $("skip-existing").checked = cmd.includes("--skip-existing");
  const flavor = arg("--copier-flavor");
  if (flavor && [...$("flavor").options].some((o) => o.value === flavor)) $("flavor").value = flavor;
  if (arg("--range-gib")) $("rangegib").value = arg("--range-gib");
  if (arg("--max-inflight")) $("inflight").value = arg("--max-inflight");
  const timeoutS = job.timeout || job.timeoutSeconds;
  if (timeoutS) $("timeout").value = `${Math.ceil(timeoutS / 3600)}h`;
  $("region").value = (job.environment && job.environment.AWS_REGION) || "";
}

// ---------- demo mode ----------
// ?demo — a big-file copy; &files — a commit-bound one (many small files);
// &done — the finished view; &stopped — the view after Stop; &stall — the
// whole fleet stops committing (the red alarm after a minute);
// &analyze — the Analyze result for a sized source (&files: many small files;
// &partial: a very large bucket whose listing was cut short).
// Synthetic data through the real code paths: chart, band, range map, table, costs.
let demo = false; // demo mode: costs are synthetic, nothing is read from the Hub
function startDemo() {
  demo = true;
  // The form too, so its controls can be exercised without signing in.
  hide("signin"); show("form"); show("live");
  userNs = "demo"; runNs = userNs;
  const q = new URLSearchParams(location.search);
  const small = q.has("files"), stallDemo = q.has("stall"), doneDemo = q.has("done");
  if (q.has("analyze")) {
    hide("live"); show("analysis"); canPay = true;
    // DRYRUN_PLAN lines as the binary prints them for these sources.
    const base = { launch_stagger_ms: 1500, planner_flavor: "cpu-basic", copier_flavor: "cpu-performance", copier_usd_hr: 1.9 };
    const [total, count, plan] = q.has("partial")
      ? [4_009_448_772_827, 79_000, { ...base, range_gib: 187, max_inflight: 64, timeout_s: 86400, commit_bound: false,
        partial: true, copiers: null, wall_s: null, usd: null, min_copiers: 20, min_wall_s: 223, min_usd: 2.9784 }]
      : small
        ? [1.4 * 2 ** 40, 2_100_000, { ...base, range_gib: 359, max_inflight: 2, timeout_s: 7200, commit_bound: true,
          partial: false, copiers: 4, wall_s: 2100, usd: 2.5079 }]
        : [107.3 * 2 ** 40, 500_009, { ...base, range_gib: 430, max_inflight: 64, timeout_s: 7200, commit_bound: false,
          partial: false, copiers: 256, wall_s: 1653, usd: 63.923 }];
    const listed = plan.partial
      ? `S3 read OK — listed <b>${count.toLocaleString()}+</b> objects in ${DRY_RUN_LIST_S / 60} min, then stopped: the planner lists the rest`
      : `S3 read OK — listed <b>${count.toLocaleString()}</b> objects`;
    $("checks").innerHTML =
      checkLine("ok", "bucket <b>demo/s3ream</b> created, <b>private</b> — write OK") +
      checkLine("ok", "billing — Jobs run on <b>demo</b>'s account, billed per started minute") +
      checkLine("ok", listed);
    showPlan({ count, total_bytes: total, median: total / count, pct_le_16mib: small ? 100 : 0 }, plan, "s3://demo/", true);
    $("run").disabled = false;
    return;
  }
  setKicker("Copying…");
  const N = small ? 2 : 24;
  const RANGE_BYTES = small ? 700 * 2 ** 30 : 430 * 2 ** 30;
  const RANGE_FILES = small ? 1_050_000 : 1950;
  const RATE = small ? 0.03 / 60 : 1.9 / 60; // $ per billed minute
  for (let i = 0; i < N; i++) {
    ranges[i] = { idx: i, files: RANGE_FILES + i * 7, bytes: RANGE_BYTES, jobId: `demo${String(i).padStart(4, "0")}ab`, attempts: i === 7 ? 2 : 1 };
    planTotalFiles += ranges[i].files; planTotalBytes += ranges[i].bytes;
  }
  rangesCut = N; planDone = true; hasHf = true; hasCommit = true;
  plannerId = "demoplanner01"; plannerStage = "running"; runFlavor = small ? "cpu-upgrade" : "cpu-performance";
  runDst = "demo/s3ream";
  runEstimate = { usd: small ? "$0.08" : "$22", usdNum: small ? 0.08 : 22 };
  billingState = "ok";
  $("live-details").open = true; // demo showcases the full instrument
  setPlan(`Plan complete: <b>${N}</b> ranges · <b>${planTotalFiles.toLocaleString()}</b> files · ${fmtSize(planTotalBytes)} — copying…`);
  // Back-date history so the chart opens with a real line: the steps of one
  // stand-in copier until now, then the copiers' own steps.
  const HIST = small ? 2160 : 900;
  runStartEpoch = Date.now() - HIST * 1000;
  for (let t = 0; t < HIST; t += 3) {
    const ramp = Math.min(1, t / 60);
    const s3 = small ? ramp * (420 + 90 * Math.sin(t / 50)) : ramp * (16000 + 4500 * Math.sin(t / 80) + 1500 * Math.sin(t / 13));
    const cr = small ? ramp * (600 + 120 * Math.sin(t / 45) + 40 * Math.sin(t / 7)) : ramp * (40 + 12 * Math.sin(t / 60));
    stepRate("history", runStartEpoch + t * 1000, s3, s3 * 0.94, cr);
  }
  stepRate("history", Date.now(), 0, 0, 0);
  const stage = (i) => (small ? "running" : i < 6 ? "COMPLETED" : i < 18 ? "running" : "scheduling");
  const tick = () => {
    if (runDone) return; // stopped: the view is final
    const now = (Date.now() - runStartEpoch) / 1000;
    for (let i = 0; i < N; i++) {
      const st = stage(i);
      const id = ranges[i].jobId;
      const cs = copierState[id] || (copierState[id] = { idx: i, stage: st });
      cs.stage = st;
      if (st === "COMPLETED") {
        cs.bytes = RANGE_BYTES; cs.files = ranges[i].files; cs.committed = ranges[i].files;
        cs.speed = 0; cs.hf = 0; cs.crate = 0; cs.elapsed = 330 + 9 * i;
      }
      if (st === "running") {
        const stalled = !small && i === 9;
        cs.elapsed = small ? now - 30 : 60 + 25 * (i % 7);
        cs.speed = stalled ? 0 : small
          ? Math.max(0, 210 + 40 * Math.sin(performance.now() / 9000 + i))
          : Math.max(0, 1300 + 160 * Math.sin(performance.now() / 9000 + i) + 40 * Math.random());
        cs.hf = cs.speed * 0.94;
        const startFrac = small ? 0.62 + 0.04 * i : 0.08 + 0.8 * ((i * 5) % 12) / 12;
        cs.bytes = Math.min(RANGE_BYTES, (cs.bytes || startFrac * RANGE_BYTES) + cs.speed * 2 ** 20);
        cs.files = Math.min(ranges[i].files, Math.round(ranges[i].files * (cs.bytes / RANGE_BYTES)));
        // Committed trails uploaded — commits pipeline behind uploads. The
        // `stall` variant: the fleet stops committing while uploads keep
        // flowing → aggregate rate 0, backlog grows → the red alarm.
        cs.committed = (stalled || stallDemo) ? (cs.committed || Math.round(cs.files * 0.5)) : Math.round(cs.files * 0.995);
        cs.crate = (stalled || stallDemo) ? 0 : small ? Math.round(300 + 50 * Math.sin(performance.now() / 7000 + i)) : 2;
        cs.phase = "uploading";
        cs.retries = i === 8 ? 3 : 0;
        cs.zeroTicks = stalled ? (cs.zeroTicks || 0) + 1 : 0;
        cs.finS = null; cs.inflightN = 24; cs.shards = stalled ? 0 : i % 2;
      }
      stepRate(id, Date.now(), cs.speed || 0, cs.hf || 0, cs.crate || 0);
      if (st !== "scheduling") jobCost[id] = { minutes: Math.ceil((cs.elapsed || 0) / 60) + 1, usd: (Math.ceil((cs.elapsed || 0) / 60) + 1) * RATE, flavor: runFlavor };
    }
    jobCost[plannerId] = { minutes: Math.ceil(now / 60), usd: Math.ceil(now / 60) * (0.01 / 60), flavor: PLANNER_FLAVOR };
    scheduleRender();
  };
  for (let k = 0; k < 5; k++) tick(); // warm up zeroTicks → the stalled state shows
  show("stop");
  if (q.has("stopped")) { stopCopy(); return; }
  if (doneDemo) {
    for (let i = 0; i < N; i++) {
      const cs = copierState[ranges[i].jobId];
      Object.assign(cs, { stage: "COMPLETED", bytes: RANGE_BYTES, files: ranges[i].files, committed: ranges[i].files,
        speed: 0, hf: 0, crate: 0, zeroTicks: 0, shards: 0, elapsed: cs.elapsed || 340 + 11 * i });
      jobCost[ranges[i].jobId] = { minutes: Math.ceil(cs.elapsed / 60) + 1, usd: (Math.ceil(cs.elapsed / 60) + 1) * RATE, flavor: runFlavor };
      stepRate(ranges[i].jobId, Date.now(), 0, 0, 0);
    }
    plannerStage = "completed"; billingFinal = true;
    setKicker("Done");
    setPlan(`Done: <b>${N}</b>/${N} ranges completed · 1 retried.`);
    verifyResult = null;
    finishRun({ completed: N, ranges: N, failed: 0, retried: 1, verified: true }, Date.now());
    stopBilling(); billingFinal = true; scheduleRender();
    return;
  }
  setInterval(tick, 1000);
}

init();
