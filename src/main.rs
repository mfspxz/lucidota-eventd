//! eventd — tokio stdio event daemon.
//!
//! Watches: files (inotify, debounced), ledger tail (byte-offset, pattern
//! match), intervals (change-detected command runs). Actions run as
//! subprocesses — no agent/worker turn is woken unless the action reports
//! something worth human attention. Every fired event lands in the outbox
//! (events.jsonl), which hooks poll to decide agent wakes.
//!
//! stdio protocol (newline-delimited JSON on stdin) — UNCHANGED:
//!   {"cmd":"status"} -> {"ok":true,"watches":[...],"uptime_secs":N}
//!   {"cmd":"emit","kind":"...","detail":"..."} -> manual outbox emit
//!   {"cmd":"reload"} -> re-read config, respawn watches
//!   {"cmd":"stop"} -> graceful shutdown
//!
//! Config layering (highest precedence last): eventd.toml file <
//! EVENTD_* environment variables < CLI flags (--state-dir, --outbox,
//! --heartbeat-secs). The TOML file format is unchanged.
//!
//! Optional webhook: when `webhook_url` is set, every emitted event is
//! POSTed (best-effort, bounded retries + deadline) as JSON.

use anyhow::Context as _;
use backon::{ExponentialBuilder, Retryable};
use clap::Parser;
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, Mutex};
use tokio::time::{sleep, timeout};
use tracing::{debug, error, info, info_span, warn};

// ---------------------------------------------------------------- errors

/// Typed errors for the daemon's own failure modes. anyhow carries them
/// across the daemon loop with context; callers that need to distinguish
/// kinds match on this enum instead of parsing strings.
#[derive(Debug, thiserror::Error)]
enum EventdError {
    #[error("config file {path} is invalid: {source}")]
    BadConfig {
        path: PathBuf,
        #[source]
        source: config::ConfigError,
    },
    #[error("state dir {path} is not usable: {source}")]
    BadStateDir {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

// ---------------------------------------------------------------- config

#[derive(Debug, Clone, Deserialize)]
struct Config {
    #[serde(default = "default_state_dir")]
    state_dir: String,
    #[serde(default = "default_outbox")]
    outbox: String,
    #[serde(default = "default_heartbeat")]
    heartbeat_path: String,
    #[serde(default = "default_heartbeat_secs")]
    heartbeat_secs: u64,
    #[serde(default)]
    watch: Vec<Watch>,
    // webhook (optional; empty url = disabled)
    #[serde(default)]
    webhook_url: String,
    #[serde(default = "default_webhook_timeout")]
    webhook_timeout_secs: u64,
    #[serde(default = "default_webhook_retries")]
    webhook_max_retries: u32,
    #[serde(default = "default_webhook_deadline")]
    webhook_deadline_secs: u64,
    // backpressure (Wave 1A, 2026-12-04): bounds for the fabric-graph
    // admission decision consulted in Ctx::emit(). Depth source is the
    // in-flight action count (see Ctx::emit) — eventd tracks no consumer
    // offsets, so outbox-growth bounding stays UNKNOWN until consumers
    // report offsets (Lane C wiring plan §1).
    #[serde(default = "default_bp_max_queued")]
    bp_max_queued: usize,
    #[serde(default = "default_bp_elevated_pct")]
    bp_elevated_pct: u8,
    #[serde(default = "default_bp_critical_pct")]
    bp_critical_pct: u8,
    // dedup (Wave 1A, 2026-12-04): an event whose content digest was seen
    // within this window is a duplicate delivery and is not re-appended.
    #[serde(default = "default_dedup_window_secs")]
    dedup_window_secs: u64,
    // persistent backlog bound (OD-3, operator decision 2026-12-04: bound
    // BOTH in-flight work AND persistent backlog growth — "limiting
    // concurrency alone does not prevent storage exhaustion"). Hard cap
    // on outbox size in bytes; at the cap, emit REFUSES with a surfaced,
    // logged outcome — no silent drops, no silent truncation. Rotation /
    // archival of the outbox is a consumer-side concern; this daemon
    // never destroys persisted events to make room.
    #[serde(default = "default_bp_max_outbox_bytes")]
    bp_max_outbox_bytes: u64,
    // DLQ (Lane 7, 2026-12-04): bounded dead-letter store for events that
    // fail delivery/handling. All keys defaulted — existing configs
    // (and eventd.toml's signature) are unaffected.
    #[serde(default = "default_dlq_max_bytes")]
    dlq_max_bytes: u64,
    #[serde(default = "default_dlq_max_entries")]
    dlq_max_entries: usize,
    #[serde(default = "default_dlq_max_attempts")]
    dlq_max_attempts: u32,
    /// Empty = <state_dir>/dlq.jsonl.
    #[serde(default)]
    dlq_path: String,
    // Consumer-acknowledged archival (Lane 1 final gates, 2026-12-04):
    // when the outbox reaches archive_threshold_pct of the OD-3 cap,
    // emit attempts to archive the fully-consumed prefix (see
    // mod archive). archive_dir empty = <state_dir>/archive.
    #[serde(default = "default_archive_threshold_pct")]
    archive_threshold_pct: u8,
    #[serde(default)]
    archive_dir: String,
    #[serde(default)]
    consumer: Vec<ConsumerCfg>,
}

fn default_dlq_max_bytes() -> u64 {
    // 16 MiB: two orders below the outbox cap; the DLQ is a failure
    // buffer, not a second outbox.
    16_777_216
}
fn default_dlq_max_entries() -> usize {
    10_000
}
fn default_dlq_max_attempts() -> u32 {
    5
}

/// One registered outbox consumer and the offset file that proves how
/// much of the outbox it has consumed. unit "lines" = the file holds a
/// line count (the hook consumers); unit "bytes" = a byte offset into
/// the outbox (the ke003 FalkorDB ingester). Archival may only remove
/// the prefix EVERY registered consumer has passed, and it translates
/// every offset file by the archived counts in the same operation —
/// the line-offset consumers compare `wc -l` against their stored
/// offset, so an untranslated removal would corrupt their position.
#[derive(Debug, Clone, Deserialize)]
struct ConsumerCfg {
    name: String,
    offset_file: String,
    #[serde(default = "default_consumer_unit")]
    unit: String,
}

fn default_consumer_unit() -> String {
    "lines".into()
}

fn default_archive_threshold_pct() -> u8 {
    75
}

fn default_bp_max_outbox_bytes() -> u64 {
    // 256 MiB. Production outbox at Wave 1A start: ~14 MiB / 61k lines.
    268_435_456
}

/// OD-3 backlog admission: pure, so the cap behavior is unit-testable.
/// Refuses iff the current outbox size is already at or over the cap.
fn backlog_admits(current_bytes: u64, cap_bytes: u64) -> bool {
    current_bytes < cap_bytes
}

fn default_bp_max_queued() -> usize {
    64
}
fn default_bp_elevated_pct() -> u8 {
    70
}
fn default_bp_critical_pct() -> u8 {
    90
}
fn default_dedup_window_secs() -> u64 {
    300
}

fn default_state_dir() -> String {
    "~/workspace/eventd/state".into()
}
fn default_outbox() -> String {
    "~/workspace/eventd/state/events.jsonl".into()
}
fn default_heartbeat() -> String {
    "~/workspace/eventd/state/heartbeat".into()
}
fn default_heartbeat_secs() -> u64 {
    30
}
fn default_webhook_timeout() -> u64 {
    10
}
fn default_webhook_retries() -> u32 {
    3
}
fn default_webhook_deadline() -> u64 {
    60
}

#[derive(Debug, Clone, Deserialize)]
struct Watch {
    id: String,
    kind: String, // "file" | "ledger" | "interval"
    // file
    #[serde(default)]
    paths: Vec<String>,
    #[serde(default)]
    recursive_paths: Vec<String>,
    #[serde(default)]
    ignore_dirs: Vec<String>,
    #[serde(default = "default_debounce")]
    debounce_secs: u64,
    // ledger
    #[serde(default)]
    path: String,
    #[serde(default)]
    pattern: String,
    // interval
    #[serde(default)]
    every_secs: u64,
    #[serde(default)]
    on_change_only: bool,
    #[serde(default)]
    fire_on_exit: Vec<i32>,
    // common
    #[serde(default = "default_run")]
    run: String,
    #[serde(default = "default_emit_kind")]
    emit_kind: String,
    #[serde(default = "default_action_timeout")]
    action_timeout_secs: u64,
}

fn default_debounce() -> u64 {
    10
}
fn default_run() -> String {
    "true".into()
}
fn default_emit_kind() -> String {
    "watch.fired".into()
}
fn default_action_timeout() -> u64 {
    600
}

// ---------------------------------------------------------------- CLI

/// CLI flags. --daemon / --check / --config keep their exact historical
/// names (restart.sh depends on them). The extra flags override the
/// config file (and env) for the keys operators touch most.
#[derive(Parser, Debug, Clone)]
#[command(name = "eventd", version, about = "tokio stdio event daemon")]
struct Args {
    /// Run as a daemon (reads the stdio protocol on stdin).
    #[arg(long)]
    daemon: bool,
    /// Validate the config and exit.
    #[arg(long)]
    check: bool,
    /// Path to the TOML config file.
    #[arg(long, value_name = "PATH")]
    config: Option<PathBuf>,
    /// Override state_dir from the config file.
    #[arg(long, value_name = "DIR")]
    state_dir: Option<String>,
    /// Override outbox path from the config file.
    #[arg(long, value_name = "PATH")]
    outbox: Option<String>,
    /// Override heartbeat interval (seconds) from the config file.
    #[arg(long, value_name = "SECS")]
    heartbeat_secs: Option<u64>,
}

// ---------------------------------------------------------------- events

#[derive(Debug, Clone, Serialize)]
struct Event {
    /// 128-bit random correlation id (hex). Actions receive it as EVENT_ID,
    /// so action logs, the outbox line, and the webhook POST all join up.
    /// Additive field — readers that ignore unknown keys are unaffected.
    id: String,
    /// Chain correlation id (Lane 7, 2026-12-04): minted at ingress when
    /// absent (Ctx::emit is the choke point), propagated to actions as
    /// EVENT_CORRELATION_ID and accepted back on stdio emit, so every hop
    /// of a derived-event chain shares one id end-to-end. Additive field.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    correlation_id: String,
    /// RFC3339 UTC timestamp (jiff). The alert hook greps kind/exit and the
    /// watchdog uses the heartbeat file's mtime, so the format upgrade from
    /// epoch-millis is safe for all known consumers.
    ts: String,
    watch_id: String,
    kind: String,
    exit: i32,
    #[serde(skip_serializing_if = "String::is_empty")]
    output: String,
    /// Stable source identity for dedup (Lane 1, 2026-12-04): set by the
    /// producing watch/call site from the source's own identity space —
    /// ledger byte offset, per-watch monotonic sequence, or a caller's
    /// idempotency key. Empty = no stable identity; such events are
    /// never deduplicated (each emission is a distinct event).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    source_key: String,
}

impl Event {
    fn new(
        id: String,
        watch_id: impl Into<String>,
        kind: impl Into<String>,
        exit: i32,
        output: impl Into<String>,
    ) -> Self {
        Self {
            id,
            correlation_id: String::new(),
            ts: now_iso(),
            watch_id: watch_id.into(),
            kind: kind.into(),
            exit,
            output: output.into(),
            source_key: String::new(),
        }
    }

    fn with_source_key(mut self, key: impl Into<String>) -> Self {
        self.source_key = key.into();
        self
    }

    fn with_correlation(mut self, correlation_id: String) -> Self {
        self.correlation_id = correlation_id;
        self
    }
}

fn now_iso() -> String {
    jiff::Timestamp::now().to_string()
}

/// 128-bit random id, hex-encoded. Uniqueness is probabilistic (2^-122
/// collision at these volumes is not a thing we plan for); the point is
/// correlation, not identity.
fn new_event_id() -> String {
    let v: u128 = rand::rng().random();
    format!("{:032x}", v)
}

fn expand(p: &str) -> PathBuf {
    if let Some(rest) = p.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(p)
}

// ---------------------------------------------------------------- webhook

/// Webhook delivery failure modes. Only network failures and 5xx are
/// retryable — a 4xx means the receiver rejected the payload and retrying
/// is just load.
#[derive(Debug, thiserror::Error)]
enum WebhookError {
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("server error: {0}")]
    Retryable(reqwest::StatusCode),
    #[error("client error (not retried): {0}")]
    Fatal(reqwest::StatusCode),
}

impl WebhookError {
    fn is_retryable(&self) -> bool {
        match self {
            WebhookError::Http(e) => e.is_timeout() || e.is_connect(),
            WebhookError::Retryable(_) => true,
            WebhookError::Fatal(_) => false,
        }
    }
}

#[derive(Clone)]
struct Webhook {
    client: reqwest::Client,
    url: String,
    max_retries: u32,
    deadline: Duration,
}

impl Webhook {
    /// None when no webhook_url is configured, or when the client cannot
    /// be built (logged, daemon continues without webhook).
    fn new(cfg: &Config) -> Option<Self> {
        let url = cfg.webhook_url.trim();
        if url.is_empty() {
            return None;
        }
        // Explicit per-request timeout: a webhook POST without one is a
        // hang waiting to happen. Floor of 5s keeps a typo'd 0/1 sane.
        let req_timeout = Duration::from_secs(cfg.webhook_timeout_secs.max(5));
        match reqwest::Client::builder().timeout(req_timeout).build() {
            Ok(client) => {
                info!(
                    url = %url,
                    timeout_secs = req_timeout.as_secs(),
                    "webhook delivery enabled"
                );
                Some(Self {
                    client,
                    url: url.to_string(),
                    // Sanity cap even if the config asks for more: retries
                    // are bounded by policy, not by typo.
                    max_retries: cfg.webhook_max_retries.min(10),
                    deadline: Duration::from_secs(cfg.webhook_deadline_secs.max(15)),
                })
            }
            Err(e) => {
                warn!("webhook disabled: cannot build http client: {}", e);
                None
            }
        }
    }

    /// Best-effort POST with bounded retries. Never panics, never blocks
    /// the caller: emit() spawns this. Total worst case is
    /// deadline + one in-flight request timeout.
    /// Returns true iff delivered; false means the caller dead-letters
    /// (Lane 7: a webhook failure is a delivery failure, never a drop).
    async fn post_event(&self, body: &str) -> bool {
        let span = info_span!("webhook.post", url = %self.url);
        let _g = span.enter();
        let backoff = ExponentialBuilder::default()
            .with_min_delay(Duration::from_millis(500))
            .with_max_delay(Duration::from_secs(10))
            .with_max_times(self.max_retries as usize)
            .with_jitter();
        let url = self.url.clone();
        let client = self.client.clone();
        let body = body.to_owned();
        let op = move || {
            let (url, client, body) = (url.clone(), client.clone(), body.clone());
            async move {
                let resp = client
                    .post(&url)
                    .header("content-type", "application/json")
                    .body(body)
                    .send()
                    .await
                    .map_err(WebhookError::Http)?;
                let status = resp.status();
                if status.is_success() {
                    Ok(())
                } else if status.is_server_error() {
                    Err(WebhookError::Retryable(status))
                } else {
                    Err(WebhookError::Fatal(status))
                }
            }
        };
        // The deadline is the outer bound: retries are capped AND the
        // whole attempt sequence cannot exceed it. Nothing here is unbounded.
        match timeout(
            self.deadline,
            op.retry(&backoff)
                .when(|e: &WebhookError| e.is_retryable()),
        )
        .await
        {
            Ok(Ok(())) => {
                debug!("webhook delivered");
                true
            }
            Ok(Err(e)) => {
                warn!("webhook giving up: {}", e);
                false
            }
            Err(_) => {
                warn!(
                    "webhook deadline exceeded ({}s); dead-lettering event",
                    self.deadline.as_secs()
                );
                false
            }
        }
    }
}

// ---------------------------------------------------------------- daemon ctx

/// Backpressure decision type, vendored verbatim in semantics from
/// fabric-graph/backpressure.rs (dispatch-fabric, T057) under the Wave 1A
/// operator correction (2026-12-04): a pure function of queue depth —
/// deterministic watermarks, admission rejects iff depth >= max_queued,
/// and a rejection must be surfaced, never silently dropped. Vendored
/// rather than path-depended because eventd is a standalone repo with no
/// fabric dependency and the hard gate for the cross-repo path dep has
/// not run; the decision logic and its tests below mirror the source.
mod backpressure {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum PressureLevel {
        Normal,
        Elevated,
        Critical,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Admission {
        Admit,
        RejectBackpressure,
    }

    #[derive(Debug, Clone, Copy)]
    pub struct Backpressure {
        max_queued: usize,
        elevated_pct: u8,
        critical_pct: u8,
    }

    impl Backpressure {
        /// Mirrors fabric QueueBounds::new validation:
        /// max_queued >= 1 and 0 < elevated < critical <= 100.
        pub fn new(max_queued: usize, elevated_pct: u8, critical_pct: u8) -> Option<Self> {
            if max_queued == 0
                || elevated_pct == 0
                || critical_pct == 0
                || elevated_pct >= critical_pct
                || critical_pct > 100
            {
                return None;
            }
            Some(Self {
                max_queued,
                elevated_pct,
                critical_pct,
            })
        }

        fn elevated_at(&self) -> usize {
            self.max_queued
                .saturating_mul(self.elevated_pct as usize)
                .saturating_add(99)
                / 100
        }

        fn critical_at(&self) -> usize {
            self.max_queued
                .saturating_mul(self.critical_pct as usize)
                .saturating_add(99)
                / 100
        }

        pub fn level(&self, queued: usize) -> PressureLevel {
            if queued >= self.critical_at() {
                PressureLevel::Critical
            } else if queued >= self.elevated_at() {
                PressureLevel::Elevated
            } else {
                PressureLevel::Normal
            }
        }

        pub fn admit(&self, queued: usize) -> Admission {
            if queued >= self.max_queued {
                Admission::RejectBackpressure
            } else {
                Admission::Admit
            }
        }
    }
}

/// Why an event was dead-lettered. Closed set: a new failure mode gets a
/// new code here, never a free-text reason nobody can count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DlqReason {
    OutboxWriteFailed,
    BackpressureRejected,
    BacklogFull,
    WebhookDeliveryFailed,
}

impl DlqReason {
    fn code(&self) -> &'static str {
        match self {
            DlqReason::OutboxWriteFailed => "OUTBOX_WRITE_FAILED",
            DlqReason::BackpressureRejected => "BACKPRESSURE_REJECTED",
            DlqReason::BacklogFull => "BACKLOG_FULL",
            DlqReason::WebhookDeliveryFailed => "WEBHOOK_DELIVERY_FAILED",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DlqEntry {
    event: serde_json::Value,
    reason: String,
    /// Delivery attempts so far (the original failure counts as 1).
    attempts: u32,
    first_failed_ts: String,
    last_attempt_ts: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DlqPush {
    Stored,
    /// At a configured bound: refused, surfaced — never truncated into.
    Full,
    Failed,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct DlqReplayReport {
    replayed: usize,
    still_dead: usize,
    exhausted: usize,
    remaining: usize,
}

/// Bounded dead-letter store (Lane 7). Append-only JSONL beside the
/// outbox; replay rewrites via tmp+rename under the same lock, so a
/// kill -9 leaves either the old or the new file, never a torn mix
/// (and startup torn-tail recovery covers the append path).
#[derive(Clone)]
struct Dlq {
    path: PathBuf,
    lock: std::sync::Arc<Mutex<()>>,
    max_bytes: u64,
    max_entries: usize,
    max_attempts: u32,
}

impl Dlq {
    fn new(path: PathBuf, max_bytes: u64, max_entries: usize, max_attempts: u32) -> Self {
        Self {
            path,
            lock: std::sync::Arc::new(Mutex::new(())),
            max_bytes,
            max_entries,
            max_attempts,
        }
    }

    fn read_entries(&self) -> Vec<DlqEntry> {
        let Ok(text) = std::fs::read_to_string(&self.path) else {
            return Vec::new();
        };
        text.lines()
            .filter_map(|l| serde_json::from_str::<DlqEntry>(l).ok())
            .collect()
    }

    async fn status(&self) -> (usize, u64) {
        let _l = self.lock.lock().await;
        let bytes = std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        (self.read_entries().len(), bytes)
    }

    /// Append one entry unless a bound is reached. Bounds are checked
    /// under the lock against the live file, so concurrent failures
    /// cannot overshoot by more than the entries already in flight.
    async fn push(&self, ev: &Event, reason: DlqReason) -> DlqPush {
        let _l = self.lock.lock().await;
        let bytes = std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        if bytes >= self.max_bytes {
            warn!(dlq = %self.path.display(), bytes, cap = self.max_bytes, "DLQ byte cap reached: dead-letter refused (surfaced, not silent)");
            return DlqPush::Full;
        }
        if self.read_entries().len() >= self.max_entries {
            warn!(dlq = %self.path.display(), cap = self.max_entries, "DLQ entry cap reached: dead-letter refused (surfaced, not silent)");
            return DlqPush::Full;
        }
        let entry = DlqEntry {
            event: serde_json::to_value(ev).unwrap_or(serde_json::Value::Null),
            reason: reason.code().to_string(),
            attempts: 1,
            first_failed_ts: ev.ts.clone(),
            last_attempt_ts: now_iso(),
        };
        let line = match serde_json::to_string(&entry) {
            Ok(l) => l,
            Err(_) => return DlqPush::Failed,
        };
        use std::io::Write as _;
        match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
        {
            Ok(mut f) => match f.write_all(format!("{}\n", line).as_bytes()) {
                Ok(()) => DlqPush::Stored,
                Err(e) => {
                    warn!("dlq append failed: {}", e);
                    DlqPush::Failed
                }
            },
            Err(e) => {
                warn!("dlq open failed: {}", e);
                DlqPush::Failed
            }
        }
    }
}

/// Outcome of one Ctx::emit() call. The stdio emit command acks on this,
/// so every non-persisted outcome is surfaced to the caller by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EmitOutcome {
    Persisted,
    /// Same content digest seen within the dedup window: duplicate
    /// delivery, intentionally not appended.
    Duplicate,
    /// Backpressure admission refused at current in-flight depth.
    BackpressureRejected,
    /// OD-3: persistent outbox backlog is at its byte cap; refused,
    /// surfaced, and logged — the persisted backlog is never truncated
    /// or shed silently to make room.
    BacklogFull,
    /// Outbox append failed.
    Failed,
    /// A gate refused the event but it was persisted to the DLQ:
    /// not delivered, not lost — replayable after the cause is fixed.
    DeadLettered,
}

struct Ctx {
    cfg: Config,
    state_dir: PathBuf,
    outbox: PathBuf,
    outbox_lock: Mutex<()>,
    started: jiff::Timestamp,
    webhook: Option<Webhook>,
    /// Admission controller consulted before every outbox append.
    bp: backpressure::Backpressure,
    /// In-flight watch actions (the depth source for `bp`).
    in_flight: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// Dedup: content digest -> last-seen epoch millis. Seeded from the
    /// existing outbox at startup (digests inside the window only), so
    /// dedup survives restarts. Shared (Arc) across config reloads.
    seen: std::sync::Arc<Mutex<std::collections::HashMap<String, i64>>>,
    /// Dead-letter store for failed deliveries (Lane 7). Shared (Clone =
    /// Arc internals) across config reloads, like `seen`.
    dlq: Dlq,
    /// Per-watch monotonic sequence counters (see next_seq). Shared
    /// (Arc) across config reloads, like `seen`.
    seqs: std::sync::Arc<Mutex<std::collections::HashMap<String, u64>>>,
}

/// LEGACY content identity (pre-Lane-1): sha256 over (watch, kind, exit,
/// output). Retained ONLY as the seeding fallback for outbox lines written
/// before source_key existed. It is no longer the dedup key for new
/// events: identical payloads can be distinct legitimate events.
fn event_digest(watch_id: &str, kind: &str, exit: i32, output: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(watch_id.as_bytes());
    h.update(b"\0");
    h.update(kind.as_bytes());
    h.update(b"\0");
    h.update(exit.to_string().as_bytes());
    h.update(b"\0");
    h.update(output.as_bytes());
    format!("{:x}", h.finalize())
}

/// Seed the dedup set from the outbox: parse each line, keep digests whose
/// event ts falls inside the dedup window ending now.
fn seed_seen_from_outbox(outbox: &Path, window_secs: u64) -> std::collections::HashMap<String, i64> {
    let mut map = std::collections::HashMap::new();
    let Ok(text) = std::fs::read_to_string(outbox) else {
        return map;
    };
    let now_ms = jiff::Timestamp::now().as_millisecond();
    let window_ms = (window_secs as i64).saturating_mul(1000);
    for line in text.lines() {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        let ts_ms = v
            .get("ts")
            .and_then(|t| t.as_str())
            .and_then(|t| t.parse::<jiff::Timestamp>().ok())
            .map(|t| t.as_millisecond())
            .unwrap_or(0);
        if now_ms - ts_ms > window_ms {
            continue;
        }
        let watch_id = v.get("watch_id").and_then(|x| x.as_str()).unwrap_or("");
        let d = match v.get("source_key").and_then(|x| x.as_str()) {
            Some(k) if !k.is_empty() => dedup_key(watch_id, k),
            _ => format!(
                "content:{}",
                event_digest(
                    watch_id,
                    v.get("kind").and_then(|x| x.as_str()).unwrap_or(""),
                    v.get("exit").and_then(|x| x.as_i64()).unwrap_or(0) as i32,
                    v.get("output").and_then(|x| x.as_str()).unwrap_or(""),
                )
            ),
        };
        map.insert(d, ts_ms);
    }
    map
}

/// The dedup key for a new event: stable source identity, never content.
/// Two emissions are the same event iff they carry the same
/// (watch_id, source_key). An event with no source_key has no dedup key
/// and is always persisted — identical payloads that are distinct events
/// must both be delivered (operator correction, 2026-12-04).
fn dedup_key(watch_id: &str, source_key: &str) -> String {
    format!("id:{}:{}", watch_id, source_key)
}

impl Ctx {
    /// Per-watch monotonic sequence, persisted at
    /// state_dir/seq_<watch>.txt so a restart never reuses a number.
    /// This is the stable identity space for file/interval watches,
    /// whose sources have no offset of their own.
    async fn next_seq(&self, watch_id: &str) -> u64 {
        let safe: String = watch_id
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
            .collect();
        let path = self.state_dir.join(format!("seq_{}.txt", safe));
        let mut map = self.seqs.lock().await;
        let cur = match map.get(watch_id) {
            Some(&v) => v,
            None => tokio::fs::read_to_string(&path)
                .await
                .ok()
                .and_then(|t| t.trim().parse().ok())
                .unwrap_or(0),
        };
        let next = cur + 1;
        map.insert(watch_id.to_string(), next);
        let _ = tokio::fs::write(&path, next.to_string()).await;
        next
    }

    /// Attempt consumer-acknowledged archival of the outbox's consumed
    /// prefix (Lane 1). Holds outbox_lock so no append can race the
    /// rewrite; archival is rare (threshold-triggered) and the blocking
    /// file work is bounded by the outbox size. Returns the outcome for
    /// logging/acks; never panics, never sheds unconsumed events.
    async fn try_archive(&self) -> archive::ArchiveOutcome {
        let archive_dir = if self.cfg.archive_dir.trim().is_empty() {
            self.state_dir.join("archive")
        } else {
            expand(&self.cfg.archive_dir)
        };
        let ack_dir = self.state_dir.join("consumers");
        let consumers: Vec<(String, PathBuf, String)> = self
            .cfg
            .consumer
            .iter()
            .map(|c| (c.name.clone(), expand(&c.offset_file), c.unit.clone()))
            .collect();
        let _l = self.outbox_lock.lock().await;
        archive::try_archive(&self.outbox, &archive_dir, &consumers, &ack_dir)
    }

    /// Append the event to the outbox, behind two Wave 1A gates:
    ///
    /// 1. DEDUP (Lane 1 identity correction, 2026-12-04): if the event's
    ///    stable source identity (watch_id + source_key) was seen within
    ///    `dedup_window_secs`, this is a duplicate delivery of the SAME
    ///    event — it is NOT appended again. Content is never identity:
    ///    identical payloads with distinct source identities (or none)
    ///    are distinct legitimate events and are always appended.
    /// 2. BACKPRESSURE (fabric-graph decision type, Lane C insertion
    ///    point): admission is consulted against the current in-flight
    ///    action count — the only queue depth eventd itself owns. eventd
    ///    tracks NO consumer offsets (hooks keep their own offset files,
    ///    e.g. ~/hooks/state/eventd-alerts/offset), so bounding outbox
    ///    *growth* against consumer progress remains UNKNOWN until
    ///    consumers report offsets; this gate bounds concurrent action
    ///    load, the resource whose unbounded growth killed eventd before.
    ///
    /// Every refusal is returned by name and logged — never a silent
    /// drop. Returns Persisted only when the line was actually written:
    /// the stdio `emit` command acks on this, so a failed append must
    /// never surface as success (BUGHUNT-TRANSPORT 2026-11-24).
    async fn emit(&self, ev: Event) -> EmitOutcome {
        // Correlation choke point (Lane 7): every ingress funnels through
        // emit(), so an event that arrives without a correlation_id is
        // minted one here — no path can produce an uncorrelated record.
        let mut ev = ev;
        if ev.correlation_id.is_empty() {
            ev.correlation_id = new_event_id();
        }
        let span = info_span!(
            "event.dispatch",
            event_id = %ev.id,
            correlation_id = %ev.correlation_id,
            watch_id = %ev.watch_id,
            kind = %ev.kind,
            exit = ev.exit,
        );
        let _g = span.enter();
        // --- dedup gate (Lane 1, 2026-12-04: stable event identity,
        // NOT content). Only events carrying a source_key participate:
        // a re-presentation of the same source identity inside the
        // window is a duplicate delivery. Events without a source_key
        // are distinct by definition and are never suppressed, however
        // identical their payloads are.
        let digest = if ev.source_key.is_empty() {
            None
        } else {
            Some(dedup_key(&ev.watch_id, &ev.source_key))
        };
        let now_ms = jiff::Timestamp::now().as_millisecond();
        let window_ms = (self.cfg.dedup_window_secs as i64).saturating_mul(1000);
        if let Some(digest) = &digest {
            let mut seen = self.seen.lock().await;
            if let Some(&last) = seen.get(digest) {
                if now_ms - last < window_ms {
                    debug!(digest = %digest, "duplicate event suppressed (same source identity, dedup window)");
                    return EmitOutcome::Duplicate;
                }
            }
            seen.insert(digest.clone(), now_ms);
            // opportunistic GC: keep the map window-bounded
            if seen.len() > 4096 {
                seen.retain(|_, &mut last| now_ms - last < window_ms);
            }
        }
        let digest = digest.unwrap_or_default();
        // --- backpressure gate
        let depth = self
            .in_flight
            .load(std::sync::atomic::Ordering::SeqCst);
        if self.bp.admit(depth) == backpressure::Admission::RejectBackpressure {
            warn!(
                depth,
                level = ?self.bp.level(depth),
                watch_id = %ev.watch_id,
                kind = %ev.kind,
                "backpressure: emit refused at in-flight capacity (surfaced, not dropped)"
            );
            // a refused event was not delivered: release its dedup claim
            if !digest.is_empty() {
                self.seen.lock().await.remove(&digest);
            }
            // Lane 7: refused != dropped — dead-letter it for replay.
            if self.dlq.push(&ev, DlqReason::BackpressureRejected).await == DlqPush::Stored {
                return EmitOutcome::DeadLettered;
            }
            return EmitOutcome::BackpressureRejected;
        }
        // --- consumer-acknowledged archival (Lane 1): at the archive
        // threshold, first try to free the fully-consumed prefix. The
        // OD-3 cap below is then reached only when nothing consumed is
        // archivable — the cap can no longer halt production while
        // consumed history is still sitting in the live outbox.
        let threshold = self
            .cfg
            .bp_max_outbox_bytes
            .saturating_mul(self.cfg.archive_threshold_pct.min(100) as u64)
            / 100;
        let size_now = tokio::fs::metadata(&self.outbox)
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        if size_now >= threshold && threshold > 0 {
            match self.try_archive().await {
                archive::ArchiveOutcome::Archived(rep) => info!(
                    archived_lines = rep.lines,
                    archived_bytes = rep.bytes,
                    segment = %rep.segment.display(),
                    "outbox archival: consumed prefix archived"
                ),
                archive::ArchiveOutcome::Blocked(why) => debug!(
                    reason = %why,
                    "outbox archival not possible at this emit"
                ),
            }
        }
        // --- OD-3 persistent backlog gate: one stat per emit. Appends
        // are serialized by outbox_lock below, but the stat happens
        // before it, so racing emits can overshoot the cap by at most
        // one line each — documented bound, not a silent gap.
        let current_bytes = tokio::fs::metadata(&self.outbox)
            .await
            .map(|m| m.len())
            .unwrap_or(0);
        if !backlog_admits(current_bytes, self.cfg.bp_max_outbox_bytes) {
            warn!(
                outbox_bytes = current_bytes,
                cap_bytes = self.cfg.bp_max_outbox_bytes,
                watch_id = %ev.watch_id,
                kind = %ev.kind,
                "OD-3 backlog cap reached: emit refused (surfaced, not dropped; backlog never truncated)"
            );
            if !digest.is_empty() {
                self.seen.lock().await.remove(&digest);
            }
            // Lane 7: the DLQ is a separate file — a full outbox does
            // not block dead-lettering the refused event.
            if self.dlq.push(&ev, DlqReason::BacklogFull).await == DlqPush::Stored {
                return EmitOutcome::DeadLettered;
            }
            return EmitOutcome::BacklogFull;
        }
        let line = serde_json::to_string(&ev).unwrap_or_default();
        let mut persisted = false;
        {
            let _l = self.outbox_lock.lock().await;
            match tokio::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.outbox)
                .await
            {
                Ok(mut f) => match f.write_all(format!("{}\n", line).as_bytes()).await {
                    // M02 CAPTURE PATCH (temporal closure mission 02;
                    // promoted to production 2026-12-04 by the eventd
                    // promotion-reconciliation lane): an event the stdio
                    // protocol acks as Persisted must survive an OS crash
                    // / power loss, not only a process kill. write_all
                    // alone leaves the line in the page cache; sync_data
                    // before ack is the durability boundary the ack
                    // claims. A sync failure is a failed emit (Failed
                    // outcome, dedup claim released), never a silent
                    // success.
                    Ok(()) => match f.sync_data().await {
                        Ok(()) => persisted = true,
                        Err(e) => warn!("outbox sync_data failed: {}", e),
                    },
                    Err(e) => warn!("outbox write failed: {}", e),
                },
                Err(e) => warn!("outbox append failed: {}", e),
            }
        }
        if !persisted {
            if !digest.is_empty() {
                self.seen.lock().await.remove(&digest);
            }
            if self.dlq.push(&ev, DlqReason::OutboxWriteFailed).await == DlqPush::Stored {
                return EmitOutcome::DeadLettered;
            }
            return EmitOutcome::Failed;
        }
        // stdout mirror for a supervising parent (protocol surface — stays
        // on stdout; tracing goes to stderr so the two never mix).
        // Never println!: it panics on write error (full disk / closed pipe),
        // which silently kills the calling watch task. A lost mirror line is
        // acceptable; a dead watch is not.
        {
            use std::io::Write as _;
            let _ = std::io::stdout().write_all(format!("{}\n", line).as_bytes());
        }
        debug!("event dispatched to outbox");
        if let Some(wh) = &self.webhook {
            let wh = wh.clone();
            // Lane 7: a webhook delivery failure dead-letters the event
            // (the outbox record stays; the DLQ entry is the replay unit
            // for the webhook hop specifically).
            let dlq = self.dlq.clone();
            let ev2 = ev.clone();
            tokio::spawn(async move {
                if !wh.post_event(&line).await {
                    dlq.push(&ev2, DlqReason::WebhookDeliveryFailed).await;
                }
            });
        }
        EmitOutcome::Persisted
    }

    /// Replay dead-lettered events (Lane 7). Operator-invoked only —
    /// there is no automatic retry loop, so nothing retries forever.
    /// WEBHOOK_DELIVERY_FAILED entries re-POST (their event is already
    /// in the outbox; re-appending would duplicate it); all other
    /// reasons re-append to the outbox, honoring the OD-3 backlog cap.
    /// Entries at the attempt ceiling are named exhausted and kept.
    async fn dlq_replay(&self, filter: Option<&str>) -> DlqReplayReport {
        let _l = self.dlq.lock.lock().await;
        let mut report = DlqReplayReport::default();
        let mut kept: Vec<DlqEntry> = Vec::new();
        for mut entry in self.dlq.read_entries() {
            let corr = entry
                .event
                .get("correlation_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if let Some(f) = filter {
                if corr != f {
                    kept.push(entry);
                    continue;
                }
            }
            if entry.attempts >= self.dlq.max_attempts {
                report.exhausted += 1;
                kept.push(entry);
                continue;
            }
            entry.attempts += 1;
            entry.last_attempt_ts = now_iso();
            let delivered = if entry.reason == DlqReason::WebhookDeliveryFailed.code() {
                match &self.webhook {
                    Some(wh) => {
                        let body = serde_json::to_string(&entry.event).unwrap_or_default();
                        wh.post_event(&body).await
                    }
                    None => false,
                }
            } else {
                let current_bytes = tokio::fs::metadata(&self.outbox)
                    .await
                    .map(|m| m.len())
                    .unwrap_or(0);
                if !backlog_admits(current_bytes, self.cfg.bp_max_outbox_bytes) {
                    false
                } else {
                    // Synchronous append, same as Dlq::push: replay runs
                    // under the DLQ lock with no concurrent writer, and a
                    // std::fs write is complete when it returns — an
                    // earlier tokio::fs version of this append reported
                    // Ok while the bytes never landed (test-caught).
                    use std::io::Write as _;
                    let line = serde_json::to_string(&entry.event).unwrap_or_default();
                    let _g = self.outbox_lock.lock().await;
                    match std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&self.outbox)
                    {
                        Ok(mut f) => f.write_all(format!("{}\n", line).as_bytes()).is_ok(),
                        Err(_) => false,
                    }
                }
            };
            if delivered {
                report.replayed += 1;
            } else {
                report.still_dead += 1;
                kept.push(entry);
            }
        }
        report.remaining = kept.len();
        // tmp + rename under the lock: a kill -9 mid-rewrite leaves the
        // old or the new DLQ, never a torn mix.
        let tmp = self.dlq.path.with_extension("jsonl.replay-tmp");
        let body: String = kept
            .iter()
            .filter_map(|e| serde_json::to_string(e).ok())
            .map(|l| l + "\n")
            .collect();
        if std::fs::write(&tmp, body).is_ok() {
            let _ = std::fs::rename(&tmp, &self.dlq.path);
        }
        report
    }
}

// ---------------------------------------------------------------- archival

/// Consumer-acknowledged outbox archival (Lane 1 final gates, 2026-12-04).
///
/// The OD-3 byte cap (Wave 1A) bounds the outbox but, alone, would
/// eventually halt production: nothing ever leaves the file. This module
/// removes ONLY the prefix every registered consumer has provably
/// consumed, and only after that prefix is durable elsewhere:
///
///   1. read every registered consumer offset (config [[consumer]] plus
///      dynamic ack files at <state_dir>/consumers/<name>.offset, lines);
///      any missing/unparseable offset, or no consumers at all, BLOCKS
///      archival (fail closed — an unproven consumer is an unconsumed
///      event waiting to be lost);
///   2. archivable lines = min over consumers of consumed complete lines
///      (byte-offset consumers are converted through line boundaries);
///   3. write the raw prefix to <archive_dir>/, gzip it (OS gzip), hash
///      raw + gz (sha256), append a lucidota-receipt/1 record to
///      <archive_dir>/manifest.jsonl and a best-effort entry to
///      ~/ledger via ledger.py (suppressed only by the
///      EVENTD_ARCHIVE_NO_LEDGER test env; the manifest is the record of
///      whether the ledger append happened);
///   4. only then rewrite the outbox without the prefix (tmp + rename)
///      and translate every consumer offset by the archived counts —
///      the line-offset hook consumers compare `wc -l` to their stored
///      offset, so translation is part of the same operation, not an
///      afterthought.
///
/// Unconsumed events are never archived, truncated, or shed. If any
/// step before the rewrite fails, the outbox is left untouched.
mod archive {
    use sha2::{Digest, Sha256};
    use std::io::Write as _;
    use std::path::{Path, PathBuf};

    #[derive(Debug)]
    pub enum ArchiveOutcome {
        Archived(ArchiveReport),
        Blocked(String),
    }

    #[derive(Debug)]
    pub struct ArchiveReport {
        pub lines: u64,
        pub bytes: u64,
        pub segment: PathBuf,
        pub raw_sha256: String,
        pub gz_sha256: String,
    }

    fn sha256_hex(b: &[u8]) -> String {
        let mut h = Sha256::new();
        h.update(b);
        format!("{:x}", h.finalize())
    }

    /// (name, offset_file, unit) for config consumers plus every ack
    /// file in ack_dir (unit lines, name = file stem).
    fn all_consumers(
        cfg_consumers: &[(String, PathBuf, String)],
        ack_dir: &Path,
    ) -> Vec<(String, PathBuf, String)> {
        let mut v: Vec<(String, PathBuf, String)> = cfg_consumers.to_vec();
        if let Ok(rd) = std::fs::read_dir(ack_dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.extension().map(|x| x == "offset").unwrap_or(false) {
                    let name = p
                        .file_stem()
                        .map(|x| x.to_string_lossy().to_string())
                        .unwrap_or_default();
                    if !name.is_empty() && !v.iter().any(|(n, _, _)| *n == name) {
                        v.push((name, p, "lines".to_string()));
                    }
                }
            }
        }
        v
    }

    fn read_offset(p: &Path) -> Option<u64> {
        std::fs::read_to_string(p).ok()?.trim().parse().ok()
    }

    /// Lines fully consumed by one consumer. For byte consumers: the
    /// count of complete lines whose cumulative end offset is <= the
    /// consumer's byte offset.
    fn consumed_lines(unit: &str, offset: u64, line_lens: &[u64]) -> u64 {
        if unit == "bytes" {
            let mut acc = 0u64;
            let mut n = 0u64;
            for &l in line_lens {
                acc += l;
                if acc <= offset {
                    n += 1;
                } else {
                    break;
                }
            }
            n
        } else {
            offset.min(line_lens.len() as u64)
        }
    }

    pub fn try_archive(
        outbox: &Path,
        archive_dir: &Path,
        cfg_consumers: &[(String, PathBuf, String)],
        ack_dir: &Path,
    ) -> ArchiveOutcome {
        let consumers = all_consumers(cfg_consumers, ack_dir);
        if consumers.is_empty() {
            return ArchiveOutcome::Blocked(
                "no registered consumers: consumption is unproven, archival refused".into(),
            );
        }
        let data = match std::fs::read(outbox) {
            Ok(d) => d,
            Err(e) => return ArchiveOutcome::Blocked(format!("outbox unreadable: {}", e)),
        };
        // complete lines only; a torn tail (if any) is never archived
        let mut line_lens: Vec<u64> = Vec::new();
        let mut pos = 0usize;
        while pos < data.len() {
            match data[pos..].iter().position(|&b| b == b'\n') {
                Some(i) => {
                    line_lens.push((i + 1) as u64);
                    pos += i + 1;
                }
                None => break,
            }
        }
        if line_lens.is_empty() {
            return ArchiveOutcome::Blocked("outbox has no complete lines".into());
        }
        // --- the acknowledgment gate: min consumed across ALL consumers
        let mut snapshot: Vec<(String, u64, u64)> = Vec::new(); // name, raw offset, consumed lines
        let mut archivable = u64::MAX;
        for (name, file, unit) in &consumers {
            let off = match read_offset(file) {
                Some(v) => v,
                None => {
                    return ArchiveOutcome::Blocked(format!(
                        "consumer {} offset file {} missing/unparseable: consumption unproven",
                        name,
                        file.display()
                    ))
                }
            };
            let cl = consumed_lines(unit, off, &line_lens);
            snapshot.push((name.clone(), off, cl));
            archivable = archivable.min(cl);
        }
        if archivable == 0 {
            return ArchiveOutcome::Blocked(
                "no fully-consumed prefix: at least one consumer is at offset 0".into(),
            );
        }
        let prefix_bytes: usize = line_lens[..archivable as usize]
            .iter()
            .map(|&l| l as usize)
            .sum();
        let prefix = &data[..prefix_bytes];
        let rest = &data[prefix_bytes..];
        // cumulative base (lines archived before this segment)
        if let Err(e) = std::fs::create_dir_all(archive_dir) {
            return ArchiveOutcome::Blocked(format!("archive dir unusable: {}", e));
        }
        let base_path = archive_dir.join("base.json");
        let base_json: Option<serde_json::Value> = std::fs::read_to_string(&base_path)
            .ok()
            .and_then(|t| serde_json::from_str(&t).ok());
        let base_lines: u64 = base_json
            .as_ref()
            .and_then(|v| v.get("archived_lines").and_then(|x| x.as_u64()))
            .unwrap_or(0);
        let base_bytes: u64 = base_json
            .as_ref()
            .and_then(|v| v.get("archived_bytes_total").and_then(|x| x.as_u64()))
            .unwrap_or(0);
        let first = base_lines + 1;
        let last = base_lines + archivable;
        let seg_stem = format!("events-{:08}-{:08}", first, last);
        let raw_path = archive_dir.join(format!("{}.jsonl", seg_stem));
        let gz_path = archive_dir.join(format!("{}.jsonl.gz", seg_stem));
        let raw_sha = sha256_hex(prefix);
        // idempotence: an identical segment already archived (e.g. a
        // previous run died after writing the segment but before the
        // rewrite) is not written twice; the rewrite below still runs.
        if !gz_path.exists() {
            if let Err(e) = std::fs::write(&raw_path, prefix) {
                return ArchiveOutcome::Blocked(format!("segment write failed: {}", e));
            }
            let gz = std::process::Command::new("gzip")
                .arg("-f")
                .arg(&raw_path)
                .output();
            match gz {
                Ok(o) if o.status.success() && gz_path.exists() => {}
                Ok(o) => {
                    return ArchiveOutcome::Blocked(format!(
                        "gzip failed: {}",
                        String::from_utf8_lossy(&o.stderr)
                    ))
                }
                Err(e) => return ArchiveOutcome::Blocked(format!("gzip spawn failed: {}", e)),
            }
        }
        let gz_bytes = match std::fs::read(&gz_path) {
            Ok(b) => b,
            Err(e) => return ArchiveOutcome::Blocked(format!("segment gz unreadable: {}", e)),
        };
        let gz_sha = sha256_hex(&gz_bytes);
        // --- ledger (best-effort; manifest records the outcome)
        let mut ledger_ok = false;
        if std::env::var("EVENTD_ARCHIVE_NO_LEDGER").is_err() {
            let entry = serde_json::json!({
                "schema": "lucidota-receipt/1",
                "kind": "eventd.outbox_archive",
                "actor": "eventd",
                "chat": "lane1-eventd-final-gates",
                "segment": gz_path.display().to_string(),
                "archived_lines": archivable,
                "archived_bytes": prefix_bytes,
                "raw_sha256": raw_sha,
                "gz_sha256": gz_sha,
                "verdict": "PROVEN",
            });
            if let Some(home) = std::env::var_os("HOME") {
                let ledger_py = PathBuf::from(home).join("ledger/ledger.py");
                ledger_ok = std::process::Command::new("python3")
                    .arg(&ledger_py)
                    .arg("append")
                    .arg(entry.to_string())
                    .stdin(std::process::Stdio::null())
                    .output()
                    .map(|o| o.status.success())
                    .unwrap_or(false);
            }
        }
        // --- manifest (the durable archive record)
        let manifest = serde_json::json!({
            "schema": "lucidota-receipt/1",
            "kind": "eventd.outbox_archive",
            "ts": super::now_iso(),
            "segment": gz_path.display().to_string(),
            "first_line": first,
            "last_line": last,
            "archived_lines": archivable,
            "archived_bytes": prefix_bytes,
            "raw_sha256": raw_sha,
            "gz_sha256": gz_sha,
            "ledger_append_ok": ledger_ok,
            "consumers": snapshot.iter().map(|(n, off, cl)| serde_json::json!({
                "name": n, "offset_at_archive": off, "consumed_lines": cl
            })).collect::<Vec<_>>(),
        });
        let manifest_path = archive_dir.join("manifest.jsonl");
        match std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&manifest_path)
        {
            Ok(mut f) => {
                if let Err(e) = f.write_all(format!("{}\n", manifest).as_bytes()) {
                    return ArchiveOutcome::Blocked(format!(
                        "manifest append failed (outbox untouched): {}",
                        e
                    ));
                }
            }
            Err(e) => {
                return ArchiveOutcome::Blocked(format!(
                    "manifest open failed (outbox untouched): {}",
                    e
                ))
            }
        }
        // --- only now: rewrite the outbox without the archived prefix
        let tmp_path = outbox.with_extension("jsonl.archive-tmp");
        if let Err(e) = std::fs::write(&tmp_path, rest) {
            return ArchiveOutcome::Blocked(format!("outbox rewrite write failed: {}", e));
        }
        if let Err(e) = std::fs::rename(&tmp_path, outbox) {
            return ArchiveOutcome::Blocked(format!("outbox rewrite rename failed: {}", e));
        }
        // --- translate every consumer offset by the archived counts
        for (name, file, unit) in &consumers {
            if let Some(off) = read_offset(file) {
                let new = if unit == "bytes" {
                    off.saturating_sub(prefix_bytes as u64)
                } else {
                    off.saturating_sub(archivable)
                };
                let _ = std::fs::write(file, format!("{}\n", new));
                let _ = name;
            }
        }
        // --- advance the cumulative base
        let _ = std::fs::write(
            &base_path,
            format!(
                "{}\n",
                serde_json::json!({
                    "archived_lines": last,
                    "archived_bytes_total": base_bytes + (prefix_bytes as u64),
                })
            ),
        );
        ArchiveOutcome::Archived(ArchiveReport {
            lines: archivable,
            bytes: prefix_bytes as u64,
            segment: gz_path,
            raw_sha256: raw_sha,
            gz_sha256: gz_sha,
        })
    }
}

fn tail_str(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    // Char-boundary safe (BUGHUNT-TRANSPORT 2026-11-24): action output is
    // arbitrary subprocess text; slicing at a raw byte offset panicked on
    // multibyte chars and silently killed the calling watch task.
    let mut start = s.len() - max;
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    format!("...[truncated]...\n{}", &s[start..])
}

/// First `max` bytes of `s`, rounded down to a char boundary. Same defect
/// class as tail_str: the ledger watch truncated lines at a raw byte offset.
fn head_str(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

async fn run_action(w: &Watch, extra_env: &[(&str, &str)]) -> (i32, String) {
    let mut cmd = tokio::process::Command::new("sh");
    // BUGHUNT-TRANSPORT (2026-11-24): on timeout the output() future is
    // dropped; without kill_on_drop the "timed out" action kept running
    // invisibly. A reported timeout must be a real one.
    cmd.kill_on_drop(true);
    cmd.arg("-c").arg(&w.run);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    // give actions the cargo toolchain, matching cron worker env
    if let Ok(home) = std::env::var("HOME") {
        let p = format!(
            "{}/.cargo/bin:{}",
            home,
            std::env::var("PATH").unwrap_or_default()
        );
        cmd.env("PATH", p);
        cmd.env("HOME", home);
    }
    let to = Duration::from_secs(w.action_timeout_secs.max(30));
    debug!(watch_id = %w.id, timeout_secs = to.as_secs(), "spawning action");
    match timeout(to, cmd.output()).await {
        Ok(Ok(out)) => {
            let code = out.status.code().unwrap_or(-1);
            let mut text = String::from_utf8_lossy(&out.stdout).to_string();
            if !out.stderr.is_empty() {
                text.push_str("\n[stderr]\n");
                text.push_str(&String::from_utf8_lossy(&out.stderr));
            }
            (code, tail_str(&text, 4000))
        }
        Ok(Err(e)) => (-2, format!("spawn failed: {}", e)),
        Err(_) => (-3, format!("action timed out after {}s", to.as_secs())),
    }
}

/// run_action with in-flight accounting: the counter Ctx::emit consults
/// for backpressure admission. Incremented before spawn, decremented on
/// every return path (run_action itself never panics on action failure).
async fn run_action_counted(
    ctx: &Ctx,
    w: &Watch,
    extra_env: &[(&str, &str)],
) -> (i32, String) {
    ctx.in_flight
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let r = run_action(w, extra_env).await;
    ctx.in_flight
        .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    r
}

// ---------------------------------------------------------------- file watch

async fn file_watch_task(ctx: Arc<Ctx>, w: Watch) {
    let (tx, mut rx) = mpsc::channel::<()>(64);
    let ignore = w.ignore_dirs.clone();
    let mut watcher: RecommendedWatcher = match RecommendedWatcher::new(
        move |res: notify::Result<notify::Event>| {
            if let Ok(ev) = res {
                let skip = ev.paths.iter().any(|p| {
                    p.components().any(|c| {
                        ignore
                            .iter()
                            .any(|d| c.as_os_str().to_string_lossy() == *d)
                    })
                });
                if !skip {
                    let _ = tx.blocking_send(());
                }
            }
        },
        notify::Config::default(),
    ) {
        Ok(w) => w,
        Err(e) => {
            let seq = ctx.next_seq(&w.id).await;
            ctx.emit(
                Event::new(
                    new_event_id(),
                    w.id.clone(),
                    "watch.error",
                    -1,
                    format!("file watcher init failed: {}", e),
                )
                .with_source_key(format!("seq:{}", seq)),
            )
            .await;
            return;
        }
    };
    for p in w.paths.iter().chain(w.recursive_paths.iter()) {
        let ep = expand(p);
        if !ep.exists() {
            continue;
        }
        let mode = if w.recursive_paths.iter().any(|x| x == p) {
            RecursiveMode::Recursive
        } else {
            RecursiveMode::NonRecursive
        };
        let _ = watcher.watch(&ep, mode);
    }
    // hold the watcher for the task lifetime
    let _hold = watcher;
    let debounce = Duration::from_secs(w.debounce_secs.max(2));
    let mut pending = false;
    let mut cooldown_until = tokio::time::Instant::now();
    info!(watch_id = %w.id, "file watch armed");
    loop {
        tokio::select! {
            msg = rx.recv() => {
                if msg.is_none() { break; }
                // post-fire cooldown: ignore feedback from our own action outputs
                if tokio::time::Instant::now() < cooldown_until {
                    continue;
                }
                pending = true;
            }
            _ = sleep(Duration::from_secs(1)), if pending => {
                // quiet-period check: wait for debounce of silence
                sleep(debounce).await;
                // drain any events that arrived during the wait
                while rx.try_recv().is_ok() {}
                pending = false;
                cooldown_until = tokio::time::Instant::now() + debounce;
                let span = info_span!("watch.fire", watch_id = %w.id, watch_kind = "file");
                let _g = span.enter();
                let event_id = new_event_id();
                let correlation_id = new_event_id();
                let (code, out) = run_action_counted(&ctx, &w, &[("EVENT_ID", event_id.as_str()), ("EVENT_CORRELATION_ID", correlation_id.as_str())]).await;
                let seq = ctx.next_seq(&w.id).await;
                ctx.emit(
                    Event::new(event_id, w.id.clone(), w.emit_kind.clone(), code, out)
                        .with_source_key(format!("seq:{}", seq))
                        .with_correlation(correlation_id),
                )
                .await;
            }
        }
    }
}

// ---------------------------------------------------------------- ledger tail

async fn ledger_task(ctx: Arc<Ctx>, w: Watch) {
    // Jitter the first poll so a daemon restart doesn't stampede N watches
    // onto the same tick.
    let jitter_ms: u64 = rand::rng().random_range(0..3000);
    debug!(watch_id = %w.id, jitter_ms, "ledger watch armed");
    sleep(Duration::from_millis(jitter_ms)).await;
    let path = expand(&w.path);
    let off_file = ctx.state_dir.join(format!("ledger_off_{}.txt", w.id));
    let mut off: u64 = tokio::fs::read_to_string(&off_file)
        .await
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    loop {
        sleep(Duration::from_secs(5)).await;
        let data = match tokio::fs::read(&path).await {
            Ok(d) => d,
            Err(_) => continue,
        };
        let len = data.len() as u64;
        if len < off {
            off = 0; // rotated/truncated
        }
        if len > off {
            let chunk = &data[off as usize..len as usize];
            // only handle complete lines; keep trailing partial for next round
            let text = String::from_utf8_lossy(chunk);
            let mut lines: Vec<&str> = text.split('\n').collect();
            let partial = if text.ends_with('\n') {
                String::new()
            } else {
                lines.pop().unwrap_or("").to_string()
            };
            let consumed = (len as usize) - partial.len();
            // Stable source identity for ledger events: the byte offset
            // of the line in the tailed file. A restart that re-reads
            // the same line re-presents the SAME identity (deduped);
            // a different line is a different event even if its text
            // is byte-identical to an earlier one.
            let mut line_off = off;
            for line in lines {
                if line.is_empty() {
                    continue;
                }
                if !w.pattern.is_empty() && !line.contains(&w.pattern) {
                    continue;
                }
                let event_id = new_event_id();
                let span = info_span!("watch.fire", watch_id = %w.id, watch_kind = "ledger", event_id = %event_id);
                let _g = span.enter();
                let correlation_id = new_event_id();
                let (code, out) =
                    run_action_counted(&ctx, &w, &[("EVENT_LINE", line), ("EVENT_ID", event_id.as_str()), ("EVENT_CORRELATION_ID", correlation_id.as_str())])
                        .await;
                ctx.emit(
                    Event::new(
                        event_id,
                        w.id.clone(),
                        w.emit_kind.clone(),
                        code,
                        format!("{}\n{}", head_str(line, 500), out),
                    )
                    .with_source_key(format!("ledger:{}:{}", w.path, line_off))
                    .with_correlation(correlation_id),
                )
                .await;
                line_off += (line.len() + 1) as u64;
            }
            off = consumed as u64;
            let _ = tokio::fs::write(&off_file, off.to_string()).await;
        }
    }
}

// ---------------------------------------------------------------- interval

async fn interval_task(ctx: Arc<Ctx>, w: Watch) {
    // Jitter the first tick so interval watches don't all fire in lockstep
    // right after a daemon (re)start.
    //
    // FIRST-TICK BOUND (WAVE1A, 2026-12-04 — documents the Lane-2 sandbox
    // observation "interval watch fired 0 times in ~35s"): this task is
    // sleep-first by design, and every_secs is floored at 30s, so the
    // first action runs at jitter(0..5s) + max(every_secs, 30s) after
    // spawn — i.e. 30–35s at the floor, and a full every_secs for larger
    // configs (a 300s watch cannot fire inside any 35s window). A ~35s
    // probe can therefore legitimately observe zero fires; the bound is
    // first_fire <= jitter + effective_every + action_duration, surfaced
    // in the armed log line below so the bound is checkable at runtime.
    let jitter_ms: u64 = rand::rng().random_range(0..5000);
    let every = Duration::from_secs(w.every_secs.max(30));
    info!(
        watch_id = %w.id,
        jitter_ms,
        configured_every_secs = w.every_secs,
        effective_every_secs = every.as_secs(),
        first_tick_not_before_secs = every.as_secs(),
        "interval watch armed"
    );
    sleep(Duration::from_millis(jitter_ms)).await;
    let hash_file = ctx.state_dir.join(format!("interval_hash_{}.txt", w.id));
    loop {
        sleep(every).await;
        let event_id = new_event_id();
        let span = info_span!("watch.fire", watch_id = %w.id, watch_kind = "interval", event_id = %event_id);
        let _g = span.enter();
        let correlation_id = new_event_id();
        let (code, out) = run_action_counted(&ctx, &w, &[("EVENT_ID", event_id.as_str()), ("EVENT_CORRELATION_ID", correlation_id.as_str())]).await;
        let mut fire = w.fire_on_exit.contains(&code);
        if w.on_change_only {
            let mut h = Sha256::new();
            h.update(out.as_bytes());
            let hex = format!("{:x}", h.finalize());
            let prev = tokio::fs::read_to_string(&hash_file)
                .await
                .unwrap_or_default();
            if prev.trim() != hex {
                let _ = tokio::fs::write(&hash_file, &hex).await;
                fire = true;
            }
        } else if w.fire_on_exit.is_empty() {
            fire = true; // plain interval: report every tick
        }
        if code != 0 && !w.fire_on_exit.contains(&code) && !w.on_change_only {
            // unexpected failure on a plain interval: still surface
            fire = true;
        }
        if fire {
            let seq = ctx.next_seq(&w.id).await;
            ctx.emit(
                Event::new(
                    event_id,
                    w.id.clone(),
                    if code != 0 && !w.fire_on_exit.contains(&code) {
                        "watch.error".into()
                    } else {
                        w.emit_kind.clone()
                    },
                    code,
                    out,
                )
                .with_source_key(format!("seq:{}", seq))
                .with_correlation(correlation_id),
            )
            .await;
        }
    }
}

// ---------------------------------------------------------------- daemon

async fn spawn_watches(ctx: Arc<Ctx>) -> Vec<tokio::task::JoinHandle<()>> {
    let mut hs = Vec::new();
    for w in ctx.cfg.watch.clone() {
        let c = ctx.clone();
        hs.push(tokio::spawn(async move {
            match w.kind.as_str() {
                "file" => file_watch_task(c, w).await,
                "ledger" => ledger_task(c, w).await,
                "interval" => interval_task(c, w).await,
                other => {
                    warn!(watch_id = %w.id, kind = %other, "unknown watch kind");
                    let seq = c.next_seq(&w.id).await;
                    c.emit(
                        Event::new(
                            new_event_id(),
                            w.id.clone(),
                            "watch.error",
                            -1,
                            format!("unknown watch kind: {}", other),
                        )
                        .with_source_key(format!("seq:{}", seq)),
                    )
                    .await;
                }
            }
        }));
    }
    hs
}

/// (own RSS kB, system MemAvailable kB) from /proc; (0, 0) on any read error.
fn mem_snapshot() -> (u64, u64) {
    let mut rss = 0u64;
    if let Ok(s) = std::fs::read_to_string("/proc/self/status") {
        for l in s.lines() {
            if let Some(v) = l.strip_prefix("VmRSS:") {
                rss = v
                    .trim()
                    .trim_end_matches(" kB")
                    .trim()
                    .parse()
                    .unwrap_or(0);
            }
        }
    }
    let mut avail = 0u64;
    if let Ok(s) = std::fs::read_to_string("/proc/meminfo") {
        for l in s.lines() {
            if let Some(v) = l.strip_prefix("MemAvailable:") {
                avail = v
                    .trim()
                    .trim_end_matches(" kB")
                    .trim()
                    .parse()
                    .unwrap_or(0);
            }
        }
    }
    (rss, avail)
}

async fn heartbeat_task(ctx: Arc<Ctx>) {
    let p = expand(&ctx.cfg.heartbeat_path);
    if let Some(parent) = p.parent() {
        let _ = tokio::fs::create_dir_all(parent).await;
    }
    let memp = ctx.state_dir.join("heartbeat.mem");
    loop {
        let _ = tokio::fs::write(&p, now_iso()).await;
        // Memory trail for post-mortem diagnosis: if this process dies
        // silently, heartbeat.mem holds its RSS and the system's available
        // memory from at most one heartbeat interval before the death.
        let (rss_kb, avail_kb) = mem_snapshot();
        let _ = tokio::fs::write(
            &memp,
            format!(
                "{{\"ts\":\"{}\",\"rss_kb\":{},\"mem_available_kb\":{}}}\n",
                now_iso(),
                rss_kb,
                avail_kb
            ),
        )
        .await;
        sleep(Duration::from_secs(ctx.cfg.heartbeat_secs.max(10))).await;
    }
}

#[derive(Debug, Deserialize)]
struct Cmd {
    cmd: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    detail: String,
    /// Caller-supplied idempotency key for emit (Lane 1): when present,
    /// it is the event's stable source identity and a re-emit with the
    /// same key inside the dedup window is a duplicate delivery.
    #[serde(default)]
    event_key: String,
    /// ack cmd: consumer name.
    #[serde(default)]
    consumer: String,
    /// ack cmd: lines consumed by that consumer.
    #[serde(default)]
    offset: Option<u64>,
    /// Lane 7: chain correlation id. On `emit`, a consumer emitting a
    /// derived event passes the parent event's correlation_id so the
    /// chain keeps one id; absent = minted at ingress. On `dlq_replay`,
    /// acts as the filter (only entries with this correlation_id).
    #[serde(default)]
    correlation_id: String,
}

async fn stdio_task(ctx: Arc<Ctx>, cfg_path: PathBuf, args: Args, stop: mpsc::Sender<bool>) {
    let stdin = tokio::io::stdin();
    let mut lines = BufReader::new(stdin).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }
        let cmd: Cmd = match serde_json::from_str(&line) {
            Ok(c) => c,
            Err(e) => {
                debug!("bad stdio json: {}", e);
                println!(
                    "{}",
                    serde_json::json!({"ok": false, "error": format!("bad json: {}", e)})
                );
                continue;
            }
        };
        match cmd.cmd.as_str() {
            "status" => {
                let uptime_secs =
                    (jiff::Timestamp::now().as_millisecond() - ctx.started.as_millisecond()) / 1000;
                let watches: Vec<_> = ctx
                    .cfg
                    .watch
                    .iter()
                    .map(|w| {
                        serde_json::json!({"id": w.id, "kind": w.kind, "emit_kind": w.emit_kind})
                    })
                    .collect();
                let (dlq_entries, _) = ctx.dlq.status().await;
                println!(
                    "{}",
                    serde_json::json!({"ok": true, "uptime_secs": uptime_secs.max(0), "watches": watches, "dlq_entries": dlq_entries})
                );
            }
            "emit" => {
                let mut ev = Event::new(
                    new_event_id(),
                    "stdio",
                    if cmd.kind.is_empty() {
                        "manual.emit".into()
                    } else {
                        cmd.kind
                    },
                    0,
                    cmd.detail,
                );
                if !cmd.event_key.is_empty() {
                    ev = ev.with_source_key(format!("key:{}", cmd.event_key));
                }
                // Lane 7: caller-propagated chain id, else minted in emit.
                if !cmd.correlation_id.is_empty() {
                    ev = ev.with_correlation(cmd.correlation_id.clone());
                }
                let used_correlation = if ev.correlation_id.is_empty() {
                    "(minted at ingress)".to_string()
                } else {
                    ev.correlation_id.clone()
                };
                let outcome = ctx.emit(ev).await;
                match outcome {
                    EmitOutcome::Persisted => {
                        println!(
                            "{}",
                            serde_json::json!({"ok": true, "correlation_id": used_correlation})
                        );
                    }
                    EmitOutcome::DeadLettered => {
                        println!(
                            "{}",
                            serde_json::json!({"ok": false, "dead_lettered": true, "correlation_id": used_correlation, "error": "event refused by an admission gate but persisted to the DLQ; replay with dlq_replay after the cause is fixed"})
                        );
                    }
                    EmitOutcome::Duplicate => {
                        println!(
                            "{}",
                            serde_json::json!({"ok": true, "deduped": true, "note": "same stable source identity already in outbox within dedup window; duplicate delivery not appended again"})
                        );
                    }
                    EmitOutcome::BackpressureRejected => {
                        println!(
                            "{}",
                            serde_json::json!({"ok": false, "error": "backpressure: in-flight capacity reached; event refused, not persisted"})
                        );
                    }
                    EmitOutcome::BacklogFull => {
                        println!(
                            "{}",
                            serde_json::json!({"ok": false, "error": "backlog cap reached (OD-3): outbox at byte cap; event refused, not persisted, backlog not truncated"})
                        );
                    }
                    EmitOutcome::Failed => {
                        println!(
                            "{}",
                            serde_json::json!({"ok": false, "error": "outbox append failed; event not persisted"})
                        );
                    }
                }
            }
            "ack" => {
                // Consumer acknowledgment (Lane 1): records how many
                // outbox lines this consumer has consumed, as an ack
                // file archival can read. The consumer name is a file
                // stem — path separators are refused.
                let name_ok = !cmd.consumer.is_empty()
                    && cmd
                        .consumer
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
                match (name_ok, cmd.offset) {
                    (true, Some(off)) => {
                        let dir = ctx.state_dir.join("consumers");
                        let _ = tokio::fs::create_dir_all(&dir).await;
                        let path = dir.join(format!("{}.offset", cmd.consumer));
                        match tokio::fs::write(&path, format!("{}\n", off)).await {
                            Ok(()) => println!(
                                "{}",
                                serde_json::json!({"ok": true, "consumer": cmd.consumer, "offset": off})
                            ),
                            Err(e) => println!(
                                "{}",
                                serde_json::json!({"ok": false, "error": format!("ack write failed: {}", e)})
                            ),
                        }
                    }
                    _ => println!(
                        "{}",
                        serde_json::json!({"ok": false, "error": "ack requires consumer ([A-Za-z0-9_-]+) and offset (lines consumed)"})
                    ),
                }
            }
            "archive" => {
                match ctx.try_archive().await {
                    archive::ArchiveOutcome::Archived(rep) => println!(
                        "{}",
                        serde_json::json!({"ok": true, "archived_lines": rep.lines, "archived_bytes": rep.bytes, "segment": rep.segment.display().to_string(), "raw_sha256": rep.raw_sha256, "gz_sha256": rep.gz_sha256})
                    ),
                    archive::ArchiveOutcome::Blocked(why) => println!(
                        "{}",
                        serde_json::json!({"ok": false, "archived": false, "reason": why})
                    ),
                }
            }
            "dlq_status" => {
                let (entries, bytes) = ctx.dlq.status().await;
                println!(
                    "{}",
                    serde_json::json!({"ok": true, "dlq_entries": entries, "dlq_bytes": bytes, "dlq_max_bytes": ctx.cfg.dlq_max_bytes, "dlq_max_entries": ctx.cfg.dlq_max_entries, "dlq_max_attempts": ctx.cfg.dlq_max_attempts})
                );
            }
            "dlq_replay" => {
                let filter = if cmd.correlation_id.is_empty() {
                    None
                } else {
                    Some(cmd.correlation_id.as_str())
                };
                let rep = ctx.dlq_replay(filter).await;
                println!(
                    "{}",
                    serde_json::json!({"ok": true, "replayed": rep.replayed, "still_dead": rep.still_dead, "exhausted": rep.exhausted, "remaining": rep.remaining})
                );
            }
            "reload" => {
                match load_config(&cfg_path, &args) {
                    Ok(_) => {
                        info!("config reload requested");
                        println!("{}", serde_json::json!({"ok": true, "reloaded": true}));
                        let _ = stop.send(false).await;
                        // the outer loop re-reads the file itself.
                    }
                    Err(e) => {
                        warn!("config reload rejected: {:#}", e);
                        println!(
                            "{}",
                            serde_json::json!({"ok": false, "error": e.to_string()})
                        );
                    }
                }
            }
            "stop" => {
                info!("stop requested via stdio");
                println!("{}", serde_json::json!({"ok": true, "stopping": true}));
                let _ = stop.send(true).await;
                break;
            }
            other => {
                debug!("unknown stdio cmd: {}", other);
                println!(
                    "{}",
                    serde_json::json!({"ok": false, "error": format!("unknown cmd: {}", other)})
                );
            }
        }
    }
    // BUGHUNT-TRANSPORT (2026-11-24): reaching here via stdin EOF used to be
    // silent — the daemon kept running (watches + heartbeat alive) with the
    // protocol surface dead and nothing in the log saying so. Production
    // launches with stdin closed on purpose (restart.sh), so this is a
    // warning, not a shutdown.
    warn!("stdio task ended (stop, reload, or stdin EOF); protocol surface is down, watches and heartbeat continue");
}

/// Load config with layering: TOML file < EVENTD_* env vars < CLI flags.
/// The file format is unchanged — all existing keys keep working.
fn load_config(path: &Path, args: &Args) -> anyhow::Result<Config> {
    let settings = config::Config::builder()
        .add_source(
            config::File::new(path.to_string_lossy().as_ref(), config::FileFormat::Toml)
                .required(true),
        )
        .add_source(
            config::Environment::with_prefix("EVENTD")
                // Double-underscore separator: our keys contain single
                // underscores (heartbeat_secs), so "_" would wrongly split
                // EVENTD_HEARTBEAT_SECS into heartbeat.secs. The prefix
                // itself is still joined with a single underscore, so it
                // must be set explicitly (it defaults to the separator).
                .prefix_separator("_")
                .separator("__")
                .try_parsing(true),
        )
        .build()
        .map_err(|e| EventdError::BadConfig {
            path: path.to_path_buf(),
            source: e,
        })?;
    let mut cfg: Config = settings
        .try_deserialize()
        .map_err(|e| EventdError::BadConfig {
            path: path.to_path_buf(),
            source: e,
        })
        .with_context(|| format!("deserializing {}", path.display()))?;
    // CLI flags are the highest precedence.
    if let Some(v) = &args.state_dir {
        cfg.state_dir = v.clone();
    }
    if let Some(v) = &args.outbox {
        cfg.outbox = v.clone();
    }
    if let Some(v) = args.heartbeat_secs {
        cfg.heartbeat_secs = v;
    }
    Ok(cfg)
}

/// INX-045 signal witness: fd the sigaction handler writes its line to
/// (the daemon's eventd.log, opened O_APPEND before handlers install).
static SIGNAL_WITNESS_FD: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(-1);

extern "C" fn signal_witness_handler(
    sig: i32,
    info: *mut libc::siginfo_t,
    _ctx: *mut libc::c_void,
) {
    let sender_pid: i32 = if info.is_null() {
        -1
    } else {
        unsafe { (*info).si_pid() }
    };
    let name: &[u8] = match sig {
        libc::SIGTERM => b"SIGTERM",
        libc::SIGINT => b"SIGINT",
        libc::SIGHUP => b"SIGHUP",
        _ => b"SIG?",
    };
    // Format into a stack buffer with no allocation (async-signal-safe):
    // "eventd killed by signal NAME sender_pid=N — terminating\n"
    let mut buf = [0u8; 96];
    let mut len = 0usize;
    let mut push = |bytes: &[u8]| {
        for &b in bytes {
            if len < buf.len() {
                buf[len] = b;
                len += 1;
            }
        }
    };
    push(b"eventd killed by signal ");
    push(name);
    push(b" sender_pid=");
    let mut pid = sender_pid;
    if pid < 0 {
        push(b"-");
        pid = -pid;
    }
    let mut digits = [0u8; 12];
    let mut nd = 0usize;
    let mut v = pid;
    loop {
        digits[nd] = b'0' + (v % 10) as u8;
        nd += 1;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    while nd > 0 {
        nd -= 1;
        push(&digits[nd..nd + 1]);
    }
    push(b" \xe2\x80\x94 terminating\n");
    let fd = SIGNAL_WITNESS_FD.load(std::sync::atomic::Ordering::SeqCst);
    for target in [fd, 2] {
        if target >= 0 {
            unsafe {
                libc::write(target, buf.as_ptr() as *const libc::c_void, len);
            }
        }
    }
    unsafe { libc::_exit(128 + sig) };
}

/// Install SA_SIGINFO handlers for SIGTERM/SIGINT/SIGHUP that log the
/// signal and its sender pid before terminating (INX-045). The witness fd
/// is opened first so the handler never allocates or opens files.
fn install_signal_witness(state_dir: &Path) {
    let log_path = state_dir.join("eventd.log");
    let fd = match std::ffi::CString::new(log_path.as_os_str().as_encoded_bytes()) {
        Ok(cs) => unsafe {
            libc::open(
                cs.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_APPEND,
                0o644,
            )
        },
        Err(_) => -1,
    };
    SIGNAL_WITNESS_FD.store(fd, std::sync::atomic::Ordering::SeqCst);
    for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        let mut sa: libc::sigaction = unsafe { std::mem::zeroed() };
        sa.sa_sigaction = signal_witness_handler as *const () as usize;
        sa.sa_flags = libc::SA_SIGINFO;
        unsafe {
            libc::sigemptyset(&mut sa.sa_mask);
            libc::sigaction(sig, &sa, std::ptr::null_mut());
        }
    }
}

/// What startup recovery should do with the outbox's trailing segment
/// (the bytes after the last '\n'). Pure so it is unit-testable.
#[derive(Debug, PartialEq, Eq)]
enum TornTail {
    /// File empty or ends with '\n': nothing to do.
    Clean,
    /// Trailing segment is a complete JSON value missing only its '\n'
    /// (crash between payload write and newline flush is not possible in
    /// emit's single write, but an external appender can leave this):
    /// keep the event, just terminate the line.
    CompleteLine,
    /// Trailing segment is a partial JSON line (crash mid-append):
    /// truncate to `keep_len` bytes so no consumer ever parses a torn
    /// record and no offset-based consumer can double-apply it.
    Truncate { keep_len: usize },
}

fn torn_tail_action(bytes: &[u8]) -> TornTail {
    if bytes.is_empty() || bytes.ends_with(b"\n") {
        return TornTail::Clean;
    }
    let keep_len = bytes
        .iter()
        .rposition(|&b| b == b'\n')
        .map(|i| i + 1)
        .unwrap_or(0);
    let tail = &bytes[keep_len..];
    if serde_json::from_slice::<serde_json::Value>(tail).is_ok() {
        TornTail::CompleteLine
    } else {
        TornTail::Truncate { keep_len }
    }
}

/// Outcome of a torn-tail recovery, for the startup log and receipts.
#[derive(Debug, PartialEq, Eq)]
struct TornTailReport {
    action: String,
    torn_bytes: usize,
    torn_sha256: String,
    evidence_path: Option<PathBuf>,
}

/// Preserve the raw torn bytes BEFORE any repair (operator correction,
/// 2026-12-04): writes `<outbox>.torn-tail-<unix_secs>.bin` (exact raw
/// bytes) plus a `.json` sidecar carrying the sha256, byte count and the
/// repair action taken. Returns the evidence paths; repair must not
/// proceed silently if preservation fails — callers log the failure.
fn preserve_torn_evidence(path: &Path, torn: &[u8], action: &str) -> Option<PathBuf> {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(torn);
    let sha = format!("{:x}", h.finalize());
    let secs = jiff::Timestamp::now().as_second();
    let stem = format!(
        "{}.torn-tail-{}",
        path.file_name()?.to_string_lossy(),
        secs
    );
    let dir = path.parent()?.to_path_buf();
    let bin_path = dir.join(format!("{}.bin", stem));
    if std::fs::write(&bin_path, torn).is_err() {
        return None;
    }
    let sidecar = serde_json::json!({
        "schema": "lucidota-receipt/1",
        "kind": "eventd.torn_tail_evidence",
        "ts": now_iso(),
        "outbox": path.display().to_string(),
        "torn_bytes": torn.len(),
        "torn_sha256": sha,
        "repair_action": action,
        "evidence_file": bin_path.display().to_string(),
    });
    let _ = std::fs::write(
        dir.join(format!("{}.json", stem)),
        format!("{}\n", sidecar),
    );
    Some(bin_path)
}

/// WAVE1A (2026-12-04): startup torn-tail recovery on the outbox.
/// A kill -9 mid-append can leave a partial final line; before this, the
/// daemon resumed appending after the torn bytes, permanently corrupting
/// that record for every offset-based consumer. Runs once at startup,
/// before any watch spawns, so there is no concurrent writer.
/// The torn bytes are preserved as evidence (raw .bin + sha256 sidecar)
/// BEFORE truncation — they are never destroyed silently.
fn recover_outbox_torn_tail(path: &Path) -> Option<TornTailReport> {
    use sha2::{Digest, Sha256};
    use std::io::Write as _;
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(_) => return None, // no outbox yet: nothing to recover
    };
    let sha_of = |torn: &[u8]| {
        let mut h = Sha256::new();
        h.update(torn);
        format!("{:x}", h.finalize())
    };
    match torn_tail_action(&bytes) {
        TornTail::Clean => None,
        TornTail::CompleteLine => {
            let torn = &bytes[bytes.iter().rposition(|&b| b == b'\n').map(|i| i + 1).unwrap_or(0)..];
            let evidence = preserve_torn_evidence(path, torn, "complete_line_terminated");
            if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(path) {
                let _ = f.write_all(b"\n");
                warn!(outbox = %path.display(), torn_sha256 = %sha_of(torn), "outbox torn-tail: terminated complete trailing line (evidence preserved)");
            }
            Some(TornTailReport {
                action: "complete_line_terminated".into(),
                torn_bytes: torn.len(),
                torn_sha256: sha_of(torn),
                evidence_path: evidence,
            })
        }
        TornTail::Truncate { keep_len } => {
            let torn = &bytes[keep_len..];
            let removed = torn.len();
            let evidence = preserve_torn_evidence(path, torn, "truncate_incomplete");
            if evidence.is_none() {
                warn!(outbox = %path.display(), "outbox torn-tail: evidence preservation FAILED; truncating anyway to keep the outbox parseable, torn bytes survive only in this log's sha256");
            }
            if let Ok(f) = std::fs::OpenOptions::new().write(true).open(path) {
                if f.set_len(keep_len as u64).is_ok() {
                    warn!(
                        outbox = %path.display(),
                        removed_bytes = removed,
                        kept_bytes = keep_len,
                        "outbox torn-tail: truncated incomplete trailing line (evidence preserved)"
                    );
                }
            }
            Some(TornTailReport {
                action: "truncate_incomplete".into(),
                torn_bytes: removed,
                torn_sha256: sha_of(torn),
                evidence_path: evidence,
            })
        }
    }
}

async fn run_daemon(cfg_path: PathBuf, args: &Args) -> anyhow::Result<()> {
    let mut cfg = load_config(&cfg_path, args)?;
    // normalize state dir early
    let state_dir = expand(&cfg.state_dir);
    std::fs::create_dir_all(&state_dir).map_err(|e| EventdError::BadStateDir {
        path: state_dir.clone(),
        source: e,
    })?;
    cfg.state_dir = state_dir.to_string_lossy().to_string();
    // Torn-tail recovery must precede the first emit and any reload loop.
    recover_outbox_torn_tail(&expand(&cfg.outbox));
    // Lane 7: same evidence-first recovery for the DLQ file — a kill -9
    // mid-append must not leave a torn dead-letter record either.
    let dlq_path = if cfg.dlq_path.trim().is_empty() {
        state_dir.join("dlq.jsonl")
    } else {
        expand(&cfg.dlq_path)
    };
    recover_outbox_torn_tail(&dlq_path);
    let dlq = Dlq::new(
        dlq_path,
        cfg.dlq_max_bytes,
        cfg.dlq_max_entries,
        cfg.dlq_max_attempts,
    );
    let started = jiff::Timestamp::now();
    info!(
        watches = cfg.watch.len(),
        state_dir = %cfg.state_dir,
        webhook = !cfg.webhook_url.trim().is_empty(),
        "eventd starting"
    );
    // Signal witness (INX-045): without handlers, SIGTERM/SIGINT/SIGHUP
    // terminate this process with no log line at all (both 2026-11-22 deaths
    // were traceless for exactly this reason). A SA_SIGINFO sigaction — not
    // tokio::signal, whose recv() discards siginfo — captures the SENDER pid
    // (si_pid), writes one async-signal-safe witness line naming signal +
    // sender pid to the daemon log fd and fd 2, then _exit(128+signo) so the
    // supervisor's records also carry the cause. SIGKILL cannot be witnessed
    // in-process; heartbeat.mem + the governor are the evidence path there.
    install_signal_witness(&state_dir);
    // Shared across reload loops: in-flight depth and the dedup set are
    // daemon-lifetime state, not per-config state.
    let in_flight = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seqs = std::sync::Arc::new(Mutex::new(std::collections::HashMap::new()));
    let seen = std::sync::Arc::new(Mutex::new(seed_seen_from_outbox(
        &expand(&cfg.outbox),
        cfg.dedup_window_secs,
    )));
    loop {
        let bp = backpressure::Backpressure::new(
            cfg.bp_max_queued,
            cfg.bp_elevated_pct,
            cfg.bp_critical_pct,
        )
        .unwrap_or_else(|| {
            warn!("invalid backpressure config; falling back to 64/70/90");
            backpressure::Backpressure::new(64, 70, 90).expect("static bounds are valid")
        });
        let ctx = Arc::new(Ctx {
            cfg: cfg.clone(),
            state_dir: state_dir.clone(),
            outbox: expand(&cfg.outbox),
            outbox_lock: Mutex::new(()),
            started,
            webhook: Webhook::new(&cfg),
            bp,
            in_flight: in_flight.clone(),
            seen: seen.clone(),
            seqs: seqs.clone(),
            dlq: dlq.clone(),
        });
        if let Some(parent) = ctx.outbox.parent() {
            let _ = tokio::fs::create_dir_all(parent).await;
        }
        // Payload distinguishes the two lifecycle requests (BUGHUNT-TRANSPORT
        // 2026-11-24): false = reload, true = stop. Previously both sent ()
        // and the loop treated every message as a reload, so the documented
        // {"cmd":"stop"} never stopped anything.
        let (stop_tx, mut stop_rx) = mpsc::channel::<bool>(1);
        let mut handles = spawn_watches(ctx.clone()).await;
        handles.push(tokio::spawn(heartbeat_task(ctx.clone())));
        let cfgp = cfg_path.clone();
        let args_owned = args.clone();
        let stop_tx2 = stop_tx.clone();
        handles.push(tokio::spawn(stdio_task(
            ctx.clone(),
            cfgp,
            args_owned,
            stop_tx2,
        )));

        // wait for stop/reload signal
        let stop_sig = stop_rx.recv().await;
        for h in handles {
            h.abort();
        }
        if stop_sig == Some(true) {
            break; // explicit {"cmd":"stop"}: graceful shutdown, as documented
        }
        let reloaded = stop_sig.is_some();
        if reloaded {
            match load_config(&cfg_path, args) {
                Ok(new) => {
                    info!("config reloaded");
                    cfg = new;
                    let sd = expand(&cfg.state_dir);
                    let _ = std::fs::create_dir_all(&sd);
                    // keep canonical state_dir
                    continue;
                }
                Err(e) => {
                    warn!("reload failed (keeping old config): {:#}", e);
                }
            }
        } else {
            break; // stdin closed or stop cmd
        }
    }
    info!("eventd shutting down");
    Ok(())
}

fn cmd_check(cfg_path: &Path, args: &Args) {
    match load_config(cfg_path, args) {
        Ok(cfg) => {
            let mut problems = Vec::new();
            for w in &cfg.watch {
                match w.kind.as_str() {
                    "file" => {
                        let mut any = false;
                        for p in w.paths.iter().chain(w.recursive_paths.iter()) {
                            if expand(p).exists() {
                                any = true;
                            } else {
                                problems.push(format!("{}: path missing: {}", w.id, p));
                            }
                        }
                        if !any {
                            problems.push(format!("{}: no watch paths exist", w.id));
                        }
                    }
                    "ledger" => {
                        if !expand(&w.path).exists() {
                            problems.push(format!("{}: ledger path missing: {}", w.id, w.path));
                        }
                    }
                    "interval" => {
                        if w.every_secs == 0 {
                            problems.push(format!("{}: every_secs is 0", w.id));
                        }
                    }
                    other => problems.push(format!("{}: unknown kind {}", w.id, other)),
                }
                if w.run.trim().is_empty() || w.run.trim() == "true" {
                    // run=true is allowed (emit-only watches)
                }
            }
            let ok = problems.is_empty();
            println!(
                "{}",
                serde_json::json!({
                    "ok": ok,
                    "watches": cfg.watch.len(),
                    "problems": problems,
                    "outbox": cfg.outbox,
                    "state_dir": cfg.state_dir,
                })
            );
            // WAVE1A (2026-12-04): a config with problems must never exit 0.
            // Until now --check printed ok:false but returned success, so
            // supervision/CI reading only the exit code saw a healthy config.
            if !ok {
                std::process::exit(1);
            }
        }
        Err(e) => {
            println!("{}", serde_json::json!({"ok": false, "error": e.to_string()}));
            std::process::exit(1);
        }
    }
}

fn init_tracing() {
    use tracing_subscriber::{fmt, EnvFilter};
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("eventd=info"));
    // JSON to stderr: stdout stays clean for the stdio protocol and the
    // event mirror, so a supervising parent never has to filter logs out
    // of protocol lines.
    fmt()
        .with_env_filter(filter)
        .json()
        .with_writer(std::io::stderr)
        .with_target(false)
        .init();
}

#[tokio::main]
async fn main() {
    init_tracing();
    let args = Args::parse();
    let cfg_path = args
        .config
        .clone()
        .unwrap_or_else(|| expand("~/workspace/eventd/eventd.toml"));
    if args.check {
        cmd_check(&cfg_path, &args);
        return;
    }
    if args.daemon {
        if let Err(e) = run_daemon(cfg_path, &args).await {
            error!("eventd fatal: {:#}", e);
            std::process::exit(1);
        }
        return;
    }
    error!("usage: eventd --daemon [--config PATH] | eventd --check [--config PATH]");
    error!("stdio protocol: {{\"cmd\":\"status\"|\"emit\"|\"reload\"|\"stop\", ...}}");
    std::process::exit(2);
}

// ---------------------------------------------------------------- tests

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    use std::io::Write as _;

    #[rstest]
    #[case("~/x", "x")]
    #[case("/abs/path", "/abs/path")]
    #[case("relative/path", "relative/path")]
    fn expand_cases(#[case] input: &str, #[case] expected: &str) {
        let got = expand(input);
        if let Some(rest) = input.strip_prefix("~/") {
            let home = std::env::var("HOME").unwrap();
            assert_eq!(got, PathBuf::from(home).join(rest));
        } else {
            assert_eq!(got, PathBuf::from(expected));
        }
    }

    #[rstest]
    #[case("short", 100, "short")]
    #[case("exact", 5, "exact")]
    fn tail_str_short(#[case] input: &str, #[case] max: usize, #[case] expected: &str) {
        assert_eq!(tail_str(input, max), expected);
    }

    #[test]
    fn tail_str_truncates_with_marker() {
        let s = "a".repeat(100);
        let out = tail_str(&s, 10);
        assert!(out.starts_with("...[truncated]...\n"));
        assert!(out.ends_with(&"a".repeat(10)));
    }

    #[test]
    fn tail_str_multibyte_boundary_does_not_panic() {
        // BUGHUNT-TRANSPORT (2026-11-24): action output is arbitrary bytes
        // from subprocesses; a multibyte char straddling the cut point made
        // tail_str panic, silently killing the calling watch task.
        let s = "é".repeat(3000); // 6000 bytes, 2 bytes per char
        let out = tail_str(&s, 4001); // raw cut lands mid-char
        assert!(out.starts_with("...[truncated]...\n"));
        assert!(out.ends_with("é"));
    }

    #[test]
    fn head_str_multibyte_boundary_does_not_panic() {
        // Same defect class at the ledger watch's 500-byte line truncation.
        let s = "é".repeat(400); // 800 bytes
        let out = head_str(&s, 501); // raw cut lands mid-char
        assert_eq!(out.len(), 500);
        assert!(out.ends_with("é"));
    }

    #[test]
    fn now_iso_is_rfc3339_utc() {
        let ts = now_iso();
        let parsed: Result<jiff::Timestamp, _> = ts.parse();
        assert!(parsed.is_ok(), "ts did not parse as RFC3339: {}", ts);
        assert!(ts.ends_with('Z'), "expected UTC Z suffix: {}", ts);
    }

    #[test]
    fn event_ids_are_unique_hex() {
        let a = new_event_id();
        let b = new_event_id();
        assert_ne!(a, b);
        assert_eq!(a.len(), 32);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn event_serializes_with_id() {
        let ev = Event::new(new_event_id(), "w1", "test.kind", 0, "out");
        let v: serde_json::Value = serde_json::to_value(&ev).unwrap();
        assert!(v.get("id").is_some(), "id field missing");
        assert_eq!(v["watch_id"], "w1");
        assert_eq!(v["kind"], "test.kind");
    }

    #[test]
    fn torn_tail_clean_when_newline_terminated() {
        assert_eq!(torn_tail_action(b""), TornTail::Clean);
        assert_eq!(torn_tail_action(b"{\"a\":1}\n"), TornTail::Clean);
    }

    #[test]
    fn torn_tail_truncates_partial_line() {
        let bytes = b"{\"a\":1}\n{\"b\":2";
        assert_eq!(
            torn_tail_action(bytes),
            TornTail::Truncate { keep_len: 8 }
        );
        // no newline at all: the whole file is one torn line
        assert_eq!(
            torn_tail_action(b"{\"b\":2"),
            TornTail::Truncate { keep_len: 0 }
        );
    }

    #[test]
    fn torn_tail_completes_unterminated_valid_line() {
        assert_eq!(torn_tail_action(b"{\"a\":1}"), TornTail::CompleteLine);
    }

    #[test]
    fn torn_tail_recovery_preserves_evidence_before_truncating() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("events.jsonl");
        std::fs::write(&p, b"{\"a\":1}\n{\"b\":2").unwrap();
        let rep = recover_outbox_torn_tail(&p).expect("report");
        assert_eq!(rep.action, "truncate_incomplete");
        assert_eq!(rep.torn_bytes, 6);
        // file repaired to exactly the last complete line
        assert_eq!(std::fs::read(&p).unwrap(), b"{\"a\":1}\n");
        // evidence file holds the exact torn bytes, hash matches report
        let ev = rep.evidence_path.expect("evidence path");
        let raw = std::fs::read(&ev).unwrap();
        assert_eq!(raw, b"{\"b\":2");
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(&raw);
        assert_eq!(format!("{:x}", h.finalize()), rep.torn_sha256);
    }

    #[test]
    fn backpressure_matches_fabric_decision_semantics() {
        // fabric-graph/backpressure.rs test vectors (bounds 100/70/90)
        let bp = backpressure::Backpressure::new(100, 70, 90).unwrap();
        assert_eq!(bp.level(69), backpressure::PressureLevel::Normal);
        assert_eq!(bp.level(70), backpressure::PressureLevel::Elevated);
        assert_eq!(bp.level(90), backpressure::PressureLevel::Critical);
        assert_eq!(bp.admit(99), backpressure::Admission::Admit);
        assert_eq!(bp.admit(100), backpressure::Admission::RejectBackpressure);
        assert!(backpressure::Backpressure::new(0, 70, 90).is_none());
        assert!(backpressure::Backpressure::new(100, 90, 90).is_none());
        assert!(backpressure::Backpressure::new(100, 70, 101).is_none());
    }

    #[test]
    fn backlog_cap_refuses_at_limit() {
        assert!(backlog_admits(0, 100));
        assert!(backlog_admits(99, 100));
        assert!(!backlog_admits(100, 100));
        assert!(!backlog_admits(10_000, 100));
    }

    #[test]
    fn dedup_key_is_source_identity_not_content() {
        // Lane 1: same source identity -> same key (true duplicate);
        // identical content is irrelevant to the key.
        assert_eq!(dedup_key("w1", "seq:7"), dedup_key("w1", "seq:7"));
        assert_ne!(dedup_key("w1", "seq:7"), dedup_key("w1", "seq:8"));
        assert_ne!(dedup_key("w1", "seq:7"), dedup_key("w2", "seq:7"));
        assert_eq!(
            dedup_key("stdio", "key:abc"),
            dedup_key("stdio", "key:abc")
        );
    }

    #[test]
    fn archive_archives_only_the_consumed_prefix() {
        // Lane 1 acceptance, unit level: two consumers (lines + bytes);
        // the archivable prefix is the MINIMUM consumed across both;
        // the unconsumed tail is never archived; offsets are translated.
        std::env::set_var("EVENTD_ARCHIVE_NO_LEDGER", "1");
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir_all(&state).unwrap();
        let outbox = state.join("events.jsonl");
        let lines: Vec<String> = (1..=10)
            .map(|i| format!("{{\"id\":\"{}\",\"n\":{}}}", i, i))
            .collect();
        let body: String = lines.iter().map(|l| format!("{}\n", l)).collect();
        std::fs::write(&outbox, &body).unwrap();
        let total_bytes = body.len() as u64;
        let line_len = (total_bytes / 10) as u64;
        // lines consumer consumed 7; bytes consumer consumed 5 lines' worth
        let off_lines = state.join("a.offset");
        std::fs::write(&off_lines, "7\n").unwrap();
        let off_bytes = state.join("b.offset");
        std::fs::write(&off_bytes, format!("{}\n", line_len * 5)).unwrap();
        let arch = state.join("archive");
        let consumers = vec![
            ("a".to_string(), off_lines.clone(), "lines".to_string()),
            ("b".to_string(), off_bytes.clone(), "bytes".to_string()),
        ];
        let ack_dir = state.join("consumers");
        match archive::try_archive(&outbox, &arch, &consumers, &ack_dir) {
            archive::ArchiveOutcome::Archived(rep) => {
                assert_eq!(rep.lines, 5, "min consumed across consumers");
                assert_eq!(rep.bytes, line_len * 5);
                // outbox keeps exactly the unconsumed tail (lines 6..=10)
                let rest = std::fs::read_to_string(&outbox).unwrap();
                let rest_lines: Vec<&str> = rest.lines().collect();
                assert_eq!(rest_lines.len(), 5);
                assert!(rest_lines[0].contains("\"n\":6"));
                // segment decompresses to exactly the consumed prefix
                let out = std::process::Command::new("gzip")
                    .arg("-dc")
                    .arg(&rep.segment)
                    .output()
                    .unwrap();
                let seg = String::from_utf8(out.stdout).unwrap();
                let seg_lines: Vec<&str> = seg.lines().collect();
                assert_eq!(seg_lines.len(), 5);
                assert!(seg_lines[4].contains("\"n\":5"));
                use sha2::{Digest, Sha256};
                let mut h = Sha256::new();
                h.update(seg.as_bytes());
                assert_eq!(format!("{:x}", h.finalize()), rep.raw_sha256);
                // offsets translated: 7-5=2 lines, bytes fully consumed -> 0
                assert_eq!(std::fs::read_to_string(&off_lines).unwrap().trim(), "2");
                assert_eq!(std::fs::read_to_string(&off_bytes).unwrap().trim(), "0");
                // manifest exists and names the segment
                let manifest = std::fs::read_to_string(arch.join("manifest.jsonl")).unwrap();
                assert!(manifest.contains("eventd.outbox_archive"));
                assert!(manifest.contains(&rep.gz_sha256));
            }
            archive::ArchiveOutcome::Blocked(why) => panic!("archival blocked: {}", why),
        }
        std::env::remove_var("EVENTD_ARCHIVE_NO_LEDGER");
    }

    #[test]
    fn archive_blocks_when_a_consumer_is_unproven() {
        std::env::set_var("EVENTD_ARCHIVE_NO_LEDGER", "1");
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("state");
        std::fs::create_dir_all(&state).unwrap();
        let outbox = state.join("events.jsonl");
        std::fs::write(&outbox, "{\"a\":1}\n{\"a\":2}\n").unwrap();
        let arch = state.join("archive");
        let ack_dir = state.join("consumers");
        // no consumers at all -> blocked, outbox untouched
        match archive::try_archive(&outbox, &arch, &[], &ack_dir) {
            archive::ArchiveOutcome::Blocked(_) => {}
            other => panic!("expected Blocked, got {:?}", other),
        }
        // consumer whose offset file is missing -> blocked
        let missing = state.join("nope.offset");
        let consumers = vec![("x".to_string(), missing, "lines".to_string())];
        match archive::try_archive(&outbox, &arch, &consumers, &ack_dir) {
            archive::ArchiveOutcome::Blocked(_) => {}
            other => panic!("expected Blocked, got {:?}", other),
        }
        // consumer at offset 0 -> nothing consumed -> blocked
        let zero = state.join("z.offset");
        std::fs::write(&zero, "0\n").unwrap();
        let consumers = vec![("z".to_string(), zero, "lines".to_string())];
        match archive::try_archive(&outbox, &arch, &consumers, &ack_dir) {
            archive::ArchiveOutcome::Blocked(_) => {}
            other => panic!("expected Blocked, got {:?}", other),
        }
        assert_eq!(
            std::fs::read_to_string(&outbox).unwrap(),
            "{\"a\":1}\n{\"a\":2}\n",
            "outbox must be untouched when archival is blocked"
        );
        std::env::remove_var("EVENTD_ARCHIVE_NO_LEDGER");
    }

    #[test]
    fn event_digest_is_content_identity_not_id() {
        // Same content -> same digest (this is what makes duplicate
        // delivery detectable despite fresh random event ids).
        assert_eq!(
            event_digest("w1", "k", 2, "out"),
            event_digest("w1", "k", 2, "out")
        );
        assert_ne!(
            event_digest("w1", "k", 2, "out"),
            event_digest("w1", "k", 2, "different")
        );
        assert_ne!(
            event_digest("w1", "k", 2, "out"),
            event_digest("w2", "k", 2, "out")
        );
    }

    #[test]
    fn clap_parses_historical_flags() {
        // restart.sh depends on these exact flag names.
        let a = Args::try_parse_from(["eventd", "--daemon", "--config", "/tmp/e.toml"]).unwrap();
        assert!(a.daemon);
        assert!(!a.check);
        assert_eq!(a.config, Some(PathBuf::from("/tmp/e.toml")));
        let b = Args::try_parse_from(["eventd", "--check"]).unwrap();
        assert!(b.check);
        assert!(!b.daemon);
    }

    fn write_cfg(dir: &tempfile::TempDir, body: &str) -> PathBuf {
        let p = dir.path().join("eventd.toml");
        let mut f = std::fs::File::create(&p).unwrap();
        f.write_all(body.as_bytes()).unwrap();
        p
    }

    fn no_args() -> Args {
        Args::try_parse_from(["eventd"]).unwrap()
    }

    #[test]
    fn config_loads_from_toml_file() {
        let dir = tempfile::tempdir().unwrap();
        let p = write_cfg(&dir, "heartbeat_secs = 30\nstate_dir = \"/tmp/from-file\"\n");
        let cfg = load_config(&p, &no_args()).unwrap();
        assert_eq!(cfg.heartbeat_secs, 30);
        assert_eq!(cfg.state_dir, "/tmp/from-file");
        // webhook defaults: disabled
        assert!(cfg.webhook_url.is_empty());
        assert_eq!(cfg.webhook_max_retries, 3);
    }

    #[test]
    fn config_missing_file_errors() {
        let res = load_config(Path::new("/nonexistent/eventd.toml"), &no_args());
        assert!(res.is_err());
    }

    #[test]
    fn config_layers_file_env_cli() {
        let dir = tempfile::tempdir().unwrap();
        let p = write_cfg(&dir, "heartbeat_secs = 30\n");
        // file only
        assert_eq!(load_config(&p, &no_args()).unwrap().heartbeat_secs, 30);
        // env overrides file
        std::env::set_var("EVENTD_HEARTBEAT_SECS", "45");
        assert_eq!(load_config(&p, &no_args()).unwrap().heartbeat_secs, 45);
        // CLI overrides env
        let cli = Args::try_parse_from(["eventd", "--heartbeat-secs", "60"]).unwrap();
        assert_eq!(load_config(&p, &cli).unwrap().heartbeat_secs, 60);
        std::env::remove_var("EVENTD_HEARTBEAT_SECS");
        // and back to file default once env is gone
        assert_eq!(load_config(&p, &no_args()).unwrap().heartbeat_secs, 30);
    }

    #[test]
    fn config_parses_webhook_keys() {
        let dir = tempfile::tempdir().unwrap();
        let p = write_cfg(
            &dir,
            "webhook_url = \"http://127.0.0.1:9999/ev\"\nwebhook_max_retries = 5\n",
        );
        let cfg = load_config(&p, &no_args()).unwrap();
        assert_eq!(cfg.webhook_url, "http://127.0.0.1:9999/ev");
        assert_eq!(cfg.webhook_max_retries, 5);
        assert_eq!(cfg.webhook_timeout_secs, 10); // default
    }

    #[test]
    fn webhook_error_retryable_classification() {
        use reqwest::StatusCode;
        assert!(WebhookError::Retryable(StatusCode::INTERNAL_SERVER_ERROR).is_retryable());
        assert!(WebhookError::Retryable(StatusCode::BAD_GATEWAY).is_retryable());
        assert!(WebhookError::Retryable(StatusCode::SERVICE_UNAVAILABLE).is_retryable());
        assert!(!WebhookError::Fatal(StatusCode::BAD_REQUEST).is_retryable());
        assert!(!WebhookError::Fatal(StatusCode::UNAUTHORIZED).is_retryable());
        assert!(!WebhookError::Fatal(StatusCode::NOT_FOUND).is_retryable());
    }

    #[test]
    fn event_serializes_with_correlation_id() {
        let ev = Event::new(new_event_id(), "w1", "test.kind", 0, "out")
            .with_correlation("corr-abc".into());
        let v: serde_json::Value = serde_json::to_value(&ev).unwrap();
        assert_eq!(v["correlation_id"], "corr-abc");
        // empty correlation is omitted (pre-Lane-7 readers unaffected)
        let ev2 = Event::new(new_event_id(), "w1", "test.kind", 0, "out");
        let v2: serde_json::Value = serde_json::to_value(&ev2).unwrap();
        assert!(v2.get("correlation_id").is_none());
    }

    fn test_ctx(dir: &tempfile::TempDir, outbox_bytes_cap: u64) -> Ctx {
        let cfg_text = format!(
            "state_dir = \"{}\"\noutbox = \"{}\"\nbp_max_outbox_bytes = {}\n",
            dir.path().display(),
            dir.path().join("events.jsonl").display(),
            outbox_bytes_cap
        );
        let p = dir.path().join("eventd.toml");
        std::fs::write(&p, cfg_text).unwrap();
        let cfg = load_config(&p, &no_args()).unwrap();
        Ctx {
            cfg,
            state_dir: dir.path().to_path_buf(),
            outbox: dir.path().join("events.jsonl"),
            outbox_lock: Mutex::new(()),
            started: jiff::Timestamp::now(),
            webhook: None,
            bp: backpressure::Backpressure::new(64, 70, 90).unwrap(),
            in_flight: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            seen: std::sync::Arc::new(Mutex::new(std::collections::HashMap::new())),
            dlq: Dlq::new(dir.path().join("dlq.jsonl"), 1_000_000, 100, 5),
            seqs: std::sync::Arc::new(Mutex::new(std::collections::HashMap::new())),
        }
    }

    #[tokio::test]
    async fn emit_mints_correlation_when_absent_and_keeps_supplied_one() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = test_ctx(&dir, 1_000_000);
        let o = ctx
            .emit(Event::new(new_event_id(), "stdio", "hop.one", 0, "a"))
            .await;
        assert_eq!(o, EmitOutcome::Persisted);
        let o = ctx
            .emit(
                Event::new(new_event_id(), "stdio", "hop.two", 0, "b")
                    .with_correlation("chain-1".into()),
            )
            .await;
        assert_eq!(o, EmitOutcome::Persisted);
        let text = std::fs::read_to_string(dir.path().join("events.jsonl")).unwrap();
        let lines: Vec<serde_json::Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        let minted = lines[0]["correlation_id"].as_str().unwrap();
        assert_eq!(minted.len(), 32, "minted id is the 128-bit hex form");
        assert_eq!(lines[1]["correlation_id"], "chain-1");
    }

    #[tokio::test]
    async fn backlog_refusal_dead_letters_and_replay_recovers() {
        let dir = tempfile::tempdir().unwrap();
        // cap 0: every emit hits the OD-3 backlog gate
        let mut ctx = test_ctx(&dir, 0);
        let o = ctx
            .emit(
                Event::new(new_event_id(), "stdio", "lost.then.found", 0, "payload")
                    .with_correlation("chain-9".into()),
            )
            .await;
        assert_eq!(o, EmitOutcome::DeadLettered);
        let (n, _) = ctx.dlq.status().await;
        assert_eq!(n, 1);
        let entries = ctx.dlq.read_entries();
        assert_eq!(entries[0].reason, "BACKLOG_FULL");
        assert_eq!(entries[0].event["correlation_id"], "chain-9");
        // replay while the cause persists: stays dead, attempts increment
        let rep = ctx.dlq_replay(None).await;
        assert_eq!(rep.replayed, 0);
        assert_eq!(rep.still_dead, 1);
        assert_eq!(ctx.dlq.read_entries()[0].attempts, 2);
        // fix the cause (raise the cap): replay lands it in the outbox
        ctx.cfg.bp_max_outbox_bytes = 1_000_000;
        let rep = ctx.dlq_replay(None).await;
        assert_eq!(rep.replayed, 1);
        assert_eq!(rep.remaining, 0);
        let text = std::fs::read_to_string(dir.path().join("events.jsonl")).unwrap();
        assert!(text.contains("lost.then.found"));
        assert!(text.contains("chain-9"));
    }

    #[tokio::test]
    async fn dlq_byte_cap_refuses_receipted_not_silent() {
        let dir = tempfile::tempdir().unwrap();
        let dlq = Dlq::new(dir.path().join("dlq.jsonl"), 10, 100, 5);
        let ev = Event::new(new_event_id(), "stdio", "k", 0, "x".repeat(200));
        // entry JSON alone exceeds the 10-byte cap on the second push;
        // the first push checks pre-append size (0 < 10) so it stores.
        assert_eq!(dlq.push(&ev, DlqReason::BacklogFull).await, DlqPush::Stored);
        assert_eq!(dlq.push(&ev, DlqReason::BacklogFull).await, DlqPush::Full);
    }

    #[tokio::test]
    async fn dlq_replay_exhaustion_is_terminal_and_named() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = test_ctx(&dir, 0); // cause never fixed
        ctx.emit(
            Event::new(new_event_id(), "stdio", "doomed", 0, "p")
                .with_correlation("chain-x".into()),
        )
        .await;
        // attempts: 1 (initial) + 4 replays = 5 = ceiling; 5th replay names it
        for _ in 0..4 {
            ctx.dlq_replay(None).await;
        }
        let rep = ctx.dlq_replay(None).await;
        assert_eq!(rep.exhausted, 1);
        assert_eq!(rep.still_dead, 0);
        assert_eq!(rep.remaining, 1, "exhausted entries are kept, not dropped");
    }

    #[tokio::test]
    async fn webhook_retry_terminates_on_fatal() {
        // A non-retryable failure must terminate immediately: proof the
        // retry loop cannot spin unbounded.
        let mut calls = 0;
        let backoff = ExponentialBuilder::default()
            .with_max_times(3)
            .with_min_delay(Duration::from_millis(1));
        let res: Result<(), WebhookError> = (|| {
            calls += 1;
            async move {
                Err::<(), WebhookError>(WebhookError::Fatal(reqwest::StatusCode::BAD_REQUEST))
            }
        })
        .retry(&backoff)
        .when(|e: &WebhookError| e.is_retryable())
        .await;
        assert!(res.is_err());
        assert_eq!(calls, 1, "fatal error must not be retried");
    }

    #[tokio::test]
    async fn webhook_retry_exhausts_cap_on_retryable() {
        // A persistently retryable failure stops at max_times: bounded.
        let mut calls = 0;
        let backoff = ExponentialBuilder::default()
            .with_max_times(2)
            .with_min_delay(Duration::from_millis(1));
        let res: Result<(), WebhookError> = (|| {
            calls += 1;
            async move {
                Err::<(), WebhookError>(WebhookError::Retryable(
                    reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                ))
            }
        })
        .retry(&backoff)
        .when(|e: &WebhookError| e.is_retryable())
        .await;
        assert!(res.is_err());
        assert_eq!(calls, 3, "1 initial + 2 retries, then stop");
    }
}
