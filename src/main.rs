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
    /// RFC3339 UTC timestamp (jiff). The alert hook greps kind/exit and the
    /// watchdog uses the heartbeat file's mtime, so the format upgrade from
    /// epoch-millis is safe for all known consumers.
    ts: String,
    watch_id: String,
    kind: String,
    exit: i32,
    #[serde(skip_serializing_if = "String::is_empty")]
    output: String,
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
            ts: now_iso(),
            watch_id: watch_id.into(),
            kind: kind.into(),
            exit,
            output: output.into(),
        }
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
    async fn post_event(&self, body: &str) {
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
            Ok(Ok(())) => debug!("webhook delivered"),
            Ok(Err(e)) => warn!("webhook giving up: {}", e),
            Err(_) => warn!(
                "webhook deadline exceeded ({}s); dropping event",
                self.deadline.as_secs()
            ),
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
}

/// Stable content identity for an event: sha256 over the fields that make
/// two deliveries "the same event" (watch, kind, exit, output). The random
/// `id` and the `ts` are deliberately excluded — Lane 2 proved duplicates
/// are delivered with fresh random ids, so identity must not use them.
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
        let d = event_digest(
            v.get("watch_id").and_then(|x| x.as_str()).unwrap_or(""),
            v.get("kind").and_then(|x| x.as_str()).unwrap_or(""),
            v.get("exit").and_then(|x| x.as_i64()).unwrap_or(0) as i32,
            v.get("output").and_then(|x| x.as_str()).unwrap_or(""),
        );
        map.insert(d, ts_ms);
    }
    map
}

impl Ctx {
    /// Append the event to the outbox, behind two Wave 1A gates:
    ///
    /// 1. DEDUP (operator correction, 2026-12-04): if the event's content
    ///    digest was seen within `dedup_window_secs`, this is a duplicate
    ///    delivery (Lane 2: duplicates arrived with fresh random ids, so
    ///    identity is content, not id) — it is NOT appended again.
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
        let span = info_span!(
            "event.dispatch",
            event_id = %ev.id,
            watch_id = %ev.watch_id,
            kind = %ev.kind,
            exit = ev.exit,
        );
        let _g = span.enter();
        // --- dedup gate
        let digest = event_digest(&ev.watch_id, &ev.kind, ev.exit, &ev.output);
        let now_ms = jiff::Timestamp::now().as_millisecond();
        let window_ms = (self.cfg.dedup_window_secs as i64).saturating_mul(1000);
        {
            let mut seen = self.seen.lock().await;
            if let Some(&last) = seen.get(&digest) {
                if now_ms - last < window_ms {
                    debug!(digest = %digest, "duplicate event suppressed (dedup window)");
                    return EmitOutcome::Duplicate;
                }
            }
            seen.insert(digest.clone(), now_ms);
            // opportunistic GC: keep the map window-bounded
            if seen.len() > 4096 {
                seen.retain(|_, &mut last| now_ms - last < window_ms);
            }
        }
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
            self.seen.lock().await.remove(&digest);
            return EmitOutcome::BackpressureRejected;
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
            self.seen.lock().await.remove(&digest);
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
                    Ok(()) => persisted = true,
                    Err(e) => warn!("outbox write failed: {}", e),
                },
                Err(e) => warn!("outbox append failed: {}", e),
            }
        }
        if !persisted {
            self.seen.lock().await.remove(&digest);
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
            tokio::spawn(async move { wh.post_event(&line).await });
        }
        EmitOutcome::Persisted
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
            ctx.emit(Event::new(
                new_event_id(),
                w.id.clone(),
                "watch.error",
                -1,
                format!("file watcher init failed: {}", e),
            ))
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
                let (code, out) = run_action_counted(&ctx, &w, &[("EVENT_ID", event_id.as_str())]).await;
                ctx.emit(Event::new(event_id, w.id.clone(), w.emit_kind.clone(), code, out)).await;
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
                let (code, out) =
                    run_action_counted(&ctx, &w, &[("EVENT_LINE", line), ("EVENT_ID", event_id.as_str())])
                        .await;
                ctx.emit(Event::new(
                    event_id,
                    w.id.clone(),
                    w.emit_kind.clone(),
                    code,
                    format!("{}\n{}", head_str(line, 500), out),
                ))
                .await;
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
        let (code, out) = run_action_counted(&ctx, &w, &[("EVENT_ID", event_id.as_str())]).await;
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
            ctx.emit(Event::new(
                event_id,
                w.id.clone(),
                if code != 0 && !w.fire_on_exit.contains(&code) {
                    "watch.error".into()
                } else {
                    w.emit_kind.clone()
                },
                code,
                out,
            ))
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
                    c.emit(Event::new(
                        new_event_id(),
                        w.id.clone(),
                        "watch.error",
                        -1,
                        format!("unknown watch kind: {}", other),
                    ))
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
                println!(
                    "{}",
                    serde_json::json!({"ok": true, "uptime_secs": uptime_secs.max(0), "watches": watches})
                );
            }
            "emit" => {
                let outcome = ctx
                    .emit(Event::new(
                        new_event_id(),
                        "stdio",
                        if cmd.kind.is_empty() {
                            "manual.emit".into()
                        } else {
                            cmd.kind
                        },
                        0,
                        cmd.detail,
                    ))
                    .await;
                match outcome {
                    EmitOutcome::Persisted => {
                        println!("{}", serde_json::json!({"ok": true}));
                    }
                    EmitOutcome::Duplicate => {
                        println!(
                            "{}",
                            serde_json::json!({"ok": true, "deduped": true, "note": "identical content already in outbox within dedup window; not appended again"})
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
