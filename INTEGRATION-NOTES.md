# eventd — ADOPT crate integration notes

Date: 2026-10-08. Source: `~/workspace/crate-scout/00-CRATE-ATLAS-100.md`
(wire-up steps 1–4, 7–9). `cargo check` clean, `cargo test`: 17/17 green.

## Dependencies added (what / why)

| Crate | Version | Why it's here |
|---|---|---|
| thiserror | 2.0.21 | Typed `EventdError` enum (bad config, bad state dir). Replaces stringly-typed errors; v2 not v1 (v1 is the stale-training tell). |
| anyhow | 1.0.104 | Error propagation with context across the daemon loop. Replaces the hand-rolled `mod anyhow` string-alias hack that was in main.rs. |
| tracing | 0.1.44 | Structured instrumentation replacing ad-hoc `eprintln!`. Spans around watch firing and event dispatch. |
| tracing-subscriber | 0.3.23 | JSON formatter + `RUST_LOG` env filter. JSON goes to **stderr** so stdout stays clean for the stdio protocol. |
| clap | 4.6.7 (derive) | CLI parsing replacing the hand-rolled arg loop. `--daemon`, `--check`, `--config` keep their exact names (restart.sh depends on them). |
| config | 0.15.27 | Layered configuration: TOML file < `EVENTD_*` env vars < CLI flags. The eventd.toml format is unchanged. |
| reqwest | 0.13.5 | Webhook POST client. **`default-features = false, features = ["rustls"]`** — the default `native-tls` feature silently links system OpenSSL; we take the pure-Rust path. Verified: zero `openssl-sys`/`native-tls` in `cargo tree`. Note: the feature is `rustls` in 0.13, not `rustls-tls` (that name died with 0.12). |
| rand | 0.10.3 | Event correlation ids + jitter on first watch ticks. Note: 0.10 renamed `Rng`→`RngExt` and moved `RngCore` into `rand_core`; the code uses `RngExt` only. Pinned ≥0.10.1 (RUSTSEC-2026-0097 soundness hole, fixed). |
| jiff | 0.2.38 | Real RFC3339 UTC timestamps (`ts` field, heartbeat file). Replaces the misleadingly-named `now_iso()` that emitted epoch-millis. |
| backon | 1.6.0 | Bounded retry (exponential backoff + jitter) for webhook POST. Always paired with a max-attempts cap AND an outer deadline — nothing unbounded. |
| tempfile (dev) | 3.27.0 | Temp dirs/files in integration tests. Zero release cost. |
| rstest (dev) | 0.27.0 | Parametrized test cases. Zero release cost. |

Removed: the direct `toml` dependency (the `config` crate handles TOML now;
keeping both would be two parsers for one format).

## Changes (what / why / how it works)

### 1. Error types: thiserror + anyhow
- New `EventdError` enum: `BadConfig { path, source }`, `BadStateDir { path, source }`.
- `load_config` returns `anyhow::Result<Config>` with `.with_context()` on
  deserialization; the `?` operator converts `EventdError` via anyhow's
  `From`. Fatal paths log with `{:#}` so the full cause chain is visible.
- The old `mod anyhow { pub type Result<T, E = String> = ... }` hack is deleted.

### 2. Logging: tracing (JSON to stderr)
- `init_tracing()` runs first in `main`: JSON formatter, `EnvFilter` from
  `RUST_LOG` (default `eventd=info`), writer = stderr, `with_target(false)`
  for compact lines.
- **Stdout is untouched by logging.** The stdio protocol responses and the
  event mirror in `Ctx::emit` stay on stdout; a supervising parent never
  has to filter log lines out of protocol lines.
- All `eprintln!` call sites converted: fatal → `error!`, reload problems →
  `warn!`, lifecycle → `info!`, hot-path chatter → `debug!`.

### 3. Spans: watch firing + event dispatch
- `watch.fire` span (fields: `watch_id`, `watch_kind`, `event_id`) wraps
  every `run_action` call in the file, ledger, and interval tasks.
- `event.dispatch` span (fields: `event_id`, `watch_id`, `kind`, `exit`)
  wraps `Ctx::emit` (outbox append + stdout mirror + webhook spawn).
- `webhook.post` span (field: `url`) wraps each delivery attempt sequence.

### 4. CLI: clap derive
- `Args` struct: `--daemon`, `--check`, `--config PATH` (identical names —
  restart.sh invokes `$BIN --daemon --config "$CFG"`), plus new overrides
  `--state-dir`, `--outbox`, `--heartbeat-secs`.
- No-flags behavior preserved: usage to stderr, exit 2.

### 5. Config layering: file < env < CLI
- `load_config(path, args)` builds with the `config` crate:
  `File::new(path, Toml).required(true)` then
  `Environment::with_prefix("EVENTD").prefix_separator("_").separator("__").try_parsing(true)`,
  then CLI overrides are applied to the deserialized struct.
- **Two gotchas found by tests, both fixed:**
  - With `separator("_")`, `EVENTD_HEARTBEAT_SECS` splits into the nested
    key `heartbeat.secs` (wrong). Our keys contain single underscores, so
    the separator is `"__"` (double underscore = nesting, if ever needed).
  - In config 0.15, `separator()` also sets the *prefix* separator, so
    `separator("__")` alone makes the prefix pattern `eventd__` and
    `EVENTD_*` vars are silently skipped. `.prefix_separator("_")` must be
    set explicitly.
- `try_parsing(true)` lets `EVENTD_HEARTBEAT_SECS=45` parse as an integer.
- Missing file still errors (required), same as before.

### 6. Webhook POST: reqwest + backon (new, optional, off by default)
- New config keys (all optional): `webhook_url` (empty = disabled),
  `webhook_timeout_secs` (default 10, floor 5), `webhook_max_retries`
  (default 3, hard cap 10), `webhook_deadline_secs` (default 60, floor 15).
- When configured, `Ctx::emit` spawns `Webhook::post_event` per event —
  never inline, never under the outbox lock, so a slow receiver can't
  stall the event pipeline.
- `reqwest::Client` is built once with an explicit per-request `.timeout()`.
  A webhook POST without a timeout is a hang waiting to happen.
- Retry policy (`backon::ExponentialBuilder`): 500ms min → 10s max delay,
  jitter, `max_times = max_retries`. Retryable = network errors
  (timeout/connect) and HTTP 5xx only — 4xx is a receiver rejection and
  is **not** retried. The whole attempt sequence additionally runs inside
  `tokio::time::timeout(deadline)`. Worst case is bounded by construction:
  deadline + one in-flight request.

### 7. Timestamps: jiff
- `now_iso()` now returns real RFC3339 UTC (`2026-10-09T02:25:26.957Z`).
- Safe for all known consumers: the alert hook greps `"kind"`/`"exit"`
  (never parses `ts`); the watchdog uses the heartbeat file's **mtime**
  via `stat` (never parses content). Verified both scripts before changing.

### 8. Event correlation ids + jitter: rand
- Every `Event` carries a new additive `id` field: 128-bit random hex.
  Actions receive it as the `EVENT_ID` env var, so action logs, the outbox
  line, and the webhook POST all join on one id. Additive JSON field —
  readers ignoring unknown keys are unaffected.
- Interval and ledger watches jitter their first tick (0–5s / 0–3s) so a
  daemon restart doesn't stampede all watches onto the same tick.

### 9. Tests: tempfile + rstest (17 tests)
- `expand` cases, `tail_str` cases (rstest parametrized).
- `now_iso` parses back as RFC3339 via jiff; ends with `Z`.
- Event id uniqueness/format; event serialization includes `id`.
- clap parses the historical `--daemon`/`--check`/`--config` flags.
- Config: file load, missing-file error, webhook key parsing, and the
  full **file < env < CLI** layering chain (this test caught both
  separator bugs above).
- Webhook: retryable classification (5xx yes / 4xx no); backon terminates
  after 1 call on fatal; stops at 1+max_times on persistent 5xx
  (boundedness proof).

## Contracts preserved (verified)
- **stdio protocol unchanged**: `status`/`emit`/`reload`/`stop` request and
  response shapes identical (live-tested: status → watches list, emit →
  outbox line + `{"ok":true}`, stop → `{"ok":true,"stopping":true}`).
- **restart.sh untouched**: `$BIN --daemon --config "$CFG"`, pidfile,
  heartbeat path, log redirect all work as before.
- **watchdog contract**: heartbeat file still touched every
  `heartbeat_secs`; outbox still append-only JSONL.
- **eventd.toml format**: existing file loads with zero changes; all 7
  watches validate via `--check`.

## Operator notes
- `RUST_LOG=debug eventd --daemon` for verbose JSON logs on stderr.
- `EVENTD_HEARTBEAT_SECS=10` etc. override the file without editing it;
  use `EVENTD__NESTED__KEY` (double underscore) if a nested key is ever needed.
- Webhook example:
  ```toml
  webhook_url = "http://127.0.0.1:8787/hooks/eventd"
  webhook_timeout_secs = 10
  webhook_max_retries = 3
  webhook_deadline_secs = 60
  ```
- Test env quirk: this VM's /tmp is a 512M tmpfs that fills up; run tests
  with `TMPDIR=$PWD/target/test-tmp cargo test` if /tmp is full.
