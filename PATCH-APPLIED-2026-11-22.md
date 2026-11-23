# eventd silent-death patches — APPLIED 2026-11-23

Approved by Zack in main chat, 2026-11-23 01:41 PST ("Yes of course").
Source inputs: `SILENT-DEATH-HUNT-2026-11-22.md`,
`silent-death-fix-eventd.patch`, `silent-death-fix-governor.patch`.

## Result up front

The patched daemon is **live and verified**: pid **13126**, started
2026-11-23T09:49:51Z from the patched binary (sha256
`c6a6e1d207caac5e60dea13144f5d5fbad45971f62fa8bcc29074fdff8f73627`),
33 watches armed, heartbeat advancing, memory trail writing.
The governor patch is also live and has already done its job three times:
the OOM-armor write is **still refused by this environment** (adj stays 0),
but it now fails **loudly** — `ARMOR FAILED pid=… adj=0` in
`/var/log/resource-governor.log` — instead of vanishing silently as it did
for the entire history before today. Four deviations from the brief are
recorded below; none was papered over.

## Pre-flight (verified before touching anything)

- Daemon pid 2161 (watchdog's post-death-3 restart), heartbeat advancing
  09:42:04 → 09:43:04Z at the 30s cadence, binary sha256
  `b5af5482…f73627` — identical to the hunt's verified hash.
- `oom_score_adj`(2161) = 0 (armor absent, as the hunt proved).
- Backups in `~/workspace/eventd/backups/pre-patch-20261123T094329Z/`:
  `eventd.bin-durable`, `eventd.target-release` (both sha256 `b5af5482…`),
  `main.rs`, `restart.sh`, `resource-governor.sh`.

## Deviation 1 — events.jsonl truncation NOT performed (stop condition hit)

The brief's precondition (last 12 bytes == the `append-test` probe) is
**stale**: the last 12 bytes are `72768kB\n"}\n` — the tail of a live event
line. The probe survives as exactly one standalone line at **line 41,295
of 43,366**, buried ~2,000 lines back; the daemon appended past it long
ago. Truncating would have destroyed a live event line, so the truncation
lane was stopped per the brief's own condition. The patch mission
continued (blocker protocol: stop the blocked lane, not the mission).
The buried probe line is inert mid-file history; removing it would mean
editing a live append-only outbox, which is riskier than leaving it.

## Patch application

- **Governor patch: applied cleanly** via GNU patch (hunk at offset 1,
  fuzz 1) to `~/workspace/bin/resource-governor.sh`. The verified-armor
  block (write → readback == −1000 → log, else `ARMOR FAILED …`) is in
  place. Shell script: effective on the governor's next 60s run, no
  restart needed.
- **Eventd patch: the .patch file is malformed** — hunk 1's header claims
  `@@ -394,8 +394,12 @@` but the old side has 6 lines, not 8; GNU patch
  refused it (`malformed patch at line 34`). Rather than excavate the
  patch file, all three changes were applied **verbatim** from it by
  direct edit to `src/main.rs`, and verified by grep:
  1. Non-panicking stdout mirror in `emit()` — `println!` gone (grep
     count 0), replaced with `write_all` + `let _ =`.
  2. `mem_snapshot()` + heartbeat memory trail (`heartbeat.mem` written
     every heartbeat cycle; heartbeat file format untouched).
  3. Signal witness in `run_daemon` — SIGTERM/SIGINT/SIGHUP logged at
     ERROR (`eventd killed by signal — terminating`), exit 128+signo.

## Build + tests (RAM gate observed)

- RAM gate: available memory sampled 614 → 799 → 681 → 657 → 530 MB
  during a governor-managed critical episode (the governor killed 5
  griefer processes at 09:45Z, MemAvailable had cratered to ~468 MB).
  The build was held until two consecutive samples cleared the gate
  (1,056 / 1,086 MB). No build was attempted under the gate.
- `cargo build --release -j 1` (TMPDIR on disk): **clean, 28.3s**.
  New binary 12,011,488 B, sha256 `c6a6e1d2…` (above).
- `cargo test --release -j 1`: **17 passed, 0 failed.**
- Durable copy updated: `bin/eventd` now also carries the patched build,
  so a future `target/` wipe restores the patched binary, not the old one.

## Deviation 2 — restart self-match incident (~107s downtime, self-inflicted)

The first stop/start sequence ran an inline `pgrep -f` whose pattern
string was present in **my own exec shell's command line** — the exact
self-match trap in AGENTS.md. `restart.sh start` adopted the bogus pid
(9894, my shell) and reported "already running" while the real daemon was
down. Caught on the verification pass (heartbeat frozen at 09:48:04, no
`heartbeat.mem`, no new "eventd starting" line). Recovery: removed the
stale pidfile and ran `restart.sh start` from a command line containing
no pattern string → clean start, pid 13126. Total eventd downtime
≈ 09:48:04 → 09:49:51Z (~107s). No rollback was needed — the patched
daemon is healthy; rollback was reserved for a broken patched daemon.

## Post-restart verification (pid 13126)

| Check | Result |
|---|---|
| exe | `/home/hatch/workspace/eventd/target/release/eventd` (patched build) |
| "eventd starting" | logged 09:49:51.578Z, 33 watches |
| Heartbeat ×3 | 09:49:51 → 09:50:21 → 09:50:51Z, advancing at cadence |
| `state/heartbeat.mem` | **exists, written every beat**: `{"ts":…,"rss_kb":56632,"mem_available_kb":1764884}` (RSS ~57 MB steady after startup) |
| Signal witness | in source (grep) and in the built binary (`strings` hit on "killed by signal"); not live-signal-tested — that would mean deliberately killing the production daemon, and grep-level proof was the brief's criterion |
| Outbox | growing (43,370 → 43,371 lines across the window) |
| Armor | **still NOT in effect** — see below |

## Deviation 3 — the armor write itself is refused by this environment

The patched governor ran against pid 2161 at 09:44:07Z and 09:45:07Z and
against pid 13126 at 09:50:56Z. Every run:
`ARMOR FAILED pid=<pid> adj=0`. The governor finds the pid, attempts the
write, and the readback proves the value never lands. This narrows the
hunt's open mechanism question: it is **not** an empty pgrep — the write
itself is refused in the governor's execution context (the script still
swallows the write's errno via `2>/dev/null`; the container also reports
`drop_caches not writable (container)`, consistent with procfs /
CAP_SYS_RESOURCE restrictions in this environment). Follow-up for the
owner, deliberately not excavated here: capture the errno on the write
(drop the `2>/dev/null`, log `$?`/stderr) and determine whether the
armor can be set from any context on this box (e.g. at daemon start from
a privileged wrapper) — or accept the loud failure as the control, since
a refused armor is now a visible, ledger-worthy event instead of a false
assumption. What changed today is the part that was actually broken:
**the estate no longer believes eventd is armored when it isn't.**

## State left behind

- Running: patched eventd pid 13126, healthy, memory trail live.
- Governor: patched, live, armor failure loudly logged each cycle.
- Rollback (unused): restore `eventd.target-release` → `target/release/eventd`
  and `eventd.bin-durable` → `bin/eventd` from
  `backups/pre-patch-20261123T094329Z/`, restore `main.rs` /
  `resource-governor.sh` from the same dir, `restart.sh stop; restart.sh start`.
- The malformed `silent-death-fix-eventd.patch` file is left as-is
  (evidence); its content is fully applied in `src/main.rs`.
