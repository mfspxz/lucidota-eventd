# eventd silent deaths, 2026-11-22 evening — root-cause hunt

Diagnosis only. The running daemon (pid 3105, started 2026-11-23T05:40:10Z) was
not signalled, restarted, or modified. Binary verified:
`~/workspace/eventd/bin/eventd` sha256
`b5af54824b74ad2803ab4f282d50eb6fd47d672c38a3fa6320b278621f2a8f1f` (matches brief).

## Verdict up front

The two deaths have **different causes**:

- **Death 2 (~05:38Z) — PROVEN: the machine rebooted.** eventd did not crash;
  the whole VM went down and eventd was a passenger. Supervision worked as
  designed (back up 05:40:10Z, 33 watches armed).
- **Death 1 (~03:48Z) — external kill under extreme load; kernel OOM kill is
  the leading hypothesis** (consistent with the standing Nov 11 / Nov 18
  diagnosis in `~/AGENTS.md`). Mechanism-level proof no longer exists: the
  kernel log was volatile and was destroyed by the 05:38 reboot. What is
  proven is the shape of the death (traceless external termination — see
  below) and that **eventd's OOM armor was not in effect**, so nothing stood
  between the kernel OOM killer and the daemon if memory cratered between
  governor samples.

A structural finding covers both: **eventd installs no signal handlers**
(`tokio::signal` appears nowhere in `src/main.rs`), so SIGTERM, SIGINT and
SIGHUP all terminate it with zero log output by default disposition. *Any*
external kill of this daemon is traceless by design. That, more than either
individual death, is the defect to fix.

## The "1.9 GB" figure — answered

The `1945664kB` in the last governor line before death 2 is **system-wide
MemAvailable** read from `/proc/meminfo` by `~/workspace/bin/resource-governor.sh`
— not eventd's memory, not any single process's. The governor's bands:
`ok ≥ 2081 MB`, `warn 613–2081 MB` (exit 1), `critical < 613 MB`. At both
deaths the system sat in the *warn* band (~1.6–2.1 GB available). For scale,
the currently running eventd's RSS is **219,284 kB** (~214 MB).

## Death 2 timeline (all UTC, 2026-11-23)

| Time | Evidence | Source |
|---|---|---|
| 05:37:02–05:38:02 | Governor samples every ~60s: MemAvailable 1.71–2.10 GB, warn band, no critical, no kills | `state/eventd.log` lines 36342–36348 |
| 05:37:47 | Kernel boot time of the *current* boot | `uptime -s`, `/proc/uptime` (7654s at 07:45) |
| 05:38:02 | `wtmp` begins; `last -x reboot`: "system boot Mon Nov 23 05:38, still running" | `last -x` |
| 05:38:02.678 | eventd's last log line ever from the old instance (a routine governor warn) — the same second the boot began | `state/eventd.log` line 36348 |
| 05:38:03 | First entry of the only journal boot that exists; journal dir created 05:38 | `journalctl --list-boots` |
| 05:39:27 | Watchdog wake: heartbeat age 68s, `pid_alive: 0` | `~/hooks/logs/eventd-watchdog.jsonl` |
| 05:40:10 | "eventd starting", 33 watches armed (pid 3105, still current) | `state/eventd.log` line 36349 |

The reboot's own cause (host-side VM replacement vs kernel/host failure) is
**UNKNOWN** from inside the box: the journal is volatile, holds only the
current boot, and `dmesg` is not permitted. This VM is known to be replaced
under us (the watchdog hook exists precisely for "VM replacement, crashes,
OOM kills"), and the in-box evidence cannot distinguish those.

## Death 1 timeline (all UTC, 2026-11-23)

| Time | Evidence | Source |
|---|---|---|
| 03:41:12–03:44:13 | Governor warns, MemAvailable declining: 1,988 → 1,919 → 1,803 → 1,619 MB | `state/eventd.log` lines 36240–36243 |
| 03:45:11 | `rust-src` rebuild event: a cargo release build (`organelle-host`) finished after 1m35s — heavy compile load in flight | line 36244 |
| 03:45:27 | Watchdog: healthy, heartbeat age 4s | watchdog log |
| 03:45:40 | Last outbox event ever from the old instance: `cancan-data` action **timed out after 120s** (exit −3) — the box was already crawling | line 36245 |
| 03:47:27 | Watchdog: healthy, heartbeat age 4s (writes landing ~03:47:23) | watchdog log |
| ~03:47:53 | Last heartbeat write (inferred: age 94s at 03:49:27) | watchdog log |
| 03:49:27 | Watchdog wake: heartbeat age 94s, **`pid_alive: 0`** | watchdog log |
| 03:49:46 | "eventd starting", 33 watches (the restart) | line 36246 |

Death window: **between 03:47:53 and 03:49:27**. Between the last outbox
event (03:45:40) and the last heartbeat (~03:47:53) there is a ~2-minute gap
in which the heartbeat task (30s cadence, `heartbeat_secs = 30`) kept writing
while no watch emitted — the governor's ~03:46:13 sample never landed. That
pattern (watches stalled, heartbeat alive, then the process gone) fits a box
so loaded that subprocess-spawning watches lagged minutes behind a trivial
file-write task, followed by a hard external termination. It does **not**
fit a graceful exit of any kind (see disproven list).

Context for the load: this was the peak of the Nov 22 max-speed wave — up to
15 concurrent agents plus sequential cargo builds on a ~1.5-CPU box with
8 GB RAM. The parent agent's own notes record memory pressure discipline
being exercised that evening for exactly this reason.

## Source audit (`src/main.rs`, 1,166 lines, single file)

- **Exit paths are all loud — none fired.** `std::process::exit` appears only
  in `cmd_check` (exit 1, with a printed JSON error), after `run_daemon`
  returns an error (preceded by `error!("eventd fatal: …")`, exit 1), and the
  usage path (exit 2, preceded by two `error!` lines). A stdio `stop` command
  logs `info!("stop requested via stdio")` and the daemon loop ends with
  `info!("eventd shutting down")`. **None of these lines exist before either
  death.** Graceful stop, fatal error, and CLI exit are all disproven.
- **No signal handlers.** No `tokio::signal`, no `signal-hook`, nothing.
  SIGTERM/SIGINT/SIGHUP = instant silent death. (restart.sh's `stop()` sends
  SIGTERM via the pidfile; had it been invoked, the death would look exactly
  like this — see hypothesis H4.)
- **Watch tasks are fire-and-forget.** `spawn_watches` returns JoinHandles
  that are only ever `abort()`ed after a stop signal; nobody awaits them. A
  panic inside any watch task kills only that task, silently (the panic
  message goes to stderr → the same log file; if that write fails, it
  vanishes). A watch-task panic therefore **cannot** explain a dead pid, but
  it can explain individual watches going quiet.
- **The `println!` mirror is a live panic vector.** `Ctx::emit` (line ~397)
  ends the outbox append with `println!("{}", line)`. `println!` panics when
  stdout write fails. stdout is redirected to `state/eventd.log`
  (restart.sh: `>> "$LOG" 2>&1`). This is the proven 2026-11-20 death
  mechanism (AGENTS.md: tokio worker panicked "failed printing to stdout:
  Disk quota exceeded (os error 122)"). On Nov 22 the outbox appends were
  still landing at 03:45:40 and heartbeat file writes at ~03:47:53, so a
  full-disk cliff *at the moment of death 1* is not supported — but any
  future EDQUOT episode will silently kill watch tasks one emit at a time,
  and if it hits while the main task prints, the process.
- **Heartbeat errors are swallowed.** `heartbeat_task` does
  `let _ = tokio::fs::write(...)` — a failing heartbeat write is invisible
  except as staleness. (The watchdog's mtime check is the only detector.)
- **Subprocess management is sound.** `run_action` uses `tokio::process`
  with a timeout (exit −3 on timeout, as seen at 03:45:40); a hung or dead
  child cannot take the parent down. inotify watcher init failure emits a
  `watch.error` and returns from that task only. No FD/inotify exhaustion
  signature appears in the log before either death (no watcher-init or
  spawn-failure events), and exhaustion would degrade watches, not kill the
  pid tracelessly.
- **eventd's own memory growth: no evidence.** No in-log RSS series exists
  (itself an instrumentation gap — see fix). Current instance: 219 MB RSS,
  32 threads, after ~2h uptime including the 06:30 governor-critical episode.

## The governor: killer ruled out, armor ruled broken

`~/workspace/bin/resource-governor.sh` (unchanged on disk since 2026-10-26)
runs every 60s as an eventd interval watch:

- **It did not kill eventd.** Its kill path (SIGTERM, wait 8s, SIGKILL; cap
  5/run) only engages below 613 MB available, and its victim scoring skips
  any process whose cmdline matches `PROTECT='eventd|systemd|init|…'`.
  eventd's cmdline (`…/eventd --daemon --config …`) matches. Last samples
  before both deaths were warn-band, not critical. **Disproven.**
- **Its OOM armor is verifiably not in effect.** The script's first action
  each run is to write `-1000` to eventd's `oom_score_adj`. Measured now:
  `/proc/3105/oom_score_adj` = **0**. Across the entire retained outbox
  history and `/var/log/resource-governor.log` there are **zero** "armored"
  and zero "cant armor" lines — yet every run must print one or the other to
  stdout, which eventd captures. The code path explains the silence exactly:
  the `[ -w ]` test guards an `else` that logs, but a failed *write* after a
  passing test hits `echo … 2>/dev/null && log …` — no log, no else, stderr
  swallowed. (From an interactive shell the same pgrep finds the daemon and
  the file tests writable, and this session holds root + CAP_SYS_RESOURCE;
  whether the write fails in the daemon-spawned context or pgrep returns
  empty there could not be distinguished without spawning through eventd,
  which this task forbade.) Net fact, independent of mechanism: **eventd has
  been running unarmored while every record implied otherwise**, including
  through both deaths and the 06:30 critical episode today (535 MB avail,
  governor logged "nobody fired yet", killed=0).

## Hypotheses ranked

### PROVEN
- **H1 — Death 2 was a machine reboot, not an eventd failure.** Boot time
  05:37:47 (`uptime -s`), wtmp begins 05:38:02, single journal boot starting
  05:38:03, eventd's last line the same second as the boot. Restart at
  05:40:10 by supervision, as designed.
- **H2 — Death 1 was an external, traceless termination (a signal), not an
  internal exit.** No shutdown/fatal/panic/stop line; pid confirmed dead by
  the watchdog at 03:49:27; no signal handlers exist to make any signal
  visible. The process did not decide to die; it was killed.
- **H3 — eventd's OOM armor (oom_score_adj −1000) was not in effect** at the
  time of either death and is not in effect now (adj = 0; zero armor log
  lines in two independent sinks across the full retained history).

### DISPROVEN
- **H4a — Graceful stop / stdio stop / config reload loop.** Would have
  logged "stop requested", "shutting down", or "config reloaded". Absent.
- **H4b — Fatal error path (`eventd fatal` + exit 1).** Log line absent.
- **H4c — Resource-governor killed eventd.** PROTECT pattern matches
  eventd's cmdline; kill path needs < 613 MB avail; samples were warn-band.
- **H4d — A watch-task panic killed the process.** Tasks are unjoined;
  panics are task-local. (They can silently kill individual *watches* —
  a real but separate hazard, via the `println!` mirror under EDQUOT.)
- **H4e — "eventd ate 1.9 GB and OOMed on its own memory."** The 1.9 GB is
  system MemAvailable, not eventd's RSS (~219 MB measured on the current
  instance). No evidence eventd's own footprint was the pressure source;
  the pressure was box-wide (concurrent builds + agent fleet).

### UNKNOWN (with weights)
- **H5 — Death 1: kernel OOM kill (SIGKILL) during a memory crater between
  governor samples. LEADING.** For: identical signature to the proven
  Nov 11/Nov 18 deaths (AGENTS.md standing diagnosis: "silent death, no
  panic … repeat silent deaths point at OOM/cgroup kill"); MemAvailable in
  freefall 1.99 → 1.62 GB over the last four samples; a 120s action timeout
  showing severe distress minutes before; armor verifiably absent (H3), so
  eventd's ~219 MB made it an eligible mid-size victim; SIGKILL leaves no
  userspace trace, matching the evidence vacuum exactly. Against: the last
  sample (03:44:13) still showed 1.62 GB available, so the crater must have
  formed within ~4 minutes — plausible under fresh cargo link steps (the
  03:45:11 rebuild had just finished; the wave was launching more), but the
  kernel's OOM record that would prove it died with the volatile journal at
  the 05:38 reboot. Cannot be upgraded to PROVEN from surviving evidence.
- **H6 — Death 1: SIGTERM from a human/agent action** (e.g. `restart.sh
  stop`, or a `pkill` from another lane — AGENTS.md documents two proven
  pkill self-match incidents on 2026-11-21). Would be equally traceless
  (no handler). No ledger/hook record of any stop/restart action before the
  03:49:46 recovery start was found, and restart.sh's `restart` path refuses
  to stop a daemon whose heartbeat is < 90s old — the heartbeat was fresh
  until ~03:47:53. Possible, no positive evidence, weighted below H5.
- **H7 — Death 1: EDQUOT/stdout panic cascade (the Nov 20 mechanism).**
  Weakened by heartbeat writes succeeding until ~03:47:53 (the disk was
  writable at the end) and by task panics being process-local (H4d). Would
  also require the panic's own stderr write to have failed while heartbeat
  writes succeeded. Low weight; the vector is nevertheless real and is
  closed by the patch.
- **H8 — Death 2's reboot cause** (host VM replacement vs host/kernel
  failure): indistinguishable from inside; no in-box evidence survives a
  volatile-journal reboot. Not an eventd action item either way —
  supervision already handles it.

## The fix (patch files, NOT applied)

For the leading hypothesis (H5) the honest statement is that no eventd code
change prevents a kernel SIGKILL — load discipline (the standing AGENTS.md
rule) and *working armor* do. The patches therefore target the two things
that are actually broken and the one thing that made this hunt hard:

1. **`silent-death-fix-governor.patch`** — `~/workspace/bin/resource-governor.sh`:
   the armor write becomes verified (`oom_score_adj` read back == −1000) and
   failures log loudly (`ARMOR FAILED pid=… adj=…`) instead of vanishing
   through `2>/dev/null &&`. This is the direct fix for proven H3: either
   eventd gets its armor, or the failure becomes a visible, ledger-worthy
   event instead of a silent false assumption.
2. **`silent-death-fix-eventd.patch`** — `src/main.rs`, three small changes:
   a **signal witness** (SIGTERM/SIGINT/SIGHUP logged at ERROR, exit
   128+signo — converts any future H6-style death from traceless to
   self-reporting); a **heartbeat memory trail** (`state/heartbeat.mem`:
   own RSS + MemAvailable every 30s — a future H5 death leaves a ≤30s-old
   memory snapshot, and a flattening RSS curve would instead indict eventd
   itself); and a **non-panicking stdout mirror** in `emit()` (closes the
   proven Nov 20 EDQUOT panic vector, H7).

## Instrumentation if the owner wants more before the next death

- **Persistent journal**: set `Storage=persistent` in
  `/etc/systemd/journald.conf` (needs a restart of systemd-journald, and
  disk budget on the constrained overlay — weigh it). This single change
  would have converted H5 from UNKNOWN-leading to PROVEN/DISPROVEN: the
  kernel's "Out of memory: Killed process … (eventd)" line, and death 2's
  reboot reason, would both survive.
- **Watchdog already records the right things** (heartbeat age + pid_alive
  per wake — those two fields carried this investigation). Add the dead
  pid's last `heartbeat.mem` contents to the wake payload once the patch
  lands.
- Nothing else: the governor's 60s MemAvailable series in the outbox is
  already the right cadence; the gap was only ever the last ~4 minutes and
  eventd's own RSS, both covered above.

## Files

- This report: `~/workspace/eventd/SILENT-DEATH-HUNT-2026-11-22.md`
- Patch (unapplied): `~/workspace/eventd/silent-death-fix-eventd.patch`
- Patch (unapplied): `~/workspace/eventd/silent-death-fix-governor.patch`
- Evidence: `~/workspace/eventd/state/eventd.log` (lines 36240–36349),
  `~/hooks/logs/eventd-watchdog.jsonl` (2026-11-23 03:43–05:43 entries),
  `/var/log/resource-governor.log`, `src/main.rs`, `restart.sh`,
  `~/workspace/bin/resource-governor.sh`, `~/AGENTS.md` lines 149/167/201.
