**eventd — Manual**

Version: 1.0.0
Updated: 2026-11-21
Changelog: → 11
Content: CC0 1.0. Code samples: MIT.

This manual covers eventd, the local event bus at `~/workspace/eventd`. It was written on 2026-11-21 from read-only sources during a disk quota outage: no file was created, edited, or deleted to produce it, and the tutorial in §2.5 was not run end to end. Every number carries the time it was read. Where the sources disagree, the manual says so instead of picking a side. When this manual and the code disagree, the code wins; see → 1.6.

# 1 Overview

eventd is the local event bus: one Rust tokio daemon that watches files, tails the ledger, and runs interval checks, then appends every firing to a single outbox file. Hooks read the outbox and wake an agent only when judgment is needed. Nothing polls on a timer unless the timer is a declared backstop; see → 6.1.

## 1.1 What eventd is

eventd is a single-binary daemon (`eventd`, version 0.1.0) that turns filesystem changes, ledger rows, and command results into events. It runs three kinds of watches — inotify file watches, a ledger tail, interval change-detection — and every firing becomes one JSON line in the outbox at `~/workspace/eventd/state/events.jsonl`. Watches run as subprocesses; no agent turn is woken by a watch firing. The agent-wake layer sits above the outbox, not inside the daemon; see → 4.6.

## 1.2 What eventd is not

eventd is not a scheduler, not a job runner, and not an agent. It does not decide what a firing means, does not retry failed actions, and does not wake anyone by itself. A watch action that exits nonzero is recorded, not retried; a firing nobody reads stays in the outbox unread. If the alerts hook is disabled, actionable events wake nobody; see → 10.5.8.

## 1.3 The stdio protocol

The daemon speaks newline-delimited JSON on stdin and stdout. Four commands exist: `status`, `emit`, `reload`, `stop`. Requests are one JSON object per line; responses are one JSON object per line. Logs go to stderr as JSON, so stdout carries protocol lines and event mirrors only. The shapes below come from `src/main.rs`; the contract was live-tested on 2026-10-08 (INTEGRATION-NOTES.md). A detached daemon started by `restart.sh` has stdin closed, so these commands are unreachable in normal operation; see → 2.4.

### 1.3.1 status

Request: `{"cmd":"status"}`. Response: `{"ok":true,"uptime_secs":N,"watches":[{"id":"...","kind":"...","emit_kind":"..."}]}`. `uptime_secs` counts from daemon start and survives a config reload, because the start timestamp is captured before the reload loop.

### 1.3.2 emit

Request: `{"cmd":"emit","kind":"...","detail":"..."}`. The daemon appends an event with `watch_id` `"stdio"`, the given kind (or `"manual.emit"` when kind is empty), exit code 0, and the detail as output. The client sees two lines back: the event JSON line first (the stdout mirror), then `{"ok":true}`.

### 1.3.3 reload

Request: `{"cmd":"reload"}`. The daemon re-reads the config file. When the new config loads, it replies `{"ok":true,"reloaded":true}` and respawns every watch in place: same process, new watch tasks, uptime preserved. When the new config fails to load, it replies `{"ok":false,"error":"..."}` and keeps running on the old config.

### 1.3.4 stop

Request: `{"cmd":"stop"}`. The daemon replies `{"ok":true,"stopping":true}`. The reply is wrong: the daemon reloads instead of stopping. Reload and stop send the same message on the same channel, and the shutdown branch is unreachable while the sender is held; see → 10.5.1. The working stop path is `restart.sh stop`; see → 4.4.2.

## 1.4 Current status

As of 2026-11-21 ~15:29 UTC the daemon was alive but the estate was not healthy: two daemon processes were running the same config (→ 8.6), the heartbeat was 17 minutes stale while events still flowed (→ 8.7), `eventd --check` returned `ok:false` with 8 problems (→ 9.7), and the alerts hook had been disabled since 2026-10-11 (→ 10.5.8). The numbers behind this paragraph are in → 10.1. The disk quota outage in force that day explains part of it and none of the disabled hook.

## 1.5 Layout

| Path | What it is |
|---|---|
| `~/workspace/eventd/eventd.toml` | The config: globals plus 33 watches |
| `~/workspace/eventd/src/main.rs` | The whole daemon: config, watches, protocol, webhook, 17 tests |
| `~/workspace/eventd/Cargo.toml` | Package `eventd` 0.1.0, tokio + notify + serde + reqwest (rustls) |
| `~/workspace/eventd/restart.sh` | Supervisor helper: start / stop / restart / status |
| `~/workspace/eventd/target/release/eventd` | The built binary (11,980,528 bytes, 2026-11-20 19:33 UTC) |
| `~/workspace/eventd/bin/eventd` | Durable binary copy (11,980,528 bytes, 2026-11-20 19:42 UTC) |
| `~/workspace/eventd/state/events.jsonl` | The outbox, append-only JSONL |
| `~/workspace/eventd/state/heartbeat` | Heartbeat file, RFC3339 UTC content, mtime is the signal |
| `~/workspace/eventd/state/eventd.log` | Daemon log (JSON on stderr, redirected here) |
| `~/workspace/eventd/state/eventd.pid` | Pidfile; missing during the Nov 21 outage |
| `~/workspace/eventd/state/ledger_off_ledger-alerts.txt` | Ledger-tail byte offset (23,270,145 at read time) |
| `~/workspace/eventd/INTEGRATION-NOTES.md` | 2026-10-08 ADOPT crate integration notes |
| `~/workspace/eventd/INCIDENT-2026-10-26.md` | The Oct 26 outage record |
| `~/hooks/scripts/eventd-watchdog.sh` | Watchdog poll script |
| `~/hooks/scripts/eventd-alerts.sh` | Alerts triage poll script |
| `~/hooks/definitions/eventd-watchdog.json` | Watchdog hook definition (enabled, 120s poll) |
| `~/hooks/definitions/eventd-alerts.json` | Alerts hook definition (disabled since 2026-10-11) |

## 1.6 Where the truth lives

Precedence when sources disagree: `src/main.rs` over this manual, `eventd.toml` over the watch table in → 3.6, the ledger over recollected dates. Incident dates in §8 come from `INCIDENT-2026-10-26.md` and ledger entries cited by sequence number. Live numbers in §10 were read on 2026-11-21 between 15:27 and 15:31 UTC and are stale by the time you read them; re-read them with the commands in §2.

# 2 Quickstart

Five commands cover daily operation: status, outbox tail, config check, log tail, restart. The expected outputs below are real outputs captured on 2026-11-21, warts included, each annotated where the output misled.

## 2.1 Check the daemon is alive

```sh
cd ~/workspace/eventd && ./restart.sh status
```

Observed 2026-11-21 ~15:27 UTC:

```text
running (pid 142957, no pidfile)
heartbeat: 2026-11-21T15:12:24.102667088Z
outbox lines: 41210
```

That output was wrong in one field and stale in another: pid 142957 was a bash monitoring shell, not the daemon (→ 9.5), and the heartbeat was 15 minutes old while the daemon was emitting (→ 9.8). Trust the verdict only after cross-checking with `pgrep -x eventd`, which matches the process name and cannot match a shell:

```sh
pgrep -x eventd
```

Observed at 15:28:59 UTC: two pids, `142959` and `146194` — two daemons, a problem in its own right (→ 9.6). One pid is the healthy shape. Zero pids means the daemon is down; see → 9.1.

## 2.2 Read the outbox

```sh
tail -n 2 ~/workspace/eventd/state/events.jsonl
```

Observed 2026-11-21 15:28:59 UTC:

```json
{"id":"2aeb673589e89639884f3dbc041053b0","ts":"2026-11-21T15:27:31.186888452Z","watch_id":"resource-governor","kind":"watch.error","exit":1,"output":"2026-11-21T15:27:31Z warn 1193172kB\n"}
{"id":"a616ac1f5a48ef7b828f461bb33de2d4","ts":"2026-11-21T15:28:31.240728174Z","watch_id":"resource-governor","kind":"watch.error","exit":1,"output":"2026-11-21T15:28:31Z warn 1523696kB\n"}
```

A fresh timestamp on the last line proves the daemon is alive and a watch is firing. The field layout is in → 4.1. To count lines: `wc -l ~/workspace/eventd/state/events.jsonl` (41,211 at 15:28:59 UTC).

## 2.3 Validate the config

```sh
cd ~/workspace/eventd && ./target/release/eventd --check --config eventd.toml
```

Observed 2026-11-21 ~15:27 UTC (reformatted here; the real output is one JSON line):

```json
{"ok":false,"outbox":"~/workspace/eventd/state/events.jsonl",
 "problems":["gmail-incoming: path missing: ~/workspace/goals/bougie-apartment-fund/files/1000-today/pipeline/triggers/gmail-incoming.jsonl",
  "gmail-incoming: no watch paths exist",
  "hypertimeline-audit: path missing: ~/workspace/dogfood/audit",
  "hypertimeline-audit: no watch paths exist",
  "hypertimeline-scoreboard: path missing: ~/workspace/dogfood/track-j/SWARM-SCOREBOARD.md",
  "hypertimeline-scoreboard: no watch paths exist",
  "cancan-data: path missing: ~/workspace/drive-archive-embed/work/embed6_out0.jsonl.tmp",
  "cancan-data: path missing: ~/workspace/drive-archive-embed/work/embed6_out4.jsonl.tmp"],
 "state_dir":"~/workspace/eventd/state","watches":33}
```

`--check` exits 0 even when `ok` is false; the exit code only goes to 1 when the config file fails to load at all. Parse the `ok` field, not the exit code. Three watches had no existing paths at all and were silently dead; see → 9.7.

## 2.4 Talk to the daemon

The stdio protocol (→ 1.3) is reachable only when the daemon starts with stdin attached. `restart.sh` starts it with stdin closed (`< /dev/null`), so a supervised daemon accepts no stdio commands: there is no socket, no FIFO, and no control channel. The file `state/control.pipe` looks like one — it holds `{"cmd":"status"}` and is dated Oct 9 — but it is a 17-byte regular file, not a pipe, and no code reads it; see → 10.5.10. In practice, operators use `restart.sh status`, `--check`, and the outbox. Do not start a second foreground daemon against the live config to reach stdio: it would run all 33 watches a second time (→ 9.6).

## 2.5 Tutorial: first watch end to end

This tutorial adds a file watch that fires when a scratch file changes. It was not run on 2026-11-21: the disk quota outage in force that day forbids new files, and the trigger step creates one. The expected outputs are the shapes the code produces (→ 4.1), checked against live outbox lines from the same day. Run it after the outage clears.

Run record 2026-11-24 (SDX-073): the tutorial was run end to end against a scratch eventd instance (own config, own state dir, tutorial watch only), because §2.5.3's restart step must not disturb the live daemon. The output blocks in → 2.5.2, → 2.5.3, and → 2.5.5 are the real captured outputs of that run, each with its command and exit code. The live daemon was not restarted or stopped.

### 2.5.1 Write the watch

Append this block to `~/workspace/eventd/eventd.toml`:

```toml
[[watch]]
id = "tutorial-first"
kind = "file"
paths = ["~/workspace/eventd-tutorial/trigger.txt"]
debounce_secs = 5
run = "echo fired"
emit_kind = "tutorial.fired"
action_timeout_secs = 30
```

One block, one watch. The `id` must be unique in the file; the daemon does not check for duplicates. Field meanings are in → 3.1.

### 2.5.2 Validate it

```sh
cd ~/workspace/eventd && ./target/release/eventd --check --config eventd.toml
```

Captured real output, 2026-11-24 (SDX-073): the scratch config held the tutorial watch only, with the trigger file created first, so the count is 1, not 34. Command: `./target/release/eventd --check --config <scratch eventd.toml>` — exit 0:

```json
{"ok":true,"outbox":"~/workspace/factory-takeover-2026-11-24/evidence-w37-38/F/scratch-eventd/state/events.jsonl","problems":[],"state_dir":"~/workspace/factory-takeover-2026-11-24/evidence-w37-38/F/scratch-eventd/state","watches":1}
```

The same day's `--check` against the live config (exit 0) reported `ok:false` with `watches:36` and the same 8 problems recorded in → 2.3.

When `ok` is false, read the problems list before going further; see → 9.7. Create the trigger file first (`mkdir -p ~/workspace/eventd-tutorial && touch ~/workspace/eventd-tutorial/trigger.txt`) or the check reports the path missing.

### 2.5.3 Load it

A detached daemon cannot take `reload` over stdio (→ 2.4), so load the new config with a restart:

```sh
cd ~/workspace/eventd && ./restart.sh restart
```

Not run against the live daemon on 2026-11-24 (SDX-073): a restart would disturb the production daemon, so this step was exercised on the scratch instance instead. Captured real output of starting the scratch daemon (`eventd --daemon --config <scratch eventd.toml>`, pid 137016) and grepping its log (`grep 'tutorial-first' <scratch state>/eventd.log` — exit 0):

```text
{"timestamp":"2026-11-25T00:57:37.525612Z","level":"INFO","fields":{"message":"file watch armed","watch_id":"tutorial-first"}}
```

The `restart.sh restart` output shape below is the 2026-11-21 code-derived record, retained and re-labelled, not a captured run:

```text
stopped
eventd started (pid NNNNN)
```

When the heartbeat is fresh the restart guard skips the restart entirely (→ 4.4.4). A skip means the new watch did not load. When the guard skips, run `./restart.sh stop`, wait for the process to exit, then `./restart.sh start`. Confirm the watch armed by grepping the log:

```sh
grep 'tutorial-first' ~/workspace/eventd/state/eventd.log | tail -n 2
```

### 2.5.4 Fire it

```sh
echo hello >> ~/workspace/eventd-tutorial/trigger.txt
```

The watch fires after the debounce quiet period (5 seconds here, plus up to 1 second of tick delay; see → 3.2.1). The action runs `echo fired` as a subprocess and the daemon emits one event. Run 2026-11-24 on the scratch instance (SDX-073): the command above exited 0 and the event in → 2.5.5 followed after the debounce.

### 2.5.5 Read the event

```sh
tail -n 1 ~/workspace/eventd/state/events.jsonl
```

Captured real output, 2026-11-24 (SDX-073): `tail -n 1 <scratch outbox>` — exit 0:

```json
{"id":"ac41722e5d18a8616f280a752fe11951","ts":"2026-11-25T00:57:49.610118006Z","watch_id":"tutorial-first","kind":"tutorial.fired","exit":0,"output":"fired\n"}
```

No event within 30 seconds means the watch never armed or the path never matched; work through → 5.3. Remove the tutorial block from `eventd.toml` and restart when finished, or the watch fires on every future edit of the scratch file.

# 3 Watches

A watch is one entry in `eventd.toml`: a trigger, an action, and an event kind. The daemon spawns one tokio task per watch at startup and on reload. Three trigger kinds exist; the action and emission rules differ by kind, and the differences are the source of most confusion about eventd.

## 3.1 What a watch is

Every watch carries an `id`, a `kind` (`file`, `ledger`, or `interval`), a `run` command, an `emit_kind`, and an `action_timeout_secs` (default 600, floor 30). File watches add `paths`, `recursive_paths`, `ignore_dirs`, and `debounce_secs` (default 10, floor 2). Ledger watches add `path` and `pattern`. Interval watches add `every_secs` (floor 30), `fire_on_exit`, and `on_change_only`. Unknown `kind` values emit one `watch.error` at startup and the watch never runs. The `run` default is `true`, which is how emit-only watches (ledger-alerts) declare themselves.

## 3.2 File watches

A file watch uses inotify (via the `notify` crate) on its paths. A filesystem event on a watched path starts the debounce wait; after the wait the action runs once and one event is emitted. The watch does not report which path changed or what changed about it: the event carries the action's output, not the filesystem delta. To learn what changed, the action itself must look.

### 3.2.1 Debounce and cooldown

Debounce is a wait, not a quiet-period reset. When a filesystem event arrives, the task waits one second, then sleeps the full `debounce_secs`, then drains and discards any events that arrived during the sleep, then fires. After firing, a cooldown equal to `debounce_secs` ignores further filesystem events. A burst longer than the debounce still fires once per debounce-plus-cooldown cycle: the `cancan-data` comment in the config works this out as at most one fire per ~4 minutes at `debounce_secs = 120`. Short debounces (5 seconds on the canary watches) fire fast; long ones (300 seconds on the dev-loop observe watches) coalesce sustained editing into one run.

### 3.2.2 Recursive paths and ignore_dirs

`paths` are watched non-recursively; `recursive_paths` are watched recursively. A path listed in both is watched twice, the second time recursively, which is harmless. `ignore_dirs` matches whole path components: an event is skipped when any component of its path equals one of the listed names. `target`, `.git`, `__pycache__`, `node_modules`, `.venv`, and `hidden_files` appear across the config for this reason. The match is on components, not substrings: ignoring `target` does not ignore `target-backup`.

### 3.2.3 Missing paths are skipped silently

At arm time, a path that does not exist is skipped with no error and no event. A watch whose paths are all missing arms with zero paths and never fires; nothing in the log or the outbox says so. Only `--check` reports it. On 2026-11-21 three watches were in this state (`gmail-incoming`, `hypertimeline-audit`, `hypertimeline-scoreboard`); see → 9.7. A watch that arms over a path deleted later keeps its inotify registration on a dead inode; behavior after deletion is untested and unknown.

### 3.2.4 File watches always emit

A file watch emits on every fire with its `emit_kind` and the action's real exit code, whatever that code is. `fire_on_exit` is ignored for file watches: the code never consults it outside the interval task. Eight file watches in the current config carry a `fire_on_exit` key that does nothing (marked † in → 3.6), and several of their comments describe exit-2-only firing that the code does not implement. The `checkpoint-refresh` comment claims exit 0 is a silent no-op; the code emits on exit 0 with `exit: 0` attached. Consumers must filter on the exit code themselves. The interval rule is different; see → 3.4.1.

## 3.3 Ledger-tail watches

A ledger watch polls a JSONL file every 5 seconds, reads new bytes past a saved offset, and fires once per new line matching a substring pattern. One ledger watch exists in the current config: `ledger-alerts`, pattern `"verdict": "alert"`, on `~/ledger/ledger-0001.jsonl`, action `true`, kind `ledger.alert`.

### 3.3.1 Byte offset and rotation

The offset lives in `state/ledger_off_<id>.txt` (23,270,145 bytes at read time on 2026-11-21) and is written after each poll that consumes lines. When the file shrinks below the offset (rotation or truncation), the offset resets to 0 and the whole file is scanned again. A trailing partial line is held for the next poll; only complete lines are matched. Deleting the offset file replays the entire ledger from the start on the next poll.

### 3.3.2 Pattern match and EVENT_LINE

The pattern is a substring test (`line.contains(pattern)`), not a regex and not a JSON query. Each matching line runs the action once, with the full line in the `EVENT_LINE` environment variable and the event id in `EVENT_ID`. The event output is the first 500 bytes of the line, a newline, then the action output. Two hazards live here: the 500-byte slice indexes bytes, so a multibyte UTF-8 character straddling byte 500 would panic the ledger task (and a panicked task ends silently, with no `watch.error`); and matching lines are processed sequentially, so a slow action delays the next poll.

### 3.3.3 The ledger tail re-reads the whole file

Every 5-second poll reads the entire ledger file into memory and slices from the offset; it does not seek. At a 23 MB ledger that is roughly 4.6 MB/s of sustained reads for one watch, growing with the ledger. This is the cost of the current design, not a bug, and it is worth knowing before adding a second ledger watch.

## 3.4 Interval watches

An interval watch runs its command every `every_secs` and decides whether to emit from the exit code, the output hash, or neither. Six interval watches exist in the current config. All six use `fire_on_exit`; none uses `on_change_only`.

### 3.4.1 fire_on_exit

When `fire_on_exit` lists exit codes, the watch emits only when the action exits with a listed code, using its `emit_kind`. This is the change-detection mechanism the whole estate relies on: scripts exit 2 only when something changed (a new alert, an upstream SHA moved, a daemon was dead and got restarted) and exit 0 otherwise, so silence costs nothing. The guard scripts for `capreg-sock` and `keeper-guard` also list exit 3, which the daemon emits under the same `emit_kind`, not as `watch.error`.

### 3.4.2 on_change_only

When `on_change_only` is set, the daemon hashes the action output (SHA256) and emits only when the hash differs from the stored hash in `state/interval_hash_<id>.txt`. The flag is implemented and tested in code but unused by all 33 current watches: change detection today lives in the action scripts' exit codes (→ 3.4.1), not in the daemon's hash. A watch with both `on_change_only` and `fire_on_exit` set fires on either condition.

### 3.4.3 Plain intervals and unexpected exits

When `fire_on_exit` is empty and `on_change_only` is unset, the watch emits on every tick. When the action exits nonzero with a code not in `fire_on_exit`, the watch still emits, but the kind becomes `watch.error` instead of the watch's `emit_kind`. This is why `resource-governor` warnings (exit 1, not in `fire_on_exit = [2]`) land in the outbox as `watch.error` and dominate it: 18,509 of 41,211 lines at the last count (→ 10.3).

### 3.4.4 First-tick jitter

Interval watches sleep a random 0–5 seconds before their first tick; ledger watches sleep 0–3 seconds. The jitter stops a daemon restart from stampeding every watch onto the same tick. File watches have no jitter: they arm immediately.

## 3.5 Actions

Actions run as subprocesses under `sh -c`. The daemon never runs action code in-process. A slow action blocks only its own watch task; other watches keep firing.

### 3.5.1 Environment

Every action receives `EVENT_ID` (the event's 32-hex correlation id) and the daemon prepends `$HOME/.cargo/bin` to `PATH` and sets `HOME`. Ledger actions also receive `EVENT_LINE`. The correlation id is the join key: it appears in the outbox line, the webhook POST, and any action log that prints it.

### 3.5.2 Timeouts and exit codes

The action timeout defaults to 600 seconds with a floor of 30. A timeout reports exit `-3` with `action timed out after Ns`. A spawn failure reports exit `-2` with `spawn failed: ...`. A normal run reports the real exit code, or `-1` when the process was killed by a signal. Whether a timed-out child is reaped promptly is tokio's drop behavior and was not verified for this manual.

### 3.5.3 Output truncation

Action output (stdout, plus stderr under a `[stderr]` marker) is truncated to its last 4000 characters with a `...[truncated]...` prefix when longer. The truncation slices bytes, so a multibyte UTF-8 character straddling the cut point would panic the watch task; see the same hazard in → 3.3.2. Empty output is omitted from the event JSON entirely.

## 3.6 The current watch table

33 watches are active in `eventd.toml` as read on 2026-11-21: 26 file, 1 ledger, 6 interval. A † marks the 8 file watches whose `fire_on_exit` key is inert (→ 3.2.4). A ‡ marks the 3 watches with no existing paths (→ 9.7).

| id | kind | trigger | emit_kind |
|---|---|---|---|
| lane | interval | 300s, fire [2] | lane.alert |
| corpus | file | debounce 15s | corpus.diff |
| geppetto | file | debounce 120s | geppetto.wave |
| rust-src | file | debounce 180s | rust.rebuild |
| ledger-alerts | ledger | pattern `"verdict": "alert"` | ledger.alert |
| compute-snapshot | interval | 600s, fire [2] | compute.snapshot |
| vault-kpxc | file | debounce 30s | vault.kpxc_import |
| redteam-src † | file | debounce 180s | redteam.wave |
| forks-upstream | interval | 3600s, fire [2] | forks.upstream |
| gmail-incoming ‡ | file | debounce 5s | gmail.incoming |
| checkpoint-refresh † | file | debounce 180s | checkpoint.refresh |
| hypertimeline-audit ‡ | file | debounce 60s | hypertimeline.audit-done |
| hypertimeline-scoreboard ‡ | file | debounce 60s | hypertimeline.wave-done |
| hypertimeline-falsification | file | debounce 60s | hypertimeline.fix-done |
| hypertimeline-worklogs | file | debounce 60s | hypertimeline.wave-done |
| canary-aws | file | debounce 5s | canary.trip |
| canary-env | file | debounce 5s | canary.trip |
| canary-wallet | file | debounce 5s | canary.trip |
| canary-ssh | file | debounce 5s | canary.trip |
| resource-governor | interval | 60s, fire [2] | resource.alert |
| capreg-sock | interval | 120s, fire [2, 3] | capreg.recovered |
| cancan-data | file | debounce 120s | cancan.data_changed |
| cancan-dspy | file | debounce 300s | cancan.dspy_optimized |
| keeper-guard | interval | 120s, fire [2, 3] | keeper.recovered |
| wreck-canon-github-surface † | file | debounce 60s | canon.check |
| wreck-canon-one-pager † | file | debounce 60s | canon.check |
| wreck-canon-outreach † | file | debounce 60s | canon.check |
| apploop-outbox † | file | debounce 30s | apploop.escalated |
| apploop-receipts | file | debounce 30s | apploop.receipt |
| devloop-legallibrary-observe † | file | debounce 300s | devloop.observe-fail |
| devloop-noter-observe † | file | debounce 300s | devloop.observe-fail |
| devloop-legallibrary-receipts | file | debounce 30s | devloop.receipt |
| devloop-noter-receipts | file | debounce 30s | devloop.receipt |

The canary watches are tripwires on honeypot credential files: any modification fires `canary.trip` and the action logs a ledger alert. The guard watches (`capreg-sock`, `keeper-guard`) restart a dead service and emit only when they did. The `resource-governor` watch is the estate's memory guard: it warns on pressure and kills only on RAM critical (under 600 MB available), with disk warn-only and protected daemons exempt.

## 3.7 Disabled watches

Two watches are commented out in `eventd.toml`, preserved rather than deleted. `friends-reply` (interval 1200s, `friends.reply`) was disabled 2026-11-19 02:12 CST on Zack's order to turn off all Messenger polls until he says otherwise; its script self-expires after 2026-11-25. `ember-guard` (interval 120s, `ember.recovered`) was disabled 2026-11-20 when the v1 EMBER daemon was torn down; `keeper-guard` replaced it. Re-enabling either needs its owner's say-so, not a config edit alone.

# 4 Outbox and supervision

The outbox is the daemon's only durable output. Supervision layers, bottom to top: the daemon writes events; `eventd-supervise` (→ 4.10) respawns the daemon and holds the single-instance lock; a systemd unit (→ 4.10) supervises the supervisor and restarts it after VM boot; `restart.sh` is the legacy manual helper; the watchdog hook and the backstop cron are recovery layers for when the layers below them are gone. An earlier version of this section said the VM has no systemd; that was disproven on 2026-12-05 (→ 4.10).

## 4.1 The outbox

The outbox is `~/workspace/eventd/state/events.jsonl`, append-only, one JSON object per line. Every event carries `id` (32 hex chars, 128-bit random), `ts` (RFC3339 UTC, e.g. `2026-11-21T15:28:31.240728174Z`), `watch_id`, `kind`, `exit` (integer), and `output` (omitted when empty). The outbox is never rotated, compacted, or truncated by the daemon; see → 10.5.9. It held 41,211 lines at 15:28:59 UTC on 2026-11-21. Readers must tolerate unknown fields and unknown kinds: the outbox holds 20,399 lines of `workflow.action.*` events from a retired watch config that no current watch emits (→ 10.3).

## 4.2 The stdout mirror

Every emitted event is also printed to the daemon's stdout, after the outbox append and before any webhook POST. A supervising parent reads protocol replies and event lines from the same stream. The mirror is a copy, not a second store: when the outbox append fails, the mirror still prints, so the two can diverge. On 2026-11-21 a `cancan.data_changed` event at 15:28:38 UTC appeared in the stdout log but never landed in the outbox; see → 9.10.

## 4.3 The heartbeat

The daemon writes the current RFC3339 UTC timestamp to `state/heartbeat` every `heartbeat_secs` (30 in the current config, floor 10 in code), starting immediately at spawn. The watchdog and the restart guard read the file's mtime, never its content, so the content format is irrelevant to supervision. Two notes describe a 60-second interval (AGENTS.md for Oct 26; a ledger observation on Nov 21 that read the file twice 60 seconds apart); the config file says 30. Whether the value changed between Oct 26 and Nov 21 is unknown. A stale heartbeat with a live daemon is possible when heartbeat writes fail while outbox appends succeed; see → 8.7.

## 4.4 restart.sh

`restart.sh` is the supervisor helper: `start`, `stop`, `restart`, `status`. It uses the pidfile first and a `pgrep` fallback when the pidfile is missing. All four verbs are safe to run read-mostly except `stop` and `restart`, which kill the daemon.

### 4.4.1 start

`start` returns at once when the pidfile names a live process, and returns at once (repairing the pidfile) when the `pgrep` fallback finds a live daemon. Otherwise it creates the state directory, restores the binary from `bin/eventd` when the `target/` copy is missing, and launches detached: `setsid nohup eventd --daemon --config eventd.toml` with stdin closed and stdout/stderr appended to `state/eventd.log`. It writes the pidfile, sleeps 2 seconds, and checks the pid is alive. When the pidfile write fails (as under the Nov 21 quota outage), the check reads an empty pidfile and reports failure while the daemon runs.

### 4.4.2 stop

`stop` kills the pidfile pid with SIGTERM and removes the pidfile. With no pidfile it falls back to `pkill -f` on the full binary path. The daemon installs no signal handler, so SIGTERM ends the process at once: in-flight actions are orphaned, not waited on. Do not use the stdio `stop` command; see → 1.3.4.

### 4.4.3 status

`status` prints `running (pid N)` with the heartbeat content and the outbox line count, or `not running`. It trusts the pidfile first and the `pgrep` fallback second. Both can mislead: the `pgrep` fallback matches monitoring shells whose command lines contain the pattern (→ 9.5) and misses daemons launched with a relative path (→ 8.5.3). Confirm with `pgrep -x eventd` (→ 2.1).

### 4.4.4 restart and the health guard

`restart` first checks whether the daemon is already healthy: a live pid (from the pidfile or `pgrep`) and a heartbeat younger than 90 seconds means it prints `already healthy ... skipping restart` and exits 0 without touching the daemon. The guard exists because stale watchdog workers once killed healthy daemons. When the heartbeat file is missing, the age reads as `unknown` and the restart proceeds. The guard cannot see a relative-path daemon (→ 8.5.3), so it can restart into a duplicate.

### 4.4.5 The durable binary copy

The binary lives in `target/release/eventd`, which disk-freeing rounds treat as disposable. `bin/eventd` is the durable copy: `start` copies it back when the `target/` binary is missing. Both copies were 11,980,528 bytes on 2026-11-21 (`target/` dated 19:33 UTC Nov 20, `bin/` dated 19:42 UTC Nov 20). No hash comparison was run for this manual; byte-identical is unproven.

## 4.5 The watchdog hook

`eventd-watchdog` (definition enabled, 120s poll, 60s script timeout) polls the heartbeat file. Its script reports healthy when the pidfile pid is alive and the heartbeat is younger than 600 seconds; otherwise it logs an observation and wakes an agent to run `restart.sh restart` and verify. The hook's prompt carries the crash-loop rule (→ 4.7). The watchdog was created 2026-10-08 19:11:37 UTC and re-enabled 2026-10-26 18:33:28 UTC after 15 days disabled; see → 8.2.3. It restarts eventd after VM replacement and crashes. Since 2026-12-05 the hook is a backstop, not the primary supervision: the systemd unit (→ 4.10) owns the supervisor, and the hook plus the `eventd-backstop` cron cover the case where the unit itself is missing.

## 4.6 The alerts hook

`eventd-alerts` is the agent-wake layer on the outbox. Its script keeps a line offset in `~/hooks/state/eventd-alerts/offset`, scans new lines on each poll, and wakes an agent only for actionable kinds: `lane.alert`, `watch.error`, `ledger.alert`, `forks.upstream`, `gmail.incoming`, `hypertimeline.*` lines containing `"completion":true`, and `rust.rebuild` with a nonzero exit. Everything else is informational. The offset advances past all lines seen, actionable or not. The hook is disabled (→ 10.5.8), so none of this has run since 2026-10-11.

## 4.7 The crash-loop rule

When the daemon dies again within 5 minutes of a restart, the woken worker logs the failure to the ledger with `type=incident` and leaves the daemon stopped. No restart loop, no repeated restarts. The rule is written into the watchdog hook's prompt and was exercised on 2026-11-18: pid 1908 was OOM-killed, pid 2860 died ~3 minutes after the watchdog restart, the watchdog left it stopped per the rule, and a manual restart followed later (ledger seq 14777). A crash-loop stop is a state that waits for a human decision, not a failure to retry.

## 4.8 The webhook

When `webhook_url` is set, every emitted event is POSTed as JSON, spawned per event outside the outbox lock so a slow receiver cannot stall the pipeline. Retries use exponential backoff with jitter (500 ms to 10 s), default 3 retries with a hard cap of 10, and an outer deadline (default 60 s, floor 15). Network errors and HTTP 5xx are retried; 4xx is a receiver rejection and is not retried. Worst case is the deadline plus one in-flight request: nothing here is unbounded. The current config sets no `webhook_url`, so the webhook is off. Example from INTEGRATION-NOTES.md:

```toml
webhook_url = "http://127.0.0.1:8787/hooks/eventd"
webhook_timeout_secs = 10
webhook_max_retries = 3
webhook_deadline_secs = 60
```

## 4.9 Config layering

Configuration layers in this order, lowest precedence first: the TOML file, `EVENTD_*` environment variables, CLI flags (`--state-dir`, `--outbox`, `--heartbeat-secs`). The file is required; a missing file is a fatal error. Two gotchas, both caught by tests on 2026-10-08: the nesting separator is double underscore (`EVENTD__NESTED__KEY`), because single underscore would split `EVENTD_HEARTBEAT_SECS` into a nested key; and the prefix separator must be set explicitly to single underscore, because the separator setting otherwise changes the prefix pattern and `EVENTD_*` variables are silently skipped. `EVENTD_HEARTBEAT_SECS=45` parses as an integer.

## 4.10 Durable supervision: eventd-supervise under systemd

`eventd-supervise` is the daemon's supervisor (source: `src/bin/eventd-supervise.rs`). It holds an exclusive flock on `state/supervise.lock` for its whole life — a second supervisor exits with code 2 instead of double-spawning the daemon — respawns a dead daemon after 1 s, and trips a circuit breaker at 3 daemon deaths inside 60 s: it appends a `lucidota-receipt/1` incident to the ledger and exits 1 rather than hot-looping. SIGTERM/SIGINT are forwarded to the daemon, after which the supervisor exits without respawning: an intentional stop is not a crash. The supervisor panics at startup when `HOME` is unset (it resolves all paths under `$HOME/workspace/eventd`), so any launcher must set `HOME=/home/hatch`.

Why the supervisor kept dying on 2026-12-05 (proven that night): a supervisor launched from an agent exec session lives in that session's `hatch-tool-prepared-*` cgroup and is killed when the session is torn down — measured lifespan ~98 s, repeatedly — and `setsid`/`nohup` do not escape the cgroup. Every hook- and cron-launched supervisor that night died the same way, which is what exhausted the watchdog's restart cap (→ 4.5). The daemon itself never crashed; the outbox never lost a persisted line.

The durable owner of supervision is a systemd system unit, `/etc/systemd/system/eventd-supervise.service` (installed and enabled 2026-12-05; full record in `DURABILITY-REPORT.md` in this directory). It runs the supervisor in `system.slice`, outside every tool-session cgroup, with `WorkingDirectory=/home/hatch/workspace/eventd` and `Environment=HOME=/home/hatch`. Layering is deliberate: systemd supervises only the supervisor (`Restart=on-failure`, `RestartSec=5s` — a breaker trip or supervisor death is retried at that cadence, a clean stop stays stopped), and the supervisor supervises the daemon. The unit is enabled for `multi-user.target`. The replacement leg was exercised the same morning, and it failed exactly as the risk case below predicted: a VM replacement at ~09:29:35 UTC on 2026-12-05 (boot id `530a2353-…` → `b2867d3f-…`) wiped `/etc` — the unit file was gone — while the home directory survived intact (outbox at 65,794 lines, untouched). PROVEN: `/etc` does not survive this estate's VM replacements; the home directory does. The canonical unit file therefore lives in the home directory, at `systemd/eventd-supervise.service` in this directory; the `/etc` copy is a cache seeded from it. The watchdog hook's worker instructions carry the reinstall case (case 4: unit missing → `cp` the home copy to `/etc/systemd/system/`, `daemon-reload`, `enable --now`, then verify as usual). That seed path was proven end-to-end on 2026-12-05: the `/etc` unit was deliberately deleted and the recovery commands alone restored supervised operation — supervisor back in `system.slice`, heartbeat advancing on the 30 s cadence, outbox never decreased (65,794 → 65,795 across the whole operation; full record in `HOME-DURABILITY-REPORT.md` in this directory). Boot-time auto-start on a *reboot of this same image* remains unverified; recovery after a *replacement* is now a watchdog wake away, not a manual repair. The transient `systemd-run` unit that bridged 2026-12-05 was stopped once the durable unit took the lock; the handover cost one daemon restart (~11 s), with the flock guaranteeing no double-run at any point.

# 5 How-to

Each section here is one task, written to be followed without asking a follow-up. Commands assume the working directory `~/workspace/eventd` unless stated.

## 5.1 Add a watch

Append a `[[watch]]` block to `eventd.toml` (shape in → 2.5.1), run `--check` (→ 2.3), fix every problem it reports, then restart (→ 5.2). Pick the narrowest trigger that catches the change: a single file path over a recursive tree, a 5-second debounce for tripwires, 120–300 seconds for anything that fires during sustained editing. Write the action to exit 2 only on a real change when the watch is an interval watch; on a file watch, remember the exit code is recorded, not filtered (→ 3.2.4). Never point a watch's action output back into its own watched path: the post-fire cooldown (→ 3.2.1) suppresses immediate feedback, but the next cycle fires again.

## 5.2 Reload config

There are two reload paths and only one works on a supervised daemon. The stdio `reload` command (→ 1.3.3) respawns watches in place, but stdio is unreachable on a daemon started by `restart.sh` (→ 2.4). The working path is `./restart.sh restart`, which kills the daemon and starts it on the new config. When the health guard skips the restart (→ 4.4.4), the new config did not load: run `./restart.sh stop`, confirm the process is gone with `pgrep -x eventd`, then `./restart.sh start`. Verify the new watch armed with `grep '<watch-id>' state/eventd.log`.

## 5.3 Debug a silent watch

Work in this order. First, `--check`: a missing path is the commonest cause, and it arms silently (→ 3.2.3). Second, grep the log for the watch id and `file watch armed` / `watch.fire`: no arm line means the daemon never started the task (bad kind, or the config never reloaded). Third, run the action by hand in a shell: a failing action still emits for file and ledger watches, so total silence points at the trigger, not the action. Fourth, for interval watches, check the exit code the action really returns: an interval watch with `fire_on_exit = [2]` stays silent on exit 0 and exit 1 alike, and exit 1 surfaces only as `watch.error` (→ 3.4.3). Fifth, check for a duplicate daemon (→ 9.6): two daemons interleave events, and the one you are watching may not be the one firing.

## 5.4 Restart safely

Use `./restart.sh restart` and nothing else. Never `pkill -f "eventd --daemon"`: the bare pattern matches any shell whose command line contains it, including the shell running the pkill, and kills the caller. This was proven twice on 2026-11-21 by watchdog workers (→ 8.5). The safe pattern matches the full binary path:

```sh
pkill -f "workspace/eventd/target/release/eventd --daemon"
```

The `[e]ventd` bracket trick stops pkill from matching itself but does not stop it from matching a shell whose command line contains the pattern. The rule: a `pgrep`/`pkill -f` pattern must be specific enough that no plausible invoking command line contains it. Even the full-path pattern has blind spots; see → 8.5.3.

## 5.5 Kill a duplicate daemon

List the daemons by process name, then inspect each command line before killing anything:

```sh
for p in $(pgrep -x eventd); do ps -o pid=,ppid=,lstart=,etime=,args= -p $p; done
```

Keep the daemon started by `restart.sh` (absolute binary path, pidfile if one exists) and kill the other with `kill <pid>` (SIGTERM, no `-f` pattern). Verify with `pgrep -x eventd` and confirm the survivor is emitting by watching the outbox for one fresh event. Never `pkill -f` a duplicate: the pattern matches both daemons and, when a monitoring shell is present, the shell too.

## 5.6 Read the log

```sh
tail -n 50 ~/workspace/eventd/state/eventd.log
```

The log is JSON on stderr (default level `eventd=info`, override with `RUST_LOG=debug`). Lifecycle lines to look for: `eventd starting` (with the watch count), `file watch armed` per file watch, `watch.fire` spans around action runs, `event.dispatch` around emissions. A panic line (`failed printing to stdout`) means the quota outage killed the process; see → 8.4. No log line at all before a death means a hard kill (OOM/cgroup), not an eventd bug; see → 8.3.

## 5.7 Find a watch's state files

State files live in `~/workspace/eventd/state/` and are named per watch id: ledger offsets `ledger_off_<id>.txt`, interval hashes `interval_hash_<id>.txt`. The outbox, heartbeat, log, and pidfile are shared. Deleting a ledger offset file replays the whole ledger on the next poll (→ 3.3.1). Deleting an interval hash file makes the next tick look like a change under `on_change_only` (→ 3.4.2). No state file is needed for file watches.

# 6 Why

The doctrine in this section is Zack's, recorded in AGENTS.md and the config comments. It is not presented as industry consensus; it is the recorded reasoning of this estate, with the dates it was learned.

## 6.1 Events primary, crons backstop-only

Watches detect; crons verify. A watch fires when something changes and costs nothing while idle; a cron fires on a schedule and costs a worker turn whether anything changed or not. The doctrine keeps crons only where a periodic check is the point: the geppetto hourly cron stays as a 6-hour-staleness backstop, and the 22:00 rust-nightly cron stays as a nightly verify/report backstop on Zack's standing order. Everything else that was a cron became a watch. Before adding a polling cron for anything eventd can watch, check `eventd.toml` first.

## 6.2 Why no polling crons

Two failures in one day settled it. On 2026-10-09 the red-team loop was built as two timer crons (30-minute cycle, 1-hour watchdog) despite the standing doctrine; Zack counted it as automation failure #18 and both crons were removed within the hour. The loop is now the `redteam-src` file watch firing on code changes, with `governance-check.sh` refusing to run a wave when any timer cron references the loop. The same day, `forks-daily-sync` was built as a timer cron (failure #23), removed within the hour, and replaced by the `forks-upstream` interval watch, which fires only when an upstream SHA changes. The lane monitor tells the cost side: as a 5-minute cron it burned ~288 worker turns a day; as an interval watch it runs as a subprocess and emits only on exit 2.

## 6.3 Why stdio

Zack's order on 2026-10-08 was "why not 100% stdio tokio event-based", and the daemon follows it: newline JSON on stdin and stdout, no TCP port, no socket file, no auth surface. A supervising parent reads protocol lines without filtering, because logs go to stderr and never touch stdout. The trade is reachability: a daemon started detached has no stdin to speak to (→ 2.4). The estate accepted that trade, since the operator path (`restart.sh`, `--check`, the outbox) covers daily work without stdio.

## 6.4 Why the outbox instead of direct wakes

The outbox decouples detection from judgment. eventd detects everything deterministically and appends; hooks poll the outbox and wake an agent only when judgment is needed. A burst of 100 firings costs 100 cheap appends and one wake with the last 5 hits, instead of 100 wakes. The offset file in the alerts script is what makes the decoupling exact: every line is triaged once, in order, and a disabled hook leaves a measurable gap (20,455 lines on 2026-11-21; → 10.5.8) instead of silent loss. The outbox is also the audit trail: every incident in §8 was reconstructed from it.

## 6.5 Why actions are subprocesses

Actions run under `sh -c` so the daemon never embeds their logic. A watch action can be any script in any language, changed without rebuilding the daemon, and a crashing action cannot take the daemon down with it: the worst case is a nonzero exit code in the outbox. The cost is process spawn per fire and no shared state between the daemon and its actions beyond `EVENT_ID` and `EVENT_LINE` (→ 3.5.1).

## 6.6 Why the heartbeat is a file

The watchdog judges liveness by stating a file's mtime. A file needs no cooperation from the daemon to observe: when the daemon dies, the mtime stops advancing, and the watchdog sees staleness from outside the process. A socket or an HTTP endpoint would need the daemon alive to answer, which is the thing being tested. The content (an RFC3339 timestamp) is for humans; the mtime is the signal. The design's weak point is the write path: when heartbeat writes fail while outbox appends succeed, the watchdog sees a dead daemon that is alive (→ 8.7).

# 7 ELI25

## 7.1 The intercom

Picture a building where every room has an intercom button. When something happens in a room — a file changes, a ledger row lands, a check finds a change — the room presses its button and announces itself on the intercom. Nobody patrols the halls on a schedule. That is the whole design: rooms announce, nobody patrols. eventd is the intercom panel: it listens to every room, writes each announcement into a logbook (the outbox), and does nothing else. The announcements are short and all in the same format, so anyone can read the logbook later and know exactly what happened, when, and in which room.

## 7.2 The night watchman and the triage nurse

Two people work from the logbook. The night watchman (the watchdog hook) walks past the intercom panel every two minutes and checks one thing: is the panel's clock still ticking? When the clock stops, he restarts the panel. When the panel dies twice in five minutes, he stops restarting it and writes up an incident instead of looping forever. The triage nurse (the alerts hook) reads new logbook pages every minute and decides which announcements need a human: a lane outage, a broken watch, a failed build. Routine announcements she files without waking anyone. Since 2026-10-11 the nurse has been off duty — the hook is disabled — so the logbook keeps growing and nobody is triaging it; see → 10.5.8.

# 8 Incidents

Every incident here is sourced: the incident file, a ledger sequence, or a live reading on 2026-11-21. Unknowns are marked unknown, including the actor who disabled the hooks on Oct 11: the incident file says attribution is not established, and this manual does not attribute it.

## 8.1 Oct 12: the kernel OOM killer

On 2026-10-12 the daemon died 21 times between 00:19:54 UTC and the morning, every ~4–7 minutes, with zero panic or log lines at death — the SIGKILL signature. Ledger seq 14521 (2026-10-12T02:36:11Z) records the diagnosis: the kernel OOM killer, with eventd holding the highest oom_score on the box (670, adj 0) on an 8 GB box with ~460 MB available and no swap. Under any allocation spike the kernel picked eventd first. A restart at 02:28:05 UTC (pid 31232) survived the 5-minute crash-loop check and was left running. The resource-governor watch firing constantly at under 600 MB available was a symptom of the same pressure, not the killer.

## 8.2 Oct 26: fourteen days down

On 2026-10-26 eventd was found dead with a stale pidfile. The outage had two parts (a ~14-day gap and a 6-hour gap) and one root cause (a disabled watchdog). The record is `INCIDENT-2026-10-26.md`.

### 8.2.1 The gap

The watchdog was disabled on Oct 11, so every eventd death after Oct 11 went unnoticed. The gap ended by the Oct 26 morning restart lasted ~14 days. No outbox events were written during the gap; everything the watches would have caught was missed silently. There is no backfill: a dead event bus does not replay what it missed.

### 8.2.2 Two restarts in one morning

The morning restart ended the 14-day gap (pid 9519). The daemon then died again at ~05:33 PDT (last outbox write 12:33 UTC) and was found dead with the stale pidfile 9519. It was restarted at 11:29 PDT via `./restart.sh start` as pid 32577, with a fresh outbox event verified at 11:31:30 PDT. Memory at the restart was severe: 7,935 MB total, 276 MB available — worse than the morning's critical readings of 407–544 MB. The resource-governor warn/critical events before the death were real pressure signals, not noise.

### 8.2.3 Both hooks disabled at 14:54

The watchdog's log shows 5 wakes on Oct 11 14:46–14:54 PDT (heartbeat age climbing, pid dead), then the definition was updated — disabled — at Oct 11 14:54. The alerts hook's definition carries the same timestamp to the second: updated 2026-10-11T21:54:15Z, which is 14:54:15 PDT, and its last log entries are from 21:53–21:54 UTC that day. Both hooks were disabled in the same minute. The watchdog was re-enabled on Oct 26 (dry run verified silent and healthy at heartbeat age 25s; 120s poll; definition updated 2026-10-26T18:33:28Z). The alerts hook was not re-enabled; see → 10.5.8.

### 8.2.4 The pid 9519 correction

AGENTS.md records the Oct 26 restart as "pid 9519, heartbeat 60s interval". The incident file says pid 9519 was the stale pidfile from the morning restart, and the 11:29 PDT restart produced pid 32577. This manual follows the incident file. The heartbeat interval in the same AGENTS.md line (60s) also disagrees with the current config (30s); see → 4.3.

## 8.3 Nov 11–18: silent deaths under memory pressure

From Nov 11 to Nov 18 the daemon died silently, repeatedly, with no panic, no fatal line, and no shutdown line in the log. Ledger seq 14767 (Nov 17) records 661 starts in the log with deaths clustered 5.5–10 minutes after start; seq 14772 (Nov 18) counts 7 watchdog restarts since Nov 17. The standing verdict, recorded in AGENTS.md and re-learned Nov 18 after a redundant root-cause investigation Zack killed: these deaths are hard kills under memory pressure (OOM/cgroup kill, or the governor terminating processes), not an eventd bug. The fix is load discipline — check `free -h` before spawning agents or heavy local work, hold new spawns under ~1.5 GB available, stagger cargo builds and big sorts — not another investigation. The watchdog restarts the daemon; nothing else needs doing on a recovered death.

## 8.4 Nov 20: the quota panic

On 2026-11-20 at 08:24:52 UTC a tokio worker panicked with `failed printing to stdout: Disk quota exceeded (os error 122)`. The quota does not only fail writes; it panics processes that cannot write stdout. The process limped until ~09:34 and then died silently. The watchdog recovered it as pid 3123 with 24 watches armed. `df` showed 57 GB free through the outage: the box is overlayfs, and the upperdir has its own small quota that `df` does not report. The same quota error hit the `cancan-data` watch action that morning (timeout at 09:39:55 UTC). Freeing rebuildable `target/` directories restored writes. Ledger seq 16633 (Nov 21) records the pattern repeating the next day: panics at 09:12, 10:25, 10:27, and ~11:30 UTC, and an 11:48 UTC instance that died silently with no log line after arming watches.

## 8.5 Nov 21: pkill self-match

On 2026-11-21 between 14:18 and 14:36 UTC, two watchdog workers proved that `pkill -f "eventd --daemon"` kills its own invoking shell, then fixed `restart.sh` to match the full binary path.

### 8.5.1 The failure

`pkill -f` and `pgrep -f` match against the full command line. A shell running `pkill -f "eventd --daemon"` has that literal string in its own command line, so the pattern matches the caller and kills it. Proven twice by watchdog workers on Nov 21. The `[e]ventd` bracket trick stops pkill from matching itself but does not stop it from matching a shell whose command line contains the pattern.

### 8.5.2 The fix

Match the full binary path, never a bare pattern: `pgrep/pkill -f "workspace/eventd/target/release/eventd --daemon"`. The fix landed at 14:36 UTC across 3 `pgrep` call sites and 1 `pkill` call site in `restart.sh`. A shell invoking `restart.sh` never contains the full path in its command line, so the guard stops matching its caller.

### 8.5.3 The fix has two blind spots

Both were observed live within an hour of the fix. First, false negative: a daemon launched with a relative path (`./target/release/eventd --daemon --config eventd.toml`) has no `workspace/` prefix in its command line, so the full-path pattern misses it entirely. Pid 142959, started 15:25:25 UTC, was invisible to the guard. Second, false positive: a monitoring shell whose command line contains the full path matches the pattern. Pid 142957, a bash probe shell running a 6×30s monitoring loop, matched — and `restart.sh status` reported it as the daemon. The guard is better than the bare pattern and still not airtight; see → 9.5 and → 9.6.

## 8.6 Nov 21: duplicate daemons

At 15:29:34 UTC on 2026-11-21 two eventd processes were alive:

```text
142959  ppid 1  started 15:25:25  ./target/release/eventd --daemon --config eventd.toml
146194  ppid 1  started 15:28:45  /home/hatch/workspace/eventd/target/release/eventd --daemon --config /home/hatch/workspace/eventd/eventd.toml
```

Pid 142959 was launched by a probe shell with a relative path, so the `restart.sh` guard could not see it (→ 8.5.3); pid 146194 was started 3 minutes later, consistent with a watchdog worker running `restart.sh restart` past the blind guard, though the launcher was not verified. Two daemons run the same 33 watches against the same outbox: double firings, double actions, interleaved appends. No duplicate firing was directly observed in the window (governor events stayed one per minute through 15:28:31 UTC), but the shape guarantees it over time. The fix is → 5.5, and the durable fix is a guard that matches by process name or pidfile, not by command-line substring.

## 8.7 Nov 21: heartbeat stale while the daemon lives

At 15:29:34 UTC on 2026-11-21 the heartbeat file read `2026-11-21T15:12:24Z` in both content and mtime — 17 minutes stale — while a live daemon emitted outbox events at 15:26:31, 15:27:31, and 15:28:31 UTC. The daemon started at 15:25:25 UTC should have written its heartbeat immediately and every 30 seconds after; none of those writes landed. The consistent explanation is the quota outage: heartbeat writes use truncate-and-write, which the quota blocks, while small outbox appends still succeed (the Nov 21 new-file-vs-append finding). The mechanism is unproven. The consequence is concrete: the watchdog reads heartbeat mtime, so it sees a dead daemon, wakes, and restarts a live one — which is how duplicate daemons happen (→ 8.6).

# 9 Troubleshooting

Each section is one symptom, the check that confirms it, and the fix. Work the list from the symptom, not from the top.

## 9.1 Daemon down

Symptom: `pgrep -x eventd` returns nothing and `restart.sh status` says `not running`. Fix: `./restart.sh start`, then verify with `pgrep -x eventd` and a fresh heartbeat. Then read the log tail for the crash reason (→ 5.6): a panic line points at the quota outage (→ 8.4); no line at all points at a hard kill under memory pressure (→ 8.3). When the daemon dies again within 5 minutes, stop: the crash-loop rule (→ 4.7) says log it and leave it stopped.

## 9.2 Watch silent

Symptom: a watch never fires. Work through → 5.3 in order: `--check` for missing paths, the log for the arm line, the action by hand, the exit code against `fire_on_exit`. The commonest cause is a missing path arming silently (→ 3.2.3). The second commonest is an interval action exiting 0 when the watch only fires on exit 2. A file watch that fired once and then went quiet may be inside its post-fire cooldown (→ 3.2.1); wait out the debounce before concluding anything.

## 9.3 Outbox stale

Symptom: the last outbox line is old. Check the heartbeat first: a stale heartbeat with a stale outbox means the daemon is down (→ 9.1). A stale outbox with a fresh heartbeat means the daemon is alive and nothing is firing — check whether the firing watches are the quiet kind (interval watches that emit only on exit 2 stay silent for hours by design). A stale outbox with a stale heartbeat but a live daemon is the split-brain of → 9.8.

## 9.4 Restart loop

Symptom: the daemon starts and dies repeatedly. Do not keep restarting. The crash-loop rule (→ 4.7) applies at two deaths within 5 minutes: log the failure to the ledger with `type=incident` and leave the daemon stopped. Then read the log: a repeated panic line is the quota outage (→ 8.4), repeated silent deaths minutes after start are memory pressure (→ 8.3). The watchdog hook's prompt already carries this rule; a worker that loops restarts past it is violating its own instructions.

## 9.5 Status says running but the pid is a shell

Symptom: `restart.sh status` reports a pid, but `ps -o args= -p <pid>` shows a bash command line. Cause: the `pgrep -f` fallback matched a monitoring shell whose command line contains the full binary path (→ 8.5.3). Fix: trust `pgrep -x eventd` (process name, no substring match) and `ps` on the returned pids. Never kill the reported pid until `ps` confirms it is the daemon: killing a monitoring shell mid-probe destroys someone else's diagnostic.

## 9.6 Two daemons

Symptom: `pgrep -x eventd` returns two or more pids. Cause: a second start that the guard could not see, usually a relative-path daemon invisible to the full-path pattern (→ 8.6). Fix: inspect each command line and kill the extra daemon by pid (→ 5.5). Prevention is a launch discipline: always start through `restart.sh` (absolute path), never by hand with a relative path.

## 9.7 Check fails

Symptom: `--check` returns `"ok":false`. Read the `problems` array: each entry names a watch and a missing path (or `every_secs is 0`, or an unknown kind). On 2026-11-21 the output listed 8 problems across 4 watches, and 3 watches had no existing paths at all: `gmail-incoming` (trigger file gone), `hypertimeline-audit` (`~/workspace/dogfood/audit` gone), `hypertimeline-scoreboard` (scoreboard file gone). Fix by restoring the path, repointing the watch, or deleting the watch block; then re-run `--check` until `ok` is true. Remember `--check` exits 0 with problems present (→ 2.3): scripts must read the `ok` field.

## 9.8 Heartbeat stale but events flowing

Symptom: the heartbeat is minutes old while the outbox gains fresh events. Cause: heartbeat writes are failing while outbox appends succeed (→ 8.7). Do not restart on this symptom alone: the daemon is alive, and a restart past the blind guard risks a duplicate (→ 8.6). Check disk quota pressure first (`df` lies about the overlay upperdir; a 100-byte write probe is the test). The watchdog will keep waking on this symptom until the writes recover; each wake should verify liveness with `pgrep -x eventd` before touching the daemon.

## 9.9 Action exit 124

Symptom: a `watch.error` with exit 124. Cause: the action ran under `timeout N cmd`, the command exceeded its bound, and `timeout` exited 124. Under `set -euo pipefail` that 124 can escape a `$(...)` substitution and kill the whole guard script before its intended exit-2 alert path — this happened to the `resource-governor` watch on 2026-10-11, when `du` on `~/workspace` exceeded its 20-second bound on btrfs. Fix inside the action script: `|| :` inside the substitution so a timeout degrades to partial output. Any bash guard wrapping `timeout` in a command substitution under `set -e` needs the same guard.

## 9.10 Event in the stdout mirror but not in the outbox

Symptom: an event appears in the daemon's stdout log (`state/eventd.log` for a supervised daemon, or the detached log for a hand launch) but `grep` finds no matching line in the outbox. Cause: the outbox append failed and the daemon only logged a warning (→ 10.5.6). Observed on 2026-11-21 at 15:28:38 UTC: a `cancan.data_changed` event (exit 1, ~4 KB truncated output, its action failing under the quota outage) reached the stdout mirror and never landed in the outbox. The mechanism is unproven; a large append failing where small appends succeed fits the quota behavior. There is no recovery for the lost event: the mirror is the only copy.

# 10 Receipts

All numbers in this section were read on 2026-11-21 between 15:27 and 15:31 UTC unless dated otherwise. Re-read them with §2 before acting on them.

## 10.1 Liveness snapshot

At 15:29:34 UTC on 2026-11-21: two eventd processes (pids 142959 and 146194; → 8.6). Pidfile missing (`restart.sh status`: `running (pid 142957, no pidfile)` — the pid was a shell; → 9.5). Heartbeat content and mtime `2026-11-21T15:12:24Z`, 17 minutes stale. Outbox 41,211 lines, last event 15:28:31 UTC (`resource-governor`, `watch.error`, exit 1). `--check` returned `ok:false` with 8 problems. Watchdog hook enabled (120s poll); alerts hook disabled. Binary 11,980,528 bytes in both locations.

## 10.2 Watch counts

33 active watches in `eventd.toml`: 26 file, 1 ledger, 6 interval. 2 watches commented out (`friends-reply`, `ember-guard`; → 3.7). 8 file watches carry an inert `fire_on_exit` key (→ 3.2.4). 3 watches have no existing paths (→ 9.7). The count grew over time: 5 watches at build (2026-10-08, ledger seq 1054), 7 at the Oct 8 integration check, 21 in Nov 17–18 restart receipts, 24 on Nov 20, 33 now.

## 10.3 Outbox composition

Line counts by kind at 41,211 total lines (15:29:34 UTC, 2026-11-21). The top 12 kinds sum to 41,079; the remaining 132 lines are kinds outside the top 12.

| kind | lines | note |
|---|---|---|
| watch.error | 18,509 | Mostly resource-governor warnings (exit 1) |
| workflow.action.established | 10,200 | No current watch emits this; retired config |
| workflow.action.claimed | 10,199 | No current watch emits this; retired config |
| resource.alert | 795 | Governor exit 2 |
| capreg.recovered | 619 | capreg guard restarts |
| cancan.data_changed | 449 | Board data-source changes |
| compute.snapshot | 102 | New snapshots captured |
| forks.upstream | 61 | Upstream HEAD moved |
| rust.rebuild | 56 | Source-change rebuilds |
| lane.alert | 38 | Lane monitor alerts |
| hypertimeline.audit-done | 35 | Audit completions |
| keeper.recovered | 16 | Keeper guard restarts |

`watch.error` is 45% of the outbox. That is the sound of the memory guard warning once a minute, not the sound of watches breaking: the kind is doing double duty as the unexpected-exit channel (→ 3.4.3) and the genuine-error channel.

## 10.4 Test suite

17 tests in `src/main.rs`, green at the 2026-10-08 integration (INTEGRATION-NOTES.md): config expansion and truncation cases, RFC3339 timestamp parsing, event id uniqueness and serialization, CLI flag parsing, config file/env/CLI layering (the test that caught both separator bugs in → 4.9), webhook key parsing, retryable-error classification, and two boundedness proofs (fatal errors stop after 1 call; persistent 5xx stops after 1 + max retries). Run with `cargo test`; when `/tmp` is full, set `TMPDIR=$PWD/target/test-tmp` first. The suite was not re-run for this manual (the quota outage discourages builds); the 17-test count was verified by reading the test module.

## 10.5 Known weaknesses

Recorded, not hidden. Each one is a defect or a gap with a known location. None of them blocks daily use; all of them have bitten someone or will.

### 10.5.1 Stop over stdio reloads instead of stopping

`reload` and `stop` send the same message on the same channel, and `run_daemon` treats any received message as a reload. The shutdown branch (receive returning `None`) is unreachable while the sender is held in scope. The `{"ok":true,"stopping":true}` reply is emitted before the reload. The Oct 8 live test verified the reply, not the shutdown. Use `restart.sh stop` (→ 4.4.2).

### 10.5.2 Stdio is unreachable on a detached daemon

`restart.sh` starts the daemon with stdin closed, and there is no other control channel — no socket, no FIFO. The protocol in → 1.3 is reachable only on a foreground daemon, which cannot run against the live config without duplicating all watches. `reload` over stdio is therefore dead in practice; restart is the reload path (→ 5.2).

### 10.5.3 Missing paths arm silently

A file watch with no existing paths arms with zero paths and never fires, with no error anywhere except `--check` (→ 3.2.3). Three watches were in this state on 2026-11-21. Nothing schedules a periodic `--check`; the estate finds out only when someone runs it by hand.

### 10.5.4 The pgrep guard has two blind spots

The full-path pattern misses relative-path daemons (false negative) and matches monitoring shells (false positive); both observed Nov 21 (→ 8.5.3). `start`, `status`, and the `restart` health guard all rely on it. A guard on process name (`pgrep -x eventd`) plus pidfile would close both holes; it is not built.

### 10.5.5 Heartbeat writes can fail while outbox appends succeed

Heartbeat writes use truncate-and-write; outbox writes append. Under the quota outage the first fails and the second succeeds, so the watchdog sees a dead daemon that is alive (→ 8.7). The heartbeat task ignores write errors silently (`let _ =`), so the daemon logs nothing about it.

### 10.5.6 Outbox append failure is warn-only

When the outbox append fails, `emit` logs a warning and carries on: the stdout mirror still prints and the webhook still fires. The event is lost from the durable record with only a log line to show for it. Observed Nov 21 at 15:28:38 UTC (→ 9.10). There is no retry, no fallback path, and no alert.

### 10.5.7 File-watch action failures emit the normal kind

A file watch whose action fails emits its ordinary `emit_kind` with the nonzero exit attached (→ 3.2.4). The alerts hook wakes on nonzero `rust.rebuild` only; a failing `cancan-data` or `checkpoint-refresh` action wakes nobody. Eight file watches carry a `fire_on_exit` key that suggests filtering the code never performs.

### 10.5.8 The alerts hook is disabled

`eventd-alerts` has been disabled since 2026-10-11 14:54:15 PDT, the same minute the watchdog was disabled (→ 8.2.3). Its offset is frozen at line 20756; the outbox stood at 41,211 lines on 2026-11-21, a gap of 20,455 untriaged lines including every `watch.error`, `lane.alert`, and `ledger.alert` since Oct 11. The watchdog was re-enabled on Oct 26; the alerts hook was not. Re-enabling it is a human decision: the offset means it would triage 20,455 lines at once unless reset, and the wake payload would carry the last 5 hits only.

### 10.5.9 The outbox has no rotation

The daemon never rotates, compacts, or truncates the outbox. It grows by every firing forever: 38,800 lines on Nov 17, 41,211 on Nov 21. At the Nov 17–21 rate (~600 lines a day, dominated by governor warnings) the file is a slow leak, not a crisis — but no rotation policy exists, and the alerts offset is a line number, so any future rotation must reset the offset with it.

### 10.5.10 control.pipe is an orphan

`state/control.pipe` is a 17-byte regular file dated Oct 9 05:03 UTC containing `{"cmd":"status"}`. It is not a pipe, no code references it, and its purpose is unknown: most likely a leftover probe from someone testing the stdio protocol. It is documented here so the next reader does not mistake it for a control channel.

# 11 Changelog

Dated entries, newest last. Each entry names the change and its source. Section numbers never move: new entries append.

## 11.1 2026-10-08: built

eventd v0.1.0 built live (~600 lines, Rust tokio): file watches, ledger tail, interval watches, newline-JSON stdio protocol, outbox, heartbeat. 5 watches at build (lane, corpus, geppetto, rust-src, and one more). Two crons migrated to events the same day. Ledger seq 1054.

## 11.2 2026-10-08: ADOPT integration

Crate integration per the crate atlas: thiserror + anyhow errors, tracing JSON to stderr, clap CLI, layered config, reqwest webhook with bounded retries, jiff RFC3339 timestamps, rand correlation ids and first-tick jitter, 17 tests. The stdio contract, `restart.sh`, and the watchdog contract were verified unchanged. INTEGRATION-NOTES.md.

## 11.3 2026-10-12: OOM crash-loop diagnosed

21 restarts in ~2 hours, deaths every ~4–7 minutes, diagnosed as the kernel OOM killer (eventd oom_score 670, highest on the box). Restart pid 31232 survived the 5-minute check. Ledger seq 14521. See → 8.1.

## 11.4 2026-10-26: outage, watchdog re-enabled

Found dead after a ~14-day gap plus a 6-hour gap; restarted 11:29 PDT as pid 32577. Root cause: the watchdog hook had been disabled since Oct 11 14:54 PDT. Watchdog re-enabled the same day (120s poll). The alerts hook was not re-enabled. INCIDENT-2026-10-26.md. See → 8.2.

## 11.5 2026-11-11–18: silent deaths recorded

Repeated silent deaths under memory pressure; 661 starts in the log with deaths clustered 5.5–10 minutes after start; 7 watchdog restarts since Nov 17; one crash-loop stop exercised per the rule. Standing verdict recorded: hard kills under memory pressure, not an eventd bug; no further investigation. Ledger seqs 14767–14777. See → 8.3.

## 11.6 2026-11-20: quota panic

Tokio worker panicked `failed printing to stdout: Disk quota exceeded (os error 122)` at 08:24:52 UTC; process limped until ~09:34, then died; watchdog recovered pid 3123 (24 watches). Overlay upperdir quota identified as the cause `df` hides. See → 8.4.

## 11.7 2026-11-21: pkill fix, duplicate daemons, manual v1.0.0

`restart.sh` fixed to full-path `pgrep`/`pkill` matching (14:36 UTC) after two self-match kills. Two daemons observed live at 15:29 UTC (relative-path blind spot). Heartbeat stale 17 minutes while the daemon emitted. `--check` returning `ok:false` with 8 problems. This manual written (v1.0.0, read-only, during the quota outage). See → 8.5, → 8.6, → 8.7.
