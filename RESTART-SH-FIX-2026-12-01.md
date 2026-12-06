# restart.sh pgrep self-match fix — 2026-12-01

Lane: eventd restart.sh self-match fix (GO wave follow-up). Finding source:
`~/workspace/abolish-bureaucracy/TEST-G-GOVERNOR-2026-12-01.md` — the Test G
lane found `restart.sh`'s pgrep guard matched a shell quoting the pattern
(pid 3619) and wrote that pid into the pidfile. Class: AGENTS.md 2026-11-21
pkill/pgrep self-match lesson. Scope of this fix: `restart.sh` only. The
production daemon (pid 7201) was never restarted or signalled.

## Before state (2026-12-02T06:09:12Z)

- pidfile: `7201` — correct (exe-verified, see below); left untouched all run.
- `/proc/7201/exe` → `/home/hatch/workspace/eventd/target/release/eventd`.
- `/proc/7201/cmdline` → `./target/release/eventd --daemon --config
  /home/hatch/workspace/eventd/eventd.toml` — invoked via a RELATIVE path
  (the Test G lane started it directly).
- heartbeat fresh: `2026-12-02T06:09:08.887092978Z`.
- restart.sh sha256 before: `def462f07c6a25160c717e0f196fbdc622db0761996cc80331ceecb5cbe4334b`

## Defect, reproduced live pre-fix

All four lookup sites used `pgrep -f "workspace/eventd/target/release/eventd --daemon"`
(start fallback, stop's pkill fallback, restart guard, status fallback), and
pidfile pids were trusted on `kill -0` alone. Probe (script-file, clean
cmdline geometry):

- pid 3619 is STILL ALIVE: `/bin/bash -c "umask 0007; pgrep -f
  'workspace/eventd/target/release/eventd --daemon' || bash
  ~/workspace/eventd/restart.sh start; …"` — exe `/usr/bin/bash`. It is the
  original incident shell: a watchdog-style shell quoting the pattern.
- A synthetic impostor (`bash -c "echo <pattern>; sleep 25; true"`, exe
  `/usr/bin/bash`) matched the pattern identically.
- `pgrep -f <pattern>` matched {3619, impostor} and did NOT match the real
  daemon 7201 — the pattern simultaneously over-matches quoting shells and
  under-matches the relatively-invoked daemon. With the pidfile lost, the
  old script would have reported/written pid 3619 again.

## The fix (restart.sh only)

Three helpers added; every lookup now goes through them:

- `pid_is_daemon <pid>` — true iff `readlink /proc/<pid>/exe` (with any
  ` (deleted)` suffix stripped) equals `$BIN`
  (`$HOME/workspace/eventd/target/release/eventd`).
- `find_daemon` — candidates from the full-path cmdline pattern OR
  `pgrep -x eventd` (process name catches relative-path invocations);
  exe-verified; a candidate whose cmdline carries `--config $CFG` wins
  (discriminates scratch instances running the same binary).
- `pidfile_daemon` — the pidfile's pid, trusted only if alive AND
  exe-verified; a live non-daemon pid in the pidfile is not trusted.

Site changes:

| site | before | after |
|---|---|---|
| start, pidfile check | `kill -0 $(cat $PIDF)` | `pidfile_daemon` (alive + exe-verified) |
| start, no-pidfile fallback | `pgrep -f "workspace/eventd/target/release/eventd --daemon" \| head -1`, result written to pidfile | `find_daemon`; only the exe-verified pid is written to the pidfile |
| stop, pidfile branch | `kill $(cat $PIDF)` unconditionally | kills only an exe-verified daemon pid; stale/polluted pidfile is dropped and control falls through to the lookup (a non-daemon is never killed) |
| stop, no-pidfile fallback | `pkill -f "workspace/eventd/target/release/eventd --daemon"` | `find_daemon` + `kill` of the verified pid only (raw pkill removed) |
| restart guard | pidfile `kill -0` else raw pgrep | `pidfile_daemon`, else `find_daemon` |
| status | pidfile `kill -0` else raw pgrep | `pidfile_daemon`, else `find_daemon` |

restart.sh sha256 after: `bd638fc9a5051385ff22cde64b32fadcf100046fc74f77225000db36f1985fe5`
(`bash -n` clean.)

Behaviour notes: stop's dead-pidfile edge now ends at the lookup and can
print "no pidfile, no process" where the old script printed "not running"
(message only; no action difference). Status/start print ", no pidfile"
whenever the fallback path supplied the pid, including when an untrusted
polluted pidfile was bypassed (wording only).

## Verification (production untouched; stop/restart never executed)

Test copy of the fixed script with `STATE` redirected to a scratch dir
(`/tmp/eventd-test-state`, removed after), impostor shell alive
(pid 35979, exe `/usr/bin/bash`, pattern in cmdline), quoting shell 3619
also alive:

- T1 status, no scratch pidfile → `running (pid 7201, no pidfile)` —
  exe-verified lookup found the real daemon, ignored both shells.
- T2 start, no scratch pidfile → `eventd already running (pid 7201, no
  pidfile)`; scratch pidfile written = `7201`.
- T3 scratch pidfile polluted with the impostor pid → status and start
  both reject it, report 7201; start rewrites the pidfile to `7201`.
- T4 scratch pidfile polluted with 3619 → status reports 7201.

Production, after the fix:

- `bash ~/workspace/eventd/restart.sh status` → `running (pid 7201)`,
  heartbeat shown, outbox 60638 lines.
- Pidfile content `7201` before, during, and after — never modified by
  this lane (it was already correct).
- Heartbeat advanced across the run: `2026-12-02T06:11:08.995366309Z`
  (before) → `2026-12-02T06:11:39.012297195Z` (after) — daemon alive and
  heartbeating throughout; it was never restarted or signalled.

## Residue

- stop/restart kill paths were verified by code path sharing
  (`pidfile_daemon`/`find_daemon`, exercised via status/start) but not
  executed against production, by design — executing them would down the
  healthy daemon.
- pid 3619 (the quoting watchdog shell) is still alive and still matches
  the raw pattern; it is now harmless to restart.sh, and killing it was
  out of scope.
