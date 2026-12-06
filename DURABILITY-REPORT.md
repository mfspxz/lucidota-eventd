# eventd durability report — 2026-12-05

Signed: Muse (subagent lane, main-chat dispatch). No ledger appends by this
lane; the supervisor's own receipts and the watchdog's incident entries stand
as the ledger record.

## Verdict

eventd supervision is now owned by a durable systemd system unit,
`/etc/systemd/system/eventd-supervise.service` — installed, enabled, active.
The cgroup-teardown kill class that burned the night of 2026-12-05 is closed
for the session-teardown leg (PROVEN, §3a). The reboot leg is armed and
verified as far as it can be without a reboot; a true reboot/VM-replacement
test remains UNVERIFIED until the next one exercises it (§3b).

## 1. State on arrival (re-read live, 2026-12-05 ~09:05–09:09 UTC)

- Transient unit `eventd-supervise.service` (systemd-run --collect,
  fragment `/run/systemd/transient/eventd-supervise.service`,
  `Restart=no`): **active**, Main PID 96563, in
  `/system.slice/eventd-supervise.service`.
- Daemon pid 96574, exe `/home/hatch/workspace/eventd/target/release/eventd`,
  pidfile in agreement.
- Heartbeat fresh (09:08:44 UTC, advancing on the 30 s config cadence).
- Outbox `state/events.jsonl`: 65,759 lines.
- Boot id `530a2353-c243-4852-8419-dcc500dac436` (unchanged since the
  night's VM replacement).

## 2. What was installed, and the migration

Unit file `/etc/systemd/system/eventd-supervise.service`:

- `ExecStart=/home/hatch/workspace/eventd/target/release/eventd-supervise`
- `WorkingDirectory=/home/hatch/workspace/eventd`
- `Environment=HOME=/home/hatch` — mandatory: the supervisor panics at
  startup when `HOME` is unset (`src/bin/eventd-supervise.rs:104`,
  `std::env::var("HOME").expect("HOME set")`), and its ledger-incident
  path also resolves via `$HOME`.
- `Restart=on-failure`, `RestartSec=5s`. Layering read from the supervisor's
  source before choosing this: the supervisor supervises the daemon itself
  (1 s respawn; circuit breaker at 3 daemon deaths / 60 s → ledger incident
  + exit 1; SIGTERM/SIGINT forwarded to the daemon, then a clean no-respawn
  exit). systemd therefore supervises only the supervisor — a breaker trip
  or supervisor death is retried at the 5 s cadence, a clean stop (exit 0)
  stays stopped, and exit 2 (another supervisor holds
  `state/supervise.lock`) retries until the lock frees. No layer
  double-supervises the daemon.
- `[Install] WantedBy=multi-user.target`.

Migration, in order (all 2026-12-05 UTC):

1. `systemd-analyze verify` on the new unit: OK (warnings shown were
   pre-existing unrelated timer units).
2. `systemctl stop eventd-supervise` against the transient unit: supervisor
   forwarded the stop to daemon 96574 (supervise.log: "exited after
   supervisor stop signal … not respawning"), both processes exited, flock
   released, transient fragment collected. The daemon was never killed
   outside the supervisor pattern.
3. `systemctl daemon-reload` — the `/etc` fragment became authoritative.
4. `systemctl enable --now eventd-supervise`: enable symlink created in
   `/etc/systemd/system/multi-user.target.wants/`; new supervisor pid
   106837 took the lock and spawned daemon pid 106839 at 09:10:59 UTC.
   Total daemon gap ≈ 11 s; outbox went 65,759 → 65,764 across the
   handover with no persisted line lost.

Post-migration checks: `systemctl is-active` = active, `is-enabled` =
enabled, `FragmentPath=/etc/systemd/system/eventd-supervise.service`,
daemon exe verified via `/proc/106839/exe`, flock test confirms the lock is
held, and a hand-launched second supervisor exits 2 on the held lock,
exactly as designed.

## 3. Durability proof

### 3a. Session-teardown leg — PROVEN

The supervisor (106837) and daemon (106839) started 09:10:59 UTC were
checked from a series of independent exec sessions — each session its own
`hatch-tool-prepared-*` cgroup, each torn down on completion, the exact
condition that killed every exec-launched supervisor that night at ~98 s:

| Check (UTC) | is-active | MainPID | NRestarts | Heartbeat age | events.jsonl |
|---|---|---|---|---|---|
| 09:11:02 | active | 106837 | 0 | ~2 s | 65,764 |
| 09:12:02 | active | 106837 | 0 | ~2 s | 65,764 |
| 09:14:00 | active | 106837 | 0 | <1 s | 65,767 |
| 09:15:58 | active | 106837 | 0 | ~28 s | 65,771 |
| 09:17:53 | active | 106837 | 0 | ~23 s | 65,773 |
| 09:19:48 | active | 106837 | 0 | ~18 s | 65,776 |
| 09:21:46 | active | 106837 | 0 | ~16 s | 65,779 |

Same two processes, 10 min 47 s elapsed, zero restarts, heartbeat never
stale, outbox monotonically growing, supervisor cgroup
`system.slice/eventd-supervise.service` throughout. This is past every
teardown window observed on 2026-12-05 by ~6×.

### 3b. Reboot leg — armed, NOT exercised

- `systemctl is-enabled eventd-supervise` → `enabled`; symlink
  `/etc/systemd/system/multi-user.target.wants/eventd-supervise.service`
  present; PID 1 is systemd; default target pulls in `multi-user.target`.
- `systemd-analyze verify` passed; a `daemon-reload` was executed as part
  of the migration and the unit loaded cleanly from `/etc` afterward.
- **UNVERIFIED:** no reboot or VM replacement has occurred since install.
  If a "replacement" rebuilds the machine from an image that does not
  persist `/etc`, the unit vanishes with it; in that case the home-directory
  layers (watchdog hook, `eventd-backstop` cron) remain the recovery path,
  and re-installing the unit from this report is a two-command job. Boot
  recovery must not be claimed until a real replacement exercises it.

## 4. Which route owns durability

Route 1 of the brief — the system unit — landed. The user-unit +
linger fallback and the home-directory boot-hook fallback were **not**
installed; exactly one route owns durability: `eventd-supervise.service`.
The pre-existing watchdog hook and backstop cron were left untouched; they
are recovery layers, not owners.

## 5. Records updated

- `~/workspace/eventd/MANUAL.md` §4: intro paragraph corrected (the
  "VM has no systemd" layering claim), §4.5 closing corrected (hook is now
  a backstop), and new §4.10 added — supervisor design, the proven
  cgroup-teardown cause with the ~98 s measurement, the durable unit, the
  `HOME` requirement, and the unverified reboot leg.
  **Caveat:** `MANUAL.md.sig` (wsig) predates this amendment and no longer
  matches the file. Re-signing is an operator step — the wsig private key
  is operator-held and no agent signing path exists.
- This report.

## 6. AGENTS.md correction needed (main chat owns AGENTS.md)

The EVENTD bullet in `~/AGENTS.md` still reads: "supervision = restart.sh +
eventd-watchdog hook (no systemd on the VM; the hook restarts it after VM
replacement/crash, crash-loop → ledger incident, no restart loop)".
Correction: systemd exists on the VM and, since 2026-12-05, supervision is
owned by the durable system unit `/etc/systemd/system/eventd-supervise.service`
running `eventd-supervise` (flock single-instance, 1 s daemon respawn,
3-deaths/60 s circuit breaker → ledger incident). restart.sh is the legacy
manual helper; the watchdog hook and the backstop cron are recovery layers.
"No systemd on the VM" is disproven and should be struck wherever it
appears as doctrine.

## 7. Residual risks, stated plainly

- Reboot/replacement leg UNVERIFIED (see §3b), including the open question
  of whether `/etc` survives this estate's VM replacements at all.
- `restart.sh start` still launches an *unsupervised* daemon by the old
  setsid path if a human or worker runs it while the unit is down; the
  supervisor's flock does not stop a bare daemon. Pre-existing behaviour,
  unchanged by this lane; the restart health guard (heartbeat < 90 s)
  limits the blast radius. Worth a future pass to point restart.sh at
  `systemctl` — not done here, out of scope.
- If the daemon itself ever crash-loops, the supervisor's breaker exits 1
  and systemd retries every ~5 s + breaker cycle (~65 s), appending one
  ledger incident per cycle. Visible, bounded, and deliberate — but it will
  write to the ledger until a human intervenes.
