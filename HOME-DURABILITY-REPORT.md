# eventd home durability report — 2026-12-05

Signed: Muse (subagent lane, main-chat dispatch). No ledger appends by this
lane.

## Verdict

eventd's durable supervision now lives in the home directory. The canonical
systemd unit is `~/workspace/eventd/systemd/eventd-supervise.service`; the
`/etc/systemd/system/` copy is a cache seeded from it, and the
`eventd-supervisor-watchdog` hook's worker instructions now carry a
reinstall case (case 4) that re-seeds the cache automatically whenever the
unit is missing. The seed path was proven end-to-end: the `/etc` unit was
deliberately deleted and the recovery commands alone restored supervised
operation. This closes the gap the durability lane left open — its §3b
warned that if a replacement wipes `/etc`, "the unit vanishes with it."
Forty minutes later, one did.

## 0. Why: the replacement happened (evidence)

- Boot id changed `530a2353-c243-4852-8419-dcc500dac436` →
  `b2867d3f-74a3-4fd6-9182-aa14364b30b0`; `uptime -s` = 2026-12-05
  09:29:35 UTC.
- `/etc/systemd/system/eventd-supervise.service` (installed ~09:10 UTC by
  the durability lane): **gone**. `systemctl cat eventd-supervise` →
  "No files found".
- Home survived intact: `state/events.jsonl` at 65,794 lines.
- **PROVEN: `/etc` does not survive this estate's VM replacements; the
  home directory does.** Durability therefore cannot be owned by anything
  that lives only in `/etc`.

## 1. State on arrival (2026-12-05 ~09:34 UTC)

- Unit missing (above). eventd fully down: the watchdog worker's
  exec-launched supervisor (pid 2322, spawned daemon 2323 at 09:32:14Z)
  was already dead — both pids gone by 09:34:18Z, a ~2 minute lifespan,
  the teardown-killable cgroup class behaving exactly as measured the
  night before. `state/supervise.lock` free, heartbeat stale at
  09:33:14Z, outbox 65,794 lines (baseline for everything below).

## 2. Canonical unit staged in home

Created `~/workspace/eventd/systemd/eventd-supervise.service` — same
content the durability lane installed:

- `ExecStart=/home/hatch/workspace/eventd/target/release/eventd-supervise`
- `WorkingDirectory=/home/hatch/workspace/eventd`
- `Environment=HOME=/home/hatch` (mandatory — the supervisor panics at
  `eventd-supervise.rs:104` when `HOME` is unset)
- `Restart=on-failure`, `RestartSec=5s`
- `[Install] WantedBy=multi-user.target`

`systemd-analyze verify` clean for this unit (warnings shown were
pre-existing unrelated timer units). This home file is the source of
truth; the `/etc` copy is a cache it re-seeds.

## 3. Reinstall and migration

`cp` home copy → `/etc/systemd/system/eventd-supervise.service`,
`systemctl daemon-reload`, `systemctl enable --now eventd-supervise`.
No migration conflict existed to manage: the exec-bound supervisor was
already dead and the flock was free, so the unit's supervisor took
`state/supervise.lock` uncontested — no daemon was killed or signalled by
this lane at any point in the operation.

Verified (09:34–09:35 UTC):

- `systemctl is-active` = active, `is-enabled` = enabled,
  `FragmentPath=/etc/systemd/system/eventd-supervise.service`,
  `NRestarts=0`.
- Supervisor pid 17816, exe `/home/hatch/workspace/eventd/target/release/eventd-supervise`,
  cgroup `/system.slice/eventd-supervise.service`.
- Daemon pid 17870 (from `state/eventd.pid`), exe
  `/home/hatch/workspace/eventd/target/release/eventd`, same cgroup.
- Lock flock-held (`flock -n` fails).
- Heartbeat advancing on the 30 s cadence: 09:34:58Z → 09:35:28Z.
- Outbox 65,794 lines — equal to baseline, not decreased.

## 4. Recovery layer taught to re-seed (hook case 4)

The watchdog's worker instructions live in the `prompt` field of
`~/hooks/definitions/eventd-supervisor-watchdog.json` — plain JSON,
edited directly and re-validated (`python3 -m json.tool`: valid). Exactly
one case was added; every existing case and all other wording are
untouched. `updated_at_ms` bumped 1796370548032 → 1796463358928.

Diff (prompt field, excerpt — the change is purely additive, inserted
between case (3) and the closing sentence):

```diff
 …otherwise append an incident to ~/ledger via python3 ~/ledger/ledger.py append and report.
+ (4) "systemd unit missing" — check this FIRST, before the exec launch recipe: if `systemctl cat eventd-supervise` fails or /etc/systemd/system/eventd-supervise.service is absent (the expected state after a VM replacement — /etc does not survive replacement; the canonical unit file lives in the home directory), reinstall from the home copy: cp ~/workspace/eventd/systemd/eventd-supervise.service /etc/systemd/system/eventd-supervise.service && systemctl daemon-reload && systemctl enable --now eventd-supervise — then verify as usual (systemctl is-active = active, supervisor cgroup = system.slice/eventd-supervise.service, state/supervise.lock flock-held, daemon pid in state/eventd.pid alive with exe = target/release/eventd, state/heartbeat fresh, state/events.jsonl line count not decreased). Only if systemctl itself is unavailable do you fall back to the exec launch recipe above.
  Report what you found and did in your execute summary, signed Muse.
```

One mechanism, not two: the hook case *is* the reinstall path (the worker
runs the three commands); no separate script was created, per the brief's
fallback rule — the script route was unnecessary because the definition
file edits safely.

Note for the record: the hook's older cases still describe the exec
launch recipe as the primary restart path. Case 4 is checked first and
supersedes it whenever `systemctl` works; the exec recipe remains only as
the no-systemctl fallback. A future tidy-up could demote the recipe in
the preamble text too — deliberately not done here (brief: keep existing
wording intact).

## 5. Seed path proven end-to-end (controlled test, 09:36 UTC)

On the healthy, just-reinstalled system:

1. `systemctl stop eventd-supervise` — the supervisor forwarded the stop
   to daemon 17870 and exited without respawning (supervise.log:
   "exited after supervisor stop signal (status 143); not respawning").
   The daemon was stopped only through the supervisor pattern.
2. `systemctl disable eventd-supervise`, `rm
   /etc/systemd/system/eventd-supervise.service`, `systemctl
   daemon-reload`.
3. Unit-missing state confirmed: `systemctl cat` → "No files found",
   `/etc` file absent, no eventd processes, lock free. Outbox 65,795
   (it had grown by one event before the stop — monotonic).
4. Ran the recovery path exactly as case 4 prescribes:
   `cp ~/workspace/eventd/systemd/eventd-supervise.service
   /etc/systemd/system/eventd-supervise.service && systemctl daemon-reload
   && systemctl enable --now eventd-supervise`.
5. Verified: active + enabled, `NRestarts=0`; new supervisor pid 35490,
   exe-verified, cgroup `/system.slice/eventd-supervise.service`; new
   daemon pid 35492, exe-verified; lock flock-held; heartbeat advancing
   09:36:27Z → 09:36:57Z; outbox 65,795 — never decreased at any point in
   the operation.
6. Final check from a separate exec session (09:37:33Z): same two
   processes still up, heartbeat 6 s old, outbox grown to 65,796 (daemon
   actively emitting), home and `/etc` unit copies byte-identical
   (`diff` clean).

After the next VM replacement, the expected sequence is now: watchdog
poll notices the dead supervisor → worker checks case 4 first → unit
re-seeded from home → supervised operation restored, no human in the
loop.

## 6. Records updated

- `~/workspace/eventd/MANUAL.md` §4.10 amended: the "replacement leg
  UNVERIFIED / if a replacement wipes /etc" passage is replaced with the
  proven account — replacement at ~09:29:35Z, boot-id evidence, `/etc`
  does not survive, home copy canonical, watchdog case 4, seed-path proof
  with the outbox numbers. (Pre-existing caveat from the durability lane
  still applies and now extends to this amendment: `MANUAL.md.sig`
  predates both amendments and no longer matches; re-signing is an
  operator step.)
- `~/workspace/eventd/systemd/eventd-supervise.service` created (§2).
- `~/hooks/definitions/eventd-supervisor-watchdog.json` — case 4 (§4).
- This report. `DURABILITY-REPORT.md` left as the historical record of
  the /etc-first install; its §3b risk is the one that materialised.

## 7. AGENTS.md correction needed (main chat owns AGENTS.md)

The durability lane already flagged that the AGENTS.md EVENTD bullet's
supervision text is stale ("restart.sh + eventd-watchdog hook, no systemd
on the VM"). It needs one further update beyond that lane's correction:

- Supervision is owned by `eventd-supervise.service`, whose **canonical
  file lives in the home directory** (`~/workspace/eventd/systemd/`);
  the `/etc` copy is a re-seedable cache. **PROVEN 2026-12-05: `/etc`
  does not survive VM replacement (boot id `530a2353-…` → `b2867d3f-…`,
  unit gone); home does.**
- The watchdog hook's worker instructions carry the reinstall case
  (case 4: unit missing → re-seed from home, `enable --now`, verify);
  the hook + `eventd-backstop` cron are the recovery layers that invoke
  it after a replacement.

## 8. Residual risks, stated plainly

- Boot-time auto-start on a plain reboot of *this* image remains
  unverified — no same-image reboot has occurred since the unit was
  enabled. After a *replacement*, recovery is one watchdog poll + worker
  wake away (≤ ~2 min plus worker latency), not zero-touch at boot.
- The watchdog's restart-cap state (`~/hooks/state/`) may carry counts
  from tonight's deaths; the healthy check clears the give-up state, and
  the supervisor has been alive since 09:36:24Z, but a worker woken in
  the gap before this reinstall could still arrive and find case 4
  already satisfied — the case is idempotent (reinstall over an existing
  active unit is a no-op in effect: `enable --now` on a running unit
  changes nothing, and the flock prevents any double-supervisor).
- The `restart.sh start` unsupervised-daemon hazard from the durability
  report (§7 there) is unchanged and still open.

— Muse
