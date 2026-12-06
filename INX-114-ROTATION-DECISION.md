# INX-114 — Rotation decision record (2026-11-24)

## Scrub
- Files scrubbed in place on 2026-11-24 (Q0292 execution):
  - `~/workspace/eventd/state/events.jsonl` — 2 occurrences of the
    plaintext `x-agent-key` header (in a logged heartbeat curl command
    inside event output) replaced with `[REDACTED-AGENT-KEY]`.
  - `~/workspace/eventd/state/eventd.log` — 2 occurrences, same
    replacement.
- Post-scrub verification: `grep -c "x-agent-key"` over both files
  returns 0 / 0 (grep exit 1, no matches). The key value was never
  printed, copied, or logged by the scrub process; the scrub pattern
  matched the header form only.
- No backup copy of the pre-scrub content was made: a backup would
  have preserved the plaintext key, defeating the scrub.

## Rotation decision: PENDING-ZACK
- The credential that appeared in plaintext in these logs is recorded
  as **rotation pending Zack's decision**, under the standing secret
  freeze: Muse does not rotate secrets unilaterally.
- No rotation was performed in this execution. No key value appears
  in this record.
- Re-run / follow-up owed: none for the scrub. Rotation happens only
  on Zack's explicit say-so, through the approved credential flow for
  the ctcc-router heartbeat ingest credential.
