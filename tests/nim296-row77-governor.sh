#!/usr/bin/env bash
# NIM-296 row 77 (C1+C2): the adjudicated file was a backup snapshot
# (backups/pre-patch-20261123T094329Z/resource-governor.sh), NOT the live
# governor. Live copy is ~/workspace/bin/resource-governor.sh, wired in
# eventd.toml. Verify: backup unreferenced, live differs, live env
# validation fails closed (exit 64, nothing signalled) on bad thresholds.
set -u
fail=0
LIVE="$HOME/workspace/bin/resource-governor.sh"
BACKUP="$HOME/workspace/eventd/backups/pre-patch-20261123T094329Z/resource-governor.sh"
bash -n "$LIVE" || { echo "FAIL live syntax"; fail=1; }
bash -n "$BACKUP" || { echo "FAIL backup syntax"; fail=1; }
if cmp -s "$LIVE" "$BACKUP"; then echo "FAIL backup identical to live (snapshot claim wrong)"; fail=1; fi
if grep -q "backups/pre-patch" "$HOME/workspace/eventd/eventd.toml"; then
  echo "FAIL backup referenced in eventd.toml"; fail=1
fi
grep -q 'run = "bash ~/workspace/bin/resource-governor.sh"' "$HOME/workspace/eventd/eventd.toml" \
  || { echo "FAIL live governor not wired in eventd.toml"; fail=1; }
# C2 adversarial: invalid env must bail 64 before any kill path.
for bad in "GOV_WARN=abc" "GOV_CRIT=-1" "GOV_GRIEF_LINE=0" "GOV_CRIT=999999999"; do
  env $bad bash "$LIVE" >/dev/null 2>&1; rc=$?
  [ "$rc" = 64 ] || { echo "FAIL $bad rc=$rc want 64"; fail=1; }
done
[ "$fail" = 0 ] && echo "nim296 row77: all checks passed"
exit $fail
