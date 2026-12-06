#!/usr/bin/env bash
# check-disk-free — INX-110 disk floor probe for eventd.
# Exit 0 = free space at/above floor (silent). Exit 2 = below floor
# (eventd interval watch fires disk.low on exit 2). Floor default is
# the 20G disk/OOM watch floor; DISK_FREE_FLOOR_KB overrides it
# (used by the planted-condition test config only).
set -u
FLOOR_KB="${DISK_FREE_FLOOR_KB:-20971520}"
TARGET="${DISK_CHECK_PATH:-/home/hatch}"
AVAIL_KB="$(df -Pk "$TARGET" 2>/dev/null | awk 'NR==2 {print $4}')"
if [ -z "${AVAIL_KB:-}" ] || ! [ "$AVAIL_KB" -ge 0 ] 2>/dev/null; then
  echo "disk.free probe_error target=$TARGET"
  exit 3
fi
AVAIL_GB=$((AVAIL_KB / 1024 / 1024))
FLOOR_GB=$((FLOOR_KB / 1024 / 1024))
if [ "$AVAIL_KB" -lt "$FLOOR_KB" ]; then
  echo "disk.free LOW target=$TARGET avail_gb=${AVAIL_GB} floor_gb=${FLOOR_GB} avail_kb=${AVAIL_KB} floor_kb=${FLOOR_KB}"
  exit 2
fi
echo "disk.free ok target=$TARGET avail_gb=${AVAIL_GB} floor_gb=${FLOOR_GB}"
exit 0
