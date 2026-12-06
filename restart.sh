#!/usr/bin/env bash
# eventd supervisor helper: start / stop / status the tokio event daemon.
set -u
BIN="$HOME/workspace/eventd/target/release/eventd"
CFG="$HOME/workspace/eventd/eventd.toml"
STATE="$HOME/workspace/eventd/state"
PIDF="$STATE/eventd.pid"
LOG="$STATE/eventd.log"

# --- exe-verified daemon lookup ---------------------------------------------
# pgrep -f matches ANY process whose command line contains the pattern,
# including a shell that merely quotes it: on 2026-12-02 a watchdog shell
# whose cmdline quoted this script's own pattern (pid 3619) was matched and
# its pid written into the pidfile (Test G lane; same self-match class as
# the 2026-11-21 pkill lesson, AGENTS.md). The full-path pattern narrows the
# candidate set; the exe link DECIDES it: a pid counts as the daemon only
# if /proc/<pid>/exe IS the daemon binary. The exe test is also invocation-
# independent — the cmdline pattern misses a daemon started via a relative
# path (pid 7201, "./target/release/eventd --daemon").
pid_is_daemon() {
  local exe
  exe=$(readlink "/proc/$1/exe" 2>/dev/null) || return 1
  exe=${exe% (deleted)}
  [ "$exe" = "$BIN" ]
}

find_daemon() {
  # candidates: the cmdline pattern OR the process name (the name catches
  # relative-path invocations the pattern misses). Exe-verified; a
  # candidate carrying the production --config wins over one without it
  # (discriminates scratch instances running the same binary).
  local pid first=""
  for pid in $(pgrep -f "workspace/eventd/target/release/eventd --daemon" 2>/dev/null; pgrep -x eventd 2>/dev/null); do
    pid_is_daemon "$pid" || continue
    if tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null | grep -q -- "--config $CFG"; then
      echo "$pid"
      return 0
    fi
    [ -z "$first" ] && first=$pid
  done
  [ -n "$first" ] || return 1
  echo "$first"
}

# the pidfile's pid, trusted only if alive AND exe-verified as the daemon;
# a live non-daemon pid in the pidfile (pollution) is NOT trusted.
pidfile_daemon() {
  local pid
  [ -f "$PIDF" ] || return 1
  pid=$(cat "$PIDF" 2>/dev/null)
  [ -n "$pid" ] || return 1
  kill -0 "$pid" 2>/dev/null || return 1
  pid_is_daemon "$pid" || return 1
  echo "$pid"
}

start() {
  if pid=$(pidfile_daemon); then
    echo "eventd already running (pid $pid)"
    return 0
  fi
  # pidfile may be missing (EDQUOT killed its write) while a daemon lives:
  # exe-verified fallback prevents spawning a duplicate.
  live=$(find_daemon || true)
  if [ -n "$live" ]; then
    echo "eventd already running (pid $live, no pidfile)"
    echo "$live" > "$PIDF" 2>/dev/null || true
    return 0
  fi
  mkdir -p "$STATE"
  # binary lives in target/ (freeing rounds treat it as disposable): restore from durable copy if missing
  if [ ! -x "$BIN" ] && [ -x "$HOME/workspace/eventd/bin/eventd" ]; then
    mkdir -p "$(dirname "$BIN")"
    cp "$HOME/workspace/eventd/bin/eventd" "$BIN"
  fi
  # detached: survives the spawning shell; stdin closed (stdio mgmt via restart)
  setsid nohup "$BIN" --daemon --config "$CFG" < /dev/null >> "$LOG" 2>&1 &
  echo $! > "$PIDF"
  sleep 2
  if kill -0 "$(cat "$PIDF")" 2>/dev/null; then
    echo "eventd started (pid $(cat "$PIDF"))"
  else
    echo "eventd failed to start; see $LOG"
    return 1
  fi
}

stop() {
  if [ -f "$PIDF" ]; then
    pid=$(cat "$PIDF" 2>/dev/null)
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && pid_is_daemon "$pid"; then
      kill "$pid" 2>/dev/null && echo "stopped" || echo "not running"
      rm -f "$PIDF"
      return 0
    fi
    # stale pidfile (dead pid) or polluted pidfile (live NON-daemon pid,
    # e.g. a shell that quoted the pgrep pattern): never kill a process
    # that is not exe-verified as the daemon. Drop the pidfile and fall
    # through to the exe-verified lookup.
    rm -f "$PIDF"
  fi
  # no trustworthy pidfile: exe-verified lookup so a pidfile-less daemon
  # can still be stopped (raw pkill -f removed: it matches any shell
  # quoting the pattern and can kill non-daemons).
  live=$(find_daemon || true)
  if [ -n "$live" ]; then
    kill "$live" 2>/dev/null && echo "stopped (via exe-verified lookup, no pidfile)" || echo "not running"
  else
    echo "no pidfile, no process"
  fi
}

case "${1:-status}" in
  start) start ;;
  stop) stop ;;
  restart)
    # check-before-restart: if pid alive AND heartbeat fresh (<90s), skip
    # prevents stale watchdog workers from killing healthy daemons
    # pid may come from the pidfile or from the exe-verified lookup (pidfile lost to EDQUOT)
    guard_pid=""
    if ! guard_pid=$(pidfile_daemon); then
      guard_pid=$(find_daemon || true)
    fi
    if [ -n "$guard_pid" ]; then
      hb_age="unknown"
      if [ -f "$STATE/heartbeat" ]; then
        hb_mtime=$(stat -c %Y "$STATE/heartbeat" 2>/dev/null || echo 0)
        now=$(date +%s)
        hb_age=$((now - hb_mtime))
      fi
      if [ "$hb_age" != "unknown" ] && [ "$hb_age" -lt 90 ]; then
        echo "eventd already healthy (pid $guard_pid, heartbeat ${hb_age}s old) - skipping restart"
        exit 0
      fi
    fi
    stop; sleep 1; start ;;
  status)
    if pid=$(pidfile_daemon); then
      echo "running (pid $pid)"
      echo "heartbeat: $(cat "$STATE/heartbeat" 2>/dev/null || echo MISSING)"
      echo "outbox lines: $(wc -l < "$STATE/events.jsonl" 2>/dev/null || echo 0)"
    else
      live=$(find_daemon || true)
      if [ -n "$live" ]; then
        echo "running (pid $live, no pidfile)"
        echo "heartbeat: $(cat "$STATE/heartbeat" 2>/dev/null || echo MISSING)"
        echo "outbox lines: $(wc -l < "$STATE/events.jsonl" 2>/dev/null || echo 0)"
      else
        echo "not running"
      fi
    fi
    ;;
esac
