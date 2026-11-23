#!/usr/bin/env bash
# eventd supervisor helper: start / stop / status the tokio event daemon.
set -u
BIN="$HOME/workspace/eventd/target/release/eventd"
CFG="$HOME/workspace/eventd/eventd.toml"
STATE="$HOME/workspace/eventd/state"
PIDF="$STATE/eventd.pid"
LOG="$STATE/eventd.log"

start() {
  if [ -f "$PIDF" ] && kill -0 "$(cat "$PIDF")" 2>/dev/null; then
    echo "eventd already running (pid $(cat "$PIDF"))"
    return 0
  fi
  # pidfile may be missing (EDQUOT killed its write) while a daemon lives:
  # pgrep fallback prevents spawning a duplicate.
  live=$(pgrep -f "workspace/eventd/target/release/eventd --daemon" | head -1)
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
    kill "$(cat "$PIDF")" 2>/dev/null && echo "stopped" || echo "not running"
    rm -f "$PIDF"
  else
    # no pidfile: fall back to pkill so a pidfile-less daemon can still be stopped
    if pkill -f "workspace/eventd/target/release/eventd --daemon" 2>/dev/null; then
      echo "stopped (via pkill, no pidfile)"
    else
      echo "no pidfile, no process"
    fi
  fi
}

case "${1:-status}" in
  start) start ;;
  stop) stop ;;
  restart)
    # check-before-restart: if pid alive AND heartbeat fresh (<90s), skip
    # prevents stale watchdog workers from killing healthy daemons
    # pid may come from the pidfile or from pgrep (pidfile lost to EDQUOT)
    guard_pid=""
    if [ -f "$PIDF" ] && kill -0 "$(cat "$PIDF")" 2>/dev/null; then
      guard_pid=$(cat "$PIDF")
    else
      guard_pid=$(pgrep -f "workspace/eventd/target/release/eventd --daemon" | head -1)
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
    if [ -f "$PIDF" ] && kill -0 "$(cat "$PIDF")" 2>/dev/null; then
      echo "running (pid $(cat "$PIDF"))"
      echo "heartbeat: $(cat "$STATE/heartbeat" 2>/dev/null || echo MISSING)"
      echo "outbox lines: $(wc -l < "$STATE/events.jsonl" 2>/dev/null || echo 0)"
    else
      live=$(pgrep -f "workspace/eventd/target/release/eventd --daemon" | head -1)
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
