#!/usr/bin/env bash
# Run the speed proxy under gunicorn and reload new code with no downtime.
#
#   ./deploy.sh start      check the code, then run gunicorn in this terminal (Ctrl+C stops it)
#   ./deploy.sh            check the code, then reload it into the running proxy (same as deploy)
#   ./deploy.sh rollback   put back the code from the deploy before the last one, and reload it
#   ./deploy.sh status     show the gunicorn processes and health
#   ./deploy.sh stop       stop after in-flight requests finish
set -euo pipefail
cd "$(dirname "$0")"

PY=.venv/bin/python
GUNICORN=.venv/bin/gunicorn
PIDFILE=.proxy.pid
STATE=.deploy                 # current/ = code now running, previous/ = the deploy before it
FILES=(proxy.py metrics.py dashboard.html)
CHECK_PORT=${CHECK_PORT:-8799}
# macOS: a forked worker crashes in the Objective-C runtime without this.
export OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES

# Settings as the proxy sees them: the environment wins over .env.
read -r HOST PORT GRACE LOGFILE < <("$PY" - <<'PYEOF'
import os
from dotenv import load_dotenv
load_dotenv(".env")
print(os.environ.get("HOST", "127.0.0.1"), os.environ.get("PORT", "8787"),
      int(float(os.environ.get("UPSTREAM_TIMEOUT_S", "600"))),
      os.environ.get("LOG_FILE", "") or "-")
PYEOF
)

say() { printf '%s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }
nap() { "$PY" -c "import time; time.sleep($1)"; }

master_pid() {
  [[ -f $PIDFILE ]] || return 1
  local pid
  pid=$(cat "$PIDFILE")
  kill -0 "$pid" 2>/dev/null && echo "$pid"
}

workers() { pgrep -P "$1" | sort || true; }

healthy() { curl -sf --max-time 2 "http://$1/health" >/dev/null; }

# Stop the check copy and remove its temp dir. Runs on normal finish, failure, Ctrl+C, kill and a closed terminal,
# so a check that is cut short never leaves a proxy holding CHECK_PORT.
CHECK_PID= CHECK_TMP=
check_cleanup() {
  if [[ -n $CHECK_PID ]]; then
    kill -INT "$CHECK_PID" 2>/dev/null || true
    wait "$CHECK_PID" 2>/dev/null || true
    CHECK_PID=
  fi
  if [[ -n $CHECK_TMP ]]; then rm -rf "$CHECK_TMP"; CHECK_TMP=; fi
}

# Compile, then boot the new code on CHECK_PORT with a dead upstream and a copy of the log.
check() {
  say "checking code..."
  "$PY" -m py_compile "${FILES[@]:0:2}" || die "compile failed"
  if lsof -nP -iTCP:"$CHECK_PORT" -sTCP:LISTEN >/dev/null 2>&1; then
    die "check port $CHECK_PORT is in use; set CHECK_PORT to a free port"
  fi
  local tmp pid ok=0
  trap check_cleanup EXIT
  trap 'check_cleanup; exit 130' INT
  trap 'check_cleanup; exit 143' TERM
  trap 'check_cleanup; exit 129' HUP
  tmp=$(mktemp -d)
  CHECK_TMP=$tmp
  if [[ $LOGFILE != - && -f $LOGFILE ]]; then cp "$LOGFILE" "$tmp/log.jsonl"; fi
  HOST=127.0.0.1 PORT=$CHECK_PORT UPSTREAM_BASE_URL=http://127.0.0.1:9 LOG_FILE="$tmp/log.jsonl" \
    "$PY" proxy.py >"$tmp/out.log" 2>&1 &
  pid=$!
  CHECK_PID=$pid
  for _ in $(seq 1 40); do
    healthy "127.0.0.1:$CHECK_PORT" && { ok=1; break; }
    kill -0 "$pid" 2>/dev/null || break
    nap 0.25
  done
  if ((ok)); then
    curl -sf "http://127.0.0.1:$CHECK_PORT/stats" | "$PY" -c 'import json,sys; json.load(sys.stdin)["recent"]' || ok=0
    curl -sf "http://127.0.0.1:$CHECK_PORT/" | grep -q EventSource || ok=0
  fi
  # Stop the copy but keep the temp dir until its output has been shown.
  CHECK_TMP=
  check_cleanup
  if ((!ok)); then
    cat "$tmp/out.log" >&2
    rm -rf "$tmp"
    die "new code did not boot or serve /health, /stats and / (output above); nothing was reloaded"
  fi
  rm -rf "$tmp"
  trap - EXIT INT TERM HUP
  say "check passed"
}

# previous/ <- current/, current/ <- the files on disk now.
snapshot() {
  mkdir -p "$STATE"
  rm -rf "$STATE/previous"
  [[ -d $STATE/current ]] && mv "$STATE/current" "$STATE/previous"
  mkdir "$STATE/current"
  cp "${FILES[@]}" "$STATE/current/"
}

# Send HUP and wait for a new worker that answers /health.
reload() {
  local master before after
  master=$(master_pid) || die "proxy is not running under gunicorn; start it with ./deploy.sh start"
  before=$(workers "$master")
  say "reloading (old worker finishes its in-flight requests, up to ${GRACE}s)..."
  kill -HUP "$master"
  for _ in $(seq 1 60); do
    kill -0 "$master" 2>/dev/null || die "gunicorn exited during reload; fix the code, then ./deploy.sh rollback or ./deploy.sh start"
    after=$(comm -13 <(echo "$before") <(workers "$master"))
    if [[ -n $after ]] && healthy "$HOST:$PORT"; then
      say "reloaded: new worker $(echo "$after" | tr '\n' ' ')"
      return 0
    fi
    nap 0.25
  done
  die "no new worker after 15s; check the gunicorn terminal, then ./deploy.sh rollback"
}

cmd=${1:-deploy}
case $cmd in
  start)
    if pid=$(master_pid); then die "already running (gunicorn pid $pid); use ./deploy.sh to reload"; fi
    if lsof -nP -iTCP:"$PORT" -sTCP:LISTEN >/dev/null 2>&1; then
      die "port $PORT is already in use (an old 'python proxy.py'?): stop it first"
    fi
    check
    snapshot
    say "starting gunicorn on $HOST:$PORT (Ctrl+C stops it)"
    exec "$GUNICORN" proxy:app -k uvicorn_worker.UvicornWorker -w 1 -b "$HOST:$PORT" \
      --graceful-timeout "$GRACE" --pid "$PIDFILE"
    ;;
  deploy)
    master_pid >/dev/null || die "proxy is not running under gunicorn; start it with ./deploy.sh start"
    check
    reload
    snapshot
    ;;
  rollback)
    [[ -d $STATE/previous ]] || die "no previous deploy to roll back to"
    keep="$STATE/rolled-back-$(date +%Y%m%d-%H%M%S)"
    mkdir -p "$keep"
    cp "${FILES[@]}" "$keep/"
    say "your current files are saved in $keep"
    cp "$STATE/previous/"* .
    check
    reload
    rm -rf "$STATE/current"
    cp -R "$STATE/previous" "$STATE/current"
    ;;
  status)
    if pid=$(master_pid); then
      say "gunicorn pid $pid, workers: $(workers "$pid" | tr '\n' ' ')"
      if healthy "$HOST:$PORT"; then say "health: ok on $HOST:$PORT"; else say "health: NOT responding on $HOST:$PORT"; fi
    else
      say "not running under gunicorn"
    fi
    ;;
  stop)
    pid=$(master_pid) || die "not running under gunicorn"
    kill -TERM "$pid"
    say "stopping; waiting for in-flight requests (up to ${GRACE}s)..."
    while kill -0 "$pid" 2>/dev/null; do nap 0.5; done
    say "stopped"
    ;;
  *)
    die "usage: ./deploy.sh [start|deploy|rollback|status|stop]"
    ;;
esac
