#!/usr/bin/env bash
# Runs the Event Hubs receiver plus a sender that publishes a sample JSON event every few seconds.
#
# Usage: ./run.sh [-s amqp|https] [-r amqp|https] [-i SECONDS] [-k KEY] [-q]
#   -s  sender protocol    (default: EVENTHUB_PROTOCOL from .env)
#   -r  receiver protocol  (default: same as -s)
#   -i  send interval in seconds (default: 5)
#   -k  partition key; one key keeps messages in order (default: sensor-01, "" = round-robin)
#   -q  hide [DEBUG] lines
# Press Ctrl+C to stop both. Set NO_COLOR=1 to disable colors.
set -euo pipefail
cd "$(dirname "$0")"

SEND_PROTOCOL=""
RECEIVE_PROTOCOL=""
INTERVAL=5
PARTITION_KEY="sensor-01"
QUIET=0
RECEIVER_PID=""
SENDER_PID=""

if [[ -z "${NO_COLOR:-}" ]]; then
  C_RUN=$'\033[1;34m' C_ERR=$'\033[1;31m' C_RESET=$'\033[0m'
  export FORCE_COLOR=1 # child output goes through a pipe on Git Bash/mintty, so force ANSI colors
else
  C_RUN="" C_ERR="" C_RESET=""
fi
export PYTHONUNBUFFERED=1

log() { printf '%s[RUN] %s%s\n' "$C_RUN" "$*" "$C_RESET"; }
die() { printf '%s[RUN] %s%s\n' "$C_ERR" "$*" "$C_RESET" >&2; exit 1; }
usage() { sed -n '4,10p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-0}"; }

check_protocol() {
  case "$1" in amqp | https | "") ;; *) die "invalid protocol '$1' (use amqp or https)" ;; esac
}

while getopts "s:r:i:k:qh" opt; do
  case "$opt" in
    s) SEND_PROTOCOL="$OPTARG" ;;
    r) RECEIVE_PROTOCOL="$OPTARG" ;;
    i) INTERVAL="$OPTARG" ;;
    k) PARTITION_KEY="$OPTARG" ;;
    q) QUIET=1 ;;
    h) usage 0 ;;
    *) usage 1 ;;
  esac
done
check_protocol "$SEND_PROTOCOL"
check_protocol "$RECEIVE_PROTOCOL"
RECEIVE_PROTOCOL="${RECEIVE_PROTOCOL:-$SEND_PROTOCOL}"
[[ "$INTERVAL" =~ ^[0-9]+([.][0-9]+)?$ ]] || die "interval must be a positive number, got '$INTERVAL'"
[[ -f .env ]] || die ".env not found in $(pwd)"

find_venv_python() {
  if [[ -x .venv/Scripts/python.exe ]]; then echo .venv/Scripts/python.exe
  elif [[ -x .venv/bin/python ]]; then echo .venv/bin/python
  fi
}

PY="$(find_venv_python)"
if [[ -z "$PY" ]]; then
  BASE_PY=""
  for candidate in python3 python py; do
    if command -v "$candidate" >/dev/null && "$candidate" -c 'import sys' >/dev/null 2>&1; then
      BASE_PY="$candidate"
      break
    fi
  done
  [[ -n "$BASE_PY" ]] || die "Python 3 not found"
  log "Creating .venv and installing requirements..."
  "$BASE_PY" -m venv .venv
  PY="$(find_venv_python)"
  "$PY" -m pip install -q -r requirements.txt
fi

cleanup() {
  trap - EXIT INT TERM
  log "Stopping sender and receiver..."
  for pid in $SENDER_PID $RECEIVER_PID; do kill "$pid" 2>/dev/null || true; done
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    { [[ -n "$SENDER_PID" ]] && kill -0 "$SENDER_PID" 2>/dev/null; } ||
      { [[ -n "$RECEIVER_PID" ]] && kill -0 "$RECEIVER_PID" 2>/dev/null; } || break
    sleep 1
  done
  for pid in $SENDER_PID $RECEIVER_PID; do kill -9 "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  log "Done."
}
trap cleanup EXIT
trap 'exit 130' INT TERM

receiver_args=()
sender_args=(--interval "$INTERVAL")
[[ -n "$RECEIVE_PROTOCOL" ]] && receiver_args+=(--protocol "$RECEIVE_PROTOCOL")
[[ -n "$SEND_PROTOCOL" ]] && sender_args+=(--protocol "$SEND_PROTOCOL")
[[ -n "$PARTITION_KEY" ]] && sender_args+=(--partition-key "$PARTITION_KEY")
[[ "$QUIET" == 1 ]] && receiver_args+=(--no-debug) && sender_args+=(--no-debug)

log "Starting receiver (protocol: ${RECEIVE_PROTOCOL:-from .env})"
"$PY" -u receiver.py ${receiver_args[@]+"${receiver_args[@]}"} &
RECEIVER_PID=$!

# The receiver reads from its launch time, so nothing is lost; the pause just keeps its banner first.
sleep 2
log "Starting sender (protocol: ${SEND_PROTOCOL:-from .env}, every ${INTERVAL}s, partition key: ${PARTITION_KEY:-none})"
"$PY" -u sender.py "${sender_args[@]}" &
SENDER_PID=$!

# Stop everything as soon as either process exits.
while kill -0 "$RECEIVER_PID" 2>/dev/null && kill -0 "$SENDER_PID" 2>/dev/null; do
  sleep 1
done
