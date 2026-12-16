#!/usr/bin/env bash
# MiniTZ canonical temporary worker; no package installation, no daemon.
set -euo pipefail
umask 077
ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
command -v python3 >/dev/null 2>&1 || { echo 'Python 3 required' >&2; exit 2; }
ROOT_ID="${MINITZ_COLAB_ROOT_ID:-}"
SLOT_ID="${MINITZ_COLAB_SLOT_ID:-}"
[[ -n "$ROOT_ID" ]] || read -r -p 'Existing MiniTZ root ID: ' ROOT_ID
[[ -n "$SLOT_ID" ]] || read -r -p 'Existing worker slot ID: ' SLOT_ID
INJECTED=0
cleanup() { if [[ "$INJECTED" == 1 ]]; then unset MINITZ_SYNC_TOKEN; fi; }
trap cleanup EXIT
if [[ -z "${MINITZ_SYNC_TOKEN:-}" ]]; then
  read -r -s -p 'Registered MiniTZ agent token (hidden): ' MINITZ_SYNC_TOKEN
  printf '\n'
  export MINITZ_SYNC_TOKEN
  INJECTED=1
fi
ARGS=(--root "$ROOT_ID" --slot "$SLOT_ID")
if [[ -n "${MINITZ_WORKER_MINUTES:-}" ]]; then ARGS+=(--minutes "$MINITZ_WORKER_MINUTES"); fi
if [[ -n "${MINITZ_COLAB_AGENT_ID:-}" ]]; then ARGS+=(--agent-id "$MINITZ_COLAB_AGENT_ID"); fi
if [[ -n "${MINITZ_COLAB_FEED_ID:-}" ]]; then
  ARGS+=(--feed-id "$MINITZ_COLAB_FEED_ID")
else
  ARGS+=(--auto-inbox)
fi
exec python3 "$ROOT_DIR/receiver.py" "${ARGS[@]}"
