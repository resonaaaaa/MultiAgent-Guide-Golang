#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <b|c|d>" >&2
  exit 2
fi

role="$1"
cd "$(dirname "$0")/.."

key_file="${GUIDE_KEY_FILE:-$HOME/.config/multiagent-guide/agent.env}"
if [[ -f "$key_file" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "$key_file"
  set +a
fi

: "${DEEPSEEK_API_KEY:?Please export DEEPSEEK_API_KEY first}"

BIN="${AGENT_BIN:-./bin/agent}"
if [[ ! -x "$BIN" ]]; then
  echo "Building agent binary..." >&2
  mkdir -p bin
  go build -trimpath -ldflags="-s -w" -o "$BIN" ./cmd/agent
fi

exec "$BIN" \
  --config "configs/agent-${role}.json" \
  --host "${COORDINATOR_HOST:-192.168.56.10}" \
  --port "${COORDINATOR_PORT:-9000}"
