#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
BIN="${COORDINATOR_BIN:-./bin/coordinator}"
if [[ ! -x "$BIN" ]]; then
  echo "Building coordinator binary..." >&2
  mkdir -p bin
  go build -trimpath -ldflags="-s -w" -o "$BIN" ./cmd/coordinator
fi

exec "$BIN" \
  --host "${COORDINATOR_HOST:-0.0.0.0}" \
  --port "${COORDINATOR_PORT:-9000}" \
  "$@"
