#!/usr/bin/env bash
# エミュレータを新しく起動して、全シナリオを流す（毎回まっさらな状態から）。
#   scripts/run-emulator.sh <エミュレータのバイナリ> <保存名> <バージョンの表記>
#   例: scripts/run-emulator.sh aws-emulator emulator "v1.0.382"
set -euo pipefail
BIN="${1:-aws-emulator}"; NAME="${2:-emulator}"; VERSION="${3:-}"
cd "$(dirname "$0")/.."
pkill -f "^$BIN --telemetry" 2>/dev/null || true   # 前回の起動が残っていれば止める
sleep 2
"$BIN" --telemetry off > "/tmp/${NAME}.log" 2>&1 &
EMU_PID=$!
trap 'kill $EMU_PID 2>/dev/null || true' EXIT
for _ in $(seq 30); do
  curl -sf --cacert "$HOME/.aws/emulator/9297/ca.pem" https://127.0.0.1:9297/__admin/health >/dev/null 2>&1 && break
  sleep 1
done
# shellcheck disable=SC1091
source scripts/env-emulator.sh
RESULT_NAME="$NAME" EMULATOR_VERSION="$VERSION" TARGET=emulator python3 -m probe.run
