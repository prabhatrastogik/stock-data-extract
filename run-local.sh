#!/usr/bin/env bash
# Local development wrapper: builds, restores SQLite from R2, replicates while
# the command runs. Usage: ./run-local.sh [run|incremental|backfill|verify|token-refresh] [flags]
set -euo pipefail

cd "$(dirname "$0")"

# Load .env if present
if [ -f .env ]; then
  set -a
  # shellcheck source=/dev/null
  source .env
  set +a
fi

: "${SQLITE_PATH:=./data/stock.db}"
: "${LITESTREAM_BACKUP_PATH:=sqlite-backup/stock.db}"
# litestream.yml and the binary read these from the environment.
export SQLITE_PATH LITESTREAM_BACKUP_PATH

CMD="${1:-run}"
[ $# -gt 0 ] && shift

echo "[build] compiling..."
go build -o stock-data-extract ./cmd/

# token-refresh needs no DB or R2
if [ "$CMD" = "token-refresh" ]; then
  exec ./stock-data-extract token-refresh
fi

mkdir -p "$(dirname "$SQLITE_PATH")"

if ! command -v litestream &>/dev/null; then
  echo "[warn] litestream not found — SQLite will NOT be backed up to R2 (see run-local.md)"
  exec ./stock-data-extract "$CMD" "$@"
fi

# Restore the latest DB from R2 before every run: the replica is the source of
# truth for a laptop. Never run this while the production service is using the
# same R2 bucket and LITESTREAM_BACKUP_PATH.
echo "[litestream] restoring from R2 (if backup exists)..."
rm -f "$SQLITE_PATH" "${SQLITE_PATH}-shm" "${SQLITE_PATH}-wal"
litestream restore -if-replica-exists -config litestream.yml "$SQLITE_PATH"

echo "[litestream] starting continuous replication to R2..."
litestream replicate -config litestream.yml &
LITESTREAM_PID=$!

cleanup() {
  echo "[litestream] shutting down replication..."
  kill "$LITESTREAM_PID" 2>/dev/null || true
  wait "$LITESTREAM_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

echo "[run] ./stock-data-extract $CMD $*"
./stock-data-extract "$CMD" "$@"
