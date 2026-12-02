#!/bin/sh
# Production entrypoint (systemd ExecStart). Paths default to the directory this
# script lives in, so it works wherever the release is unpacked.
set -eu

APP_DIR="$(cd "$(dirname "$0")" && pwd)"

: "${SQLITE_PATH:=/data/stock.db}"
: "${LITESTREAM_BACKUP_PATH:=sqlite-backup/stock.db}"
: "${LITESTREAM_CONFIG:=$APP_DIR/litestream.yml}"
: "${CONFIG_PATH:=$APP_DIR/config.yaml}"
# litestream.yml and the binary read these from the environment.
export SQLITE_PATH LITESTREAM_BACKUP_PATH CONFIG_PATH

mkdir -p "$(dirname "$SQLITE_PATH")"

# Restore from R2 only when there is no local database (first boot, or a new
# host). The local file on the persistent disk is otherwise the newest copy:
# R2 can lag it by up to litestream's sync-interval.
echo "Restoring SQLite from replica if no local database..."
litestream restore -if-db-not-exists -if-replica-exists -config "$LITESTREAM_CONFIG" "$SQLITE_PATH"

# Litestream runs as the main process with the binary as a managed subprocess,
# so on SIGTERM it stops the binary and then flushes the WAL to R2.
exec litestream replicate -config "$LITESTREAM_CONFIG" -exec "$APP_DIR/stock-data-extract run"
