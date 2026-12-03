#!/usr/bin/env bash
# Runs inside the linux/amd64 test container (see run-linux.sh). Lays the
# release out like the VPS (/opt/stock-data-extract, /data) and exercises the
# binary, start.sh and Litestream. Exits non-zero on the first failed check.
set -euo pipefail

APP=/opt/stock-data-extract
LOG=/tmp/e2e
mkdir -p "$APP" /data "$LOG"
cp /release/stock-data-extract /release/fakekite /release/start.sh "$APP/"
chmod +x "$APP"/*

pass() { echo "  PASS: $*"; }
fail() { echo "  FAIL: $*"; exit 1; }
# check DESC CMD...: run CMD as an assertion; a failing check aborts the run.
check() { local desc=$1; shift; if "$@"; then pass "$desc"; else fail "$desc"; fi; }
step() { echo; echo "== $*"; }

# --- environment, shaped like the VPS .env ---------------------------------
export KITE_API_KEY=e2e-key KITE_API_SECRET=e2e-secret
export KITE_USER_ID=AB1234 KITE_PASSWORD=hunter2 KITE_TOTP_SECRET=JBSWY3DPEHPK3PXP
export R2_ACCOUNT_ID=unused R2_ACCESS_KEY_ID=e2eaccess R2_SECRET_ACCESS_KEY=e2esecret
export R2_BUCKET=e2e-linux R2_ENDPOINT=http://sde-s3:8333
export SQLITE_PATH=/data/stock.db LITESTREAM_BACKUP_PATH=sqlite-backup/stock.db
export CONFIG_PATH=$APP/config.yaml LITESTREAM_CONFIG=$APP/litestream.yml
# Test-only overrides pointing the app at the fake Kite.
export KITE_API_BASE_URI=http://127.0.0.1:8765 KITE_LOGIN_BASE_URI=http://127.0.0.1:8765
unset KITE_ACCESS_TOKEN # every command must obtain a session itself

# Production litestream.yml with only the R2 endpoint swapped for the local store.
sed 's#endpoint: .*#endpoint: http://sde-s3:8333#' /release/litestream.yml > "$APP/litestream.yml"

START=$(date -u -d '-50 days' +%F)
cat > "$APP/config.yaml" <<YAML
extraction:
  equity:
    exchanges: ["NSE"]
    intervals: ["day", "15min"]
    backfill_from: { day: "$START", 15min: "$START" }
    fno_only: true
    include_indices: true
    indices: ["NIFTY 50"]
  futures:
    exchanges: ["NFO"]
    intervals: ["day"]
    backfill_from: { day: "$START" }
  options:
    exchanges: ["NFO"]
    underlyings: [NIFTY]
    intervals: ["day"]
    backfill_from: { day: "$START" }
kite:
  rate_limit_rps: 50
  chunk_days: { day: 365, 15min: 60 }
cron:
  timezone: "Asia/Kolkata"
  schedule: "* * * * *" # every minute, so the scheduler fires during the test
  backfill_schedule: ""
YAML

bin() { "$APP/stock-data-extract" "$@"; }
logins() { grep -c "POST /session/token" "$LOG/fakekite.log" || true; }
TOKEN_CACHE=/data/kite-token.json
count() { sqlite3 "$SQLITE_PATH" "$1"; }

step "start fake Kite (429 on every 11th historical call) and create bucket"
start_fakekite() { "$APP/fakekite" -addr 127.0.0.1:8765 -rate-limit-every 11 >>"$LOG/fakekite.log" 2>&1 & FK_PID=$!; }
start_fakekite
for _ in $(seq 30); do wget -q -O /dev/null http://127.0.0.1:8765/connect/login && break; sleep 0.5; done
for _ in $(seq 60); do wget -q -O /dev/null --method=PUT "$R2_ENDPOINT/$R2_BUCKET" && break; sleep 1; done
pass "fake Kite and S3 bucket ready"

step "binary metadata"
check "running on x86_64" grep -qx x86_64 <(uname -m)
chromium --version

step "token-refresh drives headless Chromium through the login flow and caches the token"
bin token-refresh >"$LOG/token.log" 2>&1 || { cat "$LOG/token.log"; fail "token-refresh exited non-zero"; }
check "access token printed" grep -q "export KITE_ACCESS_TOKEN=access-" "$LOG/token.log"
check "token cached with mode 600" test "$(stat -c %a "$TOKEN_CACHE")" = 600
check "one login so far" test "$(logins)" -eq 1

step "backfills reuse the cached token: no further logins"
for job in "equity day" "equity 15min" "futures day" "options day"; do
  read -r typ iv <<<"$job"
  bin backfill --type "$typ" --interval "$iv" >"$LOG/backfill-$typ-$iv.log" 2>&1 \
    || { tail -20 "$LOG/backfill-$typ-$iv.log"; fail "backfill $job"; }
  pass "backfill $job"
done
check "every backfill used the cached token" test "$(grep -l "using cached Kite access token" "$LOG"/backfill-*.log | wc -l)" -eq 4
check "still one login after four backfills" test "$(logins)" -eq 1
check "checkpoints written" test "$(count "SELECT COUNT(*) FROM extraction_state")" -gt 0

step "verify reports no gaps"
bin verify >"$LOG/verify.log" 2>&1 || { cat "$LOG/verify.log"; fail "verify found problems"; }
pass "verify clean"

step "invalidated token: exactly one new login, then the new token is cached"
kill "$FK_PID"; wait "$FK_PID" 2>/dev/null || true
start_fakekite # a restarted fake Kite has forgotten every session
for _ in $(seq 30); do wget -q -O /dev/null http://127.0.0.1:8765/connect/login && break; sleep 0.5; done
OLD_TOKEN=$(cat "$TOKEN_CACHE")
bin incremental >"$LOG/incremental.log" 2>&1 || { tail -20 "$LOG/incremental.log"; fail "incremental"; }
check "incremental ok, snapshot written" grep -q "instruments snapshot written" "$LOG/incremental.log"
check "logged in exactly once more" test "$(logins)" -eq 2
check "cache holds the new token" test "$(cat "$TOKEN_CACHE")" != "$OLD_TOKEN"
bin incremental >"$LOG/incremental2.log" 2>&1 || { tail -20 "$LOG/incremental2.log"; fail "second incremental"; }
check "next run reuses it" test "$(logins)" -eq 2

step "process lock: a second writer is refused while the scheduler runs"
"$APP/stock-data-extract" run >"$LOG/run.log" 2>&1 & # not via bin(): $! must be the binary itself
RUN_PID=$!
sleep 2
if bin incremental >"$LOG/locked.log" 2>&1; then fail "second process was not refused"; fi
check "second writer refused" grep -q "another stock-data-extract process" "$LOG/locked.log"
kill -TERM "$RUN_PID"
RC=0; wait "$RUN_PID" || RC=$?
[ "$RC" = 0 ] || { echo "exit code $RC"; tail -20 "$LOG/run.log"; ps aux; fail "scheduler did not exit cleanly on SIGTERM"; }
pass "scheduler exits 0 on SIGTERM"

step "start.sh: keeps the local DB, replicates, scheduler fires under Litestream"
BEFORE=$(count "SELECT COUNT(*) FROM extraction_state")
"$APP/start.sh" >"$LOG/start1.log" 2>&1 &
START_PID=$!
for _ in $(seq 90); do grep -q "\[scheduler\] incremental completed" "$LOG/start1.log" && break; sleep 1; done
grep -q "\[scheduler\] incremental completed" "$LOG/start1.log" || { tail -30 "$LOG/start1.log"; fail "scheduler did not fire"; }
pass "cron job fired and completed under litestream -exec"
kill -TERM "$START_PID"; wait "$START_PID" || true
check "SIGTERM reached the binary through Litestream" grep -q "Shutting down" "$LOG/start1.log"

step "disaster recovery: local DB lost, start.sh restores it from the replica"
rm -f "$SQLITE_PATH" "$SQLITE_PATH"-shm "$SQLITE_PATH"-wal
"$APP/start.sh" >"$LOG/start2.log" 2>&1 &
START_PID=$!
for _ in $(seq 60); do grep -q "Scheduler started" "$LOG/start2.log" && break; sleep 1; done
AFTER=$(count "SELECT COUNT(*) FROM extraction_state")
kill -TERM "$START_PID"; wait "$START_PID" || true
[ "$AFTER" = "$BEFORE" ] || tail -20 "$LOG/start2.log"
check "restored $AFTER of $BEFORE checkpoints from replica" test "$AFTER" = "$BEFORE"

check "no logins from the scheduler or start.sh (cached token reused)" test "$(logins)" -eq 2

echo
echo "ALL LINUX E2E CHECKS PASSED"
