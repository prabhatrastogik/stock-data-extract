# run-local.sh — Local Development Guide

`run-local.sh` is a convenience wrapper for running `stock-data-extract` locally. It handles building the binary, loading environment variables from `.env`, syncing SQLite with R2 via Litestream, and clean shutdown.

> **Use a separate R2 bucket (or at least a different `LITESTREAM_BACKUP_PATH`) for local runs.** Production runs on the VPS. Two machines replicating SQLite to the same backup path corrupt the replica, and both would write the same Parquet files. The process lock only protects a single machine.

---

## Prerequisites

| Requirement | Notes |
|---|---|
| Go 1.26+ | `go build` is run on every invocation |
| `litestream` | Not in Homebrew — see install instructions below. If absent, SQLite is NOT backed up to R2 (a warning is printed) |
| Chrome or Chromium | Required only for `token-refresh`; probes `/Applications/Google Chrome.app` and `/Applications/Chromium.app` automatically |
| `.env` file | Copy from `.env.example` and fill in values |

---

## Usage

```sh
./run-local.sh [command] [flags]
```

If `command` is omitted it defaults to `run`.

---

### Installing Litestream (macOS)

Litestream is not available via Homebrew. Install from the GitHub release:

```sh
# Apple Silicon (arm64) — most Macs since 2020
curl -L https://github.com/benbjohnson/litestream/releases/download/v0.5.6/litestream-0.5.6-darwin-arm64.tar.gz \
  -o /tmp/litestream.tar.gz
tar -xzf /tmp/litestream.tar.gz -C /tmp/ litestream
sudo mv /tmp/litestream /usr/local/bin/

# Intel (x86_64)
curl -L https://github.com/benbjohnson/litestream/releases/download/v0.5.6/litestream-0.5.6-darwin-x86_64.tar.gz \
  -o /tmp/litestream.tar.gz
tar -xzf /tmp/litestream.tar.gz -C /tmp/ litestream
sudo mv /tmp/litestream /usr/local/bin/
```

Verify: `litestream version` should print 0.5.6, the same version as production. `litestream.yml` uses 0.5 keys.

---

## Commands

### `run` (default)

Starts the cron scheduler. Blocks until you press Ctrl-C.

```sh
./run-local.sh
./run-local.sh run
```

What happens:
1. Builds the binary
2. Restores SQLite from R2 (latest backup)
3. Starts Litestream replication in the background
4. Runs the scheduler
5. On Ctrl-C: kills Litestream cleanly before exiting

Requires `cron.schedule` to be set in `config.yaml`. Schedules are read in `cron.timezone` (`Asia/Kolkata` in the shipped config; UTC if unset), whatever your machine's timezone is. Example schedules:

| Schedule | Meaning (with `timezone: Asia/Kolkata`) |
|---|---|
| `"0 8 * * 2-6"` | 8:00 AM IST, Tue–Sat (default) |
| `"0 10 * * 6"` | 10:00 AM IST, Saturday (default catch-up backfill) |
| `"* * * * *"` | Every minute (for testing) |

---

### `incremental`

Runs a single incremental pass immediately, with the same logic as the cron job. It fetches today's instrument snapshot, then for every series of each non-disabled asset type:
- with a checkpoint: fetches every day from the checkpoint up to the last trading day, so it catches up after downtime;
- without a checkpoint (never backfilled): fetches only the last trading day and leaves the checkpoint for `backfill` to create.

Exits non-zero if any series could not be completed. Those series are retried on the next run.

```sh
./run-local.sh incremental
```

Use this to trigger a sync on demand without waiting for the cron schedule, or to test that everything is wired up correctly.

---

### `backfill`

Runs a one-off historical backfill for a given asset type and interval. Exits when complete.

```sh
./run-local.sh backfill --type <type> --interval <interval> [--from-start]
```

`--from-start` ignores existing checkpoints and re-fetches from `backfill_from`. Use it to repair series that `verify` reports as damaged; writes are idempotent.

**`--type`** (required)

| Value | Description |
|---|---|
| `equity` | NSE equity stocks: F&O universe + configured indices (~183 symbols with the default config) |
| `futures` | NFO futures contracts listed in the latest instrument snapshot |
| `options` | Index and stock options for configured underlyings |

> The `disabled` flag in `config.yaml` has **no effect** on manual `backfill` commands. It only controls the scheduled incremental run and the Saturday catch-up backfill.

**`--interval`** (optional, default: `day`)

| Value | Description | Chunk size | Partitioned by |
|---|---|---|---|
| `day` | Daily OHLCV candles | 365 days per API call | Year |
| `15min` | 15-minute OHLCV candles | 60 days per API call | Month |

Start dates are read from `config.yaml` under `extraction.<type>.backfill_from.<interval>`.

**Equity symbol filter** — controlled by fields in `config.yaml` under `extraction.equity`:

| Field | Default | Effect |
|---|---|---|
| `fno_only: true` | `false` | Restrict extraction to NSE stocks with active F&O contracts (~180 symbols instead of ~2000). Cross-references NSE EQ `tradingsymbol` against NFO FUT `name` field using the stored instruments snapshot. |
| `include_indices: true` | `false` | Also extract NSE index instruments. Kite stores these with `instrument_type="EQ"` and `segment="INDICES"` — not `instrument_type="INDICES"`. |
| `indices: ["NIFTY 50", "NIFTY BANK"]` | `[]` (all) | When `include_indices: true`, restrict to this specific list of indices. Accepts both `"NIFTY 50"` and `"NIFTY-50"` forms. Leave empty or omit to fetch all index instruments. |
| `disabled: true` | `false` | Skip this asset type in the scheduled incremental run and Saturday catch-up backfill. Manual `backfill` commands are unaffected. |

**Examples:**

```sh
# Equity daily from 2004 (~25 min for the F&O universe at 3 req/s; hours with fno_only: false)
./run-local.sh backfill --type equity --interval day

# Equity 15-min from 2020
./run-local.sh backfill --type equity --interval 15min

# Futures daily
./run-local.sh backfill --type futures --interval day

# Options daily for configured underlyings
./run-local.sh backfill --type options --interval day
```

Backfill is **resumable**: kill it at any time and rerun the same command. SQLite tracks the checkpoint per series. A checkpoint only advances once every day up to it has been written, and a failed chunk stops that series, so nothing is skipped.

---

### `verify`

Read-only health check. For each checkpointed series it reads the series' files in R2. It reports trading days missing below the checkpoint ("trading day" = any day another series of the same type has data). It also reports series whose history starts later than the others (never backfilled, or listed later).

```sh
./run-local.sh verify                          # all configured types and intervals
./run-local.sh verify --type equity --interval 15min
```

Exits 0 when clean. Exits 1 with one line per problem otherwise; repair with `backfill ... --from-start`. `verify` does not take the process lock, so it can run alongside the scheduler.

---

### `token-refresh`

Performs an automated Kite browser login, prints a fresh access token, and caches it in `kite-token.json` next to the SQLite file (`./data/kite-token.json` by default). Does **not** start Litestream or restore SQLite.

```sh
./run-local.sh token-refresh
```

Requires `KITE_USER_ID`, `KITE_PASSWORD`, and `KITE_TOTP_SECRET` to be set in `.env`.

On success, prints:
```
export KITE_ACCESS_TOKEN=<token>
```

You normally don't need that line: every command on the same machine reads the cached token until it expires at 06:00 IST. Commands with the three auto-refresh env vars set log in by themselves when there is no valid token, at startup or mid-run, and cache the result. So expect one browser login per day, not one per command.

**Debug mode** — opens a visible Chrome window so you can watch the login flow:

```sh
KITE_LOGIN_DEBUG=1 ./run-local.sh token-refresh
```

On failure, a screenshot of the browser state is saved to `/tmp/kite-login-debug.png`.

---

## Environment variables

All variables are loaded from `.env` in the current directory. The table below covers every variable the script and binary read.

### Kite Connect (required)

| Variable | Example | Description |
|---|---|---|
| `KITE_API_KEY` | `abc123xyz` | API key from [developers.kite.trade](https://developers.kite.trade) |
| `KITE_API_SECRET` | `secret123` | API secret from the same dashboard |

### Kite auto-refresh (recommended)

If all three are set, the binary logs in automatically when it has no valid token: at the start of a command, or when Kite rejects the token mid-run. The new token is cached (see `token-refresh`), so later commands that day reuse it. `KITE_ACCESS_TOKEN` becomes optional.

> **Do not run multiple `./run-local.sh backfill` terminals in parallel.** Each invocation starts its own Litestream replication process writing to the same R2 path — multiple concurrent writers corrupt the backup. Run equity, futures, and options backfills sequentially.

| Variable | Example | Description |
|---|---|---|
| `KITE_USER_ID` | `AB1234` | Your Zerodha user ID |
| `KITE_PASSWORD` | `yourpassword` | Your Zerodha login password |
| `KITE_TOTP_SECRET` | `BASE32SECRET` | Base32 TOTP secret from your 2FA authenticator setup page (not the 6-digit code — the secret itself) |

### Kite access token (optional)

| Variable | Example | Description |
|---|---|---|
| `KITE_ACCESS_TOKEN` | `abcdef...` | Valid access token. Used only when there is no valid cached token. Required only if auto-refresh credentials above are not set. Expires at 6:00 AM IST daily. |
| `KITE_TOKEN_CACHE` | `./data/kite-token.json` | Where the access token is cached between commands. Defaults to `kite-token.json` next to `SQLITE_PATH`. Holds a live credential (mode 600). |

### Cloudflare R2 (required)

| Variable | Example | Description |
|---|---|---|
| `R2_ACCOUNT_ID` | `abc123...` | Cloudflare account ID |
| `R2_ACCESS_KEY_ID` | `key...` | R2 API token access key |
| `R2_SECRET_ACCESS_KEY` | `secret...` | R2 API token secret |
| `R2_BUCKET` | `stock-data` | R2 bucket name — also read directly by Litestream |

### Storage paths

| Variable | Default | Description |
|---|---|---|
| `SQLITE_PATH` | `./data/stock.db` | Local SQLite path. For local runs use a relative path; for Docker use `/data/stock.db`. |
| `LITESTREAM_BACKUP_PATH` | `sqlite-backup/stock.db` | Path within the R2 bucket where Litestream stores the SQLite backup. Prefix with an environment name if multiple deployments share the same bucket (e.g. `prod/sqlite-backup/stock.db`). |

### Other

| Variable | Example | Description |
|---|---|---|
| `CONFIG_PATH` | `./config.yaml` | Path to `config.yaml`. Defaults to `config.yaml` in the current directory. |
| `KITE_LOGIN_DEBUG` | `1` | Set to `1` to open a visible Chrome window during `token-refresh`. |

### Test-only overrides

Used by the end-to-end tests to point the binary at the fake Kite server and a local S3 store. Leave unset otherwise.

| Variable | Purpose |
|---|---|
| `KITE_API_BASE_URI` | Kite API base URL (default `https://api.kite.trade`) |
| `KITE_LOGIN_BASE_URI` | Kite login page base URL (default `https://kite.zerodha.com`) |
| `R2_ENDPOINT` | S3 endpoint (default `https://$R2_ACCOUNT_ID.r2.cloudflarestorage.com`) |

---

## Startup sequence

For `run`, `incremental`, `backfill` and `verify`:

```
[build]       go build ./cmd/
[litestream]  restore from R2 → local SQLITE_PATH
[litestream]  replicate (background process)
[run]         ./stock-data-extract <command>
              (on exit) litestream killed cleanly
```

For `token-refresh`:

```
[build]       go build ./cmd/
[run]         ./stock-data-extract token-refresh
              (no Litestream, no config.yaml required)
```

---

## Litestream behaviour

- **Restore**: runs on every invocation, unconditionally. R2 is the source of truth — even if a local SQLite file exists, it is replaced with the latest R2 backup. This ensures you always start from the canonical state regardless of which machine last ran.
- **Replication**: syncs WAL changes to R2 every 20 minutes (`sync-interval: 20m` in `litestream.yml`) and on clean shutdown. A crash can lose up to 20 minutes of checkpoint updates; the affected chunks are fetched again on the next run.
- **Production differs**: `start.sh` on the VPS restores only when the local DB is missing, because the persistent disk is the newest copy there. `run-local.sh` always restores, because a laptop's copy is assumed stale.
- **Cleanup**: `trap cleanup EXIT INT TERM` ensures Litestream is killed when the script exits for any reason (Ctrl-C, `kill`, normal exit).
- **Missing litestream**: if `litestream` is not in PATH, the script prints a warning and runs the binary directly with no R2 sync.

---

## Testing

```sh
go test ./...                       # unit + regression tests (no network)

# Go end-to-end suite: real Kite client, S3 client and Chrome login against a
# fake Kite server and a local S3 store (SeaweedFS in Docker).
docker run -d --name sde-s3 -p 18333:8333 chrislusf/seaweedfs:latest server -s3 -dir=/data -volume.max=100
E2E_S3_ENDPOINT=http://127.0.0.1:18333 go test -tags e2e ./internal/e2e/ -v

# Release check: the linux/amd64 binary, start.sh, Litestream and Chromium
# in an x86-64 Debian container.
./e2e/run-linux.sh
```

CI runs all three on every push (`.github/workflows/ci.yml`).
