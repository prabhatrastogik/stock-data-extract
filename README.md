# stock-data-extract

A self-hosted Go binary that extracts historical OHLC data from the Zerodha Kite Connect API and stores it as Parquet files on Cloudflare R2. Designed for the Indian market (NSE/NFO). Production runs on a Linux x86-64 VPS under systemd; development happens on macOS.

---

## What it does

- **Backfill**: fetches daily candles from 2004 and 15-minute candles from 2020 for the NSE F&O stock universe and selected indices, plus NFO futures and options for currently listed contracts.
- **Incremental**: a cron job (Tue–Sat 08:00 IST) fetches every day since each series' checkpoint up to the previous trading day, so it catches up automatically after downtime.
- **Automated login**: drives headless Chrome through the Zerodha TOTP login when there is no valid token, at startup or if Kite rejects it mid-run. The token is cached next to the database (`kite-token.json`, mode 600, never replicated) and shared by every command until it expires at 06:00 IST, so there is about one login per day.
- **Gap-free checkpoints**: every series has a checkpoint, and everything from `backfill_from` up to it has been written. Failures stop the series rather than leave holes, and the next run retries.
- **Verifiable**: `stock-data-extract verify` compares checkpoints against the data actually in R2 and reports missing trading days.

Data lives in R2 as Parquet. SQLite on the local disk (replicated to R2 by Litestream) stores the instrument list and the checkpoints.

---

## Data scope (default `config.yaml`)

| Asset class | Exchange | Intervals | History from |
|---|---|---|---|
| Equity, F&O universe (~180 symbols) | NSE | daily, 15-min | 2004-01-01 / 2020-01-01 |
| Indices: NIFTY 50, NIFTY BANK, INDIA VIX | NSE | daily, 15-min | 2004-01-01 / 2020-01-01 |
| Futures, all listed contracts | NFO | daily | 2026-01-01 |
| Options: NIFTY, BANKNIFTY, ETERNAL, ADANIENT, RELIANCE, TCS, INFY, HDFCBANK, ICICIBANK | NFO | daily | 2026-01-01 |

Kite only serves data for derivatives contracts that are currently listed. Futures and options history therefore grows from the day the extractor first sees a contract. Stocks and indices have full history.

Options use a **by-underlying model**: all strikes and expiries for one underlying share one Parquet file per year (daily) or month (15-min). Contracts are matched on Kite's `name` field (exactly `NIFTY`, so NIFTYNXT50 is not included). See `DATA.md` for the full data reference, **including timestamp semantics**: daily candles are stored at 00:00 IST, which is 18:30 UTC the previous day.

---

## R2 storage layout

```
<bucket>/
├── NSE/EQ/{SYMBOL}/day/{YYYY}.parquet
├── NSE/EQ/{SYMBOL}/15min/{YYYY-MM}.parquet
├── NFO/FUT/{TRADINGSYMBOL}/day/{YYYY}.parquet
├── NFO/FUT/{TRADINGSYMBOL}/15min/{YYYY-MM}.parquet
├── NFO/OPT/{UNDERLYING}/day/{YYYY}.parquet
├── NFO/OPT/{UNDERLYING}/15min/{YYYY-MM}.parquet
├── instruments/snapshots/{YYYY-MM-DD}.parquet
└── sqlite-backup/                           ← Litestream ($LITESTREAM_BACKUP_PATH)
```

Index tradingsymbols with spaces (`"NIFTY 50"`) are stored with hyphens (`NIFTY-50`) in R2 keys and checkpoints.

---

## Commands

```
stock-data-extract run                                   start the cron scheduler
stock-data-extract incremental                           one incremental pass now
stock-data-extract backfill --type T [--interval I] [--from-start]
stock-data-extract verify [--type T] [--interval I]      report gaps; exit 1 if any
stock-data-extract token-refresh                         automated login; print a token
```

`T` is `equity`, `futures` or `options`; `I` is `day` (default) or `15min`.

- `backfill` resumes from each series' checkpoint. `--from-start` ignores checkpoints and re-fetches everything from `backfill_from`; writes are idempotent, so this is the repair path for damaged series. The `disabled` flag in config does not affect manual backfills.
- `incremental`, `backfill` and `run` take an exclusive lock (`$SQLITE_PATH.lock`). A second writer exits immediately instead of racing the first. `verify` is read-only and lock-free.
- Every command exits non-zero if any series could not be completed. Incomplete series are retried on the next run.

---

## Getting started

### Prerequisites

- Go (version per `go.mod`)
- Chrome or Chromium (for automated login)
- A Zerodha Kite Connect app with historical data access
- A Cloudflare R2 bucket and an API token with Object Read & Write on it
- Litestream 0.5.6, the same version as production (see `run-local.md` for macOS install)
- Docker Desktop, only to run the end-to-end tests

### Environment variables

```bash
# Kite Connect
KITE_API_KEY=...
KITE_API_SECRET=...

# Automated login. When set, KITE_ACCESS_TOKEN is optional.
KITE_USER_ID=...          # your Zerodha user ID (e.g. AB1234)
KITE_PASSWORD=...
KITE_TOTP_SECRET=...      # base32 secret from the 2FA setup page, not a 6-digit code
# KITE_ACCESS_TOKEN=...   # only needed without the three above
# KITE_TOKEN_CACHE=...    # token cache path (default: kite-token.json next to SQLITE_PATH)

# Cloudflare R2
R2_ACCOUNT_ID=...
R2_ACCESS_KEY_ID=...
R2_SECRET_ACCESS_KEY=...
R2_BUCKET=stock-data      # also read by Litestream

# Paths
SQLITE_PATH=./data/stock.db                    # /data/stock.db on the VPS
LITESTREAM_BACKUP_PATH=sqlite-backup/stock.db  # where Litestream writes in the bucket
# CONFIG_PATH=./config.yaml
# KITE_LOGIN_DEBUG=1      # visible Chrome window during token-refresh
```

`run-local.md` lists every variable, including the test-only overrides.

### Local runs

```bash
./run-local.sh token-refresh            # check login works
./run-local.sh backfill --type equity --interval day
./run-local.sh verify
./run-local.sh                          # scheduler (default command: run)
```

`run-local.sh` builds the binary, loads `.env`, restores SQLite from R2 and runs Litestream alongside the command. Point local runs at a **separate bucket or backup path** from production (see `run-local.md`).

### Production

See **`vps-deploy.md`**: build for linux/amd64, run `./e2e/run-linux.sh`, copy four files, install the systemd unit. It also covers the one-time repair procedure for data written by releases before December 2026.

---

## Configuration (`config.yaml`)

```yaml
extraction:
  equity:
    exchanges: ["NSE"]
    intervals: ["day", "15min"]
    backfill_from:
      day: "2004-01-01"
      15min: "2020-01-01"
    fno_only: true # only extract EQ stocks with active F&O contracts (~180 symbols)
    include_indices: true # also extract NSE index instruments
    indices: # specific indices to include (omit or leave empty for all)
      - "NIFTY 50"
      - "NIFTY BANK"
      - "INDIA VIX"

  futures:
    disabled: false
    exchanges: ["NFO"]
    intervals: ["day"]
    backfill_from:
      day: "2026-01-01"
      15min: "2026-01-01"

  options:
    exchanges: ["NFO"]
    underlyings:
      - NIFTY
      - BANKNIFTY
      - ETERNAL
      - ADANIENT
      - RELIANCE
      - TCS
      - INFY
      - HDFCBANK
      - ICICIBANK
    intervals: ["day"]
    backfill_from:
      day: "2026-01-01"
      15min: "2026-01-01"

kite:
  rate_limit_rps: 3
  chunk_days:
    day: 365
    15min: 60

instruments_retention_days: 365 # instrument snapshots kept in SQLite; R2 keeps all

cron:
  timezone: "Asia/Kolkata" # schedules below are IST regardless of host timezone
  schedule: "0 8 * * 2-6" # Tue–Sat 8:00 AM IST: fetch up to the previous trading day
  backfill_schedule: "0 10 * * 6" # Saturday 10:00 AM IST: catch-up backfill
```

Notes:
- `fno_only: false` extracts all ~2000 NSE EQ symbols. `include_indices: false` skips indices; an empty `indices` list takes every index. Index names accept either `"NIFTY 50"` or `"NIFTY-50"`.
- `disabled: true` on an asset block skips it in scheduled runs (incremental and the Saturday backfill). Manual `backfill` commands ignore it.
- Every listed interval needs a `backfill_from` date. Intervals must be `day` or `15min`. `config.Load` rejects anything else at startup.
- `cron.timezone` defaults to UTC when omitted, so older configs keep their meaning.
- `instruments_retention_days` (default 365): a full NSE+NFO snapshot is ~44k rows (~8 MB), so a year is roughly 3 GB of SQLite, all replicated by Litestream. Only the latest snapshot is read, and R2 keeps every snapshot as Parquet, so a smaller value (7–30) costs nothing functionally.
- `R2_BUCKET` and `SQLITE_PATH` come from the environment, not this file, because Litestream reads them too.

---

## How it works

### Checkpoints

`extraction_state` (equity and futures, per symbol and interval) and `options_extraction_state` (per underlying and interval) hold a `last_date`. The rule is that every trading day from `backfill_from` to `last_date` is in R2. Three behaviours keep it true:

1. **Chunks advance in order.** A range is split into `chunk_days` chunks, then into one request per Parquet partition (year or month). The checkpoint moves to a chunk's end only after all of the chunk is written, and the first failure stops that series.
2. **Incremental catches up from the checkpoint**, never jumping to yesterday. A series without a checkpoint (never backfilled) still gets yesterday's candles, but its checkpoint is created only by a backfill. So running the scheduler before the initial backfill cannot hide history.
3. **Options** retry a transiently failing contract once more within the run. Contracts Kite rejects outright (HTTP 400) are skipped so they cannot stall an underlying.

`verify` checks the rule against R2. `backfill --from-start` repairs any series where it does not hold.

### Errors and retries

Kite errors are classified by HTTP status, not message text: 429 and 5xx are retried up to 3 attempts with 1s and 2s backoff. `TokenException` is an auth error: the session is refreshed once and the call retried; if that fails, the run aborts. HTTP 400 is a permanent rejection. The rate limiter (`kite.rate_limit_rps`, Kite's limit is 3/s) gates every attempt, retries included.

### Scheduling

Two cron jobs run in `cron.timezone`: incremental and the weekly catch-up backfill. They never run at the same time (a shared mutex), and a job still running at its next tick is skipped. On SIGTERM the running job is cancelled at its next API call; progress up to the last completed chunk is kept.

### Storage

**Parquet read-modify-write.** Each write downloads the partition file, merges and deduplicates on timestamp (options: timestamp + expiry + strike + type), sorts, and re-uploads. Re-fetching is always safe. Writers never overlap (mutex + lock file), so merges cannot lose rows.

**SQLite + Litestream.** PRAGMAs (`journal_mode=WAL`, `wal_autocheckpoint=0` so Litestream controls checkpoints, `busy_timeout=5000`) are set in the connection string so every connection gets them. On the VPS, `start.sh` restores from R2 only when the local DB is missing, then runs `litestream replicate -exec "… run"`: Litestream is the main process and flushes the WAL on shutdown. `sync-interval` is 20m.

**Instrument snapshots.** Each incremental run writes the NSE+NFO instrument list to SQLite and to `instruments/snapshots/` in R2. "Latest snapshot" is tracked per exchange.

---

## Package reference

| Package | Role |
|---|---|
| `cmd/` | CLI entrypoint: commands, flags, env wiring, process lock |
| `internal/config` | Loads and validates `config.yaml`; env-only `SQLITE_PATH` / `R2_BUCKET` |
| `internal/provider` | Provider-neutral `Provider` interface, `Candle`/`Instrument`, `ErrAuth`/`ErrBadRequest` |
| `internal/provider/kite` | Kite implementation: retries, error classification, rate limiter, chromedp login |
| `internal/extractor` | Backfill, incremental, options, shared series extraction, token session, `Verify` |
| `internal/scheduler` | Cron wrapper: timezone, no-overlap, graceful stop |
| `internal/storage/parquet` | R2 keys, schemas, read-modify-write merge |
| `internal/storage/r2` | S3 client for R2: upload, download, list |
| `internal/storage/sqlite` | Migrations, instruments, checkpoints |
| `internal/e2e` | Fake Kite server and the end-to-end suite (build tag `e2e`) |
| `e2e/` | linux/amd64 release test (`run-linux.sh`) and the fake Kite command |

Swapping brokers means implementing `provider.Provider` (and `RefreshableProvider` for token refresh) and changing the wiring in `cmd/main.go`.

> **Login selectors**: Kite's login page reuses `input[id="userid"]` across steps; the TOTP field is `input[type="number"]`. If login breaks after a Kite UI change, run `document.querySelectorAll('input').forEach(i => console.log(i.id, i.type, i.maxLength))` on each step in DevTools at `https://kite.zerodha.com` and update `login.go`. `KITE_LOGIN_DEBUG=1` shows the browser; failures save `/tmp/kite-login-debug.png`.

---

## Reading the data

See `DATA.md` for schemas, key patterns, timestamp semantics and Python examples. Quick DuckDB example:

```sql
SET s3_endpoint = '<account_id>.r2.cloudflarestorage.com';
SET s3_access_key_id = '...';
SET s3_secret_access_key = '...';
SET s3_region = 'auto';
SET TimeZone = 'Asia/Kolkata';

-- RELIANCE daily candles, all years, with the IST trading date
SELECT make_timestamptz(timestamp)::DATE AS trade_date, open, high, low, close, volume
FROM read_parquet('s3://stock-data/NSE/EQ/RELIANCE/day/*.parquet')
ORDER BY trade_date;

-- NIFTY options for one contract
SELECT * FROM read_parquet('s3://stock-data/NFO/OPT/NIFTY/day/2026.parquet')
WHERE expiry = '2026-12-29' AND strike = 26000 AND option_type = 'CE';
```

---

## Testing

| Layer | Command | What it covers |
|---|---|---|
| Unit + regression | `go test ./...` | Date chunking, checkpoint rules (with regression tests for each fixed bug), options matching and retries, session refresh, verify, SQLite queries, Kite error classification against real error payloads, scheduler timezone |
| End-to-end | `E2E_S3_ENDPOINT=… go test -tags e2e ./internal/e2e/` | Real Kite client, S3 client, SQLite and headless Chrome against a fake Kite (`internal/e2e/fakekite`) and a local S3 store: backfill → downtime → catch-up with exact bar counts, rate limits, 5xx, rejected contracts, token expiry mid-run |
| Release (linux/amd64) | `./e2e/run-linux.sh` | The cross-compiled binary in an x86-64 Debian container: Chromium login, all backfills, verify, lock, cron under Litestream, SIGTERM handling, restore from replica |

`run-local.md` has setup details. CI runs all three on every push and pull request.
