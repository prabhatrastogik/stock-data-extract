# Data Reference — stock-data-extract

This document describes every dataset produced by the extraction pipeline. It is written for downstream consumers: trading model builders, backtesting frameworks, and charting / analysis tools. Read it before touching the data.

---

## Storage overview

All OHLCV data lives in **Cloudflare R2** (S3-compatible object storage) as **Apache Parquet** files.

A **SQLite database** (replicated to R2 via Litestream) tracks extraction progress and holds the current instrument master. It is an operational store — not a primary data source for model building. Use the Parquet instrument snapshots for historical instrument metadata.

```
R2 bucket
├── NSE/EQ/<symbol>/day/<year>.parquet          # equity daily candles
├── NSE/EQ/<symbol>/15min/<YYYY-MM>.parquet     # equity 15-min candles
├── NFO/FUT/<symbol>/day/<year>.parquet         # futures daily candles
├── NFO/FUT/<symbol>/15min/<YYYY-MM>.parquet    # futures 15-min candles
├── NFO/OPT/<underlying>/day/<year>.parquet     # options daily candles (all strikes/expiries)
├── NFO/OPT/<underlying>/15min/<YYYY-MM>.parquet
└── instruments/snapshots/<YYYY-MM-DD>.parquet  # instrument master snapshot
```

---

## Timestamps

**All timestamps are stored as microseconds since the Unix epoch (`int64`), i.e. absolute instants.**

Kite Connect returns candle times in IST (UTC+5:30), and the stored value is that exact instant.

- Daily candle: **midnight IST** of the trading day. In UTC that is **18:30 on the previous calendar day**. For example, the candle for 2024-07-04 is stored as `2024-07-03T18:30:00Z`.
- 15-min candle: start of the bar, from 09:15 to 15:15 IST (25 bars per full session).

**Always convert to `Asia/Kolkata` before taking the date.** Truncating a daily timestamp to a UTC date gives the previous day:

```python
df["ts"] = pd.to_datetime(df["timestamp"], unit="us", utc=True).dt.tz_convert("Asia/Kolkata")
df["date"] = df["ts"].dt.date
```

---

## Dataset 1 — NSE Equity candles

### Scope

| Config field | Value |
|---|---|
| `fno_only: true` | Only NSE stocks with active F&O contracts on NFO (~180 symbols) |
| `include_indices: true` | Also includes NSE index instruments |
| `indices` | Restricts indices to this list: NIFTY 50, NIFTY BANK, INDIA VIX |
| Daily backfill from | 2004-01-01 |
| 15-min backfill from | 2020-01-01 |

With the current `config.yaml` the equity universe is:
- ~180 F&O-eligible stocks (RELIANCE, TCS, HDFCBANK, ETERNAL, …): NSE EQ symbols that are the underlying (`name`) of an NFO futures contract in the latest snapshot
- 3 NSE indices: NIFTY 50, NIFTY BANK, INDIA VIX (stored as `NIFTY-50`, `NIFTY-BANK`, `INDIA-VIX`)

Set `fno_only: false` to extract all ~2000 NSE EQ symbols.

### R2 key pattern

```
NSE/EQ/<symbol>/<interval>/<partition>.parquet
```

| Component | Values | Example |
|---|---|---|
| `<symbol>` | NSE tradingsymbol; spaces replaced with hyphens | `RELIANCE`, `NIFTY-50`, `NIFTY-BANK` |
| `<interval>` | `day` or `15min` | `day` |
| `<partition>` | Year (`YYYY`) for daily; year-month (`YYYY-MM`) for 15-min | `2024`, `2024-01` |

Examples:
```
NSE/EQ/RELIANCE/day/2024.parquet
NSE/EQ/RELIANCE/15min/2024-01.parquet
NSE/EQ/NIFTY-50/day/2024.parquet
NSE/EQ/NIFTY-50/15min/2024-01.parquet
```

### Parquet schema — `CandleRecord`

| Column | Type | Unit / Notes |
|---|---|---|
| `timestamp` | `int64` | Microseconds since Unix epoch (see [Timestamps](#timestamps)) |
| `open` | `float64` | INR |
| `high` | `float64` | INR |
| `low` | `float64` | INR |
| `close` | `float64` | INR |
| `volume` | `int64` | Number of shares traded |
| `oi` | `int64` | Open interest — **always 0 for equity and index candles** (Kite does not report OI for non-derivative instruments) |

### Deduplication and sort order

Within each file, rows are deduplicated on `timestamp` (latest write wins) and sorted ascending by `timestamp`. The pipeline performs a read-modify-write on every append, so each file is always a clean, sorted, deduplicated series.

---

## Dataset 2 — NFO Futures candles

### Scope

| Config field | Value |
|---|---|
| Exchange | NFO |
| Universe | All futures contracts listed in the latest Kite instrument snapshot |
| Daily backfill from | 2026-01-01 |

Kite only serves data for contracts that are currently listed. Expired contracts stay in R2 with whatever was collected while they were listed.

Futures contracts are identified by `instrument_type = "FUT"` in the Kite instrument dump. This includes both index futures (NIFTY, BANKNIFTY, …) and stock futures (RELIANCE, TCS, …). Each contract (e.g., RELIANCE24JULFUT, RELIANCE24AUGFUT) is stored as a **separate symbol**.

### R2 key pattern

```
NFO/FUT/<tradingsymbol>/<interval>/<partition>.parquet
```

| Component | Values | Example |
|---|---|---|
| `<tradingsymbol>` | Full Kite tradingsymbol of the contract | `RELIANCE24JULFUT`, `NIFTY24JULFUT` |
| `<interval>` | `day` (15min not currently enabled) | `day` |
| `<partition>` | Year for daily; year-month for 15-min | `2024` |

Example:
```
NFO/FUT/RELIANCE24JULFUT/day/2024.parquet
NFO/FUT/NIFTY24JULFUT/day/2024.parquet
```

### Parquet schema — `CandleRecord`

Same schema as equity (above). For futures, `oi` is **populated** and represents the open interest in number of contracts at the end of each bar.

| Column | Type | Unit / Notes |
|---|---|---|
| `timestamp` | `int64` | Microseconds since Unix epoch (see [Timestamps](#timestamps)) |
| `open` | `float64` | INR |
| `high` | `float64` | INR |
| `low` | `float64` | INR |
| `close` | `float64` | INR |
| `volume` | `int64` | Number of contracts traded |
| `oi` | `int64` | Open interest in contracts (populated for futures) |

### Important: contract-level granularity

Each file contains candles for a **single expiry contract**, not a continuous front-month series. To build a continuous futures series you must stitch contracts yourself — typically by rolling at expiry or N days before expiry. Expiry dates are available in the instruments snapshot dataset.

---

## Dataset 3 — NFO Options candles

### Scope

Options data is organised **by underlying**, not by individual contract. All strikes and expiries for a given underlying are merged into one file per time partition. This makes it efficient to load all option chain data for a single underlying at once.

| Config field | Value |
|---|---|
| Underlyings | NIFTY, BANKNIFTY, ETERNAL, ADANIENT, RELIANCE, TCS, INFY, HDFCBANK, ICICIBANK |
| Daily backfill from | 2026-01-01 |

Contracts are matched on the Kite `name` field, which for NFO derivatives is exactly the underlying symbol. `NIFTY` collects every CE and PE whose `name` is `NIFTY`; NIFTYNXT50 contracts (whose tradingsymbols also start with "NIFTY") are not included.

As with futures, only contracts listed at extraction time can be fetched. History starts from when a contract's data was first collected.

> Data written before December 2026 matched by tradingsymbol prefix, so `NFO/OPT/NIFTY/` files from that period may contain NIFTYNXT50 rows (strikes far above NIFTY's range), unless the files were deleted and rebuilt (see vps-deploy.md, "Upgrading an existing deployment").

### R2 key pattern

```
NFO/OPT/<underlying>/<interval>/<partition>.parquet
```

Examples:
```
NFO/OPT/NIFTY/day/2024.parquet
NFO/OPT/BANKNIFTY/day/2024.parquet
NFO/OPT/RELIANCE/day/2024.parquet
```

### Parquet schema — `OptionCandleRecord`

| Column | Type | Unit / Notes |
|---|---|---|
| `timestamp` | `int64` | Microseconds since Unix epoch (see [Timestamps](#timestamps)) |
| `expiry` | `string` | `"YYYY-MM-DD"` — expiry date of this contract |
| `strike` | `float64` | Strike price in INR |
| `option_type` | `string` | `"CE"` (call) or `"PE"` (put) |
| `open` | `float64` | INR |
| `high` | `float64` | INR |
| `low` | `float64` | INR |
| `close` | `float64` | INR |
| `volume` | `int64` | Contracts traded |
| `oi` | `int64` | Open interest in contracts |

### Deduplication key

Within each file, rows are deduplicated on the composite key `(timestamp, expiry, strike, option_type)`. Sort order: `timestamp` → `expiry` → `strike` → `option_type`.

### Querying a specific expiry

When reading options data, filter on `expiry` to isolate a single contract series. For example, to get the NIFTY weekly expiry for 2024-07-25:

```python
df = pd.read_parquet("NFO/OPT/NIFTY/day/2024.parquet")
df = df[df["expiry"] == "2024-07-25"]
```

### Checkpoint granularity

The extraction checkpoint for options tracks progress **per underlying per interval** (not per contract). A contract that fails with a transient error gets a second attempt within the run. If it still fails, the data for the other contracts is written but the checkpoint is not advanced, and the period is re-fetched on the next run. Contracts Kite rejects outright (HTTP 400) are skipped and do not block the checkpoint. Writes are idempotent (dedup on write), so re-fetching is safe.

---

## Dataset 4 — Instrument master snapshots

A snapshot of the instrument list for every configured exchange (NSE and NFO) is written on each incremental run, i.e. each trading morning. This is a **full overwrite** (not append-merge): each file is the complete list as of that date. Backfills do not write snapshots.

### R2 key pattern

```
instruments/snapshots/<YYYY-MM-DD>.parquet
```

Example:
```
instruments/snapshots/2024-07-04.parquet
```

### Parquet schema — `InstrumentRecord`

| Column | Type | Notes |
|---|---|---|
| `instrument_token` | `int64` | Kite's unique integer token; used to request historical data |
| `exchange_token` | `int64` | Exchange-level token (subset of instrument_token) |
| `tradingsymbol` | `string` | Symbol as shown on the exchange |
| `name` | `string` | For futures/options: underlying symbol (e.g. `"RELIANCE"`). For equity: company name or blank. **Do not use `name` to identify underlyings for equity instruments** — use `tradingsymbol`. |
| `exchange` | `string` | `"NSE"` or `"NFO"` (the configured exchanges) |
| `instrument_type` | `string` | `"EQ"`, `"FUT"`, `"CE"`, `"PE"` (see note below) |
| `segment` | `string` | `"NSE"`, `"NFO-FUT"`, `"NFO-OPT"`, `"INDICES"`, … |
| `expiry` | `string` | `"YYYY-MM-DD"` for derivatives; `""` for equity and indices |
| `strike` | `float64` | Strike price for options; `0` for non-options |
| `lot_size` | `int64` | Contract lot size; `1` for equity |
| `tick_size` | `float64` | Minimum price movement in INR |

### Critical: NSE index instruments

Kite stores NSE index instruments (NIFTY 50, NIFTY BANK, INDIA VIX, etc.) with:
- `instrument_type = "EQ"` — **not** `"INDICES"`
- `segment = "INDICES"` — this is the correct field to identify them

Filtering by `instrument_type = "INDICES"` returns nothing for NSE indices. Always filter by `segment = "INDICES"` to identify index instruments.

### Using the snapshot for backtesting

Use the snapshot to resolve instrument tokens (needed to call Kite API), look up lot sizes for position sizing, and identify all strikes/expiries available on a given date. Always use the snapshot whose date is closest to (but not after) the date you are backtesting — the instrument universe changes over time.

---

## SQLite tracking database

The SQLite file (`$SQLITE_PATH`, default `./data/stock.db`) is replicated to R2 by Litestream. It is the operational store for extraction progress tracking and the live instrument cache. It is **not** the primary source for historical analysis — use Parquet for that.

### Tables

#### `instruments`

Mirrors the Parquet snapshots in queryable form. Snapshots older than `instruments_retention_days` (default 365) are pruned after each incremental run; R2 keeps all of them. The latest snapshot is tracked per exchange: `snapshot_date = (SELECT MAX(snapshot_date) FROM instruments WHERE exchange = ?)`.

```sql
CREATE TABLE instruments (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    snapshot_date     TEXT NOT NULL,          -- 'YYYY-MM-DD'
    instrument_token  INTEGER NOT NULL,
    exchange_token    INTEGER NOT NULL DEFAULT 0,
    exchange          TEXT NOT NULL,
    tradingsymbol     TEXT NOT NULL,
    name              TEXT NOT NULL DEFAULT '',
    instrument_type   TEXT NOT NULL,
    segment           TEXT NOT NULL DEFAULT '',
    expiry            TEXT NOT NULL DEFAULT '',
    strike            REAL NOT NULL DEFAULT 0,
    lot_size          INTEGER NOT NULL DEFAULT 1,
    tick_size         REAL NOT NULL DEFAULT 0.05,
    UNIQUE(snapshot_date, instrument_token)
);
```

Indexes:
- `(snapshot_date, exchange, instrument_type)` — fast lookup by exchange and type
- `(snapshot_date, name)` — fast lookup of all contracts for a given underlying
- `(exchange, snapshot_date)` — latest snapshot per exchange

#### `extraction_state`

Tracks extraction progress per series. **Invariant:** every trading day from `backfill_from` up to `last_date` has been fetched and written. Every writer upholds it: a chunk that fails stops the series, and the incremental run only advances a checkpoint after fetching every day since it. A series that has never been backfilled has no row; the incremental run still stores yesterday's candles for it but leaves the checkpoint to the backfill. `stock-data-extract verify` checks the invariant against the data in R2.

```sql
CREATE TABLE extraction_state (
    exchange     TEXT NOT NULL,
    symbol       TEXT NOT NULL,   -- tradingsymbol (sanitized: spaces → hyphens)
    interval     TEXT NOT NULL,   -- 'day' or '15min'
    last_date    TEXT NOT NULL,   -- 'YYYY-MM-DD'
    updated_at   TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (exchange, symbol, interval)
);
```

#### `options_extraction_state`

Same purpose as `extraction_state` but keyed by underlying (not individual contract).

```sql
CREATE TABLE options_extraction_state (
    underlying  TEXT NOT NULL,   -- e.g. 'NIFTY', 'RELIANCE'
    interval    TEXT NOT NULL,
    last_date   TEXT NOT NULL,   -- 'YYYY-MM-DD'
    updated_at  TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (underlying, interval)
);
```

---

## Coverage summary

| Dataset | R2 prefix | Interval | From | Universe |
|---|---|---|---|---|
| NSE Equity | `NSE/EQ/` | `day` | 2004-01-01 | ~180 F&O stocks + NSE indices |
| NSE Equity | `NSE/EQ/` | `15min` | 2020-01-01 | ~180 F&O stocks + NSE indices |
| NFO Futures | `NFO/FUT/` | `day` | 2026-01-01 | NFO FUT contracts listed at extraction time |
| NFO Options | `NFO/OPT/` | `day` | 2026-01-01 | 9 configured underlyings, listed contracts |
| Instrument snapshots | `instruments/snapshots/` | daily file | First run date | All NSE + NFO instruments |

> Coverage starts from the backfill dates above but a symbol only has data from the date it started trading. Newly listed stocks and new contract series will have data from their listing date, not from the backfill start.

---

## Reading data — practical examples

### Python (pandas + pyarrow)

```python
import boto3
import pyarrow.parquet as papq
import io

# Configure R2 as S3-compatible endpoint
s3 = boto3.client(
    "s3",
    endpoint_url=f"https://{R2_ACCOUNT_ID}.r2.cloudflarestorage.com",
    aws_access_key_id=R2_ACCESS_KEY_ID,
    aws_secret_access_key=R2_SECRET_ACCESS_KEY,
)

def read_parquet(key: str):
    obj = s3.get_object(Bucket=BUCKET, Key=key)
    return papq.read_table(io.BytesIO(obj["Body"].read())).to_pandas()

# Equity daily for RELIANCE, full year 2024
df = read_parquet("NSE/EQ/RELIANCE/day/2024.parquet")
# Columns: timestamp (int64 µs since epoch), open, high, low, close, volume, oi

# Convert timestamp to IST datetime
import pandas as pd
df["datetime"] = pd.to_datetime(df["timestamp"], unit="us", utc=True).dt.tz_convert("Asia/Kolkata")

# NIFTY index daily
nifty = read_parquet("NSE/EQ/NIFTY-50/day/2024.parquet")

# NIFTY options for 2024 — all strikes and expiries in one file
opts = read_parquet("NFO/OPT/NIFTY/day/2024.parquet")
# Filter to a specific expiry
weekly = opts[opts["expiry"] == "2024-07-25"]
# Filter to ATM call
atm_call = weekly[(weekly["strike"] == 24000.0) & (weekly["option_type"] == "CE")]
```

### Listing available files

```python
# List all equity symbols
paginator = s3.get_paginator("list_objects_v2")
symbols = set()
for page in paginator.paginate(Bucket=BUCKET, Prefix="NSE/EQ/", Delimiter="/"):
    for prefix in page.get("CommonPrefixes", []):
        symbol = prefix["Prefix"].split("/")[2]
        symbols.add(symbol)

# List all futures contracts
contracts = set()
for page in paginator.paginate(Bucket=BUCKET, Prefix="NFO/FUT/", Delimiter="/"):
    for prefix in page.get("CommonPrefixes", []):
        contracts.add(prefix["Prefix"].split("/")[2])
```

### Loading multiple partitions

```python
def load_equity_range(symbol: str, interval: str, start: str, end: str):
    """Load equity candles across multiple year (daily) or month (15min) partitions."""
    import pandas as pd
    from dateutil.relativedelta import relativedelta

    frames = []
    cursor = pd.Timestamp(start)
    end_ts = pd.Timestamp(end)

    while cursor <= end_ts:
        if interval == "day":
            key = f"NSE/EQ/{symbol}/day/{cursor.year}.parquet"
            cursor += relativedelta(years=1)
        else:
            key = f"NSE/EQ/{symbol}/15min/{cursor.strftime('%Y-%m')}.parquet"
            cursor += relativedelta(months=1)
        try:
            frames.append(read_parquet(key))
        except s3.exceptions.NoSuchKey:
            pass

    if not frames:
        return pd.DataFrame()

    df = pd.concat(frames).drop_duplicates("timestamp").sort_values("timestamp")
    # Trim to the requested IST dates (daily candles sit at 00:00 IST = 18:30 UTC the day before)
    from_us = int(pd.Timestamp(start, tz="Asia/Kolkata").timestamp() * 1e6)
    to_us   = int(pd.Timestamp(end, tz="Asia/Kolkata").replace(hour=23, minute=59, second=59).timestamp() * 1e6)
    return df[(df["timestamp"] >= from_us) & (df["timestamp"] <= to_us)].reset_index(drop=True)
```

---

## Design decisions relevant to consumers

### Partitioning strategy

- **Daily data → partitioned by year.** A single `2024.parquet` file contains every trading day of 2024 for one symbol. This keeps file count low while allowing efficient yearly loads.
- **15-min data → partitioned by month.** Each `YYYY-MM.parquet` file has ~21 trading days × 25 bars ≈ 525 rows. Requests use 60-day chunks (`kite.chunk_days`), well inside Kite's 200-day limit for 15-minute data.

### Idempotent writes

Every append operation is a **read-modify-write**: the pipeline downloads the existing Parquet file, merges new rows (deduplicating on the natural key), re-sorts, and uploads. This means:

1. Re-running the pipeline over the same date range is safe — no duplicate rows.
2. An interrupted write does not corrupt existing data (R2 upload is atomic).
3. Writers never overlap: the scheduler runs one job at a time, and a lock file stops a second process from starting against the same database. (Two writers merging into the same file at once could lose rows.)

### Futures: individual contracts, not continuous series

Each futures file is for one named contract (e.g., `RELIANCE24JULFUT`). There is no pre-built continuous/rollover series. For strategy backtesting you will need to:
- Load all contracts for an underlying by listing `NFO/FUT/` keys that match a prefix (e.g., all keys starting with `RELIANCE`)
- Build a rollover series using expiry dates from the instruments snapshot

### Symbol sanitization

NSE index tradingsymbols in Kite contain spaces (`"NIFTY 50"`, `"NIFTY BANK"`). These are normalised to hyphens in all R2 keys and SQLite checkpoint keys:

| Kite tradingsymbol | R2 key uses |
|---|---|
| `NIFTY 50` | `NIFTY-50` |
| `NIFTY BANK` | `NIFTY-BANK` |
| `NIFTY NEXT 50` | `NIFTY-NEXT-50` |

Regular equity symbols (e.g., `RELIANCE`, `TCS`) contain no spaces and are stored as-is.

### OI field semantics

| Dataset | `oi` field |
|---|---|
| NSE Equity (stocks) | Always `0` — Kite does not provide OI for equity |
| NSE Index instruments | Always `0` |
| NFO Futures | Populated — open interest in number of contracts |
| NFO Options | Populated — open interest in number of contracts |
