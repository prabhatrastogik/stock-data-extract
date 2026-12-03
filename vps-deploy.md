# VPS Deployment Guide (AWS Lightsail)

Deploy `stock-data-extract` on an AWS Lightsail Linux instance under systemd. The binary is statically compiled (timezone data included); only Litestream and Chrome/Chromium need to be installed on the host.

Supported Lightsail blueprints (OS only, x86-64):
- **Ubuntu 24.04 / 22.04 LTS**: log in as `ubuntu`
- **Debian 12**: log in as `admin`. This matches the e2e test container.

The commands below use `ubuntu@`; on Debian use `admin@`. Both users have passwordless `sudo`.

**Choosing the plan:**
- **Network type: dual-stack (IPv4 + IPv6).** Do not pick an IPv6-only plan: GitHub release downloads (Litestream) do not work over IPv6.
- **Memory: 1 GB or more.** Headless Chrome needs a few hundred MB during the daily login. On a 512 MB plan, add swap (Step 2).
- **Region:** `ap-south-1` (Mumbai) is closest to Kite.

---

## Overview

```
/opt/stock-data-extract/
├── stock-data-extract   ← compiled binary (linux/amd64)
├── config.yaml
├── litestream.yml
├── start.sh             ← systemd ExecStart; finds the files above relative to itself
├── ops-env.sh           ← helper for running commands manually (Step 7)
└── .env                 ← secrets (chmod 600)

/data/
├── stock.db             ← SQLite (replicated to R2 by Litestream)
├── stock.db.lock        ← held by whichever stock-data-extract process is running
└── kite-token.json      ← today's Kite access token, shared by all commands (mode 600; not replicated)
```

A dedicated `stock` user runs the service. systemd starts it on boot and restarts it on crash.

Only **one** `stock-data-extract` process can use the database at a time. A second one (for example a manual `backfill` while the service is running) exits immediately with `another stock-data-extract process is using /data/stock.db (stop the service first)`. `verify` is read-only and can run alongside the service.

Lightsail's firewall only filters **inbound** traffic and allows all outbound traffic. The service only makes outbound HTTPS connections (Kite API, Cloudflare R2), so the default rule (SSH 22 only) is all it needs. You can remove the default HTTP 80 rule.

---

## Step 1 — Build the Linux binary on your Mac

```bash
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o stock-data-extract ./cmd/
file stock-data-extract   # must say: ELF 64-bit LSB executable, x86-64, ... statically linked
```

This writes `./stock-data-extract` in the repo root (gitignored). A Mach-O file there is a local Mac build and will not run on the server. Always rebuild with the command above before deploying.

Before deploying, run the end-to-end test in an x86-64 Debian container (needs Docker Desktop). It builds the binary from the same source with the same flags and exercises it with `start.sh`, Litestream and Chromium:

```bash
./e2e/run-linux.sh      # ends with: ALL LINUX E2E CHECKS PASSED
```

---

## Step 2 — Prepare the instance

SSH in with the Lightsail key (download it from *Account → SSH keys*):

```bash
ssh -i ~/.ssh/LightsailDefaultKey-ap-south-1.pem ubuntu@<instance-public-ip>
```

Install base packages and create the app user and directories:

```bash
sudo apt-get update
sudo apt-get install -y wget ca-certificates tmux sqlite3

sudo useradd --system --shell /usr/sbin/nologin --home-dir /opt/stock-data-extract stock
sudo mkdir -p /opt/stock-data-extract /data
sudo chown stock:stock /opt/stock-data-extract /data
sudo chmod 750 /opt/stock-data-extract /data
```

Optional. On a 512 MB plan, add 1 GB of swap so Chrome is not OOM-killed:

```bash
sudo fallocate -l 1G /swapfile && sudo chmod 600 /swapfile
sudo mkswap /swapfile && sudo swapon /swapfile
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
```

---

## Step 3 — Install Litestream

```bash
cd /tmp
wget -q https://github.com/benbjohnson/litestream/releases/download/v0.5.6/litestream-0.5.6-linux-x86_64.tar.gz
sudo tar -xzf litestream-0.5.6-linux-x86_64.tar.gz -C /usr/local/bin/ litestream
rm litestream-0.5.6-linux-x86_64.tar.gz

litestream version   # verify: 0.5.6
```

Use exactly this version: `litestream.yml` uses 0.5 keys, and `./e2e/run-linux.sh` tests against 0.5.6 by default. To upgrade Litestream later, run `LITESTREAM_VERSION=<new> ./e2e/run-linux.sh` first, then change the default in `e2e/Dockerfile` and `e2e/run-linux.sh`.

R2 sometimes answers Litestream's cleanup of old backup files with `retention enforcement failed … 429 … Reduce your concurrent request rate`. That is R2 throttling bulk deletes. Litestream retries on later cycles, and backups are unaffected. If the same `delete batch of N objects` keeps failing for days, old files are piling up in R2; investigate then.

---

## Step 4 — Install Chrome

Chrome is required for automated Kite token refresh.

> **Ubuntu: do NOT use `apt install chromium-browser`.** That package only installs a Snap. Use Google Chrome's `.deb` below.

```bash
# Ubuntu: Google Chrome from Google's .deb
cd /tmp
wget -q https://dl.google.com/linux/direct/google-chrome-stable_current_amd64.deb
sudo apt-get install -y ./google-chrome-stable_current_amd64.deb
rm google-chrome-stable_current_amd64.deb
google-chrome-stable --version

# Debian 12 alternative: native Chromium .deb (what the e2e test uses)
sudo apt-get install -y chromium
chromium --version
```

The `.deb` adds Google's apt repository, so `apt upgrade` keeps Chrome up to date.

---

## Step 5 — Copy files to the instance

`/opt/stock-data-extract` is only writable by `stock`. Copy the files to a staging directory, then install them as `stock`:

```bash
# From your Mac (repo root)
KEY=~/.ssh/LightsailDefaultKey-ap-south-1.pem
HOST=ubuntu@<instance-public-ip>
ssh -i "$KEY" "$HOST" 'mkdir -p /tmp/sde'
scp -i "$KEY" stock-data-extract config.yaml litestream.yml start.sh "$HOST":/tmp/sde/
```

```bash
# On the instance
cd /tmp/sde
sudo install -o stock -g stock -m 755 stock-data-extract start.sh /opt/stock-data-extract/
sudo install -o stock -g stock -m 644 config.yaml litestream.yml /opt/stock-data-extract/
rm -rf /tmp/sde
```

---

## Step 6 — Create the `.env` file

```bash
sudo tee /opt/stock-data-extract/.env > /dev/null << 'EOF'
KITE_API_KEY=your_api_key
KITE_API_SECRET=your_api_secret
KITE_USER_ID=your_zerodha_user_id
KITE_PASSWORD=your_zerodha_password
KITE_TOTP_SECRET=your_totp_base32_secret

R2_ACCOUNT_ID=your_cloudflare_account_id
R2_ACCESS_KEY_ID=your_r2_access_key_id
R2_SECRET_ACCESS_KEY=your_r2_secret_access_key
R2_BUCKET=stock-data

SQLITE_PATH=/data/stock.db
LITESTREAM_BACKUP_PATH=sqlite-backup/stock.db
EOF

sudo chown stock:stock /opt/stock-data-extract/.env
sudo chmod 600 /opt/stock-data-extract/.env
```

Do not quote values or add spaces around `=`. systemd's `EnvironmentFile` and the shell both read this file.

`CONFIG_PATH` and `LITESTREAM_CONFIG` default to the files next to `start.sh`. Set them only to use different files.

---

## Step 7 — Create the manual-run helper

Manual commands (`backfill`, `incremental`) need the same environment as the service, plus Litestream replicating while they write:

```bash
sudo tee /opt/stock-data-extract/ops-env.sh > /dev/null << 'EOF'
# Source this file: loads .env and starts Litestream replication for this shell.
set -a; . /opt/stock-data-extract/.env; set +a
litestream replicate -config /opt/stock-data-extract/litestream.yml &
LITESTREAM_PID=$!
trap 'kill $LITESTREAM_PID; wait $LITESTREAM_PID' EXIT
EOF
sudo chown stock:stock /opt/stock-data-extract/ops-env.sh
```

When the shell exits, the trap stops Litestream, which flushes the remaining WAL to R2 first.

---

## Step 8 — Create the systemd unit file

```bash
sudo tee /etc/systemd/system/stock-data-extract.service > /dev/null << 'EOF'
[Unit]
Description=stock-data-extract — Zerodha historical data pipeline
Documentation=https://github.com/prabhatrastogik/stock-data-extract
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=stock
Group=stock
WorkingDirectory=/opt/stock-data-extract
EnvironmentFile=/opt/stock-data-extract/.env

# start.sh restores SQLite from R2 only if /data/stock.db is missing, then runs
#   litestream replicate -exec "/opt/stock-data-extract/stock-data-extract run"
# Litestream is the main process. On stop, it forwards SIGTERM to the binary,
# which cancels any running job at its next API call (progress up to the last
# completed chunk is checkpointed), then Litestream flushes the WAL to R2.
ExecStart=/opt/stock-data-extract/start.sh
TimeoutStopSec=120

# The scheduler only exits on a signal or a startup error (bad config, missing
# env var, another process holding the lock). Restart covers crashes.
Restart=on-failure
RestartSec=30

PrivateTmp=true
NoNewPrivileges=true

StandardOutput=journal
StandardError=journal
SyslogIdentifier=stock-data-extract

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
```

Do not start it yet.

---

## Step 9 — Run the initial backfill (new deployments)

Run the backfills **before** starting the service. Start `tmux` as your login user so the session survives SSH disconnects, then switch to `stock` inside it:

```bash
tmux new -s backfill
sudo -u stock -H bash
cd /opt/stock-data-extract
source ./ops-env.sh
```

```bash
./stock-data-extract backfill --type equity  --interval day
./stock-data-extract backfill --type equity  --interval 15min
./stock-data-extract backfill --type futures --interval day
./stock-data-extract backfill --type options --interval day
./stock-data-extract verify          # must print no problems and exit 0
exit                                 # leaves the stock shell; Litestream flushes to R2

# Ctrl-B D detaches from tmux; reattach with: tmux attach -t backfill
```

Each backfill is resumable: rerun the same command after an interruption. A command exits non-zero if any series could not be completed. Rerunning it retries exactly those series.

---

## Step 10 — Enable and start the service

```bash
sudo systemctl enable --now stock-data-extract

systemctl status stock-data-extract
journalctl -u stock-data-extract -f
```

Expected startup log:
```
Restoring SQLite from replica if no local database...
... msg="database already exists, skipping"
... msg="replicating to" name=s3 type=s3 sync-interval=20m0s ...
Scheduler started (Asia/Kolkata). Incremental: "0 8 * * 2-6"  Backfill: "0 10 * * 6"
```

Nothing is fetched at startup. The incremental job runs Tue–Sat at 08:00 IST and the catch-up backfill on Saturday at 10:00 IST. Lightsail instances run in UTC; the schedules are IST regardless.

`enable` also starts the service after a reboot, including the reboots Lightsail does for host maintenance.

---

## Updating the binary

Linux refuses to overwrite a running executable (`Text file busy`), so stage the new files and swap them in while the service is stopped:

```bash
# Mac: build, test, upload to staging
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o stock-data-extract ./cmd/
./e2e/run-linux.sh
ssh -i "$KEY" "$HOST" 'mkdir -p /tmp/sde'
scp -i "$KEY" stock-data-extract config.yaml "$HOST":/tmp/sde/
```

```bash
# Instance
sudo systemctl stop stock-data-extract
sudo install -o stock -g stock -m 755 /tmp/sde/stock-data-extract /opt/stock-data-extract/
sudo install -o stock -g stock -m 644 /tmp/sde/config.yaml /opt/stock-data-extract/
rm -rf /tmp/sde
sudo systemctl start stock-data-extract
```

Stopping cancels a running job; progress up to the last completed chunk is checkpointed and the next run resumes from it.

The local SQLite on `/data` is kept across restarts. It is only restored from R2 if the file is missing, e.g. on a new instance. To restore on purpose: stop the service, `sudo rm /data/stock.db*`, start the service.

---

## Upgrading an existing deployment (and repairing its data)

Releases before December 2026 had bugs that left permanent gaps:
- a day missed by the incremental run was never refetched;
- history was never backfilled if the scheduler ran before the backfill;
- 15-minute data skipped the last day of every month;
- NIFTY options files also contained NIFTYNXT50 contracts.

The new code cannot create these gaps, but existing data has to be repaired once.

1. **Stop the service and deploy.** Deploy the new binary, `config.yaml` and `start.sh` (Step 5), plus `ops-env.sh` (Step 7) if you don't have it. The new `config.yaml` writes cron schedules in IST with `cron.timezone: "Asia/Kolkata"`; the old one used UTC times. Deploy both together.

2. **See the damage** (read-only). In tmux as in Step 9 (`sudo -u stock -H bash`, `cd /opt/stock-data-extract`, `source ./ops-env.sh`):
   ```bash
   ./stock-data-extract verify > verify-before.txt; tail verify-before.txt
   ```
   Each line names a series, its missing trading days and whether its history starts late.

3. **Re-fetch everything from `backfill_from`.** Writes are idempotent (deduplicated on timestamp), so re-fetching is safe. It is also the only way to fix the month-end 15-minute gaps and the NIFTY options files. In the same shell, with the service still stopped:
   ```bash
   ./stock-data-extract backfill --type equity  --interval day   --from-start
   ./stock-data-extract backfill --type equity  --interval 15min --from-start
   ./stock-data-extract backfill --type futures --interval day   --from-start
   ./stock-data-extract backfill --type options --interval day   --from-start
   ```
   At 3 requests/second this takes roughly 2–3 hours with the default config. The 15-minute equity run is the longest. If interrupted, rerun the same command **without** `--from-start`: it resumes from the checkpoint it reached.

   The NIFTY options files still contain the NIFTYNXT50 rows written by the old code. To remove them, delete `NFO/OPT/NIFTY/` in R2 before running the options command.

4. **Confirm** that `./stock-data-extract verify` exits 0, `exit` the stock shell, then `sudo systemctl start stock-data-extract`.

---

## Running commands manually

Writing commands (`incremental`, `backfill`) need the service stopped (the lock enforces this):

```bash
sudo systemctl stop stock-data-extract
sudo -u stock -H bash -c 'cd /opt/stock-data-extract && . ./ops-env.sh && ./stock-data-extract incremental'
sudo systemctl start stock-data-extract
```

`incremental` fetches every day from each series' checkpoint up to the last trading day, so running it after downtime fills the gap.

`verify` is read-only and can run while the service is up:

```bash
sudo -u stock -H bash -c 'set -a; . /opt/stock-data-extract/.env; set +a; cd /opt/stock-data-extract && ./stock-data-extract verify'
```

---

## Managing the service

```bash
systemctl status stock-data-extract
journalctl -u stock-data-extract -n 100     # last 100 lines
journalctl -u stock-data-extract -f         # follow
sudo systemctl restart stock-data-extract   # e.g. after a config change
sudo systemctl stop stock-data-extract      # cancels a running job; progress is checkpointed
```

A run that could not complete some series logs `N of M series incomplete`. Those series are retried on the next run. If they keep failing, run `verify`.

---

## SQLite backup and recovery

Litestream ships WAL changes to R2 every `sync-interval` (20 minutes in `litestream.yml`) and on clean shutdown. If the instance is lost, up to 20 minutes of checkpoint updates can be lost. The data in R2 is not affected: on the new instance the affected chunks are simply fetched again. To move to a new instance, repeat Steps 2–8 and Step 10. `start.sh` restores the database from R2 on first start, so skip the backfill.

Lightsail snapshots are optional. R2 already holds both the data and the SQLite replica.

Never point a second machine (for example `./run-local.sh` on your Mac) at the production bucket and `LITESTREAM_BACKUP_PATH` while the service runs. The two Litestream writers would corrupt the replica.

---

## Manual token refresh

If auto-refresh stops working (Kite UI change, TOTP secret rotated, etc.):

```bash
sudo -u stock -H bash -c 'set -a; . /opt/stock-data-extract/.env; set +a; /opt/stock-data-extract/stock-data-extract token-refresh'
```

A successful `token-refresh` writes the token to `/data/kite-token.json`. The service and every manual command on this host pick it up automatically until 06:00 IST, so nothing needs editing or restarting.

On failure a screenshot is written to `/tmp/kite-login-debug.png`. When the failure happens inside the service, that file is in the service's private `/tmp`, which only exists while the service runs. Use the manual command above to get a screenshot you can copy off with `scp`.

### How often it logs in

Kite tokens are valid until 06:00 IST the next morning. The first command after 06:00 logs in once and caches the token in `/data/kite-token.json`. Every later command and service restart that day reuses it. A new login happens only when the cached token is from before the last 06:00 IST, or when Kite rejects it, which re-caches the new one. Expect one browser login per day, normally from the 08:00 IST incremental run. The log shows `using cached Kite access token` when the cache is used.
