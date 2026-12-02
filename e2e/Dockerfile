# Test-only image: a Debian amd64 host shaped like the production VPS
# (Chromium from apt, Litestream release tarball). Production uses systemd.
FROM --platform=linux/amd64 debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends chromium ca-certificates wget sqlite3 procps \
 && rm -rf /var/lib/apt/lists/*
RUN wget -q https://github.com/benbjohnson/litestream/releases/download/v0.3.13/litestream-v0.3.13-linux-amd64.tar.gz \
 && tar -xzf litestream-v0.3.13-linux-amd64.tar.gz -C /usr/local/bin/ \
 && rm litestream-v0.3.13-linux-amd64.tar.gz
