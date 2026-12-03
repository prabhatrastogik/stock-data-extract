# Test-only image: a Debian amd64 host shaped like the production VPS
# (Chromium from apt, Litestream release tarball). Production uses systemd.
# LITESTREAM_VERSION must match what the VPS runs (`litestream version`).
FROM --platform=linux/amd64 debian:bookworm-slim
ARG LITESTREAM_VERSION=0.5.6
RUN apt-get update \
 && apt-get install -y --no-install-recommends chromium ca-certificates wget sqlite3 procps \
 && rm -rf /var/lib/apt/lists/*
# Release asset names changed in 0.5: litestream-0.5.x-linux-x86_64.tar.gz
# versus litestream-v0.3.x-linux-amd64.tar.gz.
RUN set -e; v="$LITESTREAM_VERSION"; \
    case "$v" in 0.3.*) f="litestream-v$v-linux-amd64.tar.gz" ;; *) f="litestream-$v-linux-x86_64.tar.gz" ;; esac; \
    wget -q "https://github.com/benbjohnson/litestream/releases/download/v$v/$f" \
 && tar -xzf "$f" -C /usr/local/bin/ litestream \
 && rm "$f" \
 && litestream version
