#!/usr/bin/env bash
# End-to-end test of the linux/amd64 release binary, run from a Mac or Linux
# host with Docker. Cross-compiles the binary and the fake Kite server, starts
# a local S3-compatible store, then runs e2e/in-container.sh inside an amd64
# Debian container with Chromium and Litestream.
set -euo pipefail
cd "$(dirname "$0")/.."

BUILD=e2e/.build
rm -rf "$BUILD" && mkdir -p "$BUILD"

echo "[e2e] cross-compiling for linux/amd64"
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o "$BUILD/stock-data-extract" ./cmd/
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o "$BUILD/fakekite" ./e2e/fakekite/
cp start.sh litestream.yml e2e/in-container.sh "$BUILD/"

echo "[e2e] starting S3 store"
docker network create sde-e2e >/dev/null 2>&1 || true
docker rm -f sde-s3 >/dev/null 2>&1 || true
docker run -d --name sde-s3 --network sde-e2e chrislusf/seaweedfs:latest \
  server -s3 -dir=/data -master.volumeSizeLimitMB=16 -volume.max=100 >/dev/null
trap 'docker rm -f sde-s3 >/dev/null 2>&1 || true' EXIT

echo "[e2e] building test image"
LITESTREAM_VERSION="${LITESTREAM_VERSION:-0.5.6}" # override to match the VPS
echo "[e2e] litestream $LITESTREAM_VERSION"
docker build -q --platform linux/amd64 --build-arg LITESTREAM_VERSION="$LITESTREAM_VERSION" -t sde-e2e-linux e2e/ >/dev/null

echo "[e2e] running in linux/amd64 container"
docker run --rm --platform linux/amd64 --network sde-e2e \
  -v "$PWD/$BUILD:/release:ro" \
  sde-e2e-linux bash /release/in-container.sh
