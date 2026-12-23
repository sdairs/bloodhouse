#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_DIR="$ROOT/oracle/bin"
OUT="$BIN_DIR/clickhouse"

mkdir -p "$BIN_DIR"

if [ -x "$OUT" ]; then
    echo "clickhouse oracle already present at $OUT: $("$OUT" local -q 'SELECT version()')"
    exit 0
fi

PLATFORM="$(uname -sm)"
case "$PLATFORM" in
    "Linux aarch64") URL="https://builds.clickhouse.com/master/aarch64/clickhouse" ;;
    "Linux x86_64")  URL="https://builds.clickhouse.com/master/amd64/clickhouse" ;;
    *) echo "Unsupported platform: $PLATFORM" >&2; exit 1 ;;
esac

echo "Downloading prebuilt ClickHouse binary from $URL ..."
TMP="$(mktemp "$BIN_DIR/clickhouse.XXXXXX")"
trap 'rm -f "$TMP"' EXIT
curl -fSL --retry 3 "$URL" -o "$TMP"
chmod +x "$TMP"
mv "$TMP" "$OUT"
echo "Installed ClickHouse: $("$OUT" local -q 'SELECT version()')"
