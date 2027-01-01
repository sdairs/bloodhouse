#!/usr/bin/env bash
# Benchmark ClickBench 100M queries on byte-for-byte identical ClickHouse parts
# attached to BOTH ClickHouse and BloodHouse via btrfs reflink.
#
# Safety: ~/data/clickbench/ch_100m_db and ~/data/clickbench/bh_100m_db are
# treated as strictly read-only. All scratch databases live under --remote-dir.
set -euo pipefail

export TZ=UTC

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

REMOTE="rust-worker"
LOCAL_MODE=0
REMOTE_DIR_OVERRIDE=""
CODEC="zstd_t64"
ENGINE="local"
MODE="gate"
QUERIES="all"
SPILL_SUBSET_QUERIES="8,9,12,13,14,15,16,17,18,28,32,33,34"
TIMEOUT="600"
RUNS="3"
BH_PORT="18124"
CH_PORT="18125"
CH_TCP_PORT="19125"
CH_INTERSERVER_PORT="19126"
WARMUP_QUERIES=""
SKIP_BUILD=0
SKIP_CH=0
REFRESH_CH=0
NO_CH_BASELINE=0
REUSE_DB=0
SKIP_CHECK_TABLE=0
REBUILD_LZ4_PARTS=0
LTO_MODE="thin"
OPT_LEVEL="3"
SUT_ARGS=""
OUT_DIR=""
STAGE_START_EPOCH="$(date +%s)"

usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Options:
  --remote HOST       SSH host (default: ${REMOTE}; auto-local when already on HOST)
  --local             Run directly on this host without SSH/rsync
  --remote-dir PATH   Work/build dir (default: \$HOME/builds/bloodhouse/p5_w5a)
  --codec CODEC       zstd_t64 (from ch_100m_db) or lz4 (default: zstd_t64)
  --engine ENGINE     local (fresh CLI process) or server (persistent HTTP, 0ms startup) (default: ${ENGINE})
  --server            Shorthand for --engine server
  --mode MODE         gate, inmem, spill, spill-subset, or both (default: gate)
  --queries SPEC      Query indices for run_clickbench.py (default: all)
  --warmup-queries S  Optional comma-separated warmup query indices (server engine)
  --timeout SECS      Per-query timeout in seconds (default: ${TIMEOUT})
  --runs N            Number of hot runs per engine/mode (default: ${RUNS})
  --bh-port PORT      Preferred BloodHouse HTTP port (default: ${BH_PORT}; auto-fallback if busy)
  --ch-port PORT      Preferred ClickHouse HTTP port (default: ${CH_PORT}; auto-fallback if busy)
  --ch-tcp-port PORT  Preferred ClickHouse TCP port (default: ${CH_TCP_PORT}; auto-fallback if busy)
  --ch-interserver-port PORT  Preferred ClickHouse interserver port (default: ${CH_INTERSERVER_PORT})
  --skip-build        Reuse existing bloodhouse binary (local mode checks dist/bloodhouse-server)
  --refresh-ch        Run ClickHouse live even if the baseline version matches
  --skip-ch           Skip live ClickHouse timing (still show cached baseline)
  --no-ch-baseline    Do not show a cached ClickHouse baseline
  --reuse-db          Reuse existing valid BH/CH scratch DBs
  --skip-check-table  Skip CHECK TABLE hits on fresh BloodHouse setup
  --rebuild-lz4-parts Force rebuilding shared prepared LZ4 source parts
  --lto MODE          Blood LTO mode: off, thin, or full (default: ${LTO_MODE})
  --opt LEVEL         Blood optimizer level (default: ${OPT_LEVEL})
  --sut-args ARGS     Extra bloodhouse-local / bloodhouse-server args appended to mode args
  --out-dir DIR       Local directory for fetched JSON reports
  -h, --help          Show this help

Engines:
  local:        Fresh-process bloodhouse-local vs clickhouse local (legacy default)
  server:       Persistent bloodhouse-server vs clickhouse server over HTTP keep-alive
                (ClickBench-faithful 0 ms startup, 3 consecutive tries per query, VmHWM RSS)

Modes:
  gate:         43/43 inmem + 13-query 3 GiB spill-subset (default phase gate)
  inmem:        --threads 18 --max-bytes-before-external-group-by 25769803776 (24 GiB no-spill cap)
  spill:        --threads 18 --max-bytes-before-external-group-by 3221225472 (3 GiB spill, all queries)
  spill-subset: 3 GiB spill on 13 sentinel+spilling queries (8,9,12-18,28,32-34)
  both:         full 43/43 inmem + full 43/43 3 GiB spill (milestone scoreboard)
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --remote)
            [[ $# -ge 2 ]] || { echo "error: --remote requires a value" >&2; exit 2; }
            REMOTE="$2"; shift 2 ;;
        --remote=*)
            REMOTE="${1#*=}"; shift ;;
        --local)
            LOCAL_MODE=1; shift ;;
        --remote-dir)
            [[ $# -ge 2 ]] || { echo "error: --remote-dir requires a value" >&2; exit 2; }
            REMOTE_DIR_OVERRIDE="$2"; shift 2 ;;
        --remote-dir=*)
            REMOTE_DIR_OVERRIDE="${1#*=}"; shift ;;
        --codec)
            [[ $# -ge 2 ]] || { echo "error: --codec requires a value" >&2; exit 2; }
            CODEC="$2"; shift 2 ;;
        --codec=*)
            CODEC="${1#*=}"; shift ;;
        --engine)
            [[ $# -ge 2 ]] || { echo "error: --engine requires a value" >&2; exit 2; }
            ENGINE="$2"; shift 2 ;;
        --engine=*)
            ENGINE="${1#*=}"; shift ;;
        --server)
            ENGINE="server"; shift ;;
        --mode)
            [[ $# -ge 2 ]] || { echo "error: --mode requires a value" >&2; exit 2; }
            MODE="$2"; shift 2 ;;
        --mode=*)
            MODE="${1#*=}"; shift ;;
        --queries)
            [[ $# -ge 2 ]] || { echo "error: --queries requires a value" >&2; exit 2; }
            QUERIES="$2"; shift 2 ;;
        --queries=*)
            QUERIES="${1#*=}"; shift ;;
        --warmup-queries)
            [[ $# -ge 2 ]] || { echo "error: --warmup-queries requires a value" >&2; exit 2; }
            WARMUP_QUERIES="$2"; shift 2 ;;
        --warmup-queries=*)
            WARMUP_QUERIES="${1#*=}"; shift ;;
        --bh-port)
            [[ $# -ge 2 ]] || { echo "error: --bh-port requires a value" >&2; exit 2; }
            BH_PORT="$2"; shift 2 ;;
        --bh-port=*)
            BH_PORT="${1#*=}"; shift ;;
        --ch-port)
            [[ $# -ge 2 ]] || { echo "error: --ch-port requires a value" >&2; exit 2; }
            CH_PORT="$2"; shift 2 ;;
        --ch-port=*)
            CH_PORT="${1#*=}"; shift ;;
        --ch-tcp-port)
            [[ $# -ge 2 ]] || { echo "error: --ch-tcp-port requires a value" >&2; exit 2; }
            CH_TCP_PORT="$2"; shift 2 ;;
        --ch-tcp-port=*)
            CH_TCP_PORT="${1#*=}"; shift ;;
        --ch-interserver-port)
            [[ $# -ge 2 ]] || { echo "error: --ch-interserver-port requires a value" >&2; exit 2; }
            CH_INTERSERVER_PORT="$2"; shift 2 ;;
        --ch-interserver-port=*)
            CH_INTERSERVER_PORT="${1#*=}"; shift ;;
        --timeout)
            [[ $# -ge 2 ]] || { echo "error: --timeout requires a value" >&2; exit 2; }
            TIMEOUT="$2"; shift 2 ;;
        --timeout=*)
            TIMEOUT="${1#*=}"; shift ;;
        --runs)
            [[ $# -ge 2 ]] || { echo "error: --runs requires a value" >&2; exit 2; }
            RUNS="$2"; shift 2 ;;
        --runs=*)
            RUNS="${1#*=}"; shift ;;
        --skip-build)
            SKIP_BUILD=1; shift ;;
        --skip-ch)
            SKIP_CH=1; shift ;;
        --refresh-ch)
            REFRESH_CH=1; shift ;;
        --no-ch-baseline)
            NO_CH_BASELINE=1; shift ;;
        --reuse-db)
            REUSE_DB=1; shift ;;
        --skip-check-table)
            SKIP_CHECK_TABLE=1; shift ;;
        --rebuild-lz4-parts)
            REBUILD_LZ4_PARTS=1; shift ;;
        --lto)
            [[ $# -ge 2 ]] || { echo "error: --lto requires a value" >&2; exit 2; }
            LTO_MODE="$2"; shift 2 ;;
        --lto=*)
            LTO_MODE="${1#*=}"; shift ;;
        --opt)
            [[ $# -ge 2 ]] || { echo "error: --opt requires a value" >&2; exit 2; }
            OPT_LEVEL="$2"; shift 2 ;;
        --opt=*)
            OPT_LEVEL="${1#*=}"; shift ;;
        --sut-args)
            [[ $# -ge 2 ]] || { echo "error: --sut-args requires a value" >&2; exit 2; }
            SUT_ARGS="$2"; shift 2 ;;
        --sut-args=*)
            SUT_ARGS="${1#*=}"; shift ;;
        --out-dir)
            [[ $# -ge 2 ]] || { echo "error: --out-dir requires a value" >&2; exit 2; }
            OUT_DIR="$2"; shift 2 ;;
        --out-dir=*)
            OUT_DIR="${1#*=}"; shift ;;
        -h|--help)
            usage; exit 0 ;;
        *)
            echo "error: unknown argument: $1" >&2
            usage >&2
            exit 2 ;;
    esac
done

case "$CODEC" in
    zstd_t64|lz4) ;;
    *) echo "error: --codec must be zstd_t64 or lz4 (got: ${CODEC})" >&2; exit 2 ;;
esac
case "$ENGINE" in
    local|server) ;;
    *) echo "error: --engine must be local or server (got: ${ENGINE})" >&2; exit 2 ;;
esac
case "$MODE" in
    gate|inmem|spill|spill-subset|both) ;;
    *) echo "error: --mode must be gate, inmem, spill, spill-subset, or both (got: ${MODE})" >&2; exit 2 ;;
esac
case "$LTO_MODE" in
    off|thin|full) ;;
    *) echo "error: --lto must be off, thin, or full (got: ${LTO_MODE})" >&2; exit 2 ;;
esac
case "$RUNS" in
    ''|*[!0-9]*) echo "error: --runs must be a positive integer (got: ${RUNS})" >&2; exit 2 ;;
esac
if [[ "$RUNS" -lt 1 ]]; then
    echo "error: --runs must be >= 1 (got: ${RUNS})" >&2
    exit 2
fi
for _port_var in BH_PORT CH_PORT CH_TCP_PORT CH_INTERSERVER_PORT; do
    _port_val="${!_port_var}"
    if ! [[ "$_port_val" =~ ^[0-9]+$ ]] || [[ "$_port_val" -gt 65535 ]]; then
        echo "error: ${_port_var} must be an integer 0..65535 (got: ${_port_val})" >&2
        exit 2
    fi
done
if ! [[ "$TIMEOUT" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
    echo "error: --timeout must be numeric seconds (got: ${TIMEOUT})" >&2
    exit 2
fi
if ! [[ "$OPT_LEVEL" =~ ^[0-3]$ ]]; then
    echo "error: --opt must be 0..3 (got: ${OPT_LEVEL})" >&2
    exit 2
fi
if [[ "$REFRESH_CH" -eq 1 && "$SKIP_CH" -eq 1 ]]; then
    echo "error: --refresh-ch and --skip-ch are mutually exclusive" >&2
    exit 2
fi

if [[ "$LOCAL_MODE" -eq 0 && ( "$REMOTE" == "local" || "$(hostname -s 2>/dev/null || true)" == "$REMOTE" ) ]]; then
    LOCAL_MODE=1
fi

if [[ "$LOCAL_MODE" -eq 1 ]]; then
    REMOTE_HOME="$HOME"
else
    REMOTE_HOME="$(ssh "$REMOTE" 'printf %s "$HOME"')"
fi
if [[ -z "$REMOTE_HOME" ]]; then
    echo "error: could not determine remote HOME on ${REMOTE}" >&2
    exit 1
fi

if [[ -n "$REMOTE_DIR_OVERRIDE" ]]; then
    case "$REMOTE_DIR_OVERRIDE" in
        "~") REMOTE_ROOT="${REMOTE_HOME}" ;;
        "~/"*) REMOTE_ROOT="${REMOTE_HOME}/${REMOTE_DIR_OVERRIDE:2}" ;;
        /*) REMOTE_ROOT="${REMOTE_DIR_OVERRIDE}" ;;
        *) REMOTE_ROOT="${REMOTE_HOME}/${REMOTE_DIR_OVERRIDE}" ;;
    esac
else
    REMOTE_ROOT="${REMOTE_HOME}/builds/bloodhouse/p5_w5a"
fi

SUT_BIN="${REMOTE_ROOT}/bloodhouse-local"
SUT_SERVER_BIN="${REMOTE_ROOT}/bloodhouse-server"
if [[ "$LOCAL_MODE" -eq 1 && "$ENGINE" == "server" && "$SKIP_BUILD" -eq 1 && ! -x "$SUT_SERVER_BIN" && -x "${REPO_ROOT}/dist/bloodhouse-server" ]]; then
    SUT_SERVER_BIN="${REPO_ROOT}/dist/bloodhouse-server"
fi
ORACLE_BIN="${REMOTE_HOME}/data/clickbench/bin/clickhouse"
DATA_DIR="${REMOTE_HOME}/data/clickbench/hits_100m_parquet"
ORACLE_REF="${REMOTE_HOME}/data/clickbench/oracle_100m_ref"
SRC_CH_DB="${REMOTE_HOME}/data/clickbench/ch_100m_db"
SHARED_BASELINES_DIR="${REMOTE_HOME}/data/clickbench/baselines"
SHARED_LZ4_PARTS_DIR="${REMOTE_HOME}/data/clickbench/src_parts_lz4"
if [[ "$ENGINE" == "server" ]]; then
    REPORT_DIR="${REMOTE_ROOT}/reports/identical_${CODEC}_server"
else
    REPORT_DIR="${REMOTE_ROOT}/reports/identical_${CODEC}"
fi

if [[ -z "$OUT_DIR" ]]; then
    if [[ "$ENGINE" == "server" ]]; then
        OUT_DIR="${SCRIPT_DIR}/identical_parts_${CODEC}_server"
    else
        OUT_DIR="${SCRIPT_DIR}/identical_parts_${CODEC}"
    fi
fi

LOCAL_SCRIPT_DIR=""
if [[ "$LOCAL_MODE" -eq 1 ]]; then
    LOCAL_SCRIPT_DIR="$SCRIPT_DIR"
fi

if [[ "$REMOTE_ROOT" == "$SRC_CH_DB" || "$REMOTE_ROOT" == "$SRC_CH_DB/"* ]]; then
    echo "error: refusing to use source ClickHouse DB as remote work dir" >&2
    exit 2
fi

if [[ "$ENGINE" == "server" ]]; then
    BUILD_TARGET="apps/bloodhouse_server"
    BUILD_OUT="$SUT_SERVER_BIN"
    BUILD_LABEL="bloodhouse-server"
else
    BUILD_TARGET="apps/bloodhouse_local"
    BUILD_OUT="$SUT_BIN"
    BUILD_LABEL="bloodhouse-local"
fi

SYNC_BUILD_S=0
if [[ "$SKIP_BUILD" -eq 0 ]]; then
    SYNC_BUILD_T0="$(date +%s)"
    if [[ "$LOCAL_MODE" -eq 1 ]]; then
        echo "==> Preparing local work dir ${REMOTE_ROOT} (building from ${REPO_ROOT})"
        mkdir -p "${REMOTE_ROOT}/oracle"
        if command -v rsync >/dev/null 2>&1; then
            rsync -az --delete \
                --exclude='bin/' \
                --exclude='clickbench/data/' \
                --exclude='clickbench/*.json' \
                --exclude='__pycache__/' \
                "${REPO_ROOT}/oracle/" "${REMOTE_ROOT}/oracle/"
        else
            tar -cf - -C "${REPO_ROOT}/oracle" \
                --exclude='./bin' \
                --exclude='./clickbench/data' \
                --exclude='./clickbench/*.json' \
                --exclude='__pycache__' \
                . | tar -xf - -C "${REMOTE_ROOT}/oracle"
        fi
        echo "==> Building ${BUILD_LABEL} --release --opt ${OPT_LEVEL} --lto ${LTO_MODE} locally"
        (
            cd "${REPO_ROOT}"
            "${REMOTE_HOME}/.blood/bin/blood" pkg fetch
            "${REMOTE_HOME}/.blood/bin/blood" build "${BUILD_TARGET}" --release --opt "${OPT_LEVEL}" --lto "${LTO_MODE}" -o "${BUILD_OUT}"
        )
    else
        echo "==> Syncing ${REPO_ROOT} -> ${REMOTE}:${REMOTE_ROOT}/"
        ssh "$REMOTE" "mkdir -p '${REMOTE_ROOT}'"
        if command -v rsync >/dev/null 2>&1; then
            rsync -az --delete \
                --exclude='.git/' \
                --exclude='.blood/' \
                --exclude='dist/' \
                --exclude='target/' \
                --exclude='oracle/bin/' \
                --exclude='oracle/clickbench/data/' \
                --exclude='oracle/clickbench/*.json' \
                --exclude='__pycache__/' \
                --exclude='bloodhouse-local' \
                --exclude='bloodhouse-server' \
                --exclude='sut_state_*/' \
                --exclude='traces_*/' \
                --exclude='reports/' \
                --exclude='bh_identical_*/' \
                --exclude='ch_identical_*/' \
                --exclude='src_parts_*/' \
                --exclude='ingest_bh_*/' \
                --exclude='ingest_ch_*/' \
                --exclude='report_*.json' \
                "${REPO_ROOT}/" "${REMOTE}:${REMOTE_ROOT}/"
        else
            tar -czf - -C "${REPO_ROOT}" \
                --exclude='./.git' \
                --exclude='./.blood' \
                --exclude='./dist' \
                --exclude='./target' \
                --exclude='./oracle/bin' \
                --exclude='./oracle/clickbench/data' \
                --exclude='./oracle/clickbench/*.json' \
                --exclude='__pycache__' \
                --exclude='./bloodhouse-local' \
                --exclude='./bloodhouse-server' \
                --exclude='./sut_state_*' \
                --exclude='./traces_*' \
                --exclude='./reports' \
                --exclude='./bh_identical_*' \
                --exclude='./ch_identical_*' \
                --exclude='./src_parts_*' \
                --exclude='./ingest_bh_*' \
                --exclude='./ingest_ch_*' \
                --exclude='./report_*.json' \
                . | ssh "$REMOTE" "tar -xzf - -C '${REMOTE_ROOT}'"
        fi

        echo "==> Building ${BUILD_LABEL} --release --opt ${OPT_LEVEL} --lto ${LTO_MODE} on ${REMOTE}"
        ssh "$REMOTE" "bash -lc 'set -euo pipefail; cd \"${REMOTE_ROOT}\"; \"${REMOTE_HOME}/.blood/bin/blood\" pkg fetch; \"${REMOTE_HOME}/.blood/bin/blood\" build ${BUILD_TARGET} --release --opt ${OPT_LEVEL} --lto ${LTO_MODE} -o \"${BUILD_OUT}\"'"
    fi
    SYNC_BUILD_S=$(( $(date +%s) - SYNC_BUILD_T0 ))
fi
echo "==> sync_build_s=${SYNC_BUILD_S} engine=${ENGINE}"

run_target_bash() {
    if [[ "$LOCAL_MODE" -eq 1 ]]; then
        bash -s -- "$@"
    else
        local q=""
        local a
        for a in "$@"; do
            q+="$(printf '%q' "$a") "
        done
        ssh "$REMOTE" "bash -s -- ${q}"
    fi
}

set +e
run_target_bash \
    "$REMOTE_ROOT" "$SUT_BIN" "$ORACLE_BIN" "$DATA_DIR" "$ORACLE_REF" \
    "$SRC_CH_DB" "$CODEC" "$MODE" "$QUERIES" "$TIMEOUT" "$RUNS" \
    "$SKIP_CH" "$SUT_ARGS" "$REPORT_DIR" \
    "$REFRESH_CH" "$REUSE_DB" "$SKIP_CHECK_TABLE" "$REBUILD_LZ4_PARTS" \
    "$NO_CH_BASELINE" "$SHARED_BASELINES_DIR" "$SHARED_LZ4_PARTS_DIR" \
    "$SYNC_BUILD_S" "$SPILL_SUBSET_QUERIES" \
    "$ENGINE" "$SUT_SERVER_BIN" "$BH_PORT" "$CH_PORT" "$CH_TCP_PORT" \
    "$CH_INTERSERVER_PORT" "$WARMUP_QUERIES" "$LOCAL_SCRIPT_DIR" <<'REMOTE_SCRIPT'
set -euo pipefail
export TZ=UTC

REMOTE_ROOT="$1"
SUT_BIN="$2"
ORACLE_BIN="$3"
DATA_DIR="$4"
ORACLE_REF="$5"
SRC_CH_DB="$6"
CODEC="$7"
MODE="$8"
QUERIES="$9"
TIMEOUT="${10}"
RUNS="${11}"
SKIP_CH="${12}"
SUT_ARGS="${13}"
REPORT_DIR="${14}"
REFRESH_CH="${15}"
REUSE_DB="${16}"
SKIP_CHECK_TABLE="${17}"
REBUILD_LZ4_PARTS="${18}"
NO_CH_BASELINE="${19}"
SHARED_BASELINES_DIR="${20}"
SHARED_LZ4_PARTS_DIR="${21}"
SYNC_BUILD_S="${22}"
SPILL_SUBSET_QUERIES="${23}"
ENGINE="${24:-local}"
SUT_SERVER_BIN="${25:-}"
BH_PORT="${26:-18124}"
CH_PORT="${27:-18125}"
CH_TCP_PORT="${28:-19125}"
CH_INTERSERVER_PORT="${29:-19126}"
WARMUP_QUERIES="${30:-}"
LOCAL_SCRIPT_DIR="${31:-}"
REMOTE_START_S="$(date +%s)"

BH_SERVER_PID=""
CH_SERVER_PID=""
cleanup_servers() {
    local pid
    for pid in "$BH_SERVER_PID" "$CH_SERVER_PID"; do
        if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
            kill -TERM "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    # Belt-and-suspenders: clean up any lingering background child jobs.
    local child
    for child in $(jobs -p 2>/dev/null || true); do
        kill -TERM "$child" 2>/dev/null || true
    done
}
trap cleanup_servers EXIT INT TERM

REPO_DIR="$REMOTE_ROOT"
case "$REMOTE_ROOT" in
    "$SRC_CH_DB"|"$SRC_CH_DB"/*)
        echo "error: refusing to mutate source ClickHouse DB via REMOTE_ROOT=$REMOTE_ROOT" >&2
        exit 1
        ;;
esac
if [[ "$REPORT_DIR" == "$SRC_CH_DB" || "$REPORT_DIR" == "$SRC_CH_DB/"* ]]; then
    echo "error: refusing to write reports inside source ClickHouse DB" >&2
    exit 1
fi
cd "$REPO_DIR"
rm -rf "$REPORT_DIR"
mkdir -p "$REPORT_DIR"

if [[ -n "$LOCAL_SCRIPT_DIR" && -d "$LOCAL_SCRIPT_DIR" ]]; then
    CB_SCRIPT_DIR="$LOCAL_SCRIPT_DIR"
else
    CB_SCRIPT_DIR="$REPO_DIR/oracle/clickbench"
fi
RUN_CB_PY="$CB_SCRIPT_DIR/run_clickbench.py"
HTTP_SERVER_PY="$CB_SCRIPT_DIR/bench_http_server.py"
CREATE_SQL_PATH="$CB_SCRIPT_DIR/create.sql"
QUERIES_SQL_PATH="$CB_SCRIPT_DIR/queries.sql"

if [[ "$ENGINE" == "server" ]]; then
    if [[ ! -x "$SUT_SERVER_BIN" ]]; then
        echo "error: bloodhouse-server not found/executable: $SUT_SERVER_BIN" >&2
        exit 1
    fi
    if [[ ! -f "$HTTP_SERVER_PY" ]]; then
        echo "error: bench_http_server.py not found: $HTTP_SERVER_PY" >&2
        exit 1
    fi
else
    if [[ ! -x "$SUT_BIN" ]]; then
        echo "error: bloodhouse-local not found/executable: $SUT_BIN" >&2
        exit 1
    fi
fi
if [[ ! -x "$ORACLE_BIN" ]]; then
    echo "error: clickhouse binary not found/executable: $ORACLE_BIN" >&2
    exit 1
fi
if [[ ! -d "$SRC_CH_DB/data/default/hits" ]]; then
    echo "error: source ch_100m_db hits table not found: $SRC_CH_DB" >&2
    exit 1
fi
if ! ORACLE_VERSION="$("$ORACLE_BIN" local -q "SELECT version()")" || [[ -z "$ORACLE_VERSION" ]]; then
    echo "error: could not determine ClickHouse version from $ORACLE_BIN" >&2
    exit 1
fi

select_active_parts() {
    local hits_dir="$1"
    local list_file="$2"
    python3 - "$hits_dir" "$list_file" <<'PY'
import os
import re
import sys

hits_dir, out_path = sys.argv[1], sys.argv[2]
parts = []
for name in os.listdir(hits_dir):
    path = os.path.join(hits_dir, name)
    if not os.path.isdir(path):
        continue
    m = re.fullmatch(r"all_(\d+)_(\d+)_(\d+)", name)
    if not m:
        continue
    lo, hi, level = int(m.group(1)), int(m.group(2)), int(m.group(3))
    parts.append((level, hi - lo, lo, hi, name))
parts.sort(key=lambda x: (-x[0], -x[1], x[2], x[4]))
kept = []
covered = []
for level, span, lo, hi, name in parts:
    if any(a <= lo and hi <= b for a, b in covered):
        continue
    kept.append(name)
    covered.append((lo, hi))
if not kept:
    raise SystemExit(f"no active all_<min>_<max>_<level> parts found in {hits_dir}")
with open(out_path, "w", encoding="utf-8") as fh:
    for name in kept:
        fh.write(name + "\n")
print(
    f"ActiveDataPartSet: {len(kept)} active parts out of {len(parts)} all_* dirs in {hits_dir}",
    file=sys.stderr,
)
PY
}

copy_parts_reflink() {
    local src_dir="$1"
    local list_file="$2"
    local dst_dir="$3"
    rm -rf "$dst_dir"
    mkdir -p "$dst_dir"
    while IFS= read -r name; do
        [[ -n "$name" ]] || continue
        cp -a --reflink=auto "$src_dir/$name" "$dst_dir/"
    done < "$list_file"
}

summarize_parts_dir() {
    local parts_dir="$1"
    local meta_path="$2"
    local codec_label="$3"
    python3 - "$parts_dir" "$meta_path" "$codec_label" <<'PY'
import json
import os
import re
import sys

parts_dir, meta_path, codec_label = sys.argv[1], sys.argv[2], sys.argv[3]
active = []
rows = 0
size_bytes = 0
for name in sorted(os.listdir(parts_dir)):
    path = os.path.join(parts_dir, name)
    if not os.path.isdir(path):
        continue
    if not re.fullmatch(r"all_\d+_\d+_\d+(?:_\d+)?", name):
        continue
    active.append(name)
    count_path = os.path.join(path, "count.txt")
    if os.path.isfile(count_path):
        try:
            with open(count_path, "r", encoding="utf-8") as fh:
                rows += int(fh.read().strip())
        except (OSError, ValueError):
            pass
    for root, dirs, files in os.walk(path):
        for fname in files:
            try:
                size_bytes += os.path.getsize(os.path.join(root, fname))
            except OSError:
                pass
if not active:
    raise SystemExit(f"no active part dirs in {parts_dir}")
gib = size_bytes / (1024.0 ** 3)
meta = {
    "codec_label": codec_label,
    "parts_dir": parts_dir,
    "active_count": len(active),
    "total_rows": rows,
    "active_bytes": size_bytes,
    "active_gib": round(gib, 6),
    "active_parts": active,
}
with open(meta_path, "w", encoding="utf-8") as fh:
    json.dump(meta, fh, indent=2)
    fh.write("\n")
print(
    f"Prepared {codec_label} source parts: active_count={len(active)} "
    f"rows={rows} total_active_gib={gib:.3f}",
    file=sys.stderr,
)
PY
}

make_ch_db_skeleton() {
    local src="$1"
    local dst="$2"
    rm -rf "$dst"
    mkdir -p "$dst"
    python3 - "$src" "$dst" <<'PY'
import os
import shutil
import sys

src, dst = sys.argv[1], sys.argv[2]
seen_inodes = {}


def copy_preserve_hardlinks(src_file, dst_file):
    st = os.stat(src_file)
    key = (st.st_dev, st.st_ino)
    if key in seen_inodes:
        if os.path.lexists(dst_file):
            os.remove(dst_file)
        os.link(seen_inodes[key], dst_file)
    else:
        shutil.copy2(src_file, dst_file)
        seen_inodes[key] = dst_file
    return dst_file


def copy_tree_preserve_links(src_dir, dst_dir):
    os.makedirs(dst_dir, exist_ok=True)
    for entry in os.scandir(src_dir):
        src_path = entry.path
        dst_path = os.path.join(dst_dir, entry.name)
        if entry.is_symlink():
            if os.path.lexists(dst_path):
                os.remove(dst_path)
            os.symlink(os.readlink(src_path), dst_path)
        elif entry.is_dir(follow_symlinks=False):
            copy_tree_preserve_links(src_path, dst_path)
        elif entry.is_file(follow_symlinks=False):
            copy_preserve_hardlinks(src_path, dst_path)


for sub in ("metadata", "access"):
    s = os.path.join(src, sub)
    if os.path.isdir(s):
        copy_tree_preserve_links(s, os.path.join(dst, sub))
os.makedirs(os.path.join(dst, "dynamic_user_defined_executable_functions"), exist_ok=True)
os.makedirs(os.path.join(dst, "tmp"), exist_ok=True)
src_hits = os.path.join(src, "data", "default", "hits")
dst_hits = os.path.join(dst, "data", "default", "hits")
os.makedirs(os.path.dirname(dst_hits), exist_ok=True)
src_hits_real = os.path.realpath(src_hits)
if os.path.islink(src_hits):
    link_target = os.readlink(src_hits)
    if os.path.lexists(dst_hits):
        os.remove(dst_hits)
    os.symlink(link_target, dst_hits)
    dst_table_real = os.path.normpath(os.path.join(os.path.dirname(dst_hits), link_target))
else:
    os.makedirs(dst_hits, exist_ok=True)
    dst_table_real = os.path.realpath(dst_hits)
src_store = os.path.join(src, "store")
if os.path.isdir(src_store):
    for root, dirs, files in os.walk(src_store):
        root_real = os.path.realpath(root)
        if root_real == src_hits_real or root_real.startswith(src_hits_real + os.sep):
            dirs[:] = []
            continue
        rel = os.path.relpath(root, src_store)
        target = os.path.join(dst, "store", rel)
        os.makedirs(target, exist_ok=True)
        for fname in files:
            copy_preserve_hardlinks(
                os.path.join(root, fname),
                os.path.join(target, fname),
            )
os.makedirs(os.path.join(dst_table_real, "detached"), exist_ok=True)
fv_src = os.path.join(src_hits_real, "format_version.txt")
if os.path.isfile(fv_src):
    shutil.copy2(fv_src, os.path.join(dst_table_real, "format_version.txt"))
else:
    with open(os.path.join(dst_table_real, "format_version.txt"), "w", encoding="utf-8") as fh:
        fh.write("1")
PY
}

dir_active_parts_match() {
    local hits_dir="$1"
    local meta_path="$2"
    python3 - "$hits_dir" "$meta_path" <<'PY'
import json
import os
import re
import sys

hits_dir, meta_path = sys.argv[1], sys.argv[2]
if not os.path.isdir(hits_dir):
    raise SystemExit(1)
with open(meta_path, "r", encoding="utf-8") as fh:
    meta = json.load(fh)
expected = sorted(meta.get("active_parts", []))
actual = sorted(
    name
    for name in os.listdir(hits_dir)
    if os.path.isdir(os.path.join(hits_dir, name))
    and re.fullmatch(r"all_\d+_\d+_\d+(?:_\d+)?", name)
)
if actual != expected:
    raise SystemExit(
        f"active parts mismatch in {hits_dir}: actual={actual[:5]}... "
        f"expected={expected[:5]}..."
    )
PY
}

lz4_shared_parts_valid() {
    local src_dir="$1"
    local parts_dir="$src_dir/parts"
    local meta_path="$src_dir/meta.json"
    [[ -d "$parts_dir" && -f "$meta_path" ]] || return 1
    python3 - "$parts_dir" "$meta_path" <<'PY'
import json
import os
import sys

parts_dir, meta_path = sys.argv[1], sys.argv[2]
with open(meta_path, "r", encoding="utf-8") as fh:
    meta = json.load(fh)
if meta.get("total_rows") != 99997497:
    raise SystemExit(1)
if int(meta.get("active_count", 0)) < 1:
    raise SystemExit(1)
active_parts = meta.get("active_parts") or []
if not active_parts:
    raise SystemExit(1)
for name in active_parts:
    if not os.path.isdir(os.path.join(parts_dir, name)):
        raise SystemExit(1)
PY
}

bh_db_reusable() {
    local bh_db="$1"
    [[ "$REUSE_DB" -eq 1 ]] || return 1
    [[ -d "$bh_db/data/default/hits" ]] || return 1
    dir_active_parts_match "$bh_db/data/default/hits" "$META_PATH" || return 1
    if [[ -x "$SUT_BIN" ]]; then
        local count
        if ! count="$("$SUT_BIN" --path "$bh_db" -q "SELECT COUNT(*) FROM hits" 2>/dev/null | tr -d '[:space:]')"; then
            return 1
        fi
        [[ "$count" == "99997497" ]]
    else
        # In server-only mode without bloodhouse-local, verify table parts exist;
        # bench_http_server.py checks SELECT COUNT(*) FROM hits == 99997497 on startup.
        [[ -f "$bh_db/metadata/default/hits.sql" || -d "$bh_db/metadata/default" ]]
    fi
}

ch_db_reusable() {
    local ch_db="$1"
    [[ "$REUSE_DB" -eq 1 ]] || return 1
    [[ -d "$ch_db/data/default/hits" ]] || return 1
    local hits_real
    hits_real="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$ch_db/data/default/hits")"
    dir_active_parts_match "$hits_real" "$META_PATH" || return 1
    local count
    if ! count="$("$ORACLE_BIN" local --path "$ch_db" -q "SELECT count() FROM hits" 2>/dev/null | tr -d '[:space:]')"; then
        return 1
    fi
    [[ "$count" == "99997497" ]]
}

combine_reports() {
    local out_path="$1"
    local metric="$2"
    local label="$3"
    local codec_label="$4"
    local mode_label="$5"
    shift 5
    python3 - "$out_path" "$metric" "$label" "$codec_label" "$mode_label" "$@" <<'PY'
import json
import statistics
import sys

out_path, metric, label, codec_label, mode_label = sys.argv[1:6]
run_files = sys.argv[6:]
runs = []
for path in run_files:
    with open(path, "r", encoding="utf-8") as fh:
        runs.append(json.load(fh))
by_idx = {}
for run in runs:
    for entry in run.get("results", []):
        idx = entry.get("query_index")
        if isinstance(idx, int):
            by_idx.setdefault(idx, []).append(entry)
results = []
rss_key = "sut_peak_rss_mib" if metric == "sut_ms" else "oracle_peak_rss_mib"
for idx in sorted(by_idx):
    entries = by_idx[idx]
    vals = [
        float(e.get(metric))
        for e in entries
        if isinstance(e.get(metric), (int, float)) and not isinstance(e.get(metric), bool)
    ]
    rss_vals = [
        float(e.get(rss_key))
        for e in entries
        if isinstance(e.get(rss_key), (int, float)) and not isinstance(e.get(rss_key), bool)
    ]
    all_pass = all(e.get("status") == "pass" for e in entries)
    if all_pass:
        status = "pass"
    else:
        status = next(
            (str(e.get("status")) for e in entries if e.get("status") != "pass"),
            "error",
        )
    verdict_counts = {}
    for e in entries:
        v = str(e.get("verdict"))
        verdict_counts[v] = verdict_counts.get(v, 0) + 1
    base = entries[-1]
    item = {
        "id": base.get("id", f"Q{idx}"),
        "query_index": idx,
        "sql": base.get("sql"),
        "status": status,
        "verdict": base.get("verdict"),
        "verdicts": verdict_counts,
        "diff": base.get("diff"),
    }
    if metric == "sut_ms":
        item["sut_ms"] = round(statistics.median(vals), 3) if vals else None
        item["sut_ms_min"] = round(min(vals), 3) if vals else None
        item["sut_ms_max"] = round(max(vals), 3) if vals else None
        item["sut_peak_rss_mib"] = round(max(rss_vals), 3) if rss_vals else None
        if base.get("oracle_ms") is not None:
            item["oracle_ms"] = base.get("oracle_ms")
        if base.get("oracle_cached") is not None:
            item["oracle_cached"] = base.get("oracle_cached")
    else:
        item["oracle_ms"] = round(statistics.median(vals), 3) if vals else None
        item["oracle_ms_min"] = round(min(vals), 3) if vals else None
        item["oracle_ms_max"] = round(max(vals), 3) if vals else None
        item["oracle_peak_rss_mib"] = round(max(rss_vals), 3) if rss_vals else None
    results.append(item)
vals = [
    float(r.get(metric))
    for r in results
    if isinstance(r.get(metric), (int, float)) and not isinstance(r.get(metric), bool)
]
timings = {}
if vals:
    timings = {
        "count": len(vals),
        "min_ms": round(min(vals), 3),
        "median_ms": round(statistics.median(vals), 3),
        "max_ms": round(max(vals), 3),
        "total_ms": round(sum(vals), 3),
    }
summary = {
    "total": len(results),
    "passed": sum(1 for r in results if r.get("status") == "pass"),
    "failed": sum(1 for r in results if r.get("status") == "fail"),
    "errors": sum(1 for r in results if r.get("status") == "error"),
    "timeouts": sum(1 for r in results if r.get("status") == "timeout"),
}
report = {
    "label": label,
    "codec": codec_label,
    "mode": mode_label,
    "metric": metric,
    "runs": len(runs),
    "report_files": run_files,
    "oracle_version": runs[0].get("oracle_version"),
    **{
        key: runs[0][key]
        for key in ("oracle_cache_stale", "cached_oracle_version", "current_oracle_version")
        if key in runs[0]
    },
    "summary": summary,
    "timings": {("sut" if metric == "sut_ms" else "oracle"): timings} if timings else {},
    "results": results,
}
with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(report, fh, indent=2)
    fh.write("\n")
print(
    f"[{label}] runs={len(runs)} queries={len(results)} "
    f"passed={summary['passed']}/{summary['total']} "
    f"total_median_ms={timings.get('total_ms')} "
    f"median_ms={timings.get('median_ms')} max_ms={timings.get('max_ms')}"
)
PY
}

check_combined_summary() {
    local report_path="$1"
    local label="$2"
    python3 - "$report_path" "$label" <<'PY'
import json
import sys

path, label = sys.argv[1], sys.argv[2]
with open(path, "r", encoding="utf-8") as fh:
    report = json.load(fh)
s = report.get("summary", {})
total = int(s.get("total", 0))
passed = int(s.get("passed", 0))
if total == 0 or passed != total:
    raise SystemExit(f"{label} parity failure: {s}")
PY
}

SETUP_T0="$(date +%s)"
mkdir -p "$SHARED_BASELINES_DIR"
META_PATH=""
PARTS_DIR=""

if [[ "$CODEC" == "zstd_t64" ]]; then
    SRC_DIR="$REMOTE_ROOT/src_parts_zstd_t64"
    PARTS_DIR="$SRC_DIR/parts"
    META_PATH="$SRC_DIR/meta.json"
    echo "==> Discovering active ClickHouse parts in ${SRC_CH_DB}/data/default/hits"
    rm -rf "$SRC_DIR"
    mkdir -p "$SRC_DIR"
    select_active_parts "$SRC_CH_DB/data/default/hits" "$SRC_DIR/active.txt"
    copy_parts_reflink "$SRC_CH_DB/data/default/hits" "$SRC_DIR/active.txt" "$PARTS_DIR"
    summarize_parts_dir "$PARTS_DIR" "$META_PATH" "$CODEC"
    python3 - "$META_PATH" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    meta = json.load(fh)
if meta["active_count"] < 1:
    raise SystemExit(
        f"expected >= 1 active source parts for zstd_t64, got {meta['active_count']}"
    )
if meta["total_rows"] != 99997497:
    raise SystemExit(f"expected 99997497 rows, got {meta['total_rows']}")
PY
else
    SRC_DIR="$SHARED_LZ4_PARTS_DIR"
    PARTS_DIR="$SRC_DIR/parts"
    META_PATH="$SRC_DIR/meta.json"
    if [[ "$REBUILD_LZ4_PARTS" -eq 1 ]] || ! lz4_shared_parts_valid "$SHARED_LZ4_PARTS_DIR"; then
        echo "==> Building clean ClickHouse-merged LZ4 source part set into ${SHARED_LZ4_PARTS_DIR}"
        mkdir -p "$SHARED_LZ4_PARTS_DIR"
        WORK="$REMOTE_ROOT/src_parts_lz4_build"
        make_ch_db_skeleton "$SRC_CH_DB" "$WORK"
        select_active_parts "$SRC_CH_DB/data/default/hits" "$WORK/active_39.txt"
        WORK_HITS="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$WORK/data/default/hits")"
        while IFS= read -r name; do
            [[ -n "$name" ]] || continue
            cp -a --reflink=auto "$SRC_CH_DB/data/default/hits/$name" "$WORK_HITS/"
        done < "$WORK/active_39.txt"

        python3 - "$REPO_DIR/oracle/clickbench/create.sql" "$WORK/create_lz4.sql" <<'PY'
import sys

src_path, dst_path = sys.argv[1], sys.argv[2]
with open(src_path, "r", encoding="utf-8") as fh:
    text = fh.read()
needle = "CREATE OR REPLACE TABLE hits"
if needle not in text:
    raise SystemExit("could not find CREATE OR REPLACE TABLE hits in create.sql")
text = text.replace(needle, "CREATE OR REPLACE TABLE hits_lz4", 1)
old_settings = "SETTINGS fsync_after_insert = 1"
if old_settings not in text:
    raise SystemExit("could not find expected SETTINGS block in create.sql")
text = text.replace(
    old_settings,
    "SETTINGS fsync_after_insert = 1, default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0",
    1,
)
with open(dst_path, "w", encoding="utf-8") as fh:
    fh.write(text)
PY

        "$ORACLE_BIN" local --path "$WORK" --queries-file "$WORK/create_lz4.sql"
        "$ORACLE_BIN" local --path "$WORK" -q "INSERT INTO hits_lz4 SELECT * FROM hits"
        "$ORACLE_BIN" local --path "$WORK" -q "OPTIMIZE TABLE hits_lz4 FINAL"
        LZ4_COUNT="$("$ORACLE_BIN" local --path "$WORK" -q "SELECT count() FROM hits_lz4" | tr -d '[:space:]')"
        if [[ "$LZ4_COUNT" != "99997497" ]]; then
            echo "error: LZ4 rewrite row count mismatch: got $LZ4_COUNT expected 99997497" >&2
            exit 1
        fi
        read -r LZ4_ACTIVE LZ4_UNIQ < <(
            "$ORACLE_BIN" local --path "$WORK" -q \
                "SELECT count(), uniqExact(name) FROM system.parts WHERE database='default' AND table='hits_lz4' AND active"
        )
        if [[ "$LZ4_ACTIVE" != "$LZ4_UNIQ" || "$LZ4_ACTIVE" -lt 1 ]]; then
            echo "error: LZ4 active part count mismatch: count=$LZ4_ACTIVE uniq=$LZ4_UNIQ" >&2
            exit 1
        fi
        WORK_LZ4_HITS="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$WORK/data/default/hits_lz4")"
        "$ORACLE_BIN" local --path "$WORK" -q \
            "SELECT name FROM system.parts WHERE database='default' AND table='hits_lz4' AND active ORDER BY name" \
            > "$WORK/lz4_active.txt"
        rm -rf "$PARTS_DIR"
        mkdir -p "$PARTS_DIR"
        while IFS= read -r name; do
            [[ -n "$name" ]] || continue
            cp -a --reflink=auto "$WORK_LZ4_HITS/$name" "$PARTS_DIR/"
        done < "$WORK/lz4_active.txt"
        rm -rf "$WORK"

        python3 - "$PARTS_DIR" <<'PY'
import os
import sys

parts_dir = sys.argv[1]
bad = []
checked = 0
part_dirs = 0
for part in sorted(os.listdir(parts_dir)):
    pdir = os.path.join(parts_dir, part)
    if not os.path.isdir(pdir):
        continue
    part_dirs += 1
    for fname in sorted(os.listdir(pdir)):
        if not fname.endswith(".bin") or fname.endswith(".sparse.idx.bin"):
            continue
        path = os.path.join(pdir, fname)
        with open(path, "rb") as fh:
            header = fh.read(25)
        if len(header) < 25:
            continue
        checked += 1
        if header[16] != 0x82:
            bad.append((part, fname, hex(header[16])))
if bad:
    raise SystemExit(f"non-LZ4 column streams found in prepared parts: {bad[:10]}")
if checked == 0:
    raise SystemExit("no column data streams found to verify LZ4")
print(f"Verified {checked} LZ4 column data streams across {part_dirs} part dirs", file=sys.stderr)
PY
        summarize_parts_dir "$PARTS_DIR" "$META_PATH" "$CODEC"
        python3 - "$META_PATH" <<'PY'
import json
import sys

with open(sys.argv[1], "r", encoding="utf-8") as fh:
    meta = json.load(fh)
if meta["total_rows"] != 99997497:
    raise SystemExit(f"expected 99997497 rows, got {meta['total_rows']}")
PY
    else
        echo "==> Reusing cached shared LZ4 source parts at ${PARTS_DIR}"
        summarize_parts_dir "$PARTS_DIR" "$META_PATH" "$CODEC"
    fi
fi

META_ACTIVE_COUNT="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["active_count"])' "$META_PATH")"
META_ROWS="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["total_rows"])' "$META_PATH")"
if [[ "$META_ROWS" != "99997497" ]]; then
    echo "error: prepared parts row count $META_ROWS != 99997497" >&2
    exit 1
fi

# --- BloodHouse scratch DB on the exact active part dirs ---
BH_DB="$REMOTE_ROOT/bh_identical_${CODEC}"
if bh_db_reusable "$BH_DB"; then
    echo "==> Reusing valid BloodHouse scratch DB $BH_DB"
else
    echo "==> Initializing BloodHouse scratch DB $BH_DB"
    rm -rf "$BH_DB"
    mkdir -p "$BH_DB"
    if [[ -x "$SUT_BIN" ]]; then
        "$SUT_BIN" --path "$BH_DB" -q "$(cat "$CREATE_SQL_PATH")"
    else
        python3 "$HTTP_SERVER_PY" \
            --role bloodhouse \
            --binary "$SUT_SERVER_BIN" \
            --db-dir "$BH_DB" \
            --port "$BH_PORT" \
            --create-sql "$CREATE_SQL_PATH" \
            --queries-sql "$QUERIES_SQL_PATH" \
            --init-sql-file "$CREATE_SQL_PATH" \
            --log-dir "$REPORT_DIR/logs_bh_init"
    fi
    BH_HITS="$BH_DB/data/default/hits"
    mkdir -p "$BH_HITS"
    for d in "$PARTS_DIR"/*; do
        cp -a --reflink=auto "$d" "$BH_HITS/"
    done
    if [[ -x "$SUT_BIN" ]]; then
        BH_COUNT="$("$SUT_BIN" --path "$BH_DB" -q "SELECT COUNT(*) FROM hits" | tr -d '[:space:]')"
        echo "==> BloodHouse SELECT COUNT(*) FROM hits = ${BH_COUNT}"
        if [[ "$BH_COUNT" != "99997497" ]]; then
            echo "error: BloodHouse row count mismatch: got $BH_COUNT expected 99997497" >&2
            exit 1
        fi
        if [[ "$SKIP_CHECK_TABLE" -eq 1 ]]; then
            echo "==> BloodHouse CHECK TABLE hits skipped (--skip-check-table)"
        else
            BH_CHECK="$("$SUT_BIN" --path "$BH_DB" -q "CHECK TABLE hits" | tr -d '[:space:]')"
            echo "==> BloodHouse CHECK TABLE hits = ${BH_CHECK}"
            if [[ "$BH_CHECK" != "1" ]]; then
                echo "error: BloodHouse CHECK TABLE hits failed: got $BH_CHECK expected 1" >&2
                exit 1
            fi
        fi
    else
        verify_flags=(--verify-row-count 99997497)
        if [[ "$SKIP_CHECK_TABLE" -eq 0 ]]; then
            verify_flags+=(--check-table)
        else
            echo "==> BloodHouse CHECK TABLE hits skipped (--skip-check-table)"
        fi
        python3 "$HTTP_SERVER_PY" \
            --role bloodhouse \
            --binary "$SUT_SERVER_BIN" \
            --db-dir "$BH_DB" \
            --port "$BH_PORT" \
            --create-sql "$CREATE_SQL_PATH" \
            --queries-sql "$QUERIES_SQL_PATH" \
            --queries "0" \
            --runs 1 \
            "${verify_flags[@]}" \
            --log-dir "$REPORT_DIR/logs_bh_verify"
    fi
fi

# --- ClickHouse scratch DB on the exact same active part dirs ---
CH_DB="$REMOTE_ROOT/ch_identical_${CODEC}"
if ch_db_reusable "$CH_DB"; then
    echo "==> Reusing valid ClickHouse scratch DB $CH_DB"
else
    echo "==> Initializing ClickHouse scratch DB $CH_DB"
    make_ch_db_skeleton "$SRC_CH_DB" "$CH_DB"
    CH_HITS_REAL="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$CH_DB/data/default/hits")"
    for d in "$PARTS_DIR"/*; do
        cp -a --reflink=auto "$d" "$CH_HITS_REAL/"
    done
    CH_COUNT="$("$ORACLE_BIN" local --path "$CH_DB" -q "SELECT count() FROM hits" | tr -d '[:space:]')"
    echo "==> ClickHouse SELECT count() FROM hits = ${CH_COUNT}"
    if [[ "$CH_COUNT" != "99997497" ]]; then
        echo "error: ClickHouse row count mismatch: got $CH_COUNT expected 99997497" >&2
        exit 1
    fi
    read -r CH_ACTIVE CH_UNIQ < <(
        "$ORACLE_BIN" local --path "$CH_DB" -q \
            "SELECT count(), uniqExact(name) FROM system.parts WHERE database='default' AND table='hits' AND active"
    )
    echo "==> ClickHouse active parts=${CH_ACTIVE} unique=${CH_UNIQ} expected=${META_ACTIVE_COUNT}"
    if [[ "$CH_ACTIVE" != "$CH_UNIQ" || "$CH_ACTIVE" != "$META_ACTIVE_COUNT" ]]; then
        echo "error: ClickHouse active part count mismatch (expected ${META_ACTIVE_COUNT})" >&2
        exit 1
    fi
fi
SETUP_AND_CHECK_TABLE_S=$(( $(date +%s) - SETUP_T0 ))
echo "==> setup_and_check_table_s=${SETUP_AND_CHECK_TABLE_S}"

# --- Benchmark BloodHouse ---
MODES=()
case "$MODE" in
    inmem) MODES=(inmem) ;;
    spill|spill-subset) MODES=(spill) ;;
    gate|both) MODES=(inmem spill) ;;
esac

FAIL=0
BH_INMEM_S=0
BH_SPILL_S=0
for mode in "${MODES[@]}"; do
    MODE_T0="$(date +%s)"
    MODE_QUERIES="$QUERIES"
    if [[ "$mode" == "inmem" ]]; then
        MODE_ARGS="--threads 18 --max-bytes-before-external-group-by 25769803776"
    else
        MODE_ARGS="--threads 18 --max-bytes-before-external-group-by 3221225472"
        if [[ "$QUERIES" == "all" && ( "$MODE" == "gate" || "$MODE" == "spill-subset" ) ]]; then
            MODE_QUERIES="$SPILL_SUBSET_QUERIES"
        fi
    fi
    EFFECTIVE_SUT_ARGS="$MODE_ARGS"
    if [[ -n "$SUT_ARGS" ]]; then
        EFFECTIVE_SUT_ARGS="$EFFECTIVE_SUT_ARGS $SUT_ARGS"
    fi
    if [[ "$ENGINE" == "server" ]]; then
        echo "==> BloodHouse server ${CODEC} mode=${mode} queries=${MODE_QUERIES} runs=${RUNS} (HTTP keep-alive)"
        cmd=(
            python3 "$HTTP_SERVER_PY"
            --role bloodhouse
            --binary "$SUT_SERVER_BIN"
            --db-dir "$BH_DB"
            --port "$BH_PORT"
            --queries "$MODE_QUERIES"
            --runs "$RUNS"
            --timeout "$TIMEOUT"
            --codec "$CODEC"
            --mode "$mode"
            --label "bh_${mode}_${CODEC}_server"
            --scale 100m
            --oracle-cache-dir "$ORACLE_REF"
            --oracle-bin "$ORACLE_BIN"
            --oracle-state-dir "$CH_DB"
            --create-sql "$CREATE_SQL_PATH"
            --queries-sql "$QUERIES_SQL_PATH"
            --verify-row-count 99997497
            --log-dir "$REPORT_DIR/logs_bh_${mode}"
            --out "$REPORT_DIR/bh_${mode}_combined.json"
        )
        if [[ -n "$EFFECTIVE_SUT_ARGS" ]]; then
            cmd+=(--server-args "$EFFECTIVE_SUT_ARGS")
        fi
        if [[ -n "$WARMUP_QUERIES" ]]; then
            cmd+=(--warmup-queries "$WARMUP_QUERIES")
        fi
        if ! "${cmd[@]}"; then
            FAIL=1
        fi
        if [[ -f "$REPORT_DIR/bh_${mode}_combined.json" ]]; then
            if ! check_combined_summary "$REPORT_DIR/bh_${mode}_combined.json" "bh_${mode}_${CODEC}_server"; then
                FAIL=1
            fi
        else
            echo "error: missing BloodHouse report $REPORT_DIR/bh_${mode}_combined.json" >&2
            FAIL=1
        fi
    else
        BH_RUN_FILES=()
        for ((r = 1; r <= RUNS; r++)); do
            bh_out="$REPORT_DIR/bh_${mode}_run${r}.json"
            echo "==> BloodHouse ${CODEC} mode=${mode} queries=${MODE_QUERIES} run ${r}/${RUNS}"
            cmd=(
                python3 "$RUN_CB_PY"
                --sut "$SUT_BIN"
                --oracle "$ORACLE_BIN"
                --data-dir "$DATA_DIR"
                --scale 100m
                --format parquet
                --queries "$MODE_QUERIES"
                --timeout "$TIMEOUT"
                --reuse-sut-dir "$BH_DB"
                --oracle-cache-dir "$ORACLE_REF"
                --oracle-state-dir "$CH_DB"
                --create-sql "$CREATE_SQL_PATH"
                --queries-sql "$QUERIES_SQL_PATH"
                --out "$bh_out"
            )
            if [[ -n "$EFFECTIVE_SUT_ARGS" ]]; then
                cmd+=(--sut-args "$EFFECTIVE_SUT_ARGS")
            fi
            if ! "${cmd[@]}"; then
                FAIL=1
            fi
            BH_RUN_FILES+=("$bh_out")
        done
        BH_ALL_PRESENT=1
        for f in "${BH_RUN_FILES[@]}"; do
            if [[ ! -f "$f" ]]; then
                echo "error: missing BloodHouse report $f" >&2
                BH_ALL_PRESENT=0
                FAIL=1
            fi
        done
        if [[ "$BH_ALL_PRESENT" -eq 1 ]]; then
            combine_reports "$REPORT_DIR/bh_${mode}_combined.json" sut_ms "bh_${mode}_${CODEC}" "$CODEC" "$mode" "${BH_RUN_FILES[@]}"
            if ! check_combined_summary "$REPORT_DIR/bh_${mode}_combined.json" "bh_${mode}_${CODEC}"; then
                FAIL=1
            fi
        fi
    fi
    MODE_ELAPSED_S=$(( $(date +%s) - MODE_T0 ))
    if [[ "$mode" == "inmem" ]]; then
        BH_INMEM_S="$MODE_ELAPSED_S"
    else
        BH_SPILL_S="$MODE_ELAPSED_S"
    fi
done

# --- ClickHouse: reuse matching timing baselines ---
if [[ "$ENGINE" == "server" ]]; then
    CH_BASELINE="${SHARED_BASELINES_DIR}/ch_server_identical_${CODEC}.json"
else
    CH_BASELINE="${SHARED_BASELINES_DIR}/ch_identical_${CODEC}.json"
fi
CH_SOURCE="none"
CH_LIVE_S=0
RUN_CH_LIVE=0
CH_BASELINE_STALE=0
CACHED_CH_VERSION=""
CH_BASELINE_READABLE=0
if [[ -f "$CH_BASELINE" ]]; then
    if CACHED_CH_VERSION="$(python3 - "$CH_BASELINE" <<'PY'
import json
import sys

try:
    with open(sys.argv[1], encoding="utf-8") as fh:
        report = json.load(fh)
except (OSError, ValueError):
    sys.exit(1)
if not isinstance(report, dict) or "summary" not in report:
    sys.exit("invalid ClickHouse timing baseline")
print(report.get("oracle_version") or "")
PY
    )"; then
        CH_BASELINE_READABLE=1
        if [[ "$CACHED_CH_VERSION" != "$ORACLE_VERSION" ]]; then
            CH_BASELINE_STALE=1
            if [[ "$SKIP_CH" -eq 1 ]]; then
                action="not refreshing (--skip-ch)"
            else
                action="running ClickHouse live"
            fi
            echo "warning: stale ClickHouse timing baseline $CH_BASELINE (cached version=${CACHED_CH_VERSION:-unknown}, current version=$ORACLE_VERSION); $action" >&2
        fi
    else
        echo "warning: ignoring unreadable ClickHouse timing baseline $CH_BASELINE" >&2
    fi
fi
if [[ "$REFRESH_CH" -eq 1 ]]; then
    RUN_CH_LIVE=1
elif [[ "$SKIP_CH" -eq 1 ]]; then
    RUN_CH_LIVE=0
elif [[ "$CH_BASELINE_READABLE" -eq 0 || "$CH_BASELINE_STALE" -eq 1 ]]; then
    RUN_CH_LIVE=1
fi

if [[ "$RUN_CH_LIVE" -eq 1 ]]; then
    CH_LIVE_T0="$(date +%s)"
    if [[ "$ENGINE" == "server" ]]; then
        echo "==> ClickHouse $ORACLE_VERSION server ${CODEC} live identical-parts queries=${QUERIES} runs=${RUNS} (HTTP keep-alive)"
        cmd=(
            python3 "$HTTP_SERVER_PY"
            --role clickhouse
            --binary "$ORACLE_BIN"
            --db-dir "$CH_DB"
            --port "$CH_PORT"
            --tcp-port "$CH_TCP_PORT"
            --interserver-port "$CH_INTERSERVER_PORT"
            --queries "$QUERIES"
            --runs "$RUNS"
            --timeout "$TIMEOUT"
            --codec "$CODEC"
            --mode "live"
            --label "ch_${CODEC}_server"
            --scale 100m
            --create-sql "$CREATE_SQL_PATH"
            --queries-sql "$QUERIES_SQL_PATH"
            --verify-row-count 99997497
            --log-dir "$REPORT_DIR/logs_ch_server"
            --out "$REPORT_DIR/ch_combined.json"
        )
        if [[ -n "$WARMUP_QUERIES" ]]; then
            cmd+=(--warmup-queries "$WARMUP_QUERIES")
        fi
        if ! "${cmd[@]}"; then
            FAIL=1
        fi
        if [[ -f "$REPORT_DIR/ch_combined.json" ]]; then
            CH_SUMMARY_OK=1
            if ! check_combined_summary "$REPORT_DIR/ch_combined.json" "ch_${CODEC}_server"; then
                FAIL=1
                CH_SUMMARY_OK=0
            fi
            if [[ "$CH_SUMMARY_OK" -eq 1 && "$QUERIES" == "all" ]]; then
                mkdir -p "$SHARED_BASELINES_DIR"
                cp "$REPORT_DIR/ch_combined.json" "$CH_BASELINE"
                echo "==> Saved ClickHouse $ORACLE_VERSION server baseline to ${CH_BASELINE}"
            fi
        else
            echo "error: missing ClickHouse report $REPORT_DIR/ch_combined.json" >&2
            FAIL=1
        fi
    else
        CH_RUN_FILES=()
        for ((r = 1; r <= RUNS; r++)); do
            ch_out="$REPORT_DIR/ch_run${r}.json"
            echo "==> ClickHouse $ORACLE_VERSION ${CODEC} live identical-parts run ${r}/${RUNS}"
            cmd=(
                python3 "$RUN_CB_PY"
                --sut "$SUT_BIN"
                --oracle "$ORACLE_BIN"
                --data-dir "$DATA_DIR"
                --scale 100m
                --format parquet
                --queries "$QUERIES"
                --timeout "$TIMEOUT"
                --oracle-state-dir "$CH_DB"
                --oracle-only
                --create-sql "$CREATE_SQL_PATH"
                --queries-sql "$QUERIES_SQL_PATH"
                --out "$ch_out"
            )
            if ! "${cmd[@]}"; then
                FAIL=1
            fi
            CH_RUN_FILES+=("$ch_out")
        done
        CH_ALL_PRESENT=1
        for f in "${CH_RUN_FILES[@]}"; do
            if [[ ! -f "$f" ]]; then
                echo "error: missing ClickHouse report $f" >&2
                CH_ALL_PRESENT=0
                FAIL=1
            fi
        done
        if [[ "$CH_ALL_PRESENT" -eq 1 ]]; then
            combine_reports "$REPORT_DIR/ch_combined.json" oracle_ms "ch_${CODEC}" "$CODEC" "live" "${CH_RUN_FILES[@]}"
            CH_SUMMARY_OK=1
            if ! check_combined_summary "$REPORT_DIR/ch_combined.json" "ch_${CODEC}"; then
                FAIL=1
                CH_SUMMARY_OK=0
            fi
            if [[ "$CH_SUMMARY_OK" -eq 1 && "$QUERIES" == "all" ]]; then
                mkdir -p "$SHARED_BASELINES_DIR"
                cp "$REPORT_DIR/ch_combined.json" "$CH_BASELINE"
                echo "==> Saved ClickHouse $ORACLE_VERSION baseline to ${CH_BASELINE}"
            fi
        fi
    fi
    CH_SOURCE="live"
    CH_LIVE_S=$(( $(date +%s) - CH_LIVE_T0 ))
else
    if [[ "$NO_CH_BASELINE" -eq 0 && "$CH_BASELINE_READABLE" -eq 1 ]]; then
        cp "$CH_BASELINE" "$REPORT_DIR/ch_combined.json"
        CH_SOURCE="cached"
        echo "==> Using cached ClickHouse ${CACHED_CH_VERSION:-unknown version} baseline ${CH_BASELINE}"
    else
        CH_SOURCE="none"
    fi
fi

REMOTE_ELAPSED_S=$(( $(date +%s) - REMOTE_START_S ))
TOTAL_S=$(( SYNC_BUILD_S + REMOTE_ELAPSED_S ))

# --- Side-by-side summary + summary.json ---
python3 - "$REPORT_DIR" "$META_PATH" "$CODEC" "$CH_SOURCE" "$ENGINE" \
    "$SYNC_BUILD_S" "$SETUP_AND_CHECK_TABLE_S" "$BH_INMEM_S" "$BH_SPILL_S" \
    "$CH_LIVE_S" "$TOTAL_S" "$ORACLE_VERSION" "$CH_BASELINE_STALE" "${MODES[@]}" <<'PY'
import datetime
import json
import os
import sys

report_dir, meta_path, codec_label, ch_source, engine_mode = sys.argv[1:6]
stage_timings = {
    "sync_build_s": int(sys.argv[6]),
    "setup_and_check_table_s": int(sys.argv[7]),
    "bh_inmem_s": int(sys.argv[8]),
    "bh_spill_s": int(sys.argv[9]),
    "ch_live_s": int(sys.argv[10]),
    "total_s": int(sys.argv[11]),
}
oracle_version, baseline_stale = sys.argv[12:14]
baseline_stale = baseline_stale == "1" and ch_source != "live"
modes = sys.argv[14:]
with open(meta_path, "r", encoding="utf-8") as fh:
    meta = json.load(fh)

def load_report(path):
    if not os.path.isfile(path):
        return None
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)

bh_reports = {}
for mode in modes:
    bh_reports[mode] = load_report(os.path.join(report_dir, f"bh_{mode}_combined.json"))
ch_report = None if ch_source == "none" else load_report(os.path.join(report_dir, "ch_combined.json"))

def idx_map(report):
    if report is None:
        return {}
    return {
        r["query_index"]: r
        for r in report.get("results", [])
        if isinstance(r.get("query_index"), int)
    }

print("")
print(
    f"=== Identical-parts ClickBench summary: engine={engine_mode} codec={codec_label} "
    f"active_parts={meta['active_count']} active_gib={meta['active_gib']:.3f} "
    f"rows={meta['total_rows']} ==="
)
for mode in modes:
    report = bh_reports.get(mode)
    if report is None:
        print(f"BloodHouse {mode}: report missing")
        continue
    s = report["summary"]
    t = report.get("timings", {}).get("sut", {})
    if engine_mode == "server":
        print(
            f"BloodHouse server {mode}: passed={s['passed']}/{s['total']} "
            f"total_min_ms={t.get('total_min_ms')} total_med_ms={t.get('total_ms')} "
            f"total_run3_ms={t.get('total_run3_ms')} "
            f"VmHWM={report.get('peak_rss_mib')}MiB runs={report.get('runs')}"
        )
    else:
        print(
            f"BloodHouse {mode}: passed={s['passed']}/{s['total']} "
            f"total_median_ms={t.get('total_ms')} median_ms={t.get('median_ms')} "
            f"max_ms={t.get('max_ms')} runs={report.get('runs')}"
        )
if ch_report is not None:
    s = ch_report["summary"]
    t = ch_report.get("timings", {}).get("oracle", {})
    ch_label = f"ClickHouse {ch_report.get('oracle_version') or 'unknown version'}"
    if engine_mode == "server":
        ch_label += " server"
    if ch_source == "cached":
        ch_label += " (stale cached baseline)" if baseline_stale else " (cached baseline)"
    else:
        ch_label += " (live)"
    if engine_mode == "server":
        print(
            f"{ch_label}: passed={s['passed']}/{s['total']} "
            f"total_min_ms={t.get('total_min_ms')} total_med_ms={t.get('total_ms')} "
            f"total_run3_ms={t.get('total_run3_ms')} "
            f"VmHWM={ch_report.get('peak_rss_mib')}MiB runs={ch_report.get('runs')}"
        )
    else:
        print(
            f"{ch_label}: passed={s['passed']}/{s['total']} "
            f"total_median_ms={t.get('total_ms')} median_ms={t.get('median_ms')} "
            f"max_ms={t.get('max_ms')} runs={ch_report.get('runs')}"
        )

query_indices = set()
bh_present = [r for r in bh_reports.values() if r is not None]
index_sources = bh_present if bh_present else ([ch_report] if ch_report else [])
for report in index_sources:
    for r in report.get("results", []):
        if isinstance(r.get("query_index"), int):
            query_indices.add(r["query_index"])

server_comparisons = {}
if engine_mode == "server":
    ch_by_idx = idx_map(ch_report)
    primary_mode = "inmem" if "inmem" in bh_reports and bh_reports["inmem"] is not None else (modes[0] if modes else None)
    for mode in modes:
        rep = bh_reports.get(mode)
        if rep is None or ch_report is None:
            continue
        bh_by_idx = idx_map(rep)
        common = sorted(set(bh_by_idx) & set(ch_by_idx))
        if not common:
            continue
        bh_min_sum = ch_min_sum = 0.0
        bh_med_sum = ch_med_sum = 0.0
        bh_r3_sum = ch_r3_sum = 0.0
        wins_med = wins_min = 0
        losses = []
        for idx in common:
            b = bh_by_idx[idx]
            c = ch_by_idx[idx]
            bm, cm = b.get("sut_ms"), c.get("oracle_ms")
            bn, cn = b.get("sut_ms_min"), c.get("oracle_ms_min")
            b3, c3 = b.get("sut_ms_run3"), c.get("oracle_ms_run3")
            if isinstance(bm, (int, float)) and isinstance(cm, (int, float)):
                bh_med_sum += bm
                ch_med_sum += cm
                if bm < cm:
                    wins_med += 1
                if bm > cm:
                    losses.append({
                        "id": f"Q{idx}",
                        "query_index": idx,
                        "bh_med_ms": round(bm, 3),
                        "ch_med_ms": round(cm, 3),
                        "delta_ms": round(bm - cm, 3),
                        "ratio": round(bm / cm, 2) if cm > 0 else None,
                    })
            if isinstance(bn, (int, float)) and isinstance(cn, (int, float)):
                bh_min_sum += bn
                ch_min_sum += cn
                if bn < cn:
                    wins_min += 1
            if isinstance(b3, (int, float)) and isinstance(c3, (int, float)):
                bh_r3_sum += b3
                ch_r3_sum += c3
        losses.sort(key=lambda x: x["delta_ms"], reverse=True)
        server_comparisons[mode] = {
            "matched_queries": len(common),
            "wins_median": wins_med,
            "wins_min": wins_min,
            "bh_total_min_ms": round(bh_min_sum, 3),
            "ch_total_min_ms": round(ch_min_sum, 3),
            "bh_total_median_ms": round(bh_med_sum, 3),
            "ch_total_median_ms": round(ch_med_sum, 3),
            "bh_total_run3_ms": round(bh_r3_sum, 3),
            "ch_total_run3_ms": round(ch_r3_sum, 3),
            "ratio_median": round(bh_med_sum / ch_med_sum, 3) if ch_med_sum > 0 else None,
            "ratio_min": round(bh_min_sum / ch_min_sum, 3) if ch_min_sum > 0 else None,
            "ratio_run3": round(bh_r3_sum / ch_r3_sum, 3) if ch_r3_sum > 0 else None,
            "top_losing_queries": losses[:10],
        }
        print(
            f"Scoreboard [{mode}] vs CH server ({len(common)} queries): "
            f"BH_wins(med)={wins_med}/{len(common)} BH_wins(min)={wins_min}/{len(common)} | "
            f"min: {bh_min_sum:.1f} vs {ch_min_sum:.1f}ms ({bh_min_sum / ch_min_sum:.2f}x) | "
            f"med: {bh_med_sum:.1f} vs {ch_med_sum:.1f}ms ({bh_med_sum / ch_med_sum:.2f}x) | "
            f"r3: {bh_r3_sum:.1f} vs {ch_r3_sum:.1f}ms ({bh_r3_sum / ch_r3_sum:.2f}x)"
        )

    header_cols = ["Query"]
    for mode in modes:
        header_cols.extend([f"bh_{mode}_min", f"bh_{mode}_med", f"bh_{mode}_r3"])
    if ch_report is not None:
        header_cols.extend(["ch_min", "ch_med", "ch_r3", f"{primary_mode}_ratio"])
    print("")
    print(" | ".join(header_cols))
    print(" | ".join(["---"] * len(header_cols)))
    for idx in sorted(query_indices):
        row = [f"Q{idx}"]
        for mode in modes:
            match = idx_map(bh_reports.get(mode)).get(idx)
            if match is None:
                row.extend(["-", "-", "-"])
            elif match.get("status") != "pass":
                row.extend(["FAIL", "FAIL", "FAIL"])
            else:
                for key in ("sut_ms_min", "sut_ms", "sut_ms_run3"):
                    v = match.get(key)
                    row.append(f"{v:.1f}" if isinstance(v, (int, float)) else "-")
        if ch_report is not None:
            cm = ch_by_idx.get(idx)
            if cm is None:
                row.extend(["-", "-", "-", "-"])
            elif cm.get("status") != "pass":
                row.extend(["FAIL", "FAIL", "FAIL", "-"])
            else:
                for key in ("oracle_ms_min", "oracle_ms", "oracle_ms_run3"):
                    v = cm.get(key)
                    row.append(f"{v:.1f}" if isinstance(v, (int, float)) else "-")
                pm = idx_map(bh_reports.get(primary_mode)).get(idx) if primary_mode else None
                bv = pm.get("sut_ms") if pm and pm.get("status") == "pass" else None
                cv = cm.get("oracle_ms")
                row.append(f"{bv / cv:.2f}x" if isinstance(bv, (int, float)) and isinstance(cv, (int, float)) and cv > 0 else "-")
        print(" | ".join(row))

    for mode in modes:
        comp = server_comparisons.get(mode)
        if comp and comp["top_losing_queries"]:
            print("")
            print(f"Top losing queries [{mode}] (BH server slower than CH server by median ms):")
            for item in comp["top_losing_queries"]:
                r_str = f"{item['ratio']:.2f}x" if item["ratio"] is not None else "-"
                print(
                    f"  {item['id']}: BH={item['bh_med_ms']:.1f}ms vs CH={item['ch_med_ms']:.1f}ms "
                    f"(+{item['delta_ms']:.1f}ms, {r_str})"
                )
else:
    header_cols = ["Query"]
    for mode in modes:
        header_cols.append(f"bh_{mode}_ms")
    if ch_report is not None:
        header_cols.append("ch_ms")
    for mode in modes:
        header_cols.append(f"bh_{mode}_rss_MiB")
    if ch_report is not None:
        header_cols.append("ch_rss_MiB")
    print("")
    print(" | ".join(header_cols))
    print(" | ".join(["---"] * len(header_cols)))
    for idx in sorted(query_indices):
        row = [f"Q{idx}"]
        for mode in modes:
            report = bh_reports.get(mode)
            if report is None:
                row.append("-")
                continue
            match = next((r for r in report.get("results", []) if r.get("query_index") == idx), None)
            val = match.get("sut_ms") if match else None
            row.append("-" if match is None else "FAIL" if match.get("status") != "pass" else f"{val:.1f}" if isinstance(val, (int, float)) else "-")
        if ch_report is not None:
            match = next((r for r in ch_report.get("results", []) if r.get("query_index") == idx), None)
            val = match.get("oracle_ms") if match else None
            row.append("-" if match is None else "FAIL" if match.get("status") != "pass" else f"{val:.1f}" if isinstance(val, (int, float)) else "-")
        for mode in modes:
            report = bh_reports.get(mode)
            if report is None:
                row.append("-")
                continue
            match = next((r for r in report.get("results", []) if r.get("query_index") == idx), None)
            val = match.get("sut_peak_rss_mib") if match else None
            row.append(f"{val:.0f}" if isinstance(val, (int, float)) else "-")
        if ch_report is not None:
            match = next((r for r in ch_report.get("results", []) if r.get("query_index") == idx), None)
            val = match.get("oracle_peak_rss_mib") if match else None
            row.append(f"{val:.0f}" if isinstance(val, (int, float)) else "-")
        print(" | ".join(row))

summary = {
    "engine": engine_mode,
    "current_oracle_version": oracle_version,
    "clickhouse_baseline_stale": baseline_stale,
    "codec": codec_label,
    "active_parts": meta["active_count"],
    "active_gib": meta["active_gib"],
    "total_rows": meta["total_rows"],
    "runs": next((r.get("runs") for r in bh_reports.values() if r), None),
    "bloodhouse": {
        mode: {
            "report": f"bh_{mode}_combined.json",
            "summary": report.get("summary"),
            "timings": report.get("timings"),
            "peak_rss_mib": report.get("peak_rss_mib"),
            "startup_ms": report.get("startup_ms"),
            **{
                key: report[key]
                for key in ("oracle_cache_stale", "cached_oracle_version", "current_oracle_version")
                if key in report
            },
        }
        for mode, report in bh_reports.items()
        if report is not None
    },
    "clickhouse": None if ch_report is None else {
        "report": "ch_combined.json",
        "source": ch_source,
        "oracle_version": ch_report.get("oracle_version"),
        "summary": ch_report.get("summary"),
        "timings": ch_report.get("timings"),
        "peak_rss_mib": ch_report.get("peak_rss_mib"),
        "startup_ms": ch_report.get("startup_ms"),
    },
    "server_comparisons": server_comparisons if engine_mode == "server" else None,
    "stage_timings": stage_timings,
    "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
}
with open(os.path.join(report_dir, "summary.json"), "w", encoding="utf-8") as fh:
    json.dump(summary, fh, indent=2)
    fh.write("\n")
print("")
print(
    "=== Stage Timings === "
    + " ".join(f"{k}={v}" for k, v in stage_timings.items())
)
print("")
print(f"Wrote {os.path.join(report_dir, 'summary.json')}")
PY

if [[ "$FAIL" -ne 0 ]]; then
    echo "error: one or more benchmark/parity runs failed" >&2
    exit 1
fi
REMOTE_SCRIPT
REMOTE_RC=$?
set -e

mkdir -p "$OUT_DIR"
if [[ "$LOCAL_MODE" -eq 1 ]]; then
    if [[ -d "${REPORT_DIR}" ]]; then
        if [[ "$(cd "${REPORT_DIR}" && pwd)" != "$(cd "${OUT_DIR}" && pwd)" ]]; then
            cp -a "${REPORT_DIR}/." "${OUT_DIR}/"
        fi
        echo "==> Reports copied to ${OUT_DIR}"
    else
        echo "warning: report directory missing: ${REPORT_DIR}" >&2
    fi
else
    if ssh "$REMOTE" "test -d '${REPORT_DIR}'"; then
        if command -v rsync >/dev/null 2>&1; then
            rsync -az "${REMOTE}:${REPORT_DIR}/" "${OUT_DIR}/"
        else
            scp -r "${REMOTE}:${REPORT_DIR}/." "${OUT_DIR}/"
        fi
        echo "==> Reports copied to ${OUT_DIR}"
    else
        echo "warning: remote report directory missing: ${REMOTE}:${REPORT_DIR}" >&2
    fi
fi

if [[ "$REMOTE_RC" -ne 0 ]]; then
    exit "$REMOTE_RC"
fi
if [[ "$LOCAL_MODE" -eq 1 ]]; then
    echo "==> Reports: ${REPORT_DIR}/"
else
    echo "==> Remote reports: ${REMOTE}:${REPORT_DIR}/"
fi
