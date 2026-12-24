#!/usr/bin/env bash
# Run the BloodHouse ClickBench differential harness on the remote `rust-worker`
# VM at 10M or 100M rows.
#
# The script:
#   1. rsyncs this repository to rust-worker (excluding local build/data dirs),
#   2. builds `bloodhouse-local` natively on rust-worker with Blood 0.0.19,
#   3. runs run_clickbench.py against the preloaded Parquet dataset and the
#      precomputed ClickHouse 27.1 oracle cache, capturing per-query timings,
#      peak RSS (MiB), and --trace waterfals,
#   4. copies the structured JSON report back next to this script.
#
# Environment overrides:
#   BENCH_REMOTE      SSH host (default: rust-worker)
#   BENCH_REMOTE_DIR  Remote build/work directory (default:
#                     $HOME/builds/bloodhouse/bench100m)
#   BENCH_TIMEOUT     per-query timeout seconds (default: 600)
#   BENCH_SUT_ARGS    extra args for bloodhouse-local (default: empty)
#   BENCH_OPT         Blood optimizer level for the SUT build (default: 3)
#   BENCH_LTO         Blood LTO mode for the SUT build (default: thin)
#   BENCH_PGO         Set to 1 to build the SUT with 2-stage PGO (default: 0)
set -euo pipefail

export TZ=UTC

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

REMOTE="${BENCH_REMOTE:-rust-worker}"
SCALE="100m"
QUERIES="all"
TIMEOUT="${BENCH_TIMEOUT:-600}"
SUT_ARGS="${BENCH_SUT_ARGS:-}"
OPT_LEVEL="${BENCH_OPT:-3}"
LTO_MODE="${BENCH_LTO:-thin}"
PGO="${BENCH_PGO:-0}"
REMOTE_DIR_OVERRIDE="${BENCH_REMOTE_DIR:-}"
SUT_STATE_DIR_OVERRIDE=""
REPORT_LOCAL_OVERRIDE=""
FRESH=0
SKIP_BUILD=0
FETCH_REPORT=1

usage() {
    cat <<EOF
Usage: $(basename "$0") [--scale 10m|100m] [OPTIONS]

Options:
  --scale SCALE     Dataset scale: 10m or 100m (default: 100m)
  --queries SPEC    Query indices for run_clickbench.py (default: all)
  --timeout SECS    Per-query timeout in seconds (default: ${TIMEOUT})
  --sut-args ARGS   Extra arguments passed to bloodhouse-local (e.g.
                    "--threads 18 --max-bytes-before-external-group-by 4294967296")
  --sut-state-dir PATH  Remote SUT state directory to reuse (default:
                    \$HOME/builds/bloodhouse/bench100m/sut_state_<scale>)
  --report-local PATH   Local path to copy the JSON report to
  --remote-dir PATH     Remote build/work directory (default:
                    \$HOME/builds/bloodhouse/bench100m; env: BENCH_REMOTE_DIR)
  --lto MODE        Blood LTO mode: off, thin, or full (default: ${LTO_MODE};
                    env: BENCH_LTO)
  --pgo             Build the SUT with 2-stage PGO (env: BENCH_PGO=1)
  --fresh           Remove the remote SUT state directory before loading
  --skip-build      Skip rsync + Blood rebuild, reuse the existing remote binary
  --no-fetch        Do not copy the JSON report back to this checkout
  -h, --help        Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --scale)
            [[ $# -ge 2 ]] || { echo "error: --scale requires a value" >&2; exit 2; }
            SCALE="$2"
            shift 2
            ;;
        --scale=*)
            SCALE="${1#*=}"
            shift
            ;;
        --queries)
            [[ $# -ge 2 ]] || { echo "error: --queries requires a value" >&2; exit 2; }
            QUERIES="$2"
            shift 2
            ;;
        --queries=*)
            QUERIES="${1#*=}"
            shift
            ;;
        --timeout)
            [[ $# -ge 2 ]] || { echo "error: --timeout requires a value" >&2; exit 2; }
            TIMEOUT="$2"
            shift 2
            ;;
        --timeout=*)
            TIMEOUT="${1#*=}"
            shift
            ;;
        --sut-args)
            [[ $# -ge 2 ]] || { echo "error: --sut-args requires a value" >&2; exit 2; }
            SUT_ARGS="$2"
            shift 2
            ;;
        --sut-args=*)
            SUT_ARGS="${1#*=}"
            shift
            ;;
        --sut-state-dir)
            [[ $# -ge 2 ]] || { echo "error: --sut-state-dir requires a value" >&2; exit 2; }
            SUT_STATE_DIR_OVERRIDE="$2"
            shift 2
            ;;
        --sut-state-dir=*)
            SUT_STATE_DIR_OVERRIDE="${1#*=}"
            shift
            ;;
        --report-local)
            [[ $# -ge 2 ]] || { echo "error: --report-local requires a value" >&2; exit 2; }
            REPORT_LOCAL_OVERRIDE="$2"
            shift 2
            ;;
        --report-local=*)
            REPORT_LOCAL_OVERRIDE="${1#*=}"
            shift
            ;;
        --remote-dir)
            [[ $# -ge 2 ]] || { echo "error: --remote-dir requires a value" >&2; exit 2; }
            REMOTE_DIR_OVERRIDE="$2"
            shift 2
            ;;
        --remote-dir=*)
            REMOTE_DIR_OVERRIDE="${1#*=}"
            shift
            ;;
        --lto)
            [[ $# -ge 2 ]] || { echo "error: --lto requires a value" >&2; exit 2; }
            LTO_MODE="$2"
            shift 2
            ;;
        --lto=*)
            LTO_MODE="${1#*=}"
            shift
            ;;
        --pgo)
            PGO=1
            shift
            ;;
        --fresh)
            FRESH=1
            shift
            ;;
        --skip-build)
            SKIP_BUILD=1
            shift
            ;;
        --no-fetch)
            FETCH_REPORT=0
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "error: unknown argument: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

case "$SCALE" in
    10m|100m) ;;
    *)
        echo "error: --scale must be 10m or 100m (got: ${SCALE})" >&2
        exit 2
        ;;
esac

case "$LTO_MODE" in
    off|thin|full) ;;
    *)
        echo "error: --lto must be off, thin, or full (got: ${LTO_MODE})" >&2
        exit 2
        ;;
esac

case "$PGO" in
    1|true|TRUE|yes|YES) PGO=1 ;;
    0|""|false|FALSE|no|NO) PGO=0 ;;
    *)
        echo "error: BENCH_PGO must be 0 or 1 (got: ${PGO})" >&2
        exit 2
        ;;
esac

REMOTE_HOME="$(ssh "$REMOTE" 'printf %s "$HOME"')"
if [[ -z "$REMOTE_HOME" ]]; then
    echo "error: could not determine remote HOME on ${REMOTE}" >&2
    exit 1
fi

if [[ -n "$REMOTE_DIR_OVERRIDE" ]]; then
    case "$REMOTE_DIR_OVERRIDE" in
        "~")
            REMOTE_ROOT="${REMOTE_HOME}"
            ;;
        "~/"*)
            REMOTE_ROOT="${REMOTE_HOME}/${REMOTE_DIR_OVERRIDE:2}"
            ;;
        /*)
            REMOTE_ROOT="${REMOTE_DIR_OVERRIDE}"
            ;;
        *)
            REMOTE_ROOT="${REMOTE_HOME}/${REMOTE_DIR_OVERRIDE}"
            ;;
    esac
else
    REMOTE_ROOT="${REMOTE_HOME}/builds/bloodhouse/bench100m"
fi
SUT_BIN="${REMOTE_ROOT}/bloodhouse-local"
ORACLE_BIN="${REMOTE_HOME}/data/clickbench/bin/clickhouse"
DATA_DIR="${REMOTE_HOME}/data/clickbench/hits_100m_parquet"
CACHE_DIR="${REMOTE_HOME}/data/clickbench/oracle_${SCALE}_ref"
ORACLE_STATE_DIR="${REMOTE_HOME}/data/clickbench/ch_${SCALE}_db"
if [[ -n "$SUT_STATE_DIR_OVERRIDE" ]]; then
    SUT_STATE_DIR="$SUT_STATE_DIR_OVERRIDE"
else
    SUT_STATE_DIR="${REMOTE_ROOT}/sut_state_${SCALE}"
fi
TRACE_DIR="${REMOTE_ROOT}/traces_${SCALE}"
REPORT_REMOTE="${REMOTE_ROOT}/report_${SCALE}.json"
if [[ -n "$REPORT_LOCAL_OVERRIDE" ]]; then
    REPORT_LOCAL="$REPORT_LOCAL_OVERRIDE"
else
    REPORT_LOCAL="${SCRIPT_DIR}/bench_${SCALE}_report.json"
fi

if [[ "$SKIP_BUILD" -eq 0 ]]; then
    echo "==> Syncing ${REPO_ROOT} -> ${REMOTE}:${REMOTE_ROOT}/"
    ssh "$REMOTE" "mkdir -p '${REMOTE_ROOT}'"
    if command -v rsync >/dev/null 2>&1; then
        rsync -az --delete \
            --exclude='.git/' \
            --exclude='.blood/cache/' \
            --exclude='.blood/store-main/k2-cache/' \
            --exclude='dist/' \
            --exclude='target/' \
            --exclude='oracle/bin/' \
            --exclude='oracle/clickbench/data/' \
            --exclude='oracle/clickbench/*.json' \
            --exclude='__pycache__/' \
            --exclude='bloodhouse-local' \
            --exclude='sut_state_*/' \
            --exclude='traces_*/' \
            --exclude='report_*.json' \
            "${REPO_ROOT}/" "${REMOTE}:${REMOTE_ROOT}/"
    else
        # Fallback for hosts without a local rsync binary: stream a tarball.
        tar -czf - -C "${REPO_ROOT}" \
            --exclude='./.git' \
            --exclude='./.blood/cache' \
            --exclude='./.blood/store-main/k2-cache' \
            --exclude='./dist' \
            --exclude='./target' \
            --exclude='./oracle/bin' \
            --exclude='./oracle/clickbench/data' \
            --exclude='./oracle/clickbench/*.json' \
            --exclude='__pycache__' \
            --exclude='./bloodhouse-local' \
            --exclude='./sut_state_*' \
            --exclude='./traces_*' \
            --exclude='./report_*.json' \
            . | ssh "$REMOTE" "tar -xzf - -C '${REMOTE_ROOT}'"
    fi

    if [[ "$PGO" -eq 1 ]]; then
        echo "==> Building bloodhouse-local (PGO) --release --opt ${OPT_LEVEL} --lto ${LTO_MODE} on ${REMOTE}"
        ssh "$REMOTE" "bash -lc 'set -euo pipefail; cd \"${REMOTE_ROOT}\"; \"${REMOTE_HOME}/.blood/bin/blood\" pkg fetch; bash scripts/build_pgo.sh --blood \"${REMOTE_HOME}/.blood/bin/blood\" --opt ${OPT_LEVEL} --lto ${LTO_MODE} -o \"${SUT_BIN}\"'"
    else
        echo "==> Building bloodhouse-local --release --opt ${OPT_LEVEL} --lto ${LTO_MODE} on ${REMOTE}"
        ssh "$REMOTE" "bash -lc 'set -euo pipefail; cd \"${REMOTE_ROOT}\"; \"${REMOTE_HOME}/.blood/bin/blood\" pkg fetch; \"${REMOTE_HOME}/.blood/bin/blood\" build apps/bloodhouse_local --release --opt ${OPT_LEVEL} --lto ${LTO_MODE} -o \"${SUT_BIN}\"'"
    fi
fi

if [[ "$FRESH" -eq 1 ]]; then
    echo "==> Clearing remote SUT state ${SUT_STATE_DIR}"
    ssh "$REMOTE" "rm -rf '${SUT_STATE_DIR}' '${TRACE_DIR}'"
fi

echo "==> Running ClickBench ${SCALE} differential benchmark on ${REMOTE}"
quoted_args=""
for arg in \
    "$REMOTE_ROOT" "$SUT_BIN" "$ORACLE_BIN" "$DATA_DIR" "$CACHE_DIR" \
    "$ORACLE_STATE_DIR" "$SUT_STATE_DIR" "$TRACE_DIR" "$REPORT_REMOTE" \
    "$SCALE" "$QUERIES" "$TIMEOUT" "$SUT_ARGS"; do
    quoted_args+="$(printf '%q' "$arg") "
done
ssh "$REMOTE" "bash -s -- ${quoted_args}" <<'REMOTE_SCRIPT'
set -euo pipefail
export TZ=UTC

REPO_DIR="$1"
SUT_BIN="$2"
ORACLE_BIN="$3"
DATA_DIR="$4"
CACHE_DIR="$5"
ORACLE_STATE_DIR="$6"
SUT_STATE_DIR="$7"
TRACE_DIR="$8"
REPORT_PATH="$9"
SCALE="${10}"
QUERIES="${11}"
TIMEOUT="${12}"
SUT_ARGS="${13}"

cd "$REPO_DIR"
mkdir -p "$(dirname "$REPORT_PATH")" "$TRACE_DIR"

cmd=(
    python3 oracle/clickbench/run_clickbench.py
    --sut "$SUT_BIN"
    --oracle "$ORACLE_BIN"
    --data-dir "$DATA_DIR"
    --scale "$SCALE"
    --format parquet
    --queries "$QUERIES"
    --timeout "$TIMEOUT"
    --reuse-sut-dir "$SUT_STATE_DIR"
    --trace-dir "$TRACE_DIR"
    --out "$REPORT_PATH"
)

if [[ -n "$SUT_ARGS" ]]; then
    cmd+=(--sut-args "$SUT_ARGS")
fi

if [[ -f "$CACHE_DIR/oracle_${SCALE}_summary.json" ]]; then
    cmd+=(--oracle-cache-dir "$CACHE_DIR")
else
    echo "warning: oracle cache summary not found at $CACHE_DIR/oracle_${SCALE}_summary.json; running oracle live" >&2
fi

if [[ -d "$ORACLE_STATE_DIR" ]]; then
    cmd+=(--oracle-state-dir "$ORACLE_STATE_DIR")
fi

"${cmd[@]}"
REMOTE_SCRIPT

if [[ "$FETCH_REPORT" -eq 1 ]]; then
    if command -v rsync >/dev/null 2>&1; then
        rsync -az "${REMOTE}:${REPORT_REMOTE}" "$REPORT_LOCAL"
    else
        scp "${REMOTE}:${REPORT_REMOTE}" "$REPORT_LOCAL"
    fi
    echo "==> Report copied to ${REPORT_LOCAL}"
fi
echo "==> Remote report: ${REMOTE}:${REPORT_REMOTE}"
echo "==> Remote traces: ${REMOTE}:${TRACE_DIR}/"
