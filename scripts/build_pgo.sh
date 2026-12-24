#!/usr/bin/env bash
# Build `bloodhouse-local` with a 2-stage Profile-Guided Optimization pipeline.
#
# Stage 1 compiles an instrumented binary with `blood build --pgo generate`.
# The instrumented binary is then trained on a purely synthetic, general
# analytical workload (no ClickBench table/column names or queries) over a
# temporary MergeTree table. Profiles from all training processes are merged
# with llvm-profdata, and Stage 2 compiles the final binary with
# `blood build --pgo use=<merged.profdata>`.
#
# Usage:
#   scripts/build_pgo.sh [--entry apps/bloodhouse_local] [-o dist/bloodhouse-local]
#                        [--opt 3] [--lto thin] [--blood PATH] [--work-dir DIR]
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
INVOKE_PWD="$(pwd)"

ENTRY="apps/bloodhouse_local"
OUT="${REPO_ROOT}/dist/bloodhouse-local"
OPT_LEVEL="3"
LTO_MODE="thin"
BLOOD_BIN=""
WORK_DIR=""

usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Options:
  --entry APP       Workspace entry to build (default: apps/bloodhouse_local)
  -o, --out PATH    Output binary path (default: dist/bloodhouse-local)
  --opt LEVEL       Blood optimization level: 0|1|2|3|s|z (default: 3)
  --lto MODE        Blood LTO mode: off|thin|full (default: thin)
  --blood PATH      Path to the blood compiler (default: blood or \$HOME/.blood/bin/blood)
  --work-dir DIR    Working directory for profiles/scratch (default: mktemp -d;
                    removed on exit)
  -h, --help        Show this help
EOF
}

need_value() {
    if [[ $# -lt 2 ]]; then
        echo "error: $1 requires a value" >&2
        exit 2
    fi
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --entry)
            need_value "$@"
            ENTRY="$2"
            shift 2
            ;;
        --entry=*)
            ENTRY="${1#*=}"
            shift
            ;;
        -o|--out)
            need_value "$@"
            OUT="$2"
            shift 2
            ;;
        --out=*)
            OUT="${1#*=}"
            shift
            ;;
        --opt)
            need_value "$@"
            OPT_LEVEL="$2"
            shift 2
            ;;
        --opt=*)
            OPT_LEVEL="${1#*=}"
            shift
            ;;
        --lto)
            need_value "$@"
            LTO_MODE="$2"
            shift 2
            ;;
        --lto=*)
            LTO_MODE="${1#*=}"
            shift
            ;;
        --blood)
            need_value "$@"
            BLOOD_BIN="$2"
            shift 2
            ;;
        --blood=*)
            BLOOD_BIN="${1#*=}"
            shift
            ;;
        --work-dir)
            need_value "$@"
            WORK_DIR="$2"
            shift 2
            ;;
        --work-dir=*)
            WORK_DIR="${1#*=}"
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

case "$OPT_LEVEL" in
    0|1|2|3|s|z) ;;
    *)
        echo "error: --opt must be one of 0,1,2,3,s,z (got: ${OPT_LEVEL})" >&2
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

if [[ -z "$BLOOD_BIN" ]]; then
    if command -v blood >/dev/null 2>&1; then
        BLOOD_BIN="$(command -v blood)"
    elif [[ -x "${HOME}/.blood/bin/blood" ]]; then
        BLOOD_BIN="${HOME}/.blood/bin/blood"
    else
        echo "error: blood compiler not found; pass --blood PATH" >&2
        exit 1
    fi
fi
if [[ ! -x "$BLOOD_BIN" ]]; then
    echo "error: blood compiler is not executable: ${BLOOD_BIN}" >&2
    exit 1
fi

case "$OUT" in
    /*) ;;
    *) OUT="${INVOKE_PWD}/${OUT}" ;;
esac

if [[ -z "$WORK_DIR" ]]; then
    WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/bloodhouse-pgo.XXXXXX")"
else
    case "$WORK_DIR" in
        /*) ;;
        *) WORK_DIR="${INVOKE_PWD}/${WORK_DIR}" ;;
    esac
    mkdir -p "$WORK_DIR"
fi

cleanup() {
    if [[ -n "$WORK_DIR" && "$WORK_DIR" != "/" && -d "$WORK_DIR" ]]; then
        rm -rf -- "$WORK_DIR"
    fi
}
trap cleanup EXIT

mkdir -p "$WORK_DIR/data"
DATA_DIR="${WORK_DIR}/data"
INSTRUMENTED_BIN="${WORK_DIR}/bloodhouse-local-instrumented"
TSV_FILE="${WORK_DIR}/pgo_rows.tsv"
QUERIES_FILE="${WORK_DIR}/training_queries.sql"
MERGED_PROFDATA="${WORK_DIR}/merged.profdata"

echo "==> Building PGO target with Blood: $("$BLOOD_BIN" --version)"
echo "    entry=${ENTRY} opt=${OPT_LEVEL} lto=${LTO_MODE} out=${OUT}"
echo "    work-dir=${WORK_DIR}"

# ---------------------------------------------------------------------------
# Synthetic data: 120,000 rows with integer, date, datetime, float, and string
# columns. Deterministic and completely general (no ClickBench names).
# `s` and `uid` have ~100,000 and ~110,000 distinct values so two-level
# aggregation tables and adaptive radix scatter are profiled too.
# ---------------------------------------------------------------------------
python3 - "$TSV_FILE" <<'PY'
import datetime
import random
import sys

out_path = sys.argv[1]
n = 120000
rng = random.Random(20241223)
base_date = datetime.date(2020, 1, 1)
base_dt = datetime.datetime(2020, 1, 1, 0, 0, 0)
tags = ["alpha", "beta", "gamma", "delta", "epsilon"]

with open(out_path, "w", encoding="utf-8") as f:
    for i in range(n):
        grp = i % 16
        sub = (i // 16) % 8
        cat = (i * 37 + 11) % 1000
        uid = i % 110000
        flag = 1 if (i % 7 in (0, 1)) else 0
        n1 = rng.randint(-2000, 5000)
        n2 = rng.randint(-500, 1500)
        score = round(rng.uniform(-100.0, 1000.0), 3)
        d = base_date + datetime.timedelta(days=(i * 13) % 1500)
        dt = base_dt + datetime.timedelta(seconds=(i * 97) % 40000000)
        if i % 20 < 3:
            s = ""
        elif i % 17 == 0:
            s = f"m{i % 100000}-short-{i}"
        else:
            s = f"http://host-{i % 100000}.example.org/page/{i}?token-{i % 211}"
        tag = tags[i % len(tags)]
        fields = [
            str(i), str(grp), str(sub), str(cat), str(uid), str(flag),
            str(n1), str(n2), str(score), d.isoformat(),
            dt.strftime("%Y-%m-%d %H:%M:%S"), s, tag,
        ]
        f.write("\t".join(fields) + "\n")
PY

cat > "$QUERIES_FILE" <<'SQL'
SELECT COUNT(*) FROM pgo_bench
SELECT COUNT(*) FROM pgo_bench WHERE flag <> 0
SELECT SUM(n1), COUNT(*), AVG(score), MIN(d), MAX(d) FROM pgo_bench
SELECT AVG(uid), SUM(n2), MIN(score), MAX(score) FROM pgo_bench
SELECT COUNT(DISTINCT uid) FROM pgo_bench
SELECT COUNT(DISTINCT s) FROM pgo_bench
SELECT COUNT(DISTINCT tag) FROM pgo_bench
SELECT COUNT(*) FROM pgo_bench WHERE n1 > 100 AND n2 < 500 AND grp IN (1, 2, 3, 4)
SELECT COUNT(*), SUM(n1) FROM pgo_bench WHERE d >= '2021-01-01' AND d <= '2023-12-31' AND flag = 0
SELECT COUNT(*) FROM pgo_bench WHERE dt >= '2021-06-01 00:00:00' AND dt < '2022-01-01 00:00:00'
SELECT COUNT(*) FROM pgo_bench WHERE tag = 'alpha' AND s <> ''
SELECT COUNT(*) FROM pgo_bench WHERE s LIKE '%alpha%'
SELECT tag, MIN(s), COUNT(*) AS c FROM pgo_bench WHERE s LIKE '%example%' AND s NOT LIKE '%.beta.%' AND tag <> '' GROUP BY tag ORDER BY c DESC LIMIT 20
SELECT REGEXP_REPLACE(s, '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS host, AVG(length(s)) AS l, COUNT(*) AS c, MIN(s) FROM pgo_bench WHERE s <> '' GROUP BY host HAVING COUNT(*) > 100 ORDER BY l DESC LIMIT 20
SELECT extract(s, 'token-([0-9]+)') AS tok, COUNT(*) FROM pgo_bench WHERE match(s, 'token-[0-9]+') GROUP BY tok ORDER BY COUNT(*) DESC LIMIT 20
SELECT grp, COUNT(*) FROM pgo_bench WHERE flag <> 0 GROUP BY grp ORDER BY COUNT(*) DESC
SELECT tag, COUNT(DISTINCT uid) AS u FROM pgo_bench GROUP BY tag ORDER BY u DESC LIMIT 10
SELECT uid, COUNT(*) FROM pgo_bench GROUP BY uid ORDER BY COUNT(*) DESC LIMIT 20
SELECT s, COUNT(*) AS c FROM pgo_bench GROUP BY s ORDER BY c DESC LIMIT 20
SELECT grp, cat, COUNT(*) AS c, SUM(n1), AVG(score) FROM pgo_bench GROUP BY grp, cat ORDER BY c DESC LIMIT 20
SELECT grp, sub, flag, cat % 32 AS bucket, COUNT(*) AS c FROM pgo_bench GROUP BY grp, sub, flag, bucket ORDER BY c DESC LIMIT 20
SELECT grp, tag, COUNT(*) AS c, COUNT(DISTINCT uid) FROM pgo_bench GROUP BY grp, tag ORDER BY c DESC LIMIT 20
SELECT grp, tag, cat, n1 % 11 AS m, COUNT(*) AS c, SUM(score), MIN(s), MAX(s) FROM pgo_bench GROUP BY grp, tag, cat, m ORDER BY c DESC LIMIT 20
SELECT id, n1, score, s FROM pgo_bench ORDER BY score DESC, id LIMIT 20
SELECT s FROM pgo_bench WHERE s <> '' ORDER BY dt LIMIT 20
SELECT CASE WHEN n1 > 500 THEN 'high' WHEN n1 > 0 THEN 'mid' ELSE 'low' END AS band, if(flag = 1, 'yes', 'no') AS fl, SUM(n1 * 2 + n2) AS total, AVG(score + 1.5), COUNT(*) FROM pgo_bench GROUP BY band, fl ORDER BY total DESC LIMIT 20
SELECT cat, AVG(length(s)) AS l, COUNT(*) AS c FROM pgo_bench WHERE s <> '' GROUP BY cat HAVING COUNT(*) > 50 ORDER BY l DESC LIMIT 20
SELECT toYear(d) AS y, toMonth(d) AS m, COUNT(*) FROM pgo_bench GROUP BY y, m ORDER BY y, m LIMIT 50
SELECT DATE_TRUNC('minute', dt) AS minute_bucket, COUNT(*) FROM pgo_bench WHERE flag = 0 GROUP BY minute_bucket ORDER BY minute_bucket LIMIT 20
SELECT DISTINCT tag FROM pgo_bench ORDER BY tag LIMIT 20
SELECT grp, COUNT(*) FROM pgo_bench GROUP BY grp HAVING COUNT(*) > 100 ORDER BY grp
SELECT cat, SUM(n1), COUNT(*) FROM pgo_bench WHERE grp >= 4 AND score > 10 GROUP BY cat ORDER BY COUNT(*) DESC LIMIT 20
SELECT length(s), COUNT(*) FROM pgo_bench GROUP BY length(s) ORDER BY COUNT(*) DESC LIMIT 20
SELECT s, MIN(d), MAX(dt), COUNT(*) FROM pgo_bench WHERE s LIKE 'http%' GROUP BY s ORDER BY COUNT(*) DESC LIMIT 20
SELECT s, COUNT(*) AS c FROM pgo_bench GROUP BY s LIMIT 10
SELECT grp, s, COUNT(*) AS c FROM pgo_bench GROUP BY grp, s LIMIT 10
SELECT id, cat, COUNT(*) AS c, SUM(flag), AVG(n1) FROM pgo_bench GROUP BY id, cat LIMIT 10
SELECT id, id - 1, id - 2, COUNT(*) AS c FROM pgo_bench GROUP BY id, id - 1, id - 2 ORDER BY id LIMIT 10
SELECT CASE WHEN n1 < -1500 THEN 'c0' WHEN n1 < -500 THEN 'c1' WHEN n1 < 0 THEN 'c2' WHEN n1 < 1000 THEN 'c3' WHEN n1 < 2000 THEN 'c4' WHEN n1 < 3500 THEN 'c5' ELSE 'c6' END AS band, COUNT(*) AS c, SUM(n2) FROM pgo_bench GROUP BY band ORDER BY band LIMIT 20
SELECT * FROM pgo_bench WHERE s LIKE '%example%' ORDER BY dt LIMIT 10
SELECT s FROM pgo_bench WHERE s <> '' ORDER BY s LIMIT 10
SELECT grp, COUNT(DISTINCT uid) AS u FROM pgo_bench GROUP BY grp ORDER BY grp
SELECT COUNT(DISTINCT s) FROM pgo_bench
SELECT s, COUNT(*) AS c, SUM(n1) AS total FROM pgo_bench GROUP BY s ORDER BY c DESC LIMIT 20 -- spill
SQL

cd "$REPO_ROOT"

echo "==> [PGO 1/3] Building instrumented binary ..."
"$BLOOD_BIN" pkg fetch
"$BLOOD_BIN" build "$ENTRY" --release --opt "$OPT_LEVEL" --lto "$LTO_MODE" --pgo generate -o "$INSTRUMENTED_BIN"

echo "==> [PGO 2/3] Training on synthetic general analytical workload ..."
export LLVM_PROFILE_FILE="${WORK_DIR}/prof_%p.profraw"

"$INSTRUMENTED_BIN" --path "$DATA_DIR" -q "CREATE TABLE pgo_bench (
    id UInt64,
    grp UInt32,
    sub UInt16,
    cat UInt32,
    uid UInt64,
    flag UInt8,
    n1 Int64,
    n2 Int64,
    score Float64,
    d Date,
    dt DateTime,
    s String,
    tag String
) ENGINE = MergeTree ORDER BY id" >/dev/null

"$INSTRUMENTED_BIN" --path "$DATA_DIR" -q "INSERT INTO pgo_bench FORMAT TabSeparated" < "$TSV_FILE" >/dev/null

query_count=0
spill_query_count=0
while IFS= read -r query; do
    if [[ -z "$query" || "$query" == \#* ]]; then
        continue
    fi
    query_count=$((query_count + 1))
    if [[ "$query" == *"-- spill" ]]; then
        spill_query="${query% -- spill}"
        spill_query_count=$((spill_query_count + 1))
        "$INSTRUMENTED_BIN" --path "$DATA_DIR" \
            --max-bytes-before-external-group-by 8388608 \
            -q "$spill_query" >/dev/null
    else
        "$INSTRUMENTED_BIN" --path "$DATA_DIR" -q "$query" >/dev/null
    fi
done < "$QUERIES_FILE"
echo "    executed ${query_count} synthetic analytical training queries (${spill_query_count} under 8 MiB spill budget)"

PROFDATA_CMD=()
if [[ -n "${LLVM_PROFDATA:-}" ]]; then
    if command -v "$LLVM_PROFDATA" >/dev/null 2>&1; then
        PROFDATA_CMD=("$(command -v "$LLVM_PROFDATA")")
    elif [[ -x "$LLVM_PROFDATA" ]]; then
        PROFDATA_CMD=("$LLVM_PROFDATA")
    fi
fi
if [[ ${#PROFDATA_CMD[@]} -eq 0 ]]; then
    for candidate in llvm-profdata llvm-profdata-21 llvm-profdata-18 llvm-profdata-17; do
        if command -v "$candidate" >/dev/null 2>&1; then
            PROFDATA_CMD=("$(command -v "$candidate")")
            break
        fi
    done
fi
if [[ ${#PROFDATA_CMD[@]} -eq 0 ]] && command -v xcrun >/dev/null 2>&1; then
    if xcrun llvm-profdata --version >/dev/null 2>&1; then
        PROFDATA_CMD=(xcrun llvm-profdata)
    fi
fi
if [[ ${#PROFDATA_CMD[@]} -eq 0 ]]; then
    echo "error: llvm-profdata not found (tried llvm-profdata, llvm-profdata-21, llvm-profdata-18, llvm-profdata-17, xcrun llvm-profdata)" >&2
    exit 1
fi

mapfile -t PROFRAW_FILES < <(find "$WORK_DIR" -maxdepth 1 -type f -name '*.profraw' | sort)
if [[ ${#PROFRAW_FILES[@]} -eq 0 ]]; then
    echo "error: no .profraw files produced in ${WORK_DIR}" >&2
    exit 1
fi

echo "==> Merging ${#PROFRAW_FILES[@]} profile(s) with ${PROFDATA_CMD[*]} ..."
"${PROFDATA_CMD[@]}" merge -o "$MERGED_PROFDATA" "${PROFRAW_FILES[@]}"
if [[ ! -s "$MERGED_PROFDATA" ]]; then
    echo "error: merged profile is missing or empty: ${MERGED_PROFDATA}" >&2
    exit 1
fi

echo "==> [PGO 3/3] Building final optimized binary ..."
mkdir -p "$(dirname "$OUT")"
"$BLOOD_BIN" build "$ENTRY" --release --opt "$OPT_LEVEL" --lto "$LTO_MODE" --pgo use="$MERGED_PROFDATA" -o "$OUT"

echo "==> Smoke-testing final binary ..."
"$OUT" --version
smoke_result="$("$OUT" -q "SELECT 1 + 1")"
if [[ "$smoke_result" != "2" ]]; then
    echo "error: smoke query returned '${smoke_result}' (expected '2')" >&2
    exit 1
fi
echo "    SELECT 1 + 1 => ${smoke_result}"
binary_size="$(wc -c < "$OUT" | tr -d '[:space:]')"
echo "==> PGO build complete: ${OUT} (${binary_size} bytes)"
