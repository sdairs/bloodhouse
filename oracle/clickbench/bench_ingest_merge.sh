#!/usr/bin/env bash
# Fresh Parquet ingest & compaction benchmark comparing ClickHouse and
# BloodHouse on the remote rust-worker VM.
#
# Safety: ~/data/clickbench/ch_100m_db and ~/data/clickbench/bh_100m_db are
# never opened or modified; all ingest state lives in fresh scratch dirs under
# --remote-dir.
set -euo pipefail

export TZ=UTC

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

REMOTE="rust-worker"
LOCAL_MODE=0
REMOTE_DIR_OVERRIDE=""
SCALE="100m"
SKIP_BUILD=0
SKIP_CH=0
REFRESH_CH=0
BH_ARGS=""
OUT_LOCAL=""
LTO_MODE="thin"
OPT_LEVEL="3"

usage() {
    cat <<EOF
Usage: $(basename "$0") [OPTIONS]

Options:
  --remote HOST       SSH host (default: ${REMOTE}; auto-local when already on HOST)
  --local             Run directly on this host without SSH/rsync
  --remote-dir PATH   Work/build dir (default: \$HOME/builds/bloodhouse/p5_w5a)
  --scale SCALE       10m or 100m Parquet dataset (default: 100m)
  --skip-build        Reuse the existing remote bloodhouse-local binary
  --skip-ch           Never run ClickHouse ingest live (use cached baseline if present)
  --refresh-ch        Re-run ClickHouse ingest even if the baseline version matches
  --bh-args ARGS      Extra arguments passed to bloodhouse-local
  --out LOCAL_JSON    Fetch the remote JSON report to this local path
  --lto MODE          Blood LTO mode: off, thin, or full (default: ${LTO_MODE})
  --opt LEVEL         Blood optimizer level (default: ${OPT_LEVEL})
  -h, --help          Show this help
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
        --scale)
            [[ $# -ge 2 ]] || { echo "error: --scale requires a value" >&2; exit 2; }
            SCALE="$2"; shift 2 ;;
        --scale=*)
            SCALE="${1#*=}"; shift ;;
        --skip-build)
            SKIP_BUILD=1; shift ;;
        --skip-ch)
            SKIP_CH=1; shift ;;
        --refresh-ch)
            REFRESH_CH=1; shift ;;
        --bh-args)
            [[ $# -ge 2 ]] || { echo "error: --bh-args requires a value" >&2; exit 2; }
            BH_ARGS="$2"; shift 2 ;;
        --bh-args=*)
            BH_ARGS="${1#*=}"; shift ;;
        --out)
            [[ $# -ge 2 ]] || { echo "error: --out requires a value" >&2; exit 2; }
            OUT_LOCAL="$2"; shift 2 ;;
        --out=*)
            OUT_LOCAL="${1#*=}"; shift ;;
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
        -h|--help)
            usage; exit 0 ;;
        *)
            echo "error: unknown argument: $1" >&2
            usage >&2
            exit 2 ;;
    esac
done

case "$SCALE" in
    10m|100m) ;;
    *) echo "error: --scale must be 10m or 100m (got: ${SCALE})" >&2; exit 2 ;;
esac
case "$LTO_MODE" in
    off|thin|full) ;;
    *) echo "error: --lto must be off, thin, or full (got: ${LTO_MODE})" >&2; exit 2 ;;
esac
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
ORACLE_BIN="${REMOTE_HOME}/data/clickbench/bin/clickhouse"
DATA_DIR="${REMOTE_HOME}/data/clickbench/hits_100m_parquet"
SRC_CH_DB="${REMOTE_HOME}/data/clickbench/ch_100m_db"
SRC_BH_DB="${REMOTE_HOME}/data/clickbench/bh_100m_db"
SHARED_BASELINES_DIR="${REMOTE_HOME}/data/clickbench/baselines"
REPORT_REMOTE="${REMOTE_ROOT}/ingest_merge_report_${SCALE}.json"

if [[ "$REMOTE_ROOT" == "$SRC_CH_DB" || "$REMOTE_ROOT" == "$SRC_CH_DB/"* ||
      "$REMOTE_ROOT" == "$SRC_BH_DB" || "$REMOTE_ROOT" == "$SRC_BH_DB/"* ]]; then
    echo "error: refusing to use a source ClickBench DB as remote work dir" >&2
    exit 2
fi

if [[ "$SKIP_BUILD" -eq 0 ]]; then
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
        echo "==> Building bloodhouse-local --release --opt ${OPT_LEVEL} --lto ${LTO_MODE} locally"
        (
            cd "${REPO_ROOT}"
            "${REMOTE_HOME}/.blood/bin/blood" pkg fetch
            "${REMOTE_HOME}/.blood/bin/blood" build apps/bloodhouse_local --release --opt "${OPT_LEVEL}" --lto "${LTO_MODE}" -o "${SUT_BIN}"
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
                --exclude='sut_state_*/' \
                --exclude='traces_*/' \
                --exclude='reports/' \
                --exclude='bh_identical_*/' \
                --exclude='ch_identical_*/' \
                --exclude='src_parts_*/' \
                --exclude='ingest_bh_*/' \
                --exclude='ingest_ch_*/' \
                --exclude='report_*.json' \
                --exclude='ingest_merge_report_*.json' \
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
                --exclude='./sut_state_*' \
                --exclude='./traces_*' \
                --exclude='./reports' \
                --exclude='./bh_identical_*' \
                --exclude='./ch_identical_*' \
                --exclude='./src_parts_*' \
                --exclude='./ingest_bh_*' \
                --exclude='./ingest_ch_*' \
                --exclude='./report_*.json' \
                --exclude='./ingest_merge_report_*.json' \
                . | ssh "$REMOTE" "tar -xzf - -C '${REMOTE_ROOT}'"
        fi

        echo "==> Building bloodhouse-local --release --opt ${OPT_LEVEL} --lto ${LTO_MODE} on ${REMOTE}"
        ssh "$REMOTE" "bash -lc 'set -euo pipefail; cd \"${REMOTE_ROOT}\"; \"${REMOTE_HOME}/.blood/bin/blood\" pkg fetch; \"${REMOTE_HOME}/.blood/bin/blood\" build apps/bloodhouse_local --release --opt ${OPT_LEVEL} --lto ${LTO_MODE} -o \"${SUT_BIN}\"'"
    fi
fi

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
    "$REMOTE_ROOT" "$SUT_BIN" "$ORACLE_BIN" "$DATA_DIR" "$SCALE" "$SKIP_CH" \
    "$REFRESH_CH" "$BH_ARGS" "$REPORT_REMOTE" "$SHARED_BASELINES_DIR" <<'REMOTE_SCRIPT'
set -euo pipefail
export TZ=UTC

REMOTE_ROOT="$1"
SUT_BIN="$2"
ORACLE_BIN="$3"
DATA_DIR="$4"
SCALE="$5"
SKIP_CH="$6"
REFRESH_CH="$7"
BH_ARGS="$8"
REPORT_PATH="$9"
SHARED_BASELINES_DIR="${10}"

REPO_DIR="$REMOTE_ROOT"

case "$REMOTE_ROOT" in
    "$HOME/data/clickbench/ch_100m_db"|"$HOME/data/clickbench/ch_100m_db/"*|"$HOME/data/clickbench/bh_100m_db"|"$HOME/data/clickbench/bh_100m_db/"*)
        echo "error: refusing to run ingest benchmark inside a source ClickBench DB" >&2
        exit 1
        ;;
esac

cd "$REPO_DIR"
mkdir -p "$(dirname "$REPORT_PATH")"

if [[ ! -x "$SUT_BIN" ]]; then
    echo "error: bloodhouse-local not found/executable: $SUT_BIN" >&2
    exit 1
fi
ORACLE_VERSION=""
if [[ ! -x "$ORACLE_BIN" ]] ||
    ! ORACLE_VERSION="$("$ORACLE_BIN" local -q "SELECT version()")" ||
    [[ -z "$ORACLE_VERSION" ]]; then
    if [[ "$SKIP_CH" -eq 0 ]]; then
        echo "error: could not determine ClickHouse version from $ORACLE_BIN" >&2
        exit 1
    fi
    ORACLE_VERSION=""
fi

python3 - "$REMOTE_ROOT" "$SUT_BIN" "$ORACLE_BIN" "$DATA_DIR" "$SCALE" \
    "$SKIP_CH" "$REFRESH_CH" "$BH_ARGS" "$REPORT_PATH" "$SHARED_BASELINES_DIR" "$ORACLE_VERSION" <<'PY'
import datetime
import glob
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time

(
    remote_root,
    sut_bin,
    oracle_bin,
    data_dir,
    scale,
    skip_ch_raw,
    refresh_ch_raw,
    bh_args_raw,
    report_path,
    shared_baselines_dir,
    oracle_version_raw,
) = sys.argv[1:]
skip_ch = skip_ch_raw == "1"
refresh_ch = refresh_ch_raw == "1"
oracle_version = oracle_version_raw or None
baseline_path = os.path.join(shared_baselines_dir, f"ch_ingest_{scale}.json")
repo_dir = remote_root
create_sql_path = os.path.join(repo_dir, "oracle", "clickbench", "create.sql")
bh_db = os.path.join(remote_root, f"ingest_bh_{scale}")
ch_db = os.path.join(remote_root, f"ingest_ch_{scale}")

expected_rows = {"10m": 10_000_000, "100m": 99_997_497}[scale]
expected_files = {"10m": 10, "100m": 100}[scale]
parquet_glob = os.path.join(
    data_dir, "hits_?.parquet" if scale == "10m" else "hits_*.parquet"
)
data_files = sorted(
    p for p in glob.glob(parquet_glob) if os.path.isfile(p) and os.path.getsize(p) > 0
)
if not data_files:
    raise SystemExit(f"no Parquet files match {parquet_glob}")
if len(data_files) != expected_files:
    raise SystemExit(
        f"expected {expected_files} Parquet files for {scale}, got {len(data_files)}"
    )
dataset_bytes = sum(os.path.getsize(p) for p in data_files)
print(
    f"[{scale}] dataset: {len(data_files)} parquet files, "
    f"{dataset_bytes / (1024.0 ** 3):.3f} GiB, expected_rows={expected_rows}",
    flush=True,
)

try:
    bh_args = shlex.split(bh_args_raw or "")
except ValueError as exc:
    raise SystemExit(f"invalid --bh-args: {exc}")


def run_measured(cmd, timeout=14400.0):
    t0 = time.perf_counter()
    with tempfile.TemporaryFile() as out_f, tempfile.TemporaryFile() as err_f:
        try:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=out_f,
                stderr=err_f,
                env={**os.environ, "TZ": "UTC"},
            )
        except OSError as exc:
            return {
                "status": "error",
                "returncode": None,
                "ms": round((time.perf_counter() - t0) * 1000.0, 3),
                "peak_rss_kb": 0,
                "stdout": "",
                "stderr": str(exc),
                "detail": str(exc),
            }
        deadline = time.monotonic() + timeout
        status = None
        rusage = None
        timed_out = False
        while True:
            try:
                pid, st, ru = os.wait4(proc.pid, os.WNOHANG)
            except ChildProcessError:
                pid, st, ru = proc.pid, 1, None
            if pid == proc.pid:
                status, rusage = st, ru
                break
            if time.monotonic() >= deadline:
                timed_out = True
                try:
                    proc.kill()
                except OSError:
                    pass
                try:
                    _, st, ru = os.wait4(proc.pid, 0)
                    status, rusage = st, ru
                except ChildProcessError:
                    status = 1
                break
            time.sleep(0.001)
        proc.returncode = os.waitstatus_to_exitcode(status) if status is not None else 1
        ms = round((time.perf_counter() - t0) * 1000.0, 3)
        out_f.seek(0, os.SEEK_END)
        out_size = out_f.tell()
        out_f.seek(max(0, out_size - 8000))
        err_f.seek(0, os.SEEK_END)
        err_size = err_f.tell()
        err_f.seek(max(0, err_size - 8000))
        stdout = out_f.read().decode("utf-8", "replace")
        stderr = err_f.read().decode("utf-8", "replace")
        if timed_out:
            st_name = "timeout"
        elif proc.returncode == 0:
            st_name = "ok"
        else:
            st_name = "error"
        return {
            "status": st_name,
            "returncode": proc.returncode,
            "ms": ms,
            "peak_rss_kb": rusage.ru_maxrss if rusage is not None else 0,
            "stdout": stdout,
            "stderr": stderr,
        }


def parse_first_int(text):
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            return int(line.split()[0])
        except ValueError:
            continue
    return None


def analyze_parts(table_dir):
    if not os.path.isdir(table_dir):
        return {
            "table_dir": table_dir,
            "active_part_count": 0,
            "total_part_dirs": 0,
            "active_bytes": 0,
            "active_gib": 0.0,
            "active_parts_sample": [],
        }
    all_parts = []
    for name in os.listdir(table_dir):
        path = os.path.join(table_dir, name)
        if not os.path.isdir(path):
            continue
        m = re.fullmatch(r"all_(\d+)_(\d+)_(\d+)", name)
        if not m:
            continue
        lo, hi, level = int(m.group(1)), int(m.group(2)), int(m.group(3))
        all_parts.append((level, hi - lo, lo, hi, name))
    all_parts.sort(key=lambda x: (-x[0], -x[1], x[2], x[4]))
    active_names = []
    covered = []
    for level, span, lo, hi, name in all_parts:
        if any(a <= lo and hi <= b for a, b in covered):
            continue
        active_names.append(name)
        covered.append((lo, hi))
    active_paths = [os.path.join(table_dir, n) for n in active_names]
    active_bytes = 0
    if active_paths:
        du = subprocess.run(
            ["du", "-sb", "-c", *active_paths],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
        )
        if du.returncode == 0 and du.stdout.strip():
            last = du.stdout.strip().splitlines()[-1]
            try:
                active_bytes = int(last.split()[0])
            except (ValueError, IndexError):
                active_bytes = 0
        if active_bytes == 0:
            for path in active_paths:
                for root, dirs, files in os.walk(path):
                    for fname in files:
                        try:
                            active_bytes += os.path.getsize(os.path.join(root, fname))
                        except OSError:
                            pass
    return {
        "table_dir": table_dir,
        "active_part_count": len(active_names),
        "total_part_dirs": len(all_parts),
        "active_bytes": active_bytes,
        "active_gib": round(active_bytes / (1024.0 ** 3), 6),
        "active_parts_sample": active_names[:10],
        "active_parts_sorted_desc": active_names[-5:],
    }


with open(create_sql_path, "r", encoding="utf-8") as fh:
    create_sql_text = fh.read()
escaped_glob = parquet_glob.replace("'", "''")
insert_sql = f"INSERT INTO hits FROM INFILE '{escaped_glob}' FORMAT Parquet"

# --- BloodHouse fresh ingest ---
print(f"[{scale}] BloodHouse: preparing fresh DB {bh_db}", flush=True)
shutil.rmtree(bh_db, ignore_errors=True)
os.makedirs(bh_db, exist_ok=True)
bh_base = [sut_bin, "--path", bh_db] + bh_args
bh_create = run_measured(bh_base + ["-q", create_sql_text], timeout=600.0)
if bh_create["status"] != "ok":
    raise SystemExit(
        f"BloodHouse create failed: {bh_create.get('stderr', '')[-2000:]}"
    )
print(
    f"[{scale}] BloodHouse: create {bh_create['ms']}ms; ingesting {parquet_glob}",
    flush=True,
)
bh_insert = run_measured(bh_base + ["-q", insert_sql], timeout=14400.0)
if bh_insert["status"] != "ok":
    raise SystemExit(
        f"BloodHouse ingest failed ({bh_insert['status']}): "
        f"{bh_insert.get('stderr', '')[-2000:]}"
    )
bh_count_res = run_measured(
    bh_base + ["-q", "SELECT COUNT(*) FROM hits"], timeout=600.0
)
bh_rows = parse_first_int(bh_count_res.get("stdout", ""))
if bh_count_res["status"] != "ok" or bh_rows is None:
    raise SystemExit(
        f"BloodHouse row count failed: {bh_count_res.get('stderr', '')[-2000:]}"
    )
bh_check_res = run_measured(bh_base + ["-q", "CHECK TABLE hits"], timeout=600.0)
bh_check_ok = (
    bh_check_res["status"] == "ok"
    and bh_check_res.get("stdout", "").strip() == "1"
)
bh_parts = analyze_parts(os.path.join(bh_db, "data", "default", "hits"))
bh_entry = {
    "db_dir": bh_db,
    "args": bh_args,
    "create_ms": bh_create["ms"],
    "create_peak_rss_mib": round(bh_create["peak_rss_kb"] / 1024.0, 3),
    "ingest_ms": bh_insert["ms"],
    "ingest_seconds": round(bh_insert["ms"] / 1000.0, 3),
    "ingest_peak_rss_kb": bh_insert["peak_rss_kb"],
    "ingest_peak_rss_mib": round(bh_insert["peak_rss_kb"] / 1024.0, 3),
    "row_count": bh_rows,
    "expected_rows": expected_rows,
    "row_count_ok": bh_rows == expected_rows,
    "check_table": bh_check_ok,
    "check_table_output": bh_check_res.get("stdout", "").strip(),
    **bh_parts,
    "write_amplification": round(bh_parts["active_bytes"] / dataset_bytes, 4)
    if dataset_bytes > 0
    else None,
}
print(
    f"[{scale}] BloodHouse: ingest={bh_entry['ingest_seconds']}s "
    f"peak_rss={bh_entry['ingest_peak_rss_mib']}MiB rows={bh_rows} "
    f"active_parts={bh_parts['active_part_count']} "
    f"total_part_dirs={bh_parts['total_part_dirs']} "
    f"active_gib={bh_parts['active_gib']:.3f} check={bh_check_ok}",
    flush=True,
)
if bh_rows != expected_rows:
    raise SystemExit(
        f"BloodHouse row count mismatch: got {bh_rows}, expected {expected_rows}"
    )
if not bh_check_ok:
    raise SystemExit(
        f"BloodHouse CHECK TABLE hits failed: {bh_check_res.get('stdout', '')!r} "
        f"{bh_check_res.get('stderr', '')[-1000:]}"
    )

# --- ClickHouse ingest: reuse matching timing baselines ---
ch_entry = None
clickhouse_cached = False
baseline_stale = False
if not refresh_ch and os.path.isfile(baseline_path):
    try:
        with open(baseline_path, "r", encoding="utf-8") as fh:
            cached_entry = json.load(fh)
        if isinstance(cached_entry, dict) and "ingest_ms" in cached_entry:
            cached_version = cached_entry.get("oracle_version")
            baseline_stale = not cached_version or (
                oracle_version is not None and cached_version != oracle_version
            )
            if baseline_stale or oracle_version is None:
                status = "stale" if baseline_stale else "unverified"
                action = "not refreshing (--skip-ch)" if skip_ch else "running ClickHouse live"
                print(
                    f"[{scale}] warning: {status} ClickHouse timing baseline {baseline_path} "
                    f"(cached version={cached_version or 'unknown'}, "
                    f"current version={oracle_version or 'unknown'}); {action}",
                    file=sys.stderr,
                )
            if not baseline_stale or skip_ch:
                ch_entry = dict(cached_entry)
                ch_entry["cached"] = True
                clickhouse_cached = True
                print(
                    f"[{scale}] ClickHouse {cached_version or 'unknown version'}: "
                    f"reusing cached ingest baseline {baseline_path} "
                    f"(ingest={ch_entry.get('ingest_seconds')}s)",
                    flush=True,
                )
    except (OSError, json.JSONDecodeError) as exc:
        print(
            f"[{scale}] warning: ignoring unreadable ClickHouse baseline "
            f"{baseline_path}: {exc}",
            file=sys.stderr,
            flush=True,
        )
        ch_entry = None

run_live_ch = refresh_ch or (ch_entry is None and not skip_ch)
if run_live_ch:
    print(f"[{scale}] ClickHouse {oracle_version}: preparing fresh DB {ch_db}", flush=True)
    shutil.rmtree(ch_db, ignore_errors=True)
    os.makedirs(ch_db, exist_ok=True)
    ch_base = [oracle_bin, "local", "--path", ch_db]
    ch_create = run_measured(
        ch_base + ["--queries-file", create_sql_path], timeout=600.0
    )
    if ch_create["status"] != "ok":
        raise SystemExit(
            f"ClickHouse create failed: {ch_create.get('stderr', '')[-2000:]}"
        )
    print(
        f"[{scale}] ClickHouse {oracle_version}: create {ch_create['ms']}ms; ingesting {parquet_glob}",
        flush=True,
    )
    ch_insert = run_measured(ch_base + ["-q", insert_sql], timeout=14400.0)
    if ch_insert["status"] != "ok":
        raise SystemExit(
            f"ClickHouse ingest failed ({ch_insert['status']}): "
            f"{ch_insert.get('stderr', '')[-2000:]}"
        )
    ch_count_res = run_measured(ch_base + ["-q", "SELECT count() FROM hits"], timeout=600.0)
    ch_rows = parse_first_int(ch_count_res.get("stdout", ""))
    if ch_count_res["status"] != "ok" or ch_rows is None:
        raise SystemExit(
            f"ClickHouse row count failed: {ch_count_res.get('stderr', '')[-2000:]}"
        )
    ch_table_dir = os.path.realpath(os.path.join(ch_db, "data", "default", "hits"))
    ch_parts = analyze_parts(ch_table_dir)
    ch_entry = {
        "db_dir": ch_db,
        "cached": False,
        "oracle_version": oracle_version,
        "create_ms": ch_create["ms"],
        "create_peak_rss_mib": round(ch_create["peak_rss_kb"] / 1024.0, 3),
        "ingest_ms": ch_insert["ms"],
        "ingest_seconds": round(ch_insert["ms"] / 1000.0, 3),
        "ingest_peak_rss_kb": ch_insert["peak_rss_kb"],
        "ingest_peak_rss_mib": round(ch_insert["peak_rss_kb"] / 1024.0, 3),
        "row_count": ch_rows,
        "expected_rows": expected_rows,
        "row_count_ok": ch_rows == expected_rows,
        **ch_parts,
        "write_amplification": round(ch_parts["active_bytes"] / dataset_bytes, 4)
        if dataset_bytes > 0
        else None,
    }
    print(
        f"[{scale}] ClickHouse {oracle_version}: ingest={ch_entry['ingest_seconds']}s "
        f"peak_rss={ch_entry['ingest_peak_rss_mib']}MiB rows={ch_rows} "
        f"active_parts={ch_parts['active_part_count']} "
        f"total_part_dirs={ch_parts['total_part_dirs']} "
        f"active_gib={ch_parts['active_gib']:.3f}",
        flush=True,
    )
    if ch_rows != expected_rows:
        raise SystemExit(
            f"ClickHouse row count mismatch: got {ch_rows}, expected {expected_rows}"
        )
    os.makedirs(shared_baselines_dir, exist_ok=True)
    with open(baseline_path, "w", encoding="utf-8") as fh:
        json.dump(ch_entry, fh, indent=2)
        fh.write("\n")
    print(
        f"[{scale}] Saved ClickHouse {oracle_version} ingest baseline to {baseline_path}",
        flush=True,
    )

comparison = None
if ch_entry is not None:
    comparison = {
        "clickhouse_cached": clickhouse_cached,
        "ingest_ms_bloodhouse": bh_entry["ingest_ms"],
        "ingest_ms_clickhouse": ch_entry["ingest_ms"],
        "ingest_ms_ratio_bh_over_ch": round(
            bh_entry["ingest_ms"] / ch_entry["ingest_ms"], 4
        )
        if ch_entry["ingest_ms"] > 0
        else None,
        "ingest_seconds_delta_bh_minus_ch": round(
            (bh_entry["ingest_ms"] - ch_entry["ingest_ms"]) / 1000.0, 3
        ),
        "peak_rss_mib_ratio_bh_over_ch": round(
            bh_entry["ingest_peak_rss_mib"] / ch_entry["ingest_peak_rss_mib"], 4
        )
        if ch_entry["ingest_peak_rss_mib"] > 0
        else None,
        "active_parts_bloodhouse": bh_entry["active_part_count"],
        "active_parts_clickhouse": ch_entry["active_part_count"],
        "total_part_dirs_bloodhouse": bh_entry["total_part_dirs"],
        "total_part_dirs_clickhouse": ch_entry["total_part_dirs"],
        "active_gib_ratio_bh_over_ch": round(
            bh_entry["active_gib"] / ch_entry["active_gib"], 4
        )
        if ch_entry["active_gib"] > 0
        else None,
    }

report = {
    "scale": scale,
    "dataset": {
        "glob": parquet_glob,
        "files": len(data_files),
        "bytes": dataset_bytes,
        "gib": round(dataset_bytes / (1024.0 ** 3), 6),
        "expected_rows": expected_rows,
    },
    "bloodhouse": bh_entry,
    "clickhouse": ch_entry,
    "clickhouse_cached": clickhouse_cached,
    "current_oracle_version": oracle_version,
    "clickhouse_baseline_stale": (
        None if clickhouse_cached and oracle_version is None and not baseline_stale
        else baseline_stale and clickhouse_cached
    ),
    "comparison": comparison,
    "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
}
with open(report_path, "w", encoding="utf-8") as fh:
    json.dump(report, fh, indent=2)
    fh.write("\n")

print("")
print(
    f"=== Ingest & compaction summary: scale={scale} "
    f"dataset_gib={report['dataset']['gib']:.3f} rows={expected_rows} ==="
)
print(
    f"BloodHouse: ingest={bh_entry['ingest_seconds']}s "
    f"peak_rss={bh_entry['ingest_peak_rss_mib']}MiB "
    f"active_parts={bh_entry['active_part_count']} "
    f"total_part_dirs={bh_entry['total_part_dirs']} "
    f"active_gib={bh_entry['active_gib']:.3f} check=1"
)
if ch_entry is not None:
    ch_label = f"ClickHouse {ch_entry.get('oracle_version') or 'unknown version'}"
    if clickhouse_cached:
        ch_label += " (stale cached baseline)" if baseline_stale else " (cached baseline)"
    print(
        f"{ch_label}: ingest={ch_entry['ingest_seconds']}s "
        f"peak_rss={ch_entry['ingest_peak_rss_mib']}MiB "
        f"active_parts={ch_entry['active_part_count']} "
        f"total_part_dirs={ch_entry['total_part_dirs']} "
        f"active_gib={ch_entry['active_gib']:.3f}"
    )
print(f"Wrote {report_path}")
PY
REMOTE_SCRIPT
REMOTE_RC=$?
set -e

if [[ "$REMOTE_RC" -ne 0 ]]; then
    exit "$REMOTE_RC"
fi

if [[ "$LOCAL_MODE" -eq 1 ]]; then
    echo "==> Report: ${REPORT_REMOTE}"
    if [[ -n "$OUT_LOCAL" ]]; then
        out_parent="$(dirname "$OUT_LOCAL")"
        mkdir -p "$out_parent"
        cp -f "${REPORT_REMOTE}" "$OUT_LOCAL"
        echo "==> Report copied to ${OUT_LOCAL}"
    fi
else
    echo "==> Remote report: ${REMOTE}:${REPORT_REMOTE}"
    if [[ -n "$OUT_LOCAL" ]]; then
        out_parent="$(dirname "$OUT_LOCAL")"
        mkdir -p "$out_parent"
        if command -v rsync >/dev/null 2>&1; then
            rsync -az "${REMOTE}:${REPORT_REMOTE}" "$OUT_LOCAL"
        else
            scp "${REMOTE}:${REPORT_REMOTE}" "$OUT_LOCAL"
        fi
        echo "==> Report copied to ${OUT_LOCAL}"
    fi
fi
