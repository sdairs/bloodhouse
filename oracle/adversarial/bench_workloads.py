#!/usr/bin/env python3
"""Non-ClickBench Adversarial Workload & Controller Validation Suite.

Compares ClickHouse 27.1 and BloodHouse across 8 adversarial suites:
  1. tpch        - All 22 TPC-H queries (default SF10) with exact parity & RSS
  2. ssb         - All 13 SSB star-schema queries (default SF10)
  3. skew        - 6 cardinality/skew distributions (zipf0, zipf15, uuid,
                   wide_json, short_str, sparse99_str)
  4. lsm         - Fragmented LSM stress (200/500 unmerged parts + 350 1-part,
                   ulimit -n 1024/4096, 1/8/16 clients, OPTIMIZE FINAL)
  5. multitenant - Mixed heavy spilling tenants + 20 point-lookup clients
                   under MemoryMax=12G
  6. cache       - Adaptive cache A/B (Test A: DB >> RAM; Test B: DB << RAM)
  7. lz4         - Adaptive LZ4 spill benchmark (NVMe vs 125 MB/s io.max)
  8. cgroup      - Hostile cgroup & asymmetric hardware matrix (H1..H6)

All generated Parquet and database directories live under --data-root
(default /home/al/data/adversarial on /dev/vdb1, never /tmp).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime
import json
import math
import os
import random
import re
import shlex
import shutil
import statistics
import subprocess
import sys
import threading
import time
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from common import (  # noqa: E402
    ADV_DATA_ROOT,
    BH_LOCAL,
    BH_SERVER,
    CH_BIN,
    BloodHouseServer,
    ClickHouseServer,
    PersistentHttpClient,
    compare_results,
    read_proc_fd_count,
    read_proc_rss_mib,
    tail_file,
    utc_env,
)

SQL_DIR = os.path.join(SCRIPT_DIR, "sql")
TPCH_QUERIES_JSON = os.path.join(SQL_DIR, "tpch_queries.json")
SSB_QUERIES_JSON = os.path.join(SQL_DIR, "ssb_queries.json")

CLIFF_RATIO = 2.0
ALL_SUITES = ("tpch", "ssb", "skew", "lsm", "multitenant", "cache", "lz4", "cgroup")

AUTOTUNE_RE = re.compile(
    r"bloodhouse-server listening on http://[^\s]+ \(([^)]+)\)"
)
KV_RE = re.compile(r"([a-zA-Z_][a-zA-Z0-9_]*)=([^\s,)]+)")


# ---------------------------------------------------------------------------
# General helpers
# ---------------------------------------------------------------------------

def log(msg: str) -> None:
    ts = datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def validate_data_root(data_root: str) -> str:
    abs_root = os.path.abspath(data_root)
    if abs_root == "/tmp" or abs_root.startswith("/tmp/"):
        raise ValueError(
            f"Refusing to place adversarial data under /tmp ({abs_root}); "
            f"use a path on /dev/vdb1 such as {ADV_DATA_ROOT}."
        )
    os.makedirs(abs_root, exist_ok=True)
    return abs_root


def load_query_manifest(path: str) -> list[dict[str, Any]]:
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    if isinstance(data, dict) and "queries" in data:
        return list(data["queries"])
    if isinstance(data, list):
        return list(data)
    raise ValueError(f"Unexpected query manifest structure in {path}")


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return round(s[0], 3)
    pos = (pct / 100.0) * (len(s) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return round(s[lo], 3)
    frac = pos - lo
    return round(s[lo] * (1.0 - frac) + s[hi] * frac, 3)


def summarize_timings(ms_list: list[float]) -> dict[str, Any]:
    if not ms_list:
        return {"runs_ms": [], "min_ms": None, "median_ms": None, "run3_ms": None}
    run3 = ms_list[2] if len(ms_list) >= 3 else ms_list[-1]
    return {
        "runs_ms": [round(x, 3) for x in ms_list],
        "min_ms": round(min(ms_list), 3),
        "median_ms": round(statistics.median(ms_list), 3),
        "run3_ms": round(run3, 3),
    }


def dir_size_bytes(path: str) -> int:
    total = 0
    if not os.path.exists(path):
        return 0
    for root, _dirs, files in os.walk(path):
        for fn in files:
            fp = os.path.join(root, fn)
            try:
                total += os.path.getsize(fp)
            except OSError:
                pass
    return total


def parse_autotune_log(log_path: str | None) -> dict[str, Any]:
    if not log_path or not os.path.isfile(log_path):
        return {}
    try:
        with open(log_path, "r", encoding="utf-8", errors="replace") as fh:
            text = fh.read()
    except OSError:
        return {}
    m = AUTOTUNE_RE.search(text)
    if not m:
        return {}
    parsed: dict[str, Any] = {}
    for k, v in KV_RE.findall(m.group(1)):
        if v.isdigit():
            parsed[k] = int(v)
        else:
            parsed[k] = v
    return parsed


def check_emfile_in_log(log_path: str | None) -> int:
    if not log_path or not os.path.isfile(log_path):
        return 0
    try:
        with open(log_path, "r", encoding="utf-8", errors="replace") as fh:
            text = fh.read()
    except OSError:
        return 0
    return len(re.findall(r"EMFILE|Too many open files", text, re.I))


def read_io_max(cgroup_dir: str | None) -> str:
    if not cgroup_dir:
        return ""
    p = os.path.join(cgroup_dir, "io.max")
    try:
        with open(p, "r", encoding="utf-8", errors="replace") as fh:
            return fh.read().strip()
    except OSError:
        return ""


def server_peak_rss_mib(srv: Any) -> float | None:
    if srv.pid is not None:
        hwm, _ = read_proc_rss_mib(srv.pid)
        if hwm is not None:
            return hwm
    if srv.peak_rss_kib is not None:
        return round(srv.peak_rss_kib / 1024.0, 3)
    return None


def http_exec(
    client: PersistentHttpClient,
    sql: str,
    timeout: float = 600.0,
    params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    q_params = {"default_format": "TabSeparated"}
    if params:
        q_params.update(params)
    try:
        status, _hdrs, body, elapsed_s = client.query(
            sql, params=q_params, timeout=timeout, retry_on_reset=False
        )
        text = body.decode("utf-8", "replace")
        ms = round(elapsed_s * 1000.0, 3)
        if status == 200:
            return {"status": "ok", "http_status": status, "ms": ms, "stdout": text, "stderr": ""}
        return {"status": "error", "http_status": status, "ms": ms, "stdout": "", "stderr": text[:1200]}
    except TimeoutError as exc:
        return {"status": "timeout", "http_status": None, "ms": round(timeout * 1000.0, 3), "stdout": "", "stderr": str(exc)[:500]}
    except Exception as exc:
        return {"status": "error", "http_status": None, "ms": 0.0, "stdout": "", "stderr": str(exc)[:500]}


def run_cli(cmd: list[str], timeout: float = 3600.0, stdin_text: str | None = None) -> subprocess.CompletedProcess[str]:
    t0 = time.perf_counter()
    res = subprocess.run(
        cmd,
        input=stdin_text,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=timeout,
        env=utc_env(),
        check=False,
    )
    elapsed = time.perf_counter() - t0
    if res.returncode != 0:
        raise RuntimeError(
            f"Command failed (rc={res.returncode}, {elapsed:.2f}s): {shlex.join(cmd)}\n"
            f"stderr: {res.stderr[:2000]}"
        )
    return res


def ch_generate_parquet(ch_bin: str, out_path: str, select_sql: str, timeout: float = 3600.0) -> int:
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    tmp_path = out_path + ".tmp"
    if os.path.exists(tmp_path):
        os.remove(tmp_path)
    sql = (
        f"INSERT INTO FUNCTION file('{tmp_path}', 'Parquet') "
        f"{select_sql} "
        f"SETTINGS output_format_parquet_compression_method = 'zstd'"
    )
    run_cli([ch_bin, "local", "--multiquery", "--query", sql], timeout=timeout)
    os.replace(tmp_path, out_path)
    return os.path.getsize(out_path)


def ingest_table_ch(
    ch_bin: str,
    ch_db: str,
    table_name: str,
    create_sql: str,
    parquet_path: str,
    timeout: float = 3600.0,
) -> float:
    os.makedirs(ch_db, exist_ok=True)
    t0 = time.perf_counter()
    sql = (
        f"DROP TABLE IF EXISTS {table_name};\n"
        f"{create_sql.rstrip(';')};\n"
        f"INSERT INTO {table_name} FROM INFILE '{parquet_path}' FORMAT Parquet;\n"
    )
    run_cli([ch_bin, "local", "--path", ch_db, "--multiquery"], timeout=timeout, stdin_text=sql)
    return round((time.perf_counter() - t0) * 1000.0, 3)


def ingest_table_bh(
    bh_local: str,
    bh_db: str,
    table_name: str,
    create_sql: str,
    parquet_path: str,
    timeout: float = 3600.0,
    extra_args: list[str] | None = None,
) -> float:
    os.makedirs(bh_db, exist_ok=True)
    t0 = time.perf_counter()
    sql = (
        f"DROP TABLE IF EXISTS {table_name};\n"
        f"{create_sql.rstrip(';')};\n"
        f"INSERT INTO {table_name} FROM INFILE '{parquet_path}' FORMAT Parquet;\n"
    )
    cmd = [bh_local, "--path", bh_db, "--wait-for-merges"]
    if extra_args:
        cmd.extend(extra_args)
    run_cli(cmd, timeout=timeout, stdin_text=sql)
    return round((time.perf_counter() - t0) * 1000.0, 3)


def read_marker(path: str) -> dict[str, Any] | None:
    if not os.path.isfile(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError):
        return None


def write_marker(path: str, payload: dict[str, Any]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, sort_keys=True)


def run_ab_queries(
    queries: list[dict[str, Any]],
    ch_db: str,
    bh_db: str,
    *,
    ch_bin: str,
    bh_server: str,
    runs: int,
    timeout: float,
    log_dir: str,
    bh_kwargs: dict[str, Any] | None = None,
    ch_kwargs: dict[str, Any] | None = None,
) -> dict[str, Any]:
    os.makedirs(log_dir, exist_ok=True)
    ch_results: dict[str, dict[str, Any]] = {}
    ch_outputs: dict[str, str] = {}
    bh_results: dict[str, dict[str, Any]] = {}
    bh_outputs: dict[str, str] = {}

    ch_log = os.path.join(log_dir, "ch_stderr.log")
    bh_log = os.path.join(log_dir, "bh_stderr.log")

    log(f"Starting ClickHouse server on {ch_db}")
    with ClickHouseServer(ch_db, binary=ch_bin, stderr_log=ch_log, **(ch_kwargs or {})) as ch_srv:
        ch_cli = PersistentHttpClient(host=ch_srv.host, port=ch_srv.port, timeout=timeout)
        try:
            for q in queries:
                qid = q["id"]
                times: list[float] = []
                last_res: dict[str, Any] = {}
                for _ in range(runs):
                    last_res = http_exec(ch_cli, q["sql"], timeout=timeout)
                    if last_res["status"] != "ok":
                        break
                    times.append(last_res["ms"])
                ch_results[qid] = {
                    "status": last_res.get("status", "error"),
                    "stderr": last_res.get("stderr", ""),
                    **summarize_timings(times),
                }
                if last_res.get("status") == "ok":
                    ch_outputs[qid] = last_res["stdout"]
                else:
                    log(f"  CH {qid} FAILED: {last_res.get('stderr', '')[:200]}")
        finally:
            ch_cli.close()
        ch_peak_rss = server_peak_rss_mib(ch_srv)

    log(f"Starting BloodHouse server on {bh_db}")
    bh_opts = {"threads": 0, "http_workers": 0, "merge_threads": 2}
    if bh_kwargs:
        bh_opts.update(bh_kwargs)
    with BloodHouseServer(bh_db, binary=bh_server, stderr_log=bh_log, **bh_opts) as bh_srv:
        bh_cli = PersistentHttpClient(host=bh_srv.host, port=bh_srv.port, timeout=timeout)
        try:
            for q in queries:
                qid = q["id"]
                times = []
                last_res = {}
                for _ in range(runs):
                    last_res = http_exec(bh_cli, q["sql"], timeout=timeout)
                    if last_res["status"] != "ok":
                        break
                    times.append(last_res["ms"])
                bh_results[qid] = {
                    "status": last_res.get("status", "error"),
                    "stderr": last_res.get("stderr", ""),
                    **summarize_timings(times),
                }
                if last_res.get("status") == "ok":
                    bh_outputs[qid] = last_res["stdout"]
                else:
                    log(f"  BH {qid} FAILED: {last_res.get('stderr', '')[:200]}")
        finally:
            bh_cli.close()
        bh_peak_rss = server_peak_rss_mib(bh_srv)
        bh_oom = bh_srv.max_oom_kill
    bh_autotune = parse_autotune_log(bh_log)

    rows: list[dict[str, Any]] = []
    cliffs: list[str] = []
    parity_failures: list[str] = []
    for q in queries:
        qid = q["id"]
        cr = ch_results[qid]
        br = bh_results[qid]
        if cr["status"] == "ok" and br["status"] == "ok":
            matched, diff = compare_results(
                ch_outputs[qid],
                bh_outputs[qid],
                ordered=bool(q.get("ordered", True)),
                float_cols=frozenset(q.get("float_cols", [])),
                decimal_cols=frozenset(q.get("decimal_cols", [])),
                has_limit=("LIMIT" in q["sql"].upper()),
            )
            parity_status = "pass" if matched else "fail"
        else:
            matched = False
            diff = f"ch_status={cr['status']} bh_status={br['status']}"
            parity_status = "error"

        if not matched:
            parity_failures.append(qid)

        ch_med = cr.get("median_ms")
        bh_med = br.get("median_ms")
        ratio = round(bh_med / ch_med, 3) if (ch_med and ch_med > 0 and bh_med is not None) else None
        cliff = bool(ratio is not None and ratio > CLIFF_RATIO)
        if cliff:
            cliffs.append(qid)

        flag = " CLIFF" if cliff else ""
        pflag = "" if matched else f" PARITY_FAIL({parity_status})"
        log(
            f"  {qid:<14s} CH={str(ch_med):>9s}ms  BH={str(bh_med):>9s}ms  "
            f"ratio={str(ratio):>6s}x{flag}{pflag}"
        )
        rows.append({
            "id": qid,
            "name": q.get("name", qid),
            "ch": cr,
            "bh": br,
            "bh_over_ch_median": ratio,
            "cliff_gt_2x": cliff,
            "parity": parity_status,
            "diff": diff[:1000] if diff else "",
        })

    return {
        "runs": runs,
        "ch_peak_rss_mib": ch_peak_rss,
        "bh_peak_rss_mib": bh_peak_rss,
        "bh_oom_kill": bh_oom,
        "bh_autotune": bh_autotune,
        "total_queries": len(queries),
        "parity_passed": len(queries) - len(parity_failures),
        "parity_failed_ids": parity_failures,
        "cliff_ids_gt_2x": cliffs,
        "queries": rows,
    }


# ---------------------------------------------------------------------------
# Suite 1: TPC-H (SF10 default)
# ---------------------------------------------------------------------------

TPCH_SCHEMAS: dict[str, str] = {
    "region": """
        CREATE TABLE region (
            r_regionkey Int32,
            r_name      String,
            r_comment   String
        ) ENGINE = MergeTree ORDER BY r_regionkey
    """,
    "nation": """
        CREATE TABLE nation (
            n_nationkey Int32,
            n_name      String,
            n_regionkey Int32,
            n_comment   String
        ) ENGINE = MergeTree ORDER BY n_nationkey
    """,
    "supplier": """
        CREATE TABLE supplier (
            s_suppkey   Int64,
            s_name      String,
            s_address   String,
            s_nationkey Int32,
            s_phone     String,
            s_acctbal   Decimal64(2),
            s_comment   String
        ) ENGINE = MergeTree ORDER BY s_suppkey
    """,
    "customer": """
        CREATE TABLE customer (
            c_custkey    Int64,
            c_name       String,
            c_address    String,
            c_nationkey  Int32,
            c_phone      String,
            c_acctbal    Decimal64(2),
            c_mktsegment String,
            c_comment    String
        ) ENGINE = MergeTree ORDER BY c_custkey
    """,
    "part": """
        CREATE TABLE part (
            p_partkey     Int64,
            p_name        String,
            p_mfgr        String,
            p_brand       String,
            p_type        String,
            p_size        Int32,
            p_container   String,
            p_retailprice Decimal64(2),
            p_comment     String
        ) ENGINE = MergeTree ORDER BY p_partkey
    """,
    "partsupp": """
        CREATE TABLE partsupp (
            ps_partkey    Int64,
            ps_suppkey    Int64,
            ps_availqty   Int32,
            ps_supplycost Decimal64(2),
            ps_comment    String
        ) ENGINE = MergeTree ORDER BY (ps_partkey, ps_suppkey)
    """,
    "orders": """
        CREATE TABLE orders (
            o_orderkey      Int64,
            o_custkey       Int64,
            o_orderstatus   String,
            o_totalprice    Decimal64(2),
            o_orderdate     Date,
            o_orderpriority String,
            o_clerk         String,
            o_shippriority  Int32,
            o_comment       String
        ) ENGINE = MergeTree ORDER BY o_orderkey
    """,
    "lineitem": """
        CREATE TABLE lineitem (
            l_orderkey      Int64,
            l_partkey       Int64,
            l_suppkey       Int64,
            l_linenumber    Int32,
            l_quantity      Decimal64(2),
            l_extendedprice Decimal64(2),
            l_discount      Decimal64(2),
            l_tax           Decimal64(2),
            l_returnflag    String,
            l_linestatus    String,
            l_shipdate      Date,
            l_commitdate    Date,
            l_receiptdate   Date,
            l_shipinstruct  String,
            l_shipmode      String,
            l_comment       String
        ) ENGINE = MergeTree ORDER BY (l_shipdate, l_orderkey)
    """,
}


def tpch_gen_queries(sf: int) -> dict[str, str]:
    n_supp = 10_000 * sf
    n_cust = 150_000 * sf
    n_part = 200_000 * sf
    n_ps = 800_000 * sf
    n_ord = 1_500_000 * sf
    n_li = 6_000_000 * sf
    hot_ord = max(100, min(1000 * sf, n_ord))
    return {
        "region": """
            SELECT
                toInt32(number) AS r_regionkey,
                ['AFRICA', 'AMERICA', 'ASIA', 'EUROPE', 'MIDDLE EAST'][number + 1] AS r_name,
                concat('region comment ', toString(number)) AS r_comment
            FROM numbers(5)
        """,
        "nation": """
            SELECT
                toInt32(number) AS n_nationkey,
                ['ALGERIA', 'ARGENTINA', 'BRAZIL', 'CANADA', 'EGYPT',
                 'ETHIOPIA', 'FRANCE', 'GERMANY', 'INDIA', 'INDONESIA',
                 'IRAN', 'IRAQ', 'JAPAN', 'JORDAN', 'KENYA',
                 'MOROCCO', 'MOZAMBIQUE', 'PERU', 'CHINA', 'ROMANIA',
                 'SAUDI ARABIA', 'VIETNAM', 'RUSSIA', 'UNITED KINGDOM', 'UNITED STATES'][number + 1] AS n_name,
                toInt32([0, 1, 1, 1, 4, 0, 3, 3, 2, 2, 4, 4, 2, 4, 0, 0, 0, 1, 2, 3, 4, 2, 3, 3, 1][number + 1]) AS n_regionkey,
                concat('nation comment ', toString(number)) AS n_comment
            FROM numbers(25)
        """,
        "supplier": f"""
            SELECT
                toInt64(number + 1) AS s_suppkey,
                concat('Supplier#', leftPad(toString(number + 1), 9, '0')) AS s_name,
                concat(toString(number % 999), ' Supply St ', toString(cityHash64(number) % 10000)) AS s_address,
                toInt32(cityHash64(number, 11) % 25) AS s_nationkey,
                concat(leftPad(toString((cityHash64(number, 12) % 25) + 10), 2, '0'), '-',
                       leftPad(toString(cityHash64(number, 13) % 1000), 3, '0'), '-',
                       leftPad(toString(cityHash64(number, 14) % 1000), 3, '0'), '-',
                       leftPad(toString(cityHash64(number, 15) % 10000), 4, '0')) AS s_phone,
                toDecimal64(round((toInt64(cityHash64(number, 16) % 1100000) - 100000) / 100.0, 2), 2) AS s_acctbal,
                if(number % 200 = 0,
                   'regular Supplier Customer Complaints noted',
                   concat('supplier note ', toString(cityHash64(number, 17) % 100000))) AS s_comment
            FROM numbers({n_supp})
        """,
        "customer": f"""
            SELECT
                toInt64(number + 1) AS c_custkey,
                concat('Customer#', leftPad(toString(number + 1), 9, '0')) AS c_name,
                concat(toString(number % 999), ' Market Ave ', toString(cityHash64(number, 21) % 10000)) AS c_address,
                toInt32(cityHash64(number, 22) % 25) AS c_nationkey,
                concat(['13', '31', '23', '29', '30', '18', '17', '10', '15', '22', '27', '34'][(cityHash64(number, 23) % 12) + 1], '-',
                       leftPad(toString(cityHash64(number, 24) % 1000), 3, '0'), '-',
                       leftPad(toString(cityHash64(number, 25) % 1000), 3, '0'), '-',
                       leftPad(toString(cityHash64(number, 26) % 10000), 4, '0')) AS c_phone,
                toDecimal64(round((toInt64(cityHash64(number, 27) % 1100000) - 100000) / 100.0, 2), 2) AS c_acctbal,
                ['AUTOMOBILE', 'BUILDING', 'FURNITURE', 'MACHINERY', 'HOUSEHOLD'][(cityHash64(number, 28) % 5) + 1] AS c_mktsegment,
                concat('customer note ', toString(cityHash64(number, 29) % 100000)) AS c_comment
            FROM numbers({n_cust})
        """,
        "part": f"""
            SELECT
                toInt64(number + 1) AS p_partkey,
                multiIf(
                    number % 25 = 0, concat('forest green ', toString(number % 500), ' steel'),
                    number % 17 = 0, concat('almond green ', toString(number % 500), ' brass'),
                    concat(['almond', 'blue', 'cream', 'dim', 'ivory', 'linen', 'navy', 'peach'][(cityHash64(number, 31) % 8) + 1],
                           ' ', toString(number % 1000), ' metal')
                ) AS p_name,
                concat('Manufacturer#', toString((number % 5) + 1)) AS p_mfgr,
                multiIf(
                    number % 30 = 0, 'Brand#12',
                    number % 30 = 1, 'Brand#23',
                    number % 30 = 2, 'Brand#34',
                    number % 30 = 3, 'Brand#45',
                    concat('Brand#', toString((number % 5) + 1), toString((cityHash64(number, 32) % 5) + 1))
                ) AS p_brand,
                multiIf(
                    number % 40 = 0, 'ECONOMY ANODIZED STEEL',
                    number % 20 = 0, 'PROMO BURNISHED BRASS',
                    number % 15 = 0, 'MEDIUM POLISHED TIN',
                    number % 10 = 0, 'STANDARD BRUSHED BRASS',
                    concat(['STANDARD', 'SMALL', 'MEDIUM', 'LARGE', 'ECONOMY', 'PROMO'][(cityHash64(number, 33) % 6) + 1],
                           ' ',
                           ['ANODIZED', 'BURNISHED', 'PLATED', 'POLISHED', 'BRUSHED'][(cityHash64(number, 34) % 5) + 1],
                           ' ',
                           ['TIN', 'NICKEL', 'BRASS', 'STEEL', 'COPPER'][(cityHash64(number, 35) % 5) + 1])
                ) AS p_type,
                toInt32((cityHash64(number, 36) % 50) + 1) AS p_size,
                ['SM CASE', 'SM BOX', 'SM PACK', 'SM PKG', 'MED BAG', 'MED BOX', 'MED PKG', 'MED PACK',
                 'LG CASE', 'LG BOX', 'LG PACK', 'LG PKG', 'WRAP CASE', 'JUMBO BOX'][(cityHash64(number, 37) % 14) + 1] AS p_container,
                toDecimal64(round((90000 + (number % 100000) + ((number / 1000) % 1000)) / 100.0, 2), 2) AS p_retailprice,
                concat('part comment ', toString(cityHash64(number, 38) % 10000)) AS p_comment
            FROM numbers({n_part})
        """,
        "partsupp": f"""
            SELECT
                toInt64(intDiv(number, 4) + 1) AS ps_partkey,
                toInt64(((intDiv(number, 4) + ((number % 4) * ({n_supp} / 4))) % {n_supp}) + 1) AS ps_suppkey,
                toInt32((cityHash64(number, 41) % 9999) + 1) AS ps_availqty,
                toDecimal64(round(((cityHash64(number, 42) % 99900) + 100) / 100.0, 2), 2) AS ps_supplycost,
                concat('partsupp comment ', toString(cityHash64(number, 43) % 10000)) AS ps_comment
            FROM numbers({n_ps})
        """,
        "orders": f"""
            SELECT
                toInt64(number + 1) AS o_orderkey,
                toInt64(if(number % 3 = 0, (cityHash64(number, 51) % {max(1, n_cust // 2)}) + 1, (cityHash64(number, 51) % {n_cust}) + 1)) AS o_custkey,
                ['F', 'O', 'P'][(cityHash64(number, 52) % 3) + 1] AS o_orderstatus,
                toDecimal64(round(((cityHash64(number, 53) % 45000000) + 100000) / 100.0, 2), 2) AS o_totalprice,
                addDays(toDate('1992-01-01'), cityHash64(number, 54) % 2406) AS o_orderdate,
                ['1-URGENT', '2-HIGH', '3-MEDIUM', '4-NOT SPECIFIED', '5-LOW'][(cityHash64(number, 55) % 5) + 1] AS o_orderpriority,
                concat('Clerk#', leftPad(toString((cityHash64(number, 56) % (1000 * {sf})) + 1), 9, '0')) AS o_clerk,
                toInt32(0) AS o_shippriority,
                if(number % 10 = 0,
                   'unusual special requests pending',
                   concat('order comment ', toString(cityHash64(number, 57) % 10000))) AS o_comment
            FROM numbers({n_ord})
        """,
        "lineitem": f"""
            SELECT
                toInt64(if(number % 50 = 0, (cityHash64(number, 60) % {hot_ord}) + 1, intDiv(number, 4) + 1)) AS l_orderkey,
                toInt64((cityHash64(number, 61) % {n_part}) + 1) AS l_partkey,
                toInt64((( (cityHash64(number, 61) % {n_part}) + ((number % 4) * ({n_supp} / 4)) ) % {n_supp}) + 1) AS l_suppkey,
                toInt32((number % 7) + 1) AS l_linenumber,
                toDecimal64(round(if(number % 50 = 0, 50.0, toFloat64((cityHash64(number, 62) % 50) + 1)), 2), 2) AS l_quantity,
                toDecimal64(round(((cityHash64(number, 63) % 500000) + 9000) / 100.0, 2), 2) AS l_extendedprice,
                toDecimal64(round((cityHash64(number, 64) % 11) / 100.0, 2), 2) AS l_discount,
                toDecimal64(round((cityHash64(number, 65) % 9) / 100.0, 2), 2) AS l_tax,
                ['A', 'N', 'R'][(cityHash64(number, 66) % 3) + 1] AS l_returnflag,
                ['F', 'O'][(cityHash64(number, 67) % 2) + 1] AS l_linestatus,
                addDays(toDate('1992-01-01'), cityHash64(number, 68) % 2526) AS l_shipdate,
                addDays(addDays(toDate('1992-01-01'), cityHash64(number, 68) % 2526), (cityHash64(number, 69) % 30) - 10) AS l_commitdate,
                addDays(addDays(toDate('1992-01-01'), cityHash64(number, 68) % 2526), (cityHash64(number, 70) % 30) + 1) AS l_receiptdate,
                ['DELIVER IN PERSON', 'COLLECT COD', 'NONE', 'TAKE BACK RETURN'][(cityHash64(number, 71) % 4) + 1] AS l_shipinstruct,
                ['REG AIR', 'AIR', 'RAIL', 'SHIP', 'TRUCK', 'MAIL', 'FOB'][(cityHash64(number, 72) % 7) + 1] AS l_shipmode,
                concat('li comment ', toString(cityHash64(number, 73) % 10000)) AS l_comment
            FROM numbers({n_li})
        """,
    }


def run_suite_tpch(args: argparse.Namespace, data_root: str) -> dict[str, Any]:
    sf = int(args.sf)
    base = os.path.join(data_root, f"tpch_sf{sf}")
    pq_dir = os.path.join(base, "parquet")
    ch_db = os.path.join(base, "ch_db")
    bh_db = os.path.join(base, "bh_db")
    marker = os.path.join(base, "ready.json")
    expected_marker = {"suite": "tpch", "sf": sf, "version": 1}

    ingest_ch_ms: dict[str, float] = {}
    ingest_bh_ms: dict[str, float] = {}
    pq_bytes: dict[str, int] = {}

    if args.reuse_data and read_marker(marker) == expected_marker and os.path.isdir(ch_db) and os.path.isdir(bh_db):
        log(f"[tpch] Reusing existing SF{sf} data in {base}")
    else:
        log(f"[tpch] Generating SF{sf} Parquet in {pq_dir}")
        os.makedirs(pq_dir, exist_ok=True)
        shutil.rmtree(ch_db, ignore_errors=True)
        shutil.rmtree(bh_db, ignore_errors=True)
        gens = tpch_gen_queries(sf)
        for tbl in ("region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"):
            pq_path = os.path.join(pq_dir, f"{tbl}.parquet")
            if not (args.reuse_data and os.path.isfile(pq_path) and os.path.getsize(pq_path) > 0):
                t0 = time.perf_counter()
                sz = ch_generate_parquet(args.ch_bin, pq_path, gens[tbl], timeout=args.timeout * 4)
                log(f"  gen {tbl}.parquet: {sz / 1048576:.1f} MiB ({time.perf_counter() - t0:.1f}s)")
            else:
                sz = os.path.getsize(pq_path)
            pq_bytes[tbl] = sz
            ingest_ch_ms[tbl] = ingest_table_ch(args.ch_bin, ch_db, tbl, TPCH_SCHEMAS[tbl], pq_path, timeout=args.timeout * 4)
            ingest_bh_ms[tbl] = ingest_table_bh(args.bh_local, bh_db, tbl, TPCH_SCHEMAS[tbl], pq_path, timeout=args.timeout * 4)
            log(f"  ingest {tbl}: CH={ingest_ch_ms[tbl]:.0f}ms BH={ingest_bh_ms[tbl]:.0f}ms")
        write_marker(marker, expected_marker)

    queries = load_query_manifest(TPCH_QUERIES_JSON)
    sf_frac = f"{0.0001 / sf:.12f}"
    for q in queries:
        if q.get("sf_param"):
            q["sql"] = q["sql"].replace("{sf_frac}", sf_frac)

    log(f"[tpch] Running all {len(queries)} TPC-H SF{sf} queries ({args.runs} runs each)")
    res = run_ab_queries(
        queries, ch_db, bh_db,
        ch_bin=args.ch_bin, bh_server=args.bh_server,
        runs=args.runs, timeout=args.timeout,
        log_dir=os.path.join(base, "logs"),
    )
    res.update({
        "suite": "tpch",
        "sf": sf,
        "parquet_bytes": pq_bytes,
        "ingest_ch_ms": ingest_ch_ms,
        "ingest_bh_ms": ingest_bh_ms,
        "ch_db_bytes": dir_size_bytes(ch_db),
        "bh_db_bytes": dir_size_bytes(bh_db),
    })
    return res


# ---------------------------------------------------------------------------
# Suite 2: SSB (SF10 default, normalized 5-table Star Schema)
# ---------------------------------------------------------------------------

SSB_SCHEMAS: dict[str, str] = {
    "dates": """
        CREATE TABLE dates (
            d_datekey          UInt32,
            d_date             String,
            d_dayofweek        LowCardinality(String),
            d_month            LowCardinality(String),
            d_year             UInt16,
            d_yearmonthnum     UInt32,
            d_yearmonth        LowCardinality(String),
            d_daynuminweek     UInt8,
            d_daynuminmonth    UInt8,
            d_daynuminyear     UInt16,
            d_monthnuminyear   UInt8,
            d_weeknuminyear    UInt8,
            d_sellingseason    LowCardinality(String),
            d_lastdayinweekfl  UInt8,
            d_lastdayinmonthfl UInt8,
            d_holidayfl        UInt8,
            d_weekdayfl        UInt8
        ) ENGINE = MergeTree ORDER BY d_datekey
    """,
    "customer": """
        CREATE TABLE customer (
            c_custkey    UInt32,
            c_name       String,
            c_address    String,
            c_city       LowCardinality(String),
            c_nation     LowCardinality(String),
            c_region     LowCardinality(String),
            c_phone      String,
            c_mktsegment LowCardinality(String)
        ) ENGINE = MergeTree ORDER BY c_custkey
    """,
    "supplier": """
        CREATE TABLE supplier (
            s_suppkey UInt32,
            s_name    String,
            s_address String,
            s_city    LowCardinality(String),
            s_nation  LowCardinality(String),
            s_region  LowCardinality(String),
            s_phone   String
        ) ENGINE = MergeTree ORDER BY s_suppkey
    """,
    "part": """
        CREATE TABLE part (
            p_partkey   UInt32,
            p_name      String,
            p_mfgr      LowCardinality(String),
            p_category  LowCardinality(String),
            p_brand     LowCardinality(String),
            p_color     LowCardinality(String),
            p_type      LowCardinality(String),
            p_size      UInt8,
            p_container LowCardinality(String)
        ) ENGINE = MergeTree ORDER BY p_partkey
    """,
    "lineorder": """
        CREATE TABLE lineorder (
            lo_orderkey      UInt64,
            lo_linenumber    UInt8,
            lo_custkey       UInt32,
            lo_partkey       UInt32,
            lo_suppkey       UInt32,
            lo_orderdate     UInt32,
            lo_orderpriority LowCardinality(String),
            lo_shippriority  UInt8,
            lo_quantity      UInt8,
            lo_extendedprice UInt64,
            lo_ordtotalprice UInt64,
            lo_discount      UInt8,
            lo_revenue       UInt64,
            lo_supplycost    UInt64,
            lo_tax           UInt8,
            lo_commitdate    UInt32,
            lo_shipmode      LowCardinality(String)
        ) ENGINE = MergeTree ORDER BY (lo_orderdate, lo_orderkey)
    """,
}


def ssb_gen_queries(sf: int) -> dict[str, str]:
    n_cust = 30_000 * sf
    n_supp = 2_000 * sf
    n_part = 80_000 * sf
    n_lo = 6_000_000 * sf
    return {
        "dates": """
            WITH addDays(toDate('1992-01-01'), number) AS dt
            SELECT
                toUInt32(toYYYYMMDD(dt)) AS d_datekey,
                toString(dt) AS d_date,
                ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday'][toDayOfWeek(dt)] AS d_dayofweek,
                ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'][toMonth(dt)] AS d_month,
                toUInt16(toYear(dt)) AS d_year,
                toUInt32(toYYYYMM(dt)) AS d_yearmonthnum,
                concat(['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][toMonth(dt)], toString(toYear(dt))) AS d_yearmonth,
                toUInt8(toDayOfWeek(dt)) AS d_daynuminweek,
                toUInt8(toDayOfMonth(dt)) AS d_daynuminmonth,
                toUInt16(toDayOfYear(dt)) AS d_daynuminyear,
                toUInt8(toMonth(dt)) AS d_monthnuminyear,
                toUInt8(toWeek(dt)) AS d_weeknuminyear,
                multiIf(toMonth(dt) IN (11, 12), 'Christmas', toMonth(dt) IN (1, 2), 'Winter', toMonth(dt) IN (3, 4, 5), 'Spring', toMonth(dt) IN (6, 7, 8), 'Summer', 'Fall') AS d_sellingseason,
                toUInt8(toDayOfWeek(dt) = 7) AS d_lastdayinweekfl,
                toUInt8(toMonth(addDays(dt, 1)) != toMonth(dt)) AS d_lastdayinmonthfl,
                toUInt8(toDayOfYear(dt) = 1 OR (toMonth(dt) = 12 AND toDayOfMonth(dt) = 25)) AS d_holidayfl,
                toUInt8(toDayOfWeek(dt) <= 5) AS d_weekdayfl
            FROM numbers(2556)
        """,
        "customer": f"""
            WITH (cityHash64(number, 101) % 5) AS ridx,
                 (cityHash64(number, 102) % 5) AS nidx,
                 (cityHash64(number, 103) % 10) AS cidx,
                 ['AFRICA', 'AMERICA', 'ASIA', 'EUROPE', 'MIDDLE EAST'][ridx + 1] AS region,
                 multiIf(
                     ridx = 0, ['ALGERIA', 'ETHIOPIA', 'KENYA', 'MOROCCO', 'MOZAMBIQUE'][nidx + 1],
                     ridx = 1, ['ARGENTINA', 'BRAZIL', 'CANADA', 'PERU', 'UNITED STATES'][nidx + 1],
                     ridx = 2, ['CHINA', 'INDIA', 'INDONESIA', 'JAPAN', 'VIETNAM'][nidx + 1],
                     ridx = 3, ['FRANCE', 'GERMANY', 'ROMANIA', 'RUSSIA', 'UNITED KINGDOM'][nidx + 1],
                     ['EGYPT', 'IRAN', 'IRAQ', 'JORDAN', 'SAUDI ARABIA'][nidx + 1]
                 ) AS nation
            SELECT
                toUInt32(number + 1) AS c_custkey,
                concat('Customer#', leftPad(toString(number + 1), 9, '0')) AS c_name,
                concat(toString(number % 999), ' Cust Rd') AS c_address,
                concat(leftPad(substring(nation, 1, 9), 9, ' '), toString(cidx)) AS c_city,
                nation AS c_nation,
                region AS c_region,
                concat('11-111-111-', leftPad(toString(number % 10000), 4, '0')) AS c_phone,
                ['AUTOMOBILE', 'BUILDING', 'FURNITURE', 'MACHINERY', 'HOUSEHOLD'][(cityHash64(number, 104) % 5) + 1] AS c_mktsegment
            FROM numbers({n_cust})
        """,
        "supplier": f"""
            WITH (cityHash64(number, 111) % 5) AS ridx,
                 (cityHash64(number, 112) % 5) AS nidx,
                 (cityHash64(number, 113) % 10) AS cidx,
                 ['AFRICA', 'AMERICA', 'ASIA', 'EUROPE', 'MIDDLE EAST'][ridx + 1] AS region,
                 multiIf(
                     ridx = 0, ['ALGERIA', 'ETHIOPIA', 'KENYA', 'MOROCCO', 'MOZAMBIQUE'][nidx + 1],
                     ridx = 1, ['ARGENTINA', 'BRAZIL', 'CANADA', 'PERU', 'UNITED STATES'][nidx + 1],
                     ridx = 2, ['CHINA', 'INDIA', 'INDONESIA', 'JAPAN', 'VIETNAM'][nidx + 1],
                     ridx = 3, ['FRANCE', 'GERMANY', 'ROMANIA', 'RUSSIA', 'UNITED KINGDOM'][nidx + 1],
                     ['EGYPT', 'IRAN', 'IRAQ', 'JORDAN', 'SAUDI ARABIA'][nidx + 1]
                 ) AS nation
            SELECT
                toUInt32(number + 1) AS s_suppkey,
                concat('Supplier#', leftPad(toString(number + 1), 9, '0')) AS s_name,
                concat(toString(number % 999), ' Supp Rd') AS s_address,
                concat(leftPad(substring(nation, 1, 9), 9, ' '), toString(cidx)) AS s_city,
                nation AS s_nation,
                region AS s_region,
                concat('22-222-222-', leftPad(toString(number % 10000), 4, '0')) AS s_phone
            FROM numbers({n_supp})
        """,
        "part": f"""
            WITH (cityHash64(number, 121) % 5) + 1 AS mfgr_i,
                 (cityHash64(number, 122) % 5) + 1 AS cat_i,
                 (cityHash64(number, 123) % 40) + 1 AS br_i
            SELECT
                toUInt32(number + 1) AS p_partkey,
                concat('part-', toString(number + 1)) AS p_name,
                concat('MFGR#', toString(mfgr_i)) AS p_mfgr,
                concat('MFGR#', toString(mfgr_i), toString(cat_i)) AS p_category,
                concat('MFGR#', toString(mfgr_i), toString(cat_i), leftPad(toString(br_i), 2, '0')) AS p_brand,
                ['red', 'green', 'blue', 'yellow', 'black', 'white'][(cityHash64(number, 124) % 6) + 1] AS p_color,
                concat('STANDARD ', ['TIN', 'STEEL', 'BRASS'][(cityHash64(number, 125) % 3) + 1]) AS p_type,
                toUInt8((cityHash64(number, 126) % 50) + 1) AS p_size,
                ['SM BOX', 'MED BOX', 'LG BOX'][(cityHash64(number, 127) % 3) + 1] AS p_container
            FROM numbers({n_part})
        """,
        "lineorder": f"""
            WITH addDays(toDate('1992-01-01'), cityHash64(number, 131) % 2556) AS odt,
                 toUInt64(((cityHash64(number, 132) % 500000) + 1000)) AS extprice,
                 toUInt8(cityHash64(number, 133) % 11) AS disc
            SELECT
                toUInt64(intDiv(number, 4) + 1) AS lo_orderkey,
                toUInt8((number % 4) + 1) AS lo_linenumber,
                toUInt32((cityHash64(number, 134) % {n_cust}) + 1) AS lo_custkey,
                toUInt32((cityHash64(number, 135) % {n_part}) + 1) AS lo_partkey,
                toUInt32((cityHash64(number, 136) % {n_supp}) + 1) AS lo_suppkey,
                toUInt32(toYYYYMMDD(odt)) AS lo_orderdate,
                ['1-URGENT', '2-HIGH', '3-MEDIUM', '4-NOT SPECIFIED', '5-LOW'][(cityHash64(number, 137) % 5) + 1] AS lo_orderpriority,
                toUInt8(0) AS lo_shippriority,
                toUInt8((cityHash64(number, 138) % 50) + 1) AS lo_quantity,
                extprice AS lo_extendedprice,
                extprice * 4 AS lo_ordtotalprice,
                disc AS lo_discount,
                toUInt64(intDiv(extprice * (100 - disc), 100)) AS lo_revenue,
                toUInt64(intDiv(extprice * 60, 100)) AS lo_supplycost,
                toUInt8(cityHash64(number, 139) % 9) AS lo_tax,
                toUInt32(toYYYYMMDD(addDays(odt, (cityHash64(number, 140) % 60) + 1))) AS lo_commitdate,
                ['REG AIR', 'AIR', 'RAIL', 'SHIP', 'TRUCK', 'MAIL', 'FOB'][(cityHash64(number, 141) % 7) + 1] AS lo_shipmode
            FROM numbers({n_lo})
        """,
    }


def run_suite_ssb(args: argparse.Namespace, data_root: str) -> dict[str, Any]:
    sf = int(args.sf)
    base = os.path.join(data_root, f"ssb_sf{sf}")
    pq_dir = os.path.join(base, "parquet")
    ch_db = os.path.join(base, "ch_db")
    bh_db = os.path.join(base, "bh_db")
    marker = os.path.join(base, "ready.json")
    expected_marker = {"suite": "ssb", "sf": sf, "version": 1}

    ingest_ch_ms: dict[str, float] = {}
    ingest_bh_ms: dict[str, float] = {}
    pq_bytes: dict[str, int] = {}

    if args.reuse_data and read_marker(marker) == expected_marker and os.path.isdir(ch_db) and os.path.isdir(bh_db):
        log(f"[ssb] Reusing existing SF{sf} data in {base}")
    else:
        log(f"[ssb] Generating SF{sf} Parquet in {pq_dir}")
        os.makedirs(pq_dir, exist_ok=True)
        shutil.rmtree(ch_db, ignore_errors=True)
        shutil.rmtree(bh_db, ignore_errors=True)
        gens = ssb_gen_queries(sf)
        for tbl in ("dates", "customer", "supplier", "part", "lineorder"):
            pq_path = os.path.join(pq_dir, f"{tbl}.parquet")
            if not (args.reuse_data and os.path.isfile(pq_path) and os.path.getsize(pq_path) > 0):
                t0 = time.perf_counter()
                sz = ch_generate_parquet(args.ch_bin, pq_path, gens[tbl], timeout=args.timeout * 4)
                log(f"  gen {tbl}.parquet: {sz / 1048576:.1f} MiB ({time.perf_counter() - t0:.1f}s)")
            else:
                sz = os.path.getsize(pq_path)
            pq_bytes[tbl] = sz
            ingest_ch_ms[tbl] = ingest_table_ch(args.ch_bin, ch_db, tbl, SSB_SCHEMAS[tbl], pq_path, timeout=args.timeout * 4)
            ingest_bh_ms[tbl] = ingest_table_bh(args.bh_local, bh_db, tbl, SSB_SCHEMAS[tbl], pq_path, timeout=args.timeout * 4)
            log(f"  ingest {tbl}: CH={ingest_ch_ms[tbl]:.0f}ms BH={ingest_bh_ms[tbl]:.0f}ms")
        write_marker(marker, expected_marker)

    queries = load_query_manifest(SSB_QUERIES_JSON)
    log(f"[ssb] Running all {len(queries)} SSB SF{sf} queries ({args.runs} runs each)")
    res = run_ab_queries(
        queries, ch_db, bh_db,
        ch_bin=args.ch_bin, bh_server=args.bh_server,
        runs=args.runs, timeout=args.timeout,
        log_dir=os.path.join(base, "logs"),
    )
    res.update({
        "suite": "ssb",
        "sf": sf,
        "parquet_bytes": pq_bytes,
        "ingest_ch_ms": ingest_ch_ms,
        "ingest_bh_ms": ingest_bh_ms,
        "ch_db_bytes": dir_size_bytes(ch_db),
        "bh_db_bytes": dir_size_bytes(bh_db),
    })
    return res


# ---------------------------------------------------------------------------
# Suite 3: Cardinality & Skew Matrix (6 adversarial distributions)
# ---------------------------------------------------------------------------

def skew_specs(skew_rows: int) -> list[dict[str, Any]]:
    wide_rows = max(2000, skew_rows // 12)
    short_rows = skew_rows * 2
    sparse_rows = skew_rows * 2
    return [
        {
            "name": "skew_zipf0",
            "rows": skew_rows,
            "create": """
                CREATE TABLE skew_zipf0 (
                    id  UInt64,
                    k   UInt64,
                    s   String,
                    val Int64
                ) ENGINE = MergeTree ORDER BY id
            """,
            "select": f"""
                SELECT
                    number AS id,
                    cityHash64(number, 1) AS k,
                    concat('key_', hex(cityHash64(number, 2))) AS s,
                    toInt64(cityHash64(number, 3) % 100000) AS val
                FROM numbers({skew_rows})
            """,
            "queries": [
                {"id": "zipf0_gb_u64", "ordered": True, "sql": "SELECT k, count() AS c, sum(val) AS sv FROM skew_zipf0 GROUP BY k ORDER BY c DESC, k ASC LIMIT 20"},
                {"id": "zipf0_gb_str", "ordered": True, "sql": "SELECT s, count() AS c FROM skew_zipf0 GROUP BY s ORDER BY c DESC, s ASC LIMIT 20"},
                {"id": "zipf0_struniq", "ordered": False, "sql": "SELECT uniqExact(s) FROM skew_zipf0"},
                {"id": "zipf0_orderby", "ordered": True, "sql": "SELECT id, k, val FROM skew_zipf0 ORDER BY val DESC, id ASC LIMIT 50"},
                {"id": "zipf0_distinct", "ordered": False, "sql": "SELECT count() FROM (SELECT DISTINCT k FROM skew_zipf0)"},
            ],
        },
        {
            "name": "skew_zipf15",
            "rows": skew_rows,
            "create": """
                CREATE TABLE skew_zipf15 (
                    id  UInt64,
                    k   UInt64,
                    s   String,
                    val Int64
                ) ENGINE = MergeTree ORDER BY id
            """,
            "select": f"""
                WITH greatest(1e-9, (toFloat64(cityHash64(number, 11) % 1000000000) + 0.5) / 1000000000.0) AS u,
                     least(100000, toUInt64(floor(pow(u, -2.0)))) AS z
                SELECT
                    number AS id,
                    z AS k,
                    concat('hot_', toString(z)) AS s,
                    toInt64(number % 1000) AS val
                FROM numbers({skew_rows})
            """,
            "queries": [
                {"id": "zipf15_gb_u64", "ordered": True, "sql": "SELECT k, count() AS c, sum(val) AS sv FROM skew_zipf15 GROUP BY k ORDER BY c DESC, k ASC LIMIT 20"},
                {"id": "zipf15_strmulti", "ordered": True, "sql": "SELECT s, k, count() AS c FROM skew_zipf15 GROUP BY s, k ORDER BY c DESC, s ASC LIMIT 20"},
                {"id": "zipf15_join", "ordered": True, "sql": "SELECT d.grp, count() AS c, sum(t.val) AS sv FROM skew_zipf15 t JOIN skew_dim d ON t.k = d.k GROUP BY d.grp ORDER BY sv DESC, d.grp ASC LIMIT 20"},
                {"id": "zipf15_prewhere", "ordered": False, "sql": "SELECT count(), sum(val) FROM skew_zipf15 PREWHERE k = 1"},
            ],
        },
        {
            "name": "incomp_uuid",
            "rows": skew_rows,
            "create": """
                CREATE TABLE incomp_uuid (
                    id   UInt64,
                    u    UUID,
                    hex  String,
                    val  Int64
                ) ENGINE = MergeTree ORDER BY id
            """,
            "select": f"""
                WITH leftPad(lower(hex(cityHash64(number, 21))), 16, '0') AS h1s,
                     leftPad(lower(hex(cityHash64(number, 22))), 16, '0') AS h2s,
                     leftPad(lower(hex(cityHash64(number, 23))), 16, '0') AS h3s
                SELECT
                    number AS id,
                    toUUID(concat(
                        substring(h1s, 1, 8), '-',
                        substring(h1s, 9, 4), '-',
                        substring(h1s, 13, 4), '-',
                        substring(h2s, 1, 4), '-',
                        substring(h2s, 5, 12)
                    )) AS u,
                    concat(h1s, h2s, substring(h3s, 1, 4)) AS hex,
                    toInt64(cityHash64(number, 21) % 100000) AS val
                FROM numbers({skew_rows})
            """,
            "queries": [
                {"id": "uuid_gb_hex", "ordered": True, "sql": "SELECT hex, count() AS c FROM incomp_uuid GROUP BY hex ORDER BY c DESC, hex ASC LIMIT 20"},
                {"id": "uuid_struniq", "ordered": False, "sql": "SELECT uniqExact(hex) FROM incomp_uuid"},
                {"id": "uuid_orderby", "ordered": True, "sql": "SELECT id, hex FROM incomp_uuid ORDER BY hex DESC LIMIT 20"},
                {"id": "uuid_distinct", "ordered": False, "sql": "SELECT count() FROM (SELECT DISTINCT hex FROM incomp_uuid)"},
            ],
        },
        {
            "name": "wide_json",
            "rows": wide_rows,
            "create": """
                CREATE TABLE wide_json (
                    id      UInt64,
                    bucket  UInt32,
                    payload String
                ) ENGINE = MergeTree ORDER BY id
            """,
            "select": f"""
                WITH (cityHash64(number, 31) % 28672) + 4096 AS plen,
                     repeat(lower(concat(hex(cityHash64(number, 32)), hex(cityHash64(number, 33)))), intDiv(plen, 32) + 1) AS blob
                SELECT
                    number AS id,
                    toUInt32(cityHash64(number, 34) % 50000) AS bucket,
                    concat('{{"id":', toString(number), ',"b":', toString(cityHash64(number, 34) % 50000), ',"d":"', substring(blob, 1, plen), '"}}') AS payload
                FROM numbers({wide_rows})
            """,
            "queries": [
                {"id": "wide_scan", "ordered": False, "sql": "SELECT count(), sum(length(payload)) FROM wide_json"},
                {"id": "wide_gb_bucket", "ordered": True, "sql": "SELECT bucket, count() AS c, sum(length(payload)) AS sl FROM wide_json GROUP BY bucket ORDER BY sl DESC, bucket ASC LIMIT 20"},
                {"id": "wide_prewhere", "ordered": False, "sql": "SELECT count(), sum(length(payload)) FROM wide_json PREWHERE bucket < 500"},
                {"id": "wide_orderby", "ordered": True, "sql": "SELECT id, bucket, length(payload) FROM wide_json ORDER BY bucket DESC, id ASC LIMIT 50"},
            ],
        },
        {
            "name": "short_str",
            "rows": short_rows,
            "create": """
                CREATE TABLE short_str (
                    id  UInt64,
                    s   String,
                    val UInt32
                ) ENGINE = MergeTree ORDER BY id
            """,
            "select": f"""
                SELECT
                    number AS id,
                    substring(lower(hex(cityHash64(number, 41))), 1, (cityHash64(number, 42) % 8) + 1) AS s,
                    toUInt32(cityHash64(number, 43) % 1000) AS val
                FROM numbers({short_rows})
            """,
            "queries": [
                {"id": "short_gb_str", "ordered": True, "sql": "SELECT s, count() AS c, sum(val) AS sv FROM short_str GROUP BY s ORDER BY c DESC, s ASC LIMIT 20"},
                {"id": "short_struniq", "ordered": False, "sql": "SELECT uniqExact(s) FROM short_str"},
                {"id": "short_distinct", "ordered": False, "sql": "SELECT count() FROM (SELECT DISTINCT s FROM short_str)"},
            ],
        },
        {
            "name": "sparse99_str",
            "rows": sparse_rows,
            "create": """
                CREATE TABLE sparse99_str (
                    id  UInt64,
                    k   UInt64,
                    s   String,
                    val Int64
                ) ENGINE = MergeTree ORDER BY id
            """,
            "select": f"""
                WITH (cityHash64(number, 51) % 100) = 0 AS hit
                SELECT
                    number AS id,
                    if(hit, (cityHash64(number, 52) % 500000) + 1, 0) AS k,
                    if(hit, concat('sp_', toString(cityHash64(number, 53) % 500000)), '') AS s,
                    if(hit, toInt64(cityHash64(number, 54) % 10000), 0) AS val
                FROM numbers({sparse_rows})
            """,
            "queries": [
                {"id": "sparse_gb_str", "ordered": True, "sql": "SELECT s, count() AS c, sum(val) AS sv FROM sparse99_str GROUP BY s ORDER BY c DESC, s ASC LIMIT 20"},
                {"id": "sparse_prewhere", "ordered": False, "sql": "SELECT count(), sum(val) FROM sparse99_str PREWHERE s != ''"},
                {"id": "sparse_struniq", "ordered": False, "sql": "SELECT uniqExact(s) FROM sparse99_str"},
                {"id": "sparse_gb_u64", "ordered": True, "sql": "SELECT k, count() AS c FROM sparse99_str GROUP BY k ORDER BY c DESC, k ASC LIMIT 20"},
            ],
        },
    ]


def run_suite_skew(args: argparse.Namespace, data_root: str) -> dict[str, Any]:
    skew_rows = int(args.skew_rows)
    base = os.path.join(data_root, f"skew_{skew_rows}")
    pq_dir = os.path.join(base, "parquet")
    ch_db = os.path.join(base, "ch_db")
    bh_db = os.path.join(base, "bh_db")
    marker = os.path.join(base, "ready.json")
    expected_marker = {"suite": "skew", "skew_rows": skew_rows, "version": 1}

    specs = skew_specs(skew_rows)
    dim_create = """
        CREATE TABLE skew_dim (
            k   UInt64,
            grp UInt32,
            tag String
        ) ENGINE = MergeTree ORDER BY k
    """
    dim_select = """
        SELECT
            number + 1 AS k,
            toUInt32(number % 64) AS grp,
            concat('grp_', toString(number % 64)) AS tag
        FROM numbers(100000)
    """

    pq_bytes: dict[str, int] = {}
    if args.reuse_data and read_marker(marker) == expected_marker and os.path.isdir(ch_db) and os.path.isdir(bh_db):
        log(f"[skew] Reusing existing data in {base}")
    else:
        os.makedirs(pq_dir, exist_ok=True)
        shutil.rmtree(ch_db, ignore_errors=True)
        shutil.rmtree(bh_db, ignore_errors=True)
        dim_pq = os.path.join(pq_dir, "skew_dim.parquet")
        pq_bytes["skew_dim"] = ch_generate_parquet(args.ch_bin, dim_pq, dim_select, timeout=args.timeout * 2)
        ingest_table_ch(args.ch_bin, ch_db, "skew_dim", dim_create, dim_pq, timeout=args.timeout * 2)
        ingest_table_bh(args.bh_local, bh_db, "skew_dim", dim_create, dim_pq, timeout=args.timeout * 2)
        for sp in specs:
            name = sp["name"]
            pq_path = os.path.join(pq_dir, f"{name}.parquet")
            if not (args.reuse_data and os.path.isfile(pq_path) and os.path.getsize(pq_path) > 0):
                t0 = time.perf_counter()
                sz = ch_generate_parquet(args.ch_bin, pq_path, sp["select"], timeout=args.timeout * 4)
                log(f"  gen {name}.parquet ({sp['rows']} rows): {sz / 1048576:.1f} MiB ({time.perf_counter() - t0:.1f}s)")
            else:
                sz = os.path.getsize(pq_path)
            pq_bytes[name] = sz
            ch_ms = ingest_table_ch(args.ch_bin, ch_db, name, sp["create"], pq_path, timeout=args.timeout * 4)
            bh_ms = ingest_table_bh(args.bh_local, bh_db, name, sp["create"], pq_path, timeout=args.timeout * 4)
            log(f"  ingest {name}: CH={ch_ms:.0f}ms BH={bh_ms:.0f}ms")
        write_marker(marker, expected_marker)

    all_queries: list[dict[str, Any]] = []
    for sp in specs:
        all_queries.extend(sp["queries"])

    log(f"[skew] Running {len(all_queries)} skew matrix queries across 6 distributions")
    res = run_ab_queries(
        all_queries, ch_db, bh_db,
        ch_bin=args.ch_bin, bh_server=args.bh_server,
        runs=args.runs, timeout=args.timeout,
        log_dir=os.path.join(base, "logs"),
    )
    res.update({
        "suite": "skew",
        "skew_rows": skew_rows,
        "parquet_bytes": pq_bytes,
        "distributions": [{"name": sp["name"], "rows": sp["rows"]} for sp in specs],
    })
    return res


# ---------------------------------------------------------------------------
# Suite 4: Fragmented LSM Stress (200-500 unmerged parts, ulimit -n 1024/4096)
# ---------------------------------------------------------------------------

def lsm_create_sql(table: str, partitioned: bool = True) -> str:
    cols = ["p UInt8", "id UInt64", "k UInt32", "s String"]
    for i in range(1, 17):
        cols.append(f"c{i} UInt64")
    part_clause = "PARTITION BY p " if partitioned else ""
    return (
        f"CREATE TABLE {table} ({', '.join(cols)}) "
        f"ENGINE = MergeTree {part_clause}ORDER BY id "
        f"SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
    )


def lsm_insert_batch_sql(table: str, part_id: int, batch_idx: int, rows_per_part: int = 1000) -> str:
    base = batch_idx * rows_per_part
    c_exprs = [f"toUInt64(cityHash64(number + {base}, {i}) % 100000)" for i in range(1, 17)]
    return (
        f"INSERT INTO {table} "
        f"SELECT toUInt8({part_id}), toUInt64(number + {base}), "
        f"toUInt32((number + {base}) % 500), "
        f"concat('frag_', toString((number + {base}) % 2000)), "
        f"{', '.join(c_exprs)} "
        f"FROM numbers({rows_per_part})"
    )


def run_concurrent_queries(
    host: str,
    port: int,
    queries: list[str],
    concurrency: int,
    timeout: float,
    pid: int | None = None,
) -> dict[str, Any]:
    stop_evt = threading.Event()
    peak_fd = read_proc_fd_count(pid) or 0

    def fd_sampler() -> None:
        nonlocal peak_fd
        while not stop_evt.is_set():
            cnt = read_proc_fd_count(pid)
            if cnt is not None and cnt > peak_fd:
                peak_fd = cnt
            time.sleep(0.02)

    sampler = threading.Thread(target=fd_sampler, daemon=True)
    sampler.start()

    def worker(wid: int) -> list[dict[str, Any]]:
        cli = PersistentHttpClient(host=host, port=port, timeout=timeout)
        out: list[dict[str, Any]] = []
        try:
            for qi in range(len(queries)):
                sql = queries[(wid + qi) % len(queries)]
                r = http_exec(cli, sql, timeout=timeout)
                out.append(r)
        finally:
            cli.close()
        return out

    t0 = time.perf_counter()
    results: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as ex:
        futs = [ex.submit(worker, w) for w in range(concurrency)]
        for fut in concurrent.futures.as_completed(futs):
            results.extend(fut.result())
    wall_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    stop_evt.set()
    sampler.join(timeout=2.0)

    errors = [r for r in results if r["status"] != "ok"]
    emfile = sum(1 for r in errors if "EMFILE" in r["stderr"] or "Too many open files" in r["stderr"])
    times = [r["ms"] for r in results if r["status"] == "ok"]
    return {
        "concurrency": concurrency,
        "total_requests": len(results),
        "errors": len(errors),
        "emfile_errors": emfile,
        "sample_error": errors[0]["stderr"][:250] if errors else "",
        "wall_ms": wall_ms,
        "p50_ms": percentile(times, 50),
        "p95_ms": percentile(times, 95),
        "max_ms": round(max(times), 3) if times else None,
        "peak_fd": peak_fd,
    }


def run_suite_lsm(args: argparse.Namespace, data_root: str) -> dict[str, Any]:
    base = os.path.join(data_root, "lsm")
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base, exist_ok=True)
    log_dir = os.path.join(base, "logs")
    os.makedirs(log_dir, exist_ok=True)

    rows_per_part = 1000
    lsm_queries = [
        {"id": "full_scan", "ordered": False, "sql": "SELECT count(), sum(c1), sum(c2), sum(c16) FROM t_frag"},
        {"id": "prewhere", "ordered": False, "sql": "SELECT count(), sum(c3) FROM t_frag PREWHERE k < 50"},
        {"id": "topk_gb", "ordered": True, "sql": "SELECT k, count() AS c, sum(c1) AS s1 FROM t_frag GROUP BY k ORDER BY s1 DESC, k ASC LIMIT 20"},
        {"id": "join", "ordered": True, "sql": "SELECT d.grp, count() AS c, sum(f.c1) AS s1 FROM t_frag f JOIN t_dim d ON f.k = d.k GROUP BY d.grp ORDER BY s1 DESC, d.grp ASC LIMIT 20"},
        {"id": "order_lim50", "ordered": True, "sql": "SELECT id, k, c1 FROM t_frag ORDER BY c1 DESC, id ASC LIMIT 50"},
    ]

    report: dict[str, Any] = {"suite": "lsm", "profiles": []}

    for nofile in (1024, 4096):
        bh_db = os.path.join(base, f"bh_nofile_{nofile}")
        ch_db = os.path.join(base, f"ch_nofile_{nofile}")
        bh_log = os.path.join(log_dir, f"bh_nofile_{nofile}.log")
        ch_log = os.path.join(log_dir, f"ch_nofile_{nofile}.log")
        prof: dict[str, Any] = {"ulimit_n": nofile, "stages": {}}

        log(f"[lsm] Starting BH (--merge-threads 0, ulimit -n {nofile}) and CH")
        with BloodHouseServer(
            bh_db,
            binary=args.bh_server,
            merge_threads=0,
            threads=4,
            http_workers=32,
            nofile=nofile,
            stderr_log=bh_log,
        ) as bh_srv, ClickHouseServer(
            ch_db,
            binary=args.ch_bin,
            stderr_log=ch_log,
        ) as ch_srv:
            bh_cli = PersistentHttpClient(host=bh_srv.host, port=bh_srv.port, timeout=args.timeout)
            ch_cli = PersistentHttpClient(host=ch_srv.host, port=ch_srv.port, timeout=args.timeout)
            try:
                for cli in (bh_cli, ch_cli):
                    r = http_exec(cli, lsm_create_sql("t_frag", partitioned=True))
                    assert r["status"] == "ok", r["stderr"]
                    r = http_exec(cli, "CREATE TABLE t_dim (k UInt32, grp UInt32) ENGINE = MergeTree ORDER BY k")
                    assert r["status"] == "ok", r["stderr"]
                    r = http_exec(cli, "INSERT INTO t_dim SELECT toUInt32(number), toUInt32(number % 25) FROM numbers(500)")
                    assert r["status"] == "ok", r["stderr"]

                inserted = 0
                for target_parts in (200, 500):
                    while inserted < target_parts:
                        sql = lsm_insert_batch_sql("t_frag", inserted % 4, inserted, rows_per_part)
                        rb = http_exec(bh_cli, sql, timeout=120.0)
                        rc = http_exec(ch_cli, sql, timeout=120.0)
                        if rb["status"] != "ok" or rc["status"] != "ok":
                            log(f"  INSERT part {inserted} failed: BH={rb['stderr'][:120]} CH={rc['stderr'][:120]}")
                            break
                        inserted += 1

                    # Parity check on all 5 queries
                    parity: dict[str, str] = {}
                    for q in lsm_queries:
                        rc = http_exec(ch_cli, q["sql"], timeout=args.timeout)
                        rb = http_exec(bh_cli, q["sql"], timeout=args.timeout)
                        if rc["status"] == "ok" and rb["status"] == "ok":
                            ok, _ = compare_results(rc["stdout"], rb["stdout"], ordered=q["ordered"])
                            parity[q["id"]] = "pass" if ok else "fail"
                        else:
                            parity[q["id"]] = f"err(ch={rc['status']},bh={rb['status']})"

                    conc_runs = []
                    q_sqls = [q["sql"] for q in lsm_queries]
                    for conc in (1, 8, 16):
                        cr = run_concurrent_queries(bh_srv.host, bh_srv.port, q_sqls, conc, args.timeout, pid=bh_srv.pid)
                        conc_runs.append(cr)
                        log(f"  [n={nofile} parts={inserted} c={conc}] wall={cr['wall_ms']:.0f}ms errs={cr['errors']} emfile={cr['emfile_errors']} peak_fd={cr['peak_fd']}")

                    prof["stages"][f"parts_{inserted}"] = {
                        "parity": parity,
                        "concurrency": conc_runs,
                    }

                # Single-partition 350-part stress check (past parts_to_delay_insert=300)
                if nofile == 1024:
                    http_exec(bh_cli, lsm_create_sql("t_frag_1p", partitioned=False))
                    sp_inserted = 0
                    sp_err = ""
                    for i in range(350):
                        rb = http_exec(bh_cli, lsm_insert_batch_sql("t_frag_1p", 0, i, 200), timeout=60.0)
                        if rb["status"] != "ok":
                            sp_err = rb["stderr"][:200]
                            break
                        sp_inserted += 1
                    q1p = http_exec(bh_cli, "SELECT count(), sum(c1) FROM t_frag_1p", timeout=120.0)
                    prof["single_partition_350"] = {
                        "parts_inserted": sp_inserted,
                        "insert_error": sp_err,
                        "scan_status": q1p["status"],
                        "scan_ms": q1p["ms"],
                        "scan_out": q1p["stdout"].strip()[:100],
                    }

                    # OPTIMIZE TABLE t_frag FINAL under ulimit -n 1024
                    t0 = time.perf_counter()
                    opt = http_exec(bh_cli, "OPTIMIZE TABLE t_frag FINAL", timeout=args.timeout)
                    opt_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                    post_cnt = http_exec(bh_cli, "SELECT count() FROM t_frag", timeout=60.0)
                    prof["optimize_final"] = {
                        "status": opt["status"],
                        "ms": opt_ms,
                        "stderr": opt["stderr"][:300],
                        "post_row_count": post_cnt["stdout"].strip(),
                        "expected_row_count": str(inserted * rows_per_part),
                    }
            finally:
                bh_cli.close()
                ch_cli.close()
            prof["bh_peak_rss_mib"] = server_peak_rss_mib(bh_srv)
            prof["bh_oom_kill"] = bh_srv.max_oom_kill
        prof["bh_log_emfile_count"] = check_emfile_in_log(bh_log)
        report["profiles"].append(prof)
    return report


# ---------------------------------------------------------------------------
# Suite 5: Multi-Tenant Mixed Load (MemoryMax=12G, 3 heavy + 20 point clients)
# ---------------------------------------------------------------------------

def run_suite_multitenant(args: argparse.Namespace, data_root: str) -> dict[str, Any]:
    base = os.path.join(data_root, "multitenant")
    pq_dir = os.path.join(base, "parquet")
    ch_db = os.path.join(base, "ch_db")
    bh_db = os.path.join(base, "bh_db")
    marker = os.path.join(base, "ready.json")
    fact_rows = min(10_000_000, max(500_000, int(args.skew_rows // 2)))
    dim_rows = max(50_000, fact_rows // 20)
    expected_marker = {"suite": "multitenant", "fact_rows": fact_rows, "version": 1}

    fact_create = """
        CREATE TABLE mt_fact (
            id  UInt64,
            dk  UInt64,
            s   String,
            val Int64
        ) ENGINE = MergeTree ORDER BY id
    """
    dim_create = """
        CREATE TABLE mt_dim (
            dk  UInt64,
            grp UInt32,
            lbl String
        ) ENGINE = MergeTree ORDER BY dk
    """

    if args.reuse_data and read_marker(marker) == expected_marker and os.path.isdir(ch_db) and os.path.isdir(bh_db):
        log(f"[multitenant] Reusing existing data in {base}")
    else:
        os.makedirs(pq_dir, exist_ok=True)
        shutil.rmtree(ch_db, ignore_errors=True)
        shutil.rmtree(bh_db, ignore_errors=True)
        fact_pq = os.path.join(pq_dir, "mt_fact.parquet")
        dim_pq = os.path.join(pq_dir, "mt_dim.parquet")
        ch_generate_parquet(
            args.ch_bin,
            fact_pq,
            f"SELECT number AS id, cityHash64(number, 1) % {dim_rows} AS dk, concat('k_', hex(cityHash64(number, 2))) AS s, toInt64(cityHash64(number, 3) % 10000) AS val FROM numbers({fact_rows})",
            timeout=args.timeout * 2,
        )
        ch_generate_parquet(
            args.ch_bin,
            dim_pq,
            f"SELECT number AS dk, toUInt32(number % 100) AS grp, concat('dim_', hex(cityHash64(number, 9))) AS lbl FROM numbers({dim_rows})",
            timeout=args.timeout * 2,
        )
        ingest_table_ch(args.ch_bin, ch_db, "mt_fact", fact_create, fact_pq)
        ingest_table_ch(args.ch_bin, ch_db, "mt_dim", dim_create, dim_pq)
        ingest_table_bh(args.bh_local, bh_db, "mt_fact", fact_create, fact_pq)
        ingest_table_bh(args.bh_local, bh_db, "mt_dim", dim_create, dim_pq)
        write_marker(marker, expected_marker)

    heavy_queries = [
        "SELECT s, count() AS c, sum(val) AS sv FROM mt_fact GROUP BY s ORDER BY sv DESC LIMIT 10",
        "SELECT d.grp, count() AS c, sum(f.val) AS sv FROM mt_fact f JOIN mt_dim d ON f.dk = d.dk GROUP BY d.grp ORDER BY sv DESC LIMIT 10",
        "SELECT id, s, val FROM mt_fact ORDER BY s DESC, id ASC LIMIT 25",
    ]
    duration = float(args.mt_duration)

    def run_engine(label: str, srv: Any) -> dict[str, Any]:
        stop_evt = threading.Event()
        pt_latencies: list[float] = []
        pt_errors = 0
        pt_lock = threading.Lock()
        heavy_done = [0, 0, 0]
        heavy_errs = [0, 0, 0]

        def point_worker(wid: int) -> None:
            nonlocal pt_errors
            rng = random.Random(1000 + wid)
            cli = PersistentHttpClient(host=srv.host, port=srv.port, timeout=30.0)
            local_lats: list[float] = []
            local_errs = 0
            try:
                while not stop_evt.is_set():
                    target_id = rng.randrange(0, fact_rows)
                    r = http_exec(cli, f"SELECT id, dk, val FROM mt_fact WHERE id = {target_id}", timeout=30.0)
                    if r["status"] == "ok":
                        local_lats.append(r["ms"])
                    else:
                        local_errs += 1
            finally:
                cli.close()
            with pt_lock:
                pt_latencies.extend(local_lats)
                pt_errors += local_errs

        def heavy_worker(idx: int) -> None:
            cli = PersistentHttpClient(host=srv.host, port=srv.port, timeout=args.timeout)
            try:
                while not stop_evt.is_set():
                    r = http_exec(cli, heavy_queries[idx], timeout=args.timeout)
                    if r["status"] == "ok":
                        heavy_done[idx] += 1
                    else:
                        heavy_errs[idx] += 1
            finally:
                cli.close()

        log(f"[multitenant] Running {label} mixed load for {duration:.0f}s (3 heavy + 20 point clients, MemoryMax=12G)")
        t0 = time.perf_counter()
        threads: list[threading.Thread] = []
        for idx in range(3):
            t = threading.Thread(target=heavy_worker, args=(idx,), daemon=True)
            t.start()
            threads.append(t)
        for wid in range(20):
            t = threading.Thread(target=point_worker, args=(wid,), daemon=True)
            t.start()
            threads.append(t)

        time.sleep(duration)
        stop_evt.set()
        for t in threads:
            t.join(timeout=60.0)
        elapsed = time.perf_counter() - t0

        # Parity snapshot queries
        snap: dict[str, str] = {}
        scli = PersistentHttpClient(host=srv.host, port=srv.port, timeout=args.timeout)
        try:
            snap["point"] = http_exec(scli, f"SELECT id, dk, val FROM mt_fact WHERE id = {fact_rows // 2}", timeout=30.0)["stdout"]
            snap["heavy_join"] = http_exec(scli, heavy_queries[1], timeout=args.timeout)["stdout"]
        finally:
            scli.close()

        return {
            "elapsed_s": round(elapsed, 2),
            "point_count": len(pt_latencies),
            "point_errors": pt_errors,
            "point_qps": round(len(pt_latencies) / max(0.001, elapsed), 2),
            "point_p50_ms": percentile(pt_latencies, 50),
            "point_p95_ms": percentile(pt_latencies, 95),
            "point_p99_ms": percentile(pt_latencies, 99),
            "point_max_ms": round(max(pt_latencies), 3) if pt_latencies else None,
            "heavy_completions": {"groupby": heavy_done[0], "join": heavy_done[1], "orderby": heavy_done[2]},
            "heavy_errors": {"groupby": heavy_errs[0], "join": heavy_errs[1], "orderby": heavy_errs[2]},
            "peak_rss_mib": server_peak_rss_mib(srv),
            "oom_kill": srv.max_oom_kill,
            "_snap": snap,
        }

    with ClickHouseServer(
        ch_db, binary=args.ch_bin,
        memory_max="12G", memory_swap_max="0",
        stderr_log=os.path.join(base, "ch_stderr.log"),
    ) as ch_srv:
        ch_res = run_engine("clickhouse", ch_srv)

    with BloodHouseServer(
        bh_db, binary=args.bh_server,
        threads=16, http_workers=40,
        memory_max="12G", memory_swap_max="0",
        max_bytes_before_external_group_by=512 * 1024 * 1024,
        max_bytes_before_external_sort=512 * 1024 * 1024,
        max_bytes_in_join=512 * 1024 * 1024,
        stderr_log=os.path.join(base, "bh_stderr.log"),
    ) as bh_srv:
        bh_res = run_engine("bloodhouse", bh_srv)

    ch_snap = ch_res.pop("_snap")
    bh_snap = bh_res.pop("_snap")
    p_pt, _ = compare_results(ch_snap["point"], bh_snap["point"], ordered=True)
    p_hj, _ = compare_results(ch_snap["heavy_join"], bh_snap["heavy_join"], ordered=True)
    return {
        "suite": "multitenant",
        "fact_rows": fact_rows,
        "duration_s": duration,
        "clickhouse": ch_res,
        "bloodhouse": bh_res,
        "parity": {"point": "pass" if p_pt else "fail", "heavy_join": "pass" if p_hj else "fail"},
    }


# ---------------------------------------------------------------------------
# Suite 6: Cache Adversarial A/B Harness (Test A: DB >> RAM, Test B: DB << RAM)
# ---------------------------------------------------------------------------

def _gen_wide_cache_table(
    args: argparse.Namespace,
    base: str,
    tbl: str,
    target_gb: float,
    row_payload_bytes: int = 4096,
) -> tuple[str, str, int]:
    ch_db = os.path.join(base, "ch_db")
    bh_db = os.path.join(base, "bh_db")
    pq_path = os.path.join(base, f"{tbl}.parquet")
    marker = os.path.join(base, "ready.json")
    rows = max(10_000, int((target_gb * 1024 * 1024 * 1024) / row_payload_bytes))
    expected = {"tbl": tbl, "rows": rows, "payload_bytes": row_payload_bytes, "version": 1}

    create_sql = (
        f"CREATE TABLE {tbl} (id UInt64, g UInt32, p String) "
        f"ENGINE = MergeTree ORDER BY id "
        f"SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
    )
    if args.reuse_data and read_marker(marker) == expected and os.path.isdir(ch_db) and os.path.isdir(bh_db):
        return ch_db, bh_db, rows

    os.makedirs(base, exist_ok=True)
    shutil.rmtree(ch_db, ignore_errors=True)
    shutil.rmtree(bh_db, ignore_errors=True)
    if target_gb <= 2.0:
        # Realistic semi-random ZSTD(3) wide strings (matches ClickBench/production ratio ~2:1)
        create_sql = (
            f"CREATE TABLE {tbl} (id UInt64, g UInt32, p String CODEC(ZSTD(3))) "
            f"ENGINE = MergeTree ORDER BY id "
            f"SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
        )
        rows = max(10_000, int((target_gb * 1024 * 1024 * 1024) / 1024))
        expected = {"tbl": tbl, "rows": rows, "payload_bytes": 1024, "version": 2}
        select_sql = (
            f"SELECT number AS id, toUInt32(cityHash64(number, 1) % 10000) AS g, "
            f"concat('https://example.org/p/', "
            f"arrayStringConcat(arrayMap(i -> hex(cityHash64(number, i + 10)), range(56)), '/')) AS p "
            f"FROM numbers({rows})"
        )
    else:
        reps = max(1, row_payload_bytes // 64)
        select_sql = (
            f"SELECT number AS id, toUInt32(cityHash64(number, 1) % 10000) AS g, "
            f"repeat(concat(hex(cityHash64(number, 2)), hex(cityHash64(number, 3)), hex(cityHash64(number, 4)), hex(cityHash64(number, 5))), {reps}) AS p "
            f"FROM numbers({rows})"
        )
    log(f"[cache] Generating {tbl}: {rows} rows (~{target_gb:.2f} GiB uncompressed)")
    ch_generate_parquet(args.ch_bin, pq_path, select_sql, timeout=args.timeout * 6)
    ingest_table_ch(args.ch_bin, ch_db, tbl, create_sql, pq_path, timeout=args.timeout * 6)
    ingest_table_bh(args.bh_local, bh_db, tbl, create_sql, pq_path, timeout=args.timeout * 6)
    write_marker(marker, expected)
    return ch_db, bh_db, rows


def run_suite_cache(args: argparse.Namespace, data_root: str) -> dict[str, Any]:
    base = os.path.join(data_root, "cache")
    os.makedirs(base, exist_ok=True)

    # Test A: DB >> RAM (50 GiB default under MemoryMax=30G)
    thrash_dir = os.path.join(base, f"thrash_{str(args.cache_thrash_gb).replace('.', 'p')}g")
    ch_a, bh_a, rows_a = _gen_wide_cache_table(args, thrash_dir, "cache_thrash", float(args.cache_thrash_gb), 4096)
    scan_a = "SELECT count(), sum(position(p, 'zz')) FROM cache_thrash"
    rand_a = f"SELECT count(), sum(position(p, 'zz')) FROM cache_thrash WHERE id % 97 = 0 AND id < {rows_a}"

    test_a: dict[str, Any] = {"target_gb": args.cache_thrash_gb, "rows": rows_a, "memory_max": "30G"}
    for mode, srv_cls, kwargs in (
        ("bh_adaptive", BloodHouseServer, {"db_dir": bh_a, "binary": args.bh_server, "threads": 8, "http_workers": 16, "memory_max": "30G", "memory_swap_max": "0"}),
        ("bh_cache_off", BloodHouseServer, {"db_dir": bh_a, "binary": args.bh_server, "threads": 8, "http_workers": 16, "uncompressed_cache_size": 0, "memory_max": "30G", "memory_swap_max": "0"}),
        ("ch_cache_off", ClickHouseServer, {"db_dir": ch_a, "binary": args.ch_bin, "memory_max": "30G", "memory_swap_max": "0"}),
    ):
        lpath = os.path.join(thrash_dir, f"{mode}.log")
        with srv_cls(stderr_log=lpath, **kwargs) as srv:
            cli = PersistentHttpClient(host=srv.host, port=srv.port, timeout=args.timeout)
            try:
                scans = [http_exec(cli, scan_a, timeout=args.timeout)["ms"] for _ in range(3)]
                rscan = http_exec(cli, rand_a, timeout=args.timeout)["ms"]
            finally:
                cli.close()
            test_a[mode] = {
                "scan_runs_ms": scans,
                "random_granule_ms": rscan,
                "peak_rss_mib": server_peak_rss_mib(srv),
                "oom_kill": srv.max_oom_kill,
            }
        if mode.startswith("bh"):
            test_a[mode]["autotune"] = parse_autotune_log(lpath)

    # Test B: DB << RAM (1.5 GiB default under MemoryMax=8G)
    hot_dir = os.path.join(base, f"hot_{str(args.cache_hot_gb).replace('.', 'p')}g")
    ch_b, bh_b, rows_b = _gen_wide_cache_table(args, hot_dir, "cache_hot", float(args.cache_hot_gb), 2048)
    scan_b = "SELECT count(), sum(position(p, 'zz')) FROM cache_hot"

    test_b: dict[str, Any] = {"target_gb": args.cache_hot_gb, "rows": rows_b, "memory_max": "8G"}
    for mode, srv_cls, kwargs in (
        ("bh_adaptive", BloodHouseServer, {"db_dir": bh_b, "binary": args.bh_server, "threads": 8, "http_workers": 16, "memory_max": "8G", "memory_swap_max": "0"}),
        ("bh_cache_off", BloodHouseServer, {"db_dir": bh_b, "binary": args.bh_server, "threads": 8, "http_workers": 16, "uncompressed_cache_size": 0, "memory_max": "8G", "memory_swap_max": "0"}),
        ("ch_cache_off", ClickHouseServer, {"db_dir": ch_b, "binary": args.ch_bin, "memory_max": "8G", "memory_swap_max": "0"}),
    ):
        lpath = os.path.join(hot_dir, f"{mode}.log")
        with srv_cls(stderr_log=lpath, **kwargs) as srv:
            cli = PersistentHttpClient(host=srv.host, port=srv.port, timeout=args.timeout)
            try:
                runs = [http_exec(cli, scan_b, timeout=args.timeout)["ms"] for _ in range(5)]
            finally:
                cli.close()
            test_b[mode] = {
                "runs_ms": runs,
                "median_ms": round(statistics.median(runs), 3),
                "run5_ms": runs[-1],
                "peak_rss_mib": server_peak_rss_mib(srv),
                "oom_kill": srv.max_oom_kill,
            }
        if mode.startswith("bh"):
            test_b[mode]["autotune"] = parse_autotune_log(lpath)

    return {"suite": "cache", "test_a_db_gt_ram": test_a, "test_b_db_lt_ram": test_b}


# ---------------------------------------------------------------------------
# Suite 7: Adaptive LZ4 Spill Benchmark (NVMe vs 125 MB/s io.max)
# ---------------------------------------------------------------------------

def run_suite_lz4(args: argparse.Namespace, data_root: str) -> dict[str, Any]:
    base = os.path.join(data_root, "lz4")
    pq_dir = os.path.join(base, "parquet")
    ch_db = os.path.join(base, "ch_db")
    bh_db = os.path.join(base, "bh_db")
    spill_dir = os.path.join(base, "spill")
    marker = os.path.join(base, "ready.json")
    rows = min(10_000_000, max(200_000, int(args.skew_rows // 2)))
    expected = {"suite": "lz4", "rows": rows, "version": 1}

    payloads = [
        (
            "compressible_urls",
            "CREATE TABLE compressible_urls (id UInt64, k String) ENGINE = MergeTree ORDER BY id",
            f"SELECT number AS id, concat('https://analytics.example.com/v2/events/session/', toString(number % 1000), '/path/', toString(number)) AS k FROM numbers({rows})",
            "SELECT k, count() AS c FROM compressible_urls GROUP BY k ORDER BY c DESC, k ASC LIMIT 10",
        ),
        (
            "wide_json",
            "CREATE TABLE lz4_wide_json (id UInt64, k String) ENGINE = MergeTree ORDER BY id",
            f"SELECT number AS id, concat('{{\"service\":\"ingest\",\"env\":\"prod\",\"region\":\"us-east-1\",\"req\":\"', hex(cityHash64(number, 1)), '\",\"pad\":\"', repeat('abcdefgh', 16), '\"}}') AS k FROM numbers({max(100_000, rows // 4)})",
            "SELECT k, count() AS c FROM lz4_wide_json GROUP BY k ORDER BY c DESC, k ASC LIMIT 10",
        ),
        (
            "random_uuid",
            "CREATE TABLE lz4_random_uuid (id UInt64, k String) ENGINE = MergeTree ORDER BY id",
            f"SELECT number AS id, lower(concat(hex(cityHash64(number, 2)), hex(cityHash64(number, 3)))) AS k FROM numbers({rows})",
            "SELECT k, count() AS c FROM lz4_random_uuid GROUP BY k ORDER BY c DESC, k ASC LIMIT 10",
        ),
        (
            "scrambled_u64",
            "CREATE TABLE lz4_scrambled_u64 (id UInt64, k UInt64) ENGINE = MergeTree ORDER BY id",
            f"SELECT number AS id, cityHash64(number, 4) AS k FROM numbers({rows})",
            "SELECT k, count() AS c FROM lz4_scrambled_u64 GROUP BY k ORDER BY c DESC, k ASC LIMIT 10",
        ),
    ]

    if not (args.reuse_data and read_marker(marker) == expected and os.path.isdir(ch_db) and os.path.isdir(bh_db)):
        os.makedirs(pq_dir, exist_ok=True)
        shutil.rmtree(ch_db, ignore_errors=True)
        shutil.rmtree(bh_db, ignore_errors=True)
        for name, ddl, sel, _ in payloads:
            pq_path = os.path.join(pq_dir, f"{name}.parquet")
            ch_generate_parquet(args.ch_bin, pq_path, sel, timeout=args.timeout * 2)
            tbl = ddl.split()[2]
            ingest_table_ch(args.ch_bin, ch_db, tbl, ddl, pq_path)
            ingest_table_bh(args.bh_local, bh_db, tbl, ddl, pq_path)
        write_marker(marker, expected)

    # Oracle outputs from ClickHouse
    oracle: dict[str, str] = {}
    with ClickHouseServer(ch_db, binary=args.ch_bin, stderr_log=os.path.join(base, "ch.log")) as ch_srv:
        cli = PersistentHttpClient(host=ch_srv.host, port=ch_srv.port, timeout=args.timeout)
        try:
            for name, _, _, qsql in payloads:
                oracle[name] = http_exec(cli, qsql, timeout=args.timeout)["stdout"]
        finally:
            cli.close()

    results: dict[str, Any] = {"suite": "lz4", "rows": rows, "modes": {}}
    for mode, io_kwargs in (
        ("nvme_unthrottled", {}),
        ("ebs_125m_throttled", {"io_read_bw": "125M", "io_write_bw": "125M", "io_device": "/dev/vdb"}),
    ):
        os.makedirs(spill_dir, exist_ok=True)
        mode_res: dict[str, Any] = {"payloads": {}}
        with BloodHouseServer(
            bh_db, binary=args.bh_server,
            threads=8, http_workers=16,
            spill_dir=spill_dir,
            max_bytes_before_external_group_by=32 * 1024 * 1024,
            stderr_log=os.path.join(base, f"bh_{mode}.log"),
            **io_kwargs,
        ) as bh_srv:
            mode_res["io_max"] = read_io_max(bh_srv.cgroup_dir)
            cli = PersistentHttpClient(host=bh_srv.host, port=bh_srv.port, timeout=args.timeout)
            try:
                for name, _, _, qsql in payloads:
                    stop_evt = threading.Event()
                    peak_spill = 0

                    def watch_spill() -> None:
                        nonlocal peak_spill
                        while not stop_evt.is_set():
                            sz = dir_size_bytes(spill_dir)
                            if sz > peak_spill:
                                peak_spill = sz
                            time.sleep(0.05)

                    th = threading.Thread(target=watch_spill, daemon=True)
                    th.start()
                    r = http_exec(cli, qsql, timeout=args.timeout)
                    stop_evt.set()
                    th.join(timeout=2.0)
                    ok, diff = compare_results(oracle[name], r["stdout"], ordered=True) if r["status"] == "ok" else (False, r["stderr"])
                    mode_res["payloads"][name] = {
                        "status": r["status"],
                        "wall_ms": r["ms"],
                        "peak_spill_bytes": peak_spill,
                        "parity": "pass" if ok else "fail",
                        "diff": diff[:300] if not ok else "",
                    }
                    log(f"  [lz4:{mode}] {name}: wall={r['ms']:.0f}ms peak_spill={peak_spill / 1048576:.1f}MiB parity={'pass' if ok else 'fail'}")
            finally:
                cli.close()
            mode_res["peak_rss_mib"] = server_peak_rss_mib(bh_srv)
            mode_res["oom_kill"] = bh_srv.max_oom_kill
        results["modes"][mode] = mode_res
    return results


# ---------------------------------------------------------------------------
# Suite 8: Hostile Cgroup & Asymmetric Hardware Matrix (H1..H6)
# ---------------------------------------------------------------------------

def run_suite_cgroup(args: argparse.Namespace, data_root: str) -> dict[str, Any]:
    base = os.path.join(data_root, "cgroup")
    pq_dir = os.path.join(base, "parquet")
    ch_db = os.path.join(base, "ch_db")
    bh_db = os.path.join(base, "bh_db")
    marker = os.path.join(base, "ready.json")
    rows = min(5_000_000, max(200_000, int(args.skew_rows // 5)))
    dim_rows = max(50_000, rows // 20)
    expected = {"suite": "cgroup", "rows": rows, "version": 1}

    fact_ddl = "CREATE TABLE cg_fact (id UInt64, dk UInt64, s String, val Int64) ENGINE = MergeTree ORDER BY id"
    dim_ddl = "CREATE TABLE cg_dim (dk UInt64, grp UInt32) ENGINE = MergeTree ORDER BY dk"

    if not (args.reuse_data and read_marker(marker) == expected and os.path.isdir(ch_db) and os.path.isdir(bh_db)):
        os.makedirs(pq_dir, exist_ok=True)
        shutil.rmtree(ch_db, ignore_errors=True)
        shutil.rmtree(bh_db, ignore_errors=True)
        fpq = os.path.join(pq_dir, "cg_fact.parquet")
        dpq = os.path.join(pq_dir, "cg_dim.parquet")
        ch_generate_parquet(args.ch_bin, fpq, f"SELECT number AS id, cityHash64(number, 1) % {dim_rows} AS dk, concat('cg_', hex(cityHash64(number, 2))) AS s, toInt64(cityHash64(number, 3) % 10000) AS val FROM numbers({rows})", timeout=args.timeout * 2)
        ch_generate_parquet(args.ch_bin, dpq, f"SELECT number AS dk, toUInt32(number % 64) AS grp FROM numbers({dim_rows})", timeout=args.timeout * 2)
        ingest_table_ch(args.ch_bin, ch_db, "cg_fact", fact_ddl, fpq)
        ingest_table_ch(args.ch_bin, ch_db, "cg_dim", dim_ddl, dpq)
        ingest_table_bh(args.bh_local, bh_db, "cg_fact", fact_ddl, fpq)
        ingest_table_bh(args.bh_local, bh_db, "cg_dim", dim_ddl, dpq)
        write_marker(marker, expected)

    battery = [
        ("spill_gb", "SELECT s, count() AS c, sum(val) AS sv FROM cg_fact GROUP BY s ORDER BY sv DESC, s ASC LIMIT 10", True),
        ("grace_join", "SELECT d.grp, count() AS c, sum(f.val) AS sv FROM cg_fact f JOIN cg_dim d ON f.dk = d.dk GROUP BY d.grp ORDER BY sv DESC, d.grp ASC LIMIT 10", True),
        ("ext_orderby", "SELECT id, s, val FROM cg_fact ORDER BY s DESC, id ASC LIMIT 20", True),
        ("canary", "SELECT count(), sum(val) FROM cg_fact", False),
    ]

    oracle: dict[str, str] = {}
    with ClickHouseServer(ch_db, binary=args.ch_bin, stderr_log=os.path.join(base, "ch.log")) as ch_srv:
        cli = PersistentHttpClient(host=ch_srv.host, port=ch_srv.port, timeout=args.timeout)
        try:
            for name, sql, _ in battery:
                oracle[name] = http_exec(cli, sql, timeout=args.timeout)["stdout"]
        finally:
            cli.close()

    profiles: list[dict[str, Any]] = [
        {"id": "H1_16vcpu_4g", "cpu_quota": "1600%", "memory_max": "4G", "memory_swap_max": "0"},
        {"id": "H2_2vcpu_1p5g", "cpu_quota": "200%", "memory_max": "1536M", "memory_swap_max": "0"},
        {"id": "H3_io_125m", "io_read_bw": "125M", "io_write_bw": "125M", "io_device": "/dev/vdb"},
        {"id": "H4_memhigh_3g_6g", "memory_high": "3G", "memory_max": "6G", "memory_swap_max": "0"},
        {"id": "H5_cpu_150pct_4g", "cpu_quota": "150%", "memory_max": "4G", "memory_swap_max": "0"},
        {"id": "H6_nofile_256", "nofile": 256, "memory_max": "4G", "memory_swap_max": "0"},
        {"id": "H6_nofile_512", "nofile": 512, "memory_max": "4G", "memory_swap_max": "0"},
    ]

    out_profiles: list[dict[str, Any]] = []
    for p in profiles:
        pid_name = p["id"]
        kwargs = {k: v for k, v in p.items() if k != "id"}
        lpath = os.path.join(base, f"{pid_name}.log")
        log(f"[cgroup] Running profile {pid_name}: {kwargs}")
        with BloodHouseServer(
            bh_db,
            binary=args.bh_server,
            threads=0,
            http_workers=0,
            merge_threads=None,
            max_bytes_before_external_group_by=64 * 1024 * 1024,
            max_bytes_before_external_sort=64 * 1024 * 1024,
            max_bytes_in_join=64 * 1024 * 1024,
            stderr_log=lpath,
            **kwargs,
        ) as bh_srv:
            io_max = read_io_max(bh_srv.cgroup_dir) if "io_read_bw" in kwargs else ""
            cli = PersistentHttpClient(host=bh_srv.host, port=bh_srv.port, timeout=args.timeout)
            q_out: dict[str, Any] = {}
            all_ok = True
            try:
                for name, sql, ordered in battery:
                    r = http_exec(cli, sql, timeout=args.timeout)
                    ok, diff = compare_results(oracle[name], r["stdout"], ordered=ordered) if r["status"] == "ok" else (False, r["stderr"])
                    if not ok:
                        all_ok = False
                    q_out[name] = {"status": r["status"], "ms": r["ms"], "parity": "pass" if ok else "fail", "diff": diff[:250] if not ok else ""}
            finally:
                cli.close()

            burst = run_concurrent_queries(
                bh_srv.host, bh_srv.port, [b[1] for b in battery], 8, args.timeout, pid=bh_srv.pid
            )
            peak_rss = server_peak_rss_mib(bh_srv)
            oom_kill = bh_srv.max_oom_kill
        emfile = check_emfile_in_log(lpath) + burst["emfile_errors"]
        autotune = parse_autotune_log(lpath)
        log(f"  [{pid_name}] autotune={autotune} rss={peak_rss}MiB oom_kill={oom_kill} emfile={emfile} parity={'pass' if all_ok else 'fail'}")
        out_profiles.append({
            "id": pid_name,
            "limits": kwargs,
            "io_max": io_max,
            "autotune": autotune,
            "queries": q_out,
            "burst_8": burst,
            "peak_rss_mib": peak_rss,
            "oom_kill": oom_kill,
            "emfile_count": emfile,
            "parity_all_pass": all_ok,
        })

    return {"suite": "cgroup", "rows": rows, "profiles": out_profiles}


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Non-ClickBench Adversarial Workload & Controller Validation Suite")
    p.add_argument("--suite", default="all", choices=(*ALL_SUITES, "all"), help="Workload suite to run")
    p.add_argument("--sf", type=int, default=10, help="Scale factor for TPC-H and SSB (default: 10)")
    p.add_argument("--skew-rows", type=int, default=25_000_000, help="Base row count for skew matrix (default: 25M)")
    p.add_argument("--data-root", default=ADV_DATA_ROOT, help=f"Persistent data dir on /dev/vdb1 (default: {ADV_DATA_ROOT})")
    p.add_argument("--reuse-data", action="store_true", help="Reuse already generated Parquet/DB dirs")
    p.add_argument("--runs", type=int, default=3, help="Benchmark iterations per query (default: 3)")
    p.add_argument("--mt-duration", type=int, default=90, help="Multi-tenant mixed-load duration in seconds (default: 90)")
    p.add_argument("--cache-thrash-gb", type=float, default=50.0, help="Cache Test A target uncompressed GB (default: 50)")
    p.add_argument("--cache-hot-gb", type=float, default=1.5, help="Cache Test B target uncompressed GB (default: 1.5)")
    p.add_argument("--timeout", type=float, default=600.0, help="Per-query timeout in seconds (default: 600)")
    p.add_argument("--out", default=os.path.join(SCRIPT_DIR, "out", "workloads.json"), help="Output JSON report path")
    p.add_argument("--bh-server", default=BH_SERVER, help="Path to bloodhouse-server binary")
    p.add_argument("--bh-local", default=BH_LOCAL, help="Path to bloodhouse-local binary")
    p.add_argument("--ch-bin", default=CH_BIN, help="Path to clickhouse binary")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    data_root = validate_data_root(args.data_root)
    suites = list(ALL_SUITES) if args.suite == "all" else [args.suite]

    runners = {
        "tpch": run_suite_tpch,
        "ssb": run_suite_ssb,
        "skew": run_suite_skew,
        "lsm": run_suite_lsm,
        "multitenant": run_suite_multitenant,
        "cache": run_suite_cache,
        "lz4": run_suite_lz4,
        "cgroup": run_suite_cgroup,
    }

    report: dict[str, Any] = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "data_root": data_root,
        "sf": args.sf,
        "skew_rows": args.skew_rows,
        "runs": args.runs,
        "suites": {},
    }

    for s in suites:
        log(f"=== Running suite: {s} ===")
        t0 = time.perf_counter()
        try:
            res = runners[s](args, data_root)
            res["suite_wall_s"] = round(time.perf_counter() - t0, 2)
            report["suites"][s] = res
        except Exception as exc:
            log(f"ERROR in suite {s}: {exc}")
            report["suites"][s] = {"suite": s, "status": "error", "error": str(exc)}

    out_dir = os.path.dirname(os.path.abspath(args.out))
    os.makedirs(out_dir, exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    log(f"Wrote report to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
