#!/usr/bin/env python3
"""Concurrent chaos / torture harness for ``bloodhouse-server``.

Launches ``bloodhouse-server`` inside ``systemd-run --user --scope`` with
``MemoryMax`` / ``MemorySwapMax=0``, ``ulimit -n <nofile>``, and
``BLOOD_THREADS=<threads> --threads <threads> --http-workers 48 --merge-threads 4``.

Runs 7 concurrent worker roles for ``--duration`` seconds:
  1. Canary Correctness Verifiers (4 clients): bit-exact checks on 8 queries
  2. Heavy Spilling Readers (6 clients): spilling GROUP BY/JOIN/SORT/DISTINCT/LIMIT BY/WINDOW
  3. Continuous Batch Inserters (4 clients): 500-5000 row batches + durability checks
  4. OPTIMIZE TABLE & system.* Storm (2 clients): merges + system introspection
  5. KILL QUERY Sniper (2 clients): kills active heavy queries from system.processes
  6. Mid-Stream TCP RST Disconnectors (4 clients): raw socket streaming SELECT + SO_LINGER RST
  7. Control-Plane Latency Probe (2 clients): /ping + SELECT 1 p50/p95/p99 tracking

Enforces hard post-run invariants (zero wrong canary/durability results, zero OOM kills,
zero ENOENT/EMFILE/Too many open files/panic, zero leaked spill/tmp files, baseline FD count,
MemoryTracking - AdaptiveSlabPoolBytes == 0, ActiveHeavyQueries == 0, CHECK TABLE == 1,
clean SIGTERM exit code 0).

Uses only the Python 3 standard library.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import shutil
import socket
import struct
import sys
import threading
import time
import urllib.parse
from collections import Counter
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import common  # noqa: E402


FATAL_LOG_RE = re.compile(
    r"(ENOENT|EMFILE|Too many open files|\bpanic\b|panicked at)",
    re.IGNORECASE,
)

CANARY_QUERIES: list[tuple[str, str, dict[str, str]]] = [
    (
        "canary_agg_totals",
        "SELECT count(), sum(v_i64), min(v_i64), max(v_i64) FROM canary_fixed",
        {},
    ),
    (
        "canary_groupby_sparse",
        "SELECT sp_str, count() AS c, sum(sp_i64) AS s FROM canary_fixed "
        "GROUP BY sp_str ORDER BY c DESC, sp_str ASC LIMIT 30",
        {"max_bytes_before_external_group_by": "524288"},
    ),
    (
        "canary_topk_limit",
        "SELECT id, k_grp, sp_i64, d64 FROM canary_fixed "
        "ORDER BY sp_i64 DESC, id ASC LIMIT 50",
        {},
    ),
    (
        "canary_uniq_exact",
        "SELECT k_grp % 16 AS gk, uniqExact(k_str) AS u FROM canary_fixed "
        "GROUP BY gk ORDER BY gk ASC",
        {},
    ),
    (
        "canary_window",
        "SELECT id, k_grp, sum(sp_i64) OVER (PARTITION BY k_grp ORDER BY id ASC "
        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS ws "
        "FROM canary_fixed WHERE id < 2000 ORDER BY id ASC LIMIT 100",
        {},
    ),
    (
        "canary_prewhere",
        "SELECT count(), sum(v_i64) FROM canary_fixed "
        "PREWHERE sp_i64 != 0 WHERE k_grp < 256",
        {},
    ),
    (
        "canary_decimal_exact",
        "SELECT k_grp % 8 AS gk, sum(d64), min(d64), max(d64) FROM canary_fixed "
        "GROUP BY gk ORDER BY gk ASC",
        {},
    ),
    (
        "canary_nullable_count",
        "SELECT count(), count(n_i32), sum(n_i32) FROM canary_fixed WHERE id % 3 = 0",
        {},
    ),
]


def _percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    idx = min(len(s) - 1, max(0, int(round((pct / 100.0) * (len(s) - 1)))))
    return round(s[idx], 3)


def _scale_role_counts(total_clients: int) -> dict[str, int]:
    """Return client counts per role; exact [4,6,4,2,2,4,2] when total_clients == 24."""
    base = [
        ("canary", 4),
        ("heavy", 6),
        ("inserter", 4),
        ("optimize_sys", 2),
        ("sniper", 2),
        ("rst", 4),
        ("probe", 2),
    ]
    if total_clients == 24:
        return dict(base)
    out = {name: 1 for name, _ in base}
    remaining = max(0, total_clients - len(base))
    if remaining > 0:
        weights = [w for _, w in base]
        wsum = sum(weights)
        allocated = 0
        for name, w in base:
            add = int(remaining * w / wsum)
            out[name] += add
            allocated += add
        idx = 0
        while allocated < remaining:
            out[base[idx % len(base)][0]] += 1
            allocated += 1
            idx += 1
    return out


def _seed_tables(client: common.PersistentHttpClient) -> dict[str, str]:
    """Create & populate canary_fixed (500K rows, 5 parts) and chaos_live (100K rows)."""
    ddls = [
        """
        CREATE TABLE canary_fixed (
            id UInt64,
            k_grp UInt64,
            k_str String,
            sp_i64 Int64,
            sp_str String,
            n_i32 Nullable(Int32),
            v_i64 Int64,
            d64 Decimal64(4),
            dt3 DateTime64(3)
        ) ENGINE = MergeTree()
        ORDER BY id
        SETTINGS index_granularity = 256, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0
        """,
        """
        CREATE TABLE chaos_live (
            batch_id UInt64,
            id UInt64,
            k_grp UInt64,
            k_str String,
            sp_i64 Int64,
            n_i32 Nullable(Int32),
            v_i64 Int64,
            d64 Decimal64(4)
        ) ENGINE = MergeTree()
        ORDER BY (batch_id, id)
        SETTINGS index_granularity = 256
        """,
    ]
    for ddl in ddls:
        st, _, body, _ = client.query(ddl, timeout=60.0)
        if st != 200:
            raise RuntimeError(f"Seed DDL failed ({st}): {body.decode('utf-8', 'replace')[:600]}")

    # 5 parts x 100K rows = 500K rows for canary_fixed
    for part_idx in range(5):
        off = part_idx * 100000
        sql = f"""
        INSERT INTO canary_fixed
        SELECT
            number + {off} AS id,
            cityHash64(number + {off}) % 512 AS k_grp,
            concat('ck_', toString((number + {off}) % 25000)) AS k_str,
            multiIf((number + {off}) % 20 = 0, toInt64(cityHash64(number + {off}) % 4001) - 2000, 0) AS sp_i64,
            multiIf((number + {off}) % 50 = 0, concat('sp_', toString(cityHash64(number + {off}) % 128)), '') AS sp_str,
            if((number + {off}) % 5 = 0, NULL, toInt32(toInt64(cityHash64(number + {off}) % 601) - 300)) AS n_i32,
            toInt64(cityHash64(number + {off}) % 1000) - 500 AS v_i64,
            toDecimal64(toInt64(cityHash64(number + {off}) % 20001) - 10000, 4) AS d64,
            toDateTime64(1700000000 + ((number + {off}) % 86400), 3, 'UTC') AS dt3
        FROM numbers(100000)
        """
        st, _, body, _ = client.query(sql, timeout=180.0)
        if st != 200:
            raise RuntimeError(f"canary_fixed part {part_idx} insert failed ({st}): {body[:400]!r}")

    # Initial 100K rows in chaos_live (batch_id = 0)
    sql_live = """
    INSERT INTO chaos_live
    SELECT
        toUInt64(0) AS batch_id,
        number AS id,
        cityHash64(number) % 1024 AS k_grp,
        concat('lk_', toString(number % 30000)) AS k_str,
        multiIf(number % 20 = 0, toInt64(cityHash64(number) % 4001) - 2000, 0) AS sp_i64,
        if(number % 6 = 0, NULL, toInt32(toInt64(cityHash64(number) % 501) - 250)) AS n_i32,
        toInt64(cityHash64(number) % 1000) - 500 AS v_i64,
        toDecimal64(toInt64(cityHash64(number) % 20001) - 10000, 4) AS d64
    FROM numbers(100000)
    """
    st, _, body, _ = client.query(sql_live, timeout=180.0)
    if st != 200:
        raise RuntimeError(f"chaos_live seed insert failed ({st}): {body[:400]!r}")

    # Compute ground-truth bit-exact results for all 8 canary queries.
    truth: dict[str, str] = {}
    for name, qsql, params in CANARY_QUERIES:
        st, _, body, _ = client.query(qsql, params=params, timeout=120.0)
        if st != 200:
            raise RuntimeError(f"Canary baseline {name} failed ({st}): {body[:400]!r}")
        truth[name] = body.decode("utf-8", "replace")
    print("==> Seeded canary_fixed (500K, 5 parts) & chaos_live (100K) and captured 8 canary baselines", flush=True)
    return truth


def _count_files_recursive(path: str) -> list[str]:
    if not os.path.exists(path):
        return []
    found: list[str] = []
    for root, _dirs, files in os.walk(path):
        for fn in files:
            found.append(os.path.join(root, fn))
    return found


def _scan_text_for_fatal(text: str, source: str, fatal_hits: list[dict[str, str]], lock: threading.Lock) -> None:
    m = FATAL_LOG_RE.search(text)
    if m:
        with lock:
            if len(fatal_hits) < 100:
                start = max(0, m.start() - 80)
                end = min(len(text), m.end() + 120)
                fatal_hits.append({
                    "source": source,
                    "match": m.group(0),
                    "snippet": text[start:end].replace("\n", " "),
                })


def _raw_stream_rst(host: str, port: int, sql: str, chunks_to_read: int, timeout: float = 15.0) -> bool:
    """Open raw TCP socket, stream HTTP/1.1 SELECT, read 1..N chunks, then RST via SO_LINGER(1, 0)."""
    payload = sql.encode("utf-8")
    qs = urllib.parse.urlencode({"default_format": "TabSeparated"})
    req = (
        f"POST /?{qs} HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        f"Content-Type: text/plain; charset=utf-8\r\n"
        f"Content-Length: {len(payload)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii") + payload

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect((host, port))
        sock.sendall(req)
        got_bytes = 0
        for _ in range(chunks_to_read):
            chunk = sock.recv(4096)
            if not chunk:
                break
            got_bytes += len(chunk)
        # Immediate TCP RST on close.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        return got_bytes > 0
    except OSError:
        return False
    finally:
        try:
            sock.close()
        except OSError:
            pass


def parse_metrics_tsv(text: str) -> dict[str, int]:
    metrics: dict[str, int] = {}
    for row in common.parse_tsv(text):
        if len(row) >= 2:
            name = row[0].strip()
            val_s = row[1].strip()
            try:
                metrics[name] = int(val_s)
            except ValueError:
                try:
                    metrics[name] = int(float(val_s))
                except ValueError:
                    pass
    return metrics


def wait_for_idle(
    client: common.PersistentHttpClient,
    timeout_s: float = 90.0,
) -> dict[str, Any]:
    """Wait until system.processes <= 1 and system.merges == 0."""
    deadline = time.monotonic() + timeout_s
    last_procs: int | None = None
    last_merges: int | None = None
    while time.monotonic() < deadline:
        try:
            ps, _, pb, _ = client.query("SELECT count() FROM system.processes", timeout=10.0)
            ms, _, mb, _ = client.query("SELECT count() FROM system.merges", timeout=10.0)
            if ps == 200:
                last_procs = int(pb.decode("utf-8", "replace").strip())
            if ms == 200:
                last_merges = int(mb.decode("utf-8", "replace").strip())
            if last_procs is not None and last_procs <= 1 and last_merges == 0:
                return {"idle": True, "processes": last_procs, "merges": last_merges}
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.25)
    return {"idle": False, "processes": last_procs, "merges": last_merges}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="BloodHouse concurrent chaos & torture harness.")
    p.add_argument("--duration", type=int, default=1800, help="Test duration in seconds")
    p.add_argument("--clients", type=int, default=24, help="Total concurrent worker clients")
    p.add_argument("--threads", type=int, default=64, help="BLOOD_THREADS and --threads value")
    p.add_argument("--nofile", type=int, default=512, help="ulimit -n file descriptor cap")
    p.add_argument("--memory-max", default="4G", help="cgroup v2 MemoryMax limit")
    p.add_argument("--out", default="oracle/adversarial/out/chaos", help="Output directory")
    p.add_argument("--seed", type=int, default=42, help="PRNG seed")
    p.add_argument("--data-root", default=common.ADV_DATA_ROOT, help="Base dir for DBs/spill (never /tmp)")
    p.add_argument("--keep-data", action="store_true", help="Keep scratch DB/spill directories on exit")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    out_dir = os.path.abspath(args.out)
    os.makedirs(out_dir, exist_ok=True)

    run_dir = common.ensure_adv_dir(f"chaos_{int(time.time())}_{os.getpid()}", base=args.data_root)
    db_dir = os.path.join(run_dir, "bh_db")
    spill_dir = os.path.join(run_dir, "spill")
    stderr_log = os.path.join(out_dir, "bloodhouse.stderr.log")
    tmp_dir = os.path.join(db_dir, "tmp")

    role_counts = _scale_role_counts(args.clients)
    print(f"==> Starting chaos_torture: duration={args.duration}s clients={role_counts}", flush=True)

    lock = threading.Lock()
    stats: Counter[str] = Counter()
    canary_failures: list[dict[str, Any]] = []
    durability_failures: list[dict[str, Any]] = []
    fatal_hits: list[dict[str, str]] = []
    ping_lat_ms: list[float] = []
    sel1_lat_ms: list[float] = []
    inserted_batches: dict[int, int] = {}
    next_batch_id = 1
    peak_fd = 0
    baseline_fd: int | None = None
    post_run_checks: dict[str, Any] = {}
    final_cgroup: dict[str, Any] = {}
    exit_code_server: int | None = None

    stop_event = threading.Event()
    deadline = time.monotonic() + max(1, args.duration)
    t_start = time.perf_counter()

    try:
        with common.BloodHouseServer(
            db_dir,
            threads=args.threads,
            http_workers=48,
            merge_threads=4,
            spill_dir=spill_dir,
            blood_threads=args.threads,
            nofile=args.nofile,
            memory_max=args.memory_max,
            memory_swap_max="0",
            stderr_log=stderr_log,
            startup_timeout=60.0,
        ) as srv:
            print(
                f"==> BloodHouseServer ready: http://127.0.0.1:{srv.port} "
                f"(pid={srv.pid}, cgroup={srv.cgroup_dir})",
                flush=True,
            )
            with srv.client(timeout=180.0) as init_cl:
                canary_truth = _seed_tables(init_cl)
            base_snap = srv.snapshot_stats()
            baseline_fd = base_snap["proc"].get("fd_count")
            print(f"==> Baseline FD={baseline_fd}, VmRSS={base_snap['proc'].get('vm_rss_mib')} MiB", flush=True)

            # Monitor thread sampling cgroup + proc stats every 1s.
            def monitor_worker() -> None:
                nonlocal peak_fd
                while not stop_event.is_set() and time.monotonic() < deadline:
                    snap = srv.snapshot_stats()
                    fd_now = snap["proc"].get("fd_count")
                    if isinstance(fd_now, int):
                        with lock:
                            peak_fd = max(peak_fd, fd_now)
                    time.sleep(1.0)

            # Role 1: Canary Correctness Verifiers
            def canary_worker(wid: int) -> None:
                rng = random.Random(args.seed + 100 + wid)
                cl = srv.client(timeout=90.0)
                try:
                    while not stop_event.is_set() and time.monotonic() < deadline:
                        name, sql, params = rng.choice(CANARY_QUERIES)
                        try:
                            st, _, body, _ = cl.query(sql, params=params, timeout=90.0)
                            text = body.decode("utf-8", "replace")
                            if st == 200:
                                ok = text == canary_truth[name]
                                with lock:
                                    stats["canary_ok" if ok else "canary_mismatch"] += 1
                                    if not ok and len(canary_failures) < 50:
                                        canary_failures.append({
                                            "query": name,
                                            "expected_len": len(canary_truth[name]),
                                            "actual_len": len(text),
                                            "expected_head": canary_truth[name][:300],
                                            "actual_head": text[:300],
                                        })
                            else:
                                _scan_text_for_fatal(text, f"canary:{name}", fatal_hits, lock)
                                with lock:
                                    stats[f"canary_http_{st}"] += 1
                        except Exception as exc:  # noqa: BLE001
                            _scan_text_for_fatal(str(exc), f"canary_exc:{name}", fatal_hits, lock)
                            with lock:
                                stats["canary_exc"] += 1
                            time.sleep(0.05)
                finally:
                    cl.close()

            # Role 2: Heavy Spilling Readers
            def heavy_worker(wid: int) -> None:
                rng = random.Random(args.seed + 200 + wid)
                cl = srv.client(timeout=90.0)
                seq = 0
                queries = [
                    (
                        "SELECT k_str, count() AS c, sum(v_i64) AS s FROM chaos_live "
                        "GROUP BY k_str ORDER BY c DESC LIMIT 200",
                        {"max_bytes_before_external_group_by": "262144"},
                    ),
                    (
                        "SELECT count(), sum(l.v_i64), sum(r.v_i64) "
                        "FROM (SELECT * FROM chaos_live WHERE batch_id = 0 AND id < 10000) AS l "
                        "INNER JOIN (SELECT * FROM chaos_live WHERE batch_id = 0 AND id < 10000) AS r "
                        "ON l.k_grp = r.k_grp",
                        {"max_bytes_in_join": "262144"},
                    ),
                    (
                        "SELECT id, k_str, v_i64, d64 FROM chaos_live "
                        "ORDER BY k_str DESC, id ASC LIMIT 5000",
                        {"max_bytes_before_external_sort": "262144"},
                    ),
                    (
                        "SELECT DISTINCT k_str, k_grp FROM chaos_live LIMIT 20000",
                        {"max_bytes_before_external_distinct": "262144"},
                    ),
                    (
                        "SELECT k_grp, id, sp_i64 FROM chaos_live "
                        "ORDER BY k_grp ASC, sp_i64 DESC LIMIT 3 BY k_grp LIMIT 3000",
                        {"max_bytes_before_external_limit_by": "262144"},
                    ),
                    (
                        "SELECT id, k_grp, row_number() OVER (PARTITION BY k_grp ORDER BY v_i64 DESC, id ASC), "
                        "sum(sp_i64) OVER (PARTITION BY k_grp ORDER BY id ASC ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING) "
                        "FROM chaos_live WHERE batch_id = 0 AND id < 30000 ORDER BY id ASC LIMIT 5000",
                        {},
                    ),
                ]
                try:
                    while not stop_event.is_set() and time.monotonic() < deadline:
                        seq += 1
                        qid = f"chaos_heavy_{wid}_{seq}"
                        sql, extra = rng.choice(queries)
                        params = {"query_id": qid, **extra}
                        try:
                            st, _, body, _ = cl.query(sql, params=params, timeout=60.0)
                            if st == 200:
                                with lock:
                                    stats["heavy_ok"] += 1
                            else:
                                text = body.decode("utf-8", "replace")
                                _scan_text_for_fatal(text, f"heavy:{qid}", fatal_hits, lock)
                                with lock:
                                    stats[f"heavy_http_{st}"] += 1
                        except Exception as exc:  # noqa: BLE001
                            _scan_text_for_fatal(str(exc), f"heavy_exc:{qid}", fatal_hits, lock)
                            with lock:
                                stats["heavy_exc"] += 1
                            time.sleep(0.05)
                finally:
                    cl.close()

            # Role 3: Continuous Batch Inserters + durability verification
            def inserter_worker(wid: int) -> None:
                nonlocal next_batch_id
                rng = random.Random(args.seed + 300 + wid)
                cl = srv.client(timeout=120.0)
                local_ops = 0
                try:
                    while not stop_event.is_set() and time.monotonic() < deadline:
                        local_ops += 1
                        batch_size = rng.randint(500, 5000)
                        with lock:
                            bid = next_batch_id
                            next_batch_id += 1
                        sql = f"""
                        INSERT INTO chaos_live
                        SELECT
                            toUInt64({bid}) AS batch_id,
                            number AS id,
                            cityHash64(number + {bid} * 10000) % 1024 AS k_grp,
                            concat('lk_', toString((number + {bid} * 17) % 30000)) AS k_str,
                            multiIf(number % 20 = 0, toInt64(cityHash64(number + {bid}) % 4001) - 2000, 0) AS sp_i64,
                            if(number % 6 = 0, NULL, toInt32(toInt64(cityHash64(number + {bid}) % 501) - 250)) AS n_i32,
                            toInt64(cityHash64(number + {bid}) % 1000) - 500 AS v_i64,
                            toDecimal64(toInt64(cityHash64(number + {bid}) % 20001) - 10000, 4) AS d64
                        FROM numbers({batch_size})
                        """
                        try:
                            st, _, body, _ = cl.query(sql, timeout=60.0)
                            if st == 200:
                                with lock:
                                    inserted_batches[bid] = batch_size
                                    stats["insert_ok"] += 1
                                    stats["inserted_rows"] += batch_size
                            else:
                                text = body.decode("utf-8", "replace")
                                _scan_text_for_fatal(text, f"insert:{bid}", fatal_hits, lock)
                                with lock:
                                    stats[f"insert_http_{st}"] += 1
                        except Exception as exc:  # noqa: BLE001
                            _scan_text_for_fatal(str(exc), f"insert_exc:{bid}", fatal_hits, lock)
                            with lock:
                                stats["insert_exc"] += 1

                        # Periodically verify durability of a committed batch.
                        if local_ops % 4 == 0:
                            with lock:
                                keys = list(inserted_batches.keys())
                                check_bid = rng.choice(keys) if keys else None
                                exp_rows = inserted_batches.get(check_bid, 0) if check_bid is not None else 0
                            if check_bid is not None:
                                try:
                                    st, _, body, _ = cl.query(
                                        f"SELECT count() FROM chaos_live WHERE batch_id = {check_bid}",
                                        timeout=30.0,
                                    )
                                    text = body.decode("utf-8", "replace").strip()
                                    if st == 200:
                                        ok = text == str(exp_rows)
                                        with lock:
                                            stats["durability_ok" if ok else "durability_mismatch"] += 1
                                            if not ok and len(durability_failures) < 50:
                                                durability_failures.append({
                                                    "batch_id": check_bid,
                                                    "expected": exp_rows,
                                                    "actual": text,
                                                })
                                    else:
                                        _scan_text_for_fatal(text, "durability", fatal_hits, lock)
                                        with lock:
                                            stats[f"durability_http_{st}"] += 1
                                except Exception as exc:  # noqa: BLE001
                                    _scan_text_for_fatal(str(exc), "durability_exc", fatal_hits, lock)
                                    with lock:
                                        stats["durability_exc"] += 1
                        time.sleep(0.05)
                finally:
                    cl.close()

            # Role 4: OPTIMIZE TABLE & system.* Storm
            def optimize_sys_worker(wid: int) -> None:
                rng = random.Random(args.seed + 400 + wid)
                cl = srv.client(timeout=120.0)
                ops = 0
                sys_queries = [
                    "SELECT count() FROM system.parts",
                    "SELECT count() FROM system.merges",
                    "SELECT query_id, elapsed FROM system.processes",
                    "SELECT metric, value FROM system.metrics",
                ]
                try:
                    while not stop_event.is_set() and time.monotonic() < deadline:
                        ops += 1
                        if ops % 10 == 0:
                            sql = "OPTIMIZE TABLE chaos_live FINAL" if ops % 30 == 0 else "OPTIMIZE TABLE chaos_live"
                            try:
                                st, _, body, _ = cl.query(sql, timeout=120.0)
                                if st == 200:
                                    with lock:
                                        stats["optimize_ok"] += 1
                                else:
                                    text = body.decode("utf-8", "replace")
                                    _scan_text_for_fatal(text, "optimize", fatal_hits, lock)
                                    with lock:
                                        stats[f"optimize_http_{st}"] += 1
                            except Exception as exc:  # noqa: BLE001
                                _scan_text_for_fatal(str(exc), "optimize_exc", fatal_hits, lock)
                                with lock:
                                    stats["optimize_exc"] += 1
                        else:
                            q = rng.choice(sys_queries)
                            try:
                                st, _, body, _ = cl.query(q, timeout=15.0)
                                if st == 200:
                                    with lock:
                                        stats["sys_ok"] += 1
                                else:
                                    text = body.decode("utf-8", "replace")
                                    _scan_text_for_fatal(text, "sys", fatal_hits, lock)
                                    with lock:
                                        stats[f"sys_http_{st}"] += 1
                            except Exception as exc:  # noqa: BLE001
                                _scan_text_for_fatal(str(exc), "sys_exc", fatal_hits, lock)
                                with lock:
                                    stats["sys_exc"] += 1
                        time.sleep(0.1)
                finally:
                    cl.close()

            # Role 5: KILL QUERY Sniper
            def sniper_worker(wid: int) -> None:
                rng = random.Random(args.seed + 500 + wid)
                cl = srv.client(timeout=30.0)
                try:
                    while not stop_event.is_set() and time.monotonic() < deadline:
                        try:
                            st, _, body, _ = cl.query(
                                "SELECT query_id FROM system.processes",
                                timeout=10.0,
                            )
                            if st == 200:
                                rows = common.parse_tsv(body.decode("utf-8", "replace"))
                                targets = [r[0] for r in rows if r and r[0].startswith("chaos_heavy_")]
                                if targets:
                                    victim = rng.choice(targets)
                                    mode = rng.choice(["ASYNC", "SYNC", ""])
                                    kill_sql = f"KILL QUERY WHERE query_id = '{victim}'"
                                    if mode:
                                        kill_sql += f" {mode}"
                                    kst, _, kbody, _ = cl.query(kill_sql, timeout=15.0)
                                    if kst == 200:
                                        with lock:
                                            stats["kill_ok"] += 1
                                    else:
                                        ktext = kbody.decode("utf-8", "replace")
                                        _scan_text_for_fatal(ktext, "kill", fatal_hits, lock)
                                        with lock:
                                            stats[f"kill_http_{kst}"] += 1
                            else:
                                _scan_text_for_fatal(body.decode("utf-8", "replace"), "sniper_proc", fatal_hits, lock)
                        except Exception as exc:  # noqa: BLE001
                            _scan_text_for_fatal(str(exc), "sniper_exc", fatal_hits, lock)
                            with lock:
                                stats["kill_exc"] += 1
                        time.sleep(0.15)
                finally:
                    cl.close()

            # Role 6: Mid-Stream TCP RST Disconnectors
            def rst_worker(wid: int) -> None:
                rng = random.Random(args.seed + 600 + wid)
                stream_queries = [
                    "SELECT id, k_grp, k_str, sp_i64, sp_str, d64 FROM canary_fixed LIMIT 50000",
                    "SELECT batch_id, id, k_grp, k_str, v_i64, d64 FROM chaos_live LIMIT 50000",
                ]
                while not stop_event.is_set() and time.monotonic() < deadline:
                    q = rng.choice(stream_queries)
                    chunks = rng.randint(1, 3)
                    ok = _raw_stream_rst(srv.host, srv.port, q, chunks)
                    with lock:
                        stats["rst_sent_ok" if ok else "rst_sent_short"] += 1
                    time.sleep(0.05)

            # Role 7: Control-Plane Latency Probe
            def probe_worker(wid: int) -> None:
                cl = srv.client(timeout=10.0)
                try:
                    while not stop_event.is_set() and time.monotonic() < deadline:
                        try:
                            pst, _, _, pel = cl.ping_timed(timeout=5.0)
                            if pst == 200:
                                with lock:
                                    stats["probe_ping_ok"] += 1
                                    ping_lat_ms.append(pel * 1000.0)
                            else:
                                with lock:
                                    stats[f"probe_ping_http_{pst}"] += 1
                        except Exception:  # noqa: BLE001
                            with lock:
                                stats["probe_ping_exc"] += 1
                        try:
                            sst, _, sbody, sel = cl.query("SELECT 1", timeout=5.0)
                            if sst == 200 and sbody.decode("utf-8", "replace").strip() == "1":
                                with lock:
                                    stats["probe_sel1_ok"] += 1
                                    sel1_lat_ms.append(sel * 1000.0)
                            else:
                                _scan_text_for_fatal(sbody.decode("utf-8", "replace"), "probe_sel1", fatal_hits, lock)
                                with lock:
                                    stats[f"probe_sel1_http_{sst}"] += 1
                        except Exception:  # noqa: BLE001
                            with lock:
                                stats["probe_sel1_exc"] += 1
                        time.sleep(0.1)
                finally:
                    cl.close()

            threads: list[threading.Thread] = [
                threading.Thread(target=monitor_worker, name="monitor", daemon=True)
            ]
            for i in range(role_counts["canary"]):
                threads.append(threading.Thread(target=canary_worker, args=(i,), name=f"canary-{i}"))
            for i in range(role_counts["heavy"]):
                threads.append(threading.Thread(target=heavy_worker, args=(i,), name=f"heavy-{i}"))
            for i in range(role_counts["inserter"]):
                threads.append(threading.Thread(target=inserter_worker, args=(i,), name=f"inserter-{i}"))
            for i in range(role_counts["optimize_sys"]):
                threads.append(threading.Thread(target=optimize_sys_worker, args=(i,), name=f"opt-{i}"))
            for i in range(role_counts["sniper"]):
                threads.append(threading.Thread(target=sniper_worker, args=(i,), name=f"sniper-{i}"))
            for i in range(role_counts["rst"]):
                threads.append(threading.Thread(target=rst_worker, args=(i,), name=f"rst-{i}"))
            for i in range(role_counts["probe"]):
                threads.append(threading.Thread(target=probe_worker, args=(i,), name=f"probe-{i}"))

            for t in threads:
                t.start()

            # Wait until duration completes (with periodic progress).
            next_log = time.monotonic() + min(30.0, max(5.0, args.duration / 4.0))
            while time.monotonic() < deadline:
                if not srv.is_alive():
                    print("ERROR: bloodhouse-server crashed during chaos run!", file=sys.stderr, flush=True)
                    stop_event.set()
                    break
                if time.monotonic() >= next_log:
                    with lock:
                        print(
                            f"  [{time.perf_counter() - t_start:.0f}s/{args.duration}s] "
                            f"canary_ok={stats['canary_ok']} heavy_ok={stats['heavy_ok']} "
                            f"insert_ok={stats['insert_ok']} kill_ok={stats['kill_ok']} "
                            f"rst={stats['rst_sent_ok']} fatal={len(fatal_hits)}",
                            flush=True,
                        )
                    next_log = time.monotonic() + 30.0
                time.sleep(0.25)

            stop_event.set()
            for t in threads:
                t.join(timeout=15.0)

            server_alive_post_run = srv.is_alive()

            # Post-run drain & hard invariant checks while server is still up.
            with srv.client(timeout=120.0) as check_cl:
                idle_info = wait_for_idle(check_cl, timeout_s=90.0)
                time.sleep(0.5)

                # Leaked files in spill_dir and <db_dir>/tmp
                spill_leaks = _count_files_recursive(spill_dir)
                tmp_leaks = _count_files_recursive(tmp_dir)

                # FD count check
                end_snap = srv.snapshot_stats()
                end_fd = end_snap["proc"].get("fd_count")

                # system.metrics invariants
                mst, _, mbody, _ = check_cl.query("SELECT metric, value FROM system.metrics", timeout=15.0)
                metrics_map = parse_metrics_tsv(mbody.decode("utf-8", "replace")) if mst == 200 else {}
                mem_tracking = metrics_map.get("MemoryTracking")
                slab_pool = metrics_map.get("AdaptiveSlabPoolBytes")
                active_heavy = metrics_map.get("ActiveHeavyQueries")
                mem_delta = (
                    (mem_tracking - slab_pool)
                    if (mem_tracking is not None and slab_pool is not None)
                    else None
                )

                # CHECK TABLE invariants
                c1_st, _, c1_b, _ = check_cl.query("CHECK TABLE canary_fixed", timeout=120.0)
                c2_st, _, c2_b, _ = check_cl.query("CHECK TABLE chaos_live", timeout=600.0)
                check_canary = c1_b.decode("utf-8", "replace").strip() if c1_st == 200 else f"HTTP_{c1_st}"
                check_live = c2_b.decode("utf-8", "replace").strip() if c2_st == 200 else f"HTTP_{c2_st}"

                # Final durability spot check on all committed batches (sample up to 200 if huge).
                final_durability_bad = 0
                batch_items = list(inserted_batches.items())
                if len(batch_items) > 200:
                    batch_items = random.Random(args.seed).sample(batch_items, 200)
                for bid, exp_rows in batch_items:
                    bst, _, bbody, _ = check_cl.query(
                        f"SELECT count() FROM chaos_live WHERE batch_id = {bid}", timeout=30.0
                    )
                    got = bbody.decode("utf-8", "replace").strip()
                    if bst != 200 or got != str(exp_rows):
                        final_durability_bad += 1
                        if len(durability_failures) < 50:
                            durability_failures.append({"phase": "post_run", "batch_id": bid, "expected": exp_rows, "actual": got})

            # Graceful SIGTERM stop & capture cgroup memory events.
            exit_code_server = srv.stop(timeout=20.0)
            final_cgroup = dict(srv.final_cgroup_stats)

        # Scan full server stderr log for fatal signatures.
        if os.path.isfile(stderr_log):
            try:
                with open(stderr_log, "r", encoding="utf-8", errors="replace") as fh:
                    _scan_text_for_fatal(fh.read(), "server_stderr", fatal_hits, lock)
            except OSError:
                pass

        oom_kill = final_cgroup.get("oom_kill")
        invariants = {
            "zero_canary_wrong": stats["canary_mismatch"] == 0,
            "zero_durability_wrong": stats["durability_mismatch"] == 0 and final_durability_bad == 0,
            "server_survived": server_alive_post_run,
            "zero_oom_kill": (oom_kill == 0) if oom_kill is not None else None,
            "zero_fatal_signatures": len(fatal_hits) == 0,
            "idle_drained": bool(idle_info.get("idle")),
            "zero_spill_leaks": len(spill_leaks) == 0,
            "zero_tmp_leaks": len(tmp_leaks) == 0,
            "fd_below_128": (end_fd is not None and end_fd < 128),
            "memory_tracking_balanced": (mem_delta == 0) if mem_delta is not None else False,
            "active_heavy_zero": (active_heavy == 0) if active_heavy is not None else False,
            "check_table_canary": check_canary == "1",
            "check_table_live": check_live == "1",
            "clean_sigterm_exit_0": exit_code_server == 0,
        }
        post_run_checks = {
            "idle": idle_info,
            "spill_leak_count": len(spill_leaks),
            "spill_leaks_sample": spill_leaks[:10],
            "tmp_leak_count": len(tmp_leaks),
            "tmp_leaks_sample": tmp_leaks[:10],
            "baseline_fd": baseline_fd,
            "peak_fd": peak_fd,
            "end_fd": end_fd,
            "memory_tracking": mem_tracking,
            "adaptive_slab_pool_bytes": slab_pool,
            "memory_tracking_minus_slab": mem_delta,
            "active_heavy_queries": active_heavy,
            "check_table_canary_fixed": check_canary,
            "check_table_chaos_live": check_live,
            "server_exit_code": exit_code_server,
            "cgroup": final_cgroup,
            "invariants": invariants,
        }
    finally:
        if not args.keep_data:
            shutil.rmtree(run_dir, ignore_errors=True)

    summary = {
        "duration_s": args.duration,
        "elapsed_s": round(time.perf_counter() - t_start, 3),
        "clients": role_counts,
        "threads": args.threads,
        "nofile": args.nofile,
        "memory_max": args.memory_max,
        "stats": dict(sorted(stats.items())),
        "control_plane_latency_ms": {
            "ping_p50": _percentile(ping_lat_ms, 50),
            "ping_p95": _percentile(ping_lat_ms, 95),
            "ping_p99": _percentile(ping_lat_ms, 99),
            "select1_p50": _percentile(sel1_lat_ms, 50),
            "select1_p95": _percentile(sel1_lat_ms, 95),
            "select1_p99": _percentile(sel1_lat_ms, 99),
        },
        "canary_failures": canary_failures,
        "durability_failures": durability_failures,
        "fatal_hits": fatal_hits,
        "post_run": post_run_checks,
    }
    summary_path = os.path.join(out_dir, "summary.json")
    with open(summary_path, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)

    print("\n================ CHAOS TORTURE SUMMARY ================")
    print(f"Elapsed={summary['elapsed_s']:.1f}s  Ops={dict(sorted(stats.items()))}")
    print(f"Control plane ms: {summary['control_plane_latency_ms']}")
    print("Invariants:")
    all_pass = True
    for k, v in post_run_checks.get("invariants", {}).items():
        mark = "PASS" if v is True else ("WARN(N/A)" if v is None else "FAIL")
        if v is not True:
            all_pass = False
        print(f"  [{mark}] {k}: {v}")
    print(f"Summary written to {summary_path}")
    print("=======================================================\n", flush=True)
    return 0 if all_pass else 1


if __name__ == "__main__":
    raise SystemExit(main())
