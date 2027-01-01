#!/usr/bin/env python3
"""Reproducible benchmark harness for RANGE window frames with INTERVAL units.

Compares BloodHouse against ClickHouse 27.1 across 8 realistic analytical
RANGE INTERVAL workloads in both single-partition and multi-partition parallel
modes, verifying exact output parity before reporting timings.

Supports both local CLI binaries and persistent HTTP server endpoints:
  - BloodHouse: --bh-bin dist/bloodhouse-local  OR  --bh-url http://127.0.0.1:8123
  - ClickHouse: --ch-bin oracle/bin/clickhouse  OR  --ch-url http://127.0.0.1:8124

Uses only the Python 3 standard library.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import hashlib
import http.client
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.parse
from typing import Any


REPO_ROOT = "/home/al/bloodhouse"
DEFAULT_BH_BIN = os.path.join(REPO_ROOT, "dist", "bloodhouse-local")
DEFAULT_CH_BIN = os.path.join(REPO_ROOT, "oracle", "bin", "clickhouse")
DEFAULT_SCALES = (100_000, 500_000, 1_000_000)

# Epoch constants (UTC)
DATE_2015_01_01_DAYS = 16436      # (date(2015, 1, 1) - date(1970, 1, 1)).days
TS_2024_01_01_EPOCH = 1704067200  # 2024-01-01 00:00:00 UTC


# ---------------------------------------------------------------------------
# Workload definitions
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Workload:
    name: str
    description: str
    use_contig_grp: bool
    # Each tuple is (alias, window_expr_without_over, window_clause_body)
    # OR full custom builder for multi-frame workloads.
    select_exprs: tuple[tuple[str, str], ...]
    order_by_expr: str
    window_defs: tuple[tuple[str, str], ...]  # (window_name, frame_spec)


def _w_single_pair(
    name: str,
    description: str,
    order_by_expr: str,
    frame_spec: str,
    use_contig_grp: bool = False,
) -> Workload:
    return Workload(
        name=name,
        description=description,
        use_contig_grp=use_contig_grp,
        select_exprs=(
            ("w_sum", "sum(v) OVER w"),
            ("w_cnt", "count() OVER w"),
        ),
        order_by_expr=order_by_expr,
        window_defs=(("w", frame_spec),),
    )


WORKLOADS: tuple[Workload, ...] = (
    _w_single_pair(
        name="date_1month_sliding_dups",
        description="Date (3650 distinct dates, many rows/day): 1 MONTH PRECEDING .. CURRENT ROW (threshold cache)",
        order_by_expr="dt",
        frame_spec="RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW",
    ),
    _w_single_pair(
        name="date_1month_sliding_distinct",
        description="Date32 (100% distinct consecutive dates incl. pre-1970): 1 MONTH PRECEDING .. 1 MONTH FOLLOWING (civil conversion)",
        order_by_expr="dt32_dist",
        frame_spec="RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 1 MONTH FOLLOWING",
        use_contig_grp=True,
    ),
    _w_single_pair(
        name="date_1day_sliding",
        description="Date: 1 DAY PRECEDING .. 7 DAY FOLLOWING (fixed-unit fast path)",
        order_by_expr="dt",
        frame_spec="RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 7 DAY FOLLOWING",
    ),
    _w_single_pair(
        name="date_1year_desc",
        description="Date32 (incl. pre-1970): ORDER BY dt32 DESC, 1 YEAR PRECEDING .. CURRENT ROW (DESC calendar path)",
        order_by_expr="dt32 DESC",
        frame_spec="RANGE BETWEEN INTERVAL 1 YEAR PRECEDING AND CURRENT ROW",
    ),
    _w_single_pair(
        name="datetime_1hour_sliding",
        description="DateTime('UTC'): 1 HOUR PRECEDING .. CURRENT ROW (sub-day fast path)",
        order_by_expr="ts",
        frame_spec="RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW",
    ),
    _w_single_pair(
        name="datetime_1day_sliding",
        description="DateTime('UTC'): 1 DAY PRECEDING .. 1 DAY FOLLOWING (fixed-offset DAY fast path)",
        order_by_expr="ts",
        frame_spec="RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 DAY FOLLOWING",
    ),
    _w_single_pair(
        name="mixed_units_month_day",
        description="Date: 1 MONTH PRECEDING .. 2 DAY FOLLOWING (mixed calendar + fixed bounds)",
        order_by_expr="dt",
        frame_spec="RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 2 DAY FOLLOWING",
    ),
    Workload(
        name="multi_frame_dedup",
        description="Date: 4 window funcs (2x 1 MONTH PRECEDING, 2x 7 DAY PRECEDING) with sum/avg pairing (frame dedup)",
        use_contig_grp=False,
        select_exprs=(
            ("w_m_sum", "sum(v) OVER w_m"),
            ("w_m_avg", "avg(v) OVER w_m"),
            ("w_d_sum", "sum(v) OVER w_d"),
            ("w_d_avg", "avg(v) OVER w_d"),
        ),
        order_by_expr="dt",
        window_defs=(
            ("w_m", "RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW"),
            ("w_d", "RANGE BETWEEN INTERVAL 7 DAY PRECEDING AND CURRENT ROW"),
        ),
    ),
)

WORKLOAD_MAP: dict[str, Workload] = {w.name: w for w in WORKLOADS}


def build_window_clause(w: Workload, mode: str) -> str:
    if mode == "single":
        prefix = f"ORDER BY {w.order_by_expr}"
    else:
        grp_col = "grp_contig" if w.use_contig_grp else "grp"
        prefix = f"PARTITION BY {grp_col} ORDER BY {w.order_by_expr}"
    parts = [f"{wname} AS ({prefix} {frame})" for wname, frame in w.window_defs]
    return "WINDOW " + ", ".join(parts)


def build_parity_sql(w: Workload, mode: str, table: str = "bench_t") -> str:
    """Deterministic full-row output ordered by id for exact BH vs CH verification."""
    sel_cols = ", ".join(f"{expr} AS {alias}" for alias, expr in w.select_exprs)
    win_clause = build_window_clause(w, mode)
    return f"SELECT id, {sel_cols} FROM {table} {win_clause} ORDER BY id"


def build_timed_sql(w: Workload, mode: str, table: str = "bench_t") -> str:
    """Aggregate wrapper forcing full window evaluation without stdout/HTTP serialization noise."""
    inner_cols = ", ".join(f"{expr} AS {alias}" for alias, expr in w.select_exprs)
    outer_cols = ", ".join(f"sum({alias})" for alias, _expr in w.select_exprs)
    win_clause = build_window_clause(w, mode)
    return (
        f"SELECT count(), {outer_cols} FROM ("
        f"SELECT {inner_cols} FROM {table} {win_clause}"
        f")"
    )


def build_create_and_load_sql(scale: int, partitions: int, table: str = "bench_t") -> tuple[str, str]:
    half = scale // 2
    ddl = (
        f"DROP TABLE IF EXISTS {table};\n"
        f"CREATE TABLE {table} (\n"
        f"    id UInt32,\n"
        f"    grp UInt32,\n"
        f"    grp_contig UInt32,\n"
        f"    dt Date,\n"
        f"    dt32 Date32,\n"
        f"    dt32_dist Date32,\n"
        f"    ts DateTime('UTC'),\n"
        f"    v Int64\n"
        f") ENGINE = MergeTree ORDER BY id;"
    )
    # Deterministic arithmetic over numbers(scale) ensures identical datasets across engines.
    load = (
        f"INSERT INTO {table} "
        f"SELECT\n"
        f"    toUInt32(number) AS id,\n"
        f"    toUInt32(number % {partitions}) AS grp,\n"
        f"    toUInt32(intDiv(number * {partitions}, {scale})) AS grp_contig,\n"
        f"    toDate(toUInt16({DATE_2015_01_01_DAYS} + ((number * 2654435761) % 3650))) AS dt,\n"
        f"    toDate32(toInt32((number * 2654435761) % 3650) - 1825) AS dt32,\n"
        f"    toDate32(toInt32(number) - {half}) AS dt32_dist,\n"
        f"    toDateTime(toUInt32({TS_2024_01_01_EPOCH} + ((number * 2654435761) % 864000)), 'UTC') AS ts,\n"
        f"    toInt64((number * 1103515245 + 12345) % 2001) - 1000 AS v\n"
        f"FROM numbers({scale});"
    )
    return ddl, load


def build_checksum_sql(table: str = "bench_t") -> str:
    return (
        f"SELECT count(), sum(v), min(dt), max(dt), min(dt32), max(dt32), "
        f"min(dt32_dist), max(dt32_dist), min(ts), max(ts) FROM {table}"
    )


# ---------------------------------------------------------------------------
# Engine clients (HTTP keep-alive and local CLI)
# ---------------------------------------------------------------------------

class EngineError(RuntimeError):
    pass


class EngineClient:
    """Unified interface for running SQL against either HTTP or local CLI."""

    def __init__(
        self,
        label: str,
        kind: str,
        url: str | None,
        binary: str | None,
        db_path: str | None,
        database: str,
        timeout: float,
        env: dict[str, str],
    ) -> None:
        self.label = label
        self.kind = kind  # "http" or "local"
        self.url = url
        self.binary = binary
        self.db_path = db_path
        self.database = database
        self.timeout = timeout
        self.env = env
        self._conn: http.client.HTTPConnection | None = None
        self._parsed = urllib.parse.urlparse(url) if url else None
        self._base_path = (self._parsed.path.rstrip("/") or "") if self._parsed else ""

    @property
    def transport_desc(self) -> str:
        if self.kind == "http":
            return f"http:{self.url}"
        return f"local:{self.binary}"

    def _get_conn(self) -> http.client.HTTPConnection:
        assert self._parsed is not None
        if self._conn is not None:
            return self._conn
        host = self._parsed.hostname or "127.0.0.1"
        port = self._parsed.port or (443 if self._parsed.scheme == "https" else 80)
        if self._parsed.scheme == "https":
            self._conn = http.client.HTTPSConnection(host, port, timeout=self.timeout)
        else:
            self._conn = http.client.HTTPConnection(host, port, timeout=self.timeout)
        return self._conn

    def _reset_conn(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except OSError:
                pass
            self._conn = None

    def close(self) -> None:
        self._reset_conn()

    def _http_exec(
        self,
        sql: str,
        use_database: bool = True,
        stream_to_path: str | None = None,
    ) -> tuple[str, float]:
        params: dict[str, str] = {}
        if use_database and self.database:
            params["database"] = self.database
        query_str = urllib.parse.urlencode(params)
        target = f"{self._base_path}/"
        if query_str:
            target = f"{target}?{query_str}"
        body = sql.encode("utf-8")
        headers = {"Content-Type": "text/plain; charset=utf-8", "Connection": "keep-alive"}

        for attempt in range(2):
            conn = self._get_conn()
            t0 = time.perf_counter()
            try:
                conn.request("POST", target, body=body, headers=headers)
                resp = conn.getresponse()
                if resp.status != 200:
                    err_body = resp.read().decode("utf-8", errors="replace")
                    if resp.will_close:
                        self._reset_conn()
                    raise EngineError(f"{self.label} HTTP {resp.status}: {err_body.strip()[:1000]}")
                if stream_to_path is not None:
                    with open(stream_to_path, "wb") as out_fh:
                        while True:
                            chunk = resp.read(1 << 20)
                            if not chunk:
                                break
                            out_fh.write(chunk)
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    if resp.will_close:
                        self._reset_conn()
                    return "", elapsed_ms
                data = resp.read()
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                if resp.will_close:
                    self._reset_conn()
                return data.decode("utf-8", errors="replace"), elapsed_ms
            except (http.client.HTTPException, OSError) as exc:
                self._reset_conn()
                if attempt == 0:
                    continue
                raise EngineError(f"{self.label} HTTP connection failed: {exc}") from exc
        raise EngineError(f"{self.label} HTTP retry exhausted")

    def _local_cmd(self) -> list[str]:
        assert self.binary is not None and self.db_path is not None
        if self.label == "CH":
            return [self.binary, "local", "--path", self.db_path, "-n"]
        return [self.binary, "--path", self.db_path, "-n"]

    def _local_exec(
        self,
        sql: str,
        stream_to_path: str | None = None,
    ) -> tuple[str, float]:
        cmd = self._local_cmd()
        sql_text = sql if sql.rstrip().endswith(";") else sql + ";"
        t0 = time.perf_counter()
        if stream_to_path is not None:
            with open(stream_to_path, "wb") as out_fh:
                proc = subprocess.run(
                    cmd,
                    input=sql_text.encode("utf-8"),
                    stdout=out_fh,
                    stderr=subprocess.PIPE,
                    timeout=self.timeout,
                    env=self.env,
                )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            if proc.returncode != 0:
                err_txt = proc.stderr.decode("utf-8", errors="replace").strip()
                raise EngineError(f"{self.label} exit {proc.returncode}: {err_txt[:1000]}")
            return "", elapsed_ms

        proc = subprocess.run(
            cmd,
            input=sql_text,
            capture_output=True,
            text=True,
            timeout=self.timeout,
            env=self.env,
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        if proc.returncode != 0:
            raise EngineError(f"{self.label} exit {proc.returncode}: {proc.stderr.strip()[:1000]}")
        return proc.stdout, elapsed_ms

    def exec_query(
        self,
        sql: str,
        use_database: bool = True,
        stream_to_path: str | None = None,
    ) -> tuple[str, float]:
        if self.kind == "http":
            return self._http_exec(sql, use_database=use_database, stream_to_path=stream_to_path)
        return self._local_exec(sql, stream_to_path=stream_to_path)

    def setup_table(self, scale: int, partitions: int) -> None:
        ddl, load = build_create_and_load_sql(scale, partitions)
        if self.kind == "http":
            self.exec_query(f"CREATE DATABASE IF NOT EXISTS {self.database}", use_database=False)
            for stmt in ddl.split(";"):
                s = stmt.strip()
                if s:
                    self.exec_query(s)
            self.exec_query(load)
        else:
            # Local CLI accepts multi-statement SQL via -n.
            self.exec_query(f"{ddl}\n{load}")

    def drop_database(self) -> None:
        if self.kind == "http" and self.database:
            try:
                self.exec_query(f"DROP DATABASE IF EXISTS {self.database}", use_database=False)
            except EngineError:
                pass


# ---------------------------------------------------------------------------
# Exact file comparison (streaming SHA-256 + first diff)
# ---------------------------------------------------------------------------

def file_sha256_and_lines(path: str) -> tuple[str, int]:
    h = hashlib.sha256()
    lines = 0
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(1 << 20)
            if not chunk:
                break
            h.update(chunk)
            lines += chunk.count(b"\n")
    return h.hexdigest(), lines


def compare_output_files(ch_path: str, bh_path: str) -> dict[str, Any]:
    ch_sha, ch_lines = file_sha256_and_lines(ch_path)
    bh_sha, bh_lines = file_sha256_and_lines(bh_path)
    if ch_sha == bh_sha:
        return {
            "exact_match": True,
            "ch_lines": ch_lines,
            "bh_lines": bh_lines,
            "sha256": ch_sha,
        }

    # Find first differing line for actionable diagnostics.
    diff_line: int | None = None
    ch_sample = ""
    bh_sample = ""
    with open(ch_path, "r", encoding="utf-8", errors="replace") as cf, open(
        bh_path, "r", encoding="utf-8", errors="replace"
    ) as bf:
        line_no = 0
        while True:
            cl = cf.readline()
            bl = bf.readline()
            if not cl and not bl:
                break
            line_no += 1
            if cl != bl:
                diff_line = line_no
                ch_sample = cl.rstrip("\n")
                bh_sample = bl.rstrip("\n")
                break
    return {
        "exact_match": False,
        "ch_lines": ch_lines,
        "bh_lines": bh_lines,
        "ch_sha256": ch_sha,
        "bh_sha256": bh_sha,
        "first_diff_line": diff_line,
        "ch_sample": ch_sample[:300],
        "bh_sample": bh_sample[:300],
    }


# ---------------------------------------------------------------------------
# Benchmark runner
# ---------------------------------------------------------------------------

@dataclass
class BenchRow:
    scale: int
    mode: str
    workload: str
    parity_ok: bool
    parity_rows: int
    ch_runs_ms: list[float]
    bh_runs_ms: list[float]
    ch_min_ms: float | None
    ch_median_ms: float | None
    bh_min_ms: float | None
    bh_median_ms: float | None
    ratio_bh_over_ch_median: float | None
    ratio_bh_over_ch_min: float | None
    ch_rows_per_sec: float | None
    bh_rows_per_sec: float | None
    parity_detail: dict[str, Any]


def resolve_bin(path: str) -> str:
    if os.path.isabs(path):
        return path
    cand = os.path.abspath(path)
    if os.path.exists(cand):
        return cand
    repo_cand = os.path.join(REPO_ROOT, path)
    if os.path.exists(repo_cand):
        return repo_cand
    return cand


def parse_scales(raw: str) -> list[int]:
    out: list[int] = []
    for tok in raw.split(","):
        tok = tok.strip()
        if not tok:
            continue
        val = int(tok.replace("_", ""))
        if val <= 0:
            raise ValueError(f"Scale must be positive, got {val}")
        out.append(val)
    if not out:
        raise ValueError("No scales specified")
    return out


def parse_modes(raw: str) -> list[str]:
    out: list[str] = []
    for tok in raw.split(","):
        tok = tok.strip()
        if not tok:
            continue
        if tok not in ("single", "multi"):
            raise ValueError(f"Unknown mode '{tok}' (expected 'single' or 'multi')")
        if tok not in out:
            out.append(tok)
    if not out:
        raise ValueError("No modes specified")
    return out


def parse_workloads(raw: str) -> list[Workload]:
    if not raw.strip():
        return list(WORKLOADS)
    out: list[Workload] = []
    for tok in raw.split(","):
        name = tok.strip()
        if not name:
            continue
        if name not in WORKLOAD_MAP:
            known = ", ".join(WORKLOAD_MAP.keys())
            raise ValueError(f"Unknown workload '{name}'. Known: {known}")
        out.append(WORKLOAD_MAP[name])
    if not out:
        raise ValueError("No workloads selected")
    return out


def run_benchmark_for_scale(
    scale: int,
    workloads: list[Workload],
    modes: list[str],
    partitions: int,
    runs: int,
    warmup: int,
    args: argparse.Namespace,
    env: dict[str, str],
    db_root: str,
) -> list[BenchRow]:
    db_name = f"bench_ri_{scale}_{os.getpid()}"
    ch_dir = os.path.join(db_root, f"ch_{scale}") if not args.ch_url else None
    bh_dir = os.path.join(db_root, f"bh_{scale}") if not args.bh_url else None
    if ch_dir:
        os.makedirs(ch_dir, exist_ok=True)
    if bh_dir:
        os.makedirs(bh_dir, exist_ok=True)

    ch = EngineClient(
        label="CH",
        kind="http" if args.ch_url else "local",
        url=args.ch_url or None,
        binary=None if args.ch_url else resolve_bin(args.ch_bin),
        db_path=ch_dir,
        database=db_name,
        timeout=args.timeout,
        env=env,
    )
    bh = EngineClient(
        label="BH",
        kind="http" if args.bh_url else "local",
        url=args.bh_url or None,
        binary=None if args.bh_url else resolve_bin(args.bh_bin),
        db_path=bh_dir,
        database=db_name,
        timeout=args.timeout,
        env=env,
    )

    rows: list[BenchRow] = []
    parity_tmp = os.path.join(db_root, f"parity_{scale}")
    os.makedirs(parity_tmp, exist_ok=True)

    try:
        print(f"\n=== Scale: {scale:,} rows | partitions={partitions} | CH={ch.transport_desc} | BH={bh.transport_desc} ===", flush=True)
        if ch.kind == "local" or bh.kind == "local":
            print("Note: local CLI timings include per-invocation process startup; pass --bh-url/--ch-url for HTTP 0ms startup.", flush=True)

        t0 = time.perf_counter()
        ch.setup_table(scale, partitions)
        print(f"  Loaded CH bench_t in {(time.perf_counter() - t0):.2f}s", flush=True)

        t0 = time.perf_counter()
        bh.setup_table(scale, partitions)
        print(f"  Loaded BH bench_t in {(time.perf_counter() - t0):.2f}s", flush=True)

        chk_sql = build_checksum_sql()
        ch_chk, _ = ch.exec_query(chk_sql)
        bh_chk, _ = bh.exec_query(chk_sql)
        if ch_chk != bh_chk:
            raise EngineError(
                f"Dataset checksum mismatch at scale={scale}!\n"
                f"  CH: {ch_chk.strip()}\n"
                f"  BH: {bh_chk.strip()}"
            )
        print(f"  Dataset checksum exact match: {ch_chk.strip()}", flush=True)

        ch_parity_file = os.path.join(parity_tmp, "ch.tsv")
        bh_parity_file = os.path.join(parity_tmp, "bh.tsv")

        for mode in modes:
            for wl in workloads:
                parity_sql = build_parity_sql(wl, mode)
                timed_sql = build_timed_sql(wl, mode)

                # 1. Exact output parity check BEFORE timing.
                ch.exec_query(parity_sql, stream_to_path=ch_parity_file)
                bh.exec_query(parity_sql, stream_to_path=bh_parity_file)
                parity = compare_output_files(ch_parity_file, bh_parity_file)
                parity_ok = bool(parity["exact_match"])
                parity_rows = int(parity["ch_lines"])

                if not parity_ok:
                    print(
                        f"  [PARITY FAIL] scale={scale:,} mode={mode} workload={wl.name} "
                        f"ch_lines={parity['ch_lines']} bh_lines={parity['bh_lines']} "
                        f"first_diff_line={parity.get('first_diff_line')}",
                        flush=True,
                    )
                    print(f"    CH: {parity.get('ch_sample')}", flush=True)
                    print(f"    BH: {parity.get('bh_sample')}", flush=True)
                    rows.append(
                        BenchRow(
                            scale=scale,
                            mode=mode,
                            workload=wl.name,
                            parity_ok=False,
                            parity_rows=parity_rows,
                            ch_runs_ms=[],
                            bh_runs_ms=[],
                            ch_min_ms=None,
                            ch_median_ms=None,
                            bh_min_ms=None,
                            bh_median_ms=None,
                            ratio_bh_over_ch_median=None,
                            ratio_bh_over_ch_min=None,
                            ch_rows_per_sec=None,
                            bh_rows_per_sec=None,
                            parity_detail=parity,
                        )
                    )
                    continue

                # 2. Warmup + timed runs.
                for _ in range(warmup):
                    ch.exec_query(timed_sql)
                    bh.exec_query(timed_sql)

                ch_runs: list[float] = []
                bh_runs: list[float] = []
                ch_agg_out = ""
                bh_agg_out = ""
                for _ in range(runs):
                    ch_agg_out, ch_ms = ch.exec_query(timed_sql)
                    bh_agg_out, bh_ms = bh.exec_query(timed_sql)
                    ch_runs.append(round(ch_ms, 3))
                    bh_runs.append(round(bh_ms, 3))

                def _agg_rows_match(a: str, b: str) -> bool:
                    if a == b:
                        return True
                    ca = a.strip().split("\t")
                    cb = b.strip().split("\t")
                    if len(ca) != len(cb):
                        return False
                    for xa, xb in zip(ca, cb):
                        if xa == xb:
                            continue
                        try:
                            fa = float(xa)
                            fb = float(xb)
                        except ValueError:
                            return False
                        denom = max(1.0, abs(fa), abs(fb))
                        if abs(fa - fb) > 1e-9 * denom:
                            return False
                    return True

                if not _agg_rows_match(ch_agg_out, bh_agg_out):
                    parity_ok = False
                    parity["timed_agg_mismatch"] = {
                        "ch": ch_agg_out.strip()[:300],
                        "bh": bh_agg_out.strip()[:300],
                    }

                ch_med = round(statistics.median(ch_runs), 3)
                bh_med = round(statistics.median(bh_runs), 3)
                ch_min = round(min(ch_runs), 3)
                bh_min = round(min(bh_runs), 3)
                ratio_med = round(bh_med / ch_med, 3) if ch_med > 0 else None
                ratio_min = round(bh_min / ch_min, 3) if ch_min > 0 else None
                ch_rps = round(scale / (ch_med / 1000.0), 1) if ch_med > 0 else None
                bh_rps = round(scale / (bh_med / 1000.0), 1) if bh_med > 0 else None

                status = "OK" if parity_ok else "AGG_FAIL"
                ratio_str = f"{ratio_med:.3f}x" if ratio_med is not None else "n/a"
                ch_rps_str = f"{ch_rps:,.0f}" if ch_rps is not None else "n/a"
                bh_rps_str = f"{bh_rps:,.0f}" if bh_rps is not None else "n/a"
                print(
                    f"  [{status}] {mode:6s} {wl.name:30s} | "
                    f"CH med={ch_med:8.2f}ms min={ch_min:8.2f}ms ({ch_rps_str:>11s} r/s) | "
                    f"BH med={bh_med:8.2f}ms min={bh_min:8.2f}ms ({bh_rps_str:>11s} r/s) | "
                    f"BH/CH={ratio_str}",
                    flush=True,
                )

                rows.append(
                    BenchRow(
                        scale=scale,
                        mode=mode,
                        workload=wl.name,
                        parity_ok=parity_ok,
                        parity_rows=parity_rows,
                        ch_runs_ms=ch_runs,
                        bh_runs_ms=bh_runs,
                        ch_min_ms=ch_min,
                        ch_median_ms=ch_med,
                        bh_min_ms=bh_min,
                        bh_median_ms=bh_med,
                        ratio_bh_over_ch_median=ratio_med,
                        ratio_bh_over_ch_min=ratio_min,
                        ch_rows_per_sec=ch_rps,
                        bh_rows_per_sec=bh_rps,
                        parity_detail=parity,
                    )
                )
    finally:
        if not args.keep_db:
            ch.drop_database()
            bh.drop_database()
            if ch_dir and os.path.exists(ch_dir):
                shutil.rmtree(ch_dir, ignore_errors=True)
            if bh_dir and os.path.exists(bh_dir):
                shutil.rmtree(bh_dir, ignore_errors=True)
        shutil.rmtree(parity_tmp, ignore_errors=True)
        ch.close()
        bh.close()

    return rows


def print_summary_table(rows: list[BenchRow]) -> None:
    print("\n" + "=" * 118)
    print(
        f"{'Scale':>10s} {'Mode':<6s} {'Workload':<30s} {'Parity':<6s} "
        f"{'CH med':>9s} {'CH min':>9s} {'BH med':>9s} {'BH min':>9s} "
        f"{'BH/CH':>7s} {'BH rows/s':>12s}"
    )
    print("-" * 118)
    for r in rows:
        p = "PASS" if r.parity_ok else "FAIL"
        ch_med = f"{r.ch_median_ms:.2f}" if r.ch_median_ms is not None else "-"
        ch_min = f"{r.ch_min_ms:.2f}" if r.ch_min_ms is not None else "-"
        bh_med = f"{r.bh_median_ms:.2f}" if r.bh_median_ms is not None else "-"
        bh_min = f"{r.bh_min_ms:.2f}" if r.bh_min_ms is not None else "-"
        ratio = f"{r.ratio_bh_over_ch_median:.3f}x" if r.ratio_bh_over_ch_median is not None else "-"
        bh_rps = f"{r.bh_rows_per_sec:,.0f}" if r.bh_rows_per_sec is not None else "-"
        print(
            f"{r.scale:>10,d} {r.mode:<6s} {r.workload:<30s} {p:<6s} "
            f"{ch_med:>9s} {ch_min:>9s} {bh_med:>9s} {bh_min:>9s} "
            f"{ratio:>7s} {bh_rps:>12s}"
        )
    print("=" * 118)


def write_csv(path: str, rows: list[BenchRow]) -> None:
    header = [
        "scale",
        "mode",
        "workload",
        "parity_ok",
        "parity_rows",
        "ch_median_ms",
        "ch_min_ms",
        "bh_median_ms",
        "bh_min_ms",
        "ratio_bh_over_ch_median",
        "ratio_bh_over_ch_min",
        "ch_rows_per_sec",
        "bh_rows_per_sec",
    ]
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(",".join(header) + "\n")
        for r in rows:
            vals = [
                str(r.scale),
                r.mode,
                r.workload,
                "true" if r.parity_ok else "false",
                str(r.parity_rows),
                "" if r.ch_median_ms is None else f"{r.ch_median_ms:.3f}",
                "" if r.ch_min_ms is None else f"{r.ch_min_ms:.3f}",
                "" if r.bh_median_ms is None else f"{r.bh_median_ms:.3f}",
                "" if r.bh_min_ms is None else f"{r.bh_min_ms:.3f}",
                "" if r.ratio_bh_over_ch_median is None else f"{r.ratio_bh_over_ch_median:.3f}",
                "" if r.ratio_bh_over_ch_min is None else f"{r.ratio_bh_over_ch_min:.3f}",
                "" if r.ch_rows_per_sec is None else f"{r.ch_rows_per_sec:.1f}",
                "" if r.bh_rows_per_sec is None else f"{r.bh_rows_per_sec:.1f}",
            ]
            fh.write(",".join(vals) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--bh-bin", default=DEFAULT_BH_BIN, help=f"Path to bloodhouse-local (default: {DEFAULT_BH_BIN})")
    parser.add_argument("--bh-url", default="", help="BloodHouse HTTP URL (overrides --bh-bin)")
    parser.add_argument("--ch-bin", default=DEFAULT_CH_BIN, help=f"Path to clickhouse binary (default: {DEFAULT_CH_BIN})")
    parser.add_argument("--ch-url", default="", help="ClickHouse HTTP URL (overrides --ch-bin)")
    parser.add_argument(
        "--scales",
        default=",".join(str(s) for s in DEFAULT_SCALES),
        help="Comma-separated row counts (default: 100000,500000,1000000)",
    )
    parser.add_argument("--quick", action="store_true", help="Shortcut for --scales 100000,500000")
    parser.add_argument("--runs", type=int, default=3, help="Timed runs per workload per engine (default: 3)")
    parser.add_argument("--warmup", type=int, default=1, help="Warmup runs before timing (default: 1)")
    parser.add_argument("--partitions", type=int, default=16, help="Partition count for multi-partition mode (default: 16)")
    parser.add_argument("--modes", default="single,multi", help="Comma-separated modes: single,multi (default: single,multi)")
    parser.add_argument("--workloads", default="", help="Comma-separated subset of workload names (default: all 8)")
    parser.add_argument("--timeout", type=float, default=300.0, help="Per-query timeout in seconds (default: 300)")
    parser.add_argument("--db-root", default="", help="Scratch directory root (default: temp dir)")
    parser.add_argument("--keep-db", action="store_true", help="Keep scratch databases after completion")
    parser.add_argument("--json-out", default="", help="Optional path to write full JSON report")
    parser.add_argument("--csv-out", default="", help="Optional path to write CSV summary")
    args = parser.parse_args()

    scales = [100_000, 500_000] if args.quick else parse_scales(args.scales)
    modes = parse_modes(args.modes)
    workloads = parse_workloads(args.workloads)
    if args.runs < 1:
        raise ValueError("--runs must be >= 1")
    if args.warmup < 0:
        raise ValueError("--warmup must be >= 0")
    if args.partitions < 2 and "multi" in modes:
        raise ValueError("--partitions must be >= 2 for multi mode")

    env = dict(os.environ)
    env["TZ"] = "UTC"

    owns_root = not bool(args.db_root)
    db_root = tempfile.mkdtemp(prefix="bench_ri_") if owns_root else os.path.abspath(args.db_root)
    os.makedirs(db_root, exist_ok=True)

    all_rows: list[BenchRow] = []
    t_start = time.monotonic()
    try:
        for scale in scales:
            all_rows.extend(
                run_benchmark_for_scale(
                    scale=scale,
                    workloads=workloads,
                    modes=modes,
                    partitions=args.partitions,
                    runs=args.runs,
                    warmup=args.warmup,
                    args=args,
                    env=env,
                    db_root=db_root,
                )
            )
    finally:
        if owns_root and not args.keep_db:
            shutil.rmtree(db_root, ignore_errors=True)

    total_s = time.monotonic() - t_start
    print_summary_table(all_rows)

    n_total = len(all_rows)
    n_pass = sum(1 for r in all_rows if r.parity_ok)
    n_fail = n_total - n_pass
    print(f"Completed {n_total} benchmark cells in {total_s:.2f}s: {n_pass}/{n_total} exact parity passed, {n_fail} failed.")

    if args.json_out:
        payload: dict[str, Any] = {
            "elapsed_s": round(total_s, 3),
            "scales": scales,
            "modes": modes,
            "partitions": args.partitions,
            "runs": args.runs,
            "warmup": args.warmup,
            "bh_target": args.bh_url or resolve_bin(args.bh_bin),
            "ch_target": args.ch_url or resolve_bin(args.ch_bin),
            "bh_mode": "http" if args.bh_url else "local",
            "ch_mode": "http" if args.ch_url else "local",
            "n_total": n_total,
            "n_parity_pass": n_pass,
            "n_parity_fail": n_fail,
            "results": [asdict(r) for r in all_rows],
        }
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
        print(f"Wrote JSON report: {args.json_out}")

    if args.csv_out:
        write_csv(args.csv_out, all_rows)
        print(f"Wrote CSV summary: {args.csv_out}")

    return 1 if n_fail > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
