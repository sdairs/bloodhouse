#!/usr/bin/env python3
"""Phase 16 differential parity & multi-million-row O(N) window benchmark.

Validates the complete Phase 16 surface (parallel ``O(N)`` ``WINDOW`` engine
and first-class ``QUALIFY``) by running identical SQL against
``bloodhouse-local`` and stock ClickHouse 27.1 (``clickhouse local``):

* Ranking & partitioning: ``row_number``, ``rank``, ``dense_rank``,
  ``ntile(3)``/``ntile(5)`` across ``UInt64``, ``Int64``, ``String``,
  ``Nullable(Int64)``, ``Float64`` (``-0.0``, ``+0.0``, ``NaN``, ``Inf``),
  composite ``(String, Int64)`` partition keys, ``ASC``/``DESC`` and
  ``NULLS FIRST``/``NULLS LAST``.
* Sliding ``ROWS`` aggregates: ``sum``, ``avg``, ``min``, ``max``, ``count()``
  and ``count(v)`` over running-prefix, whole-partition, ``2 PRECEDING ..
  2 FOLLOWING``, ``2 PRECEDING .. 1 PRECEDING``, ``1 FOLLOWING ..
  2 FOLLOWING`` and empty ``2 FOLLOWING .. 3 FOLLOWING`` frames, including
  Float64 ``[1e16, 1.0, 2.0]`` exactness and ``NaN``/``+Inf``/``-Inf``
  drift cases plus ``Nullable(Int64)``/``Nullable(Float64)`` frames.
* Sliding ``RANGE`` frames: ``Int64`` ASC/DESC with peers and gaps, ``UInt64``
  subtraction underflow, ``Date`` keys, ``Nullable(Int64)`` with
  ``NULLS FIRST``/``NULLS LAST``, ``Float64`` with ``NaN``/``+Inf``/``-Inf``,
  and ``Enum8``/``Bool`` order keys.
* Navigation & value functions: ``first_value``, ``last_value``,
  ``nth_value``, ``any``, ``anyLast`` on nullable integer and string inputs,
  plus ``lag``/``lead``/``lagInFrame``/``leadInFrame`` with defaults, NULL
  defaults, and huge offsets.
* Named ``WINDOW``, window inheritance, multi-spec sharing, and multi-thread
  determinism (``SETTINGS max_threads = 1`` vs ``4``).
* First-class ``QUALIFY`` across aliases, unprojected window expressions,
  inline aliases, named windows, ``GROUP BY``/``HAVING``, no-window filters,
  CTEs, derived subqueries, ``UNION ALL``, ``DISTINCT``, ``ORDER BY``,
  ``LIMIT BY``, ``LIMIT``, partition-key pushdown predicates, and ``EXPLAIN``
  smoke checks (AST/SYNTAX/QUERY TREE/PLAN/PIPELINE).

The benchmark creates a partitioned multi-million-row table (default scales:
500K, 1M, 2M rows; ``--quick``: 50K, 100K, 200K) and measures three window
workloads wrapped in single-row checksum queries:

1. Partitioned ``ROWS BETWEEN 50 PRECEDING AND 50 FOLLOWING`` with
   ``sum``/``avg``/``min``/``max``/``count``/``row_number``/``rank``/
   ``dense_rank``/``ntile(10)``/``lag``/``lead``/``first_value``/
   ``last_value``/``nth_value`` + ``QUALIFY``.
2. Partitioned ``RANGE BETWEEN 100 PRECEDING AND 100 FOLLOWING`` with
   ``sum``/``min``/``max``/``count``.
3. Partitioned Float64 ``ROWS BETWEEN 20 PRECEDING AND 20 FOLLOWING`` with
   ``sum``/``avg``/``min``/``max``.

Every scale checks exact output parity with ClickHouse 27.1, and full mode
asserts ``T(2N) / T(N) < 3.2`` on the largest two scales. Exit status is 0 iff
every parity/subquery/scale check passes.
"""

from __future__ import annotations

import argparse
import difflib
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional


REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MEMORY_CAP_BYTES = 3_221_225_472  # 3 GiB
MAX_SCALE_RATIO = 3.2

FULL_SCALES = [500_000, 1_000_000, 2_000_000]
QUICK_SCALES = [50_000, 100_000, 200_000]

OOM_MARKERS = (
    "memory limit exceeded",
    "memory_limit_exceeded",
    "out of memory",
    "cannot allocate memory",
    "alloc error",
    "oom",
)


# ---------------------------------------------------------------------------
# Terminal colors
# ---------------------------------------------------------------------------


class Colors:
    def __init__(self, enabled: bool) -> None:
        self.enabled = enabled

    def paint(self, text: str, code: str) -> str:
        if not self.enabled:
            return text
        return f"\x1b[{code}m{text}\x1b[0m"

    def bold(self, text: str) -> str:
        return self.paint(text, "1")

    def dim(self, text: str) -> str:
        return self.paint(text, "2")

    def cyan(self, text: str) -> str:
        return self.paint(text, "36")

    def green(self, text: str) -> str:
        return self.paint(text, "32")

    def red(self, text: str) -> str:
        return self.paint(text, "31")

    def yellow(self, text: str) -> str:
        return self.paint(text, "33")


# ---------------------------------------------------------------------------
# Process execution with wall clock + peak RSS (wait4 rusage)
# ---------------------------------------------------------------------------


@dataclass
class RunResult:
    status: str  # "ok", "error", "timeout", "exec_error"
    returncode: Optional[int]
    stdout: bytes
    stderr: str
    ms: float
    peak_rss_kb: int
    cmd: list[str]
    detail: str = ""

    @property
    def ok(self) -> bool:
        return self.status == "ok" and self.returncode == 0


def utc_env() -> dict[str, str]:
    env = os.environ.copy()
    env["TZ"] = "UTC"
    return env


def run_measured(cmd: list[str], timeout: float) -> RunResult:
    """Run *cmd*, returning stdout/stderr, wall ms and child peak RSS (KiB)."""
    t0 = time.perf_counter()
    try:
        stdin_fh = open(os.devnull, "rb")
        out_f = tempfile.TemporaryFile()
        err_f = tempfile.TemporaryFile()
    except OSError as exc:
        return RunResult(
            status="exec_error",
            returncode=None,
            stdout=b"",
            stderr="",
            ms=round((time.perf_counter() - t0) * 1000.0, 3),
            peak_rss_kb=0,
            cmd=cmd,
            detail=str(exc),
        )

    proc: Optional[subprocess.Popen[bytes]] = None
    try:
        try:
            proc = subprocess.Popen(
                cmd,
                stdin=stdin_fh,
                stdout=out_f,
                stderr=err_f,
                env=utc_env(),
            )
        except OSError as exc:
            return RunResult(
                status="exec_error",
                returncode=None,
                stdout=b"",
                stderr="",
                ms=round((time.perf_counter() - t0) * 1000.0, 3),
                peak_rss_kb=0,
                cmd=cmd,
                detail=str(exc),
            )

        deadline = time.monotonic() + timeout
        status: Optional[int] = None
        rusage: Any = None
        timed_out = False
        while True:
            try:
                pid, st, ru = os.wait4(proc.pid, os.WNOHANG)
            except ChildProcessError:
                pid, st, ru = proc.pid, 0x100, None
            if pid == proc.pid:
                status = st
                rusage = ru
                break
            if time.monotonic() >= deadline:
                timed_out = True
                try:
                    proc.kill()
                except OSError:
                    pass
                try:
                    _, st, ru = os.wait4(proc.pid, 0)
                    status = st
                    rusage = ru
                except ChildProcessError:
                    status = 0x100
                break
            time.sleep(0.001)

        rc = os.waitstatus_to_exitcode(status) if status is not None else 1
        proc.returncode = rc
        out_f.seek(0)
        err_f.seek(0)
        stdout = out_f.read()
        stderr = err_f.read().decode("utf-8", "replace")
        ms = round((time.perf_counter() - t0) * 1000.0, 3)
        rss_kb = int(rusage.ru_maxrss) if rusage is not None else 0
        if timed_out:
            return RunResult(
                status="timeout",
                returncode=rc,
                stdout=stdout,
                stderr=stderr,
                ms=ms,
                peak_rss_kb=rss_kb,
                cmd=cmd,
                detail=f"timed out after {timeout:.1f}s",
            )
        return RunResult(
            status="ok" if rc == 0 else "error",
            returncode=rc,
            stdout=stdout,
            stderr=stderr,
            ms=ms,
            peak_rss_kb=rss_kb,
            cmd=cmd,
        )
    finally:
        try:
            stdin_fh.close()
        except OSError:
            pass
        try:
            out_f.close()
        except OSError:
            pass
        try:
            err_f.close()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Parity test data
# ---------------------------------------------------------------------------

SMALL_SETUP_SQL: list[tuple[str, str]] = [
    (
        "p_rank",
        "CREATE TABLE p_rank "
        "(id UInt64, g String, k UInt64, ik Int64, s String, "
        "n Nullable(Int64), f Float64, nf Nullable(Float64)) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_rank rows",
        "INSERT INTO p_rank VALUES "
        "(1, 'a', 2, 20, 'b', 3, -0.0, -0.0), "
        "(2, 'a', 1, 10, 'a', NULL, 0.0, NULL), "
        "(3, 'a', 2, 20, 'c', 3, nan, nan), "
        "(4, 'a', 3, 30, 'a', 5, inf, inf), "
        "(5, 'a', 1, 10, 'b', -2, -inf, -inf), "
        "(6, 'b', 1, 5, 'x', 5, 2.5, NULL), "
        "(7, 'b', 2, 5, 'y', NULL, -1.5, -1.5), "
        "(8, 'b', 2, -3, 'z', 0, 0.5, 0.0), "
        "(9, 'b', 3, 0, 'x', 7, nan, nan), "
        "(10, 'b', 4, 1, 'w', 7, 1.0, 1.0), "
        "(11, 'c', 1, 100, 'm', NULL, -0.0, NULL), "
        "(12, 'c', 2, 100, 'n', 100, 0.0, 0.0), "
        "(13, 'a', 2, 20, 'c', 3, nan, nan)",
    ),
    (
        "p_rows",
        "CREATE TABLE p_rows "
        "(id UInt64, p UInt64, v Int64, nv Nullable(Int64), "
        "f Float64, nf Nullable(Float64)) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_rows rows",
        "INSERT INTO p_rows VALUES "
        "(1, 1, 1, NULL, 0.5, NULL), "
        "(2, 1, 2, 10, 1.5, 1.0), "
        "(3, 1, 3, NULL, 2.5, NULL), "
        "(4, 1, 4, 30, 3.5, -2.0), "
        "(5, 1, 5, 40, 4.5, 2.0), "
        "(6, 1, 6, NULL, 5.5, NULL), "
        "(7, 1, 7, 60, 6.5, 3.5), "
        "(8, 1, 8, 70, 7.5, -4.0), "
        "(9, 2, -3, 5, -0.5, 0.25), "
        "(10, 2, 0, NULL, 0.0, NULL), "
        "(11, 2, 5, 7, 1.25, -1.25), "
        "(12, 2, 2, NULL, -2.0, 5.0), "
        "(13, 3, 10, 1, 10.0, NULL), "
        "(14, 3, 20, NULL, 20.0, 2.0), "
        "(15, 3, 30, 3, 30.0, NULL), "
        "(16, 4, 42, NULL, 42.0, NULL)",
    ),
    (
        "p_float_exact",
        "CREATE TABLE p_float_exact (id UInt64, p UInt64, f Float64) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_float_exact rows",
        "INSERT INTO p_float_exact VALUES "
        "(1, 1, 1e16), (2, 1, 1.0), (3, 1, 2.0), "
        "(4, 2, 1e16), (5, 2, 1.0), (6, 2, -1.0), "
        "(7, 2, 2.5)",
    ),
    (
        "p_float_edge",
        "CREATE TABLE p_float_edge (id UInt64, grp UInt64, f Float64) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_float_edge rows",
        "INSERT INTO p_float_edge VALUES "
        "(1, 1, 1.0), (2, 1, nan), (3, 1, 2.0), "
        "(4, 1, inf), (5, 1, -inf), (6, 1, 5.0), "
        "(7, 2, nan), (8, 2, nan), (9, 2, 2.0), "
        "(10, 2, nan), (11, 2, -3.0)",
    ),
    (
        "p_range_i",
        "CREATE TABLE p_range_i (id UInt64, k UInt64, v Int64) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_range_i rows",
        "INSERT INTO p_range_i VALUES "
        "(1, 1, -5), (2, 1, -3), (3, 1, -3), (4, 1, 0), "
        "(5, 1, 1), (6, 1, 4), (7, 1, 4), (8, 1, 10), "
        "(9, 2, -2), (10, 2, 0), (11, 2, 0), "
        "(12, 2, 5), (13, 2, 6)",
    ),
    (
        "p_range_u",
        "CREATE TABLE p_range_u (id UInt64, k UInt64, v UInt64) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_range_u rows",
        "INSERT INTO p_range_u VALUES "
        "(1, 1, 0), (2, 1, 1), (3, 1, 2), (4, 1, 3), (5, 1, 4), "
        "(6, 2, 2), (7, 2, 3), (8, 2, 5), (9, 2, 8)",
    ),
    (
        "p_range_date",
        "CREATE TABLE p_range_date (id UInt64, k UInt64, d Date) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_range_date rows",
        "INSERT INTO p_range_date VALUES "
        "(1, 1, '2024-01-01'), (2, 1, '2024-01-01'), "
        "(3, 1, '2024-01-02'), (4, 1, '2024-01-04'), "
        "(5, 1, '2024-01-06'), (6, 1, '2024-01-06'), "
        "(7, 2, '2024-01-02'), (8, 2, '2024-01-03'), "
        "(9, 2, '2024-01-05')",
    ),
    (
        "p_range_n",
        "CREATE TABLE p_range_n (id UInt64, k UInt64, v Nullable(Int64)) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_range_n rows",
        "INSERT INTO p_range_n VALUES "
        "(1, 1, -5), (2, 1, NULL), (3, 1, NULL), (4, 1, -2), "
        "(5, 1, 0), (6, 1, 0), (7, 1, 3), (8, 1, NULL), "
        "(9, 1, 8), (10, 2, 1), (11, 2, NULL), (12, 2, 1)",
    ),
    (
        "p_range_f",
        "CREATE TABLE p_range_f (id UInt64, k UInt64, v Nullable(Float64)) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_range_f rows",
        "INSERT INTO p_range_f VALUES "
        "(1, 1, -inf), (2, 1, -1.0), (3, 1, -0.5), "
        "(4, 1, 0.0), (5, 1, 1.0), (6, 1, inf), "
        "(7, 1, nan), (8, 1, NULL), (9, 1, nan), "
        "(10, 2, -2.0), (11, 2, 2.0), (12, 2, NULL)",
    ),
    (
        "p_range_enum",
        "CREATE TABLE p_range_enum "
        "(id UInt64, k UInt64, e Enum8('a' = 1, 'b' = 2, 'c' = 3)) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_range_enum rows",
        "INSERT INTO p_range_enum VALUES "
        "(1, 1, 'a'), (2, 1, 'a'), (3, 1, 'b'), (4, 1, 'c'), "
        "(5, 1, 'c'), (6, 2, 'b'), (7, 2, 'b')",
    ),
    (
        "p_range_bool",
        "CREATE TABLE p_range_bool (id UInt64, k UInt64, b Bool) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_range_bool rows",
        "INSERT INTO p_range_bool VALUES "
        "(1, 1, false), (2, 1, false), (3, 1, true), "
        "(4, 1, true), (5, 2, true), (6, 2, false)",
    ),
    (
        "p_nav",
        "CREATE TABLE p_nav "
        "(id UInt64, g UInt64, nv Nullable(Int64), s String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_nav rows",
        "INSERT INTO p_nav VALUES "
        "(1, 1, 10, 'a'), (2, 1, NULL, 'b'), (3, 1, -5, 'c'), "
        "(4, 1, 7, 'd'), (5, 1, NULL, 'e'), (6, 1, 2, 'f'), "
        "(7, 2, NULL, 'x'), (8, 2, 4, 'y'), (9, 2, 4, 'z'), "
        "(10, 2, NULL, 'w')",
    ),
    (
        "p_win",
        "CREATE TABLE p_win (id UInt64, k UInt64, v Int64) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_win rows",
        "INSERT INTO p_win VALUES "
        "(1, 1, 5), (2, 1, 1), (3, 1, 3), (4, 1, 3), "
        "(5, 1, 8), (6, 2, 2), (7, 2, 2), (8, 2, 9), "
        "(9, 3, 4), (10, 3, 6), (11, 3, 6), (12, 3, 1)",
    ),
    (
        "p_qual",
        "CREATE TABLE p_qual (id UInt64, k UInt64, v Int64) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_qual rows",
        "INSERT INTO p_qual VALUES "
        "(1, 1, 10), (2, 1, 20), (3, 1, 20), (4, 1, 30), "
        "(5, 2, 5), (6, 2, 5), (7, 2, 15), (8, 2, 25), "
        "(9, 3, 7), (10, 3, 8), (11, 3, 9), (12, 3, 10)",
    ),
    (
        "p_thread",
        "CREATE TABLE p_thread (id UInt64, k UInt64, v Int64) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_thread rows",
        "INSERT INTO p_thread SELECT number, number % 17, "
        "toInt64((number * 37) % 101) FROM numbers(5000)",
    ),
]


# ---------------------------------------------------------------------------
# SQL builders for repeated parity frames
# ---------------------------------------------------------------------------


def rows_aggs_sql(
    table: str,
    part_col: str,
    expr: str,
    frame: str,
    *,
    order_col: str = "id",
) -> str:
    over = f"(PARTITION BY {part_col} ORDER BY {order_col} {frame})"
    return (
        f"SELECT id, {part_col}, "
        f"sum({expr}) OVER {over} AS sum_x, "
        f"avg({expr}) OVER {over} AS avg_x, "
        f"min({expr}) OVER {over} AS min_x, "
        f"max({expr}) OVER {over} AS max_x, "
        f"count() OVER {over} AS cnt_star, "
        f"count({expr}) OVER {over} AS cnt_x "
        f"FROM {table} ORDER BY id"
    )


def range_aggs_sql(
    table: str,
    order_expr: str,
    frame: str,
    *,
    part_col: str = "k",
    sum_expr: str = "v",
    minmax_expr: str = "v",
    count_expr: str = "v",
) -> str:
    over = f"(PARTITION BY {part_col} ORDER BY {order_expr} {frame})"
    return (
        f"SELECT id, {part_col}, "
        f"sum({sum_expr}) OVER {over} AS sum_x, "
        f"min({minmax_expr}) OVER {over} AS min_x, "
        f"max({minmax_expr}) OVER {over} AS max_x, "
        f"count() OVER {over} AS cnt_star, "
        f"count({count_expr}) OVER {over} AS cnt_x "
        f"FROM {table} ORDER BY id"
    )


def parity_tests() -> list[tuple[str, str]]:
    tests: list[tuple[str, str]] = []

    # ------------------------------------------------------------------
    # 1. Ranking & Partitioning
    # ------------------------------------------------------------------
    rank_queries = [
        (
            "rank_uint64_asc",
            "SELECT id, g, k, "
            "row_number() OVER (PARTITION BY g ORDER BY k, id) AS rn, "
            "rank() OVER (PARTITION BY g ORDER BY k) AS rk, "
            "dense_rank() OVER (PARTITION BY g ORDER BY k) AS dr, "
            "ntile(3) OVER (PARTITION BY g ORDER BY k, id) AS nt "
            "FROM p_rank ORDER BY id",
        ),
        (
            "rank_uint64_desc",
            "SELECT id, g, k, "
            "row_number() OVER (PARTITION BY g ORDER BY k DESC, id) AS rn, "
            "rank() OVER (PARTITION BY g ORDER BY k DESC) AS rk, "
            "dense_rank() OVER (PARTITION BY g ORDER BY k DESC) AS dr, "
            "ntile(5) OVER (PARTITION BY g ORDER BY k DESC, id) AS nt "
            "FROM p_rank ORDER BY id",
        ),
        (
            "rank_int64_asc",
            "SELECT id, g, ik, "
            "row_number() OVER (PARTITION BY g ORDER BY ik ASC, id) AS rn, "
            "rank() OVER (PARTITION BY g ORDER BY ik ASC) AS rk, "
            "dense_rank() OVER (PARTITION BY g ORDER BY ik ASC) AS dr, "
            "ntile(3) OVER (PARTITION BY g ORDER BY ik ASC, id) AS nt "
            "FROM p_rank ORDER BY id",
        ),
        (
            "rank_int64_desc",
            "SELECT id, g, ik, "
            "row_number() OVER (PARTITION BY g ORDER BY ik DESC, id) AS rn, "
            "rank() OVER (PARTITION BY g ORDER BY ik DESC) AS rk, "
            "dense_rank() OVER (PARTITION BY g ORDER BY ik DESC) AS dr, "
            "ntile(5) OVER (PARTITION BY g ORDER BY ik DESC, id) AS nt "
            "FROM p_rank ORDER BY id",
        ),
        (
            "rank_string_asc",
            "SELECT id, g, s, "
            "row_number() OVER (PARTITION BY g ORDER BY s ASC, id) AS rn, "
            "rank() OVER (PARTITION BY g ORDER BY s ASC) AS rk, "
            "dense_rank() OVER (PARTITION BY g ORDER BY s ASC) AS dr, "
            "ntile(3) OVER (PARTITION BY g ORDER BY s ASC, id) AS nt "
            "FROM p_rank ORDER BY id",
        ),
        (
            "rank_string_desc",
            "SELECT id, g, s, "
            "row_number() OVER (PARTITION BY g ORDER BY s DESC, id) AS rn, "
            "rank() OVER (PARTITION BY g ORDER BY s DESC) AS rk, "
            "dense_rank() OVER (PARTITION BY g ORDER BY s DESC) AS dr, "
            "ntile(5) OVER (PARTITION BY g ORDER BY s DESC, id) AS nt "
            "FROM p_rank ORDER BY id",
        ),
    ]
    for direction in ("ASC", "DESC"):
        for nulls in ("NULLS FIRST", "NULLS LAST"):
            for col, tag in (("n", "int"), ("f", "float"), ("nf", "nullable_float")):
                name = (
                    f"rank_{tag}_{direction.lower()}_"
                    f"{nulls.lower().replace(' ', '_')}"
                )
                order = f"{col} {direction} {nulls}"
                rank_queries.append(
                    (
                        name,
                        f"SELECT id, g, {col}, "
                        f"row_number() OVER (PARTITION BY g ORDER BY {order}, id) AS rn, "
                        f"rank() OVER (PARTITION BY g ORDER BY {order}) AS rk, "
                        f"dense_rank() OVER (PARTITION BY g ORDER BY {order}) AS dr, "
                        f"ntile(5) OVER (PARTITION BY g ORDER BY {order}, id) AS nt "
                        "FROM p_rank ORDER BY id",
                    )
                )
    rank_queries.extend(
        [
            (
                "rank_composite_partition_asc",
                "SELECT id, g, ik, k, "
                "row_number() OVER (PARTITION BY g, ik ORDER BY k ASC, id) AS rn, "
                "rank() OVER (PARTITION BY g, ik ORDER BY k ASC) AS rk, "
                "dense_rank() OVER (PARTITION BY g, ik ORDER BY k ASC) AS dr, "
                "ntile(3) OVER (PARTITION BY g, ik ORDER BY k ASC, id) AS nt "
                "FROM p_rank ORDER BY id",
            ),
            (
                "rank_composite_partition_desc_nulls_first",
                "SELECT id, g, ik, n, "
                "row_number() OVER (PARTITION BY g, ik ORDER BY n DESC NULLS FIRST, id) AS rn, "
                "rank() OVER (PARTITION BY g, ik ORDER BY n DESC NULLS FIRST) AS rk, "
                "dense_rank() OVER (PARTITION BY g, ik ORDER BY n DESC NULLS FIRST) AS dr, "
                "ntile(3) OVER (PARTITION BY g, ik ORDER BY n DESC NULLS FIRST, id) AS nt "
                "FROM p_rank ORDER BY id",
            ),
            (
                "rank_composite_partition_desc_nulls_last",
                "SELECT id, g, ik, n, "
                "row_number() OVER (PARTITION BY g, ik ORDER BY n DESC NULLS LAST, id) AS rn, "
                "rank() OVER (PARTITION BY g, ik ORDER BY n DESC NULLS LAST) AS rk, "
                "dense_rank() OVER (PARTITION BY g, ik ORDER BY n DESC NULLS LAST) AS dr, "
                "ntile(3) OVER (PARTITION BY g, ik ORDER BY n DESC NULLS LAST, id) AS nt "
                "FROM p_rank ORDER BY id",
            ),
        ]
    )
    tests.extend(rank_queries)

    # ------------------------------------------------------------------
    # 2. Sliding ROWS Aggregates
    # ------------------------------------------------------------------
    rows_frames = [
        ("rows_prefix", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"),
        ("rows_whole", "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"),
        ("rows_2p_2f", "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING"),
        ("rows_2p_1p", "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING"),
        ("rows_1f_2f", "ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING"),
        ("rows_empty_2f_3f", "ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING"),
        ("rows_current_to_unbounded", "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"),
        ("rows_1p_1f", "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"),
    ]
    for name, frame in rows_frames:
        tests.append((name, rows_aggs_sql("p_rows", "p", "v", frame)))

    tests.extend(
        [
            (
                "rows_float_exact_sliding",
                rows_aggs_sql(
                    "p_float_exact", "p", "f",
                    "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
                ),
            ),
            (
                "rows_float_exact_prefix",
                rows_aggs_sql(
                    "p_float_exact", "p", "f",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                ),
            ),
            (
                "rows_float_exact_whole",
                rows_aggs_sql(
                    "p_float_exact", "p", "f",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                ),
            ),
            (
                "rows_float_edge_sliding",
                rows_aggs_sql(
                    "p_float_edge", "grp", "f",
                    "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING",
                ),
            ),
            (
                "rows_float_edge_prefix",
                rows_aggs_sql(
                    "p_float_edge", "grp", "f",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                ),
            ),
            (
                "rows_float_edge_whole",
                rows_aggs_sql(
                    "p_float_edge", "grp", "f",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
                ),
            ),
            (
                "rows_float_edge_empty",
                rows_aggs_sql(
                    "p_float_edge", "grp", "f",
                    "ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING",
                ),
            ),
            (
                "rows_nullable_int_prefix",
                rows_aggs_sql(
                    "p_rows", "p", "nv",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                ),
            ),
            (
                "rows_nullable_int_2p_2f",
                rows_aggs_sql(
                    "p_rows", "p", "nv",
                    "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING",
                ),
            ),
            (
                "rows_nullable_int_empty",
                rows_aggs_sql(
                    "p_rows", "p", "nv",
                    "ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING",
                ),
            ),
            (
                "rows_nullable_float_prefix",
                rows_aggs_sql(
                    "p_rows", "p", "nf",
                    "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
                ),
            ),
            (
                "rows_nullable_float_1p_1f",
                rows_aggs_sql(
                    "p_rows", "p", "nf",
                    "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
                ),
            ),
            (
                "rows_nullable_float_empty",
                rows_aggs_sql(
                    "p_rows", "p", "nf",
                    "ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING",
                ),
            ),
            (
                "rows_running_desc_order",
                "SELECT id, p, v, "
                "sum(v) OVER (PARTITION BY p ORDER BY v DESC, id "
                "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s, "
                "min(v) OVER (PARTITION BY p ORDER BY v DESC, id "
                "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS mn, "
                "max(v) OVER (PARTITION BY p ORDER BY v DESC, id "
                "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS mx "
                "FROM p_rows ORDER BY id",
            ),
        ]
    )

    # ------------------------------------------------------------------
    # 3. Sliding RANGE Frames
    # ------------------------------------------------------------------
    for direction in ("ASC", "DESC"):
        suffix = direction.lower()
        tests.extend(
            [
                (
                    f"range_int_{suffix}_0_0",
                    range_aggs_sql(
                        "p_range_i", f"v {direction}",
                        "RANGE BETWEEN 0 PRECEDING AND 0 FOLLOWING",
                    ),
                ),
                (
                    f"range_int_{suffix}_3p_1p",
                    range_aggs_sql(
                        "p_range_i", f"v {direction}",
                        "RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING",
                    ),
                ),
                (
                    f"range_int_{suffix}_1f_3f",
                    range_aggs_sql(
                        "p_range_i", f"v {direction}",
                        "RANGE BETWEEN 1 FOLLOWING AND 3 FOLLOWING",
                    ),
                ),
            ]
        )

    tests.extend(
        [
            (
                "range_uint_underflow_asc",
                range_aggs_sql(
                    "p_range_u", "v ASC",
                    "RANGE BETWEEN 10 PRECEDING AND 1 FOLLOWING",
                ),
            ),
            (
                "range_uint_underflow_desc",
                range_aggs_sql(
                    "p_range_u", "v DESC",
                    "RANGE BETWEEN 10 PRECEDING AND 1 FOLLOWING",
                ),
            ),
            (
                "range_date_table_2p_1f",
                range_aggs_sql(
                    "p_range_date", "d ASC",
                    "RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING",
                    sum_expr="id",
                    minmax_expr="d",
                    count_expr="d",
                ),
            ),
            (
                "range_date_expr_2p_1f",
                "SELECT number AS id, "
                "sum(toInt64(number)) OVER (ORDER BY "
                "toDate('2024-01-01') + toUInt32(number % 8) "
                "RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS s, "
                "min(toDate('2024-01-01') + toUInt32(number % 8)) OVER (ORDER BY "
                "toDate('2024-01-01') + toUInt32(number % 8) "
                "RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS mn, "
                "max(toDate('2024-01-01') + toUInt32(number % 8)) OVER (ORDER BY "
                "toDate('2024-01-01') + toUInt32(number % 8) "
                "RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS mx, "
                "count() OVER (ORDER BY "
                "toDate('2024-01-01') + toUInt32(number % 8) "
                "RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS c "
                "FROM numbers(16) ORDER BY id",
            ),
            (
                "range_date_expr_plain_2p_1f",
                "SELECT number AS id, "
                "sum(toInt64(number)) OVER (ORDER BY "
                "toDate('2024-01-01') + toUInt32(number) "
                "RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS s, "
                "min(toDate('2024-01-01') + toUInt32(number)) OVER (ORDER BY "
                "toDate('2024-01-01') + toUInt32(number) "
                "RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS mn, "
                "max(toDate('2024-01-01') + toUInt32(number)) OVER (ORDER BY "
                "toDate('2024-01-01') + toUInt32(number) "
                "RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS mx, "
                "count() OVER (ORDER BY "
                "toDate('2024-01-01') + toUInt32(number) "
                "RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS c "
                "FROM numbers(16) ORDER BY id",
            ),
        ]
    )

    for nulls in ("NULLS FIRST", "NULLS LAST"):
        tag = nulls.lower().replace(" ", "_")
        tests.extend(
            [
                (
                    f"range_nullable_int_{tag}_1p_1f",
                    range_aggs_sql(
                        "p_range_n", f"v ASC {nulls}",
                        "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING",
                    ),
                ),
                (
                    f"range_nullable_int_{tag}_up_1p",
                    range_aggs_sql(
                        "p_range_n", f"v ASC {nulls}",
                        "RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING",
                    ),
                ),
                (
                    f"range_nullable_int_{tag}_1f_uf",
                    range_aggs_sql(
                        "p_range_n", f"v ASC {nulls}",
                        "RANGE BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING",
                    ),
                ),
            ]
        )

    for direction in ("ASC", "DESC"):
        for nulls in ("NULLS FIRST", "NULLS LAST"):
            tag = f"{direction.lower()}_{nulls.lower().replace(' ', '_')}"
            tests.append(
                (
                    f"range_float_{tag}_2p_1f",
                    range_aggs_sql(
                        "p_range_f", f"v {direction} {nulls}",
                        "RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING",
                    ),
                )
            )

    tests.extend(
        [
            (
                "range_enum_asc_1p_1f",
                range_aggs_sql(
                    "p_range_enum", "e ASC",
                    "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING",
                    sum_expr="id",
                    minmax_expr="e",
                    count_expr="e",
                ),
            ),
            (
                "range_enum_desc_1p_1f",
                range_aggs_sql(
                    "p_range_enum", "e DESC",
                    "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING",
                    sum_expr="id",
                    minmax_expr="e",
                    count_expr="e",
                ),
            ),
            (
                "range_bool_asc_1p_1f",
                range_aggs_sql(
                    "p_range_bool", "b ASC",
                    "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING",
                    sum_expr="id",
                    minmax_expr="b",
                    count_expr="b",
                ),
            ),
            (
                "range_bool_desc_1p_1f",
                range_aggs_sql(
                    "p_range_bool", "b DESC",
                    "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING",
                    sum_expr="id",
                    minmax_expr="b",
                    count_expr="b",
                ),
            ),
        ]
    )

    # ------------------------------------------------------------------
    # 4. Navigation & Value Functions
    # ------------------------------------------------------------------
    nav_cols = (
        "first_value({x}) OVER ({win}) AS fv, "
        "last_value({x}) OVER ({win}) AS lv, "
        "nth_value({x}, 2) OVER ({win}) AS nv2, "
        "any({x}) OVER ({win}) AS any_x, "
        "anyLast({x}) OVER ({win}) AS anylast_x"
    )

    def nav_value_sql(table: str, expr: str, win: str) -> str:
        cols = ", ".join(
            part.format(x=expr, win=win)
            for part in nav_cols.split(", ")
        )
        return f"SELECT id, g, {cols} FROM {table} ORDER BY id"

    sliding_win = "PARTITION BY g ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"
    whole_win = (
        "PARTITION BY g ORDER BY id "
        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
    )
    empty_win = "PARTITION BY g ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING"

    tests.extend(
        [
            (
                "nav_values_nullable_int_sliding",
                nav_value_sql("p_nav", "nv", sliding_win),
            ),
            (
                "nav_values_string_sliding",
                nav_value_sql("p_nav", "s", sliding_win),
            ),
            (
                "nav_values_nullable_int_whole",
                nav_value_sql("p_nav", "nv", whole_win),
            ),
            (
                "nav_values_string_whole",
                nav_value_sql("p_nav", "s", whole_win),
            ),
            (
                "nav_values_nullable_int_empty",
                nav_value_sql("p_nav", "nv", empty_win),
            ),
            (
                "nav_values_string_empty",
                nav_value_sql("p_nav", "s", empty_win),
            ),
            (
                "nav_lag_lead_defaults",
                "SELECT id, g, "
                "lag(nv, 1, -99) OVER (PARTITION BY g ORDER BY id) AS l1, "
                "lead(nv, 1, -99) OVER (PARTITION BY g ORDER BY id) AS l2, "
                "lag(s, 1, 'zz') OVER (PARTITION BY g ORDER BY id) AS l3, "
                "lead(s, 1, 'zz') OVER (PARTITION BY g ORDER BY id) AS l4 "
                "FROM p_nav ORDER BY id",
            ),
            (
                "nav_lag_lead_null_defaults",
                "SELECT id, g, "
                "lag(nv, 1) OVER (PARTITION BY g ORDER BY id) AS l1, "
                "lead(nv, 1) OVER (PARTITION BY g ORDER BY id) AS l2, "
                "lagInFrame(nv, 1) OVER (PARTITION BY g ORDER BY id) AS l3, "
                "leadInFrame(nv, 1) OVER (PARTITION BY g ORDER BY id) AS l4, "
                "lag(s, 1, CAST(NULL AS Nullable(String))) "
                "OVER (PARTITION BY g ORDER BY id) AS l5 "
                "FROM p_nav ORDER BY id",
            ),
            (
                "nav_lag_lead_inframe_frames",
                "SELECT id, g, "
                "lagInFrame(nv, 1, -1) OVER (PARTITION BY g ORDER BY id "
                "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS l1, "
                "leadInFrame(nv, 2, -2) OVER (PARTITION BY g ORDER BY id "
                "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS l2, "
                "lagInFrame(s, 1, 'mm') OVER (PARTITION BY g ORDER BY id "
                "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS l3, "
                "leadInFrame(s, 2, 'nn') OVER (PARTITION BY g ORDER BY id "
                "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS l4 "
                "FROM p_nav ORDER BY id",
            ),
            (
                "nav_lag_lead_offset_zero",
                "SELECT id, g, "
                "lag(nv, 0) OVER (PARTITION BY g ORDER BY id) AS l1, "
                "lead(nv, 0) OVER (PARTITION BY g ORDER BY id) AS l2, "
                "lag(s, 0) OVER (PARTITION BY g ORDER BY id) AS l3, "
                "lead(s, 0) OVER (PARTITION BY g ORDER BY id) AS l4 "
                "FROM p_nav ORDER BY id",
            ),
            (
                "nav_lag_lead_max_signed_offset",
                "SELECT id, g, "
                "lag(nv, 9223372036854775807, -77) OVER (PARTITION BY g ORDER BY id) AS l1, "
                "lead(nv, 9223372036854775807, -88) OVER (PARTITION BY g ORDER BY id) AS l2, "
                "lagInFrame(nv, 9223372036854775807, -99) OVER (PARTITION BY g ORDER BY id) AS l3, "
                "leadInFrame(nv, 9223372036854775807, -111) OVER (PARTITION BY g ORDER BY id) AS l4, "
                "lag(s, 9223372036854775807, 'none') OVER (PARTITION BY g ORDER BY id) AS l5, "
                "lead(s, 9223372036854775807, 'none') OVER (PARTITION BY g ORDER BY id) AS l6, "
                "lagInFrame(s, 9223372036854775807, 'none') OVER (PARTITION BY g ORDER BY id) AS l7, "
                "leadInFrame(s, 9223372036854775807, 'none') OVER (PARTITION BY g ORDER BY id) AS l8 "
                "FROM p_nav ORDER BY id",
            ),
        ]
    )

    # ------------------------------------------------------------------
    # 5. Named WINDOW & Multi-Spec Sharing
    # ------------------------------------------------------------------
    tests.extend(
        [
            (
                "window_named_shared",
                "SELECT id, k, v, "
                "sum(v) OVER w AS s, avg(v) OVER w AS a, "
                "min(v) OVER w AS mn, max(v) OVER w AS mx, "
                "count() OVER w AS c, row_number() OVER w AS rn, "
                "rank() OVER w AS rk, dense_rank() OVER w AS dr, "
                "first_value(v) OVER w AS fv, last_value(v) OVER w AS lv "
                "FROM p_win WINDOW w AS (PARTITION BY k ORDER BY v) "
                "ORDER BY id",
            ),
            (
                "window_named_rows_frame",
                "SELECT id, k, v, "
                "sum(v) OVER w AS s, count() OVER w AS c, "
                "min(v) OVER w AS mn, max(v) OVER w AS mx "
                "FROM p_win WINDOW w AS (PARTITION BY k ORDER BY v "
                "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) ORDER BY id",
            ),
            (
                "window_inheritance",
                "SELECT id, k, v, "
                "sum(v) OVER w2 AS s, count() OVER w2 AS c, "
                "row_number() OVER w2 AS rn "
                "FROM p_win "
                "WINDOW w1 AS (PARTITION BY k), w2 AS (w1 ORDER BY v) "
                "ORDER BY id",
            ),
            (
                "window_inheritance_rows_frame",
                "SELECT id, k, v, "
                "sum(v) OVER w2 AS s, count() OVER w2 AS c, "
                "min(v) OVER w2 AS mn, max(v) OVER w2 AS mx "
                "FROM p_win "
                "WINDOW w1 AS (PARTITION BY k), "
                "w2 AS (w1 ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) "
                "ORDER BY id",
            ),
            (
                "window_multi_spec_share",
                "SELECT id, k, v, "
                "sum(v) OVER (PARTITION BY k ORDER BY id) AS s1, "
                "sum(v) OVER w AS s2, "
                "sum(v) OVER (PARTITION BY k ORDER BY v "
                "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS s3, "
                "count() OVER (PARTITION BY k) AS c1, "
                "count() OVER w AS c2 "
                "FROM p_win WINDOW w AS (PARTITION BY k ORDER BY v) "
                "ORDER BY id",
            ),
        ]
    )

    thread_sql = (
        "SELECT id, k, v, "
        "sum(v) OVER w AS s, avg(v) OVER w AS a, "
        "min(v) OVER w AS mn, max(v) OVER w AS mx, "
        "count() OVER w AS c, row_number() OVER w AS rn, "
        "rank() OVER w AS rk, dense_rank() OVER w AS dr, "
        "ntile(10) OVER w AS nt "
        "FROM p_thread WINDOW w AS (PARTITION BY k ORDER BY v, id) "
        "ORDER BY id SETTINGS max_threads = {threads}"
    )
    tests.append(("window_threads_1", thread_sql.format(threads=1)))
    tests.append(("window_threads_4", thread_sql.format(threads=4)))

    # ------------------------------------------------------------------
    # 6. First-Class QUALIFY
    # ------------------------------------------------------------------
    tests.extend(
        [
            (
                "qualify_select_alias",
                "SELECT id, k, v, "
                "row_number() OVER (PARTITION BY k ORDER BY v, id) AS rn "
                "FROM p_qual QUALIFY rn <= 2 ORDER BY k, v, id",
            ),
            (
                "qualify_unprojected_window",
                "SELECT id, k, v FROM p_qual "
                "QUALIFY row_number() OVER (PARTITION BY k ORDER BY v, id) = 1 "
                "ORDER BY id",
            ),
            (
                "qualify_inline_alias",
                "SELECT id, k, v FROM p_qual "
                "QUALIFY (count() OVER (PARTITION BY k) AS pc) = 4 "
                "ORDER BY id",
            ),
            (
                "qualify_named_window",
                "SELECT id, k, v FROM p_qual "
                "WINDOW w AS (PARTITION BY k ORDER BY v, id) "
                "QUALIFY row_number() OVER w = 1 ORDER BY id",
            ),
            (
                "qualify_group_by_having",
                "SELECT k, sum(v) AS sv, count() AS c FROM p_qual "
                "GROUP BY k HAVING sum(v) > 30 "
                "QUALIFY row_number() OVER (ORDER BY k) <= 1 ORDER BY k",
            ),
            (
                "qualify_no_window",
                "SELECT number FROM numbers(10) QUALIFY number > 5 ORDER BY number",
            ),
            (
                "qualify_inside_cte",
                "WITH c AS (SELECT id, k, v, "
                "row_number() OVER (PARTITION BY k ORDER BY v, id) AS rn "
                "FROM p_qual QUALIFY rn <= 2) "
                "SELECT id, k, v, rn FROM c ORDER BY k, v, id",
            ),
            (
                "qualify_outside_cte",
                "WITH c AS (SELECT id, k, v, "
                "row_number() OVER (PARTITION BY k ORDER BY v, id) AS rn "
                "FROM p_qual) "
                "SELECT id, k, v, rn FROM c QUALIFY rn = 1 ORDER BY id",
            ),
            (
                "qualify_inside_derived",
                "SELECT id, k, v FROM (SELECT id, k, v FROM p_qual "
                "QUALIFY row_number() OVER (PARTITION BY k ORDER BY v, id) <= 2) AS s "
                "ORDER BY id",
            ),
            (
                "qualify_outside_derived",
                "SELECT id, k, v FROM (SELECT id, k, v, "
                "row_number() OVER (PARTITION BY k ORDER BY v, id) AS rn "
                "FROM p_qual) AS s QUALIFY rn = 1 ORDER BY id",
            ),
            (
                "qualify_union_all",
                "SELECT id, k, v FROM ("
                "SELECT id, k, v FROM p_qual WHERE k = 1 "
                "QUALIFY row_number() OVER (PARTITION BY k ORDER BY v, id) <= 2 "
                "UNION ALL "
                "SELECT id, k, v FROM p_qual WHERE k = 2 "
                "QUALIFY row_number() OVER (PARTITION BY k ORDER BY v, id) <= 2"
                ") AS u ORDER BY k, v, id",
            ),
            (
                "qualify_distinct",
                "SELECT DISTINCT k, v FROM p_qual "
                "QUALIFY row_number() OVER (PARTITION BY k ORDER BY v, id) = 1 "
                "ORDER BY k, v",
            ),
            (
                "qualify_order_by",
                "SELECT id, k, v, "
                "row_number() OVER (PARTITION BY k ORDER BY v DESC, id) AS rn "
                "FROM p_qual QUALIFY rn <= 2 ORDER BY v DESC, id",
            ),
            (
                "qualify_limit_by",
                "SELECT id, k, v FROM p_qual "
                "QUALIFY row_number() OVER (PARTITION BY k ORDER BY v, id) <= 3 "
                "ORDER BY k, v, id LIMIT 2 BY k",
            ),
            (
                "qualify_limit",
                "SELECT id, k, v FROM p_qual "
                "QUALIFY row_number() OVER (PARTITION BY k ORDER BY v, id) <= 2 "
                "ORDER BY v DESC, id LIMIT 5",
            ),
            (
                "qualify_partition_key_predicate",
                "SELECT id, k, v FROM p_qual "
                "QUALIFY k = 1 AND row_number() OVER (PARTITION BY k ORDER BY v, id) = 1 "
                "ORDER BY id",
            ),
            (
                "qualify_non_partition_predicate",
                "SELECT id, k, v FROM p_qual "
                "QUALIFY v > 8 AND row_number() OVER (PARTITION BY k ORDER BY v, id) = 1 "
                "ORDER BY id",
            ),
            (
                "qualify_multi_window",
                "SELECT id, k, v FROM p_qual "
                "QUALIFY row_number() OVER (PARTITION BY k ORDER BY v, id) <= 2 "
                "AND rank() OVER (ORDER BY v DESC) <= 4 ORDER BY id",
            ),
            (
                "qualify_aggregate_window",
                "SELECT id, k, v FROM p_qual "
                "QUALIFY sum(v) OVER (PARTITION BY k ORDER BY v, id "
                "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) > 20 ORDER BY id",
            ),
        ]
    )

    return tests


# Huge UInt64 offset query: ClickHouse 27.1 rejects offsets above Int64 max
# (converted to -1), while BloodHouse supports the full UInt64 range.  The
# runner accepts either exact parity or verifies BloodHouse matches the
# equivalent ClickHouse max-signed-offset slice.
UINT64_MAX_OFFSET = "18446744073709551615"
INT64_MAX_OFFSET = "9223372036854775807"


def uint64_max_offset_sql() -> str:
    return (
        "SELECT id, g, "
        f"lag(nv, {UINT64_MAX_OFFSET}, -77) OVER (PARTITION BY g ORDER BY id) AS l1, "
        f"lead(nv, {UINT64_MAX_OFFSET}, -88) OVER (PARTITION BY g ORDER BY id) AS l2, "
        f"lagInFrame(nv, {UINT64_MAX_OFFSET}, -99) OVER (PARTITION BY g ORDER BY id) AS l3, "
        f"leadInFrame(nv, {UINT64_MAX_OFFSET}, -111) OVER (PARTITION BY g ORDER BY id) AS l4, "
        f"lag(s, {UINT64_MAX_OFFSET}, 'none') OVER (PARTITION BY g ORDER BY id) AS l5, "
        f"lead(s, {UINT64_MAX_OFFSET}, 'none') OVER (PARTITION BY g ORDER BY id) AS l6, "
        f"lagInFrame(s, {UINT64_MAX_OFFSET}, 'none') OVER (PARTITION BY g ORDER BY id) AS l7, "
        f"leadInFrame(s, {UINT64_MAX_OFFSET}, 'none') OVER (PARTITION BY g ORDER BY id) AS l8 "
        "FROM p_nav ORDER BY id"
    )


def signed_max_offset_sql() -> str:
    return uint64_max_offset_sql().replace(UINT64_MAX_OFFSET, INT64_MAX_OFFSET)


def explain_smoke_tests() -> list[tuple[str, str, list[str]]]:
    query = (
        "SELECT id, k, v, "
        "row_number() OVER (PARTITION BY k ORDER BY v) AS rn "
        "FROM p_qual QUALIFY rn = 1"
    )
    return [
        ("explain_ast_qualify", f"EXPLAIN AST {query}", ["QualifyClause"]),
        ("explain_syntax_qualify", f"EXPLAIN SYNTAX {query}", ["QUALIFY"]),
        (
            "explain_query_tree_qualify",
            f"EXPLAIN QUERY TREE {query}",
            ["QUALIFY"],
        ),
        (
            "explain_plan_qualify",
            f"EXPLAIN PLAN header = 1, actions = 1 {query}",
            ["Filter (QUALIFY)", "Window"],
        ),
        (
            "explain_pipeline_qualify",
            f"EXPLAIN PIPELINE {query}",
            ["FilterTransform", "WindowTransform"],
        ),
    ]


# ---------------------------------------------------------------------------
# Benchmark data & queries
# ---------------------------------------------------------------------------


def build_bench_setup(table: str, rows: int) -> list[tuple[str, str]]:
    return [
        (
            f"{table} create",
            f"CREATE TABLE {table} "
            "(id UInt64, k UInt64, v Int64, rv Int64, f Float64) "
            "ENGINE = MergeTree() ORDER BY id",
        ),
        (
            f"{table} rows",
            f"INSERT INTO {table} SELECT number, number % 1000, "
            "toInt64(number % 100003) - 50001, "
            "toInt64(intDiv(number, 1000)), "
            "toFloat64(toInt64(number % 1009) - 504) / 8.0 "
            f"FROM numbers({rows})",
        ),
    ]


def bench_rows_sql(table: str) -> str:
    inner = (
        "SELECT id, k, "
        "sum(v) OVER w AS ws, "
        "avg(v) OVER w AS wa, "
        "min(v) OVER w AS wmin, "
        "max(v) OVER w AS wmax, "
        "count() OVER w AS wcnt, "
        "count(v) OVER w AS wvcnt, "
        "row_number() OVER w AS rn, "
        "rank() OVER w AS rk, "
        "dense_rank() OVER w AS dr, "
        "ntile(10) OVER w AS nt, "
        "lag(v) OVER w AS lg, "
        "lead(v) OVER w AS ld, "
        "first_value(v) OVER w AS fv, "
        "last_value(v) OVER w AS lv, "
        "nth_value(v, 3) OVER w AS nv "
        f"FROM {table} "
        "WINDOW w AS (PARTITION BY k ORDER BY id "
        "ROWS BETWEEN 50 PRECEDING AND 50 FOLLOWING) "
        "QUALIFY nt <= 5"
    )
    return (
        "SELECT count() AS cnt, "
        "sum(ws) AS ws_sum, "
        "sum(toInt64(round(wa, 6) * 1000000.0)) AS wa_scaled_sum, "
        "min(wmin) AS wmin_min, max(wmax) AS wmax_max, "
        "sum(wcnt) AS wcnt_sum, sum(wvcnt) AS wvcnt_sum, "
        "sum(rn) AS rn_sum, min(rn) AS rn_min, max(rn) AS rn_max, "
        "sum(rk) AS rk_sum, sum(dr) AS dr_sum, sum(nt) AS nt_sum, "
        "sum(lg) AS lg_sum, sum(ld) AS ld_sum, "
        "sum(fv) AS fv_sum, sum(lv) AS lv_sum, sum(nv) AS nv_sum "
        f"FROM ({inner})"
    )


def bench_range_sql(table: str) -> str:
    inner = (
        "SELECT id, k, "
        "sum(rv) OVER w AS rs, "
        "min(rv) OVER w AS rmin, "
        "max(rv) OVER w AS rmax, "
        "count() OVER w AS rcnt, "
        "count(rv) OVER w AS rvcnt "
        f"FROM {table} "
        "WINDOW w AS (PARTITION BY k ORDER BY rv "
        "RANGE BETWEEN 100 PRECEDING AND 100 FOLLOWING)"
    )
    return (
        "SELECT count() AS cnt, "
        "sum(rs) AS rs_sum, "
        "min(rmin) AS rmin_min, max(rmax) AS rmax_max, "
        "sum(rcnt) AS rcnt_sum, sum(rvcnt) AS rvcnt_sum, "
        "min(rcnt) AS rcnt_min, max(rcnt) AS rcnt_max "
        f"FROM ({inner})"
    )


def bench_float_sql(table: str) -> str:
    inner = (
        "SELECT id, k, "
        "sum(f) OVER w AS fs, "
        "avg(f) OVER w AS fa, "
        "min(f) OVER w AS fmin, "
        "max(f) OVER w AS fmax, "
        "count(f) OVER w AS fcnt "
        f"FROM {table} "
        "WINDOW w AS (PARTITION BY k ORDER BY id "
        "ROWS BETWEEN 20 PRECEDING AND 20 FOLLOWING)"
    )
    return (
        "SELECT count() AS cnt, "
        "sum(fs) AS fs_sum, "
        "sum(toInt64(round(fa, 6) * 1000000.0)) AS fa_scaled_sum, "
        "min(fmin) AS fmin_min, max(fmax) AS fmax_max, "
        "sum(fcnt) AS fcnt_sum, min(fcnt) AS fcnt_min, max(fcnt) AS fcnt_max "
        f"FROM ({inner})"
    )


BENCH_QUERIES = (
    ("rows_sliding_window", bench_rows_sql),
    ("range_sliding_window", bench_range_sql),
    ("float_sliding_window", bench_float_sql),
)


# ---------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------


@dataclass
class QueryOutcome:
    name: str
    sql: str
    bh: RunResult
    ch: RunResult
    problems: list[str]
    expected: bytes = b""
    actual: bytes = b""
    smoke: bool = False
    note: str = ""

    @property
    def ok(self) -> bool:
        return not self.problems


class SetupError(RuntimeError):
    pass


class Harness:
    def __init__(
        self,
        bh: str,
        ch: str,
        workdir: str,
        timeout: float,
        bench_timeout: float,
    ) -> None:
        self.bh = os.path.abspath(bh)
        self.ch = os.path.abspath(ch)
        self.workdir = workdir
        self.bh_state = os.path.join(workdir, "bh_state")
        self.ch_state = os.path.join(workdir, "ch_state")
        self.timeout = timeout
        self.bench_timeout = bench_timeout
        for path in (self.bh_state, self.ch_state):
            os.makedirs(path, exist_ok=True)

    def bh_cmd(self, sql: str) -> list[str]:
        return [
            self.bh,
            "--path",
            self.bh_state,
            "--max-memory-usage",
            str(MEMORY_CAP_BYTES),
            "-q",
            sql,
        ]

    def ch_cmd(self, sql: str) -> list[str]:
        return [self.ch, "local", "--path", self.ch_state, "-q", sql]

    # -- setup --------------------------------------------------------------

    def run_setup(self, label: str, statements: list[tuple[str, str]]) -> None:
        for binary_name, cmd_fn in (
            ("bloodhouse", self.bh_cmd),
            ("clickhouse", self.ch_cmd),
        ):
            for stmt_label, sql in statements:
                res = run_measured(cmd_fn(sql), timeout=self.bench_timeout)
                if binary_name == "bloodhouse" and self.has_oom(res):
                    raise SetupError(
                        f"{label} setup [{stmt_label}] OOM on bloodhouse: "
                        f"{self.stderr_snippet(res)}"
                    )
                if not res.ok:
                    raise SetupError(
                        f"{label} setup [{stmt_label}] failed on "
                        f"{binary_name} ({res.status}, rc={res.returncode}): "
                        f"{self.stderr_snippet(res)}\n"
                        f"  cmd: {shlex.join(res.cmd)}"
                    )
        print(
            f"[SETUP] {label}: {len(statements)} statements loaded into both engines"
        )

    # -- diagnostics helpers ------------------------------------------------

    @staticmethod
    def has_oom(res: RunResult) -> bool:
        low = res.stderr.lower()
        return any(marker in low for marker in OOM_MARKERS)

    @staticmethod
    def stderr_snippet(res: RunResult, limit: int = 1200) -> str:
        text = res.stderr.strip()
        if not text:
            return "(empty stderr)"
        if len(text) > limit:
            return text[:limit] + "\n... (truncated)"
        return text

    @staticmethod
    def diff_snippet(expected: bytes, actual: bytes, max_lines: int = 60) -> str:
        exp_lines = expected.decode("utf-8", "replace").splitlines(keepends=True)
        act_lines = actual.decode("utf-8", "replace").splitlines(keepends=True)
        diff = list(
            difflib.unified_diff(
                exp_lines,
                act_lines,
                fromfile="clickhouse-27.1",
                tofile="bloodhouse",
                n=3,
            )
        )
        if not diff:
            return (
                "outputs differ only in bytes/newline details: "
                f"CH={len(expected)} bytes, BH={len(actual)} bytes; "
                f"CH tail={expected[-120:]!r}, BH tail={actual[-120:]!r}"
            )
        if len(diff) > max_lines:
            return (
                "".join(diff[:max_lines])
                + f"\n... ({len(diff) - max_lines} more diff lines)"
            )
        return "".join(diff)

    def _common_bh_problems(
        self, bh: RunResult, *, run_oom_check: bool = True
    ) -> list[str]:
        problems: list[str] = []
        if bh.status == "timeout":
            problems.append(f"BH timeout: {bh.detail}")
        elif bh.status == "exec_error":
            problems.append(f"BH could not execute: {bh.detail}")
        elif bh.returncode != 0:
            problems.append(
                f"BH failed (rc={bh.returncode}): {self.stderr_snippet(bh)}"
            )
        if run_oom_check and self.has_oom(bh):
            problems.append(
                f"BH OOM/memory-limit marker detected: {self.stderr_snippet(bh)}"
            )
        return problems

    def _common_ch_problems(self, ch: RunResult) -> list[str]:
        problems: list[str] = []
        if ch.status == "timeout":
            problems.append(f"CH timeout: {ch.detail}")
        elif ch.status == "exec_error":
            problems.append(f"CH could not execute: {ch.detail}")
        elif ch.returncode != 0:
            problems.append(
                f"CH failed (rc={ch.returncode}): {self.stderr_snippet(ch)}"
            )
        return problems

    # -- one differential query --------------------------------------------

    def run_pair(
        self,
        name: str,
        sql: str,
        *,
        timeout: float,
        ch_sql: Optional[str] = None,
    ) -> QueryOutcome:
        bh = run_measured(self.bh_cmd(sql), timeout=timeout)
        ch = run_measured(
            self.ch_cmd(ch_sql if ch_sql is not None else sql),
            timeout=timeout,
        )

        problems: list[str] = []
        problems.extend(self._common_bh_problems(bh))
        problems.extend(self._common_ch_problems(ch))

        if bh.returncode == 0 and ch.returncode == 0:
            if bh.stdout != ch.stdout:
                problems.append(
                    "output mismatch (expected ClickHouse 27.1, got BloodHouse):\n"
                    + self.diff_snippet(ch.stdout, bh.stdout)
                )

        return QueryOutcome(
            name=name,
            sql=sql,
            bh=bh,
            ch=ch,
            problems=problems,
            expected=ch.stdout,
            actual=bh.stdout,
        )

    def run_explain_smoke(
        self,
        name: str,
        sql: str,
        required_markers: list[str],
        *,
        timeout: float,
    ) -> QueryOutcome:
        bh = run_measured(self.bh_cmd(sql), timeout=timeout)
        problems = self._common_bh_problems(bh)
        combined = (bh.stdout + bh.stderr.encode("utf-8", "replace")).decode(
            "utf-8", "replace"
        )
        if bh.returncode == 0:
            for marker in required_markers:
                if marker not in combined:
                    problems.append(
                        f"EXPLAIN smoke output missing marker {marker!r}; "
                        f"output preview:\n{combined[:1200]}"
                    )
        return QueryOutcome(
            name=name,
            sql=sql,
            bh=bh,
            ch=RunResult(
                status="skipped",
                returncode=None,
                stdout=b"",
                stderr="",
                ms=0.0,
                peak_rss_kb=0,
                cmd=[],
                detail="explain smoke check (BloodHouse only)",
            ),
            problems=problems,
            smoke=True,
            expected=b"",
            actual=bh.stdout,
        )

    def run_uint64_max_offset_check(
        self, name: str, sql: str, *, timeout: float
    ) -> QueryOutcome:
        bh = run_measured(self.bh_cmd(sql), timeout=timeout)
        ch = run_measured(self.ch_cmd(sql), timeout=timeout)
        problems = self._common_bh_problems(bh)
        note = ""

        if ch.ok:
            if bh.returncode == 0 and bh.stdout != ch.stdout:
                problems.append(
                    "output mismatch (expected ClickHouse 27.1, got BloodHouse):\n"
                    + self.diff_snippet(ch.stdout, bh.stdout)
                )
            return QueryOutcome(
                name=name,
                sql=sql,
                bh=bh,
                ch=ch,
                problems=problems,
                expected=ch.stdout,
                actual=bh.stdout,
            )

        ch_low = ch.stderr.lower()
        ch_rejects_as_negative = (
            "offset for function" in ch_low
            and "9223372036854775807" in ch.stderr
            and "bad_arguments" in ch_low
        )
        if not ch_rejects_as_negative:
            problems.extend(self._common_ch_problems(ch))
            return QueryOutcome(
                name=name,
                sql=sql,
                bh=bh,
                ch=ch,
                problems=problems,
                expected=ch.stdout,
                actual=bh.stdout,
            )

        # ClickHouse 27.1 casts UInt64 offsets to signed Int64 and rejects
        # values > 2^63-1.  Verify BloodHouse's full-UInt64 behaviour against
        # ClickHouse's own Int64-max-offset result (all rows fall back to the
        # explicit default), so any BloodHouse regression still fails.
        note = (
            "ClickHouse 27.1 rejects UInt64 offset 18446744073709551615 "
            "(signed -1); verified BloodHouse output equals ClickHouse's "
            "Int64-max offset defaults"
        )
        ref = run_measured(self.ch_cmd(signed_max_offset_sql()), timeout=timeout)
        if not ref.ok:
            problems.append(
                "CH signed-max offset reference query failed: "
                + self.stderr_snippet(ref)
            )
        elif bh.returncode == 0 and bh.stdout != ref.stdout:
            problems.append(
                "BloodHouse UInt64-max offset output differs from ClickHouse "
                "signed-max offset defaults:\n"
                + self.diff_snippet(ref.stdout, bh.stdout)
            )
        return QueryOutcome(
            name=name,
            sql=sql,
            bh=bh,
            ch=ch,
            problems=problems,
            expected=ref.stdout,
            actual=bh.stdout,
            note=note,
        )


# ---------------------------------------------------------------------------
# Reporting & JSON helpers
# ---------------------------------------------------------------------------


def print_outcome(outcome: QueryOutcome, colors: Colors) -> None:
    status = (
        colors.green("PASS") if outcome.ok else colors.red("FAIL")
    )
    if outcome.smoke:
        print(
            f"[{status}] {outcome.name:<44} "
            f"bh={outcome.bh.ms:9.1f}ms  ch=  skipped"
        )
    else:
        print(
            f"[{status}] {outcome.name:<44} "
            f"bh={outcome.bh.ms:9.1f}ms  ch={outcome.ch.ms:9.1f}ms"
        )
    if outcome.note:
        print(f"    {colors.dim('note: ' + outcome.note)}")
    if outcome.problems:
        for problem in outcome.problems:
            indented = problem.replace("\n", "\n    ")
            print(f"    {colors.red(indented)}")


def rss_mib(kb: int) -> str:
    return f"{kb / 1024.0:.1f}"


def rss_mib_value(kb: int) -> float:
    return round(kb / 1024.0, 3)


def outcome_to_json(outcome: QueryOutcome) -> dict[str, Any]:
    return {
        "name": outcome.name,
        "sql": outcome.sql,
        "ok": outcome.ok,
        "smoke": outcome.smoke,
        "note": outcome.note,
        "bh_ms": outcome.bh.ms,
        "ch_ms": outcome.ch.ms,
        "bh_peak_rss_kb": outcome.bh.peak_rss_kb,
        "ch_peak_rss_kb": outcome.ch.peak_rss_kb,
        "bh_status": outcome.bh.status,
        "ch_status": outcome.ch.status,
        "bh_returncode": outcome.bh.returncode,
        "ch_returncode": outcome.ch.returncode,
        "problems": outcome.problems,
    }


def bench_outcome_to_json(
    scale: int, name: str, outcome: QueryOutcome
) -> dict[str, Any]:
    ratio = None
    if outcome.ch.ms > 0:
        ratio = round(outcome.bh.ms / outcome.ch.ms, 4)
    return {
        "scale": scale,
        "name": name,
        "sql": outcome.sql,
        "ok": outcome.ok,
        "bh_ms": outcome.bh.ms,
        "ch_ms": outcome.ch.ms,
        "bh_over_ch_ratio": ratio,
        "bh_peak_rss_mib": rss_mib_value(outcome.bh.peak_rss_kb),
        "ch_peak_rss_mib": rss_mib_value(outcome.ch.peak_rss_kb),
        "bh_peak_rss_kb": outcome.bh.peak_rss_kb,
        "ch_peak_rss_kb": outcome.ch.peak_rss_kb,
        "bh_status": outcome.bh.status,
        "ch_status": outcome.ch.status,
        "bh_returncode": outcome.bh.returncode,
        "ch_returncode": outcome.ch.returncode,
        "expected": outcome.expected.decode("utf-8", "replace"),
        "actual": outcome.actual.decode("utf-8", "replace"),
        "problems": outcome.problems,
    }


def write_json_report(path: Optional[str], report: dict[str, Any]) -> None:
    if not path:
        return
    abs_path = os.path.abspath(path)
    parent = os.path.dirname(abs_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(abs_path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2, sort_keys=True)
        fh.write("\n")


# ---------------------------------------------------------------------------
# CLI & main
# ---------------------------------------------------------------------------


def resolve_executable(path: str, label: str) -> str:
    candidates: list[str] = []
    if os.path.isabs(path):
        candidates.append(path)
    else:
        candidates.append(os.path.abspath(path))
        candidates.append(os.path.join(REPO_ROOT, path))
    for candidate in candidates:
        abs_path = os.path.abspath(candidate)
        if os.path.isfile(abs_path):
            if not os.access(abs_path, os.X_OK):
                raise SystemExit(
                    f"error: {label} binary is not executable: {path}"
                )
            return abs_path
    raise SystemExit(f"error: {label} binary not found: {path}")


def parse_scales(raw: Optional[str], quick: bool) -> list[int]:
    if raw is None:
        return list(QUICK_SCALES if quick else FULL_SCALES)
    parts = [part.strip() for part in raw.split(",") if part.strip()]
    if not parts:
        raise SystemExit("error: --scale must be a comma-separated list of row counts")
    scales: list[int] = []
    for part in parts:
        cleaned = part.replace("_", "")
        try:
            value = int(cleaned)
        except ValueError:
            raise SystemExit(
                f"error: invalid --scale row count {part!r} (expected positive integer)"
            )
        if value <= 0:
            raise SystemExit(
                f"error: invalid --scale row count {part!r} (must be > 0)"
            )
        scales.append(value)
    if len(set(scales)) != len(scales):
        raise SystemExit("error: --scale row counts must be distinct")
    return sorted(scales)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Phase 16 ClickHouse 27.1 differential parity and multi-million-row "
            "O(N) WINDOW/QUALIFY benchmark for bloodhouse-local."
        )
    )
    p.add_argument(
        "--bh-bin",
        default="dist/bloodhouse-local",
        help="BloodHouse binary path (default: dist/bloodhouse-local relative to repo root)",
    )
    p.add_argument(
        "--ch-bin",
        default="oracle/bin/clickhouse",
        help=(
            "ClickHouse 27.1 binary path (default: oracle/bin/clickhouse relative "
            "to repo root; invoked as '<ch> local --path <tmp> -q <sql>')"
        ),
    )
    p.add_argument(
        "--quick",
        action="store_true",
        help=(
            "Run reduced 50K/100K/200K-row benchmark scales instead of full "
            "500K/1M/2M rows (O(N) ratio not enforced)"
        ),
    )
    p.add_argument(
        "--scale",
        default=None,
        metavar="N[,N...]",
        help=(
            "Override benchmark row counts as comma-separated integers "
            "(default full: 500000,1000000,2000000; quick: 50000,100000,200000)"
        ),
    )
    p.add_argument(
        "--json-out",
        default=None,
        metavar="PATH",
        help="Write structured JSON results report to PATH",
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="Timeout seconds for parity queries (default: 120)",
    )
    p.add_argument(
        "--bench-timeout",
        type=float,
        default=600.0,
        help="Timeout seconds for setup and scale benchmark queries (default: 600)",
    )
    p.add_argument(
        "--workdir",
        default=None,
        help="Optional working directory for temp engine state (must be new/empty)",
    )
    p.add_argument(
        "--keep-temp",
        action="store_true",
        help="Keep temp directory after run for inspection",
    )
    p.add_argument(
        "--no-color",
        action="store_true",
        help="Disable ANSI color output",
    )
    return p


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    colors = Colors(
        enabled=(
            not args.no_color
            and sys.stdout.isatty()
            and "NO_COLOR" not in os.environ
        )
    )

    try:
        bh = resolve_executable(args.bh_bin, "bloodhouse")
        ch = resolve_executable(args.ch_bin, "clickhouse")
        scales = parse_scales(args.scale, args.quick)
    except SystemExit as exc:
        print(str(exc), file=sys.stderr)
        return 1

    if args.workdir:
        workdir = os.path.abspath(args.workdir)
        if os.path.exists(workdir) and os.listdir(workdir):
            print(
                f"error: --workdir must be new or empty: {workdir}",
                file=sys.stderr,
            )
            return 1
        os.makedirs(workdir, exist_ok=True)
    else:
        tmp_parent = "/tmp/opencode" if os.path.isdir("/tmp/opencode") else None
        workdir = tempfile.mkdtemp(prefix="phase16_parity_", dir=tmp_parent)

    mode = "quick" if args.quick else "full"
    print(colors.bold(f"Phase 16 parity/window benchmark mode={mode}"))
    print(f"  BloodHouse : {bh}")
    print(f"  ClickHouse : {ch}")
    print(f"  Temp work  : {workdir}")
    print(
        "  Config     : "
        f"scales={','.join(f'{s:,}' for s in scales)}, "
        f"partitions=1000, max_memory_usage={MEMORY_CAP_BYTES}, "
        f"max_scale_ratio={MAX_SCALE_RATIO}"
    )

    harness = Harness(
        bh,
        ch,
        workdir,
        timeout=args.timeout,
        bench_timeout=args.bench_timeout,
    )

    failures: list[str] = []
    report: dict[str, Any] = {
        "phase": 16,
        "mode": mode,
        "clickhouse_version_target": "27.1.1.1793",
        "bh_bin": bh,
        "ch_bin": ch,
        "workdir": workdir,
        "scales": scales,
        "partitions": 1000,
        "max_scale_ratio": MAX_SCALE_RATIO,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "parity": {
            "total": 0,
            "passed": 0,
            "queries": [],
            "explain_smoke": [],
        },
        "benchmarks": [],
        "scaling_checks": [],
        "failures": failures,
        "ok": False,
    }

    try:
        # ------------------------------------------------------------------
        # 1. Small parity suite
        # ------------------------------------------------------------------
        print(colors.bold("\n== Phase 16 ClickHouse 27.1 parity suite =="))
        parity_setup_ok = True
        try:
            harness.run_setup("parity tables", SMALL_SETUP_SQL)
        except SetupError as exc:
            print(colors.red(f"FAIL setup: {exc}"), file=sys.stderr)
            failures.append("parity_setup")
            parity_setup_ok = False

        parity_outcomes: list[QueryOutcome] = []
        if parity_setup_ok:
            tests = parity_tests()
            passed = 0
            for name, sql in tests:
                outcome = harness.run_pair(name, sql, timeout=args.timeout)
                parity_outcomes.append(outcome)
                print_outcome(outcome, colors)
                if outcome.ok:
                    passed += 1
                else:
                    failures.append(f"parity:{name}")

            huge_sql = uint64_max_offset_sql()
            huge_outcome = harness.run_uint64_max_offset_check(
                "nav_lag_lead_uint64_max_offset",
                huge_sql,
                timeout=args.timeout,
            )
            parity_outcomes.append(huge_outcome)
            print_outcome(huge_outcome, colors)
            if huge_outcome.ok:
                passed += 1
            else:
                failures.append("parity:nav_lag_lead_uint64_max_offset")

            report["parity"]["total"] = len(tests) + 1
            report["parity"]["passed"] = passed
            report["parity"]["queries"] = [
                outcome_to_json(o) for o in parity_outcomes
            ]
            print(
                f"Parity summary: {colors.green(str(passed)) if passed == len(tests) + 1 else colors.red(str(passed))}"
                f"/{len(tests) + 1} passed"
            )

            # Multi-thread determinism: BH max_threads=1 output must equal
            # max_threads=4 output (and both must already match ClickHouse).
            by_name = {o.name: o for o in parity_outcomes}
            t1 = by_name.get("window_threads_1")
            t4 = by_name.get("window_threads_4")
            if t1 is not None and t4 is not None:
                if t1.ok and t4.ok and t1.actual != t4.actual:
                    print(
                        colors.red(
                            "FAIL multi-thread determinism: BH max_threads=1 "
                            "and max_threads=4 outputs differ"
                        )
                    )
                    failures.append("parity:window_threads_determinism")
                elif t1.ok and t4.ok:
                    print(
                        colors.green(
                            "PASS multi-thread determinism: max_threads=1 and "
                            "max_threads=4 outputs are byte-identical"
                        )
                    )

        # ------------------------------------------------------------------
        # 2. Multi-million-row O(N) window benchmark (per scale)
        # ------------------------------------------------------------------
        print(colors.bold("\n== Multi-million-row O(N) window scalability benchmark =="))
        print(
            f"{'scale':>10} {'benchmark':<22} {'status':<7} {'BH ms':>10} "
            f"{'CH ms':>10} {'BH/CH':>8} {'BH RSS MiB':>11} {'CH RSS MiB':>11}"
        )
        bench_outcomes: dict[int, dict[str, QueryOutcome]] = {}
        for idx, scale in enumerate(scales):
            table = f"b16_bench_{idx}"
            try:
                harness.run_setup(
                    f"benchmark {scale:,} rows",
                    build_bench_setup(table, scale),
                )
            except SetupError as exc:
                print(colors.red(f"FAIL benchmark setup: {exc}"), file=sys.stderr)
                failures.append(f"bench_setup:{scale}")
                continue

            per_query: dict[str, QueryOutcome] = {}
            for name, builder in BENCH_QUERIES:
                sql = builder(table)
                outcome = harness.run_pair(
                    f"{name}@{scale}", sql, timeout=args.bench_timeout
                )
                per_query[name] = outcome
                bench_outcomes.setdefault(scale, {})[name] = outcome
                status = colors.green("PASS") if outcome.ok else colors.red("FAIL")
                ratio_text = (
                    f"{outcome.bh.ms / outcome.ch.ms:.2f}x"
                    if outcome.ch.ms > 0
                    else "-"
                )
                print(
                    f"{scale:>10,} {name:<22} {status:<7} "
                    f"{outcome.bh.ms:10.1f} {outcome.ch.ms:10.1f} "
                    f"{ratio_text:>8} "
                    f"{rss_mib(outcome.bh.peak_rss_kb):>11} "
                    f"{rss_mib(outcome.ch.peak_rss_kb):>11}"
                )
                if outcome.problems:
                    for problem in outcome.problems:
                        print(
                            "    "
                            + colors.red(problem.replace("\n", "\n    "))
                        )
                    failures.append(f"bench:{name}@{scale}")
                report["benchmarks"].append(
                    bench_outcome_to_json(scale, name, outcome)
                )

        # ------------------------------------------------------------------
        # 3. O(N) linearity assertion on largest two scales (full mode)
        # ------------------------------------------------------------------
        print(colors.bold("\n== O(N) linear scaling checks =="))
        sorted_scales = sorted(bench_outcomes.keys())
        if len(sorted_scales) >= 2:
            n_small = sorted_scales[-2]
            n_large = sorted_scales[-1]
            for name, _builder in BENCH_QUERIES:
                small_out = bench_outcomes[n_small].get(name)
                large_out = bench_outcomes[n_large].get(name)
                if small_out is None or large_out is None:
                    continue
                if not (small_out.ok and large_out.ok):
                    continue
                t_n = small_out.bh.ms
                t_2n = large_out.bh.ms
                ratio = (t_2n / t_n) if t_n > 0 else float("inf")
                within = ratio < MAX_SCALE_RATIO
                enforced = not args.quick
                check_ok = within if enforced else True
                check = {
                    "name": name,
                    "t_n_scale": n_small,
                    "t_2n_scale": n_large,
                    "t_n_bh_ms": t_n,
                    "t_2n_bh_ms": t_2n,
                    "ratio": round(ratio, 4),
                    "limit": MAX_SCALE_RATIO,
                    "within_limit": within,
                    "enforced": enforced,
                    "ok": check_ok,
                }
                report["scaling_checks"].append(check)
                tag = (
                    colors.green("PASS")
                    if check_ok
                    else colors.red("FAIL")
                )
                mode_note = "" if enforced else colors.dim(" (quick: informational)")
                print(
                    f"[{tag}] {name:<22} "
                    f"T({n_small:,})={t_n:8.1f}ms -> "
                    f"T({n_large:,})={t_2n:8.1f}ms  "
                    f"ratio={ratio:.3f}x (< {MAX_SCALE_RATIO:.1f}x)"
                    f"{mode_note}"
                )
                if enforced and not within:
                    failures.append(f"scaling:{name}")
        else:
            print("(skipped: need at least two benchmark scales)")

        report["ok"] = not failures
    finally:
        if args.keep_temp:
            print(f"\nKept temp workdir: {workdir}")
        else:
            shutil.rmtree(workdir, ignore_errors=True)

    write_json_report(args.json_out, report)
    if args.json_out:
        print(f"JSON report written to {os.path.abspath(args.json_out)}")

    print(colors.bold("\n== Final result =="))
    if failures:
        print(
            colors.red(
                f"FAILED: {len(failures)} issue(s): {', '.join(failures)}"
            )
        )
        return 1
    print(
        colors.green(
            "ALL PASSED: parity suite, QUALIFY/EXPLAIN smoke checks, "
            "multi-million-row window benchmark, and O(N) linear scaling"
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
