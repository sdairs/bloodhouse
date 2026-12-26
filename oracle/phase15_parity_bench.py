#!/usr/bin/env python3
"""Phase 15 differential parity & scale benchmark against ClickHouse 27.1.

Validates the complete Phase 15 surface by running identical SQL against
``bloodhouse-local`` and ``clickhouse local``:

* Full JOIN parity: INNER / LEFT / RIGHT / FULL / CROSS, LEFT/RIGHT SEMI and
  ANTI, ANY/ALL strictness, ON/USING, ``join_use_nulls = 0|1``, residual
  predicates, and ``IS [NOT] DISTINCT FROM``.
* ``ASOF JOIN`` and ``LEFT ASOF JOIN`` with ``>=``, ``>``, ``<=``, ``<`` and
  ``USING``.
* ``IN (SELECT ...)`` / ``NOT IN (SELECT ...)`` for scalar, nullable and tuple
  keys.
* ``EXISTS (SELECT ...)`` / ``NOT EXISTS (SELECT ...)`` uncorrelated and
  correlated.
* Three- and four-table star-schema joins.
* Multi-million-row star-schema joins (default: 2M fact rows x 200K dim1 x
  50K dim2) including a forced Grace Hash Join spill via
  ``SETTINGS max_bytes_in_join = 4194304`` under
  ``--max-memory-usage 3221225472``, checking exact output parity, zero OOM,
  and zero leaked files in a dedicated temporary ``--spill-dir``.
* Linear ``IN (SELECT ...)`` scaling (default: 200_000 outer rows IN
  100_000 subquery rows), verifying exact parity and sub-second BloodHouse
  execution.

The default mode runs the full 2M-row benchmark. ``--quick`` runs the same
checks on reduced data sizes for fast local sanity runs. Exit status is 0 iff
every parity check, spill check, and scale check passes; otherwise 1 with clear
diffs/diagnostics.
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
from typing import Any, Optional


MEMORY_CAP_BYTES = 3_221_225_472  # 3 GiB
FULL_JOIN_SPILL_BUDGET = 4_194_304  # 4 MiB
QUICK_JOIN_SPILL_BUDGET = 16_384

FULL_STAR = {
    "fact": 2_000_000,
    "dim1": 200_000,
    "dim2": 50_000,
    "dim3": 50,
}
QUICK_STAR = {
    "fact": 20_000,
    "dim1": 2_000,
    "dim2": 500,
    "dim3": 50,
}
FULL_IN = (200_000, 100_000)
QUICK_IN = (20_000, 10_000)

OOM_MARKERS = (
    "memory limit exceeded",
    "memory_limit_exceeded",
    "out of memory",
    "cannot allocate memory",
    "alloc error",
    "oom",
)


def ascii_lower(text: str) -> str:
    return text.lower()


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
# Test data
# ---------------------------------------------------------------------------

SMALL_SETUP_SQL: list[tuple[str, str]] = [
    (
        "p_l",
        "CREATE TABLE p_l (id UInt64, k UInt64, lim UInt64, tag String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_l rows",
        "INSERT INTO p_l VALUES "
        "(1, 1, 5, 'a'), (2, 1, 15, 'b'), (3, 2, 10, 'c'), "
        "(4, 3, 20, 'd'), (5, 4, 0, 'e'), (6, 2, 25, 'f')",
    ),
    (
        "p_r",
        "CREATE TABLE p_r (id UInt64, k UInt64, lim UInt64, w String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_r rows",
        "INSERT INTO p_r VALUES "
        "(11, 1, 10, 'x'), (12, 1, 20, 'x'), (13, 2, 5, 'y'), "
        "(14, 5, 15, 'z'), (15, 1, 30, 'q')",
    ),
    (
        "p_nl",
        "CREATE TABLE p_nl (id UInt64, k UInt64, tag String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_nl rows",
        "INSERT INTO p_nl VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 9, 'c')",
    ),
    (
        "p_nr",
        "CREATE TABLE p_nr (id UInt64, k UInt64, w String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_nr rows",
        "INSERT INTO p_nr VALUES (10, 1, 'x'), (20, 5, 'y')",
    ),
    (
        "p_any_l",
        "CREATE TABLE p_any_l (id UInt64, k UInt64, tag String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_any_l rows",
        "INSERT INTO p_any_l VALUES "
        "(1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c'), (4, 1, 'd')",
    ),
    (
        "p_any_r",
        "CREATE TABLE p_any_r (id UInt64, k UInt64, w String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_any_r rows",
        "INSERT INTO p_any_r VALUES "
        "(11, 1, 'x'), (12, 1, 'x'), (13, 1, 'x'), "
        "(14, 2, 'y'), (15, 2, 'y'), (16, 4, 'z')",
    ),
    (
        "p_dist",
        "CREATE TABLE p_dist (id UInt64, a Nullable(Int64), b Nullable(Int64)) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_dist rows",
        "INSERT INTO p_dist VALUES "
        "(1, 1, 1), (2, 1, 2), (3, NULL, NULL), (4, NULL, 5), (5, 0, NULL)",
    ),
    (
        "p_u1",
        "CREATE TABLE p_u1 (k1 UInt64, k2 String, v String) "
        "ENGINE = MergeTree() ORDER BY (k1, k2)",
    ),
    (
        "p_u1 rows",
        "INSERT INTO p_u1 VALUES "
        "(1, 'x', 'a1'), (2, 'y', 'a2'), (3, 'x', 'a3')",
    ),
    (
        "p_u2",
        "CREATE TABLE p_u2 (k1 UInt64, k2 String, w String) "
        "ENGINE = MergeTree() ORDER BY (k1, k2)",
    ),
    (
        "p_u2 rows",
        "INSERT INTO p_u2 VALUES "
        "(2, 'y', 'b2'), (3, 'z', 'b3'), (4, 'x', 'b4')",
    ),
    (
        "p_al",
        "CREATE TABLE p_al (k UInt64, t UInt64, v String) "
        "ENGINE = MergeTree() ORDER BY (k, t)",
    ),
    (
        "p_al rows",
        "INSERT INTO p_al VALUES "
        "(1, 10, 'a'), (1, 20, 'b'), (1, 30, 'c'), "
        "(2, 15, 'd'), (2, 5, 'e'), (3, 100, 'f')",
    ),
    (
        "p_ar",
        "CREATE TABLE p_ar (k UInt64, t UInt64, w String) "
        "ENGINE = MergeTree() ORDER BY (k, t)",
    ),
    (
        "p_ar rows",
        "INSERT INTO p_ar VALUES "
        "(1, 10, 'x'), (1, 25, 'y'), (2, 15, 'z'), (2, 20, 'w')",
    ),
    (
        "p_in_left",
        "CREATE TABLE p_in_left "
        "(id UInt64, x Int64, y UInt64, nx Nullable(Int64), s String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_in_left rows",
        "INSERT INTO p_in_left VALUES "
        "(1, 10, 1, 1, 'a'), (2, 20, 2, NULL, 'b'), "
        "(3, 30, 1, 3, 'a'), (4, 99, 4, 4, 'b'), "
        "(5, -5, 5, NULL, 'c'), (6, 50, 6, 6, 'c')",
    ),
    (
        "p_in_right",
        "CREATE TABLE p_in_right "
        "(id UInt64, rx Int64, ry UInt64, rnx Nullable(Int64)) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_in_right rows",
        "INSERT INTO p_in_right VALUES "
        "(101, 10, 1, NULL), (102, 20, 2, 2), (103, 30, 1, 3), "
        "(104, 40, 99, 4), (105, -5, 2, NULL), (106, 10, 5, 5)",
    ),
    (
        "p_s_fact",
        "CREATE TABLE p_s_fact "
        "(id UInt64, d1 UInt64, d2 UInt64, d3 UInt64, amount Int64) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_s_fact rows",
        "INSERT INTO p_s_fact SELECT number, number % 100, number % 50, "
        "number % 10, toInt64(number % 97) FROM numbers(1000)",
    ),
    (
        "p_s_d1",
        "CREATE TABLE p_s_d1 (id UInt64, group_id UInt64, code String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_s_d1 rows",
        "INSERT INTO p_s_d1 SELECT number, number % 10, "
        "concat('g', toString(number % 10)) FROM numbers(100)",
    ),
    (
        "p_s_d2",
        "CREATE TABLE p_s_d2 (id UInt64, region UInt64, label String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_s_d2 rows",
        "INSERT INTO p_s_d2 SELECT number, number % 5, "
        "concat('r', toString(number % 5)) FROM numbers(50)",
    ),
    (
        "p_s_d3",
        "CREATE TABLE p_s_d3 (id UInt64, tier String) "
        "ENGINE = MergeTree() ORDER BY id",
    ),
    (
        "p_s_d3 rows",
        "INSERT INTO p_s_d3 SELECT number, "
        "concat('t', toString(number % 3)) FROM numbers(10)",
    ),
]


def build_star_setup(stats: dict[str, int]) -> list[tuple[str, str]]:
    return [
        (
            "b_fact",
            "CREATE TABLE b_fact "
            "(id UInt64, d1 UInt64, d2 UInt64, k UInt64, amount Int64) "
            "ENGINE = MergeTree() ORDER BY id",
        ),
        (
            "b_fact rows",
            f"INSERT INTO b_fact SELECT number, number % {stats['dim1']}, "
            f"number % {stats['dim2']}, number % 1024, "
            f"toInt64(number % 1000) FROM numbers({stats['fact']})",
        ),
        (
            "b_dim1",
            "CREATE TABLE b_dim1 "
            "(id UInt64, group_id UInt64, label String) "
            "ENGINE = MergeTree() ORDER BY id",
        ),
        (
            "b_dim1 rows",
            f"INSERT INTO b_dim1 SELECT number, number % 50, "
            f"concat('dim1_payload_', toString(number)) "
            f"FROM numbers({stats['dim1']})",
        ),
        (
            "b_dim2",
            "CREATE TABLE b_dim2 "
            "(id UInt64, region UInt64, label String) "
            "ENGINE = MergeTree() ORDER BY id",
        ),
        (
            "b_dim2 rows",
            f"INSERT INTO b_dim2 SELECT number, number % 25, "
            f"concat('dim2_payload_', toString(number)) "
            f"FROM numbers({stats['dim2']})",
        ),
        (
            "b_dim3",
            "CREATE TABLE b_dim3 (id UInt64, tier String) "
            "ENGINE = MergeTree() ORDER BY id",
        ),
        (
            "b_dim3 rows",
            f"INSERT INTO b_dim3 SELECT number, "
            f"concat('tier', toString(number % 5)) "
            f"FROM numbers({stats['dim3']})",
        ),
    ]


def parity_tests() -> list[tuple[str, str]]:
    return [
        # ------------------------------------------------------------------
        # JOIN kinds: INNER / LEFT / RIGHT / FULL / CROSS
        # ------------------------------------------------------------------
        (
            "join_inner_on",
            "SELECT p_l.id, p_l.tag, p_r.id AS rid, p_r.w "
            "FROM p_l INNER JOIN p_r ON p_l.k = p_r.k "
            "ORDER BY p_l.id, p_r.id, p_r.w",
        ),
        (
            "join_left_on",
            "SELECT p_l.id, p_l.tag, p_r.id AS rid, p_r.w "
            "FROM p_l LEFT JOIN p_r ON p_l.k = p_r.k "
            "ORDER BY p_l.id, p_r.id, p_r.w",
        ),
        (
            "join_right_on",
            "SELECT p_l.id AS lid, p_l.tag, p_r.id AS rid, p_r.w "
            "FROM p_l RIGHT JOIN p_r ON p_l.k = p_r.k "
            "ORDER BY p_r.id, p_l.id, p_l.tag",
        ),
        (
            "join_full_on",
            "SELECT p_l.id AS lid, p_l.tag, p_r.id AS rid, p_r.w "
            "FROM p_l FULL JOIN p_r ON p_l.k = p_r.k "
            "ORDER BY p_r.id, p_l.id, p_l.tag",
        ),
        (
            "join_cross_filtered",
            "SELECT p_l.id AS lid, p_r.id AS rid "
            "FROM p_l CROSS JOIN p_r "
            "WHERE p_l.id + p_r.id = 17 "
            "ORDER BY lid, rid",
        ),
        (
            "join_cross_count",
            "SELECT count() FROM p_l CROSS JOIN p_r",
        ),
        # ------------------------------------------------------------------
        # USING and join_use_nulls = 0|1
        # ------------------------------------------------------------------
        (
            "join_left_using_single",
            "SELECT k, p_l.id AS lid, p_l.tag, p_r.id AS rid, p_r.w "
            "FROM p_l LEFT JOIN p_r USING (k) "
            "ORDER BY k, lid, rid",
        ),
        (
            "join_using_star_left",
            "SELECT * FROM p_u1 LEFT JOIN p_u2 USING (k1, k2) "
            "ORDER BY k1, k2",
        ),
        (
            "join_using_multi_full_0",
            "SELECT k1, k2, v, w "
            "FROM p_u1 FULL JOIN p_u2 USING (k1, k2) "
            "ORDER BY k1, k2, v, w",
        ),
        (
            "join_using_multi_full_1",
            "SELECT k1, k2, v, w "
            "FROM p_u1 FULL JOIN p_u2 USING (k1, k2) "
            "ORDER BY k1, k2, v, w NULLS LAST "
            "SETTINGS join_use_nulls = 1",
        ),
        (
            "join_use_nulls_left_0",
            "SELECT p_nl.id, p_nl.tag, p_nr.id AS rid, p_nr.w, "
            "toTypeName(p_nr.w) "
            "FROM p_nl LEFT JOIN p_nr ON p_nl.k = p_nr.k "
            "ORDER BY p_nl.id SETTINGS join_use_nulls = 0",
        ),
        (
            "join_use_nulls_left_1",
            "SELECT p_nl.id, p_nl.tag, p_nr.id AS rid, p_nr.w, "
            "toTypeName(p_nr.w) "
            "FROM p_nl LEFT JOIN p_nr ON p_nl.k = p_nr.k "
            "ORDER BY p_nl.id SETTINGS join_use_nulls = 1",
        ),
        (
            "join_use_nulls_right_0",
            "SELECT p_nl.id AS lid, p_nl.tag, p_nr.id AS rid, p_nr.w "
            "FROM p_nl RIGHT JOIN p_nr ON p_nl.k = p_nr.k "
            "ORDER BY p_nr.id, p_nl.id SETTINGS join_use_nulls = 0",
        ),
        (
            "join_use_nulls_right_1",
            "SELECT p_nl.id AS lid, p_nl.tag, p_nr.id AS rid, p_nr.w "
            "FROM p_nl RIGHT JOIN p_nr ON p_nl.k = p_nr.k "
            "ORDER BY p_nr.id, p_nl.id SETTINGS join_use_nulls = 1",
        ),
        (
            "join_use_nulls_full_0",
            "SELECT p_nl.id AS lid, p_nl.tag, p_nr.id AS rid, p_nr.w "
            "FROM p_nl FULL JOIN p_nr ON p_nl.k = p_nr.k "
            "ORDER BY p_nl.id, p_nr.id SETTINGS join_use_nulls = 0",
        ),
        (
            "join_use_nulls_full_1",
            "SELECT p_nl.id AS lid, p_nl.tag, p_nr.id AS rid, p_nr.w "
            "FROM p_nl FULL JOIN p_nr ON p_nl.k = p_nr.k "
            "ORDER BY p_nl.id NULLS LAST, p_nr.id NULLS LAST "
            "SETTINGS join_use_nulls = 1",
        ),
        # ------------------------------------------------------------------
        # SEMI / ANTI joins
        # ------------------------------------------------------------------
        (
            "join_left_semi_on",
            "SELECT p_l.id, p_l.tag FROM p_l LEFT SEMI JOIN p_r "
            "ON p_l.k = p_r.k ORDER BY p_l.id",
        ),
        (
            "join_left_anti_on",
            "SELECT p_l.id, p_l.tag FROM p_l LEFT ANTI JOIN p_r "
            "ON p_l.k = p_r.k ORDER BY p_l.id",
        ),
        (
            "join_right_semi_on",
            "SELECT p_r.id, p_r.w FROM p_l RIGHT SEMI JOIN p_r "
            "ON p_l.k = p_r.k ORDER BY p_r.id, p_r.w",
        ),
        (
            "join_right_anti_on",
            "SELECT p_r.id, p_r.w FROM p_l RIGHT ANTI JOIN p_r "
            "ON p_l.k = p_r.k ORDER BY p_r.id, p_r.w",
        ),
        # ------------------------------------------------------------------
        # ANY / ALL strictness
        # ------------------------------------------------------------------
        (
            "join_inner_any",
            "SELECT p_any_l.id, p_any_r.w "
            "FROM p_any_l INNER ANY JOIN p_any_r ON p_any_l.k = p_any_r.k "
            "ORDER BY p_any_l.id",
        ),
        (
            "join_inner_all",
            "SELECT p_any_l.id, p_any_r.w "
            "FROM p_any_l INNER ALL JOIN p_any_r ON p_any_l.k = p_any_r.k "
            "ORDER BY p_any_l.id, p_any_r.w",
        ),
        (
            "join_left_any",
            "SELECT p_any_l.id, p_any_r.w "
            "FROM p_any_l LEFT ANY JOIN p_any_r ON p_any_l.k = p_any_r.k "
            "ORDER BY p_any_l.id",
        ),
        (
            "join_any_prefix_left",
            "SELECT p_any_l.id, p_any_r.w "
            "FROM p_any_l ANY LEFT JOIN p_any_r ON p_any_l.k = p_any_r.k "
            "ORDER BY p_any_l.id",
        ),
        (
            "join_left_all",
            "SELECT p_any_l.id, p_any_r.w "
            "FROM p_any_l LEFT ALL JOIN p_any_r ON p_any_l.k = p_any_r.k "
            "ORDER BY p_any_l.id, p_any_r.w",
        ),
        # ------------------------------------------------------------------
        # Residual predicates and non-equi ON
        # ------------------------------------------------------------------
        (
            "join_residual_inner",
            "SELECT p_l.id AS lid, p_r.id AS rid, p_r.w "
            "FROM p_l INNER JOIN p_r "
            "ON p_l.k = p_r.k AND p_l.lim < p_r.lim "
            "ORDER BY lid, rid",
        ),
        (
            "join_residual_left",
            "SELECT p_l.id AS lid, p_r.id AS rid, p_r.w "
            "FROM p_l LEFT JOIN p_r "
            "ON p_l.k = p_r.k AND p_l.lim < p_r.lim "
            "ORDER BY lid, rid",
        ),
        (
            "join_non_equi_on",
            "SELECT p_u1.k1, p_u2.k1 AS k1r, p_u1.v, p_u2.w "
            "FROM p_u1 INNER JOIN p_u2 ON p_u1.k1 < p_u2.k1 "
            "ORDER BY p_u1.k1, k1r, p_u1.v, p_u2.w",
        ),
        # ------------------------------------------------------------------
        # IS [NOT] DISTINCT FROM
        # ------------------------------------------------------------------
        (
            "is_distinct_from_expr",
            "SELECT id, a, b, "
            "a IS DISTINCT FROM b AS d, "
            "a IS NOT DISTINCT FROM b AS nd "
            "FROM p_dist ORDER BY id",
        ),
        (
            "is_not_distinct_from_join",
            "SELECT x.id AS xid, y.id AS yid, x.a, y.a AS ya "
            "FROM p_dist AS x INNER JOIN p_dist AS y "
            "ON x.a IS NOT DISTINCT FROM y.a "
            "ORDER BY xid, yid",
        ),
        (
            "is_distinct_from_join",
            "SELECT x.id AS xid, y.id AS yid "
            "FROM p_dist AS x INNER JOIN p_dist AS y "
            "ON x.a IS DISTINCT FROM y.a "
            "ORDER BY xid, yid",
        ),
        (
            "is_not_distinct_from_residual",
            "SELECT x.id AS xid, y.id AS yid "
            "FROM p_dist AS x INNER JOIN p_dist AS y "
            "ON x.id = y.id AND x.a IS NOT DISTINCT FROM y.a "
            "ORDER BY xid, yid",
        ),
        # ------------------------------------------------------------------
        # ASOF JOIN / LEFT ASOF JOIN: >=, >, <=, <, USING
        # ------------------------------------------------------------------
        (
            "asof_inner_ge",
            "SELECT p_al.k, p_al.t, p_al.v, p_ar.w "
            "FROM p_al ASOF JOIN p_ar "
            "ON p_al.k = p_ar.k AND p_al.t >= p_ar.t "
            "ORDER BY p_al.k, p_al.t, p_al.v",
        ),
        (
            "asof_inner_gt",
            "SELECT p_al.k, p_al.t, p_al.v, p_ar.w "
            "FROM p_al ASOF JOIN p_ar "
            "ON p_al.k = p_ar.k AND p_al.t > p_ar.t "
            "ORDER BY p_al.k, p_al.t, p_al.v",
        ),
        (
            "asof_inner_le",
            "SELECT p_al.k, p_al.t, p_al.v, p_ar.w "
            "FROM p_al ASOF JOIN p_ar "
            "ON p_al.k = p_ar.k AND p_al.t <= p_ar.t "
            "ORDER BY p_al.k, p_al.t, p_al.v",
        ),
        (
            "asof_inner_lt",
            "SELECT p_al.k, p_al.t, p_al.v, p_ar.w "
            "FROM p_al ASOF JOIN p_ar "
            "ON p_al.k = p_ar.k AND p_al.t < p_ar.t "
            "ORDER BY p_al.k, p_al.t, p_al.v",
        ),
        (
            "asof_left_ge",
            "SELECT p_al.k, p_al.t, p_al.v, p_ar.w "
            "FROM p_al LEFT ASOF JOIN p_ar "
            "ON p_al.k = p_ar.k AND p_al.t >= p_ar.t "
            "ORDER BY p_al.k, p_al.t, p_al.v",
        ),
        (
            "asof_left_gt",
            "SELECT p_al.k, p_al.t, p_al.v, p_ar.w "
            "FROM p_al LEFT ASOF JOIN p_ar "
            "ON p_al.k = p_ar.k AND p_al.t > p_ar.t "
            "ORDER BY p_al.k, p_al.t, p_al.v",
        ),
        (
            "asof_left_le",
            "SELECT p_al.k, p_al.t, p_al.v, p_ar.w "
            "FROM p_al LEFT ASOF JOIN p_ar "
            "ON p_al.k = p_ar.k AND p_al.t <= p_ar.t "
            "ORDER BY p_al.k, p_al.t, p_al.v",
        ),
        (
            "asof_left_lt",
            "SELECT p_al.k, p_al.t, p_al.v, p_ar.w "
            "FROM p_al LEFT ASOF JOIN p_ar "
            "ON p_al.k = p_ar.k AND p_al.t < p_ar.t "
            "ORDER BY p_al.k, p_al.t, p_al.v",
        ),
        (
            "asof_left_gt_nulls",
            "SELECT p_al.k, p_al.t, p_al.v, p_ar.w "
            "FROM p_al LEFT ASOF JOIN p_ar "
            "ON p_al.k = p_ar.k AND p_al.t > p_ar.t "
            "ORDER BY p_al.k, p_al.t, p_al.v "
            "SETTINGS join_use_nulls = 1",
        ),
        (
            "asof_inner_using",
            "SELECT * FROM p_al ASOF JOIN p_ar USING (k, t) "
            "ORDER BY k, t, v",
        ),
        (
            "asof_left_using",
            "SELECT * FROM p_al LEFT ASOF JOIN p_ar USING (k, t) "
            "ORDER BY k, t, v",
        ),
        (
            "asof_left_using_nulls",
            "SELECT * FROM p_al LEFT ASOF JOIN p_ar USING (k, t) "
            "ORDER BY k, t, v SETTINGS join_use_nulls = 1",
        ),
        # ------------------------------------------------------------------
        # IN (SELECT ...) / NOT IN (SELECT ...)
        # ------------------------------------------------------------------
        (
            "in_scalar_where",
            "SELECT id FROM p_in_left "
            "WHERE x IN (SELECT rx FROM p_in_right) ORDER BY id",
        ),
        (
            "not_in_scalar_where",
            "SELECT id FROM p_in_left "
            "WHERE x NOT IN (SELECT rx FROM p_in_right) ORDER BY id",
        ),
        (
            "in_nullable_projection",
            "SELECT id, "
            "nx IN (SELECT rnx FROM p_in_right) AS in_flag, "
            "nx NOT IN (SELECT rnx FROM p_in_right) AS not_in_flag "
            "FROM p_in_left ORDER BY id",
        ),
        (
            "in_nullable_where",
            "SELECT id FROM p_in_left "
            "WHERE nx IN (SELECT rnx FROM p_in_right) ORDER BY id",
        ),
        (
            "not_in_nullable_where",
            "SELECT id FROM p_in_left "
            "WHERE nx NOT IN (SELECT rnx FROM p_in_right) ORDER BY id",
        ),
        (
            "in_tuple_where",
            "SELECT id FROM p_in_left "
            "WHERE (x, y) IN (SELECT rx, ry FROM p_in_right) ORDER BY id",
        ),
        (
            "not_in_tuple_where",
            "SELECT id FROM p_in_left "
            "WHERE (x, y) NOT IN (SELECT rx, ry FROM p_in_right) ORDER BY id",
        ),
        (
            "in_tuple_projection",
            "SELECT id, (x, y) IN (SELECT rx, ry FROM p_in_right) AS f "
            "FROM p_in_left ORDER BY id",
        ),
        # ------------------------------------------------------------------
        # EXISTS / NOT EXISTS
        # ------------------------------------------------------------------
        (
            "exists_uncorrelated_where",
            "SELECT id FROM p_in_left "
            "WHERE EXISTS (SELECT 1 FROM p_in_right) ORDER BY id",
        ),
        (
            "not_exists_uncorrelated_where",
            "SELECT id FROM p_in_left "
            "WHERE NOT EXISTS (SELECT 1 FROM p_in_right WHERE rx = -999) "
            "ORDER BY id",
        ),
        (
            "exists_uncorrelated_projection",
            "SELECT id, EXISTS (SELECT 1 FROM p_in_right) AS e, "
            "NOT EXISTS (SELECT 1 FROM p_in_right) AS ne "
            "FROM p_in_left ORDER BY id",
        ),
        (
            "exists_correlated_where",
            "SELECT p_in_left.id FROM p_in_left "
            "WHERE EXISTS (SELECT 1 FROM p_in_right "
            "WHERE p_in_right.rx = p_in_left.x) ORDER BY p_in_left.id",
        ),
        (
            "not_exists_correlated_where",
            "SELECT p_in_left.id FROM p_in_left "
            "WHERE NOT EXISTS (SELECT 1 FROM p_in_right "
            "WHERE p_in_right.rx = p_in_left.x) ORDER BY p_in_left.id",
        ),
        (
            "exists_correlated_residual",
            "SELECT p_in_left.id FROM p_in_left "
            "WHERE EXISTS (SELECT 1 FROM p_in_right "
            "WHERE p_in_right.ry = p_in_left.y AND p_in_right.rx > 0) "
            "ORDER BY p_in_left.id",
        ),
        (
            "not_exists_correlated_residual",
            "SELECT p_in_left.id FROM p_in_left "
            "WHERE NOT EXISTS (SELECT 1 FROM p_in_right "
            "WHERE p_in_right.ry = p_in_left.y AND p_in_right.rx > 0) "
            "ORDER BY p_in_left.id",
        ),
        # ------------------------------------------------------------------
        # Multi-way 3-table and 4-table star-schema joins
        # ------------------------------------------------------------------
        (
            "star3_small_join",
            "SELECT d2.region, count() AS cnt, sum(f.amount) AS total "
            "FROM p_s_fact AS f "
            "INNER JOIN p_s_d1 AS d1 ON f.d1 = d1.id "
            "INNER JOIN p_s_d2 AS d2 ON f.d2 = d2.id "
            "GROUP BY d2.region ORDER BY d2.region",
        ),
        (
            "star4_small_join",
            "SELECT d3.tier, d2.region, count() AS cnt, "
            "sum(f.amount) AS total "
            "FROM p_s_fact AS f "
            "INNER JOIN p_s_d1 AS d1 ON f.d1 = d1.id "
            "LEFT JOIN p_s_d2 AS d2 ON f.d2 = d2.id "
            "INNER JOIN p_s_d3 AS d3 ON f.d3 = d3.id "
            "WHERE d1.group_id < 8 "
            "GROUP BY d3.tier, d2.region "
            "ORDER BY d3.tier, d2.region",
        ),
    ]


def bench_queries(spill_budget: int) -> list[tuple[str, str, Optional[str], bool]]:
    """Return (name, bh_sql, ch_oracle_sql, require_positive_spill_trace).

    ClickHouse 27.1 treats ``max_bytes_in_join`` as a hard hash-table cap rather
    than a spill threshold (spilling there is configured by
    ``max_bytes_before_external_join``).  BloodHouse uses it as the Grace Hash
    Join spill trigger, so the forced-spill query runs with that ``SETTINGS``
    clause on BloodHouse and runs the identical logical query without the
    BloodHouse-specific spill trigger on ClickHouse to obtain golden output.
    """
    return [
        (
            "star3_join",
            "SELECT d2.region, count() AS cnt, sum(f.amount) AS total "
            "FROM b_fact AS f "
            "INNER JOIN b_dim1 AS d1 ON f.d1 = d1.id "
            "INNER JOIN b_dim2 AS d2 ON f.d2 = d2.id "
            "WHERE (f.k % 7) = 3 AND d1.group_id < 25 "
            "GROUP BY d2.region ORDER BY d2.region",
            None,
            False,
        ),
        (
            "star4_join",
            "SELECT d3.tier, d2.region, count() AS cnt, sum(f.amount) AS total "
            "FROM b_fact AS f "
            "INNER JOIN b_dim1 AS d1 ON f.d1 = d1.id "
            "INNER JOIN b_dim2 AS d2 ON f.d2 = d2.id "
            "LEFT JOIN b_dim3 AS d3 ON d1.group_id = d3.id "
            "WHERE d2.region < 10 "
            "GROUP BY d3.tier, d2.region "
            "ORDER BY d3.tier, d2.region",
            None,
            False,
        ),
        (
            "join_forced_spill",
            "SELECT d1.group_id, count() AS cnt, sum(f.amount) AS total, "
            "min(length(d1.label)) AS min_label_len, sum(length(d1.label)) "
            "AS label_len_sum "
            "FROM b_fact AS f "
            "INNER JOIN b_dim1 AS d1 ON f.d1 = d1.id "
            "GROUP BY d1.group_id ORDER BY d1.group_id "
            f"SETTINGS max_bytes_in_join = {spill_budget}",
            "SELECT d1.group_id, count() AS cnt, sum(f.amount) AS total, "
            "min(length(d1.label)) AS min_label_len, sum(length(d1.label)) "
            "AS label_len_sum "
            "FROM b_fact AS f "
            "INNER JOIN b_dim1 AS d1 ON f.d1 = d1.id "
            "GROUP BY d1.group_id ORDER BY d1.group_id",
            True,
        ),
    ]


def in_scale_query(outer: int, inner: int) -> str:
    return (
        "SELECT count() AS c, sum(number) AS s "
        f"FROM numbers({outer}) "
        f"WHERE number IN (SELECT number FROM numbers({inner}))"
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
    leaks: list[str]
    spill_bytes: Optional[int]
    trace_error: Optional[str]
    problems: list[str]
    expected: bytes = b""
    actual: bytes = b""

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
        self.spill_dir = os.path.join(workdir, "spill")
        self.timeout = timeout
        self.bench_timeout = bench_timeout
        for path in (self.bh_state, self.ch_state, self.spill_dir):
            os.makedirs(path, exist_ok=True)

    # -- process builders ---------------------------------------------------

    def bh_cmd(
        self,
        sql: str,
        *,
        trace_json: Optional[str] = None,
    ) -> list[str]:
        cmd = [
            self.bh,
            "--path",
            self.bh_state,
            "--spill-dir",
            self.spill_dir,
            "--max-memory-usage",
            str(MEMORY_CAP_BYTES),
        ]
        if trace_json is not None:
            cmd += ["--trace-json", trace_json]
        cmd += ["-q", sql]
        return cmd

    def ch_cmd(self, sql: str) -> list[str]:
        return [
            self.ch,
            "local",
            "--path",
            self.ch_state,
            "-q",
            sql,
        ]

    # -- spill directory checks --------------------------------------------

    def clear_spill_contents(self) -> None:
        if not os.path.isdir(self.spill_dir):
            os.makedirs(self.spill_dir, exist_ok=True)
            return
        for entry in os.listdir(self.spill_dir):
            path = os.path.join(self.spill_dir, entry)
            try:
                if os.path.isdir(path) and not os.path.islink(path):
                    shutil.rmtree(path)
                else:
                    os.unlink(path)
            except OSError:
                pass

    def spill_entries(self) -> list[str]:
        if not os.path.isdir(self.spill_dir):
            return ["<spill-dir missing>"]
        try:
            return sorted(os.listdir(self.spill_dir))
        except OSError as exc:
            return [f"<cannot list spill-dir: {exc}>"]

    # -- setup --------------------------------------------------------------

    def run_setup(self, label: str, statements: list[tuple[str, str]]) -> None:
        for binary_name, cmd_fn in (
            ("bloodhouse", lambda sql: self.bh_cmd(sql)),
            ("clickhouse", lambda sql: self.ch_cmd(sql)),
        ):
            stmt_label = ""
            sql = ""
            try:
                for stmt_label, sql in statements:
                    res = run_measured(cmd_fn(sql), timeout=self.bench_timeout)
                    if binary_name == "bloodhouse":
                        leaks = self.spill_entries()
                        if leaks:
                            self.clear_spill_contents()
                            raise SetupError(
                                f"{label} setup [{stmt_label}] leaked spill "
                                f"entries in {self.spill_dir}: {leaks}"
                            )
                        if self.has_oom(res):
                            raise SetupError(
                                f"{label} setup [{stmt_label}] OOM on "
                                f"bloodhouse: {self.stderr_snippet(res)}"
                            )
                    if not res.ok:
                        raise SetupError(
                            f"{label} setup [{stmt_label}] failed on "
                            f"{binary_name} ({res.status}, rc={res.returncode}): "
                            f"{self.stderr_snippet(res)}\n"
                            f"  cmd: {shlex.join(res.cmd)}"
                        )
            except SetupError as exc:
                raise
        print(f"[SETUP] {label}: {len(statements)} statements loaded into both engines")

    # -- diagnostics helpers ------------------------------------------------

    @staticmethod
    def has_oom(res: RunResult) -> bool:
        low = ascii_lower(res.stderr)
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
            return "".join(diff[:max_lines]) + f"\n... ({len(diff) - max_lines} more diff lines)"
        return "".join(diff)

    # -- one differential query --------------------------------------------

    def run_pair(
        self,
        name: str,
        sql: str,
        *,
        ch_sql: Optional[str] = None,
        timeout: float,
        trace_json: Optional[str] = None,
        require_spill: bool = False,
    ) -> QueryOutcome:
        self.clear_spill_contents()
        if trace_json and os.path.exists(trace_json):
            try:
                os.unlink(trace_json)
            except OSError:
                pass

        bh = run_measured(self.bh_cmd(sql, trace_json=trace_json), timeout=timeout)
        leaks = self.spill_entries()
        if leaks:
            self.clear_spill_contents()
        ch = run_measured(
            self.ch_cmd(ch_sql if ch_sql is not None else sql),
            timeout=timeout,
        )

        problems: list[str] = []
        spill_bytes: Optional[int] = None
        trace_error: Optional[str] = None

        # BloodHouse checks
        if bh.status == "timeout":
            problems.append(f"BH timeout: {bh.detail}")
        elif bh.status == "exec_error":
            problems.append(f"BH could not execute: {bh.detail}")
        elif bh.returncode != 0:
            problems.append(
                f"BH failed (rc={bh.returncode}): {self.stderr_snippet(bh)}"
            )
        if self.has_oom(bh):
            problems.append(
                f"BH OOM/memory-limit marker detected: {self.stderr_snippet(bh)}"
            )
        if leaks:
            problems.append(
                f"BH leaked spill entries in {self.spill_dir}: {leaks}"
            )

        # Trace-JSON spill verification
        if trace_json is not None and bh.returncode == 0:
            if not os.path.isfile(trace_json):
                trace_error = f"BH did not write --trace-json file: {trace_json}"
                problems.append(trace_error)
            else:
                try:
                    with open(trace_json, encoding="utf-8") as fh:
                        trace_data = json.load(fh)
                    raw_spill = trace_data.get("spill_bytes")
                    if raw_spill is None:
                        raise ValueError("missing 'spill_bytes' key")
                    spill_bytes = int(raw_spill)
                except Exception as exc:  # noqa: BLE001 - report malformed trace
                    trace_error = f"invalid BH trace JSON {trace_json}: {exc}"
                    problems.append(trace_error)
                else:
                    if require_spill and spill_bytes <= 0:
                        problems.append(
                            "forced Grace Hash Join spill was requested "
                            f"(max_bytes_in_join={FULL_JOIN_SPILL_BUDGET}/"
                            f"{QUICK_JOIN_SPILL_BUDGET}, memory cap "
                            f"{MEMORY_CAP_BYTES}), but trace spill_bytes = "
                            f"{spill_bytes} (expected > 0)"
                        )

        # ClickHouse checks
        if ch.status == "timeout":
            problems.append(f"CH timeout: {ch.detail}")
        elif ch.status == "exec_error":
            problems.append(f"CH could not execute: {ch.detail}")
        elif ch.returncode != 0:
            problems.append(
                f"CH failed (rc={ch.returncode}): {self.stderr_snippet(ch)}"
            )

        # Byte-for-byte parity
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
            leaks=leaks,
            spill_bytes=spill_bytes,
            trace_error=trace_error,
            problems=problems,
            expected=ch.stdout,
            actual=bh.stdout,
        )


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------


def print_outcome(outcome: QueryOutcome) -> None:
    status = "PASS" if outcome.ok else "FAIL"
    print(
        f"[{status}] {outcome.name:<32} "
        f"bh={outcome.bh.ms:9.1f}ms  ch={outcome.ch.ms:9.1f}ms"
    )
    if outcome.problems:
        for problem in outcome.problems:
            indented = problem.replace("\n", "\n    ")
            print(f"    {indented}")


def rss_mib(kb: int) -> str:
    return f"{kb / 1024.0:.1f}"


def validate_executable(path: str, label: str) -> str:
    abs_path = os.path.abspath(path)
    if not os.path.isfile(abs_path):
        raise SystemExit(f"error: {label} binary not found: {path}")
    if not os.access(abs_path, os.X_OK):
        raise SystemExit(f"error: {label} binary is not executable: {path}")
    return abs_path


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Phase 15 ClickHouse 27.1 differential parity and star-schema "
            "spill benchmark for bloodhouse-local."
        )
    )
    p.add_argument("--bh", default="dist/bloodhouse-local", help="BloodHouse binary")
    p.add_argument(
        "--ch",
        default="oracle/bin/clickhouse",
        help="ClickHouse 27.1 binary (invoked as '<ch> local')",
    )
    p.add_argument(
        "--quick",
        action="store_true",
        help="Run reduced-size sanity data instead of full 2M-row benchmark",
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="Timeout seconds for parity/scale queries (default: 120)",
    )
    p.add_argument(
        "--bench-timeout",
        type=float,
        default=600.0,
        help="Timeout seconds for setup and star-schema benchmark queries (default: 600)",
    )
    p.add_argument(
        "--max-in-seconds",
        type=float,
        default=1.0,
        help="Required maximum BloodHouse wall time for IN scale query (default: 1.0)",
    )
    p.add_argument(
        "--workdir",
        default=None,
        help="Optional working directory for temp state/spill (must be empty/new)",
    )
    p.add_argument(
        "--keep-temp",
        action="store_true",
        help="Keep temp directory after run for inspection",
    )
    return p


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)

    try:
        bh = validate_executable(args.bh, "bloodhouse")
        ch = validate_executable(args.ch, "clickhouse")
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
        workdir = tempfile.mkdtemp(prefix="phase15_parity_", dir=tmp_parent)

    mode = "quick" if args.quick else "full"
    star_stats = QUICK_STAR if args.quick else FULL_STAR
    spill_budget = (
        QUICK_JOIN_SPILL_BUDGET if args.quick else FULL_JOIN_SPILL_BUDGET
    )
    in_outer, in_inner = QUICK_IN if args.quick else FULL_IN

    print(f"Phase 15 parity/benchmark mode={mode}")
    print(f"  BloodHouse : {bh}")
    print(f"  ClickHouse : {ch}")
    print(f"  Temp work  : {workdir}")
    print(
        "  Config     : "
        f"star=fact {star_stats['fact']:,} x dim1 {star_stats['dim1']:,} "
        f"x dim2 {star_stats['dim2']:,} x dim3 {star_stats['dim3']:,}, "
        f"join_spill_budget={spill_budget}, max_memory_usage={MEMORY_CAP_BYTES}, "
        f"in_scale={in_outer:,}/{in_inner:,}"
    )

    harness = Harness(
        bh,
        ch,
        workdir,
        timeout=args.timeout,
        bench_timeout=args.bench_timeout,
    )
    failures: list[str] = []

    try:
        # ------------------------------------------------------------------
        # 1. Small parity suite
        # ------------------------------------------------------------------
        print("\n== Phase 15 ClickHouse 27.1 parity suite ==")
        try:
            harness.run_setup("parity tables", SMALL_SETUP_SQL)
        except SetupError as exc:
            print(f"FAIL setup: {exc}", file=sys.stderr)
            return 1

        tests = parity_tests()
        passed = 0
        for name, sql in tests:
            outcome = harness.run_pair(name, sql, timeout=args.timeout)
            print_outcome(outcome)
            if outcome.ok:
                passed += 1
            else:
                failures.append(f"parity:{name}")
        print(f"Parity summary: {passed}/{len(tests)} passed")

        # ------------------------------------------------------------------
        # 2. Star-schema / Grace spill benchmark
        # ------------------------------------------------------------------
        print(
            "\n== Multi-million-row star-schema join & forced spill benchmark =="
        )
        print(
            "Note: BloodHouse forced-spill query adds "
            f"SETTINGS max_bytes_in_join = {spill_budget} with "
            f"--max-memory-usage {MEMORY_CAP_BYTES}; ClickHouse runs the same "
            "logical query without it because ClickHouse 27.1 treats "
            "max_bytes_in_join as a hard hash-table cap rather than a spill trigger."
        )
        try:
            harness.run_setup("star tables", build_star_setup(star_stats))
        except SetupError as exc:
            print(f"FAIL star setup: {exc}", file=sys.stderr)
            failures.append("star_setup")
        else:
            print(
                f"{'benchmark':<20} {'status':<7} {'BH ms':>10} {'CH ms':>10} "
                f"{'BH RSS MiB':>11} {'CH RSS MiB':>11} {'BH spill bytes':>15}"
            )
            for name, bh_sql, ch_sql, require_spill in bench_queries(spill_budget):
                trace_path = (
                    os.path.join(workdir, f"trace_{name}.json")
                    if require_spill
                    else None
                )
                outcome = harness.run_pair(
                    name,
                    bh_sql,
                    ch_sql=ch_sql,
                    timeout=args.bench_timeout,
                    trace_json=trace_path,
                    require_spill=require_spill,
                )
                spill_text = (
                    str(outcome.spill_bytes)
                    if outcome.spill_bytes is not None
                    else "-"
                )
                status = "PASS" if outcome.ok else "FAIL"
                print(
                    f"{name:<20} {status:<7} {outcome.bh.ms:10.1f} "
                    f"{outcome.ch.ms:10.1f} {rss_mib(outcome.bh.peak_rss_kb):>11} "
                    f"{rss_mib(outcome.ch.peak_rss_kb):>11} {spill_text:>15}"
                )
                if outcome.leaks:
                    print(f"    leaked spill entries: {outcome.leaks}")
                if outcome.problems:
                    for problem in outcome.problems:
                        print("    " + problem.replace("\n", "\n    "))
                    failures.append(f"bench:{name}")

        # ------------------------------------------------------------------
        # 3. IN (SELECT ...) linear scale check
        # ------------------------------------------------------------------
        print("\n== IN (SELECT ...) linear scaling check ==")
        scale_sql = in_scale_query(in_outer, in_inner)
        scale_outcome = harness.run_pair(
            "in_scale", scale_sql, timeout=args.timeout
        )
        expected_c = in_inner
        expected_s = in_inner * (in_inner - 1) // 2
        expected_text = f"{expected_c}\t{expected_s}\n".encode()
        if scale_outcome.ok and scale_outcome.actual != expected_text:
            scale_outcome.problems.append(
                "scale output sanity mismatch: expected "
                f"{expected_c}\\t{expected_s}, got {scale_outcome.actual!r}"
            )
        if (
            scale_outcome.ok
            and scale_outcome.bh.ms >= args.max_in_seconds * 1000.0
        ):
            scale_outcome.problems.append(
                f"BloodHouse IN scale query took {scale_outcome.bh.ms:.1f} ms, "
                f"expected < {args.max_in_seconds * 1000.0:.1f} ms"
            )
        print_outcome(scale_outcome)
        if not scale_outcome.ok:
            failures.append("scale:in_scale")
        else:
            print(
                f"    PASS in_scale sub-second: {scale_outcome.bh.ms:.1f} ms "
                f"< {args.max_in_seconds * 1000.0:.1f} ms"
            )

        residual_spill = harness.spill_entries()
        if residual_spill:
            print(f"FAIL residual spill entries at end: {residual_spill}")
            failures.append("spill:final")
        elif not failures:
            print(
                "Spill cleanup verified: 0 leaked files in dedicated --spill-dir "
                "after every BloodHouse query"
            )
    finally:
        if args.keep_temp:
            print(f"\nKept temp workdir: {workdir}")
        else:
            shutil.rmtree(workdir, ignore_errors=True)

    print("\n== Final result ==")
    if failures:
        print(f"FAILED: {len(failures)} issue(s): {', '.join(failures)}")
        return 1
    print("ALL PASSED: parity, spill cleanup, star-schema benchmark, and IN scale checks")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
