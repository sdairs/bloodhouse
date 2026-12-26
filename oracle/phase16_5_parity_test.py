#!/usr/bin/env python3
"""Phase 16.5 differential parity suite: BloodHouse vs stock ClickHouse 27.1.

Runs 50+ deterministic SQL queries over a rich multi-granule synthetic table
(integer, unsigned, float, date, datetime, nullable, and string columns
including empty strings and shared 8-byte prefixes; default 20,000 rows):

1. Unordered ``GROUP BY ... LIMIT N [OFFSET M]`` (row count + exact oracle
   membership check against the full ``GROUP BY`` result from ClickHouse).
2. Key-ordered ``GROUP BY ... ORDER BY <keys> [ASC|DESC] [NULLS FIRST|LAST]
   LIMIT N [OFFSET M]`` (exact row-for-row TSV parity).
3. Soundness exclusions: ``HAVING``, ``ORDER BY count()/sum() DESC``,
   ``WINDOW``, ``QUALIFY``, ``DISTINCT``, ``LIMIT BY``, ``LIMIT 0``, scalar
   ``GROUP BY`` without keys + ``LIMIT``/``OFFSET``.
4. Scalar and keyed ``uniqExact`` across integer and string columns.
5. Wide string filter ``COUNT(*)`` (``LIKE '%...%'`` and multi-predicate).
6. Tight-budget external ``GROUP BY`` spill
   (``--max-bytes-before-external-group-by 2097152``) on high-cardinality
   integer, string, and ``(int, string)`` queries, verifying exact parity and
   asserting 0 leftover spill files under ``<db_path>/tmp/agg``.

Exit status is 0 iff every check passes, non-zero otherwise.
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


REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_ROWS = 20_000
DEFAULT_SPILL_BUDGET = 2_097_152  # 2 MiB
MEMORY_CAP_BYTES = 3_221_225_472  # 3 GiB


@dataclass
class RunResult:
    status: str  # "ok", "error", "timeout", "exec_error"
    returncode: Optional[int]
    stdout: bytes
    stderr: str
    ms: float
    cmd: list[str]
    detail: str = ""

    @property
    def ok(self) -> bool:
        return self.status == "ok" and self.returncode == 0


@dataclass
class QueryOutcome:
    category: str
    name: str
    passed: bool
    bh_ms: float
    ch_ms: float
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "category": self.category,
            "name": self.name,
            "passed": self.passed,
            "bh_ms": self.bh_ms,
            "ch_ms": self.ch_ms,
            "detail": self.detail,
        }


def utc_env() -> dict[str, str]:
    env = os.environ.copy()
    env["TZ"] = "UTC"
    return env


def run_cmd(cmd: list[str], timeout: float) -> RunResult:
    t0 = time.perf_counter()
    try:
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            env=utc_env(),
            check=False,
        )
        ms = round((time.perf_counter() - t0) * 1000.0, 3)
        return RunResult(
            status="ok" if proc.returncode == 0 else "error",
            returncode=proc.returncode,
            stdout=proc.stdout,
            stderr=proc.stderr.decode("utf-8", "replace"),
            ms=ms,
            cmd=cmd,
        )
    except subprocess.TimeoutExpired as exc:
        ms = round((time.perf_counter() - t0) * 1000.0, 3)
        stderr = (
            exc.stderr.decode("utf-8", "replace")
            if isinstance(exc.stderr, bytes)
            else (exc.stderr or "")
        )
        return RunResult(
            status="timeout",
            returncode=None,
            stdout=b"",
            stderr=stderr,
            ms=ms,
            cmd=cmd,
            detail=f"timed out after {timeout:.1f}s",
        )
    except OSError as exc:
        ms = round((time.perf_counter() - t0) * 1000.0, 3)
        return RunResult(
            status="exec_error",
            returncode=None,
            stdout=b"",
            stderr="",
            ms=ms,
            cmd=cmd,
            detail=str(exc),
        )


def resolve_bin(path: str) -> str:
    if os.path.isabs(path):
        return path
    if os.path.exists(path):
        return os.path.abspath(path)
    return os.path.abspath(os.path.join(REPO_ROOT, path))


def diff_snippet(expected: bytes, actual: bytes, max_lines: int = 40) -> str:
    exp_lines = expected.decode("utf-8", "replace").splitlines(keepends=True)
    act_lines = actual.decode("utf-8", "replace").splitlines(keepends=True)
    diff = list(
        difflib.unified_diff(
            exp_lines,
            act_lines,
            fromfile="clickhouse-27.1",
            tofile="bloodhouse",
            n=2,
        )
    )
    if not diff:
        return (
            f"byte/newline mismatch: CH={len(expected)} bytes, BH={len(actual)} bytes"
        )
    if len(diff) > max_lines:
        return (
            "".join(diff[:max_lines])
            + f"\n... ({len(diff) - max_lines} more diff lines)"
        )
    return "".join(diff)


def stderr_snippet(res: RunResult, limit: int = 800) -> str:
    text = res.stderr.strip()
    if not text:
        return "(empty stderr)"
    if len(text) > limit:
        return text[:limit] + "\n... (truncated)"
    return text


def parse_tsv_rows(data: bytes) -> list[tuple[str, ...]]:
    text = data.decode("utf-8", "replace")
    if not text:
        return []
    lines = text.splitlines()
    return [tuple(line.split("\t")) for line in lines]


def build_setup_sql(rows: int) -> list[tuple[str, str]]:
    pad = "X" * 96
    return [
        (
            "create p165_data",
            "CREATE TABLE p165_data ("
            "id UInt64, "
            "k_low UInt64, "
            "k_med UInt64, "
            "k_high UInt64, "
            "k_int Int64, "
            "k_null Nullable(Int64), "
            "v_i64 Int64, "
            "v_u64 UInt64, "
            "v_f64 Float64, "
            "v_nf64 Nullable(Float64), "
            "v_null Nullable(Int64), "
            "d Date, "
            "dt DateTime, "
            "s_cat String, "
            "s_med String, "
            "s_high String, "
            "s_null Nullable(String)"
            ") ENGINE = MergeTree() ORDER BY id",
        ),
        (
            f"insert {rows} rows",
            "INSERT INTO p165_data SELECT "
            "number AS id, "
            "(number * 7) % 16 AS k_low, "
            "(number * 31) % 256 AS k_med, "
            "(number * 2654435761) % 12000 AS k_high, "
            "toInt64((number * 13) % 64) - 32 AS k_int, "
            "if(number % 5 = 0, CAST(NULL AS Nullable(Int64)), "
            "CAST(toInt64((number * 11) % 24) - 12 AS Nullable(Int64))) AS k_null, "
            "toInt64((number * 17) % 1000) - 500 AS v_i64, "
            "(number * 29) % 10000 AS v_u64, "
            "toFloat64(toInt64((number * 19) % 200) - 100) / 4.0 AS v_f64, "
            "if(number % 7 = 0, CAST(NULL AS Nullable(Float64)), "
            "CAST(toFloat64((number * 23) % 50) / 2.0 AS Nullable(Float64))) AS v_nf64, "
            "if(number % 6 = 0, CAST(NULL AS Nullable(Int64)), "
            "CAST(toInt64((number * 37) % 500) - 250 AS Nullable(Int64))) AS v_null, "
            "toDate('2024-01-01') + toUInt32(number % 180) AS d, "
            "toDateTime('2024-01-01 00:00:00') + toUInt32(number % 86400) AS dt, "
            "multiIf("
            "number % 10 = 0, '', "
            "number % 10 = 1, 'prefix12_alpha', "
            "number % 10 = 2, 'prefix12_beta', "
            "number % 10 = 3, 'prefix12_gamma', "
            "number % 10 = 4, 'prefix12_delta', "
            "number % 10 = 5, 'prefix12_epsilon', "
            "number % 10 = 6, 'prefix12_zeta', "
            "number % 10 = 7, 'other_01', "
            "number % 10 = 8, 'other_02', "
            "'other_03') AS s_cat, "
            "if(number % 17 = 0, '', "
            "concat('shared8p_mid_', toString((number * 41) % 128))) AS s_med, "
            f"concat('shared8p_hi_', toString((number * 2654435761) % 12000), '_tail_{pad}') AS s_high, "
            "multiIf("
            "number % 8 = 0, CAST(NULL AS Nullable(String)), "
            "number % 8 = 1, CAST('' AS Nullable(String)), "
            "CAST(concat('shared8p_nu_', toString(number % 12)) AS Nullable(String))) AS s_null "
            f"FROM numbers({rows})",
        ),
    ]


# ---------------------------------------------------------------------------
# Query definitions
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class UnorderedLimitQuery:
    name: str
    sql: str
    oracle_sql: str
    key_cols: int
    limit: int
    offset: int = 0


def build_unordered_limit_queries() -> list[UnorderedLimitQuery]:
    return [
        UnorderedLimitQuery(
            name="u_gb_klow_lim5",
            sql="SELECT k_low, count(), sum(v_i64) FROM p165_data GROUP BY k_low LIMIT 5",
            oracle_sql="SELECT k_low, count(), sum(v_i64) FROM p165_data GROUP BY k_low",
            key_cols=1,
            limit=5,
        ),
        UnorderedLimitQuery(
            name="u_gb_klow_lim4_off3",
            sql="SELECT k_low, count(), min(v_i64), max(v_i64) FROM p165_data GROUP BY k_low LIMIT 4 OFFSET 3",
            oracle_sql="SELECT k_low, count(), min(v_i64), max(v_i64) FROM p165_data GROUP BY k_low",
            key_cols=1,
            limit=4,
            offset=3,
        ),
        UnorderedLimitQuery(
            name="u_gb_kmed_lim10",
            sql="SELECT k_med, count(), sum(v_u64) FROM p165_data GROUP BY k_med LIMIT 10",
            oracle_sql="SELECT k_med, count(), sum(v_u64) FROM p165_data GROUP BY k_med",
            key_cols=1,
            limit=10,
        ),
        UnorderedLimitQuery(
            name="u_gb_kmed_lim12_off20",
            sql="SELECT k_med, count(), sum(v_i64) FROM p165_data GROUP BY k_med LIMIT 12 OFFSET 20",
            oracle_sql="SELECT k_med, count(), sum(v_i64) FROM p165_data GROUP BY k_med",
            key_cols=1,
            limit=12,
            offset=20,
        ),
        UnorderedLimitQuery(
            name="u_gb_khigh_lim25",
            sql="SELECT k_high, count(), sum(v_i64) FROM p165_data GROUP BY k_high LIMIT 25",
            oracle_sql="SELECT k_high, count(), sum(v_i64) FROM p165_data GROUP BY k_high",
            key_cols=1,
            limit=25,
        ),
        UnorderedLimitQuery(
            name="u_gb_kint_lim10_off5",
            sql="SELECT k_int, count(), sum(v_i64) FROM p165_data GROUP BY k_int LIMIT 10 OFFSET 5",
            oracle_sql="SELECT k_int, count(), sum(v_i64) FROM p165_data GROUP BY k_int",
            key_cols=1,
            limit=10,
            offset=5,
        ),
        UnorderedLimitQuery(
            name="u_gb_knull_lim8",
            sql="SELECT k_null, count(), sum(v_i64) FROM p165_data GROUP BY k_null LIMIT 8",
            oracle_sql="SELECT k_null, count(), sum(v_i64) FROM p165_data GROUP BY k_null",
            key_cols=1,
            limit=8,
        ),
        UnorderedLimitQuery(
            name="u_gb_scat_lim5",
            sql="SELECT s_cat, count(), sum(v_i64) FROM p165_data GROUP BY s_cat LIMIT 5",
            oracle_sql="SELECT s_cat, count(), sum(v_i64) FROM p165_data GROUP BY s_cat",
            key_cols=1,
            limit=5,
        ),
        UnorderedLimitQuery(
            name="u_gb_smed_lim15_off7",
            sql="SELECT s_med, count(), sum(v_u64) FROM p165_data GROUP BY s_med LIMIT 15 OFFSET 7",
            oracle_sql="SELECT s_med, count(), sum(v_u64) FROM p165_data GROUP BY s_med",
            key_cols=1,
            limit=15,
            offset=7,
        ),
        UnorderedLimitQuery(
            name="u_gb_composite_lim20",
            sql="SELECT k_low, s_cat, count(), sum(v_i64) FROM p165_data GROUP BY k_low, s_cat LIMIT 20",
            oracle_sql="SELECT k_low, s_cat, count(), sum(v_i64) FROM p165_data GROUP BY k_low, s_cat",
            key_cols=2,
            limit=20,
        ),
    ]


def build_key_ordered_queries() -> list[tuple[str, str]]:
    return [
        (
            "ko_klow_asc_lim6",
            "SELECT k_low, count(), sum(v_i64) FROM p165_data "
            "GROUP BY k_low ORDER BY k_low ASC LIMIT 6",
        ),
        (
            "ko_klow_desc_lim6",
            "SELECT k_low, count(), sum(v_i64) FROM p165_data "
            "GROUP BY k_low ORDER BY k_low DESC LIMIT 6",
        ),
        (
            "ko_kmed_asc_lim15_off10",
            "SELECT k_med, count(), sum(v_u64) FROM p165_data "
            "GROUP BY k_med ORDER BY k_med ASC LIMIT 15 OFFSET 10",
        ),
        (
            "ko_kmed_desc_lim15_off10",
            "SELECT k_med, count(), sum(v_u64) FROM p165_data "
            "GROUP BY k_med ORDER BY k_med DESC LIMIT 15 OFFSET 10",
        ),
        (
            "ko_kint_asc_lim12_off5",
            "SELECT k_int, count(), min(v_i64), max(v_i64) FROM p165_data "
            "GROUP BY k_int ORDER BY k_int ASC LIMIT 12 OFFSET 5",
        ),
        (
            "ko_kint_desc_lim12_off5",
            "SELECT k_int, count(), min(v_i64), max(v_i64) FROM p165_data "
            "GROUP BY k_int ORDER BY k_int DESC LIMIT 12 OFFSET 5",
        ),
        (
            "ko_knull_asc_nf_lim10",
            "SELECT k_null, count(), sum(v_i64) FROM p165_data "
            "GROUP BY k_null ORDER BY k_null ASC NULLS FIRST LIMIT 10",
        ),
        (
            "ko_knull_asc_nl_lim10",
            "SELECT k_null, count(), sum(v_i64) FROM p165_data "
            "GROUP BY k_null ORDER BY k_null ASC NULLS LAST LIMIT 10",
        ),
        (
            "ko_knull_desc_nf_lim10",
            "SELECT k_null, count(), sum(v_i64) FROM p165_data "
            "GROUP BY k_null ORDER BY k_null DESC NULLS FIRST LIMIT 10",
        ),
        (
            "ko_knull_desc_nl_lim10",
            "SELECT k_null, count(), sum(v_i64) FROM p165_data "
            "GROUP BY k_null ORDER BY k_null DESC NULLS LAST LIMIT 10",
        ),
        (
            "ko_scat_asc_lim8",
            "SELECT s_cat, count(), sum(v_i64) FROM p165_data "
            "GROUP BY s_cat ORDER BY s_cat ASC LIMIT 8",
        ),
        (
            "ko_scat_desc_lim8",
            "SELECT s_cat, count(), sum(v_i64) FROM p165_data "
            "GROUP BY s_cat ORDER BY s_cat DESC LIMIT 8",
        ),
        (
            "ko_date_asc_lim10_off5",
            "SELECT d, count(), sum(v_i64) FROM p165_data "
            "GROUP BY d ORDER BY d ASC LIMIT 10 OFFSET 5",
        ),
        (
            "ko_composite_asc_desc_lim15_off3",
            "SELECT k_low, s_cat, count(), sum(v_i64) FROM p165_data "
            "GROUP BY k_low, s_cat ORDER BY k_low ASC, s_cat DESC LIMIT 15 OFFSET 3",
        ),
    ]


def build_soundness_exclusions() -> list[tuple[str, str]]:
    return [
        (
            "ex_having_lim",
            "SELECT k_med, count(), sum(v_i64) FROM p165_data "
            "GROUP BY k_med HAVING count() > 75 ORDER BY k_med ASC LIMIT 10",
        ),
        (
            "ex_order_by_count_desc",
            "SELECT k_low, count() AS c FROM p165_data "
            "GROUP BY k_low ORDER BY c DESC, k_low ASC LIMIT 8",
        ),
        (
            "ex_order_by_sum_desc",
            "SELECT k_med, sum(v_i64) AS s FROM p165_data "
            "GROUP BY k_med ORDER BY s DESC, k_med ASC LIMIT 10",
        ),
        (
            "ex_window_with_gb",
            "SELECT k_low, count() AS c, row_number() OVER (ORDER BY k_low ASC) AS rn "
            "FROM p165_data GROUP BY k_low ORDER BY k_low ASC LIMIT 8",
        ),
        (
            "ex_qualify_with_gb",
            "SELECT k_low, count() AS c FROM p165_data "
            "GROUP BY k_low QUALIFY row_number() OVER (ORDER BY k_low ASC) <= 5 "
            "ORDER BY k_low ASC LIMIT 10",
        ),
        (
            "ex_distinct_gb",
            "SELECT DISTINCT k_low, s_cat FROM p165_data "
            "ORDER BY k_low ASC, s_cat ASC LIMIT 15",
        ),
        (
            "ex_limit_by",
            "SELECT k_low, s_cat, id FROM p165_data "
            "ORDER BY k_low ASC, id ASC LIMIT 2 BY k_low LIMIT 12",
        ),
        (
            "ex_limit_0",
            "SELECT k_med, count() FROM p165_data GROUP BY k_med LIMIT 0",
        ),
        (
            "ex_scalar_gb_limit",
            "SELECT count(), sum(v_i64), min(v_i64), max(v_i64) FROM p165_data LIMIT 1",
        ),
        (
            "ex_scalar_gb_offset_1",
            "SELECT count(), sum(v_i64) FROM p165_data LIMIT 5 OFFSET 1",
        ),
    ]


def build_uniq_exact_queries() -> list[tuple[str, str]]:
    return [
        ("ue_scalar_klow", "SELECT uniqExact(k_low) FROM p165_data"),
        ("ue_scalar_kmed", "SELECT uniqExact(k_med) FROM p165_data"),
        ("ue_scalar_khigh", "SELECT uniqExact(k_high) FROM p165_data"),
        ("ue_scalar_knull", "SELECT uniqExact(k_null) FROM p165_data"),
        ("ue_scalar_scat", "SELECT uniqExact(s_cat) FROM p165_data"),
        ("ue_scalar_smed", "SELECT uniqExact(s_med) FROM p165_data"),
        ("ue_scalar_shigh", "SELECT uniqExact(s_high) FROM p165_data"),
        (
            "ue_keyed_int_and_str",
            "SELECT k_low, uniqExact(k_med), uniqExact(s_med), uniqExact(k_null) "
            "FROM p165_data GROUP BY k_low ORDER BY k_low ASC",
        ),
    ]


def build_wide_filter_queries() -> list[tuple[str, str]]:
    return [
        (
            "wf_like_substr",
            "SELECT count() FROM p165_data WHERE s_high LIKE '%_tail_%'",
        ),
        (
            "wf_like_prefix",
            "SELECT count() FROM p165_data WHERE s_cat LIKE 'prefix12_%'",
        ),
        (
            "wf_like_empty_and_prefix",
            "SELECT count() FROM p165_data "
            "WHERE s_cat = '' OR s_cat LIKE 'prefix12_a%'",
        ),
        (
            "wf_multi_pred_str_int",
            "SELECT count() FROM p165_data "
            "WHERE s_high LIKE '%px_1%' AND k_int >= 0 AND v_u64 % 3 = 0",
        ),
        (
            "wf_multi_pred_null_date",
            "SELECT count() FROM p165_data "
            "WHERE s_med LIKE '%mid%' AND k_null IS NOT NULL "
            "AND d >= toDate('2024-03-01')",
        ),
        (
            "wf_not_like_and_range",
            "SELECT count() FROM p165_data "
            "WHERE s_cat NOT LIKE 'prefix12_%' AND v_f64 > 0.0 "
            "AND dt >= toDateTime('2024-01-01 06:00:00')",
        ),
    ]


def build_spill_queries() -> list[tuple[str, str]]:
    return [
        (
            "spill_high_card_int",
            "SELECT k_high, count(), sum(v_i64), min(v_i64), max(v_i64) "
            "FROM p165_data GROUP BY k_high ORDER BY k_high ASC LIMIT 50",
        ),
        (
            "spill_high_card_str",
            "SELECT s_high, count(), sum(v_i64) "
            "FROM p165_data GROUP BY s_high ORDER BY s_high ASC LIMIT 50",
        ),
        (
            "spill_high_card_int_str",
            "SELECT k_high, s_high, count(), sum(v_u64) "
            "FROM p165_data GROUP BY k_high, s_high "
            "ORDER BY k_high ASC, s_high ASC LIMIT 50",
        ),
        (
            "spill_high_card_int_str_full_agg",
            "SELECT count(), sum(c) FROM ("
            "SELECT k_high, s_high, count() AS c "
            "FROM p165_data GROUP BY k_high, s_high"
            ")",
        ),
    ]


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------


class ParityRunner:
    def __init__(
        self,
        bh_bin: str,
        ch_bin: str,
        workdir: str,
        timeout: float,
        setup_timeout: float,
        spill_budget: int,
    ) -> None:
        self.bh_bin = bh_bin
        self.ch_bin = ch_bin
        self.workdir = workdir
        self.bh_state = os.path.join(workdir, "bh_state")
        self.ch_state = os.path.join(workdir, "ch_state")
        self.timeout = timeout
        self.setup_timeout = setup_timeout
        self.spill_budget = spill_budget
        os.makedirs(self.bh_state, exist_ok=True)
        os.makedirs(self.ch_state, exist_ok=True)

    def bh_cmd(self, sql: str, *, spill_budget: Optional[int] = None) -> list[str]:
        cmd = [
            self.bh_bin,
            "--path",
            self.bh_state,
            "--max-memory-usage",
            str(MEMORY_CAP_BYTES),
        ]
        if spill_budget is not None:
            cmd.extend(["--max-bytes-before-external-group-by", str(spill_budget)])
        cmd.extend(["-q", sql])
        return cmd

    def ch_cmd(self, sql: str) -> list[str]:
        return [self.ch_bin, "local", "--path", self.ch_state, "-q", sql]

    def setup(self, rows: int) -> None:
        stmts = build_setup_sql(rows)
        for engine, fn in (("bloodhouse", self.bh_cmd), ("clickhouse", self.ch_cmd)):
            for label, sql in stmts:
                res = run_cmd(fn(sql), timeout=self.setup_timeout)
                if not res.ok:
                    raise RuntimeError(
                        f"setup [{label}] failed on {engine} "
                        f"({res.status}, rc={res.returncode}): "
                        f"{stderr_snippet(res)}\n  cmd: {shlex.join(res.cmd)}"
                    )
        print(f"[SETUP] loaded {rows} rows into p165_data on both engines")

    def run_exact_pair(
        self,
        category: str,
        name: str,
        sql: str,
        *,
        spill_budget: Optional[int] = None,
        check_spill_clean: bool = False,
    ) -> QueryOutcome:
        bh = run_cmd(self.bh_cmd(sql, spill_budget=spill_budget), timeout=self.timeout)
        ch = run_cmd(self.ch_cmd(sql), timeout=self.timeout)

        problems: list[str] = []
        if not bh.ok:
            problems.append(
                f"BH {bh.status} (rc={bh.returncode}): {bh.detail or stderr_snippet(bh)}"
            )
        if not ch.ok:
            problems.append(
                f"CH {ch.status} (rc={ch.returncode}): {ch.detail or stderr_snippet(ch)}"
            )
        if not problems and bh.stdout != ch.stdout:
            problems.append(f"output mismatch:\n{diff_snippet(ch.stdout, bh.stdout)}")

        if check_spill_clean:
            leftover = find_leftover_spill_files(self.bh_state)
            if leftover:
                problems.append(
                    f"leftover spill files in {os.path.join(self.bh_state, 'tmp', 'agg')}: "
                    f"{leftover}"
                )

        return QueryOutcome(
            category=category,
            name=name,
            passed=len(problems) == 0,
            bh_ms=bh.ms,
            ch_ms=ch.ms,
            detail="\n".join(problems),
        )

    def run_unordered_limit(self, q: UnorderedLimitQuery) -> QueryOutcome:
        bh = run_cmd(self.bh_cmd(q.sql), timeout=self.timeout)
        ch_full = run_cmd(self.ch_cmd(q.oracle_sql), timeout=self.timeout)

        problems: list[str] = []
        if not bh.ok:
            problems.append(
                f"BH {bh.status} (rc={bh.returncode}): {bh.detail or stderr_snippet(bh)}"
            )
        if not ch_full.ok:
            problems.append(
                f"CH oracle {ch_full.status} (rc={ch_full.returncode}): "
                f"{ch_full.detail or stderr_snippet(ch_full)}"
            )

        if not problems:
            oracle_rows = parse_tsv_rows(ch_full.stdout)
            oracle_map: dict[tuple[str, ...], tuple[str, ...]] = {}
            for row in oracle_rows:
                oracle_map[row[: q.key_cols]] = row[q.key_cols :]

            expected_count = max(0, min(q.limit, len(oracle_rows) - q.offset))
            bh_rows = parse_tsv_rows(bh.stdout)

            if len(bh_rows) != expected_count:
                problems.append(
                    f"row count mismatch: got {len(bh_rows)}, expected {expected_count} "
                    f"(total groups={len(oracle_rows)}, limit={q.limit}, offset={q.offset})"
                )

            seen_keys: set[tuple[str, ...]] = set()
            for idx, row in enumerate(bh_rows):
                key = row[: q.key_cols]
                aggs = row[q.key_cols :]
                if key in seen_keys:
                    problems.append(f"row {idx}: duplicate key {key!r}")
                    continue
                seen_keys.add(key)
                if key not in oracle_map:
                    problems.append(
                        f"row {idx}: key {key!r} not present in full GROUP BY oracle"
                    )
                    continue
                exp_aggs = oracle_map[key]
                if aggs != exp_aggs:
                    problems.append(
                        f"row {idx}: key {key!r} agg mismatch: got {aggs!r}, expected {exp_aggs!r}"
                    )

        return QueryOutcome(
            category="unordered_limit",
            name=q.name,
            passed=len(problems) == 0,
            bh_ms=bh.ms,
            ch_ms=ch_full.ms,
            detail="\n".join(problems),
        )


def find_leftover_spill_files(bh_state: str) -> list[str]:
    agg_dir = os.path.join(bh_state, "tmp", "agg")
    if not os.path.isdir(agg_dir):
        return []
    found: list[str] = []
    for root, _dirs, files in os.walk(agg_dir):
        for fname in files:
            rel = os.path.relpath(os.path.join(root, fname), agg_dir)
            found.append(rel)
    return sorted(found)


def print_outcome(out: QueryOutcome) -> None:
    status = "PASS" if out.passed else "FAIL"
    print(
        f"[{status}] {out.category:<20} {out.name:<34} "
        f"BH={out.bh_ms:>7.1f}ms  CH={out.ch_ms:>7.1f}ms"
    )
    if not out.passed and out.detail:
        for line in out.detail.splitlines():
            print(f"       {line}")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=(
            "Phase 16.5 ClickHouse 27.1 differential parity suite for bloodhouse-local."
        )
    )
    p.add_argument(
        "--bh-bin",
        default="dist/bloodhouse-local",
        help="BloodHouse binary path (default: dist/bloodhouse-local)",
    )
    p.add_argument(
        "--ch-bin",
        default="oracle/bin/clickhouse",
        help="ClickHouse 27.1 binary path (default: oracle/bin/clickhouse)",
    )
    p.add_argument(
        "--rows",
        type=int,
        default=DEFAULT_ROWS,
        help=f"Synthetic table row count (default: {DEFAULT_ROWS})",
    )
    p.add_argument(
        "--spill-budget",
        type=int,
        default=DEFAULT_SPILL_BUDGET,
        help=(
            "--max-bytes-before-external-group-by value for spill tests "
            f"(default: {DEFAULT_SPILL_BUDGET})"
        ),
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="Per-query timeout seconds (default: 120)",
    )
    p.add_argument(
        "--setup-timeout",
        type=float,
        default=300.0,
        help="Setup query timeout seconds (default: 300)",
    )
    p.add_argument(
        "--workdir",
        default=None,
        help="Optional working directory (must be empty/new)",
    )
    p.add_argument(
        "--keep-workdir",
        action="store_true",
        help="Keep temp working directory after exit",
    )
    p.add_argument(
        "--json-out",
        default=None,
        metavar="PATH",
        help="Optional path to write JSON summary report",
    )
    return p


def main() -> int:
    args = build_parser().parse_args()
    bh_bin = resolve_bin(args.bh_bin)
    ch_bin = resolve_bin(args.ch_bin)

    if not os.path.isfile(bh_bin):
        print(f"error: bloodhouse binary not found: {bh_bin}", file=sys.stderr)
        return 2
    if not os.path.isfile(ch_bin):
        print(f"error: clickhouse binary not found: {ch_bin}", file=sys.stderr)
        return 2
    if args.rows <= 0:
        print("error: --rows must be positive", file=sys.stderr)
        return 2

    created_tmp = False
    if args.workdir is not None:
        workdir = os.path.abspath(args.workdir)
        os.makedirs(workdir, exist_ok=True)
    else:
        workdir = tempfile.mkdtemp(prefix="bh_phase16_5_parity_")
        created_tmp = True

    outcomes: list[QueryOutcome] = []
    try:
        runner = ParityRunner(
            bh_bin=bh_bin,
            ch_bin=ch_bin,
            workdir=workdir,
            timeout=args.timeout,
            setup_timeout=args.setup_timeout,
            spill_budget=args.spill_budget,
        )
        runner.setup(args.rows)

        for q in build_unordered_limit_queries():
            out = runner.run_unordered_limit(q)
            outcomes.append(out)
            print_outcome(out)

        for name, sql in build_key_ordered_queries():
            out = runner.run_exact_pair("key_ordered_limit", name, sql)
            outcomes.append(out)
            print_outcome(out)

        for name, sql in build_soundness_exclusions():
            out = runner.run_exact_pair("soundness_exclusion", name, sql)
            outcomes.append(out)
            print_outcome(out)

        for name, sql in build_uniq_exact_queries():
            out = runner.run_exact_pair("uniq_exact", name, sql)
            outcomes.append(out)
            print_outcome(out)

        for name, sql in build_wide_filter_queries():
            out = runner.run_exact_pair("wide_string_filter", name, sql)
            outcomes.append(out)
            print_outcome(out)

        for name, sql in build_spill_queries():
            out = runner.run_exact_pair(
                "external_spill",
                name,
                sql,
                spill_budget=args.spill_budget,
                check_spill_clean=True,
            )
            outcomes.append(out)
            print_outcome(out)

    except Exception as exc:
        print(f"FATAL: {exc}", file=sys.stderr)
        return 1
    finally:
        if created_tmp and not args.keep_workdir:
            shutil.rmtree(workdir, ignore_errors=True)

    passed = sum(1 for o in outcomes if o.passed)
    failed = len(outcomes) - passed
    print(f"\nSUMMARY: {passed}/{len(outcomes)} passed, {failed} failed")

    if args.json_out:
        report = {
            "bh_bin": bh_bin,
            "ch_bin": ch_bin,
            "rows": args.rows,
            "spill_budget": args.spill_budget,
            "total": len(outcomes),
            "passed": passed,
            "failed": failed,
            "results": [o.to_dict() for o in outcomes],
        }
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)
            fh.write("\n")

    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
