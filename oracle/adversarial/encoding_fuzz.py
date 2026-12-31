#!/usr/bin/env python3
"""Differential encoding, operator, spill, and HTTP status-code fuzzer.

Launches one persistent ``BloodHouseServer`` and one persistent ``ClickHouseServer``
(under ``/home/al/data/adversarial``), populates 5 deterministic dual-compatible
tables (identical rows in both engines via pure SQL without ``rand()``), and runs
weighted randomized differential queries across 10 operator families plus an
optional Bug #4 HTTP fault-injection error-code audit (``--check-error-codes``).

Uses only the Python 3 standard library.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import random
import shutil
import stat
import sys
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import common  # noqa: E402


# ---------------------------------------------------------------------------
# Query specification dataclass
# ---------------------------------------------------------------------------

@dataclass
class QuerySpec:
    family: str
    sql: str
    params: dict[str, str] = field(default_factory=dict)
    ordered: bool = True
    float_cols: frozenset[int] = field(default_factory=frozenset)
    decimal_cols: frozenset[int] = field(default_factory=frozenset)
    has_limit: bool = False
    label: str = ""


# ---------------------------------------------------------------------------
# Deterministic dual-compatible schema & data loading (NO rand()!)
# ---------------------------------------------------------------------------

SCHEMA_DDL: list[tuple[str, str]] = [
    (
        "t_wide_sparse",
        """
        CREATE TABLE t_wide_sparse (
            id UInt64,
            k_grp UInt64,
            sp90_i64 Int64,
            sp95_u32 UInt32,
            sp98_f64 Float64,
            sp99_str String,
            sp999_str String,
            sp99_fs8 FixedString(8),
            n_i32 Nullable(Int32),
            n_str Nullable(String),
            n_dec64 Nullable(Decimal64(2)),
            n_dt64 Nullable(DateTime64(3)),
            n_fs8 Nullable(FixedString(8)),
            lc_str LowCardinality(String),
            lcn_str LowCardinality(Nullable(String)),
            fs16 FixedString(16),
            dt0 DateTime64(0),
            dt3 DateTime64(3),
            dt6 DateTime64(6),
            dt9 DateTime64(9),
            d32 Decimal32(2),
            d64 Decimal64(4),
            d128 Decimal128(6),
            arr_i32 Array(Int32),
            tup Tuple(Int32, String),
            mp Map(String, Int32)
        ) ENGINE = MergeTree()
        ORDER BY id
        SETTINGS index_granularity = 256, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0
        """.strip(),
    ),
    (
        "t_mixed_parts",
        """
        CREATE TABLE t_mixed_parts (
            id UInt64,
            part_tag UInt8,
            k_grp UInt32,
            sp_i64 Int64,
            sp_str String,
            n_i32 Nullable(Int32),
            lc_str LowCardinality(String),
            d64 Decimal64(4),
            dt3 DateTime64(3),
            f64 Float64
        ) ENGINE = MergeTree()
        ORDER BY id
        SETTINGS index_granularity = 256, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0
        """.strip(),
    ),
    (
        "t_compact",
        """
        CREATE TABLE t_compact (
            id UInt64,
            k_grp UInt32,
            sp95_i64 Int64,
            sp98_str String,
            n_str Nullable(String),
            lc_str LowCardinality(String),
            fs8 FixedString(8),
            d32 Decimal32(2),
            dt3 DateTime64(3),
            f64 Float64
        ) ENGINE = MergeTree()
        ORDER BY id
        SETTINGS index_granularity = 256, min_bytes_for_wide_part = 100000000
        """.strip(),
    ),
    (
        "t_dim_join",
        """
        CREATE TABLE t_dim_join (
            dim_id UInt64,
            join_k UInt64,
            join_n_k Nullable(Int32),
            join_str String,
            join_lcn LowCardinality(Nullable(String)),
            join_fs8 FixedString(8),
            d64_s2 Decimal64(2),
            d64_s4 Decimal64(4),
            dt3 DateTime64(3),
            dt6 DateTime64(6),
            dim_val Int64,
            dim_f64 Float64
        ) ENGINE = MergeTree()
        ORDER BY dim_id
        SETTINGS index_granularity = 256, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0
        """.strip(),
    ),
    (
        "t_highcard_agg",
        """
        CREATE TABLE t_highcard_agg (
            id UInt64,
            k_u64 UInt64,
            k_str String,
            k_val String,
            k_n_i32 Nullable(Int32),
            k_lc LowCardinality(String),
            sp_i64 Int64,
            v_i64 Int64,
            v_f64 Float64,
            v_d64 Decimal64(4),
            v_dt3 DateTime64(3)
        ) ENGINE = MergeTree()
        ORDER BY id
        SETTINGS index_granularity = 256, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0
        """.strip(),
    ),
]


def _wide_sparse_insert(offset: int, count: int) -> str:
    n = f"(number + {offset})"
    h = f"cityHash64({n})"
    return f"""
    INSERT INTO t_wide_sparse
    SELECT
        {n} AS id,
        {h} % 512 AS k_grp,
        multiIf({n} % 10 = 0, toInt64({h} % 10000) - 5000, 0) AS sp90_i64,
        multiIf({n} % 20 = 0, toUInt32({h} % 5000), 0) AS sp95_u32,
        multiIf(
            {n} % 50 = 0, toFloat64(toInt64({h} % 2001) - 1000) * 0.25,
            {n} % 50 = 1, toFloat64(-0.0),
            toFloat64(0.0)
        ) AS sp98_f64,
        multiIf({n} % 100 = 0, concat('sp99_', toString({h} % 256)), '') AS sp99_str,
        multiIf({n} % 1000 = 0, concat('sp999_', toString({h} % 64)), '') AS sp999_str,
        multiIf({n} % 100 = 0, toFixedString(concat('f', toString({h} % 99999)), 8), toFixedString('', 8)) AS sp99_fs8,
        if({n} % 5 = 0, NULL, toInt32(toInt64({h} % 1001) - 500)) AS n_i32,
        if({n} % 6 = 0, NULL, concat('ns_', toString({h} % 128))) AS n_str,
        if({n} % 7 = 0, NULL, toDecimal64(toInt64({h} % 20001) - 10000, 2)) AS n_dec64,
        if({n} % 8 = 0, NULL, toDateTime64(1700000000 + ({n} % 86400), 3, 'UTC')) AS n_dt64,
        if({n} % 9 = 0, NULL, toFixedString(concat('n', toString({h} % 9999)), 8)) AS n_fs8,
        concat('lc_', toString({h} % 24)) AS lc_str,
        if({n} % 4 = 0, NULL, concat('lcn_', toString({h} % 16))) AS lcn_str,
        toFixedString(concat('fx_', toString({h} % 1000000)), 16) AS fs16,
        toDateTime64(1700000000 + ({n} % 100000), 0, 'UTC') AS dt0,
        toDateTime64(1700000000 + ({n} % 100000), 3, 'UTC') AS dt3,
        toDateTime64(1700000000 + ({n} % 100000), 6, 'UTC') AS dt6,
        toDateTime64(1700000000 + ({n} % 100000), 9, 'UTC') AS dt9,
        toDecimal32(toInt64({h} % 20001) - 10000, 2) AS d32,
        toDecimal64(toInt64({h} % 200001) - 100000, 4) AS d64,
        toDecimal128(toInt64({h} % 2000001) - 1000000, 6) AS d128,
        if({n} % 5 = 0, [toInt32(0)], [toInt32({h} % 50) - 25, toInt32(intDiv({h}, 256) % 50) - 25]) AS arr_i32,
        tuple(toInt32(toInt64({h} % 200) - 100), concat('t_', toString({h} % 32))) AS tup,
        map(concat('k', toString({h} % 5)), toInt32(toInt64({h} % 100) - 50)) AS mp
    FROM numbers({count})
    """.strip()


def build_load_statements() -> tuple[list[str], dict[str, int]]:
    stmts: list[str] = [
        # t_wide_sparse: 65,536 rows across 2 parts
        _wide_sparse_insert(0, 32768),
        _wide_sparse_insert(32768, 32768),
        # t_mixed_parts: 48,000 rows across 4 unmerged parts (NO OPTIMIZE FINAL!)
        # Part 1: 99% sparse
        """
        INSERT INTO t_mixed_parts
        SELECT
            number AS id,
            toUInt8(1) AS part_tag,
            toUInt32(cityHash64(number) % 256) AS k_grp,
            multiIf(number % 100 = 0, toInt64(cityHash64(number) % 5000) - 2500, 0) AS sp_i64,
            multiIf(number % 100 = 0, concat('p1_', toString(cityHash64(number) % 64)), '') AS sp_str,
            if(number % 100 = 0, toInt32(number % 200) - 100, NULL) AS n_i32,
            multiIf(number % 100 = 0, concat('lc_', toString(number % 10)), 'lc_0') AS lc_str,
            multiIf(number % 100 = 0, toDecimal64(toInt64(number % 1000) - 500, 4), toDecimal64(0, 4)) AS d64,
            toDateTime64(1700000000 + (number % 3600), 3, 'UTC') AS dt3,
            multiIf(number % 100 = 0, toFloat64(number % 77) * 0.5, toFloat64(0.0)) AS f64
        FROM numbers(12000)
        """.strip(),
        # Part 2: 100% dense
        """
        INSERT INTO t_mixed_parts
        SELECT
            number + 12000 AS id,
            toUInt8(2) AS part_tag,
            toUInt32(cityHash64(number + 12000) % 256) AS k_grp,
            toInt64(cityHash64(number + 12000) % 10000) - 5000 AS sp_i64,
            concat('p2_', toString(cityHash64(number + 12000) % 2048)) AS sp_str,
            toInt32(toInt64(cityHash64(number + 12000) % 500) - 250) AS n_i32,
            concat('lc_', toString(cityHash64(number + 12000) % 32)) AS lc_str,
            toDecimal64(toInt64(cityHash64(number + 12000) % 20000) - 10000, 4) AS d64,
            toDateTime64(1700003600 + (number % 3600), 3, 'UTC') AS dt3,
            toFloat64(toInt64(cityHash64(number + 12000) % 500) - 250) * 0.125 AS f64
        FROM numbers(12000)
        """.strip(),
        # Part 3: 100% default/empty
        """
        INSERT INTO t_mixed_parts
        SELECT
            number + 24000 AS id,
            toUInt8(3) AS part_tag,
            toUInt32(0) AS k_grp,
            toInt64(0) AS sp_i64,
            '' AS sp_str,
            CAST(NULL, 'Nullable(Int32)') AS n_i32,
            '' AS lc_str,
            toDecimal64(0, 4) AS d64,
            toDateTime64(1700000000, 3, 'UTC') AS dt3,
            toFloat64(0.0) AS f64
        FROM numbers(12000)
        """.strip(),
        # Part 4: 94% sparse high-card strings
        """
        INSERT INTO t_mixed_parts
        SELECT
            number + 36000 AS id,
            toUInt8(4) AS part_tag,
            toUInt32(cityHash64(number + 36000) % 256) AS k_grp,
            multiIf(number % 16 = 0, toInt64(cityHash64(number + 36000) % 8000) - 4000, 0) AS sp_i64,
            multiIf(number % 16 = 0, concat('p4_hc_', toString(number + 36000)), '') AS sp_str,
            if(number % 16 = 0, toInt32(number % 300) - 150, NULL) AS n_i32,
            multiIf(number % 16 = 0, concat('lc_p4_', toString(number % 40)), '') AS lc_str,
            multiIf(number % 16 = 0, toDecimal64(toInt64(number % 4000) - 2000, 4), toDecimal64(0, 4)) AS d64,
            toDateTime64(1700007200 + (number % 3600), 3, 'UTC') AS dt3,
            multiIf(number % 16 = 0, toFloat64(number % 123) * -0.25, toFloat64(0.0)) AS f64
        FROM numbers(12000)
        """.strip(),
        # t_compact: 12,000 rows
        """
        INSERT INTO t_compact
        SELECT
            number AS id,
            toUInt32(cityHash64(number) % 128) AS k_grp,
            multiIf(number % 20 = 0, toInt64(cityHash64(number) % 4000) - 2000, 0) AS sp95_i64,
            multiIf(number % 50 = 0, concat('cp_', toString(cityHash64(number) % 128)), '') AS sp98_str,
            if(number % 5 = 0, NULL, concat('cn_', toString(cityHash64(number) % 64))) AS n_str,
            concat('clc_', toString(cityHash64(number) % 16)) AS lc_str,
            toFixedString(concat('c', toString(cityHash64(number) % 9999)), 8) AS fs8,
            toDecimal32(toInt64(cityHash64(number) % 10001) - 5000, 2) AS d32,
            toDateTime64(1700000000 + (number % 7200), 3, 'UTC') AS dt3,
            toFloat64(toInt64(cityHash64(number) % 1001) - 500) * 0.5 AS f64
        FROM numbers(12000)
        """.strip(),
        # t_dim_join: 16,384 rows (matching/unmatched keys, NULLs, duplicates, mixed scales)
        """
        INSERT INTO t_dim_join
        SELECT
            number AS dim_id,
            multiIf(number % 4 = 0, (number % 256), number % 4 = 1, 1000 + (number % 512), cityHash64(number) % 512) AS join_k,
            if(number % 5 = 0, NULL, toInt32(toInt64(cityHash64(number) % 601) - 300)) AS join_n_k,
            multiIf(number % 3 = 0, concat('sp99_', toString(cityHash64(number) % 64)), concat('dim_', toString(number % 256))) AS join_str,
            if(number % 6 = 0, NULL, concat('lcn_', toString(number % 16))) AS join_lcn,
            multiIf(number % 20 = 0, toFixedString(concat('f', toString(cityHash64(number) % 999)), 8), toFixedString('', 8)) AS join_fs8,
            toDecimal64(toInt64(cityHash64(number) % 20001) - 10000, 2) AS d64_s2,
            toDecimal64(toInt64(cityHash64(number) % 200001) - 100000, 4) AS d64_s4,
            toDateTime64(1700000000 + (number % 100000), 3, 'UTC') AS dt3,
            toDateTime64(1700000000 + (number % 100000), 6, 'UTC') AS dt6,
            toInt64(cityHash64(number) % 1000) - 500 AS dim_val,
            toFloat64(toInt64(cityHash64(number) % 401) - 200) * 0.25 AS dim_f64
        FROM numbers(16384)
        """.strip(),
        # t_highcard_agg: 120,000 rows (40K distinct u64, 35K distinct strings, 60K distinct values)
        """
        INSERT INTO t_highcard_agg
        SELECT
            number AS id,
            number % 40000 AS k_u64,
            concat('s_', toString(number % 35000)) AS k_str,
            concat('v_', toString(number % 60000)) AS k_val,
            if(number % 7 = 0, NULL, toInt32((number % 10000) - 5000)) AS k_n_i32,
            concat('hlc_', toString(number % 128)) AS k_lc,
            multiIf(number % 20 = 0, toInt64(cityHash64(number) % 5000) - 2500, 0) AS sp_i64,
            toInt64(cityHash64(number) % 1000) - 500 AS v_i64,
            toFloat64(toInt64(cityHash64(number) % 2001) - 1000) * 0.125 AS v_f64,
            toDecimal64(toInt64(cityHash64(number) % 20001) - 10000, 4) AS v_d64,
            toDateTime64(1700000000 + (number % 50000), 3, 'UTC') AS v_dt3
        FROM numbers(120000)
        """.strip(),
    ]
    expected_counts = {
        "t_wide_sparse": 65536,
        "t_mixed_parts": 48000,
        "t_compact": 12000,
        "t_dim_join": 16384,
        "t_highcard_agg": 120000,
    }
    return stmts, expected_counts


def load_tables(
    ch_client: common.PersistentHttpClient,
    bh_client: common.PersistentHttpClient,
    timeout: float = 180.0,
) -> None:
    for tbl, ddl in SCHEMA_DDL:
        for name, cl in (("clickhouse", ch_client), ("bloodhouse", bh_client)):
            st, _hdr, body, _el = cl.query(ddl, timeout=timeout)
            if st != 200:
                raise RuntimeError(
                    f"DDL failed on {name} for {tbl} (HTTP {st}): {body.decode('utf-8', 'replace')[:1000]}"
                )

    stmts, expected_counts = build_load_statements()
    for idx, sql in enumerate(stmts):
        for name, cl in (("clickhouse", ch_client), ("bloodhouse", bh_client)):
            st, _hdr, body, _el = cl.query(sql, timeout=timeout)
            if st != 200:
                raise RuntimeError(
                    f"INSERT #{idx} failed on {name} (HTTP {st}): {body.decode('utf-8', 'replace')[:1000]}"
                )

    for tbl, exp in expected_counts.items():
        ch_st, _, ch_body, _ = ch_client.query(f"SELECT count() FROM {tbl}", timeout=60.0)
        bh_st, _, bh_body, _ = bh_client.query(f"SELECT count() FROM {tbl}", timeout=60.0)
        ch_cnt = ch_body.decode("utf-8", "replace").strip()
        bh_cnt = bh_body.decode("utf-8", "replace").strip()
        if ch_st != 200 or bh_st != 200 or ch_cnt != str(exp) or bh_cnt != str(exp):
            raise RuntimeError(
                f"Row count sanity check failed for {tbl}: expected={exp}, "
                f"ch=({ch_st}, {ch_cnt!r}), bh=({bh_st}, {bh_cnt!r})"
            )
    print(f"==> Loaded & verified 5 deterministic tables: {expected_counts}", flush=True)


# ---------------------------------------------------------------------------
# Weighted randomized query generator (10 operator families)
# ---------------------------------------------------------------------------

FAMILY_WEIGHTS: list[tuple[str, int]] = [
    ("topk_bucket", 12),
    ("adaptive_spill", 10),
    ("str_uniq", 10),
    ("str_multi", 10),
    ("join_grace", 12),
    ("window_qualify", 10),
    ("sort_distinct_limitby", 10),
    ("prewhere_late_mat", 10),
    ("qcc_coherency", 8),
    ("encoding_composite", 8),
]


def _pick_max_threads(rng: random.Random, pool: list[int]) -> str:
    return str(rng.choice(pool))


def gen_topk_bucket(rng: random.Random, mt_pool: list[int]) -> list[QuerySpec]:
    tbl = rng.choice(["t_wide_sparse", "t_mixed_parts", "t_compact"])
    if tbl == "t_wide_sparse":
        cols = [
            ("sp90_i64", False, False),
            ("sp95_u32", False, False),
            ("sp98_f64", True, False),
            ("sp99_str", False, False),
            ("sp999_str", False, False),
            ("sp99_fs8", False, False),
            ("n_i32", False, False),
            ("n_str", False, False),
            ("n_dec64", False, True),
            ("n_dt64", False, False),
            ("lc_str", False, False),
            ("lcn_str", False, False),
            ("d64", False, True),
            ("d128", False, True),
            ("dt6", False, False),
            ("dt9", False, False),
            ("fs16", False, False),
        ]
    elif tbl == "t_mixed_parts":
        cols = [
            ("sp_i64", False, False),
            ("sp_str", False, False),
            ("n_i32", False, False),
            ("lc_str", False, False),
            ("d64", False, True),
            ("dt3", False, False),
            ("f64", True, False),
        ]
    else:
        cols = [
            ("sp95_i64", False, False),
            ("sp98_str", False, False),
            ("n_str", False, False),
            ("lc_str", False, False),
            ("fs8", False, False),
            ("d32", False, True),
            ("dt3", False, False),
            ("f64", True, False),
        ]
    col, is_float, is_dec = rng.choice(cols)
    order_dir = rng.choice(["DESC NULLS FIRST", "DESC NULLS LAST", "ASC NULLS FIRST", "ASC NULLS LAST"])
    limit = rng.choice([5, 16, 32, 100, 250])
    use_where = rng.random() < 0.45
    where = ""
    if use_where:
        if tbl == "t_wide_sparse":
            where = rng.choice([
                "WHERE id % 3 != 0",
                "WHERE k_grp < 256",
                "WHERE n_i32 IS NOT NULL",
                "WHERE sp90_i64 != 0",
            ])
        elif tbl == "t_mixed_parts":
            where = rng.choice(["WHERE part_tag IN (1, 2, 4)", "WHERE part_tag != 3", "WHERE sp_i64 != 0"])
        else:
            where = rng.choice(["WHERE id % 2 = 0", "WHERE k_grp < 64"])
    mode = rng.choice(["plain", "groupby"])
    mt = _pick_max_threads(rng, mt_pool)
    if mode == "plain":
        # Include id tie-breaker for strict deterministic ordering.
        sql = f"SELECT id, {col} FROM {tbl} {where} ORDER BY {col} {order_dir}, id ASC LIMIT {limit}"
        return [QuerySpec(
            family="topk_bucket",
            sql=sql,
            params={"max_threads": mt},
            ordered=True,
            float_cols=frozenset([1]) if is_float else frozenset(),
            decimal_cols=frozenset([1]) if is_dec else frozenset(),
            has_limit=True,
        )]
    sql = (
        f"SELECT {col}, count() AS c FROM {tbl} {where} "
        f"GROUP BY {col} ORDER BY c DESC, {col} {order_dir} LIMIT {limit}"
    )
    return [QuerySpec(
        family="topk_bucket",
        sql=sql,
        params={"max_threads": mt},
        ordered=True,
        float_cols=frozenset([0]) if is_float else frozenset(),
        decimal_cols=frozenset([0]) if is_dec else frozenset(),
        has_limit=True,
    )]


def gen_adaptive_spill(rng: random.Random, mt_pool: list[int]) -> list[QuerySpec]:
    spill_bytes = rng.choice(["262144", "524288", "1048576"])
    mt = _pick_max_threads(rng, mt_pool)
    variant = rng.choice(["u64_multi", "str_multi", "mixed_sparse_nullable", "wide_sparse_key"])
    if variant == "u64_multi":
        where = rng.choice(["", "WHERE id % 2 = 0", "WHERE sp_i64 != 0", "WHERE k_n_i32 IS NOT NULL"])
        sql = (
            f"SELECT k_u64, count() AS c, sum(v_i64) AS s, min(v_i64) AS mn, max(v_i64) AS mx "
            f"FROM t_highcard_agg {where} GROUP BY k_u64 ORDER BY k_u64 ASC LIMIT {rng.choice([50, 200, 1000])}"
        )
        return [QuerySpec(
            family="adaptive_spill",
            sql=sql,
            params={"max_threads": mt, "max_bytes_before_external_group_by": spill_bytes},
            ordered=True,
            has_limit=True,
        )]
    if variant == "str_multi":
        where = rng.choice(["", "WHERE id % 3 != 1", "WHERE k_n_i32 IS NOT NULL"])
        sql = (
            f"SELECT k_str, count() AS c, sum(sp_i64) AS sp_s, sum(v_d64) AS ds "
            f"FROM t_highcard_agg {where} GROUP BY k_str ORDER BY k_str ASC LIMIT {rng.choice([50, 200])}"
        )
        return [QuerySpec(
            family="adaptive_spill",
            sql=sql,
            params={"max_threads": mt, "max_bytes_before_external_group_by": spill_bytes},
            ordered=True,
            decimal_cols=frozenset([3]),
            has_limit=True,
        )]
    if variant == "mixed_sparse_nullable":
        sql = (
            "SELECT k_u64, k_n_i32, count() AS c, sum(sp_i64) AS s, avg(v_f64) AS a "
            "FROM t_highcard_agg GROUP BY k_u64, k_n_i32 "
            "ORDER BY k_u64 ASC, k_n_i32 ASC NULLS FIRST LIMIT 150"
        )
        return [QuerySpec(
            family="adaptive_spill",
            sql=sql,
            params={"max_threads": mt, "max_bytes_before_external_group_by": spill_bytes},
            ordered=True,
            float_cols=frozenset([4]),
            has_limit=True,
        )]
    sql = (
        "SELECT id % 20000 AS gk, sp90_i64, count() AS c, sum(d64) AS sd "
        "FROM t_wide_sparse WHERE n_i32 IS NOT NULL OR sp99_str != '' "
        "GROUP BY gk, sp90_i64 ORDER BY gk ASC, sp90_i64 ASC LIMIT 200"
    )
    return [QuerySpec(
        family="adaptive_spill",
        sql=sql,
        params={"max_threads": mt, "max_bytes_before_external_group_by": spill_bytes},
        ordered=True,
        decimal_cols=frozenset([3]),
        has_limit=True,
    )]


def gen_str_uniq(rng: random.Random, mt_pool: list[int]) -> list[QuerySpec]:
    mt = _pick_max_threads(rng, mt_pool)
    variant = rng.choice(["highcard_str", "highcard_u64", "mixed_parts", "wide_sparse"])
    if variant == "highcard_str":
        key = rng.choice(["k_lc", "k_u64 % 500", "k_n_i32"])
        target = rng.choice(["k_str", "k_val"])
        sql = (
            f"SELECT {key} AS gk, uniqExact({target}) AS u, count() AS c "
            f"FROM t_highcard_agg GROUP BY gk ORDER BY gk ASC NULLS FIRST LIMIT 100"
        )
    elif variant == "highcard_u64":
        where = rng.choice(["", "WHERE id < 90000", "WHERE k_n_i32 IS NOT NULL"])
        sql = (
            f"SELECT uniqExact(k_u64), uniqExact(k_str), uniqExact(k_val) "
            f"FROM t_highcard_agg {where}"
        )
    elif variant == "mixed_parts":
        sql = (
            "SELECT part_tag, uniqExact(sp_str), uniqExact(lc_str), uniqExact(n_i32) "
            "FROM t_mixed_parts GROUP BY part_tag ORDER BY part_tag ASC"
        )
    else:
        col = rng.choice(["sp99_str", "n_str", "lc_str", "lcn_str", "sp99_fs8", "fs16"])
        sql = (
            f"SELECT k_grp % 64 AS gk, uniqExact({col}) AS u "
            f"FROM t_wide_sparse GROUP BY gk ORDER BY gk ASC"
        )
    return [QuerySpec(
        family="str_uniq",
        sql=sql,
        params={"max_threads": mt, "max_bytes_before_external_group_by": "0"},
        ordered=True,
        has_limit="LIMIT" in sql,
    )]


def gen_str_multi(rng: random.Random, mt_pool: list[int]) -> list[QuerySpec]:
    mt = _pick_max_threads(rng, mt_pool)
    tbl = rng.choice(["t_highcard_agg", "t_wide_sparse", "t_mixed_parts"])
    if tbl == "t_highcard_agg":
        key = rng.choice(["k_str", "k_val", "k_lc"])
        having = rng.choice(["HAVING c >= 2", "HAVING c >= 3 AND s > -10000", "HAVING mn < mx", ""])
        sql = (
            f"SELECT {key}, count() AS c, sum(v_i64) AS s, avg(v_f64) AS a, min(v_i64) AS mn, max(v_i64) AS mx "
            f"FROM t_highcard_agg GROUP BY {key} {having} ORDER BY {key} ASC LIMIT 120"
        )
        return [QuerySpec(
            family="str_multi",
            sql=sql,
            params={"max_threads": mt, "max_bytes_before_external_group_by": "0"},
            ordered=True,
            float_cols=frozenset([3]),
            has_limit=True,
        )]
    if tbl == "t_wide_sparse":
        key = rng.choice(["sp99_str", "n_str", "lc_str", "lcn_str"])
        having = rng.choice(["HAVING c > 5", "HAVING c >= 1 AND s != 0", ""])
        sql = (
            f"SELECT {key}, count() AS c, sum(sp90_i64) AS s, avg(sp98_f64) AS a, min(d32) AS mn, max(d32) AS mx "
            f"FROM t_wide_sparse GROUP BY {key} {having} ORDER BY {key} ASC NULLS FIRST LIMIT 100"
        )
        return [QuerySpec(
            family="str_multi",
            sql=sql,
            params={"max_threads": mt, "max_bytes_before_external_group_by": "0"},
            ordered=True,
            float_cols=frozenset([3]),
            decimal_cols=frozenset([4, 5]),
            has_limit=True,
        )]
    sql = (
        "SELECT sp_str, count() AS c, sum(sp_i64) AS s, avg(f64) AS a, min(sp_i64) AS mn, max(sp_i64) AS mx "
        "FROM t_mixed_parts GROUP BY sp_str HAVING c >= 1 ORDER BY sp_str ASC LIMIT 100"
    )
    return [QuerySpec(
        family="str_multi",
        sql=sql,
        params={"max_threads": mt, "max_bytes_before_external_group_by": "0"},
        ordered=True,
        float_cols=frozenset([3]),
        has_limit=True,
    )]


def gen_join_grace(rng: random.Random, mt_pool: list[int]) -> list[QuerySpec]:
    mt = _pick_max_threads(rng, mt_pool)
    join_type = rng.choice(["INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"])
    use_nulls = rng.choice(["0", "1"])
    # Always bound below the table byte sizes so BloodHouse exercises Grace Hash Join spilling.
    join_mem = rng.choice(["65536", "262144"])
    key_kind = rng.choice(["u64", "decimal_mixed", "dt_mixed", "fixed_string", "lcn", "nullable_int"])
    params = {
        "max_threads": mt,
        "join_use_nulls": use_nulls,
        "max_bytes_in_join": join_mem,
    }

    # Bound join multiplicity to avoid multi-million/billion-row explosions while keeping
    # the build side above max_bytes_in_join so Grace Hash Join spills on every join.
    if key_kind == "u64":
        left_src = "(SELECT * FROM t_wide_sparse WHERE id < 8192)"
        right_src = "(SELECT * FROM t_dim_join WHERE dim_id < 8192)"
        on = "l.k_grp = r.join_k"
    elif key_kind == "decimal_mixed":
        left_src = "t_wide_sparse"
        right_src = "t_dim_join"
        on = "l.d64 = r.d64_s2"
    elif key_kind == "dt_mixed":
        left_src = "t_wide_sparse"
        right_src = "t_dim_join"
        on = "l.dt3 = r.dt6"
    elif key_kind == "fixed_string":
        # sp99_fs8 is 99% '' and join_fs8 is 95% ''; bucket by id % 16384 to cap '' multiplicity (~1x left).
        left_src = "t_wide_sparse"
        right_src = "t_dim_join"
        on = "l.sp99_fs8 = r.join_fs8 AND l.id % 16384 = r.dim_id % 16384"
    elif key_kind == "lcn":
        # lcn_str / join_lcn have only 16 non-null values; bucket by id % 512 to cap multiplicity (~1.3x left).
        left_src = "t_wide_sparse"
        right_src = "t_dim_join"
        on = "l.lcn_str = r.join_lcn AND l.id % 512 = r.dim_id % 512"
    else:
        left_src = "(SELECT * FROM t_wide_sparse WHERE id < 8192)"
        right_src = "(SELECT * FROM t_dim_join WHERE dim_id < 8192)"
        on = "l.n_i32 = r.join_n_k"

    if join_type in ("LEFT SEMI", "LEFT ANTI"):
        sql = (
            f"SELECT count(), sum(l.sp90_i64), max(l.k_grp) "
            f"FROM {left_src} AS l {join_type} JOIN {right_src} AS r ON {on}"
        )
        return [QuerySpec(family="join_grace", sql=sql, params=params, ordered=False)]

    mode = rng.choice(["agg", "rows"])
    if mode == "agg":
        sql = (
            f"SELECT count(), count(r.dim_id), sum(l.sp90_i64), sum(r.dim_val) "
            f"FROM {left_src} AS l {join_type} JOIN {right_src} AS r ON {on}"
        )
        return [QuerySpec(family="join_grace", sql=sql, params=params, ordered=False)]

    # Deterministic ordered sample of joined rows.
    sql = (
        f"SELECT l.id, r.dim_id, l.k_grp, r.join_k, l.n_str, r.join_lcn "
        f"FROM {left_src} AS l "
        f"{join_type} JOIN {right_src} AS r ON {on} "
        f"ORDER BY l.id ASC NULLS FIRST, r.dim_id ASC NULLS FIRST, l.k_grp ASC NULLS FIRST, r.join_k ASC NULLS FIRST LIMIT 100"
    )
    return [QuerySpec(family="join_grace", sql=sql, params=params, ordered=True, has_limit=True)]


def gen_window_qualify(rng: random.Random, mt_pool: list[int]) -> list[QuerySpec]:
    mt = _pick_max_threads(rng, mt_pool)
    variant = rng.choice(["rank_family", "frame_rows", "frame_range", "lag_lead", "qualify"])
    if variant == "rank_family":
        sql = (
            "SELECT id, k_grp, sp90_i64, "
            "row_number() OVER (PARTITION BY k_grp ORDER BY sp90_i64 DESC, id ASC) AS rn, "
            "rank() OVER (PARTITION BY k_grp ORDER BY sp90_i64 DESC) AS rnk, "
            "dense_rank() OVER (PARTITION BY k_grp ORDER BY sp90_i64 DESC) AS drnk "
            "FROM t_wide_sparse WHERE id < 4096 "
            "ORDER BY id ASC LIMIT 200"
        )
        return [QuerySpec(family="window_qualify", sql=sql, params={"max_threads": mt}, ordered=True, has_limit=True)]
    if variant == "frame_rows":
        frame = rng.choice([
            "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING",
            "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW",
        ])
        sql = (
            f"SELECT id, k_grp, "
            f"sum(sp90_i64) OVER (PARTITION BY k_grp ORDER BY id ASC {frame}) AS ws, "
            f"count() OVER (PARTITION BY k_grp ORDER BY id ASC {frame}) AS wc, "
            f"min(sp90_i64) OVER (PARTITION BY k_grp ORDER BY id ASC {frame}) AS wmn, "
            f"max(sp90_i64) OVER (PARTITION BY k_grp ORDER BY id ASC {frame}) AS wmx, "
            f"avg(sp98_f64) OVER (PARTITION BY k_grp ORDER BY id ASC {frame}) AS wa "
            f"FROM t_wide_sparse WHERE id < 4096 ORDER BY id ASC LIMIT 200"
        )
        return [QuerySpec(
            family="window_qualify",
            sql=sql,
            params={"max_threads": mt},
            ordered=True,
            float_cols=frozenset([6]),
            has_limit=True,
        )]
    if variant == "frame_range":
        sql = (
            "SELECT id, part_tag, sp_i64, "
            "sum(sp_i64) OVER (PARTITION BY part_tag ORDER BY sp_i64 ASC RANGE BETWEEN 100 PRECEDING AND 100 FOLLOWING) AS rs, "
            "count() OVER (PARTITION BY part_tag ORDER BY sp_i64 ASC RANGE BETWEEN 100 PRECEDING AND 100 FOLLOWING) AS rc "
            "FROM t_mixed_parts WHERE id % 16 = 0 "
            "ORDER BY id ASC LIMIT 200"
        )
        return [QuerySpec(family="window_qualify", sql=sql, params={"max_threads": mt}, ordered=True, has_limit=True)]
    if variant == "lag_lead":
        sql = (
            "SELECT id, k_grp, sp_i64, "
            "lagInFrame(sp_i64, 1, -999) OVER (PARTITION BY k_grp ORDER BY id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS lg, "
            "leadInFrame(sp_i64, 1, 999) OVER (PARTITION BY k_grp ORDER BY id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS ld "
            "FROM t_mixed_parts WHERE id < 5000 "
            "ORDER BY id ASC LIMIT 200"
        )
        return [QuerySpec(family="window_qualify", sql=sql, params={"max_threads": mt}, ordered=True, has_limit=True)]
    # QUALIFY
    qual_k = rng.choice([1, 2, 3])
    sql = (
        f"SELECT id, k_grp, sp90_i64, "
        f"row_number() OVER (PARTITION BY k_grp ORDER BY sp90_i64 DESC, id ASC) AS rn "
        f"FROM t_wide_sparse WHERE id < 8192 "
        f"QUALIFY rn <= {qual_k} "
        f"ORDER BY k_grp ASC, rn ASC LIMIT 200"
    )
    return [QuerySpec(family="window_qualify", sql=sql, params={"max_threads": mt}, ordered=True, has_limit=True)]


def gen_sort_distinct_limitby(rng: random.Random, mt_pool: list[int]) -> list[QuerySpec]:
    mt = _pick_max_threads(rng, mt_pool)
    spill = rng.choice(["0", "262144", "524288"])
    variant = rng.choice(["ext_sort", "distinct", "limit_by"])
    if variant == "ext_sort":
        col = rng.choice(["k_str", "k_val", "v_d64", "v_dt3", "k_n_i32"])
        direction = rng.choice(["ASC NULLS FIRST", "DESC NULLS LAST"])
        sql = (
            f"SELECT id, {col}, v_i64 FROM t_highcard_agg "
            f"ORDER BY {col} {direction}, id ASC LIMIT {rng.choice([100, 500, 2000])}"
        )
        return [QuerySpec(
            family="sort_distinct_limitby",
            sql=sql,
            params={"max_threads": mt, "max_bytes_before_external_sort": spill},
            ordered=True,
            decimal_cols=frozenset([1]) if col == "v_d64" else frozenset(),
            has_limit=True,
        )]
    if variant == "distinct":
        cols = rng.choice([
            "k_grp, sp99_str",
            "k_grp, lc_str, lcn_str",
            "part_tag, sp_str, n_i32",
        ])
        tbl = "t_mixed_parts" if "part_tag" in cols else "t_wide_sparse"
        order_cols = ", ".join(f"{c.strip()} ASC NULLS FIRST" for c in cols.split(","))
        sql = f"SELECT DISTINCT {cols} FROM {tbl} ORDER BY {order_cols} LIMIT 300"
        return [QuerySpec(
            family="sort_distinct_limitby",
            sql=sql,
            params={"max_threads": mt, "max_bytes_before_external_distinct": spill},
            ordered=True,
            has_limit=True,
        )]
    n_per = rng.choice([1, 2, 3])
    sql = (
        f"SELECT k_grp, id, sp90_i64, lc_str FROM t_wide_sparse "
        f"ORDER BY k_grp ASC, sp90_i64 DESC, id ASC "
        f"LIMIT {n_per} BY k_grp LIMIT 300"
    )
    return [QuerySpec(
        family="sort_distinct_limitby",
        sql=sql,
        params={"max_threads": mt, "max_bytes_before_external_limit_by": spill},
        ordered=True,
        has_limit=True,
    )]


def gen_prewhere_late_mat(rng: random.Random, mt_pool: list[int]) -> list[QuerySpec]:
    mt = _pick_max_threads(rng, mt_pool)
    tbl = rng.choice(["t_wide_sparse", "t_mixed_parts", "t_compact"])
    if tbl == "t_wide_sparse":
        pw = rng.choice([
            "sp90_i64 != 0",
            "sp99_str != ''",
            "length(sp999_str) > 0",
            "n_i32 IS NULL",
            "n_str IS NOT NULL",
            "lc_str = 'lc_3'",
            "lcn_str IS NULL",
            "empty(sp99_str) = 0",
            "sp95_u32 > 1000",
        ])
        wh = rng.choice([
            "k_grp < 300",
            "d32 >= 0",
            "id % 2 = 0",
            "length(fs16) > 0",
        ])
        sql = (
            f"SELECT id, k_grp, sp90_i64, sp99_str, n_str, lc_str, d64, dt3 "
            f"FROM t_wide_sparse PREWHERE {pw} WHERE {wh} ORDER BY id ASC LIMIT 200"
        )
        dec_cols = frozenset([6])
    elif tbl == "t_mixed_parts":
        pw = rng.choice(["sp_i64 != 0", "sp_str != ''", "empty(sp_str) = 1", "n_i32 IS NULL", "lc_str = ''"])
        wh = rng.choice(["part_tag IN (1, 2, 3, 4)", "k_grp < 128", "d64 >= 0"])
        sql = (
            f"SELECT id, part_tag, sp_i64, sp_str, n_i32, d64 "
            f"FROM t_mixed_parts PREWHERE {pw} WHERE {wh} ORDER BY id ASC LIMIT 200"
        )
        dec_cols = frozenset([5])
    else:
        pw = rng.choice(["sp95_i64 != 0", "sp98_str != ''", "n_str IS NULL", "lc_str = 'clc_1'"])
        wh = rng.choice(["k_grp < 80", "id % 3 = 0"])
        sql = (
            f"SELECT id, k_grp, sp95_i64, sp98_str, n_str, d32 "
            f"FROM t_compact PREWHERE {pw} WHERE {wh} ORDER BY id ASC LIMIT 200"
        )
        dec_cols = frozenset([5])
    return [QuerySpec(
        family="prewhere_late_mat",
        sql=sql,
        params={"max_threads": mt},
        ordered=True,
        decimal_cols=dec_cols,
        has_limit=True,
    )]


def gen_qcc_coherency(rng: random.Random, mt_pool: list[int]) -> list[QuerySpec]:
    """Correlated sequence testing QueryConditionCache coherency:
    1) selective query, 2) repeated query, 3) LIMIT 1, 4) full count(), 5) flipped predicate!
    """
    mt = _pick_max_threads(rng, mt_pool)
    pred = rng.choice([
        "sp999_str != ''",
        "sp99_str = 'sp99_7'",
        "k_grp = 42",
        "sp90_i64 > 4000",
        "n_i32 IS NOT NULL AND n_i32 > 450",
        "lc_str = 'lc_5' AND sp95_u32 > 2000",
    ])
    params = {"max_threads": mt}
    return [
        QuerySpec(
            family="qcc_coherency",
            label="qcc_sel_1",
            sql=f"SELECT id, k_grp, sp90_i64 FROM t_wide_sparse WHERE ({pred}) ORDER BY id ASC",
            params=params,
            ordered=True,
        ),
        QuerySpec(
            family="qcc_coherency",
            label="qcc_sel_repeat",
            sql=f"SELECT id, k_grp, sp90_i64 FROM t_wide_sparse WHERE ({pred}) ORDER BY id ASC",
            params=params,
            ordered=True,
        ),
        QuerySpec(
            family="qcc_coherency",
            label="qcc_limit1",
            sql=f"SELECT id, k_grp, sp90_i64 FROM t_wide_sparse WHERE ({pred}) ORDER BY id ASC LIMIT 1",
            params=params,
            ordered=True,
            has_limit=True,
        ),
        QuerySpec(
            family="qcc_coherency",
            label="qcc_full_count",
            sql=f"SELECT count() FROM t_wide_sparse WHERE ({pred})",
            params=params,
            ordered=True,
        ),
        QuerySpec(
            family="qcc_coherency",
            label="qcc_flipped",
            sql=f"SELECT count() FROM t_wide_sparse WHERE NOT ({pred})",
            params=params,
            ordered=True,
        ),
    ]


def gen_encoding_composite(rng: random.Random, mt_pool: list[int]) -> list[QuerySpec]:
    mt = _pick_max_threads(rng, mt_pool)
    variant = rng.choice(["array_join", "map_access", "tuple_access", "decimal_dt64", "fixed_string", "neg_decimal"])
    if variant == "array_join":
        sql = (
            "SELECT id, x FROM t_wide_sparse ARRAY JOIN arr_i32 AS x "
            "WHERE id < 1000 ORDER BY id ASC, x ASC LIMIT 200"
        )
        return [QuerySpec(family="encoding_composite", sql=sql, params={"max_threads": mt}, ordered=True, has_limit=True)]
    if variant == "map_access":
        k = f"k{rng.randint(0, 4)}"
        sql = (
            f"SELECT id, mp['{k}'], mapKeys(mp), mapValues(mp) "
            f"FROM t_wide_sparse WHERE id < 500 ORDER BY id ASC LIMIT 150"
        )
        return [QuerySpec(family="encoding_composite", sql=sql, params={"max_threads": mt}, ordered=True, has_limit=True)]
    if variant == "tuple_access":
        sql = (
            "SELECT id, tup.1, tup.2, tup FROM t_wide_sparse "
            "WHERE id < 500 ORDER BY id ASC LIMIT 150"
        )
        return [QuerySpec(family="encoding_composite", sql=sql, params={"max_threads": mt}, ordered=True, has_limit=True)]
    if variant == "decimal_dt64":
        sql = (
            "SELECT k_grp % 32 AS gk, sum(d32), sum(d64), sum(d128), min(dt0), max(dt3), min(dt6), max(dt9) "
            "FROM t_wide_sparse GROUP BY gk ORDER BY gk ASC"
        )
        return [QuerySpec(
            family="encoding_composite",
            sql=sql,
            params={"max_threads": mt},
            ordered=True,
            decimal_cols=frozenset([1, 2, 3]),
        )]
    if variant == "fixed_string":
        sql = (
            "SELECT id, sp99_fs8, n_fs8, fs16, length(fs16) "
            "FROM t_wide_sparse WHERE id < 1000 ORDER BY sp99_fs8 DESC, id ASC LIMIT 150"
        )
        return [QuerySpec(family="encoding_composite", sql=sql, params={"max_threads": mt}, ordered=True, has_limit=True)]
    sql = (
        "SELECT id, d32, d64, d128, n_dec64 FROM t_wide_sparse "
        "WHERE d32 < 0 AND d64 < 0 ORDER BY d128 ASC, id ASC LIMIT 150"
    )
    return [QuerySpec(
        family="encoding_composite",
        sql=sql,
        params={"max_threads": mt},
        ordered=True,
        decimal_cols=frozenset([1, 2, 3, 4]),
        has_limit=True,
    )]


GENERATORS = {
    "topk_bucket": gen_topk_bucket,
    "adaptive_spill": gen_adaptive_spill,
    "str_uniq": gen_str_uniq,
    "str_multi": gen_str_multi,
    "join_grace": gen_join_grace,
    "window_qualify": gen_window_qualify,
    "sort_distinct_limitby": gen_sort_distinct_limitby,
    "prewhere_late_mat": gen_prewhere_late_mat,
    "qcc_coherency": gen_qcc_coherency,
    "encoding_composite": gen_encoding_composite,
}


def build_query_batches(total_queries: int, seed: int, mt_pool: list[int]) -> list[list[QuerySpec]]:
    """Build deterministic units of work (1-query items or correlated QCC sequences)."""
    rng = random.Random(seed)
    names = [n for n, _ in FAMILY_WEIGHTS]
    weights = [w for _, w in FAMILY_WEIGHTS]
    batches: list[list[QuerySpec]] = []
    count = 0
    while count < total_queries:
        fam = rng.choices(names, weights=weights, k=1)[0]
        seq = GENERATORS[fam](rng, mt_pool)
        if count + len(seq) > total_queries and len(seq) > 1:
            seq = seq[: total_queries - count]
        batches.append(seq)
        count += len(seq)
    return batches


# ---------------------------------------------------------------------------
# Status classification & Bug #4 HTTP fault-injection audit
# ---------------------------------------------------------------------------

def classify_pair(
    spec: QuerySpec,
    ch_status: int,
    ch_body: bytes,
    bh_status: int,
    bh_body: bytes,
) -> tuple[bool, str, str]:
    """Return ``(ok, verdict, diff_str)`` with strict HTTP status-code audit."""
    if ch_status == 200 and bh_status == 200:
        ch_text = ch_body.decode("utf-8", "replace")
        bh_text = bh_body.decode("utf-8", "replace")
        ok, diff = common.compare_results(
            ch_text,
            bh_text,
            ordered=spec.ordered,
            float_cols=spec.float_cols,
            decimal_cols=spec.decimal_cols,
            has_limit=spec.has_limit,
        )
        return (True, "pass", "") if ok else (False, "mismatch", diff)

    ch_err = ch_body.decode("utf-8", "replace")[:600]
    bh_err = bh_body.decode("utf-8", "replace")[:600]
    if ch_status == 200 and bh_status == 400:
        return False, "unexpected_400", f"CH=200 BH=400\nbh_err={bh_err}"
    if ch_status == 200 and bh_status == 500:
        return False, "unexpected_500", f"CH=200 BH=500\nbh_err={bh_err}"
    if ch_status == 400 and bh_status == 500:
        return False, "status_class_mismatch", f"CH=400 BH=500\nch_err={ch_err}\nbh_err={bh_err}"
    if ch_status != bh_status:
        return False, "other_status_mismatch", f"CH={ch_status} BH={bh_status}\nch_err={ch_err}\nbh_err={bh_err}"
    return True, "expected_error_match", ""


def run_error_code_audit(data_root: str) -> dict[str, Any]:
    """Bug #4 HTTP fault injection: unwritable spill dir MUST return HTTP 500 (not 400)."""
    print("==> Running Bug #4 HTTP error-code fault injection audit ...", flush=True)
    run_dir = common.ensure_adv_dir(f"err_audit_{int(time.time())}_{os.getpid()}", base=data_root)
    db_dir = os.path.join(run_dir, "bh_db")
    ro_spill_dir = os.path.join(run_dir, "ro_spill")
    os.makedirs(db_dir, exist_ok=True)
    os.makedirs(ro_spill_dir, exist_ok=True)
    orig_mode = stat.S_IMODE(os.stat(ro_spill_dir).st_mode)
    checks: list[dict[str, Any]] = []
    passed_all = True

    try:
        # Phase 1: create & load data before locking spill dir (or directly chmod 0555 since
        # BloodHouse only writes to spill dir when spilling).
        os.chmod(ro_spill_dir, 0o555)
        stderr_log = os.path.join(run_dir, "bh_audit.stderr.log")
        with common.BloodHouseServer(
            db_dir,
            threads=2,
            http_workers=4,
            merge_threads=0,
            spill_dir=ro_spill_dir,
            stderr_log=stderr_log,
        ) as srv:
            cl = srv.client(timeout=60.0)
            try:
                st, _, body, _ = cl.query(
                    """
                    CREATE TABLE t_fault (
                        id UInt64,
                        s String,
                        v Int64
                    ) ENGINE = MergeTree() ORDER BY id
                    """
                )
                if st != 200:
                    raise RuntimeError(f"fault audit DDL failed ({st}): {body[:300]!r}")
                st, _, body, _ = cl.query(
                    """
                    INSERT INTO t_fault
                    SELECT
                        number,
                        concat(repeat('x', 48), '_', toString(cityHash64(number)), '_', toString(number)),
                        toInt64(number % 1000)
                    FROM numbers(80000)
                    """
                )
                if st != 200:
                    raise RuntimeError(f"fault audit INSERT failed ({st}): {body[:300]!r}")

                # Note: omit LIMIT on GROUP BY and SORT so they run full external
                # aggregation / sort (and genuinely spill into ro_spill) rather than
                # taking in-memory Top-K fast paths.
                cases = [
                    (
                        "spill_group_by_500",
                        "SELECT s, count(), sum(v) FROM t_fault GROUP BY s ORDER BY s",
                        {"max_bytes_before_external_group_by": "65536", "max_threads": "1"},
                        500,
                        ("Code: 172.", "Code: 76."),
                    ),
                    (
                        "spill_sort_500",
                        "SELECT id, s, v FROM t_fault ORDER BY s DESC, id DESC",
                        {"max_bytes_before_external_sort": "65536", "max_threads": "1"},
                        500,
                        ("Code: 172.", "Code: 76."),
                    ),
                    (
                        "spill_join_500",
                        "SELECT count() FROM t_fault AS l INNER JOIN t_fault AS r ON l.s = r.s",
                        {"max_bytes_in_join": "65536", "max_threads": "1"},
                        500,
                        ("Code: 172.", "Code: 76."),
                    ),
                    (
                        "bad_type_arg_400",
                        "SELECT sum('abc')",
                        {},
                        400,
                        (),
                    ),
                    (
                        "missing_column_400",
                        "SELECT no_col FROM t_fault",
                        {},
                        400,
                        (),
                    ),
                ]
                for name, sql, params, expected_status, expected_codes in cases:
                    st, _hdr, body, el = cl.query(sql, params=params, timeout=60.0)
                    text = body.decode("utf-8", "replace")
                    code_ok = (not expected_codes) or any(code in text for code in expected_codes)
                    ok = (st == expected_status) and code_ok
                    if not ok:
                        passed_all = False
                    entry = {
                        "name": name,
                        "expected_http_status": expected_status,
                        "actual_http_status": st,
                        "expected_codes": list(expected_codes),
                        "passed": ok,
                        "elapsed_s": round(el, 4),
                        "body_snippet": text[:400],
                    }
                    checks.append(entry)
                    flag = "PASS" if ok else "FAIL"
                    print(
                        f"  [{flag}] {name}: expected={expected_status} actual={st} "
                        f"body={entry['body_snippet']!r}",
                        flush=True,
                    )
            finally:
                cl.close()
    finally:
        try:
            os.chmod(ro_spill_dir, orig_mode | 0o700)
        except OSError:
            pass
        shutil.rmtree(run_dir, ignore_errors=True)

    return {"passed": passed_all, "checks": checks}


# ---------------------------------------------------------------------------
# Scoreboard & CLI
# ---------------------------------------------------------------------------

def print_scoreboard(
    summary: dict[str, Any],
    family_stats: dict[str, Counter[str]],
    err_audit: dict[str, Any] | None,
) -> None:
    print("\n================ ENCODING FUZZ SCOREBOARD ================")
    print(
        f"Total={summary['executed']}  Passed={summary['passed']}  Failed={summary['failed']}  "
        f"StoppedEarly={summary['stopped_early']}  Elapsed={summary['elapsed_s']:.2f}s"
    )
    print(f"Verdicts: {summary['verdicts']}")
    print(f"{'Family':<24} {'Total':>7} {'Pass':>7} {'Fail':>7} {'TopFail':<22}")
    print("-" * 70)
    for fam in sorted(family_stats.keys()):
        ctr = family_stats[fam]
        total = sum(ctr.values())
        ok = ctr.get("pass", 0) + ctr.get("expected_error_match", 0)
        fail = total - ok
        fail_kinds = [(k, v) for k, v in ctr.items() if k not in ("pass", "expected_error_match")]
        top_fail = max(fail_kinds, key=lambda kv: kv[1])[0] if fail_kinds else "-"
        print(f"{fam:<24} {total:>7} {ok:>7} {fail:>7} {top_fail:<22}")
    if err_audit is not None:
        print(f"\nBug #4 Error-Code Audit: {'PASS' if err_audit['passed'] else 'FAIL'}")
        for c in err_audit["checks"]:
            mark = "PASS" if c["passed"] else "FAIL"
            print(f"  [{mark}] {c['name']}: expected={c['expected_http_status']} actual={c['actual_http_status']}")
    print("==========================================================\n", flush=True)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="BloodHouse adversarial encoding/operator differential fuzzer.")
    p.add_argument("--queries", type=int, default=10000, help="Total randomized queries to execute")
    p.add_argument("--workers", type=int, default=12, help="Concurrent worker threads")
    p.add_argument("--seed", type=int, default=42, help="PRNG seed")
    p.add_argument("--out", default="oracle/adversarial/out/encoding_fuzz", help="Output directory")
    p.add_argument("--stop-on-fail", type=int, default=50, help="Stop after N failures (0 = unlimited)")
    p.add_argument("--max-threads-pool", default="1,2,4,8", help="Comma-separated max_threads pool")
    p.add_argument("--timeout", type=float, default=60.0, help="Per-query HTTP timeout seconds")
    p.add_argument("--data-root", default=common.ADV_DATA_ROOT, help="Base dir for DBs/spill (never /tmp)")
    p.add_argument("--keep-data", action="store_true", help="Keep scratch DB/spill directories on exit")
    p.add_argument(
        "--check-error-codes",
        action="store_true",
        help="Run Bug #4 HTTP fault-injection error-code audit at the end",
    )
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    mt_pool = [int(x.strip()) for x in args.max_threads_pool.split(",") if x.strip()]
    if not mt_pool:
        mt_pool = [1, 2, 4, 8]

    out_dir = os.path.abspath(args.out)
    fail_dir = os.path.join(out_dir, "failures")
    os.makedirs(fail_dir, exist_ok=True)

    run_dir = common.ensure_adv_dir(f"enc_fuzz_{int(time.time())}_{os.getpid()}", base=args.data_root)
    ch_db = os.path.join(run_dir, "ch_db")
    ch_cfg = os.path.join(run_dir, "ch_cfg")
    bh_db = os.path.join(run_dir, "bh_db")
    bh_spill = os.path.join(run_dir, "spill")
    ch_log = os.path.join(out_dir, "clickhouse.stderr.log")
    bh_log = os.path.join(out_dir, "bloodhouse.stderr.log")

    batches = build_query_batches(args.queries, args.seed, mt_pool)

    verdict_counts: Counter[str] = Counter()
    family_stats: dict[str, Counter[str]] = {}
    lock = threading.Lock()
    stop_event = threading.Event()
    fail_counter = 0
    executed = 0
    passed = 0
    failed = 0
    t_start = time.perf_counter()
    bh_stats_final: dict[str, Any] = {}
    ch_stats_final: dict[str, Any] = {}
    err_audit: dict[str, Any] | None = None

    try:
        with (
            common.ClickHouseServer(
                ch_db,
                cfg_dir=ch_cfg,
                stderr_log=ch_log,
                env_extra={"CLICKHOUSE_WATCHDOG_ENABLE": "0"},
            ) as ch_srv,
            common.BloodHouseServer(
                bh_db,
                threads=4,
                http_workers=24,
                merge_threads=0,
                spill_dir=bh_spill,
                stderr_log=bh_log,
            ) as bh_srv,
        ):
            print(
                f"==> Servers ready: CH=127.0.0.1:{ch_srv.port} (pid={ch_srv.pid}), "
                f"BH=127.0.0.1:{bh_srv.port} (pid={bh_srv.pid})",
                flush=True,
            )
            with ch_srv.client(timeout=180.0) as ch_init, bh_srv.client(timeout=180.0) as bh_init:
                load_tables(ch_init, bh_init)

            # Thread-local keep-alive HTTP clients.
            tls = threading.local()
            all_clients: list[common.PersistentHttpClient] = []
            clients_lock = threading.Lock()

            def get_clients() -> tuple[common.PersistentHttpClient, common.PersistentHttpClient]:
                if not hasattr(tls, "ch"):
                    tls.ch = ch_srv.client(timeout=args.timeout)
                    tls.bh = bh_srv.client(timeout=args.timeout)
                    with clients_lock:
                        all_clients.extend([tls.ch, tls.bh])
                return tls.ch, tls.bh

            def run_batch(batch_idx: int, batch: list[QuerySpec]) -> None:
                nonlocal executed, passed, failed, fail_counter
                if stop_event.is_set():
                    return
                ch_cl, bh_cl = get_clients()
                for step_idx, spec in enumerate(batch):
                    if stop_event.is_set():
                        return
                    ch_params = {
                        k: v for k, v in spec.params.items() if k != "max_bytes_in_join"
                    }
                    try:
                        ch_st, _ch_h, ch_b, ch_el = ch_cl.query(
                            spec.sql, params=ch_params, timeout=args.timeout, retry_on_reset=True
                        )
                    except Exception as exc:  # noqa: BLE001
                        ch_st, ch_b, ch_el = -1, str(exc).encode("utf-8", "replace"), 0.0
                    try:
                        bh_st, _bh_h, bh_b, bh_el = bh_cl.query(
                            spec.sql, params=spec.params, timeout=args.timeout, retry_on_reset=True
                        )
                    except Exception as exc:  # noqa: BLE001
                        bh_st, bh_b, bh_el = -1, str(exc).encode("utf-8", "replace"), 0.0

                    ok, verdict, diff = classify_pair(spec, ch_st, ch_b, bh_st, bh_b)
                    fail_id = None
                    with lock:
                        executed += 1
                        verdict_counts[verdict] += 1
                        fctr = family_stats.setdefault(spec.family, Counter())
                        fctr[verdict] += 1
                        if ok:
                            passed += 1
                        else:
                            failed += 1
                            fail_counter += 1
                            fail_id = fail_counter
                            if args.stop_on_fail > 0 and fail_counter >= args.stop_on_fail:
                                stop_event.set()
                        cur_exec = executed
                        cur_fail = failed

                    if fail_id is not None:
                        fpath = os.path.join(fail_dir, f"fail_{fail_id:04d}_{spec.family}.json")
                        artifact = {
                            "fail_id": fail_id,
                            "batch_idx": batch_idx,
                            "step_idx": step_idx,
                            "family": spec.family,
                            "label": spec.label,
                            "verdict": verdict,
                            "sql": spec.sql,
                            "params": spec.params,
                            "ordered": spec.ordered,
                            "has_limit": spec.has_limit,
                            "float_cols": sorted(spec.float_cols),
                            "decimal_cols": sorted(spec.decimal_cols),
                            "ch_status": ch_st,
                            "bh_status": bh_st,
                            "ch_elapsed_s": round(ch_el, 4),
                            "bh_elapsed_s": round(bh_el, 4),
                            "diff": diff[:4000],
                            "ch_body_head": ch_b.decode("utf-8", "replace")[:2000],
                            "bh_body_head": bh_b.decode("utf-8", "replace")[:2000],
                        }
                        with open(fpath, "w", encoding="utf-8") as fh:
                            json.dump(artifact, fh, indent=2)

                    if cur_exec % 500 == 0:
                        print(
                            f"  progress: {cur_exec}/{args.queries} executed, "
                            f"failed={cur_fail}, elapsed={time.perf_counter() - t_start:.1f}s",
                            flush=True,
                        )

            try:
                with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
                    futures = [pool.submit(run_batch, i, b) for i, b in enumerate(batches)]
                    for fut in concurrent.futures.as_completed(futures):
                        fut.result()
            finally:
                for cl in all_clients:
                    cl.close()

            bh_stats_final = bh_srv.snapshot_stats()
            ch_stats_final = ch_srv.snapshot_stats()

        if args.check_error_codes:
            err_audit = run_error_code_audit(args.data_root)
    finally:
        if not args.keep_data:
            shutil.rmtree(run_dir, ignore_errors=True)

    elapsed_s = time.perf_counter() - t_start
    summary: dict[str, Any] = {
        "target_queries": args.queries,
        "executed": executed,
        "passed": passed,
        "failed": failed,
        "stopped_early": stop_event.is_set(),
        "workers": args.workers,
        "seed": args.seed,
        "max_threads_pool": mt_pool,
        "elapsed_s": round(elapsed_s, 3),
        "verdicts": dict(sorted(verdict_counts.items())),
        "families": {fam: dict(sorted(ctr.items())) for fam, ctr in sorted(family_stats.items())},
        "bloodhouse_stats": bh_stats_final,
        "clickhouse_stats": ch_stats_final,
        "error_code_audit": err_audit,
    }
    summary_path = os.path.join(out_dir, "summary.json")
    with open(summary_path, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)

    print_scoreboard(summary, family_stats, err_audit)
    print(f"Summary written to {summary_path}", flush=True)

    audit_ok = True if err_audit is None else bool(err_audit.get("passed"))
    return 0 if (failed == 0 and audit_ok) else 1


if __name__ == "__main__":
    raise SystemExit(main())
