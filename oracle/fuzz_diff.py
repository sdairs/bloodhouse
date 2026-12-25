#!/usr/bin/env python3
"""Deterministic differential SQL fuzzer + delta shrinker.

For each seed, generates a self-contained single-node MergeTree SQL session:

* random table schema (3-6 columns across V1 scalar types),
* ``ORDER BY`` over 1-2 columns and random ``index_granularity`` (2-8),
* 1-4 ``INSERT ... VALUES`` batches containing boundary values,
* optional ``OPTIMIZE TABLE ... FINAL``,
* 1..``--max-queries`` deterministic ``SELECT`` queries using V1 features.

With ``--phase6``, generates Phase 6 coverage instead: Tier-1/2/3 column
types, a second table for joins, and queries using JOINs, WITH, UNION, window
functions, LIMIT BY, ARRAY JOIN, date/JSON/array/map functions, and aggregate
combinators.

The session is executed with ``clickhouse local`` (or the SUT's direct CLI) on
both ``--oracle`` and ``--sut``. On a mismatch the failing statements and rows
are delta-shrunk to a minimal reproduction saved under ``--out-dir`` as:

* ``seed_<N>.sql``          minimal failing SQL script
* ``seed_<N>.oracle.tsv``   oracle stdout
* ``seed_<N>.sut.tsv``      SUT stdout
"""

from __future__ import annotations

import argparse
import os
import random
import subprocess
import sys
import tempfile
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_ORACLE = os.path.join(SCRIPT_DIR, "bin", "clickhouse")
DEFAULT_OUT_DIR = os.path.join(SCRIPT_DIR, "regressions")
DEFAULT_TIMEOUT = 10.0

# ---------------------------------------------------------------------------
# Type pools
# ---------------------------------------------------------------------------

COLUMN_TYPES: list[tuple[str, str, list[str]]] = [
    ("u8", "UInt8", ["0", "1", "255"]),
    ("u16", "UInt16", ["0", "1", "255", "65535"]),
    ("u32", "UInt32", ["0", "1", "255", "4294967295"]),
    ("u64", "UInt64", ["0", "1", "255", "18446744073709551615"]),
    ("i8", "Int8", ["0", "1", "-1", "-128", "127"]),
    ("i16", "Int16", ["0", "1", "-1", "-128", "32767", "-32768"]),
    ("i32", "Int32", ["0", "1", "-1", "-128", "2147483647", "-2147483648"]),
    (
        "i64",
        "Int64",
        ["0", "1", "-1", "-128", "9223372036854775807", "-9223372036854775808"],
    ),
    (
        "f64",
        "Float64",
        ["0.0", "1.0", "-1.0", "-128.5", "255.25", "1000000.125"],
    ),
    ("str", "String", ["''", "'abc'", "'Hello'", "'Привет'", "'日本語'", "'héllo'"]),
    (
        "date",
        "Date",
        ["'1970-01-01'", "'2000-01-01'", "'2024-02-29'", "'2026-12-31'"],
    ),
    (
        "datetime",
        "DateTime",
        [
            "'1970-01-01 00:00:00'",
            "'2000-01-01 00:00:00'",
            "'2024-02-29 12:34:56'",
            "'2038-01-19 03:14:07'",
        ],
    ),
]

NUMERIC_TYPES = {"u8", "u16", "u32", "u64", "i8", "i16", "i32", "i64", "f64"}
INTEGER_TYPES = {"u8", "u16", "u32", "u64", "i8", "i16", "i32", "i64"}
STRING_TYPES = {"str"}
DATE_TYPES = {"date", "datetime"}

# ---------------------------------------------------------------------------
# Phase 6 (--phase6) type pools
# ---------------------------------------------------------------------------

PHASE6_TIER1_TYPES: list[tuple[str, str, list[str]]] = [
    ("bool_bool", "Bool", ["true", "false"]),
    (
        "date32",
        "Date32",
        ["'1970-01-02'", "'2000-01-01'", "'2024-02-29'", "'2100-01-01'"],
    ),
    (
        "dt64",
        "DateTime64(3)",
        [
            "'1970-01-01 00:00:00.000'",
            "'2000-01-01 00:00:00.123'",
            "'2024-02-29 12:34:56.789'",
            "'2026-12-31 23:59:59.999'",
        ],
    ),
    (
        "dec64",
        "Decimal64(2)",
        ["0.00", "1.25", "-1.25", "128.50", "255.99"],
    ),
    (
        "i128",
        "Int128",
        ["0", "1", "-1", "12345678901234567890"],
    ),
    (
        "u128",
        "UInt128",
        ["0", "1", "12345678901234567890", "340282366920938463463374607431768211455"],
    ),
    (
        "uuid",
        "UUID",
        [
            "'00000000-0000-0000-0000-000000000000'",
            "'550e8400-e29b-41d4-a716-446655440000'",
            "'6ba7b810-9dad-11d1-80b4-00c04fd430c8'",
        ],
    ),
    (
        "ipv4",
        "IPv4",
        ["'0.0.0.0'", "'127.0.0.1'", "'192.168.1.1'", "'10.0.0.1'"],
    ),
    (
        "ipv6",
        "IPv6",
        ["'::'", "'::1'", "'2001:db8::1'", "'fe80::1'"],
    ),
    (
        "enum8",
        "Enum8('a'=1,'b'=2,'c'=3)",
        ["'a'", "'b'", "'c'"],
    ),
    (
        "fixed8",
        "FixedString(8)",
        ["'abc'", "'abcdefgh'", "'12345678'", "''"],
    ),
]

PHASE6_TIER2_TYPES: list[tuple[str, str, list[str]]] = [
    (
        "arr_i32",
        "Array(Int32)",
        ["[]", "[1,2,3]", "[0,-1,5]", "[10]"],
    ),
    (
        "tuple_is",
        "Tuple(Int32, String)",
        ["(1,'a')", "(0,'')", "(-1,'xyz')", "(5,'hello')"],
    ),
    (
        "map_si",
        "Map(String, Int32)",
        ["{}", "{'a':1}", "{'a':1,'b':2}", "{'x':-1}"],
    ),
    (
        "lowcard_str",
        "LowCardinality(String)",
        ["'a'", "'b'", "''", "'hello'"],
    ),
]

PHASE6_COMPOSITE_KINDS = {"arr_i32", "tuple_is", "map_si"}


# ---------------------------------------------------------------------------
# SQL rendering / session model
# ---------------------------------------------------------------------------

def stmt_item(sql: str) -> dict[str, Any]:
    return {"kind": "stmt", "sql": sql}


def insert_row_item(batch_id: int, prefix: str, row_sql: str) -> dict[str, Any]:
    return {
        "kind": "insert_row",
        "batch": batch_id,
        "prefix": prefix,
        "row": row_sql,
    }


def render_items(items: list[dict[str, Any]]) -> str:
    """Render shrink items back into a SQL script.

    Contiguous row items from the same INSERT batch are coalesced back into a
    multi-row ``INSERT ... VALUES (...), (...);`` statement.  Removing a subset
    of row items shrinks that batch; removing all of them drops the statement.
    """
    out: list[str] = []
    i = 0
    n = len(items)
    while i < n:
        it = items[i]
        if it["kind"] == "insert_row":
            batch = it["batch"]
            prefix = it["prefix"]
            rows: list[str] = []
            while (
                i < n
                and items[i]["kind"] == "insert_row"
                and items[i]["batch"] == batch
            ):
                rows.append(items[i]["row"])
                i += 1
            if rows:
                out.append(prefix + ", ".join(rows) + ";")
        else:
            sql = it["sql"].strip()
            if sql and not sql.endswith(";"):
                sql += ";"
            if sql:
                out.append(sql)
            i += 1
    return "\n".join(out) + ("\n" if out else "")


# ---------------------------------------------------------------------------
# Deterministic generator
# ---------------------------------------------------------------------------

def generate_session(
    rng: random.Random, max_queries: int, phase6: bool = False
) -> list[dict[str, Any]]:
    if phase6:
        return generate_phase6_session(rng, max_queries)
    ncols = rng.randint(3, 6)
    chosen_types = rng.choices(COLUMN_TYPES, k=ncols)
    cols = []
    for idx, (kind, sql_type, pool) in enumerate(chosen_types):
        cols.append(
            {
                "name": f"c{idx}",
                "dtype": sql_type,
                "kind": kind,
                "pool": pool,
                "category": (
                    "numeric"
                    if kind in NUMERIC_TYPES
                    else "string"
                    if kind in STRING_TYPES
                    else "date"
                ),
            }
        )

    # ORDER BY: 1-2 columns (prefer deterministic scalar key columns).
    n_order = rng.randint(1, 2)
    order_cols = rng.sample([c["name"] for c in cols], k=min(n_order, len(cols)))
    index_granularity = rng.randint(2, 8)

    col_defs = ", ".join(f"{c['name']} {c['dtype']}" for c in cols)
    create_sql = (
        f"CREATE TABLE t ({col_defs}) ENGINE = MergeTree "
        f"ORDER BY ({', '.join(order_cols)}) "
        f"SETTINGS index_granularity = {index_granularity};"
    )
    items: list[dict[str, Any]] = [stmt_item(create_sql)]

    col_names = [c["name"] for c in cols]
    insert_prefix = (
        f"INSERT INTO t ({', '.join(col_names)}) VALUES "
    )

    # 1-4 INSERT batches.  The first batch carries boundary vectors; later
    # batches mix boundary and random duplicates.
    n_batches = rng.randint(1, 4)
    batch_id = 0
    first_rows: list[list[str]] = []
    # Guaranteed boundary rows for every column across the first batch.
    for offset in range(min(3, max(len(c["pool"]) for c in cols))):
        first_rows.append(
            [c["pool"][min(offset, len(c["pool"]) - 1)] for c in cols]
        )
    if n_batches == 1:
        extra_rows = rng.randint(0, 3)
        for _ in range(extra_rows):
            first_rows.append([rng.choice(c["pool"]) for c in cols])
        for row in first_rows:
            items.append(
                insert_row_item(batch_id, insert_prefix, "(" + ", ".join(row) + ")")
            )
    else:
        rng.shuffle(first_rows)
        for row in first_rows:
            items.append(
                insert_row_item(batch_id, insert_prefix, "(" + ", ".join(row) + ")")
            )

    for b in range(1, n_batches):
        batch_id = b
        n_rows = rng.randint(1, 5)
        for _ in range(n_rows):
            row = [rng.choice(c["pool"]) for c in cols]
            # Bias duplicates and include boundary values frequently.
            if rng.random() < 0.35:
                col_i = rng.randrange(len(cols))
                row[col_i] = rng.choice(cols[col_i]["pool"])
            items.append(
                insert_row_item(batch_id, insert_prefix, "(" + ", ".join(row) + ")")
            )

    # Random OPTIMIZE TABLE ... FINAL.
    n_optimize = rng.choice([0, 1, 1])
    for _ in range(n_optimize):
        items.append(stmt_item("OPTIMIZE TABLE t FINAL;"))

    # Random deterministic SELECT queries using V1 subset.
    n_queries = rng.randint(1, max(1, max_queries))
    for _ in range(n_queries):
        items.append(stmt_item(generate_query(rng, cols)))

    return items


def _numeric_expr(rng: random.Random, col: str, is_float: bool) -> str:
    if is_float:
        templates = [
            f"toFloat64({col})",
            f"abs(toFloat64({col}))",
            f"toFloat64({col}) + 1.5",
            f"toFloat64({col}) * 2.0",
            f"toFloat64({col}) / 2.0",
            f"negate(toFloat64({col}))",
            f"if(toFloat64({col}) >= 0.0, toFloat64({col}), 0.0)",
            f"multiIf(toFloat64({col}) > 10.0, 2.0, toFloat64({col}) < 0.0, -1.0, 0.0)",
            f"toFloat64(cityHash64({col}) % 1000)",
        ]
    else:
        templates = [
            f"toInt64({col})",
            f"toUInt64({col})",
            f"abs(toInt64({col}))",
            f"intDiv(toInt64({col}), 2)",
            f"toInt64({col}) + 1",
            f"toInt64({col}) * 3 - 1",
            f"toInt64({col}) % 7",
            f"negate(toInt64({col}))",
            f"toFloat64({col})",
            f"toFloat64({col}) / 2.0",
            f"toYear(toDate('2024-02-29')) + toInt64({col})",
            f"length(toString({col}))",
            f"if(toInt64({col}) > 0, toInt64({col}), 0)",
            f"multiIf(toInt64({col}) > 10, 2, toInt64({col}) < 0, -1, 0)",
            f"coalesce(toInt64({col}), 0)",
            f"ifNull(toInt64({col}), 0)",
            f"toInt64(cityHash64({col}) % 1000)",
        ]
    return rng.choice(templates)


def _string_expr(rng: random.Random, col: str) -> str:
    templates = [
        col,
        f"lower({col})",
        f"upper({col})",
        f"concat({col}, 'x')",
        f"substring({col}, 1, 2)",
        f"substr({col}, 1, 2)",
        f"reverse({col})",
        f"repeat({col}, 2)",
        f"trimBoth({col})",
        f"toString({col})",
        f"if(empty({col}), 'empty', {col})",
        f"multiIf(empty({col}), 'e', length({col}) > 2, 'long', 'short')",
        f"coalesce({col}, 'fallback')",
        f"ifNull({col}, 'fallback')",
        f"toString(cityHash64({col}))",
    ]
    return rng.choice(templates)


def _date_expr(rng: random.Random, col: str) -> str:
    templates = [
        col,
        f"toDate({col})",
        f"toDateTime({col})",
        f"toYear({col})",
        f"toMonth({col})",
        f"toDayOfMonth({col})",
        f"toString({col})",
        f"if(toYear({col}) >= 2000, {col}, toDate('1970-01-01'))",
    ]
    return rng.choice(templates)


def _column_expr(rng: random.Random, col: dict[str, Any]) -> str:
    name = col["name"]
    if col["category"] == "numeric":
        return _numeric_expr(rng, name, col["kind"] == "f64")
    if col["category"] == "string":
        return _string_expr(rng, name)
    if col["category"] == "phase6":
        return _p6_col_expr(rng, col)
    return _date_expr(rng, name)


def _predicate_for_col(rng: random.Random, col: dict[str, Any]) -> str:
    name = col["name"]
    if col["category"] == "numeric":
        templates = [
            f"toInt64({name}) >= 0",
            f"toInt64({name}) <= 255",
            f"toInt64({name}) != -1",
            f"toInt64({name}) BETWEEN -128 AND 255",
            f"toInt64({name}) IN (0, 1, 255, -1)",
            f"toInt64({name}) > 10 AND toInt64({name}) < 1000000",
            f"toFloat64({name}) >= 0.0",
            f"abs(toInt64({name})) >= 1",
            f"cityHash64({name}) % 2 = 0",
            f"length(toString({name})) > 0",
        ]
        if col["kind"] in INTEGER_TYPES:
            templates += [
                f"toUInt64({name}) % 3 = 0",
                f"intDiv(toInt64({name}), 2) >= -1",
            ]
        return rng.choice(templates)
    if col["category"] == "string":
        templates = [
            f"length({name}) > 0",
            f"empty({name})",
            f"notEmpty({name})",
            f"startsWith({name}, 'a') OR endsWith({name}, 'c')",
            f"position({name}, 'b') > 0",
            f"{name} IN ('', 'abc', 'Привет')",
            f"{name} NOT IN ('xyz')",
            f"like({name}, '%a%')",
            f"notLike({name}, '%z%')",
            f"lower({name}) = 'abc'",
            f"concat({name}, '') = {name}",
            f"toInt64(length({name})) >= 0",
        ]
        return rng.choice(templates)
    if col["category"] == "phase6":
        return _p6_predicate(rng, col)
    templates = [
        f"toYear({name}) >= 1970",
        f"toMonth({name}) BETWEEN 1 AND 12",
        f"toDayOfMonth({name}) > 0",
        f"toDate({name}) >= '2000-01-01'",
        f"toYear({name}) <= 2038",
        f"toString({name}) != ''",
    ]
    return rng.choice(templates)


def _generate_where(rng: random.Random, cols: list[dict[str, Any]]) -> str:
    n_preds = rng.randint(1, 3)
    preds = []
    for _ in range(n_preds):
        col = rng.choice(cols)
        p = _predicate_for_col(rng, col)
        if rng.random() < 0.25:
            p = f"NOT ({p})"
        preds.append(p)
    expr = preds[0]
    for p in preds[1:]:
        op = rng.choice(["AND", "OR"])
        expr = f"({expr}) {op} ({p})"
    return expr


def _agg_expr(rng: random.Random, cols: list[dict[str, Any]]) -> str:
    col = rng.choice(cols)
    name = col["name"]
    numeric_cols = [c for c in cols if c["category"] == "numeric"]
    num = rng.choice(numeric_cols)["name"] if numeric_cols else None
    templates = [
        "count()",
        f"uniqExact({name})",
        f"min({name})",
        f"max({name})",
        f"countIf(isNotNull({name}))",
        f"countIf(length(toString({name})) >= 0)",
    ]
    if num is not None:
        templates += [
            f"sum(toInt64({num}))",
            f"sum(toFloat64({num}))",
            f"avg(toFloat64({num}))",
            f"sumIf(toInt64({num}), toInt64({num}) >= 0)",
            f"avgIf(toFloat64({num}), toFloat64({num}) >= 0.0)",
            f"minIf(toInt64({num}), toInt64({num}) <= 255)",
            f"maxIf(toInt64({num}), toInt64({num}) >= -1)",
            f"countIf(toInt64({num}) >= 0)",
        ]
    return rng.choice(templates)


def _having_expr(rng: random.Random, cols: list[dict[str, Any]], agg_sqls: list[str]) -> str:
    # Build a valid HAVING predicate from aggregates.
    numeric_cols = [c for c in cols if c["category"] == "numeric"]
    parts = [f"count() >= {rng.choice([0, 1])}"]
    if numeric_cols:
        num = rng.choice(numeric_cols)["name"]
        parts.append(
            rng.choice(
                [
                    f"sum(toInt64({num})) >= -1000000",
                    f"max(toInt64({num})) >= -128",
                    f"min(toInt64({num})) <= 255",
                    f"avg(toFloat64({num})) >= -1000000.0",
                ]
            )
        )
    else:
        parts.append(f"uniqExact({rng.choice(cols)['name']}) >= 1")
    if rng.random() < 0.4 and agg_sqls:
        # Alias in HAVING is supported by ClickHouse; still keep a direct form.
        pass
    return " AND ".join(parts)


def generate_query(rng: random.Random, cols: list[dict[str, Any]]) -> str:
    use_group = rng.random() < 0.45
    where_sql = _generate_where(rng, cols) if rng.random() < 0.8 else None

    select_exprs: list[str] = []
    aliases: list[str] = []

    if use_group:
        n_group = rng.randint(1, min(2, len(cols)))
        group_cols = rng.sample(cols, k=n_group)
        for i, col in enumerate(group_cols):
            select_exprs.append(f"{col['name']} AS v{i}")
            aliases.append(f"v{i}")
        n_aggs = rng.randint(1, 3)
        agg_aliases = []
        for j in range(n_aggs):
            idx = len(select_exprs)
            agg = _agg_expr(rng, cols)
            select_exprs.append(f"{agg} AS v{idx}")
            aliases.append(f"v{idx}")
            agg_aliases.append(agg)
        query = f"SELECT {', '.join(select_exprs)} FROM t"
        if where_sql:
            query += f" WHERE {where_sql}"
        query += " GROUP BY " + ", ".join(c["name"] for c in group_cols)
        if rng.random() < 0.4:
            query += f" HAVING {_having_expr(rng, cols, agg_aliases)}"
        order_alias = rng.choice(aliases)
        order_parts = [order_alias] + [a for a in aliases if a != order_alias]
        order_sql = ", ".join(
            a + (" DESC" if rng.random() < 0.35 else "") for a in order_parts
        )
        query += f" ORDER BY {order_sql} LIMIT {rng.randint(1, 10)}"
        return query

    n_select = rng.randint(1, 3)
    for i in range(n_select):
        col = rng.choice(cols)
        expr = _column_expr(rng, col)
        select_exprs.append(f"{expr} AS v{i}")
        aliases.append(f"v{i}")
    # Occasionally add literal/unary expressions.
    if rng.random() < 0.3:
        idx = len(select_exprs)
        lit = rng.choice(["1", "0", "-1", "1.5", "''", "'abc'", "toDate('2024-02-29')"])
        select_exprs.append(f"{lit} AS v{idx}")
        aliases.append(f"v{idx}")
    query = f"SELECT {', '.join(select_exprs)} FROM t"
    if where_sql:
        query += f" WHERE {where_sql}"
    order_alias = rng.choice(aliases)
    order_parts = [order_alias] + [a for a in aliases if a != order_alias]
    order_sql = ", ".join(
        a + (" DESC" if rng.random() < 0.35 else "") for a in order_parts
    )
    query += f" ORDER BY {order_sql} LIMIT {rng.randint(1, 10)}"
    return query


# ---------------------------------------------------------------------------
# Phase 6 (--phase6) generators
# ---------------------------------------------------------------------------

def _p6_col_expr(rng: random.Random, col: dict[str, Any]) -> str:
    name = col["name"]
    kind = col["kind"]
    if kind == "bool_bool":
        templates = [
            name,
            f"not({name})",
            f"toUInt8({name})",
            f"toString({name})",
        ]
    elif kind == "date32":
        templates = [
            name,
            f"toDate32({name})",
            f"toYear({name})",
            f"toString({name})",
            f"dateAdd(day, 1, {name})",
        ]
    elif kind == "dt64":
        templates = [
            name,
            f"toDateTime64({name}, 3)",
            f"toYear({name})",
            f"toString({name})",
            f"dateAdd(minute, 5, {name})",
        ]
    elif kind == "dec64":
        templates = [
            name,
            f"toString({name})",
            f"round({name}, 1)",
            f"floor({name})",
            f"ceil({name})",
            f"materialize({name})",
        ]
    elif kind in ("i128", "u128"):
        templates = [
            name,
            f"toString({name})",
            f"toTypeName({name})",
            f"materialize({name})",
            f"{name} + 1",
        ]
    elif kind == "uuid":
        templates = [
            name,
            f"toString({name})",
            f"toUUID(toString({name}))",
            f"toTypeName({name})",
        ]
    elif kind == "ipv4":
        templates = [
            name,
            f"toString({name})",
            f"toIPv4(toString({name}))",
            f"toTypeName({name})",
        ]
    elif kind == "ipv6":
        templates = [
            name,
            f"toString({name})",
            f"toIPv6(toString({name}))",
            f"toTypeName({name})",
        ]
    elif kind == "enum8":
        templates = [
            name,
            f"toString({name})",
            f"toTypeName({name})",
        ]
    elif kind == "fixed8":
        templates = [
            name,
            f"toString({name})",
            f"toFixedString(toString({name}), 8)",
            f"length({name})",
            f"hex(toString({name}))",
        ]
    elif kind == "lowcard_str":
        templates = [
            name,
            f"toString({name})",
            f"lower({name})",
            f"upper({name})",
            f"concat({name}, 'x')",
            f"toLowCardinality(toString({name}))",
            f"length({name})",
        ]
    elif kind == "arr_i32":
        templates = [
            name,
            f"arraySort({name})",
            f"arrayDistinct({name})",
            f"arraySlice({name}, 1, 2)",
            f"arrayReverse({name})",
            f"arrayPushBack({name}, 7)",
            f"length({name})",
            f"has({name}, 1)",
            f"toString({name})",
        ]
    elif kind == "tuple_is":
        templates = [
            name,
            f"tupleElement({name}, 1)",
            f"tupleElement({name}, 2)",
            f"toString({name})",
        ]
    elif kind == "map_si":
        templates = [
            name,
            f"mapKeys({name})",
            f"mapValues({name})",
            f"mapContains({name}, 'a')",
            f"toString({name})",
            f"length(mapKeys({name}))",
        ]
    else:
        templates = [name, f"toString({name})"]
    return rng.choice(templates)


def _p6_predicate(rng: random.Random, col: dict[str, Any]) -> str:
    name = col["name"]
    kind = col["kind"]
    if kind == "bool_bool":
        templates = [name, f"not({name})", f"toUInt8({name}) = 1"]
    elif kind == "date32":
        templates = [
            f"toYear({name}) >= 1970",
            f"{name} >= toDate32('2000-01-01')",
            f"toString({name}) != ''",
        ]
    elif kind == "dt64":
        templates = [
            f"toYear({name}) >= 1970",
            f"toMonth({name}) BETWEEN 1 AND 12",
            f"toDayOfMonth({name}) > 0",
        ]
    elif kind == "dec64":
        templates = [
            f"{name} >= toDecimal64(0.00, 2)",
            f"toString({name}) != ''",
            f"{name} = {name}",
        ]
    elif kind in ("i128", "u128"):
        templates = [
            f"{name} >= 0",
            f"toString({name}) != ''",
            f"{name} = {name}",
        ]
    elif kind == "uuid":
        templates = [
            f"toString({name}) != ''",
            f"toUUID(toString({name})) = {name}",
        ]
    elif kind == "ipv4":
        templates = [
            f"toString({name}) != ''",
            f"toIPv4(toString({name})) = {name}",
        ]
    elif kind == "ipv6":
        templates = [
            f"toString({name}) != ''",
            f"toIPv6(toString({name})) = {name}",
        ]
    elif kind == "enum8":
        templates = [
            f"{name} IN ('a', 'b', 'c')",
            f"toString({name}) != ''",
        ]
    elif kind == "fixed8":
        templates = [
            f"length({name}) >= 0",
            f"toString({name}) != ''",
        ]
    elif kind == "lowcard_str":
        templates = [
            f"length({name}) > 0",
            f"empty({name})",
            f"{name} IN ('a', 'b', '')",
            f"startsWith({name}, 'a')",
            f"{name} != ''",
        ]
    elif kind == "arr_i32":
        templates = [
            f"length({name}) >= 0",
            f"has({name}, 1)",
            f"empty({name})",
        ]
    elif kind == "tuple_is":
        templates = [
            f"tupleElement({name}, 1) >= -1",
            f"length(tupleElement({name}, 2)) >= 0",
        ]
    elif kind == "map_si":
        templates = [
            f"mapContains({name}, 'a')",
            f"length(mapKeys({name})) >= 0",
        ]
    else:
        templates = [f"toString({name}) != ''"]
    return rng.choice(templates)


def _p6_num_expr(rng: random.Random, col: dict[str, Any]) -> str:
    name = col["name"]
    if col["category"] == "numeric":
        return rng.choice(
            [
                f"toInt64({name})",
                f"abs(toInt64({name}))",
                f"length(toString({name}))",
            ]
        )
    if col["category"] == "string":
        return rng.choice([f"length({name})", f"length(toString({name}))"])
    if col["category"] == "date":
        return rng.choice([f"toYear({name})", f"toDayOfMonth({name})"])
    kind = col["kind"]
    if kind == "bool_bool":
        return f"toUInt8({name})"
    if kind in ("date32", "dt64"):
        return f"toYear({name})"
    if kind == "dec64":
        return rng.choice([f"toInt64({name})", f"length(toString({name}))"])
    if kind == "lowcard_str":
        return rng.choice([f"length({name})", f"length(toString({name}))"])
    return f"length(toString({name}))"


def _p6_order_aliases(aliases: list[str]) -> str:
    return ", ".join(f"toString({a})" for a in aliases)


def _p6_agg_expr(rng: random.Random, cols: list[dict[str, Any]]) -> str:
    col = rng.choice(cols)
    name = col["name"]
    num_col = rng.choice(cols)
    num = _p6_num_expr(rng, num_col)
    pred_col = rng.choice(cols)
    pred = _predicate_for_col(rng, pred_col)
    templates = [
        "count()",
        f"countIf({pred})",
        f"sumIf(toInt64({num}), {pred})",
        f"sum(toInt64({num}))",
        f"uniqExact(toString({name}))",
        f"argMin(toString({name}), toString({name}))",
        f"argMax(toString({name}), toString({name}))",
        f"toString(arraySort(groupArray(toString({name}))))",
        f"quantileExact(toFloat64({num}))",
        f"quantile(0.5)(toFloat64({num}))",
    ]
    return rng.choice(templates)


def _p6_general_query(rng: random.Random, cols: list[dict[str, Any]]) -> str:
    n_select = rng.randint(1, 3)
    select_exprs: list[str] = []
    aliases: list[str] = []
    for i in range(n_select):
        col = rng.choice(cols)
        select_exprs.append(f"{_column_expr(rng, col)} AS v{i}")
        aliases.append(f"v{i}")
    query = f"SELECT {', '.join(select_exprs)} FROM t"
    if rng.random() < 0.75:
        query += f" WHERE {_generate_where(rng, cols)}"
    query += (
        f" ORDER BY {_p6_order_aliases(aliases)} "
        f"LIMIT {rng.randint(1, 10)}"
    )
    return query


def _p6_group_query(rng: random.Random, cols: list[dict[str, Any]]) -> str:
    scalar_cols = [
        c for c in cols if c["kind"] not in PHASE6_COMPOSITE_KINDS
    ]
    n_group = rng.randint(1, min(2, len(scalar_cols)))
    group_cols = rng.sample(scalar_cols, k=n_group)
    select_exprs: list[str] = []
    aliases: list[str] = []
    for i, col in enumerate(group_cols):
        select_exprs.append(f"{col['name']} AS g{i}")
        aliases.append(f"g{i}")
    n_aggs = rng.randint(1, 3)
    for j in range(n_aggs):
        idx = len(select_exprs)
        select_exprs.append(f"{_p6_agg_expr(rng, cols)} AS a{idx}")
        aliases.append(f"a{idx}")
    query = f"SELECT {', '.join(select_exprs)} FROM t"
    if rng.random() < 0.7:
        query += f" WHERE {_generate_where(rng, cols)}"
    query += " GROUP BY " + ", ".join(c["name"] for c in group_cols)
    if rng.random() < 0.35:
        query += f" HAVING count() >= {rng.choice([0, 1])}"
    query += (
        f" ORDER BY {_p6_order_aliases(aliases)} "
        f"LIMIT {rng.randint(1, 10)}"
    )
    return query


def _p6_agg_query(rng: random.Random, cols: list[dict[str, Any]]) -> str:
    n_aggs = rng.randint(2, 4)
    select_exprs: list[str] = []
    for i in range(n_aggs):
        select_exprs.append(f"{_p6_agg_expr(rng, cols)} AS a{i}")
    query = f"SELECT {', '.join(select_exprs)} FROM t"
    if rng.random() < 0.6:
        query += f" WHERE {_generate_where(rng, cols)}"
    return query


def _p6_with_scalar_query(
    rng: random.Random, cols: list[dict[str, Any]]
) -> str:
    scalar_cols = [
        c for c in cols if c["kind"] not in PHASE6_COMPOSITE_KINDS
    ]
    c0 = rng.choice(scalar_cols)
    c1 = rng.choice(scalar_cols)
    e0 = _column_expr(rng, c0)
    e1 = _column_expr(rng, c1)
    query = (
        f"WITH {e0} AS w0, {e1} AS w1 "
        f"SELECT w0 AS v0, w1 AS v1, count() AS c FROM t"
    )
    if rng.random() < 0.6:
        query += f" WHERE {_generate_where(rng, cols)}"
    query += " GROUP BY w0, w1"
    query += (
        f" ORDER BY {_p6_order_aliases(['v0', 'v1'])} "
        f"LIMIT {rng.randint(1, 10)}"
    )
    return query


def _p6_with_cte_query(
    rng: random.Random, cols: list[dict[str, Any]]
) -> str:
    scalar_cols = [
        c for c in cols if c["kind"] not in PHASE6_COMPOSITE_KINDS
    ]
    col = rng.choice(scalar_cols)
    agg = _p6_agg_expr(rng, cols)
    return (
        f"WITH cte AS (SELECT {col['name']} AS k, {agg} AS a "
        f"FROM t GROUP BY {col['name']}) "
        f"SELECT k AS v0, a AS v1 FROM cte "
        f"ORDER BY {_p6_order_aliases(['v0', 'v1'])} "
        f"LIMIT {rng.randint(1, 10)}"
    )


def _p6_union_query(rng: random.Random, cols: list[dict[str, Any]]) -> str:
    scalar_cols = [
        c for c in cols if c["kind"] not in PHASE6_COMPOSITE_KINDS
    ]
    c0 = rng.choice(scalar_cols)
    c1 = rng.choice(scalar_cols)
    e0 = _column_expr(rng, c0)
    e1 = f"toString({c1['name']})"
    pred = _predicate_for_col(rng, rng.choice(cols))
    mode = rng.choice(["UNION ALL", "UNION DISTINCT"])
    branch1 = (
        f"SELECT {e0} AS v0, {e1} AS v1 FROM t WHERE {pred}"
    )
    branch2 = f"SELECT {e0} AS v0, {e1} AS v1 FROM t"
    return (
        f"SELECT v0, v1 FROM ({branch1} {mode} {branch2}) AS u "
        f"ORDER BY {_p6_order_aliases(['v0', 'v1'])} "
        f"LIMIT {rng.randint(1, 10)}"
    )


def _p6_limit_by_query(rng: random.Random, cols: list[dict[str, Any]]) -> str:
    scalar_cols = [
        c for c in cols if c["kind"] not in PHASE6_COMPOSITE_KINDS
    ]
    c0 = rng.choice(scalar_cols)
    c1 = rng.choice(scalar_cols)
    e0 = _column_expr(rng, c0)
    e1 = _column_expr(rng, c1)
    n_by = rng.randint(1, 3)
    n_final = rng.randint(1, 8)
    return (
        f"SELECT toString({e0}) AS v0, toString({e1}) AS v1 FROM t "
        f"ORDER BY v0, v1 "
        f"LIMIT {n_by} BY v0 LIMIT {n_final}"
    )


def _p6_array_join_query(
    rng: random.Random, cols: list[dict[str, Any]]
) -> str:
    arr_col = next(c for c in cols if c["kind"] == "arr_i32")
    scalar_cols = [
        c
        for c in cols
        if c["kind"] not in PHASE6_COMPOSITE_KINDS
        and c["name"] != arr_col["name"]
    ]
    other = rng.choice(scalar_cols)
    other_expr = _column_expr(rng, other)
    if rng.random() < 0.5:
        return (
            f"SELECT a AS x, toString({other_expr}) AS v FROM t "
            f"LEFT ARRAY JOIN {arr_col['name']} AS a "
            f"ORDER BY x, v LIMIT {rng.randint(1, 10)}"
        )
    if rng.random() < 0.5:
        return (
            f"SELECT a AS x, count() AS c FROM t "
            f"ARRAY JOIN {arr_col['name']} AS a "
            f"GROUP BY x ORDER BY x, c LIMIT {rng.randint(1, 10)}"
        )
    return (
        f"SELECT a AS x, toString({other_expr}) AS v FROM t "
        f"ARRAY JOIN {arr_col['name']} AS a "
        f"ORDER BY x, v LIMIT {rng.randint(1, 10)}"
    )


def _p6_window_query(rng: random.Random, cols: list[dict[str, Any]]) -> str:
    orderable = [c for c in cols if c["kind"] not in PHASE6_COMPOSITE_KINDS]
    pcol = rng.choice(orderable)
    ocol = rng.choice(orderable)
    ncol = rng.choice(cols)
    p = pcol["name"]
    o = ocol["name"]
    num = _p6_num_expr(rng, ncol)
    frame = rng.choice(
        [
            "",
            " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            " RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
        ]
    )
    tie_parts = [
        f"toString({c['name']})"
        for c in cols
        if c["name"] != p and c["name"] != o
    ]
    order_expr = f"{o}, " + ", ".join(tie_parts) if tie_parts else o
    over_po = f"PARTITION BY {p} ORDER BY {order_expr}"
    over_full = f"{over_po}{frame}"
    return (
        f"SELECT toString({p}) AS k0, toString({o}) AS k1, "
        f"row_number() OVER ({over_po}) AS rn, "
        f"rank() OVER ({over_po}) AS rk, "
        f"dense_rank() OVER ({over_po}) AS dr, "
        f"sum(toInt64({num})) OVER ({over_full}) AS s, "
        f"count() OVER ({over_full}) AS cnt, "
        f"min(toString({p})) OVER ({over_full}) AS mn, "
        f"max(toString({p})) OVER ({over_full}) AS mx, "
        f"lagInFrame(toInt64({num}), 1, toInt64(0)) OVER ({over_po}) AS lg, "
        f"leadInFrame(toInt64({num}), 1, toInt64(0)) OVER ({over_po}) AS ld "
        f"FROM t ORDER BY k0, k1, rn, rk, dr, s, cnt, mn, mx, lg, ld "
        f"LIMIT {rng.randint(1, 10)}"
    )


def _p6_join_query(
    rng: random.Random,
    cols: list[dict[str, Any]],
    join_col: dict[str, Any],
) -> str:
    join_kinds = [
        ("INNER", True),
        ("LEFT", True),
        ("RIGHT", True),
        ("FULL", True),
        ("LEFT SEMI", False),
        ("LEFT ANTI", False),
    ]
    join_kind, allows_right = rng.choice(join_kinds)
    jname = join_col["name"]
    scalar_cols = [
        c
        for c in cols
        if c["kind"] not in PHASE6_COMPOSITE_KINDS
    ]
    expr_col = rng.choice(
        [c for c in scalar_cols if c["name"] != join_col["name"]]
    )
    left_expr = _column_expr(rng, expr_col)
    use_nulls = rng.choice([0, 1])
    use_using = allows_right and rng.random() < 0.42
    if not allows_right:
        return (
            f"SELECT t.{jname} AS k0, {left_expr} AS v0 "
            f"FROM t {join_kind} JOIN u ON t.{jname} = u.k "
            f"ORDER BY {_p6_order_aliases(['k0', 'v0'])} "
            f"LIMIT {rng.randint(1, 10)} "
            f"SETTINGS join_use_nulls = {use_nulls}"
        )
    if use_using:
        return (
            f"SELECT {jname} AS k0, {left_expr} AS v0, u.payload AS p0 "
            f"FROM t {join_kind} JOIN "
            f"(SELECT k AS {jname}, payload FROM u) AS u "
            f"USING ({jname}) "
            f"ORDER BY {_p6_order_aliases(['k0', 'v0', 'p0'])} "
            f"LIMIT {rng.randint(1, 10)} "
            f"SETTINGS join_use_nulls = {use_nulls}"
        )
    return (
        f"SELECT t.{jname} AS k0, {left_expr} AS v0, "
        f"u.payload AS p0 "
        f"FROM t {join_kind} JOIN u ON t.{jname} = u.k "
        f"ORDER BY {_p6_order_aliases(['k0', 'v0', 'p0'])} "
        f"LIMIT {rng.randint(1, 10)} "
        f"SETTINGS join_use_nulls = {use_nulls}"
    )


def _p6_functions_query(
    rng: random.Random, cols: list[dict[str, Any]]
) -> str:
    scalar_cols = [
        c for c in cols if c["kind"] not in PHASE6_COMPOSITE_KINDS
    ]
    col = rng.choice(scalar_cols)
    name = col["name"]
    num_col = rng.choice(cols)
    num = _p6_num_expr(rng, num_col)
    select_parts = [
        f"toDate('2024-02-29') + INTERVAL 3 DAY AS d0",
        f"dateAdd(month, 1, toDate('2024-01-31')) AS d1",
        f"dateDiff(day, toDate('2024-01-01'), toDate('2024-02-01')) AS d2",
        f"toDateTime64('2024-02-29 12:00:00.000', 3) + INTERVAL 5 MINUTE AS d3",
        f"dateSub(hour, 2, toDateTime('2024-02-29 12:00:00')) AS d4",
        f"toDate('2024-02-29') - INTERVAL 2 WEEK AS d5",
        "JSONExtractInt('{\"a\":1,\"b\":2}', 'a') AS j0",
        "JSONExtractString('{\"a\":1,\"b\":\"x\"}', 'b') AS j1",
        "JSONHas('{\"a\":1}', 'a') AS j2",
        "JSONLength('{\"a\":1,\"b\":2}') AS j3",
        f"hex(toString({name})) AS h0",
        f"unhex(hex(toString({name}))) AS h1",
        f"round(toFloat64({num}), 2) AS r0",
        f"floor(toFloat64({num})) AS f0",
        f"ceil(toFloat64({num})) AS c0",
        f"toTypeName(toString({name})) AS t0",
    ]
    aliases = [p.rsplit(" AS ", 1)[1] for p in select_parts]
    return (
        f"SELECT {', '.join(select_parts)} FROM t "
        f"ORDER BY {_p6_order_aliases(aliases)} "
        f"LIMIT {rng.randint(1, 10)}"
    )


def _p6_array_funcs_query(
    rng: random.Random, cols: list[dict[str, Any]]
) -> str:
    arr_col = next(c for c in cols if c["kind"] == "arr_i32")
    map_col = next(c for c in cols if c["kind"] == "map_si")
    tup_col = next(c for c in cols if c["kind"] == "tuple_is")
    a = arr_col["name"]
    m = map_col["name"]
    t = tup_col["name"]
    select_parts = [
        f"arraySort({a}) AS a0",
        f"arrayDistinct({a}) AS a1",
        f"arraySlice({a}, 1, 2) AS a2",
        f"has({a}, 1) AS a3",
        f"arrayReverse({a}) AS a4",
        f"arrayPushBack({a}, 7) AS a5",
        f"mapKeys({m}) AS m0",
        f"mapValues({m}) AS m1",
        f"mapContains({m}, 'a') AS m2",
        f"tupleElement({t}, 1) AS u0",
        f"tupleElement({t}, 2) AS u1",
        f"toString({t}) AS u2",
    ]
    aliases = [p.rsplit(" AS ", 1)[1] for p in select_parts]
    return (
        f"SELECT {', '.join(select_parts)} FROM t "
        f"ORDER BY {_p6_order_aliases(aliases)} "
        f"LIMIT {rng.randint(1, 10)}"
    )


def generate_phase6_query(
    rng: random.Random,
    cols: list[dict[str, Any]],
    join_col: dict[str, Any],
) -> str:
    shapes = [
        "join",
        "join",
        "window",
        "window",
        "with_scalar",
        "with_scalar",
        "with_cte",
        "union",
        "union",
        "limit_by",
        "array_join",
        "array_join",
        "functions",
        "functions",
        "array_funcs",
        "agg",
        "agg",
        "group",
        "group",
        "general",
        "general",
    ]
    shape = rng.choice(shapes)
    if shape == "join":
        return _p6_join_query(rng, cols, join_col)
    if shape == "window":
        return _p6_window_query(rng, cols)
    if shape == "with_scalar":
        return _p6_with_scalar_query(rng, cols)
    if shape == "with_cte":
        return _p6_with_cte_query(rng, cols)
    if shape == "union":
        return _p6_union_query(rng, cols)
    if shape == "limit_by":
        return _p6_limit_by_query(rng, cols)
    if shape == "array_join":
        return _p6_array_join_query(rng, cols)
    if shape == "functions":
        return _p6_functions_query(rng, cols)
    if shape == "array_funcs":
        return _p6_array_funcs_query(rng, cols)
    if shape == "agg":
        return _p6_agg_query(rng, cols)
    if shape == "group":
        return _p6_group_query(rng, cols)
    return _p6_general_query(rng, cols)


def generate_phase6_session(
    rng: random.Random, max_queries: int
) -> list[dict[str, Any]]:
    cols: list[dict[str, Any]] = []
    idx = 0
    # Always include Tier-2/3 composite and dictionary columns so ARRAY JOIN
    # and array/map functions are exercised every session.
    for kind, sql_type, pool in PHASE6_TIER2_TYPES:
        cols.append(
            {
                "name": f"c{idx}",
                "dtype": sql_type,
                "kind": kind,
                "pool": pool,
                "category": "phase6",
            }
        )
        idx += 1
    tier1_pick = rng.sample(
        PHASE6_TIER1_TYPES, k=rng.randint(2, min(4, len(PHASE6_TIER1_TYPES)))
    )
    for kind, sql_type, pool in tier1_pick:
        cols.append(
            {
                "name": f"c{idx}",
                "dtype": sql_type,
                "kind": kind,
                "pool": pool,
                "category": "phase6",
            }
        )
        idx += 1
    base_pick = rng.sample(COLUMN_TYPES, k=rng.randint(1, 2))
    for kind, sql_type, pool in base_pick:
        cols.append(
            {
                "name": f"c{idx}",
                "dtype": sql_type,
                "kind": kind,
                "pool": pool,
                "category": (
                    "numeric"
                    if kind in NUMERIC_TYPES
                    else "string"
                    if kind in STRING_TYPES
                    else "date"
                ),
            }
        )
        idx += 1

    orderable = [
        c for c in cols if c["kind"] not in PHASE6_COMPOSITE_KINDS
    ]
    n_order = rng.randint(1, min(2, len(orderable)))
    order_cols = rng.sample([c["name"] for c in orderable], k=n_order)
    index_granularity = rng.randint(2, 8)

    col_defs = ", ".join(f"{c['name']} {c['dtype']}" for c in cols)
    create_sql = (
        f"CREATE TABLE t ({col_defs}) ENGINE = MergeTree "
        f"ORDER BY ({', '.join(order_cols)}) "
        f"SETTINGS index_granularity = {index_granularity};"
    )
    items: list[dict[str, Any]] = [stmt_item(create_sql)]

    col_names = [c["name"] for c in cols]
    insert_prefix = f"INSERT INTO t ({', '.join(col_names)}) VALUES "

    n_batches = rng.randint(1, 3)
    batch_id = 0
    first_rows: list[list[str]] = []
    for offset in range(3):
        first_rows.append(
            [c["pool"][min(offset, len(c["pool"]) - 1)] for c in cols]
        )
    if n_batches == 1:
        for _ in range(rng.randint(0, 2)):
            first_rows.append([rng.choice(c["pool"]) for c in cols])
        for row in first_rows:
            items.append(
                insert_row_item(batch_id, insert_prefix, "(" + ", ".join(row) + ")")
            )
    else:
        rng.shuffle(first_rows)
        for row in first_rows:
            items.append(
                insert_row_item(batch_id, insert_prefix, "(" + ", ".join(row) + ")")
            )
        for b in range(1, n_batches):
            batch_id = b
            for _ in range(rng.randint(1, 4)):
                row = [rng.choice(c["pool"]) for c in cols]
                items.append(
                    insert_row_item(
                        batch_id, insert_prefix, "(" + ", ".join(row) + ")"
                    )
                )

    # Second table for JOINs: key column matches a scalar column of t.
    join_col = rng.choice(orderable)
    u_create = (
        f"CREATE TABLE u (k {join_col['dtype']}, payload String, val UInt32) "
        f"ENGINE = MergeTree ORDER BY (k) "
        f"SETTINGS index_granularity = 2;"
    )
    items.append(stmt_item(u_create))
    u_prefix = "INSERT INTO u (k, payload, val) VALUES "
    u_batch = 100
    for i in range(rng.randint(3, 4)):
        kv = rng.choice(join_col["pool"])
        payload = ["p0", "p1", "p2"][i % 3]
        row_sql = f"({kv}, '{payload}', {10 * (i + 1)})"
        items.append(insert_row_item(u_batch, u_prefix, row_sql))

    if rng.random() < 0.5:
        items.append(stmt_item("OPTIMIZE TABLE t FINAL;"))

    n_queries = rng.randint(1, max(1, max_queries))
    for _ in range(n_queries):
        items.append(
            stmt_item(generate_phase6_query(rng, cols, join_col))
        )
    return items


# ---------------------------------------------------------------------------
# Execution + shrinking
# ---------------------------------------------------------------------------

def is_clickhouse_binary(path: str) -> bool:
    return os.path.basename(path).lower() == "clickhouse"


def run_sql(binary: str, sql: str, timeout: float) -> tuple[int, bytes, bytes]:
    with tempfile.TemporaryDirectory(prefix="ch_fuzz_") as tmp:
        cmd = [binary]
        if is_clickhouse_binary(binary):
            cmd.append("local")
        cmd += ["--path", tmp, "-q", sql]
        env = os.environ.copy()
        env["TZ"] = "UTC"
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                timeout=timeout,
                stdin=subprocess.DEVNULL,
                env=env,
            )
        except subprocess.TimeoutExpired as exc:
            out = exc.stdout if isinstance(exc.stdout, (bytes, bytearray)) else b""
            err = exc.stderr if isinstance(exc.stderr, (bytes, bytearray)) else b""
            return 124, bytes(out), bytes(err) + b"timeout"
        except OSError as exc:
            return 127, b"", str(exc).encode("utf-8", "replace")
        return proc.returncode, proc.stdout, proc.stderr


def results_differ(
    oracle_result: tuple[int, bytes, bytes],
    sut_result: tuple[int, bytes, bytes],
) -> bool:
    o_rc, o_out, _o_err = oracle_result
    s_rc, s_out, _s_err = sut_result
    # Compare exit status and TabSeparated stdout.  If both fail identically,
    # that is not a differential mismatch.
    return o_rc != s_rc or o_out != s_out


class Shrinker:
    def __init__(self, oracle: str, sut: str, timeout: float) -> None:
        self.oracle = oracle
        self.sut = sut
        self.timeout = timeout
        self.cache: dict[str, bool] = {}
        self.base_oracle_rc = 0
        self.base_sut_rc = 0

    def fails(self, sql: str) -> bool:
        if not sql.strip():
            return False
        if sql in self.cache:
            return self.cache[sql]
        o = run_sql(self.oracle, sql, self.timeout)
        s = run_sql(self.sut, sql, self.timeout)
        result = results_differ(o, s)
        # Preserve the original failure class: if the oracle initially
        # succeeded (or rc differed), do not shrink into a script where both
        # sides fail with an unrelated error (e.g. missing table rc=60).
        if result and (self.base_oracle_rc == 0 or self.base_oracle_rc != self.base_sut_rc):
            if o[0] != 0 and s[0] != 0:
                result = False
        self.cache[sql] = result
        return result

    def shrink(
        self,
        items: list[dict[str, Any]],
        oracle_rc: int | None = None,
        sut_rc: int | None = None,
    ) -> list[dict[str, Any]]:
        if oracle_rc is not None:
            self.base_oracle_rc = oracle_rc
        if sut_rc is not None:
            self.base_sut_rc = sut_rc
        self.cache = {}
        # Classic ddmin over statement/row items, followed by a 1-minimal pass.
        self.cache[render_items(items)] = True
        n = 2
        while len(items) >= 2:
            chunk_size = (len(items) + n - 1) // n
            ranges = [
                (i, min(i + chunk_size, len(items)))
                for i in range(0, len(items), chunk_size)
            ]
            reduced = False
            for start, end in ranges:
                candidate = items[:start] + items[end:]
                if candidate and self.fails(render_items(candidate)):
                    items = candidate
                    n = max(n - 1, 2)
                    reduced = True
                    break
            if not reduced:
                if n >= len(items):
                    break
                n = min(len(items), n * 2)

        changed = True
        while changed:
            changed = False
            for i in range(len(items)):
                candidate = items[:i] + items[i + 1 :]
                if candidate and self.fails(render_items(candidate)):
                    items = candidate
                    changed = True
                    break
        return items


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Deterministic differential SQL fuzzer with delta shrinking."
    )
    p.add_argument("--seeds", type=int, default=1000, help="number of seeds to run")
    p.add_argument(
        "--seed-start", type=int, default=0, help="first seed number (default: 0)"
    )
    p.add_argument(
        "--oracle",
        default=DEFAULT_ORACLE,
        help=f"oracle binary (default: {DEFAULT_ORACLE})",
    )
    p.add_argument("--sut", required=True, help="system-under-test binary")
    p.add_argument(
        "--out-dir",
        default=DEFAULT_OUT_DIR,
        help=f"regression output directory (default: {DEFAULT_OUT_DIR})",
    )
    p.add_argument(
        "--max-queries",
        type=int,
        default=8,
        help="maximum SELECT queries per seed (default: 8)",
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
        help=f"per-run timeout seconds (default: {DEFAULT_TIMEOUT})",
    )
    p.add_argument(
        "--phase6",
        action="store_true",
        help=(
            "enable expanded Phase 6 generators (Tier-1/2/3 types, JOIN, WITH, "
            "UNION, windows, LIMIT BY, ARRAY JOIN, date/JSON/array/map "
            "functions, and aggregate combinators)"
        ),
    )
    p.add_argument("--verbose", action="store_true", help="print per-seed progress")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.seeds < 0:
        print("error: --seeds must be >= 0", file=sys.stderr)
        return 2
    if not (os.path.isfile(args.oracle) and os.access(args.oracle, os.X_OK)):
        print(f"error: oracle binary not executable: {args.oracle}", file=sys.stderr)
        return 2
    if not (os.path.isfile(args.sut) and os.access(args.sut, os.X_OK)):
        print(f"error: sut binary not executable: {args.sut}", file=sys.stderr)
        return 2

    out_dir = os.path.abspath(args.out_dir)
    shrinker = Shrinker(args.oracle, args.sut, args.timeout)
    regressions: list[str] = []

    for seed in range(args.seed_start, args.seed_start + args.seeds):
        rng = random.Random(seed)
        items = generate_session(rng, args.max_queries, phase6=args.phase6)
        full_sql = render_items(items)
        if args.verbose:
            print(f"seed {seed}: {len(items)} items, {len(full_sql)} bytes")

        oracle_result = run_sql(args.oracle, full_sql, args.timeout)
        sut_result = run_sql(args.sut, full_sql, args.timeout)
        if not results_differ(oracle_result, sut_result):
            continue

        print(f"MISMATCH seed {seed}; shrinking...")
        minimal = shrinker.shrink(items, oracle_result[0], sut_result[0])
        minimal_sql = render_items(minimal)
        # Re-run the minimal script to save the exact outputs observed.
        min_oracle = run_sql(args.oracle, minimal_sql, args.timeout)
        min_sut = run_sql(args.sut, minimal_sql, args.timeout)

        os.makedirs(out_dir, exist_ok=True)
        stem = os.path.join(out_dir, f"seed_{seed}")
        with open(stem + ".sql", "w", encoding="utf-8") as fh:
            fh.write(minimal_sql)
        with open(stem + ".oracle.tsv", "wb") as fh:
            fh.write(min_oracle[1])
        with open(stem + ".sut.tsv", "wb") as fh:
            fh.write(min_sut[1])

        regressions.append(stem + ".sql")
        print(
            f"  saved {stem}.sql ({len(minimal)} items), "
            f"oracle_rc={min_oracle[0]} sut_rc={min_sut[0]}"
        )

    print(
        f"seeds={args.seeds} seed_start={args.seed_start} "
        f"max_queries={args.max_queries} regressions={len(regressions)}"
    )
    for path in regressions:
        print(f"  regression: {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
