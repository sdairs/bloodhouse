#!/usr/bin/env python3
"""Deterministic ClickBench mutant SQL fuzzer (200+ anti-cheating queries).

Generates mutated single-table queries over the ClickBench ``hits`` table
covering filters, grouping, aggregates, HAVING, time expressions,
REGEXP_REPLACE, ordering, and LIMIT/OFFSET, then differentially verifies each
against the ClickHouse oracle using the shared tie-aware comparator from
``run_clickbench.py``.

The generator is deterministic for a given ``--seed`` and always produces the
same sequence of SQL statements for the same ``--count``.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import sys
import tempfile
import time
from collections import Counter
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from run_clickbench import (  # noqa: E402
    DEFAULT_DATA_DIR,
    DEFAULT_ORACLE,
    DEFAULT_SUT,
    SCALE_ROWS,
    compare_outputs,
    execute_query,
    load_dataset,
    parse_output,
    parse_schema_columns,
    strip_limit_offset,
    verify_with_full_results,
)

DEFAULT_CREATE_SQL = os.path.join(SCRIPT_DIR, "create.sql")

EXTRACT_UNITS = ["minute", "hour", "day", "month", "year"]
DATE_TRUNC_UNITS = ["minute", "hour", "day"]

# (column, pattern SQL literal, replacement SQL literal)
REGEX_CASES: list[tuple[str, str, str]] = [
    ("URL", r"'^https?://(?:www\.)?([^/]+)/.*$'", r"'\1'"),
    ("URL", r"'https?://'", "''"),
    ("URL", r"'[0-9]+'", "'N'"),
    ("URL", r"'^[a-z]+://'", "''"),
    ("URL", r"'\.html?$'", "''"),
    ("Referer", r"'^https?://(?:www\.)?([^/]+)/.*$'", r"'\1'"),
    ("Referer", r"'www\.'", "'x'"),
    ("Referer", r"'[^a-zA-Z]+'", "'-'"),
    ("Referer", r"'[0-9]+'", "'N'"),
    ("Referer", r"'^[a-z]+://'", "''"),
]

LIKE_PATTERNS = [
    "%google%",
    "%Google%",
    "%http%",
    "%www%",
    "%mail%",
    "%yandex%",
    "%com%",
    "%ru%",
    "%a%",
    "%0%",
    "%search%",
    "%",
]

DATE_VALUES = [
    "2013-07-01",
    "2013-07-14",
    "2013-07-15",
    "2013-07-20",
    "2013-07-31",
    "2013-06-01",
]

DATETIME_VALUES = [
    "2013-07-14 00:00:00",
    "2013-07-14 12:00:00",
    "2013-07-15 00:00:00",
    "2013-07-15 23:59:59",
    "2013-07-01 00:00:00",
]

KNOWN_INT_VALUES: dict[str, list[int]] = {
    "CounterID": [62, 62, 62, 17, 1500, 100],
    "AdvEngineID": [0, 1, 2, 5],
    "IsRefresh": [0, 1],
    "IsLink": [0, 1],
    "IsDownload": [0, 1],
    "DontCountHits": [0, 1],
    "SearchEngineID": [0, 1, 2, 3],
    "RegionID": [1, 2, 3, 10, 100, 839],
    "ResolutionWidth": [0, 800, 1024, 1280, 1920],
    "ResolutionHeight": [0, 600, 768, 1024, 1080],
    "MobilePhone": [0, 1],
    "GoodEvent": [1, 2],
    "JavaEnable": [0, 1],
    "WatchID": [9110818468285196899, 8156744413230856864],
    "UserID": [-2461439046089301801, 435090932899640449],
    "ClientIP": [-1216690514, 0, 100],
    "WindowClientWidth": [0, 800, 1024, 1280, 1600],
    "WindowClientHeight": [0, 600, 768, 900, 1080],
    "ClientTimeZone": [-1, 0, 1, 3, 5],
}

GENERIC_INT_VALUES = [0, 1, 2, 5, 10, 50, 100, 500, 1000, -1]

SHAPES = [
    "projection_filter",
    "agg_single",
    "agg_multi",
    "agg_positional",
    "time_expr",
    "regex_expr",
    "having_distinct",
]

SIMPLE_OPS = ["=", "<>", ">", "<", ">=", "<="]
PRED_KINDS = [
    "eq",
    "ne",
    "gt",
    "lt",
    "ge",
    "le",
    "between",
    "in",
    "like",
    "not_like",
    "and",
    "or",
]


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class MutantGenerator:
    def __init__(self, seed: int, count: int, schema_cols: list[tuple[str, str]]):
        self.rng = random.Random(seed)
        self.seed = seed
        self.count = count
        self.schema = schema_cols
        self.all_cols = [name for name, _ in schema_cols]
        self.int_cols: list[str] = []
        self.str_cols: list[str] = []
        self.date_cols: list[str] = []
        self.datetime_cols: list[str] = []
        for name, typ in schema_cols:
            up = typ.upper()
            if "TIMESTAMP" in up or "DATETIME" in up:
                self.datetime_cols.append(name)
            elif up.startswith("DATE") or up == "DATE":
                self.date_cols.append(name)
            elif up.startswith(("BIGINT", "INTEGER", "SMALLINT", "INT", "UINT")):
                self.int_cols.append(name)
            elif up.startswith(("TEXT", "VARCHAR", "CHAR", "STRING")):
                self.str_cols.append(name)
            else:
                # Fallback: treat unknown types as string if they look textual.
                self.str_cols.append(name)
        if not self.date_cols:
            self.date_cols = ["EventDate"]
        if not self.datetime_cols:
            self.datetime_cols = ["EventTime"]
        if not self.int_cols:
            self.int_cols = self.all_cols[:10]
        if not self.str_cols:
            self.str_cols = self.all_cols[-10:]
        self.datetime_cols.sort(key=lambda c: (c != "EventTime", c))

    # -- column / value helpers ------------------------------------------------

    def int_value(self, col: str) -> int:
        vals = KNOWN_INT_VALUES.get(col)
        if vals:
            return self.rng.choice(vals)
        return self.rng.choice(GENERIC_INT_VALUES)

    def pick_int_col(self) -> str:
        # Bias toward recognizable low-cardinality columns while still using all.
        if self.rng.random() < 0.55:
            pool = [
                "CounterID",
                "RegionID",
                "AdvEngineID",
                "ResolutionWidth",
                "IsRefresh",
                "SearchEngineID",
                "MobilePhone",
                "GoodEvent",
                "DontCountHits",
            ]
            pool = [c for c in pool if c in self.int_cols]
            if pool:
                return self.rng.choice(pool)
        return self.rng.choice(self.int_cols)

    def pick_str_col(self) -> str:
        if self.rng.random() < 0.55:
            pool = [
                c
                for c in ["URL", "Referer", "Title", "SearchPhrase", "MobilePhoneModel", "Params"]
                if c in self.str_cols
            ]
            if pool:
                return self.rng.choice(pool)
        return self.rng.choice(self.str_cols)

    def pick_date_col(self) -> str:
        return self.rng.choice(self.date_cols)

    def pick_datetime_col(self) -> str:
        return self.rng.choice(self.datetime_cols)

    def pick_any_col(self) -> str:
        return self.rng.choice(self.all_cols)

    # -- predicates ------------------------------------------------------------

    def _simple_pred(self, kind: str) -> tuple[str, set[str]]:
        features: set[str] = {kind}
        if kind == "between":
            if self.rng.random() < 0.55:
                col = self.pick_date_col()
                a, b = sorted(self.rng.sample(DATE_VALUES, 2))
                return f"{col} BETWEEN '{a}' AND '{b}'", features | {col}
            col = self.pick_int_col()
            a = self.int_value(col)
            b = self.int_value(col)
            if a > b:
                a, b = b, a
            return f"{col} BETWEEN {a} AND {b}", features | {col}
        if kind == "in":
            r = self.rng.random()
            if r < 0.2:
                col = self.pick_date_col()
                vals = sorted(self.rng.sample(DATE_VALUES, self.rng.randint(2, 3)))
                lst = ", ".join(f"'{v}'" for v in vals)
                return f"{col} IN ({lst})", features | {col}
            if r < 0.35:
                col = self.pick_datetime_col()
                vals = self.rng.sample(DATETIME_VALUES, self.rng.randint(2, 3))
                lst = ", ".join(f"'{v}'" for v in vals)
                return f"{col} IN ({lst})", features | {col}
            if r < 0.55:
                col = self.pick_str_col()
                vals = self.rng.sample(["", "Google", "http", "www", "mail"], self.rng.randint(2, 3))
                lst = ", ".join(_lit(v) for v in vals)
                return f"{col} IN ({lst})", features | {col}
            col = self.pick_int_col()
            vals: list[int] = []
            while len(vals) < self.rng.randint(2, 4):
                v = self.int_value(col)
                if v not in vals:
                    vals.append(v)
            lst = ", ".join(str(v) for v in vals)
            return f"{col} IN ({lst})", features | {col}
        if kind in ("like", "not_like"):
            col = self.pick_str_col()
            pat = self.rng.choice(LIKE_PATTERNS)
            if kind == "like":
                return f"{col} LIKE '{pat}'", features | {col}
            return f"{col} NOT LIKE '{pat}'", features | {col}

        # Simple comparison operators.
        op = {
            "eq": "=",
            "ne": "<>",
            "gt": ">",
            "lt": "<",
            "ge": ">=",
            "le": "<=",
        }[kind]
        r = self.rng.random()
        if r < 0.22:
            col = self.pick_date_col()
            date_val = self.rng.choice(DATE_VALUES)
            return f"{col} {op} '{date_val}'", features | {col}
        if r < 0.34:
            col = self.pick_datetime_col()
            val = self.rng.choice(DATETIME_VALUES)
            return f"{col} {op} '{val}'", features | {col}
        if r < 0.50:
            col = self.pick_str_col()
            if op == "<>":
                val = _lit("")
            elif op == "=":
                val = self.rng.choice([_lit(""), _lit("Google"), _lit("http")])
            else:
                val = _lit(self.rng.choice(["", "Google", "http", "www"]))
            return f"{col} {op} {val}", features | {col}
        col = self.pick_int_col()
        val = self.int_value(col)
        return f"{col} {op} {val}", features | {col}

    def make_predicate(self, i: int, salt: int = 0) -> tuple[str, set[str]]:
        kind = PRED_KINDS[(i + salt * 5) % len(PRED_KINDS)]
        if kind in ("and", "or"):
            k1 = PRED_KINDS[(i + salt * 5 + 2) % len(SIMPLE_OPS)]
            k2 = PRED_KINDS[(i + salt * 5 + 4) % len(SIMPLE_OPS)]
            p1, f1 = self._simple_pred(k1)
            p2, f2 = self._simple_pred(k2)
            joiner = kind.upper()
            return f"({p1}) {joiner} ({p2})", f1 | f2 | {kind}
        return self._simple_pred(kind)

    def make_where(self, i: int, salt: int = 0) -> tuple[str, set[str]]:
        p1, f1 = self.make_predicate(i, salt)
        if self.rng.random() < 0.35:
            p2, f2 = self.make_predicate(i, salt + 3)
            if self.rng.random() < 0.5:
                return f"WHERE ({p1}) AND ({p2})", f1 | f2 | {"where_and"}
            return f"WHERE ({p1}) OR ({p2})", f1 | f2 | {"where_or"}
        return f"WHERE {p1}", f1

    # -- select / aggregate expression helpers ---------------------------------

    def make_agg(self, i: int, idx: int) -> tuple[str, str, set[str]]:
        """Return (expression SQL, alias, features)."""
        kind = (i + idx) % 7
        alias = f"a{idx}"
        if kind == 0:
            return "COUNT(*)", alias, {"COUNT(*)"}
        if kind == 1:
            col = self.pick_int_col()
            return f"SUM({col})", alias, {"SUM", col}
        if kind == 2:
            col = self.pick_int_col()
            return f"AVG({col})", alias, {"AVG", col}
        if kind == 3:
            col = self.pick_any_col()
            return f"MIN({col})", alias, {"MIN", col}
        if kind == 4:
            col = self.pick_any_col()
            return f"MAX({col})", alias, {"MAX", col}
        if kind == 5:
            col = self.rng.choice(self.int_cols + self.str_cols)
            return f"uniqExact({col})", alias, {"uniqExact", col}
        col = self.rng.choice(self.int_cols + self.str_cols)
        return f"COUNT(DISTINCT {col})", alias, {"COUNT(DISTINCT)", "count_distinct", col}

    def make_projection_item(self, i: int, idx: int) -> tuple[str, str, set[str]]:
        """Return (select SQL item, order-key reference, features)."""
        alias = f"c{idx}"
        mode = (i + idx) % 10
        if mode == 0:
            unit = EXTRACT_UNITS[(i + idx) % len(EXTRACT_UNITS)]
            expr = f"EXTRACT({unit} FROM EventTime)"
            return f"{expr} AS {alias}", alias, {"extract", f"extract_{unit}"}
        if mode == 1:
            unit = DATE_TRUNC_UNITS[(i + idx) % len(DATE_TRUNC_UNITS)]
            expr = f"DATE_TRUNC('{unit}', EventTime)"
            return f"{expr} AS {alias}", alias, {"date_trunc", f"date_trunc_{unit}"}
        if mode == 2:
            col, pat, repl = REGEX_CASES[(i + idx) % len(REGEX_CASES)]
            expr = f"REGEXP_REPLACE({col}, {pat}, {repl})"
            return f"{expr} AS {alias}", alias, {"REGEXP_REPLACE", col, "regex_pattern"}
        if mode == 3:
            fn = "replaceRegexpAll" if (i + idx) % 2 == 0 else "replaceRegexpOne"
            col, pat, repl = REGEX_CASES[(i + idx) % len(REGEX_CASES)]
            expr = f"{fn}({col}, {pat}, {repl})"
            return f"{expr} AS {alias}", alias, {fn, col}
        if mode == 4:
            needle = self.rng.choice(["google", "http", "www", "mail", "yandex"])
            expr = f"match(URL, '{needle}')"
            return f"{expr} AS {alias}", alias, {"match"}
        if mode == 5 and self.int_cols:
            col = self.pick_int_col()
            k = self.rng.choice([1, 2, 3, 10])
            expr = f"{col} + {k}"
            return f"{expr} AS {alias}", alias, {"arithmetic", col}
        # Plain column, sometimes aliased.
        col = self.pick_any_col()
        if self.rng.random() < 0.35:
            return f"{col} AS {alias}", alias, {col}
        return col, col, {col}

    def make_order_and_limit(
        self,
        i: int,
        order_refs: list[str],
        features: set[str],
        allow_no_order: bool = True,
    ) -> str:
        parts: list[str] = []
        if not (allow_no_order and i % 13 == 0 and order_refs):
            nkeys = 1 if len(order_refs) == 1 or self.rng.random() < 0.7 else 2
            chosen = self.rng.sample(order_refs, min(nkeys, len(order_refs)))
            order_terms: list[str] = []
            for ref in chosen:
                r = self.rng.random()
                if r < 0.25:
                    direction = "ASC"
                    features.add("ORDER_ASC")
                elif r < 0.70:
                    direction = "DESC"
                    features.add("ORDER_DESC")
                else:
                    direction = ""  # default ASC, exercises omitted direction
                    features.add("ORDER_DEFAULT")
                order_terms.append(f"{ref} {direction}".strip())
            parts.append("ORDER BY " + ", ".join(order_terms))
            features.add("ORDER_BY")
        limit_n = self.rng.choice([1, 2, 3, 5, 10, 10, 15, 20, 25])
        limit_sql = f"LIMIT {limit_n}"
        if i % 3 == 0:
            offset = self.rng.choice([0, 1, 2, 5, 10, 20])
            limit_sql += f" OFFSET {offset}"
            features.add("OFFSET")
        parts.append(limit_sql)
        features.add("LIMIT")
        return " ".join(parts)

    # -- shapes ----------------------------------------------------------------

    def gen_projection_filter(self, i: int) -> tuple[str, set[str]]:
        features: set[str] = {"projection_filter"}
        n_items = self.rng.randint(1, 4)
        items: list[str] = []
        refs: list[str] = []
        for idx in range(n_items):
            sql, ref, f = self.make_projection_item(i + idx, idx)
            items.append(sql)
            refs.append(ref)
            features |= f
        where_sql, wf = self.make_where(i, salt=1)
        features |= wf
        tail = self.make_order_and_limit(i, refs, features)
        sql = f"SELECT {', '.join(items)} FROM hits {where_sql} {tail}"
        return sql, features

    def gen_agg_single(self, i: int) -> tuple[str, set[str]]:
        features: set[str] = {"agg_single", "GROUP_BY"}
        key = self.pick_any_col()
        features.add(key)
        where_sql = ""
        if i % 4 != 0:
            where_sql, wf = self.make_where(i, salt=2)
            features |= wf
        aggs: list[tuple[str, str]] = []
        for idx in range(self.rng.randint(2, 3)):
            expr, alias, f = self.make_agg(i, idx)
            aggs.append((expr, alias))
            features |= f
        select_parts = [key] + [f"{expr} AS {alias}" for expr, alias in aggs]
        group_cols = [key]
        if self.rng.random() < 0.45:
            # Add a second grouping key on some single-shape queries.
            key2 = self.pick_any_col()
            while key2 == key:
                key2 = self.pick_any_col()
            select_parts.insert(1, key2)
            group_cols.append(key2)
            features.add("GROUP_BY_MULTI")
        group_sql = "GROUP BY " + ", ".join(group_cols)
        having_sql = ""
        if i % 3 != 0:
            threshold = self.rng.choice([0, 1, 2, 5, 10])
            having_sql = f"HAVING COUNT(*) > {threshold}"
            features.add("HAVING")
        # Order by an aggregate alias/expression or the key.
        if self.rng.random() < 0.30:
            order_ref = aggs[0][0]
            features.add("ORDER_BY_AGG_EXPR")
        else:
            order_ref = self.rng.choice([alias for _, alias in aggs] + group_cols)
        tail = self.make_order_and_limit(i, [order_ref], features)
        sql = (
            f"SELECT {', '.join(select_parts)} FROM hits {where_sql} "
            f"{group_sql} {having_sql} {tail}"
        )
        return " ".join(sql.split()), features

    def gen_agg_multi(self, i: int) -> tuple[str, set[str]]:
        features: set[str] = {"agg_multi", "GROUP_BY", "GROUP_BY_MULTI"}
        key1 = self.pick_any_col()
        key2 = self.pick_any_col()
        while key2 == key1:
            key2 = self.pick_any_col()
        features |= {key1, key2}
        where_sql, wf = self.make_where(i, salt=3)
        features |= wf
        aggs: list[tuple[str, str]] = []
        for idx in range(self.rng.randint(2, 3)):
            expr, alias, f = self.make_agg(i + 1, idx)
            aggs.append((expr, alias))
            features |= f
        select_parts = [key1, key2] + [f"{expr} AS {alias}" for expr, alias in aggs]
        group_sql = f"GROUP BY {key1}, {key2}"
        having_sql = ""
        if i % 2 == 0:
            having_sql = f"HAVING COUNT(*) > {self.rng.choice([0, 1, 2, 5])}"
            features.add("HAVING")
        refs = [alias for _, alias in aggs] + [key1, key2]
        tail = self.make_order_and_limit(i, refs, features)
        sql = (
            f"SELECT {', '.join(select_parts)} FROM hits {where_sql} "
            f"{group_sql} {having_sql} {tail}"
        )
        return " ".join(sql.split()), features

    def gen_agg_positional(self, i: int) -> tuple[str, set[str]]:
        features: set[str] = {"agg_positional", "GROUP_BY", "GROUP_BY_POSITIONAL"}
        key1 = self.pick_any_col()
        select_parts = [key1]
        features.add(key1)
        two = i % 2 == 0
        if two:
            key2 = self.pick_any_col()
            while key2 == key1:
                key2 = self.pick_any_col()
            select_parts.append(key2)
            features.add(key2)
            group_sql = "GROUP BY 1, 2"
            features.add("GROUP_BY_1_2")
        else:
            group_sql = "GROUP BY 1"
            features.add("GROUP_BY_1")
        aggs: list[tuple[str, str]] = []
        for idx in range(self.rng.randint(1, 3)):
            expr, alias, f = self.make_agg(i + 2, idx)
            aggs.append((expr, alias))
            features |= f
            select_parts.append(f"{expr} AS {alias}")
        where_sql = ""
        if i % 3 != 1:
            where_sql, wf = self.make_where(i, salt=4)
            features |= wf
        having_sql = ""
        if i % 4 != 0:
            having_sql = f"HAVING COUNT(*) > {self.rng.choice([0, 1, 2, 5])}"
            features.add("HAVING")
        refs = [alias for _, alias in aggs] + [key1]
        tail = self.make_order_and_limit(i, refs, features)
        sql = (
            f"SELECT {', '.join(select_parts)} FROM hits {where_sql} "
            f"{group_sql} {having_sql} {tail}"
        )
        return " ".join(sql.split()), features

    def gen_time_expr(self, i: int) -> tuple[str, set[str]]:
        features: set[str] = {"time_expr", "GROUP_BY"}
        if i % 2 == 0:
            unit = EXTRACT_UNITS[(i // 2) % len(EXTRACT_UNITS)]
            expr = f"EXTRACT({unit} FROM EventTime)"
            col_feature = f"extract_{unit}"
            features |= {"extract", "EXTRACT"}
        else:
            unit = DATE_TRUNC_UNITS[(i // 2) % len(DATE_TRUNC_UNITS)]
            expr = f"DATE_TRUNC('{unit}', EventTime)"
            col_feature = f"date_trunc_{unit}"
            features |= {"date_trunc", "DATE_TRUNC"}
        features.add(col_feature)
        where_sql = ""
        if i % 3 != 0:
            where_sql, wf = self.make_where(i, salt=5)
            features |= wf
        select_parts = [f"{expr} AS t", "COUNT(*) AS c"]
        aggs_extra = self.rng.choice(
            [None, ("AVG(ResolutionWidth)", "avg_w"), ("SUM(AdvEngineID)", "sum_e")]
        )
        if aggs_extra is not None:
            select_parts.append(f"{aggs_extra[0]} AS {aggs_extra[1]}")
            features.add("AVG" if "AVG" in aggs_extra[0] else "SUM")
        group_keys = ["t"]
        if i % 4 == 0:
            group_keys.append("CounterID")
            select_parts.insert(1, "CounterID")
            features.add("GROUP_BY_MULTI")
        group_sql = "GROUP BY " + ", ".join(group_keys)
        having_sql = ""
        if i % 3 == 1:
            having_sql = f"HAVING COUNT(*) > {self.rng.choice([0, 1, 2, 5])}"
            features.add("HAVING")
        refs = ["t", "c"]
        if len(group_keys) > 1:
            refs.append("CounterID")
        tail = self.make_order_and_limit(i, refs, features)
        sql = (
            f"SELECT {', '.join(select_parts)} FROM hits {where_sql} "
            f"{group_sql} {having_sql} {tail}"
        )
        return " ".join(sql.split()), features

    def gen_regex_expr(self, i: int) -> tuple[str, set[str]]:
        features: set[str] = {"regex_expr", "GROUP_BY"}
        col, pat, repl = REGEX_CASES[i % len(REGEX_CASES)]
        # Most mutants use REGEXP_REPLACE; some exercise the aliases.
        r = i % 10
        if r == 7:
            fn = "replaceRegexpAll"
        elif r == 8:
            fn = "replaceRegexpOne"
        else:
            fn = "REGEXP_REPLACE"
        features |= {fn, col, "regex_pattern"}
        features.add(f"regex_pattern_{i % len(REGEX_CASES)}")
        expr = f"{fn}({col}, {pat}, {repl})"
        where_sql = f"WHERE {col} <> ''"
        if i % 3 == 0:
            extra_pred, wf = self.make_predicate(i, salt=6)
            where_sql += f" AND ({extra_pred})"
            features |= wf | {"where_and"}
        features.add("ne")
        select_parts = [
            f"{expr} AS k",
            f"AVG(length({col})) AS l",
            "COUNT(*) AS c",
        ]
        features |= {"AVG", "length", "COUNT(*)"}
        if i % 2 == 0:
            select_parts.append(f"MIN({col}) AS mn")
            features.add("MIN")
        group_keys = ["k"]
        if i % 5 == 0:
            group_keys.append("EventDate")
            select_parts.insert(1, "EventDate")
            features.add("GROUP_BY_MULTI")
        group_sql = "GROUP BY " + ", ".join(group_keys)
        having_sql = ""
        if i % 2 == 0:
            threshold = self.rng.choice([0, 1, 2, 5])
            having_sql = f"HAVING COUNT(*) > {threshold}"
            features.add("HAVING")
        refs = ["c", "l", "k"]
        if len(group_keys) > 1:
            refs.append("EventDate")
        tail = self.make_order_and_limit(i, refs, features)
        sql = (
            f"SELECT {', '.join(select_parts)} FROM hits {where_sql} "
            f"{group_sql} {having_sql} {tail}"
        )
        return " ".join(sql.split()), features

    def gen_having_distinct(self, i: int) -> tuple[str, set[str]]:
        features: set[str] = {"having_distinct", "GROUP_BY", "HAVING"}
        key = self.pick_any_col()
        dist_col = self.rng.choice(self.int_cols + self.str_cols)
        uniq_col = self.rng.choice(self.int_cols + self.str_cols)
        features |= {key, "COUNT(DISTINCT)", "uniqExact", "COUNT(*)"}
        where_sql, wf = self.make_where(i, salt=7)
        features |= wf
        select_parts = [
            key,
            f"COUNT(DISTINCT {dist_col}) AS d",
            f"uniqExact({uniq_col}) AS u",
            "COUNT(*) AS c",
        ]
        if key in (dist_col, uniq_col):
            # Still valid, just a different expression mix.
            pass
        if i % 2 == 0:
            select_parts.append("AVG(ResolutionWidth) AS a")
            features.add("AVG")
        group_sql = f"GROUP BY {key}"
        threshold = self.rng.choice([0, 1, 2, 5, 10])
        having_sql = f"HAVING COUNT(*) > {threshold}"
        refs = ["d", "u", "c"]
        tail = self.make_order_and_limit(i, refs, features)
        sql = (
            f"SELECT {', '.join(select_parts)} FROM hits {where_sql} "
            f"{group_sql} {having_sql} {tail}"
        )
        return " ".join(sql.split()), features

    def generate(self) -> list[dict[str, Any]]:
        mutants: list[dict[str, Any]] = []
        for i in range(self.count):
            shape = SHAPES[i % len(SHAPES)]
            if shape == "projection_filter":
                sql, features = self.gen_projection_filter(i)
            elif shape == "agg_single":
                sql, features = self.gen_agg_single(i)
            elif shape == "agg_multi":
                sql, features = self.gen_agg_multi(i)
            elif shape == "agg_positional":
                sql, features = self.gen_agg_positional(i)
            elif shape == "time_expr":
                sql, features = self.gen_time_expr(i)
            elif shape == "regex_expr":
                sql, features = self.gen_regex_expr(i)
            else:
                sql, features = self.gen_having_distinct(i)
            sql = sql.strip()
            if not sql.endswith(";"):
                sql += ";"
            mutants.append(
                {
                    "id": f"M{i:03d}",
                    "index": i,
                    "shape": shape,
                    "sql": sql,
                    "features": sorted(features),
                }
            )
        return mutants


# ---------------------------------------------------------------------------
# CLI / runner
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Generate and differentially verify ClickBench SQL mutants."
    )
    p.add_argument("--sut", default=DEFAULT_SUT, help=f"SUT binary (default: {DEFAULT_SUT})")
    p.add_argument(
        "--oracle", default=DEFAULT_ORACLE, help=f"oracle binary (default: {DEFAULT_ORACLE})"
    )
    p.add_argument(
        "--data-dir",
        default=DEFAULT_DATA_DIR,
        help=f"dataset directory (default: {DEFAULT_DATA_DIR})",
    )
    p.add_argument("--scale", choices=["10k", "100k", "1m"], default="10k")
    p.add_argument("--format", choices=["tsv", "parquet"], default="tsv")
    p.add_argument("--seed", type=int, default=42, help="deterministic RNG seed (default: 42)")
    p.add_argument("--count", type=int, default=200, help="number of mutants (default: 200)")
    p.add_argument("--timeout", type=float, default=60.0, help="per-query timeout seconds")
    p.add_argument("--out", default=None, help="write JSON report to PATH")
    p.add_argument(
        "--dump-sql",
        default=None,
        help="write generated SQL statements (one per line) to PATH",
    )
    p.add_argument(
        "--create-sql",
        default=DEFAULT_CREATE_SQL,
        help=f"ClickBench create.sql (default: {DEFAULT_CREATE_SQL})",
    )
    p.add_argument(
        "--oracle-only",
        action="store_true",
        help="execute mutants against the oracle only (SQL validity check)",
    )
    return p


def _write_report(path: str, report: dict[str, Any]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2, sort_keys=False)
        fh.write("\n")


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.count <= 0:
        print("error: --count must be positive", file=sys.stderr)
        return 2
    for label, path in (("oracle", args.oracle), ("create.sql", args.create_sql)):
        if not os.path.isfile(path):
            print(f"error: {label} not found: {path}", file=sys.stderr)
            return 2
    if not os.access(args.oracle, os.X_OK):
        print(f"error: oracle not executable: {args.oracle}", file=sys.stderr)
        return 2
    if not args.oracle_only and (
        not os.path.isfile(args.sut) or not os.access(args.sut, os.X_OK)
    ):
        print(f"error: SUT not executable: {args.sut}", file=sys.stderr)
        return 2

    create_sql_text = open(args.create_sql, "r", encoding="utf-8").read()
    schema_pairs = parse_schema_columns(create_sql_text)
    if not schema_pairs:
        print(f"error: could not parse columns from {args.create_sql}", file=sys.stderr)
        return 2

    ext = "tsv" if args.format == "tsv" else "parquet"
    data_file = os.path.join(args.data_dir, f"hits_{args.scale}.{ext}")
    if not os.path.isfile(data_file) or os.path.getsize(data_file) == 0:
        print(
            f"error: dataset not found: {data_file}\n"
            f"       run oracle/clickbench/fetch_clickbench.sh --data-dir {args.data_dir}",
            file=sys.stderr,
        )
        return 2
    format_name = "TabSeparated" if args.format == "tsv" else "Parquet"

    gen = MutantGenerator(args.seed, args.count, schema_pairs)
    mutants = gen.generate()

    if args.dump_sql:
        parent = os.path.dirname(os.path.abspath(args.dump_sql))
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(args.dump_sql, "w", encoding="utf-8") as fh:
            for m in mutants:
                fh.write(m["sql"] + "\n")

    coverage: Counter[str] = Counter()
    for m in mutants:
        coverage.update(m["features"])

    expected_rows = SCALE_ROWS[args.scale]
    tmp_root = tempfile.mkdtemp(prefix="clickbench_fuzz_")
    oracle_state = os.path.join(tmp_root, "oracle_state")
    sut_state = os.path.join(tmp_root, "sut_state")

    report: dict[str, Any] = {
        "seed": args.seed,
        "count": args.count,
        "scale": args.scale,
        "format": args.format,
        "sut": args.sut,
        "oracle": args.oracle,
        "data_file": data_file,
        "oracle_only": bool(args.oracle_only),
        "load": {},
        "coverage": dict(sorted(coverage.items())),
        "summary": {},
        "results": [],
    }

    results: list[dict[str, Any]] = []
    try:
        print(f"Loading {os.path.basename(data_file)} into oracle state...")
        oracle_load = load_dataset(
            args.oracle,
            oracle_state,
            args.create_sql,
            create_sql_text,
            data_file,
            format_name,
            expected_rows,
            args.timeout,
        )
        report["load"]["oracle"] = oracle_load
        if oracle_load["status"] != "ok":
            print(
                f"error: oracle load failed ({oracle_load.get('stage')}): "
                f"{str(oracle_load.get('detail', ''))[:500]}",
                file=sys.stderr,
            )
            if args.out:
                _write_report(args.out, report)
            return 1

        if not args.oracle_only:
            print(f"Loading {os.path.basename(data_file)} into SUT state...")
            sut_load = load_dataset(
                args.sut,
                sut_state,
                args.create_sql,
                create_sql_text,
                data_file,
                format_name,
                expected_rows,
                args.timeout,
            )
            report["load"]["sut"] = sut_load
            if sut_load["status"] != "ok":
                print(
                    f"error: SUT load failed ({sut_load.get('stage')}): "
                    f"{str(sut_load.get('detail', ''))[:500]}",
                    file=sys.stderr,
                )
                if args.out:
                    _write_report(args.out, report)
                return 1

        print(
            f"Running {len(mutants)} mutants (seed={args.seed}, "
            f"{'oracle-only' if args.oracle_only else 'differential'})..."
        )
        for m in mutants:
            entry: dict[str, Any] = {
                "id": m["id"],
                "index": m["index"],
                "shape": m["shape"],
                "sql": m["sql"],
                "features": m["features"],
                "status": "fail",
                "verdict": "mismatch",
                "sut_ms": None,
                "oracle_ms": None,
                "diff": None,
            }
            oracle_res = execute_query(args.oracle, oracle_state, m["sql"], args.timeout)
            entry["oracle_ms"] = oracle_res.get("ms")
            entry["oracle"] = {
                "status": oracle_res.get("status"),
                "returncode": oracle_res.get("returncode"),
                "rows": len(parse_output(oracle_res.get("stdout", ""))),
                "stderr": oracle_res.get("stderr", "")[:500],
            }

            if args.oracle_only:
                if oracle_res["status"] == "ok":
                    entry["status"] = "pass"
                    entry["verdict"] = "oracle_only"
                elif oracle_res["status"] == "timeout":
                    entry["status"] = "timeout"
                    entry["verdict"] = "timeout"
                else:
                    entry["status"] = "error"
                    entry["verdict"] = "oracle_error"
                    entry["diff"] = oracle_res.get("stderr", "")[:1000]
                results.append(entry)
                if entry["status"] != "pass":
                    print(
                        f"{m['id']} {entry['status']} ({m['shape']}): "
                        f"{entry['diff'][:300]}"
                    )
                continue

            sut_res = execute_query(args.sut, sut_state, m["sql"], args.timeout)
            entry["sut_ms"] = sut_res.get("ms")
            entry["sut"] = {
                "status": sut_res.get("status"),
                "returncode": sut_res.get("returncode"),
                "rows": len(parse_output(sut_res.get("stdout", ""))),
                "stderr": sut_res.get("stderr", "")[:500],
            }

            if sut_res["status"] == "timeout":
                entry["status"] = "timeout"
                entry["verdict"] = "timeout"
            elif oracle_res["status"] == "timeout":
                entry["status"] = "timeout"
                entry["verdict"] = "oracle_timeout"
            elif sut_res["status"] != "ok":
                entry["status"] = "error"
                entry["verdict"] = "sut_error"
                entry["diff"] = sut_res.get("stderr", "")[:1000]
            elif oracle_res["status"] != "ok":
                entry["status"] = "error"
                entry["verdict"] = "oracle_error"
                entry["diff"] = oracle_res.get("stderr", "")[:1000]
            else:
                schema_cols = [name for name, _ in schema_pairs]
                cmp_res = compare_outputs(
                    m["sql"],
                    sut_res.get("stdout", ""),
                    oracle_res.get("stdout", ""),
                    schema_cols,
                )
                if not cmp_res["matched"]:
                    full_sql = strip_limit_offset(m["sql"])
                    if full_sql is not None and full_sql != m["sql"]:
                        oracle_full = execute_query(args.oracle, oracle_state, full_sql, args.timeout)
                        sut_full = execute_query(args.sut, sut_state, full_sql, args.timeout)
                        if oracle_full["status"] == "ok" and sut_full["status"] == "ok":
                            verdict = verify_with_full_results(
                                m["sql"],
                                sut_res.get("stdout", ""),
                                oracle_res.get("stdout", ""),
                                sut_full.get("stdout", ""),
                                oracle_full.get("stdout", ""),
                                schema_cols,
                            )
                            if verdict is not None:
                                cmp_res = {"matched": True, "verdict": verdict, "diff": None}
                entry["status"] = "pass" if cmp_res["matched"] else "fail"
                entry["verdict"] = cmp_res["verdict"]
                entry["diff"] = cmp_res.get("diff")
                if "sut_rows" in cmp_res:
                    entry["sut_rows"] = cmp_res["sut_rows"]
                    entry["oracle_rows"] = cmp_res["oracle_rows"]

            results.append(entry)
            if entry["status"] != "pass":
                print(
                    f"{m['id']} {entry['status']} ({entry['verdict']}, {m['shape']}) "
                    f"sut={entry['sut_ms']}ms oracle={entry['oracle_ms']}ms\n"
                    f"  SQL: {m['sql']}\n"
                    f"  {(entry['diff'] or '')[:600]}"
                )
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)

    report["results"] = results
    verdicts: Counter[str] = Counter()
    passed = failed = errors = timeouts = 0
    for r in results:
        verdicts[r["verdict"]] += 1
        if r["status"] == "pass":
            passed += 1
        elif r["status"] == "fail":
            failed += 1
        elif r["status"] == "timeout":
            timeouts += 1
        else:
            errors += 1
    report["summary"] = {
        "total": len(results),
        "passed": passed,
        "failed": failed,
        "errors": errors,
        "timeouts": timeouts,
        "verdicts": dict(sorted(verdicts.items())),
    }

    if args.out:
        _write_report(args.out, report)

    vc_str = ", ".join(f"{k}={v}" for k, v in report["summary"]["verdicts"].items())
    print(
        f"Summary: {passed}/{len(results)} pass, {failed} fail, "
        f"{errors} error, {timeouts} timeout"
        + (f" ({vc_str})" if vc_str else "")
    )
    if args.oracle_only:
        print(f"Generated SQL valid in oracle: {passed}/{len(results)}")
    return 0 if passed == len(results) and len(results) > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
