#!/usr/bin/env python3
"""Standalone deterministic differential fuzzer for RANGE window frames with INTERVAL units.

Compares:
  - SUT:    /home/al/bloodhouse/dist/bloodhouse-local
  - Oracle: /home/al/bloodhouse/oracle/bin/clickhouse local  (run with TZ=UTC)

Covers:
  1. Positive value parity across Date, Date32, DateTime(tz) (including DST transitions),
     Nullable keys, Int8..Int128, UInt8..UInt64, Float32/Float64 (inf/-inf/nan/NULL),
     calendar/fixed/mixed interval offsets, integer offsets, all frame combos,
     one-sided shorthand, ASC/DESC, NULLS FIRST/LAST/default, PARTITION BY shapes,
     multi-window frame-deduplication stress, sum/count/min/max/avg/first_value/last_value/
     arraySort(groupArray(...)), QUALIFY, and named WINDOW clauses.
  2. Error-code parity across rejected types, incompatible interval units, DST DAY/WEEK,
     ROWS with interval, interval on numeric, negative/float/string/NULL/non-constant
     offsets, >= 2147483647, out-of-range storage bounds, reversed same-unit bounds,
     and 0/2 ORDER BY columns.
"""

from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
import datetime as dt
import json
import os
import random
import re
import subprocess
import sys
import tempfile
import time
from typing import Any


DEFAULT_SUT = "/home/al/bloodhouse/dist/bloodhouse-local"
DEFAULT_ORACLE = "/home/al/bloodhouse/oracle/bin/clickhouse"

CODE_RE = re.compile(r"Code:\s*(\d+)\.")

DATE_MIN = dt.date(1970, 1, 1)
DATE_MAX = dt.date(2149, 6, 6)
DATE_ANCHORS = [
    dt.date(1970, 1, 1),
    dt.date(1970, 1, 20),
    dt.date(2023, 1, 31),
    dt.date(2024, 1, 31),
    dt.date(2024, 2, 28),
    dt.date(2024, 2, 29),
    dt.date(2024, 3, 30),
    dt.date(2024, 3, 31),
    dt.date(2149, 5, 1),
    dt.date(2149, 6, 6),
]

DATE32_ANCHORS_STR = [
    "0000-01-01",
    "0000-02-29",
    "1900-01-31",
    "1900-02-28",
    "1969-12-30",
    "1969-12-31",
    "1970-01-01",
    "2000-02-29",
    "2024-02-29",
    "9999-11-30",
    "9999-12-31",
]

# Precomputed UTC epoch seconds around DST transitions (verified via zoneinfo/UTC arithmetic).
# Europe/Berlin:
#   2024-03-31 01:00:00 UTC = 1711846800 (01:59:59 CET -> 03:00:00 CEST)
#   2024-10-27 01:00:00 UTC = 1729990800 (02:59:59 CEST -> 02:00:00 CET)
BERLIN_SPRING_UTC = 1711846800  # 2024-03-31 01:00:00Z
BERLIN_FALL_UTC = 1729990800    # 2024-10-27 01:00:00Z

# America/New_York:
#   2024-03-10 07:00:00 UTC = 1710054000 (01:59:59 EST -> 03:00:00 EDT)
#   2024-11-03 06:00:00 UTC = 1730613600 (01:59:59 EDT -> 01:00:00 EST)
NY_SPRING_UTC = 1710054000      # 2024-03-10 07:00:00Z
NY_FALL_UTC = 1730613600        # 2024-11-03 06:00:00Z

DT_MAX_EPOCH = 4294967295  # 2106-02-07 06:28:15 UTC

POS_KEY_TYPES = [
    ("Date", "date"),
    ("Date32", "date32"),
    ("DateTime('UTC')", "dt_fixed"),
    ("DateTime('Etc/GMT-3')", "dt_fixed"),
    ("DateTime('Europe/Berlin')", "dt_dst_berlin"),
    ("DateTime('America/New_York')", "dt_dst_ny"),
    ("Nullable(Date)", "date_null"),
    ("Nullable(Date32)", "date32_null"),
    ("Nullable(DateTime('UTC'))", "dt_fixed_null"),
    ("Int8", "int"),
    ("Int16", "int"),
    ("Int32", "int"),
    ("Int64", "int"),
    ("Int128", "int"),
    ("UInt8", "uint"),
    ("UInt16", "uint"),
    ("UInt32", "uint"),
    ("UInt64", "uint"),
    ("Float32", "float"),
    ("Float64", "float"),
    ("Nullable(Float32)", "float_null"),
    ("Nullable(Float64)", "float_null"),
]

# Weights emphasizing temporal/nullable/DST keys while still heavily hitting numeric types.
POS_KEY_WEIGHTS = [
    12,  # Date
    12,  # Date32
    10,  # DateTime('UTC')
    8,   # DateTime('Etc/GMT-3')
    10,  # DateTime('Europe/Berlin')
    10,  # DateTime('America/New_York')
    7,   # Nullable(Date)
    7,   # Nullable(Date32)
    7,   # Nullable(DateTime('UTC'))
    3,   # Int8
    3,   # Int16
    3,   # Int32
    3,   # Int64
    3,   # Int128
    3,   # UInt8
    3,   # UInt16
    3,   # UInt32
    3,   # UInt64
    4,   # Float32
    4,   # Float64
    4,   # Nullable(Float32)
    4,   # Nullable(Float64)
]

INT_BOUNDS = {
    "Int8": (-128, 127, 127),
    "Int16": (-32768, 32767, 32767),
    "Int32": (-2147483648, 2147483647, 2147483646),
    "Int64": (-9223372036854775808, 9223372036854775807, 2147483646),
    "Int128": (-(1 << 127), (1 << 127) - 1, 2147483646),
    "UInt8": (0, 255, 255),
    "UInt16": (0, 65535, 65535),
    "UInt32": (0, 4294967295, 2147483646),
    "UInt64": (0, (1 << 64) - 1, 2147483646),
}

DATE_UNIT_OFFSETS = {
    "DAY": [0, 1, 2, 3, 7, 12, 28, 29, 30, 31, 90, 100, 365, 366, 1000, 65534, 65535],
    "WEEK": [0, 1, 2, 3, 12, 52, 100, 1000, 9361, 9362],
    "MONTH": [0, 1, 2, 3, 6, 12, 24, 100, 1000, 1000000000, 2147483646],
    "QUARTER": [0, 1, 2, 3, 4, 12, 100, 1000, 1000000000, 2147483646],
    "YEAR": [0, 1, 2, 3, 4, 12, 100, 1000, 1000000000, 2147483646],
}

DATE32_UNIT_OFFSETS = {
    "DAY": [0, 1, 2, 3, 7, 12, 28, 29, 30, 31, 100, 1000, 65535, 365242, 2932895, 2932896],
    "WEEK": [0, 1, 2, 3, 12, 100, 1000, 9362, 418984, 418985],
    "MONTH": [0, 1, 2, 3, 6, 12, 24, 100, 1000, 1000000000, 2147483646],
    "QUARTER": [0, 1, 2, 3, 4, 12, 100, 1000, 1000000000, 2147483646],
    "YEAR": [0, 1, 2, 3, 4, 12, 100, 1000, 1000000000, 2147483646],
}

DT_FIXED_UNIT_OFFSETS = {
    "SECOND": [0, 1, 2, 3, 12, 59, 60, 61, 100, 1000, 3599, 3600, 3601, 86399, 86400, 604800, 1000000000, 2147483646],
    "MINUTE": [0, 1, 2, 3, 12, 59, 60, 61, 100, 1000, 1440, 10080, 71582787, 71582788],
    "HOUR": [0, 1, 2, 3, 12, 23, 24, 25, 100, 1000, 1193045, 1193046],
    "DAY": [0, 1, 2, 3, 7, 12, 100, 1000, 49709, 49710],
    "WEEK": [0, 1, 2, 3, 12, 100, 1000, 7100, 7101],
}

DT_DST_UNIT_OFFSETS = {
    "SECOND": [0, 1, 2, 3, 12, 60, 1800, 3599, 3600, 3601, 7200, 10800, 86400],
    "MINUTE": [0, 1, 2, 3, 12, 30, 59, 60, 61, 120, 180, 1440],
    "HOUR": [0, 1, 2, 3, 4, 12, 24, 48],
}

DATE_MIXED_FRAMES = [
    "BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 30 DAY PRECEDING",
    "BETWEEN INTERVAL 30 DAY PRECEDING AND INTERVAL 1 MONTH PRECEDING",
    "BETWEEN INTERVAL 1 WEEK PRECEDING AND INTERVAL 1 DAY PRECEDING",
    "BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 WEEK PRECEDING",
    "BETWEEN INTERVAL 1 MONTH PRECEDING AND 2 FOLLOWING",
    "BETWEEN INTERVAL 1 MONTH PRECEDING AND INTERVAL 2 DAY FOLLOWING",
    "BETWEEN INTERVAL 1 YEAR PRECEDING AND INTERVAL 12 MONTH PRECEDING",
    "BETWEEN INTERVAL 12 MONTH PRECEDING AND INTERVAL 1 YEAR PRECEDING",
    "BETWEEN INTERVAL 1 QUARTER PRECEDING AND INTERVAL 3 MONTH PRECEDING",
    "BETWEEN INTERVAL 1 QUARTER PRECEDING AND INTERVAL 90 DAY PRECEDING",
    "BETWEEN INTERVAL 2 WEEK PRECEDING AND INTERVAL 14 DAY PRECEDING",
    "BETWEEN INTERVAL 1 YEAR PRECEDING AND INTERVAL 365 DAY PRECEDING",
    "BETWEEN INTERVAL 1 YEAR PRECEDING AND INTERVAL 366 DAY PRECEDING",
    "BETWEEN INTERVAL 1 MONTH FOLLOWING AND INTERVAL 30 DAY FOLLOWING",
    "BETWEEN INTERVAL 1 DAY FOLLOWING AND INTERVAL 1 WEEK FOLLOWING",
    "BETWEEN INTERVAL 1 WEEK FOLLOWING AND INTERVAL 1 DAY FOLLOWING",
    "BETWEEN 2 PRECEDING AND INTERVAL 1 MONTH FOLLOWING",
]

DT_FIXED_MIXED_FRAMES = [
    "BETWEEN INTERVAL 1 HOUR PRECEDING AND INTERVAL 3600 SECOND PRECEDING",
    "BETWEEN INTERVAL 3600 SECOND PRECEDING AND INTERVAL 1 HOUR PRECEDING",
    "BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 86400 SECOND PRECEDING",
    "BETWEEN INTERVAL 1 WEEK PRECEDING AND INTERVAL 7 DAY PRECEDING",
    "BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 1 WEEK PRECEDING",
    "BETWEEN INTERVAL 1 MINUTE PRECEDING AND 30 FOLLOWING",
    "BETWEEN INTERVAL 1 HOUR PRECEDING AND INTERVAL 59 MINUTE PRECEDING",
    "BETWEEN INTERVAL 1 HOUR PRECEDING AND INTERVAL 61 MINUTE PRECEDING",
    "BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL 25 HOUR FOLLOWING",
]

DT_DST_MIXED_FRAMES = [
    "BETWEEN INTERVAL 1 HOUR PRECEDING AND INTERVAL 3600 SECOND PRECEDING",
    "BETWEEN INTERVAL 1 HOUR PRECEDING AND INTERVAL 59 MINUTE PRECEDING",
    "BETWEEN INTERVAL 1 MINUTE PRECEDING AND INTERVAL 60 SECOND PRECEDING",
    "BETWEEN INTERVAL 1 HOUR PRECEDING AND 1800 FOLLOWING",
]

WIN_FUNCS = [
    "sum(v)",
    "count()",
    "count(v)",
    "min(v)",
    "max(v)",
    "avg(v)",
    "first_value(v)",
    "last_value(v)",
    "arraySort(groupArray(v))",
]

TABLE_SHAPES = [
    "single_part",
    "two_parts",
    "many_parts",
    "empty",
    "one_row_parts",
    "all_null_parts",
    "heavy_ties",
]
TABLE_SHAPE_WEIGHTS = [24, 22, 12, 8, 10, 10, 14]


def format_win_call(func: str, over_ref: str) -> str:
    """Wrap groupArray in arraySort(...) around the OVER clause rather than inside it."""
    if func == "arraySort(groupArray(v))":
        return f"arraySort(groupArray(v) OVER {over_ref})"
    return f"{func} OVER {over_ref}"


@dataclass
class QueryCase:
    idx: int
    kind: str  # "pos" or "neg"
    category: str
    key_type: str
    sql: str
    shape: str = ""
    notes: str = ""
    win_funcs: tuple[str, ...] = ()


@dataclass
class ExecResult:
    returncode: int
    stdout: str
    stderr: str
    error_code: int | None
    timed_out: bool


@dataclass
class Mismatch:
    idx: int
    kind: str
    category: str
    key_type: str
    shape: str
    reason: str
    ch_rc: int
    bh_rc: int
    ch_code: int | None
    bh_code: int | None
    ch_out: str
    bh_out: str
    ch_err: str
    bh_err: str
    sql: str
    notes: str = ""


def fmt_date32_ymd(year: int, month: int, day: int) -> str:
    return f"{year:04d}-{month:02d}-{day:02d}"


def is_leap(year: int) -> bool:
    return (year % 4 == 0 and year % 100 != 0) or (year % 400 == 0)


def days_in_month(year: int, month: int) -> int:
    if month == 2:
        return 29 if is_leap(year) else 28
    if month in (4, 6, 9, 11):
        return 30
    return 31


def gen_date_literal(rng: random.Random, pool: list[dt.date] | None = None) -> str:
    r = rng.random()
    if pool and r < 0.55:
        d = rng.choice(pool)
        return f"'{d.isoformat()}'"
    if r < 0.80:
        d = rng.choice(DATE_ANCHORS)
        return f"'{d.isoformat()}'"
    if r < 0.90:
        # Month-end / leap-year cluster
        y = rng.choice([1970, 1972, 1999, 2000, 2020, 2023, 2024, 2025, 2100, 2148, 2149])
        m = rng.randint(1, 12)
        if y == 2149 and m > 6:
            m = rng.randint(1, 6)
        dim = days_in_month(y, m)
        if y == 2149 and m == 6:
            day = rng.choice([1, 5, 6])
        else:
            day = rng.choice([1, 2, 27, 28, dim - 1 if dim > 1 else 1, dim])
        return f"'{dt.date(y, m, day).isoformat()}'"
    span = (DATE_MAX - DATE_MIN).days
    d = DATE_MIN + dt.timedelta(days=rng.randint(0, span))
    return f"'{d.isoformat()}'"


def gen_date32_literal(rng: random.Random, pool: list[str] | None = None) -> str:
    r = rng.random()
    if pool and r < 0.50:
        return f"'{rng.choice(pool)}'"
    if r < 0.78:
        return f"'{rng.choice(DATE32_ANCHORS_STR)}'"
    if r < 0.92:
        y = rng.choice([0, 1, 4, 100, 400, 1899, 1900, 1969, 1970, 1999, 2000, 2023, 2024, 2025, 2100, 2400, 9998, 9999])
        m = rng.randint(1, 12)
        dim = days_in_month(y, m)
        day = rng.choice([1, 2, max(1, dim - 2), max(1, dim - 1), dim])
        return f"'{fmt_date32_ymd(y, m, day)}'"
    y = rng.randint(0, 9999)
    m = rng.randint(1, 12)
    day = rng.randint(1, days_in_month(y, m))
    return f"'{fmt_date32_ymd(y, m, day)}'"


def gen_dt_epoch(rng: random.Random, kind: str, base_epoch: int) -> int:
    if kind == "dt_dst_berlin":
        transition = rng.choice([BERLIN_SPRING_UTC, BERLIN_FALL_UTC])
        delta = rng.choice([
            -86400, -10800, -7200, -3601, -3600, -3599, -1800, -60, -1,
            0, 1, 60, 1800, 3599, 3600, 3601, 5400, 7200, 10800, 86400,
        ])
        if rng.random() < 0.35:
            delta += rng.randint(-120, 120)
        return max(0, min(DT_MAX_EPOCH, transition + delta))
    if kind == "dt_dst_ny":
        transition = rng.choice([NY_SPRING_UTC, NY_FALL_UTC])
        delta = rng.choice([
            -86400, -10800, -7200, -3601, -3600, -3599, -1800, -60, -1,
            0, 1, 60, 1800, 3599, 3600, 3601, 5400, 7200, 10800, 86400,
        ])
        if rng.random() < 0.35:
            delta += rng.randint(-120, 120)
        return max(0, min(DT_MAX_EPOCH, transition + delta))
    r = rng.random()
    if r < 0.18:
        return rng.choice([
            0, 1, 59, 60, 3599, 3600, 86399, 86400,
            1709164800,  # 2024-02-29 00:00:00Z
            1711846800,  # 2024-03-31 01:00:00Z
            1729990800,  # 2024-10-27 01:00:00Z
            DT_MAX_EPOCH - 86400,
            DT_MAX_EPOCH - 1,
            DT_MAX_EPOCH,
        ])
    if r < 0.72:
        delta = rng.choice([
            -604800, -86400, -7200, -3600, -1800, -60, -1, 0, 1, 60,
            1800, 3600, 7200, 86400, 604800,
        ])
        if rng.random() < 0.5:
            delta += rng.randint(-300, 300)
        return max(0, min(DT_MAX_EPOCH, base_epoch + delta))
    return rng.randint(0, DT_MAX_EPOCH)


def gen_dt_literal(rng: random.Random, kind: str, tz: str, base_epoch: int, pool: list[int] | None = None) -> str:
    if pool and rng.random() < 0.45:
        epoch = rng.choice(pool)
    else:
        epoch = gen_dt_epoch(rng, kind, base_epoch)
    return f"toDateTime({epoch}, '{tz}')"


def extract_tz(key_type: str) -> str:
    m = re.search(r"'([^']+)'", key_type)
    return m.group(1) if m else "UTC"


def gen_int_literal(rng: random.Random, base_type: str, pool: list[int] | None = None) -> str:
    lo, hi, _ = INT_BOUNDS[base_type]
    if pool and rng.random() < 0.50:
        return str(rng.choice(pool))
    r = rng.random()
    if r < 0.25:
        candidates = [lo, lo + 1, 0, 1, hi - 1, hi]
        if lo < 0:
            candidates.extend([-1, -10, -5])
        if hi >= 10:
            candidates.extend([5, 10])
        return str(rng.choice(candidates))
    if r < 0.80:
        s_lo = max(lo, -50)
        s_hi = min(hi, 50)
        return str(rng.randint(s_lo, s_hi))
    # Wide range value
    if base_type == "Int128":
        return str(rng.randint(-(1 << 90), 1 << 90))
    if base_type == "UInt64":
        return str(rng.randint(0, (1 << 64) - 1))
    if base_type == "Int64":
        return str(rng.randint(-(1 << 60), 1 << 60))
    return str(rng.randint(lo, hi))


def gen_float_literal(rng: random.Random, pool: list[str] | None = None) -> str:
    if pool and rng.random() < 0.45:
        return rng.choice(pool)
    r = rng.random()
    if r < 0.30:
        return rng.choice(["inf", "-inf", "nan", "-0.0", "0.0", "1.0", "-1.0"])
    if r < 0.78:
        return str(rng.choice([-10.5, -5.0, -2.5, -1.5, -0.5, 0.0, 0.5, 1.0, 1.5, 2.0, 2.5, 5.0, 10.5]))
    val = rng.uniform(-1000.0, 1000.0)
    return f"{val:.4f}"


def gen_pos_offset(rng: random.Random, key_type: str, key_kind: str) -> tuple[str, str, int]:
    """Returns (expr_sql, unit_tag, numeric_val). unit_tag is 'INT' or interval unit name."""
    if key_kind in ("int", "uint"):
        _, _, max_off = INT_BOUNDS[key_type]
        if key_type == "Int8":
            choices = [0, 1, 2, 3, 5, 10, 50, 126, 127]
        elif key_type == "UInt8":
            choices = [0, 1, 2, 3, 5, 10, 50, 128, 254, 255]
        elif key_type == "Int16":
            choices = [0, 1, 2, 5, 10, 100, 32766, 32767]
        elif key_type == "UInt16":
            choices = [0, 1, 2, 5, 10, 100, 32768, 65534, 65535]
        else:
            choices = [0, 1, 2, 3, 5, 10, 100, 1000, 65535, 1000000, min(max_off, 2147483646)]
        n = rng.choice(choices)
        return str(n), "INT", n
    if key_kind in ("float", "float_null"):
        # ClickHouse requires nonnegative 32-bit integer offsets even for Float32/Float64 keys.
        choices = [0, 1, 2, 3, 5, 10, 50, 100, 1000, 65535, 2147483646]
        n = rng.choice(choices)
        return str(n), "INT", n
    if key_kind in ("date", "date_null"):
        if rng.random() < 0.14:
            n = rng.choice([0, 1, 2, 3, 7, 12, 30, 100, 1000, 65535])
            return str(n), "INT", n
        unit = rng.choice(list(DATE_UNIT_OFFSETS.keys()))
        n = rng.choice(DATE_UNIT_OFFSETS[unit])
        return f"INTERVAL {n} {unit}", unit, n
    if key_kind in ("date32", "date32_null"):
        if rng.random() < 0.14:
            n = rng.choice([0, 1, 2, 3, 7, 12, 30, 100, 1000, 65535, 2932896])
            return str(n), "INT", n
        unit = rng.choice(list(DATE32_UNIT_OFFSETS.keys()))
        n = rng.choice(DATE32_UNIT_OFFSETS[unit])
        return f"INTERVAL {n} {unit}", unit, n
    if key_kind in ("dt_fixed", "dt_fixed_null"):
        if rng.random() < 0.14:
            n = rng.choice([0, 1, 2, 3, 60, 3600, 86400, 1000000, 2147483646])
            return str(n), "INT", n
        unit = rng.choice(list(DT_FIXED_UNIT_OFFSETS.keys()))
        n = rng.choice(DT_FIXED_UNIT_OFFSETS[unit])
        return f"INTERVAL {n} {unit}", unit, n
    # dt_dst_berlin / dt_dst_ny
    if rng.random() < 0.14:
        n = rng.choice([0, 1, 60, 1800, 3600, 7200, 86400])
        return str(n), "INT", n
    unit = rng.choice(list(DT_DST_UNIT_OFFSETS.keys()))
    n = rng.choice(DT_DST_UNIT_OFFSETS[unit])
    return f"INTERVAL {n} {unit}", unit, n


def gen_same_unit_pair(rng: random.Random, key_type: str, key_kind: str, order: str) -> tuple[str, str]:
    """Generate two offsets of the same unit where first <= second (order='le') or first >= second (order='ge')."""
    a_sql, unit, a_val = gen_pos_offset(rng, key_type, key_kind)
    if unit == "INT":
        if key_kind in ("int", "uint"):
            _, _, max_off = INT_BOUNDS[key_type]
            pool = [0, 1, 2, 3, 5, 10, 50, min(127, max_off), min(65535, max_off), min(2147483646, max_off)]
        elif key_kind in ("float", "float_null"):
            pool = [0, 1, 2, 3, 5, 10, 50, 100, 1000, 65535, 2147483646]
        elif key_kind in ("date", "date_null"):
            pool = [0, 1, 2, 3, 7, 12, 30, 100, 1000, 65535]
        elif key_kind in ("date32", "date32_null"):
            pool = [0, 1, 2, 3, 7, 12, 30, 100, 1000, 65535, 2932896]
        elif key_kind in ("dt_fixed", "dt_fixed_null"):
            pool = [0, 1, 2, 60, 3600, 86400, 1000000, 2147483646]
        else:
            pool = [0, 1, 60, 1800, 3600, 7200, 86400]
        b_val = rng.choice(pool)
        lo, hi = (a_val, b_val) if a_val <= b_val else (b_val, a_val)
        return (str(lo), str(hi)) if order == "le" else (str(hi), str(lo))
    if key_kind in ("date", "date_null"):
        table = DATE_UNIT_OFFSETS
    elif key_kind in ("date32", "date32_null"):
        table = DATE32_UNIT_OFFSETS
    elif key_kind in ("dt_fixed", "dt_fixed_null"):
        table = DT_FIXED_UNIT_OFFSETS
    else:
        table = DT_DST_UNIT_OFFSETS
    b_val = rng.choice(table[unit])
    lo, hi = (a_val, b_val) if a_val <= b_val else (b_val, a_val)
    if order == "le":
        return f"INTERVAL {lo} {unit}", f"INTERVAL {hi} {unit}"
    return f"INTERVAL {hi} {unit}", f"INTERVAL {lo} {unit}"


def gen_pos_frame(rng: random.Random, key_type: str, key_kind: str) -> str:
    # Favor mixed units periodically on temporal types.
    if key_kind in ("date", "date_null", "date32", "date32_null") and rng.random() < 0.22:
        return "RANGE " + rng.choice(DATE_MIXED_FRAMES)
    if key_kind in ("dt_fixed", "dt_fixed_null") and rng.random() < 0.18:
        return "RANGE " + rng.choice(DT_FIXED_MIXED_FRAMES)
    if key_kind in ("dt_dst_berlin", "dt_dst_ny") and rng.random() < 0.14:
        return "RANGE " + rng.choice(DT_DST_MIXED_FRAMES)

    # Frame combo selection
    combo = rng.choice([
        "unb_p_to_unb_f",
        "unb_p_to_curr",
        "unb_p_to_x_p",
        "unb_p_to_x_f",
        "x_p_to_curr",
        "x_p_to_y_f",
        "x_p_to_y_p",
        "x_p_to_unb_f",
        "curr_to_curr",
        "curr_to_x_f",
        "curr_to_unb_f",
        "x_f_to_y_f",
        "x_f_to_unb_f",
        "short_x_p",
        "short_curr",
        "short_unb_p",
    ])
    x_sql, _, _ = gen_pos_offset(rng, key_type, key_kind)
    if combo == "unb_p_to_unb_f":
        return "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
    if combo == "unb_p_to_curr":
        return "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
    if combo == "unb_p_to_x_p":
        return f"RANGE BETWEEN UNBOUNDED PRECEDING AND {x_sql} PRECEDING"
    if combo == "unb_p_to_x_f":
        return f"RANGE BETWEEN UNBOUNDED PRECEDING AND {x_sql} FOLLOWING"
    if combo == "x_p_to_curr":
        return f"RANGE BETWEEN {x_sql} PRECEDING AND CURRENT ROW"
    if combo == "x_p_to_y_f":
        y_sql, _, _ = gen_pos_offset(rng, key_type, key_kind)
        return f"RANGE BETWEEN {x_sql} PRECEDING AND {y_sql} FOLLOWING"
    if combo == "x_p_to_y_p":
        a_sql, b_sql = gen_same_unit_pair(rng, key_type, key_kind, "ge")
        return f"RANGE BETWEEN {a_sql} PRECEDING AND {b_sql} PRECEDING"
    if combo == "x_p_to_unb_f":
        return f"RANGE BETWEEN {x_sql} PRECEDING AND UNBOUNDED FOLLOWING"
    if combo == "curr_to_curr":
        return "RANGE BETWEEN CURRENT ROW AND CURRENT ROW"
    if combo == "curr_to_x_f":
        return f"RANGE BETWEEN CURRENT ROW AND {x_sql} FOLLOWING"
    if combo == "curr_to_unb_f":
        return "RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"
    if combo == "x_f_to_y_f":
        a_sql, b_sql = gen_same_unit_pair(rng, key_type, key_kind, "le")
        return f"RANGE BETWEEN {a_sql} FOLLOWING AND {b_sql} FOLLOWING"
    if combo == "x_f_to_unb_f":
        return f"RANGE BETWEEN {x_sql} FOLLOWING AND UNBOUNDED FOLLOWING"
    if combo == "short_x_p":
        return f"RANGE {x_sql} PRECEDING"
    if combo == "short_curr":
        return "RANGE CURRENT ROW"
    return "RANGE UNBOUNDED PRECEDING"


def gen_rows(
    rng: random.Random,
    key_type: str,
    key_kind: str,
    shape: str,
    nullable_v: bool,
) -> list[tuple[int, int, str, str]]:
    is_nullable_key = key_kind.endswith("_null")
    if shape == "empty":
        return []
    if shape == "single_part":
        n_rows = rng.randint(5, 32)
        parts = [1] * n_rows
    elif shape == "two_parts":
        n_rows = rng.randint(8, 36)
        parts = [rng.choice([1, 2]) for _ in range(n_rows)]
    elif shape == "many_parts":
        n_rows = rng.randint(50, 95)
        parts = list(range(1, 51)) + [rng.randint(1, 50) for _ in range(n_rows - 50)]
        rng.shuffle(parts)
    elif shape == "one_row_parts":
        n_parts = rng.randint(1, 10)
        parts = list(range(1, n_parts + 1))
    elif shape == "all_null_parts":
        n_rows = rng.randint(6, 20)
        parts = [rng.choice([1, 2]) for _ in range(n_rows)]
    else:  # heavy_ties
        n_rows = rng.randint(10, 30)
        parts = [rng.choice([1, 2]) for _ in range(n_rows)]

    # Prepare tie pools / clustered base values
    tz = extract_tz(key_type)
    base_epoch = rng.choice([
        0,
        86400,
        1709164800,
        1711846800,
        1729990800,
        DT_MAX_EPOCH - 100000,
    ])
    date_pool: list[dt.date] | None = None
    date32_pool: list[str] | None = None
    dt_pool: list[int] | None = None
    int_pool: list[int] | None = None
    float_pool: list[str] | None = None

    if shape == "heavy_ties":
        k = rng.randint(1, 3)
        if key_kind in ("date", "date_null"):
            date_pool = [rng.choice(DATE_ANCHORS) for _ in range(k)]
        elif key_kind in ("date32", "date32_null"):
            date32_pool = [rng.choice(DATE32_ANCHORS_STR) for _ in range(k)]
        elif key_kind.startswith("dt_"):
            dt_pool = [gen_dt_epoch(rng, key_kind, base_epoch) for _ in range(k)]
        elif key_kind in ("int", "uint"):
            base = key_type
            lo, hi, _ = INT_BOUNDS[base]
            int_pool = [rng.randint(max(lo, -5), min(hi, 5)) for _ in range(k)]
        else:
            float_pool = [rng.choice(["0.0", "1.5", "inf", "-inf", "nan"]) for _ in range(k)]
    elif key_kind in ("date", "date_null") and rng.random() < 0.65:
        anchor = rng.choice(DATE_ANCHORS)
        date_pool = []
        for delta in [-366, -365, -32, -31, -30, -29, -28, -7, -1, 0, 0, 1, 7, 28, 29, 30, 31, 32, 365, 366]:
            try:
                cand = anchor + dt.timedelta(days=delta)
                if DATE_MIN <= cand <= DATE_MAX:
                    date_pool.append(cand)
            except OverflowError:
                pass
    elif key_kind in ("date32", "date32_null") and rng.random() < 0.55:
        date32_pool = list(DATE32_ANCHORS_STR)

    rows: list[tuple[int, int, str, str]] = []
    null_prob = 0.35 if is_nullable_key else 0.0
    for i, p in enumerate(parts, start=1):
        if shape == "all_null_parts" and is_nullable_key and (p == 1 or rng.random() < 0.5):
            k_sql = "NULL"
        elif is_nullable_key and rng.random() < null_prob:
            k_sql = "NULL"
        elif key_kind in ("date", "date_null"):
            k_sql = gen_date_literal(rng, date_pool)
        elif key_kind in ("date32", "date32_null"):
            k_sql = gen_date32_literal(rng, date32_pool)
        elif key_kind.startswith("dt_"):
            k_sql = gen_dt_literal(rng, key_kind, tz, base_epoch, dt_pool)
        elif key_kind in ("int", "uint"):
            k_sql = gen_int_literal(rng, key_type, int_pool)
        else:
            k_sql = gen_float_literal(rng, float_pool)

        if nullable_v and rng.random() < 0.25:
            v_sql = "NULL"
        else:
            v_sql = str(rng.randint(-100, 100))
        rows.append((i, p, k_sql, v_sql))
    return rows


def gen_order_clause(rng: random.Random, use_partition: bool) -> str:
    direction = rng.choice(["", " ASC", " DESC"])
    nulls = rng.choice(["", " NULLS FIRST", " NULLS LAST"])
    part = "PARTITION BY p " if use_partition else ""
    return f"{part}ORDER BY k{direction}{nulls}"


def gen_pos_case(idx: int, rng: random.Random) -> QueryCase:
    key_type, key_kind = rng.choices(POS_KEY_TYPES, weights=POS_KEY_WEIGHTS, k=1)[0]
    shape = rng.choices(TABLE_SHAPES, weights=TABLE_SHAPE_WEIGHTS, k=1)[0]
    nullable_v = rng.random() < 0.30
    v_type = "Nullable(Int64)" if nullable_v else "Int64"
    rows = gen_rows(rng, key_type, key_kind, shape, nullable_v)
    use_partition = shape != "single_part"

    ddl = f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v {v_type}) ENGINE = Memory;"
    if rows:
        vals = ", ".join(f"({i}, {p}, {k}, {v})" for (i, p, k, v) in rows)
        ins = f"INSERT INTO t VALUES {vals};"
    else:
        ins = ""

    # Decide query structure: single, multi (dedup stress), named WINDOW, QUALIFY
    mode = rng.choices(
        ["multi", "named_window", "qualify", "single"],
        weights=[36, 20, 18, 26],
        k=1,
    )[0]

    # Pick deterministic ordering for primary window
    base_ord = gen_order_clause(rng, use_partition)
    select_exprs = ["id", "p", "k", "v"]
    win_funcs: list[str] = []
    window_clause = ""
    qualify_clause = ""
    category = f"pos_{mode}"

    if mode == "multi":
        n_wins = rng.randint(2, 5)
        for j in range(1, n_wins + 1):
            func = rng.choice(WIN_FUNCS)
            # Mix same ORDER BY (tests frame dedup!) and varied ORDER BY
            if j == 1 or rng.random() < 0.72:
                ord_sql = base_ord
            else:
                ord_sql = gen_order_clause(rng, use_partition)
            frame_sql = gen_pos_frame(rng, key_type, key_kind)
            # Force classic dedup-bug pattern occasionally on temporal keys
            if j == 2 and key_kind in ("date", "date_null", "date32", "date32_null") and rng.random() < 0.45:
                frame_sql = rng.choice([
                    "RANGE BETWEEN INTERVAL 1 WEEK PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN INTERVAL 7 DAY PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN INTERVAL 1 MONTH PRECEDING AND CURRENT ROW",
                    "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
                ])
            select_exprs.append(f"{format_win_call(func, f'({ord_sql} {frame_sql})')} AS w{j}")
            win_funcs.append(func)
    elif mode == "named_window":
        f1 = gen_pos_frame(rng, key_type, key_kind)
        f2 = gen_pos_frame(rng, key_type, key_kind)
        ord2 = base_ord if rng.random() < 0.6 else gen_order_clause(rng, use_partition)
        fn1 = rng.choice(WIN_FUNCS)
        fn2 = rng.choice(WIN_FUNCS)
        fn3 = rng.choice(WIN_FUNCS)
        select_exprs.append(f"{format_win_call(fn1, 'w1')} AS w1a")
        select_exprs.append(f"{format_win_call(fn2, 'w1')} AS w1b")
        select_exprs.append(f"{format_win_call(fn3, 'w2')} AS w2a")
        win_funcs.extend([fn1, fn2, fn3])
        window_clause = f" WINDOW w1 AS ({base_ord} {f1}), w2 AS ({ord2} {f2})"
    elif mode == "qualify":
        f1 = gen_pos_frame(rng, key_type, key_kind)
        fn1 = rng.choice(WIN_FUNCS)
        q_fn = rng.choice(["count()", "sum(v)", "min(v)", "max(v)"])
        q_op = rng.choice([">=", ">", "<=", "=", "!="])
        q_val = rng.choice([0, 1, 2, 10, -10])
        if rng.random() < 0.5:
            select_exprs.append(f"{format_win_call(fn1, 'w')} AS w1")
            window_clause = f" WINDOW w AS ({base_ord} {f1})"
            qualify_clause = f" QUALIFY {q_fn} OVER w {q_op} {q_val}"
        else:
            f2 = gen_pos_frame(rng, key_type, key_kind)
            select_exprs.append(f"{format_win_call(fn1, f'({base_ord} {f1})')} AS w1")
            qualify_clause = f" QUALIFY {q_fn} OVER ({base_ord} {f2}) {q_op} {q_val}"
        win_funcs.append(fn1)
    else:
        f1 = gen_pos_frame(rng, key_type, key_kind)
        fn1 = rng.choice(WIN_FUNCS)
        select_exprs.append(f"{format_win_call(fn1, f'({base_ord} {f1})')} AS w1")
        win_funcs.append(fn1)

    sel = f"SELECT {', '.join(select_exprs)} FROM t{window_clause}{qualify_clause} ORDER BY id;"
    sql = "\n".join(part for part in (ddl, ins, sel) if part)
    return QueryCase(
        idx=idx,
        kind="pos",
        category=category,
        key_type=key_type,
        sql=sql,
        shape=shape,
        win_funcs=tuple(win_funcs),
    )


@dataclass
class CaseOutcome:
    mismatch: Mismatch | None
    tie_verified: bool = False


STRING_INTERVAL_NEG_CASES = [
    ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "INTERVAL '1.5' HOUR PRECEDING", "str_interval_float_hour"),
    ("Date", "'2024-01-01'", "INTERVAL 'abc' DAY PRECEDING", "str_interval_alpha_day"),
    ("Date", "'2024-01-01'", "INTERVAL '' MONTH PRECEDING", "str_interval_empty_month"),
]


def gen_neg_case(idx: int, rng: random.Random) -> QueryCase:
    categories = [
        "rejected_types",
        "subday_on_date",
        "subsec_on_datetime",
        "calendar_on_datetime",
        "day_week_on_dst_tz",
        "interval_on_rows",
        "interval_on_numeric",
        "negative_offset",
        "bad_offset_type",
        "string_interval_literal",
        "offset_too_large_i32",
        "storage_oob",
        "reversed_same_unit",
        "bad_order_by_arity",
    ]
    # Deterministically emit all explicit string-literal interval cases first so
    # even small --neg-count runs always exercise them.
    if idx < len(STRING_INTERVAL_NEG_CASES):
        cat = "string_interval_literal"
        explicit_str_idx: int | None = idx
    else:
        j = idx - len(STRING_INTERVAL_NEG_CASES)
        cat = categories[j % len(categories)] if j < len(categories) * 2 else rng.choice(categories)
        explicit_str_idx = None
    notes = ""

    if cat == "rejected_types":
        spec = rng.choice([
            ("DateTime64(3)", "toDateTime64('2024-01-01 00:00:00.123', 3)", "INTERVAL 1 SECOND"),
            ("DateTime64(6, 'UTC')", "toDateTime64('2024-01-01 00:00:00.123456', 6, 'UTC')", "INTERVAL 1 MINUTE"),
            ("Decimal32(2)", "toDecimal32('12.34', 2)", "INTERVAL 1 DAY"),
            ("Decimal64(4)", "toDecimal64('123.4567', 4)", "INTERVAL 1 DAY"),
            ("Decimal128(6)", "toDecimal128('12345.678901', 6)", "INTERVAL 1 MONTH"),
            ("UInt128", "toUInt128(42)", "INTERVAL 1 DAY"),
            ("UInt128", "toUInt128(42)", "1"),
            ("LowCardinality(String)", "'abc'", "INTERVAL 1 DAY"),
            ("LowCardinality(String)", "'abc'", "1"),
            ("String", "'abc'", "INTERVAL 1 DAY"),
            ("String", "'abc'", "1"),
            ("UUID", "'550e8400-e29b-41d4-a716-446655440000'", "INTERVAL 1 DAY"),
            ("UUID", "'550e8400-e29b-41d4-a716-446655440000'", "1"),
        ])
        key_type, val_sql, off_sql = spec
        frame = f"RANGE BETWEEN {off_sql} PRECEDING AND CURRENT ROW"
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, {val_sql}, 10);\n"
            f"SELECT id, count() OVER (ORDER BY k {frame}) FROM t ORDER BY id;"
        )
    elif cat == "subday_on_date":
        key_type = rng.choice(["Date", "Date32", "Nullable(Date)", "Nullable(Date32)"])
        unit = rng.choice(["SECOND", "MINUTE", "HOUR"])
        n = rng.choice([0, 1, 5, 60])
        bound = rng.choice([
            f"RANGE BETWEEN INTERVAL {n} {unit} PRECEDING AND CURRENT ROW",
            f"RANGE BETWEEN CURRENT ROW AND INTERVAL {n} {unit} FOLLOWING",
            f"RANGE INTERVAL {n} {unit} PRECEDING",
        ])
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, '2024-01-01', 10);\n"
            f"SELECT id, sum(v) OVER (ORDER BY k {bound}) FROM t ORDER BY id;"
        )
    elif cat == "subsec_on_datetime":
        tz = rng.choice(["UTC", "Etc/GMT-3", "Europe/Berlin", "America/New_York"])
        key_type = f"DateTime('{tz}')"
        unit = rng.choice(["MILLISECOND", "MICROSECOND", "NANOSECOND"])
        n = rng.choice([1, 10, 1000])
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, toDateTime(1704067200, '{tz}'), 10);\n"
            f"SELECT id, count() OVER (ORDER BY k RANGE BETWEEN INTERVAL {n} {unit} PRECEDING AND CURRENT ROW) FROM t ORDER BY id;"
        )
    elif cat == "calendar_on_datetime":
        tz = rng.choice(["UTC", "Etc/GMT-3", "Europe/Berlin", "America/New_York"])
        key_type = f"DateTime('{tz}')"
        unit = rng.choice(["MONTH", "QUARTER", "YEAR"])
        n = rng.choice([0, 1, 2, 12])
        bound = rng.choice([
            f"RANGE BETWEEN INTERVAL {n} {unit} PRECEDING AND CURRENT ROW",
            f"RANGE BETWEEN CURRENT ROW AND INTERVAL {n} {unit} FOLLOWING",
            f"RANGE INTERVAL {n} {unit} PRECEDING",
        ])
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, toDateTime(1704067200, '{tz}'), 10);\n"
            f"SELECT id, count() OVER (ORDER BY k {bound}) FROM t ORDER BY id;"
        )
    elif cat == "day_week_on_dst_tz":
        tz = rng.choice(["Europe/Berlin", "America/New_York", "Asia/Tokyo", "Asia/Kolkata"])
        key_type = f"DateTime('{tz}')"
        unit = rng.choice(["DAY", "WEEK"])
        n = rng.choice([0, 1, 2, 7])
        bound = rng.choice([
            f"RANGE BETWEEN INTERVAL {n} {unit} PRECEDING AND CURRENT ROW",
            f"RANGE BETWEEN CURRENT ROW AND INTERVAL {n} {unit} FOLLOWING",
            f"RANGE INTERVAL {n} {unit} PRECEDING",
        ])
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, toDateTime(1704067200, '{tz}'), 10);\n"
            f"SELECT id, count() OVER (ORDER BY k {bound}) FROM t ORDER BY id;"
        )
    elif cat == "interval_on_rows":
        key_type = rng.choice(["Date", "Date32", "DateTime('UTC')", "Int64"])
        unit = rng.choice(["DAY", "MONTH", "SECOND", "HOUR"])
        n = rng.choice([1, 2, 7])
        val = "'2024-01-01'" if "Date" in key_type and "Time" not in key_type else (
            "toDateTime(1704067200, 'UTC')" if "DateTime" in key_type else "10"
        )
        bound = rng.choice([
            f"ROWS BETWEEN INTERVAL {n} {unit} PRECEDING AND CURRENT ROW",
            f"ROWS BETWEEN CURRENT ROW AND INTERVAL {n} {unit} FOLLOWING",
            f"ROWS INTERVAL {n} {unit} PRECEDING",
        ])
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, {val}, 10);\n"
            f"SELECT id, count() OVER (ORDER BY k {bound}) FROM t ORDER BY id;"
        )
    elif cat == "interval_on_numeric":
        key_type = rng.choice([
            "Int8", "Int16", "Int32", "Int64", "Int128",
            "UInt8", "UInt16", "UInt32", "UInt64",
            "Float32", "Float64",
        ])
        unit = rng.choice(["DAY", "WEEK", "MONTH", "SECOND", "HOUR"])
        n = rng.choice([0, 1, 5])
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, 10, 10);\n"
            f"SELECT id, sum(v) OVER (ORDER BY k RANGE BETWEEN INTERVAL {n} {unit} PRECEDING AND CURRENT ROW) FROM t ORDER BY id;"
        )
    elif cat == "negative_offset":
        spec = rng.choice([
            ("Date", "'2024-01-01'", "INTERVAL -1 DAY PRECEDING"),
            ("Date32", "'2024-01-01'", "INTERVAL -2 MONTH FOLLOWING"),
            ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "INTERVAL -60 SECOND PRECEDING"),
            ("Int64", "10", "-5 PRECEDING"),
            ("Int32", "10", "-1 FOLLOWING"),
            ("Float64", "10.0", "-1.5 PRECEDING"),
        ])
        key_type, val_sql, start_b = spec
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, {val_sql}, 10);\n"
            f"SELECT id, count() OVER (ORDER BY k RANGE BETWEEN {start_b} AND UNBOUNDED FOLLOWING) FROM t ORDER BY id;"
        )
    elif cat == "string_interval_literal":
        if explicit_str_idx is not None:
            key_type, val_sql, start_b, notes = STRING_INTERVAL_NEG_CASES[explicit_str_idx]
        else:
            key_type, val_sql, start_b, notes = rng.choice(STRING_INTERVAL_NEG_CASES)
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, {val_sql}, 10);\n"
            f"SELECT id, count() OVER (ORDER BY k RANGE BETWEEN {start_b} AND CURRENT ROW) FROM t ORDER BY id;"
        )
    elif cat == "bad_offset_type":
        spec = rng.choice([
            ("Date", "'2024-01-01'", "1.5 PRECEDING"),
            ("Date", "'2024-01-01'", "'1 day' PRECEDING"),
            ("Date", "'2024-01-01'", "NULL PRECEDING"),
            ("Date", "'2024-01-01'", "v PRECEDING"),
            ("Date", "'2024-01-01'", "INTERVAL 'abc' DAY PRECEDING"),
            ("Date", "'2024-01-01'", "INTERVAL '' MONTH PRECEDING"),
            ("Date", "'2024-01-01'", "INTERVAL v DAY PRECEDING"),
            ("Date", "'2024-01-01'", "INTERVAL NULL DAY PRECEDING"),
            ("Int64", "10", "1.5 PRECEDING"),
            ("Float64", "10.0", "1.5 PRECEDING"),
            ("Int64", "10", "'5' PRECEDING"),
            ("Int64", "10", "NULL PRECEDING"),
            ("Int64", "10", "v PRECEDING"),
            ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "INTERVAL '1.5' HOUR PRECEDING"),
            ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "NULL PRECEDING"),
        ])
        key_type, val_sql, start_b = spec
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, {val_sql}, 10);\n"
            f"SELECT id, count() OVER (ORDER BY k RANGE BETWEEN {start_b} AND CURRENT ROW) FROM t ORDER BY id;"
        )
    elif cat == "offset_too_large_i32":
        key_type, val_sql, unit = rng.choice([
            ("Date", "'2024-01-01'", "DAY"),
            ("Date", "'2024-01-01'", "MONTH"),
            ("Date", "'2024-01-01'", "QUARTER"),
            ("Date", "'2024-01-01'", "YEAR"),
            ("Date32", "'2024-01-01'", "MONTH"),
            ("Date32", "'2024-01-01'", "YEAR"),
            ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "SECOND"),
            ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "DAY"),
        ])
        n = rng.choice([2147483647, 2147483648, 4294967295, 9999999999])
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, {val_sql}, 10);\n"
            f"SELECT id, count() OVER (ORDER BY k RANGE BETWEEN INTERVAL {n} {unit} PRECEDING AND CURRENT ROW) FROM t ORDER BY id;"
        )
    elif cat == "storage_oob":
        spec = rng.choice([
            ("Date", "'2024-01-01'", "INTERVAL 65536 DAY"),
            ("Date", "'2024-01-01'", "INTERVAL 9363 WEEK"),
            ("Date", "'2024-01-01'", "65536"),
            ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "INTERVAL 49711 DAY"),
            ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "INTERVAL 7102 WEEK"),
            ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "INTERVAL 1193047 HOUR"),
            ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "INTERVAL 71582789 MINUTE"),
            ("Date32", "'2024-01-01'", "INTERVAL 2932897 DAY"),
            ("Date32", "'2024-01-01'", "INTERVAL 418986 WEEK"),
            ("Date32", "'2024-01-01'", "2932897"),
            ("Int8", "10", "128"),
            ("UInt8", "10", "256"),
            ("Int16", "10", "32768"),
            ("UInt16", "10", "65536"),
        ])
        key_type, val_sql, off_sql = spec
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, {val_sql}, 10);\n"
            f"SELECT id, count() OVER (ORDER BY k RANGE BETWEEN {off_sql} PRECEDING AND CURRENT ROW) FROM t ORDER BY id;"
        )
    elif cat == "reversed_same_unit":
        spec = rng.choice([
            ("Date", "'2024-01-01'", "INTERVAL 1 DAY PRECEDING AND INTERVAL 2 DAY PRECEDING"),
            ("Date", "'2024-01-01'", "INTERVAL 2 MONTH FOLLOWING AND INTERVAL 1 MONTH FOLLOWING"),
            ("Date", "'2024-01-01'", "INTERVAL 1 DAY FOLLOWING AND CURRENT ROW"),
            ("Date", "'2024-01-01'", "CURRENT ROW AND INTERVAL 1 DAY PRECEDING"),
            ("Date32", "'2024-01-01'", "INTERVAL 2 YEAR FOLLOWING AND INTERVAL 1 YEAR FOLLOWING"),
            ("Date32", "'2024-01-01'", "INTERVAL 1 WEEK PRECEDING AND INTERVAL 3 WEEK PRECEDING"),
            ("DateTime('UTC')", "toDateTime(1704067200, 'UTC')", "INTERVAL 2 HOUR PRECEDING AND INTERVAL 3 HOUR PRECEDING"),
            ("DateTime('Europe/Berlin')", "toDateTime(1711846800, 'Europe/Berlin')", "INTERVAL 10 MINUTE FOLLOWING AND INTERVAL 5 MINUTE FOLLOWING"),
            ("Int64", "10", "1 PRECEDING AND 2 PRECEDING"),
            ("Int64", "10", "2 FOLLOWING AND 1 FOLLOWING"),
            ("Int64", "10", "1 FOLLOWING AND CURRENT ROW"),
            ("Int64", "10", "CURRENT ROW AND 1 PRECEDING"),
        ])
        key_type, val_sql, frame_body = spec
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, {val_sql}, 10);\n"
            f"SELECT id, count() OVER (ORDER BY k RANGE BETWEEN {frame_body}) FROM t ORDER BY id;"
        )
    else:  # bad_order_by_arity
        key_type = rng.choice(["Date", "Date32", "DateTime('UTC')", "Int64"])
        val_sql = "'2024-01-01'" if key_type in ("Date", "Date32") else (
            "toDateTime(1704067200, 'UTC')" if "DateTime" in key_type else "10"
        )
        off_sql = "1" if key_type == "Int64" else ("INTERVAL 1 HOUR" if "DateTime" in key_type else "INTERVAL 1 DAY")
        ob = rng.choice(["", "ORDER BY p, k "])
        sql = (
            f"CREATE TABLE t (id Int32, p Int32, k {key_type}, v Int64) ENGINE = Memory;\n"
            f"INSERT INTO t VALUES (1, 1, {val_sql}, 10);\n"
            f"SELECT id, count() OVER ({ob}RANGE BETWEEN {off_sql} PRECEDING AND CURRENT ROW) FROM t ORDER BY id;"
        )

    return QueryCase(idx=idx, kind="neg", category=cat, key_type=key_type, sql=sql, notes=notes)


def _norm_peer_key(k: str) -> str:
    if k in ("-0", "-0.0", "0.0"):
        return "0"
    return k


def is_first_last_tie_only(ch_out: str, bh_out: str, win_funcs: tuple[str, ...]) -> bool:
    """Return True iff every differing cell is first_value/last_value picking two different
    values that both occur inside the same tied (p, k) peer group in that partition."""
    expected_cols = 4 + len(win_funcs)
    ch_lines = ch_out.splitlines()
    bh_lines = bh_out.splitlines()
    if len(ch_lines) != len(bh_lines):
        return False
    # Build peer groups from (p, normalized_k) -> list of v values.
    peer_groups: dict[tuple[str, str], list[str]] = {}
    for line in ch_lines:
        cols = line.split("\t")
        if len(cols) != expected_cols:
            return False
        peer_groups.setdefault((cols[1], _norm_peer_key(cols[2])), []).append(cols[3])
    by_part: dict[str, list[set[str]]] = {}
    for (p, _k), vals in peer_groups.items():
        if len(vals) >= 2:
            by_part.setdefault(p, []).append(set(vals))

    saw_diff = False
    for cl, bl in zip(ch_lines, bh_lines):
        if cl == bl:
            continue
        cs = cl.split("\t")
        bs = bl.split("\t")
        if len(cs) != expected_cols or len(bs) != expected_cols:
            return False
        p = cs[1]
        for ci, (a, b) in enumerate(zip(cs, bs)):
            if a == b:
                continue
            saw_diff = True
            w_idx = ci - 4
            if w_idx < 0 or w_idx >= len(win_funcs):
                return False
            if win_funcs[w_idx] not in ("first_value(v)", "last_value(v)"):
                return False
            # Both CH and BH outputs must coexist in a single tied (p, k) peer group of partition p.
            if not any(a in grp and b in grp for grp in by_part.get(p, [])):
                return False
    return saw_diff


def parse_error_code(stderr: str, returncode: int) -> int | None:
    if returncode == 0:
        return None
    m = CODE_RE.search(stderr)
    if m:
        return int(m.group(1))
    return returncode


def run_engine(binary: list[str], sql: str, timeout: float, env: dict[str, str]) -> ExecResult:
    with tempfile.TemporaryDirectory(prefix="fuzz_ri_") as tmpdir:
        cmd = [*binary, "--path", tmpdir, "-n"]
        try:
            proc = subprocess.run(
                cmd,
                input=sql,
                capture_output=True,
                text=True,
                timeout=timeout,
                env=env,
            )
            return ExecResult(
                returncode=proc.returncode,
                stdout=proc.stdout,
                stderr=proc.stderr,
                error_code=parse_error_code(proc.stderr, proc.returncode),
                timed_out=False,
            )
        except subprocess.TimeoutExpired as exc:
            out = exc.stdout.decode(errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
            err = exc.stderr.decode(errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
            return ExecResult(
                returncode=-1,
                stdout=out,
                stderr=err,
                error_code=-1,
                timed_out=True,
            )


def evaluate_case(
    case: QueryCase,
    sut_bin: str,
    oracle_bin: str,
    timeout: float,
    env: dict[str, str],
) -> CaseOutcome:
    ch = run_engine([oracle_bin, "local"], case.sql, timeout, env)
    bh = run_engine([sut_bin], case.sql, timeout, env)

    if ch.timed_out or bh.timed_out:
        return CaseOutcome(
            Mismatch(
                idx=case.idx,
                kind=case.kind,
                category=case.category,
                key_type=case.key_type,
                shape=case.shape,
                reason="TIMEOUT",
                ch_rc=ch.returncode,
                bh_rc=bh.returncode,
                ch_code=ch.error_code,
                bh_code=bh.error_code,
                ch_out=ch.stdout,
                bh_out=bh.stdout,
                ch_err=ch.stderr.strip(),
                bh_err=bh.stderr.strip(),
                sql=case.sql,
                notes=case.notes,
            )
        )

    if case.kind == "pos":
        if ch.returncode != 0 and bh.returncode != 0:
            reason = (
                "BOTH_FAILED_POS_SAME_CODE"
                if ch.error_code == bh.error_code
                else "BOTH_FAILED_POS_DIFF_CODE"
            )
            return CaseOutcome(
                Mismatch(
                    idx=case.idx,
                    kind=case.kind,
                    category=case.category,
                    key_type=case.key_type,
                    shape=case.shape,
                    reason=reason,
                    ch_rc=ch.returncode,
                    bh_rc=bh.returncode,
                    ch_code=ch.error_code,
                    bh_code=bh.error_code,
                    ch_out=ch.stdout,
                    bh_out=bh.stdout,
                    ch_err=ch.stderr.strip(),
                    bh_err=bh.stderr.strip(),
                    sql=case.sql,
                    notes=case.notes,
                )
            )
        if ch.returncode != 0:
            return CaseOutcome(
                Mismatch(
                    idx=case.idx,
                    kind=case.kind,
                    category=case.category,
                    key_type=case.key_type,
                    shape=case.shape,
                    reason="ORACLE_FAILED_POS",
                    ch_rc=ch.returncode,
                    bh_rc=bh.returncode,
                    ch_code=ch.error_code,
                    bh_code=bh.error_code,
                    ch_out=ch.stdout,
                    bh_out=bh.stdout,
                    ch_err=ch.stderr.strip(),
                    bh_err=bh.stderr.strip(),
                    sql=case.sql,
                    notes=case.notes,
                )
            )
        if bh.returncode != 0:
            return CaseOutcome(
                Mismatch(
                    idx=case.idx,
                    kind=case.kind,
                    category=case.category,
                    key_type=case.key_type,
                    shape=case.shape,
                    reason="SUT_FAILED_POS",
                    ch_rc=ch.returncode,
                    bh_rc=bh.returncode,
                    ch_code=ch.error_code,
                    bh_code=bh.error_code,
                    ch_out=ch.stdout,
                    bh_out=bh.stdout,
                    ch_err=ch.stderr.strip(),
                    bh_err=bh.stderr.strip(),
                    sql=case.sql,
                    notes=case.notes,
                )
            )
        if ch.stdout != bh.stdout:
            if is_first_last_tie_only(ch.stdout, bh.stdout, case.win_funcs):
                return CaseOutcome(mismatch=None, tie_verified=True)
            return CaseOutcome(
                Mismatch(
                    idx=case.idx,
                    kind=case.kind,
                    category=case.category,
                    key_type=case.key_type,
                    shape=case.shape,
                    reason="VALUE_MISMATCH",
                    ch_rc=ch.returncode,
                    bh_rc=bh.returncode,
                    ch_code=ch.error_code,
                    bh_code=bh.error_code,
                    ch_out=ch.stdout,
                    bh_out=bh.stdout,
                    ch_err=ch.stderr.strip(),
                    bh_err=bh.stderr.strip(),
                    sql=case.sql,
                    notes=case.notes,
                )
            )
        return CaseOutcome(mismatch=None, tie_verified=False)

    # Negative case
    if ch.returncode == 0 and bh.returncode == 0:
        return CaseOutcome(
            Mismatch(
                idx=case.idx,
                kind=case.kind,
                category=case.category,
                key_type=case.key_type,
                shape=case.shape,
                reason="BOTH_SUCCEEDED_NEG",
                ch_rc=ch.returncode,
                bh_rc=bh.returncode,
                ch_code=ch.error_code,
                bh_code=bh.error_code,
                ch_out=ch.stdout,
                bh_out=bh.stdout,
                ch_err=ch.stderr.strip(),
                bh_err=bh.stderr.strip(),
                sql=case.sql,
                notes=case.notes,
            )
        )
    if ch.returncode == 0:
        return CaseOutcome(
            Mismatch(
                idx=case.idx,
                kind=case.kind,
                category=case.category,
                key_type=case.key_type,
                shape=case.shape,
                reason="ORACLE_SUCCEEDED_NEG",
                ch_rc=ch.returncode,
                bh_rc=bh.returncode,
                ch_code=ch.error_code,
                bh_code=bh.error_code,
                ch_out=ch.stdout,
                bh_out=bh.stdout,
                ch_err=ch.stderr.strip(),
                bh_err=bh.stderr.strip(),
                sql=case.sql,
                notes=case.notes,
            )
        )
    if bh.returncode == 0:
        return CaseOutcome(
            Mismatch(
                idx=case.idx,
                kind=case.kind,
                category=case.category,
                key_type=case.key_type,
                shape=case.shape,
                reason="SUT_SUCCEEDED_NEG",
                ch_rc=ch.returncode,
                bh_rc=bh.returncode,
                ch_code=ch.error_code,
                bh_code=bh.error_code,
                ch_out=ch.stdout,
                bh_out=bh.stdout,
                ch_err=ch.stderr.strip(),
                bh_err=bh.stderr.strip(),
                sql=case.sql,
                notes=case.notes,
            )
        )
    if ch.error_code != bh.error_code:
        return CaseOutcome(
            Mismatch(
                idx=case.idx,
                kind=case.kind,
                category=case.category,
                key_type=case.key_type,
                shape=case.shape,
                reason="ERROR_CODE_MISMATCH",
                ch_rc=ch.returncode,
                bh_rc=bh.returncode,
                ch_code=ch.error_code,
                bh_code=bh.error_code,
                ch_out=ch.stdout,
                bh_out=bh.stdout,
                ch_err=ch.stderr.strip(),
                bh_err=bh.stderr.strip(),
                sql=case.sql,
                notes=case.notes,
            )
        )
    return CaseOutcome(mismatch=None, tie_verified=False)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=500, help="Number of positive queries (default: 500)")
    parser.add_argument("--neg-count", type=int, default=120, help="Number of negative queries (default: 120)")
    parser.add_argument("--seed", type=int, default=42, help="RNG seed (default: 42)")
    parser.add_argument("--sut", default=DEFAULT_SUT, help=f"Path to bloodhouse-local (default: {DEFAULT_SUT})")
    parser.add_argument("--oracle", default=DEFAULT_ORACLE, help=f"Path to clickhouse binary (default: {DEFAULT_ORACLE})")
    parser.add_argument("--jobs", type=int, default=min(8, os.cpu_count() or 4), help="Parallel worker threads")
    parser.add_argument("--timeout", type=float, default=15.0, help="Per-query timeout in seconds")
    parser.add_argument("--only", choices=("all", "pos", "neg"), default="all", help="Run only pos, neg, or all")
    parser.add_argument("--json-out", default="", help="Optional path to write full JSON report")
    parser.add_argument("--max-show", type=int, default=0, help="Max mismatches to print (0 = print ALL)")
    args = parser.parse_args()

    rng = random.Random(args.seed)
    cases: list[QueryCase] = []
    if args.only in ("all", "pos"):
        for i in range(args.count):
            cases.append(gen_pos_case(i, rng))
    if args.only in ("all", "neg"):
        for i in range(args.neg_count):
            cases.append(gen_neg_case(i, rng))

    env = dict(os.environ)
    env["TZ"] = "UTC"

    t0 = time.monotonic()
    mismatches: list[Mismatch] = []
    tie_verified = 0
    key_counts = Counter(c.key_type for c in cases)
    cat_counts = Counter((c.kind, c.category) for c in cases)

    with ThreadPoolExecutor(max_workers=max(1, args.jobs)) as ex:
        futures = [
            ex.submit(evaluate_case, case, args.sut, args.oracle, args.timeout, env)
            for case in cases
        ]
        for fut in as_completed(futures):
            outcome = fut.result()
            if outcome.tie_verified:
                tie_verified += 1
            if outcome.mismatch is not None:
                mismatches.append(outcome.mismatch)

    elapsed = time.monotonic() - t0
    mismatches.sort(key=lambda m: (m.kind, m.idx))

    n_pos = sum(1 for c in cases if c.kind == "pos")
    n_neg = sum(1 for c in cases if c.kind == "neg")
    pos_mm = [m for m in mismatches if m.kind == "pos"]
    neg_mm = [m for m in mismatches if m.kind == "neg"]
    pos_passed = n_pos - len(pos_mm)
    pos_exact = pos_passed - tie_verified
    reason_counts = Counter((m.kind, m.reason) for m in mismatches)

    print(f"Fuzzer complete in {elapsed:.2f}s (seed={args.seed}, jobs={args.jobs})")
    print(
        f"  Positive: {pos_passed}/{n_pos} passed "
        f"({pos_exact} exact, {tie_verified} tie_verified), {len(pos_mm)} mismatched"
    )
    print(f"  Negative: {n_neg - len(neg_mm)}/{n_neg} passed, {len(neg_mm)} mismatched")
    if reason_counts:
        print("  Mismatch breakdown:")
        for (kind, reason), cnt in sorted(reason_counts.items()):
            print(f"    {kind}/{reason}: {cnt}")
    print("  Categories tested:")
    for (kind, cat), cnt in sorted(cat_counts.items()):
        print(f"    {kind}/{cat}: {cnt}")

    if args.json_out:
        payload: dict[str, Any] = {
            "seed": args.seed,
            "elapsed_s": round(elapsed, 3),
            "n_pos": n_pos,
            "n_neg": n_neg,
            "pos_exact_passed": pos_exact,
            "tie_verified": tie_verified,
            "pos_mismatches": len(pos_mm),
            "neg_mismatches": len(neg_mm),
            "reason_counts": {f"{k}/{r}": c for (k, r), c in sorted(reason_counts.items())},
            "key_counts": dict(sorted(key_counts.items())),
            "mismatches": [asdict(m) for m in mismatches],
        }
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
        print(f"  Wrote JSON report: {args.json_out}")

    show_list = mismatches if args.max_show <= 0 else mismatches[: args.max_show]
    for n, m in enumerate(show_list, start=1):
        print()
        print("=" * 80)
        print(
            f"MISMATCH #{n}: kind={m.kind} idx={m.idx} reason={m.reason} "
            f"category={m.category} key_type={m.key_type} shape={m.shape}"
        )
        print(f"CH rc={m.ch_rc} code={m.ch_code} | BH rc={m.bh_rc} code={m.bh_code}")
        print("--- SQL ---")
        print(m.sql)
        if m.ch_err or m.bh_err:
            print("--- CH STDERR ---")
            print(m.ch_err)
            print("--- BH STDERR ---")
            print(m.bh_err)
        if m.reason == "VALUE_MISMATCH":
            ch_lines = m.ch_out.splitlines()
            bh_lines = m.bh_out.splitlines()
            print(f"--- DIFF (CH lines={len(ch_lines)}, BH lines={len(bh_lines)}) ---")
            for li in range(max(len(ch_lines), len(bh_lines))):
                cl = ch_lines[li] if li < len(ch_lines) else "<EOF>"
                bl = bh_lines[li] if li < len(bh_lines) else "<EOF>"
                if cl != bl:
                    print(f"  line {li + 1}:")
                    print(f"    CH: {cl}")
                    print(f"    BH: {bl}")
        elif m.ch_out or m.bh_out:
            if m.ch_out:
                print("--- CH STDOUT ---")
                print(m.ch_out.rstrip())
            if m.bh_out:
                print("--- BH STDOUT ---")
                print(m.bh_out.rstrip())

    if args.max_show > 0 and len(mismatches) > args.max_show:
        print(f"\n... ({len(mismatches) - args.max_show} more mismatches omitted by --max-show)")

    return 1 if mismatches else 0


if __name__ == "__main__":
    sys.exit(main())
