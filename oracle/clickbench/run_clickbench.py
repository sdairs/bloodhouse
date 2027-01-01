#!/usr/bin/env python3
"""Run the official 43 ClickBench queries differentially against a SUT.

The harness loads ``create.sql`` plus a ClickBench dataset into a persistent
temporary ``--path`` directory once per binary (so queries execute against real
MergeTree storage), then runs Q0..Q42 sequentially against both binaries.

Comparison is tie-aware:

* exact line-by-line match (for ORDER BY) or exact multiset match (after
  sorting lines for unordered queries without ORDER BY),
* float-tolerant match (1e-6 relative tolerance for decimal/float output),
* for ``ORDER BY ... LIMIT N`` queries whose sort keys tie, reordering within
  equal sort-key groups is accepted as ``pass (tie-equivalent)``.

Written for the Wave 4A ClickBench verification harness; uses only the Python 3
standard library.
"""

from __future__ import annotations

import argparse
import difflib
import glob
import json
import math
import os
import re
import shlex
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter
from decimal import Decimal, InvalidOperation
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_SUT = os.path.abspath(os.path.join(SCRIPT_DIR, "..", "..", "dist", "bloodhouse-local"))
DEFAULT_ORACLE = os.path.abspath(os.path.join(SCRIPT_DIR, "..", "bin", "clickhouse"))
DEFAULT_DATA_DIR = os.path.join(SCRIPT_DIR, "data")
DEFAULT_CREATE_SQL = os.path.join(SCRIPT_DIR, "create.sql")
DEFAULT_QUERIES_SQL = os.path.join(SCRIPT_DIR, "queries.sql")

FLOAT_TOL = Decimal("1e-6")

SCALE_ROWS = {
    "10k": 10000,
    "100k": 100000,
    "1m": 1000000,
    "10m": 10000000,
    "100m": 99997497,
}

FLOAT_RE = re.compile(
    r"^[+-]?(?:(?:\d+\.\d*|\.\d+)(?:e[+-]?\d+)?|\d+e[+-]?\d+|nan|[+-]?inf(?:inity)?)$",
    re.I,
)
NUMERIC_RE = re.compile(
    r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$",
    re.I,
)


# ---------------------------------------------------------------------------
# Process / binary helpers
# ---------------------------------------------------------------------------

def is_clickhouse_binary(path: str) -> bool:
    return os.path.basename(path).lower() == "clickhouse"


def base_command(binary: str) -> list[str]:
    cmd = [binary]
    if is_clickhouse_binary(binary):
        cmd.append("local")
    return cmd


def utc_env() -> dict[str, str]:
    env = os.environ.copy()
    env["TZ"] = "UTC"
    return env


def run_process_measured(
    cmd: list[str],
    timeout: float,
    stdin_path: str | None = None,
) -> dict[str, Any]:
    """Run *cmd*, capturing stdout/stderr and the child's peak RSS (wait4 rusage)."""
    import tempfile

    t0 = time.perf_counter()
    stdin_fh = open(stdin_path, "rb") if stdin_path is not None else open(os.devnull, "rb")
    try:
        with tempfile.TemporaryFile() as out_f, tempfile.TemporaryFile() as err_f:
            try:
                proc = subprocess.Popen(
                    cmd,
                    stdin=stdin_fh,
                    stdout=out_f,
                    stderr=err_f,
                    env=utc_env(),
                )
            except OSError as exc:
                return {
                    "status": "error",
                    "ms": round((time.perf_counter() - t0) * 1000.0, 3),
                    "detail": str(exc),
                    "returncode": None,
                }
            deadline = time.monotonic() + timeout
            status = None
            rusage = None
            timed_out = False
            while True:
                try:
                    pid, st, ru = os.wait4(proc.pid, os.WNOHANG)
                except ChildProcessError:
                    pid, st, ru = proc.pid, 1, None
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
                        status = 1
                    break
                time.sleep(0.001)
            proc.returncode = os.waitstatus_to_exitcode(status) if status is not None else 1
            out_f.seek(0)
            err_f.seek(0)
            out_text = out_f.read().decode("utf-8", "replace")
            err_text = err_f.read().decode("utf-8", "replace")
            ms = round((time.perf_counter() - t0) * 1000.0, 3)
            if timed_out:
                return {
                    "status": "timeout",
                    "ms": ms,
                    "stdout": out_text,
                    "stderr": err_text,
                    "returncode": None,
                    "peak_rss_kb": rusage.ru_maxrss if rusage is not None else 0,
                }
            return {
                "status": "ok" if proc.returncode == 0 else "error",
                "ms": ms,
                "returncode": proc.returncode,
                "stdout": out_text,
                "stderr": err_text,
                "peak_rss_kb": rusage.ru_maxrss if rusage is not None else 0,
            }
    finally:
        try:
            stdin_fh.close()
        except OSError:
            pass


def execute_query_to_file(
    binary: str,
    state_dir: str,
    sql: str,
    timeout: float,
    out_path: str,
    extra_args: list[str] | None = None,
) -> dict[str, Any]:
    """Run a query with stdout redirected to *out_path* (no in-memory capture)."""
    cmd = base_command(binary) + ["--path", state_dir]
    if extra_args:
        cmd += list(extra_args)
    cmd += ["-q", sql]
    t0 = time.perf_counter()
    try:
        with open(out_path, "wb") as out_f:
            proc = subprocess.run(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=out_f,
                stderr=subprocess.PIPE,
                timeout=timeout,
                env=utc_env(),
            )
    except subprocess.TimeoutExpired as exc:
        return {
            "status": "timeout",
            "ms": round((time.perf_counter() - t0) * 1000.0, 3),
            "returncode": None,
            "stderr": (exc.stderr or b"").decode("utf-8", "replace")[:500]
            if isinstance(exc.stderr, (bytes, bytearray))
            else "",
        }
    except OSError as exc:
        return {
            "status": "error",
            "ms": round((time.perf_counter() - t0) * 1000.0, 3),
            "returncode": None,
            "stderr": str(exc)[:500],
        }
    return {
        "status": "ok" if proc.returncode == 0 else "error",
        "ms": round((time.perf_counter() - t0) * 1000.0, 3),
        "returncode": proc.returncode,
        "stderr": proc.stderr.decode("utf-8", "replace")[:500],
    }


def _sorted_files_equal(path_a: str, path_b: str, tmp_dir: str) -> bool:
    sorted_paths: list[str] = []
    env = utc_env()
    env["LC_ALL"] = "C"
    for idx, src in enumerate((path_a, path_b)):
        dst = os.path.join(tmp_dir, f"sorted_{idx}.tsv")
        with open(dst, "wb") as out_f:
            proc = subprocess.run(
                ["sort", src],
                stdin=subprocess.DEVNULL,
                stdout=out_f,
                stderr=subprocess.PIPE,
                env=env,
            )
        if proc.returncode != 0:
            return False
        sorted_paths.append(dst)
    with open(sorted_paths[0], "rb") as fa, open(sorted_paths[1], "rb") as fb:
        while True:
            ba = fa.read(1 << 20)
            bb = fb.read(1 << 20)
            if ba != bb:
                return False
            if not ba:
                return True


def _limited_subset_of_full_file(lim_rows: list[list[str]], full_path: str) -> bool:
    needed: Counter[tuple[str, ...]] = Counter(tuple(r) for r in lim_rows)
    remaining = sum(needed.values())
    if remaining == 0:
        return True
    exact_ok = True
    with open(full_path, "r", encoding="utf-8", errors="replace", newline="") as fh:
        for line in fh:
            if line.endswith("\n"):
                line = line[:-1]
            if line.endswith("\r"):
                line = line[:-1]
            row = tuple(line.split("\t"))
            if exact_ok and needed.get(row, 0) > 0:
                needed[row] -= 1
                remaining -= 1
                if remaining == 0:
                    return True
    return False


def verify_with_full_results_streamed(
    query: str,
    sut_limited_text: str,
    oracle_limited_text: str,
    sut_full_path: str,
    oracle_full_path: str,
    tmp_dir: str,
    schema_cols: list[str],
) -> str | None:
    """Memory-safe full-result verification using temp files and external sort."""
    sut_lim = parse_output(sut_limited_text)
    orc_lim = parse_output(oracle_limited_text)
    if len(sut_lim) != len(orc_lim):
        return None
    if not _sorted_files_equal(sut_full_path, oracle_full_path, tmp_dir):
        return None
    if not _limited_subset_of_full_file(sut_lim, sut_full_path):
        return None
    if not _limited_subset_of_full_file(orc_lim, oracle_full_path):
        return None
    order_items = parse_order_by(query)
    if order_items:
        key_positions = resolve_order_key_positions(query, schema_cols, order_items)
        if key_positions is None or len(key_positions) != len(order_items):
            return "full_result_verified"
        widths = {len(r) for r in sut_lim} | {len(r) for r in orc_lim}
        if len(widths) != 1:
            return None
        ncols = next(iter(widths))
        if any(p < 0 or p >= ncols for p in key_positions):
            return None
        dirs = [bool(o["desc"]) for o in order_items]

        def sorted_ok(rows: list[list[str]]) -> bool:
            for i in range(len(rows) - 1):
                for pos, desc in zip(key_positions, dirs):
                    cmp = compare_key_cell(rows[i][pos], rows[i + 1][pos])
                    if cmp == 0:
                        continue
                    if desc:
                        cmp = -cmp
                    if cmp > 0:
                        return False
                    break
            return True

        if not sorted_ok(sut_lim) or not sorted_ok(orc_lim):
            return None

        def key_tuple(row: list[str]) -> tuple[str, ...]:
            return tuple(row[p] for p in key_positions)

        if [key_tuple(r) for r in sut_lim] != [key_tuple(r) for r in orc_lim]:
            return None
    return "full_result_verified"


# ---------------------------------------------------------------------------
# SQL parsing helpers (enough for ClickBench + generated mutant queries)
# ---------------------------------------------------------------------------

def skip_quoted(sql: str, i: int) -> int:
    quote = sql[i]
    n = len(sql)
    i += 1
    while i < n:
        c = sql[i]
        if c == "\\" and quote in ("'", '"'):
            i += 2
            continue
        if c == quote:
            if i + 1 < n and sql[i + 1] == quote:
                i += 2
                continue
            return i + 1
        i += 1
    return n


def split_top_level(text: str, sep: str = ",") -> list[str]:
    parts: list[str] = []
    depth = 0
    start = 0
    i = 0
    n = len(text)
    while i < n:
        c = text[i]
        if c in "'\"`":
            i = skip_quoted(text, i)
            continue
        if c in "([":
            depth += 1
            i += 1
            continue
        if c in ")]":
            depth = max(0, depth - 1)
            i += 1
            continue
        if c == sep and depth == 0:
            parts.append(text[start:i])
            start = i + 1
        i += 1
    parts.append(text[start:])
    return parts


def find_matching_paren(text: str, open_idx: int) -> int:
    depth = 0
    i = open_idx
    n = len(text)
    while i < n:
        c = text[i]
        if c in "'\"`":
            i = skip_quoted(text, i)
            continue
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return n - 1


def top_level_words(sql: str) -> list[tuple[str, int, int]]:
    """Return (lower_word, start, end) for words outside quotes/parens/comments."""
    words: list[tuple[str, int, int]] = []
    i = 0
    n = len(sql)
    depth = 0
    while i < n:
        c = sql[i]
        if c in "'\"`":
            i = skip_quoted(sql, i)
            continue
        if c == "-" and i + 1 < n and sql[i + 1] == "-":
            j = sql.find("\n", i + 2)
            i = n if j == -1 else j + 1
            continue
        if c == "/" and i + 1 < n and sql[i + 1] == "*":
            j = sql.find("*/", i + 2)
            i = n if j == -1 else j + 2
            continue
        if c == "(":
            depth += 1
            i += 1
            continue
        if c == ")":
            depth = max(0, depth - 1)
            i += 1
            continue
        if depth == 0 and (c.isalpha() or c == "_"):
            j = i + 1
            while j < n and (sql[j].isalnum() or sql[j] == "_"):
                j += 1
            words.append((sql[i:j].lower(), i, j))
            i = j
            continue
        i += 1
    return words


def clause_positions(sql: str) -> dict[str, tuple[int, int]]:
    words = top_level_words(sql)
    positions: dict[str, tuple[int, int]] = {}
    i = 0
    while i < len(words):
        w, start, end = words[i]
        if w == "order" and i + 1 < len(words) and words[i + 1][0] == "by":
            positions.setdefault("order_by", (start, words[i + 1][2]))
            i += 2
            continue
        if w in (
            "select",
            "from",
            "where",
            "group",
            "having",
            "order_by",
            "limit",
            "offset",
            "format",
            "settings",
        ):
            if w == "group":
                if i + 1 < len(words) and words[i + 1][0] == "by":
                    positions.setdefault("group_by", (start, words[i + 1][2]))
                    i += 2
                    continue
            else:
                positions.setdefault(w, (start, end))
        i += 1
    return positions


def next_clause_start(positions: dict[str, tuple[int, int]], after: int, keys: list[str]) -> int | None:
    best: int | None = None
    for key in keys:
        pos = positions.get(key)
        if pos and pos[0] > after:
            if best is None or pos[0] < best:
                best = pos[0]
    return best


def parse_schema_columns(create_sql: str) -> list[tuple[str, str]]:
    """Parse column names/types from the ClickBench CREATE TABLE statement."""
    m = re.search(
        r"\bCREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"
        r"(?:[A-Za-z_]\w*\s*\.\s*)?[A-Za-z_]\w*\s*\(",
        create_sql,
        re.I,
    )
    if not m:
        return []
    open_idx = m.end() - 1
    close_idx = find_matching_paren(create_sql, open_idx)
    body = create_sql[open_idx + 1 : close_idx]
    cols: list[tuple[str, str]] = []
    for part in split_top_level(body, ","):
        part = part.strip()
        if not part:
            continue
        if re.match(r"^(?:PRIMARY\s+KEY|ORDER\s+BY|PARTITION\s+BY|INDEX|CONSTRAINT|PROJECTION)\b", part, re.I):
            continue
        mc = re.match(r"^`([^`]+)`\s+(.+)$", part, re.S)
        if not mc:
            mc = re.match(r"^([A-Za-z_][A-Za-z0-9_]*)\s+(.+)$", part, re.S)
        if mc:
            cols.append((mc.group(1), mc.group(2).strip()))
    return cols


def normalize_expr(expr: str) -> str:
    s = expr.strip()
    # Strip balanced outer parentheses repeatedly.
    while s.startswith("(") and s.endswith(")") and find_matching_paren(s, 0) == len(s) - 1:
        s = s[1:-1].strip()
    s = s.lower()
    s = re.sub(r"\s+", " ", s)
    s = re.sub(r"\s*([(),])\s*", r"\1", s)
    return s.strip()


def parse_select_items(sql: str, schema_cols: list[str]) -> list[dict[str, Any]]:
    positions = clause_positions(sql)
    sel = positions.get("select")
    if not sel:
        return []
    start = sel[1]
    end = next_clause_start(
        positions,
        start,
        ["from", "where", "group_by", "having", "order_by", "limit", "offset", "format", "settings"],
    )
    if end is None:
        end = len(sql)
    text = sql[start:end].strip()
    text = text.split(";", 1)[0].strip()
    if re.match(r"^DISTINCT\b", text, re.I):
        text = re.sub(r"^DISTINCT\b", "", text, count=1, flags=re.I).strip()
    raw_items = split_top_level(text, ",")
    items: list[dict[str, Any]] = []
    for raw in raw_items:
        raw = raw.strip()
        if not raw:
            continue
        alias: str | None = None
        expr = raw
        # Only support explicit AS aliases (all ClickBench aliases use AS).
        ma = re.match(r"^(.*?)\s+\bAS\b\s+`?([A-Za-z_][A-Za-z0-9_]*)`?\s*$", raw, re.I | re.S)
        if ma:
            expr = ma.group(1).strip()
            alias = ma.group(2)
        if re.fullmatch(r"\*", expr) or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\s*\.\s*\*", expr):
            for col in schema_cols:
                items.append({"expr": col, "alias": None, "raw": col})
        else:
            items.append({"expr": expr, "alias": alias, "raw": raw})
    return items


def parse_order_by(sql: str) -> list[dict[str, Any]]:
    positions = clause_positions(sql)
    ob = positions.get("order_by")
    if not ob:
        return []
    start = ob[1]
    end = next_clause_start(
        positions,
        start,
        ["limit", "offset", "format", "settings", "having", "where", "group_by", "from", "select"],
    )
    if end is None:
        end = len(sql)
    text = sql[start:end].strip()
    text = text.split(";", 1)[0].strip()
    if not text:
        return []
    out: list[dict[str, Any]] = []
    for raw in split_top_level(text, ","):
        item = raw.strip()
        if not item:
            continue
        item = re.sub(r"\s+NULLS\s+(?:FIRST|LAST)\s*$", "", item, flags=re.I)
        item = re.sub(r"\s+WITH\s+FILL\s*$", "", item, flags=re.I)
        desc = False
        md = re.search(r"\s+(ASC|DESC)\s*$", item, re.I)
        if md:
            desc = md.group(1).upper() == "DESC"
            item = item[: md.start()].strip()
        out.append({"expr": item, "desc": desc})
    return out


def parse_limit(sql: str) -> tuple[int | None, int]:
    positions = clause_positions(sql)
    lim = positions.get("limit")
    if not lim:
        return None, 0
    rest = sql[lim[1] :]
    m = re.match(
        r"^\s*(\d+)(?:\s*,\s*(\d+)|\s+OFFSET\s+(\d+))?",
        rest,
        re.I,
    )
    if not m:
        return None, 0
    if m.group(2) is not None:
        # ClickHouse `LIMIT offset, count` form (rare; not used by ClickBench).
        offset = int(m.group(1))
        count = int(m.group(2))
        return count, offset
    count = int(m.group(1))
    offset = int(m.group(3)) if m.group(3) is not None else 0
    return count, offset


def resolve_order_key_positions(
    sql: str,
    schema_cols: list[str],
    order_items: list[dict[str, Any]],
) -> list[int] | None:
    select_items = parse_select_items(sql, schema_cols)
    if not select_items:
        return None
    alias_map: dict[str, int] = {}
    expr_map: dict[str, int] = {}
    col_map: dict[str, int] = {}
    for idx, item in enumerate(select_items):
        expr = item["expr"].strip()
        if item["alias"]:
            alias_map[item["alias"].lower()] = idx
        nexpr = normalize_expr(expr)
        expr_map.setdefault(nexpr, idx)
        simple = re.fullmatch(r"(?:[A-Za-z_][A-Za-z0-9_]*\s*\.\s*)?`?([A-Za-z_][A-Za-z0-9_]*)`?", expr)
        if simple:
            col_map.setdefault(simple.group(1).lower(), idx)
    result: list[int] = []
    for oi in order_items:
        expr = oi["expr"].strip()
        # Strip balanced outer parentheses.
        while expr.startswith("(") and expr.endswith(")") and find_matching_paren(expr, 0) == len(expr) - 1:
            expr = expr[1:-1].strip()
        if re.fullmatch(r"\d+", expr):
            idx = int(expr) - 1
            if 0 <= idx < len(select_items):
                result.append(idx)
                continue
            return None
        low = expr.lower().strip("`")
        if low in alias_map:
            result.append(alias_map[low])
            continue
        nexpr = normalize_expr(expr)
        if nexpr in expr_map:
            result.append(expr_map[nexpr])
            continue
        if nexpr in col_map:
            result.append(col_map[nexpr])
            continue
        return None
    return result


# ---------------------------------------------------------------------------
# Output parsing and tie-aware comparison
# ---------------------------------------------------------------------------

def parse_output(text: str) -> list[list[str]]:
    if text == "":
        return []
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    rows: list[list[str]] = []
    for line in lines:
        if line.endswith("\r"):
            line = line[:-1]
        rows.append(line.split("\t"))
    return rows


def looks_float(s: str) -> bool:
    return bool(FLOAT_RE.match(s.strip()))


def cell_equal(a: str, b: str) -> bool:
    if a == b:
        return True
    if not (looks_float(a) or looks_float(b)):
        return False
    try:
        da = Decimal(a.strip())
        db = Decimal(b.strip())
    except (InvalidOperation, ValueError):
        return False
    if da.is_nan() or db.is_nan():
        return da.is_nan() and db.is_nan()
    if da.is_infinite() or db.is_infinite():
        return da == db
    if da == db:
        return True
    scale = max(abs(da), abs(db))
    if scale == 0:
        return da == db
    return abs(da - db) <= FLOAT_TOL * scale


def rows_equal_tolerant(rows_a: list[list[str]], rows_b: list[list[str]]) -> str | None:
    """Compare rows in order. Return exact / float_close / None."""
    if len(rows_a) != len(rows_b):
        return None
    exact = True
    for ra, rb in zip(rows_a, rows_b):
        if len(ra) != len(rb):
            return None
        for ca, cb in zip(ra, rb):
            if ca != cb:
                exact = False
                if not cell_equal(ca, cb):
                    return None
    return "exact" if exact else "float_close"


def _tuple_equal_tolerant(a: tuple[str, ...], b: tuple[str, ...]) -> bool:
    if len(a) != len(b):
        return False
    return all(cell_equal(x, y) for x, y in zip(a, b))


def multisets_tolerant(rows_a: list[tuple[str, ...]], rows_b: list[tuple[str, ...]]) -> bool:
    if len(rows_a) != len(rows_b):
        return False
    if Counter(rows_a) == Counter(rows_b):
        return True
    # Greedy tolerant matching handles float formatting differences.
    remaining = list(rows_b)
    for row in rows_a:
        matched = -1
        for j, cand in enumerate(remaining):
            if _tuple_equal_tolerant(row, cand):
                matched = j
                break
        if matched < 0:
            return False
        remaining.pop(matched)
    return True


def compare_unordered(
    sut_rows: list[list[str]], oracle_rows: list[list[str]]
) -> str | None:
    if len(sut_rows) != len(oracle_rows):
        return None
    sut_tuples = [tuple(r) for r in sut_rows]
    orc_tuples = [tuple(r) for r in oracle_rows]
    if Counter(sut_tuples) == Counter(orc_tuples):
        return "exact"
    # Tolerant sorted comparison first (fast for large outputs).
    def sort_key(row: list[str]) -> str:
        return "\t".join(row)
    sa = sorted(sut_rows, key=sort_key)
    sb = sorted(oracle_rows, key=sort_key)
    rc = rows_equal_tolerant(sa, sb)
    if rc is not None:
        return "float_close" if rc == "float_close" else "exact"
    # Fallback: tolerant multiset matching for moderate row counts.
    if len(sut_rows) <= 500 and multisets_tolerant(sut_tuples, orc_tuples):
        return "float_close"
    return None


def compare_key_cell(a: str, b: str) -> int:
    if a == b:
        return 0
    sa, sb = a.strip(), b.strip()
    if NUMERIC_RE.match(sa) and NUMERIC_RE.match(sb):
        try:
            da, db = Decimal(sa), Decimal(sb)
            if da < db:
                return -1
            if da > db:
                return 1
            return 0
        except (InvalidOperation, ValueError):
            pass
    return -1 if a < b else 1


def check_tie_equivalent(
    query: str,
    sut_rows: list[list[str]],
    oracle_rows: list[list[str]],
    schema_cols: list[str],
) -> str | None:
    if not sut_rows or not oracle_rows or len(sut_rows) != len(oracle_rows):
        return None
    order_items = parse_order_by(query)
    limit, offset = parse_limit(query)
    if not order_items or limit is None or offset != 0:
        # LIMIT/OFFSET slices start in the middle of the result where both the
        # start and end boundaries can tie; only full-result verification can
        # prove such a slice valid. Keep offset == 0 behavior unchanged.
        return None
    if len(sut_rows) != limit:
        return None
    key_positions = resolve_order_key_positions(query, schema_cols, order_items)
    if key_positions is None or len(key_positions) != len(order_items):
        return None

    widths = {len(r) for r in sut_rows} | {len(r) for r in oracle_rows}
    if len(widths) != 1:
        return None
    ncols = next(iter(widths))
    if any(p < 0 or p >= ncols for p in key_positions):
        return None

    dirs = [bool(o["desc"]) for o in order_items]

    def sorted_ok(rows: list[list[str]]) -> bool:
        for i in range(len(rows) - 1):
            for pos, desc in zip(key_positions, dirs):
                cmp = compare_key_cell(rows[i][pos], rows[i + 1][pos])
                if cmp == 0:
                    continue
                if desc:
                    cmp = -cmp
                if cmp > 0:
                    return False
                break
        return True

    if not sorted_ok(sut_rows) or not sorted_ok(oracle_rows):
        return None

    def key_tuple(row: list[str]) -> tuple[str, ...]:
        return tuple(row[p] for p in key_positions)

    sut_keys = [key_tuple(r) for r in sut_rows]
    orc_keys = [key_tuple(r) for r in oracle_rows]
    if not multisets_tolerant(sut_keys, orc_keys):
        return None
    # Rows whose ORDER BY key tuple is strictly better than the boundary key
    # (the worst key tuple in the LIMIT window) are all fully included, so their
    # complete rows must match as a multiset. Rows sharing the boundary key can
    # be any subset of the underlying tie group, so only their ordering keys
    # are required to match.
    boundary_key = sut_keys[-1]
    sut_prefix = [tuple(r) for r, k in zip(sut_rows, sut_keys) if k != boundary_key]
    orc_prefix = [tuple(r) for r, k in zip(oracle_rows, orc_keys) if k != boundary_key]
    if not multisets_tolerant(sut_prefix, orc_prefix):
        return None
    return "tie_equivalent"


def _multiset_subset_tolerant(sub_rows: list[list[str]], full_rows: list[list[str]]) -> bool:
    remaining = list(full_rows)
    for row in sub_rows:
        matched = -1
        for j, cand in enumerate(remaining):
            if len(cand) == len(row) and all(cell_equal(x, y) for x, y in zip(row, cand)):
                matched = j
                break
        if matched < 0:
            return False
        remaining.pop(matched)
    return True


AGGREGATE_CALL_RE = re.compile(
    r"\b(?:count|sum|avg|min|max|uniq\w*|argmin|argmax|any\w*|groupArray\w*|"
    r"quantile\w*|median\w*|stddev\w*|var\w*)\s*\(",
    re.I,
)


def format_order_literal(value: str) -> str | None:
    """Format an oracle cell value as a SQL literal usable by both engines."""
    if value == "" or value == "\\N":
        return None
    stripped = value.strip()
    if NUMERIC_RE.match(stripped):
        return stripped
    escaped = value.replace("\\", "\\\\").replace("'", "''")
    return "'" + escaped + "'"


def build_bounded_order_window_plan(
    query: str, schema_cols: list[str]
) -> dict[str, Any] | None:
    """Parse a simple non-grouped single-key ORDER BY ... LIMIT N query.

    Returns a plan describing the boundary probe and bounded window queries, or
    None when the query is not eligible (the caller then uses the legacy full
    result fallback).
    """
    positions = clause_positions(query)
    if not positions.get("select") or not positions.get("from"):
        return None
    if not positions.get("order_by"):
        return None
    if any(key in positions for key in ("group_by", "having", "format", "settings")):
        return None
    order_items = parse_order_by(query)
    if len(order_items) != 1:
        return None
    limit, offset = parse_limit(query)
    if limit is None or limit <= 0 or offset != 0:
        return None

    select_start = positions["select"][1]
    select_end = next_clause_start(
        positions,
        select_start,
        ["from", "where", "group_by", "having", "order_by", "limit", "offset", "format", "settings"],
    )
    if select_end is None:
        return None
    select_text = query[select_start:select_end].strip().rstrip(";").strip()
    if not select_text:
        return None
    if re.match(r"^DISTINCT\b", select_text, re.I):
        return None
    if AGGREGATE_CALL_RE.search(select_text):
        return None

    order_start = positions["order_by"][0]
    limit_start = positions["limit"][0]
    where_pos = positions.get("where")
    if where_pos is not None and where_pos[0] > order_start:
        return None
    if limit_start <= order_start:
        return None

    from_start = positions["from"][1]
    if where_pos is not None:
        from_end = where_pos[0]
        where_pred = query[where_pos[1] : order_start].strip().rstrip(";").strip()
        if not where_pred:
            return None
    else:
        from_end = order_start
        where_pred = ""
    from_tail = query[from_start:from_end].strip().rstrip(";").strip()
    if not from_tail:
        return None
    from_clause = "FROM " + from_tail

    order_expr = order_items[0]["expr"].strip()
    if not order_expr or re.fullmatch(r"\d+", order_expr):
        return None
    # Resolve a SELECT alias in ORDER BY to its underlying expression so it can
    # be referenced inside WHERE on the base table columns.
    select_items = parse_select_items(query, schema_cols)
    alias_to_expr = {
        item["alias"].lower(): item["expr"].strip()
        for item in select_items
        if item.get("alias")
    }
    bare_order = order_expr.strip("`").lower()
    if bare_order in alias_to_expr:
        order_expr = alias_to_expr[bare_order]
    if not order_expr or AGGREGATE_CALL_RE.search(order_expr):
        return None
    desc = bool(order_items[0]["desc"])
    direction = "DESC" if desc else "ASC"
    boundary_parts = [
        f"SELECT {order_expr}",
        from_clause,
    ]
    if where_pred:
        boundary_parts.append(f"WHERE {where_pred}")
    boundary_parts.append(f"ORDER BY {order_expr} {direction} LIMIT 1 OFFSET {limit - 1}")
    boundary_sql = " ".join(boundary_parts)
    return {
        "order_expr": order_expr,
        "desc": desc,
        "limit": limit,
        "select_text": select_text,
        "from_clause": from_clause,
        "where_pred": where_pred,
        "boundary_sql": boundary_sql,
    }


def build_bounded_window_query(plan: dict[str, Any], k_lit: str) -> str:
    order_expr = plan["order_expr"]
    cmp_op = ">=" if plan["desc"] else "<="
    tightened = f"({order_expr} {cmp_op} {k_lit})"
    if plan["where_pred"]:
        where_clause = f"WHERE ({plan['where_pred']}) AND {tightened}"
    else:
        where_clause = f"WHERE {tightened}"
    return (
        f"SELECT ({order_expr}), {plan['select_text']} "
        f"{plan['from_clause']} {where_clause}"
    ).strip()


def verify_bounded_window_outputs(
    plan: dict[str, Any],
    sut_limited_text: str,
    oracle_limited_text: str,
    k_val: str,
    sut_window_text: str,
    oracle_window_text: str,
) -> str | None:
    """Verify limited outputs against a bounded boundary tie window.

    The window contains every row with ORDER BY key at least as good as the
    LIMIT boundary value, plus the boundary tie group. Passing this check proves
    (a) SUT and oracle agree on the entire bounded window as a multiset, and
    (b) both limited outputs contain *every* strictly-better row plus a valid
    multiset subset of the boundary tie group.
    """
    limit = plan["limit"]
    desc = bool(plan["desc"])
    sut_lim = parse_output(sut_limited_text)
    orc_lim = parse_output(oracle_limited_text)
    if len(sut_lim) != limit or len(orc_lim) != limit:
        return None
    sut_win = parse_output(sut_window_text)
    orc_win = parse_output(oracle_window_text)
    if not sut_win or not orc_win:
        return None
    win_widths = {len(r) for r in sut_win} | {len(r) for r in orc_win}
    if len(win_widths) != 1:
        return None
    ncols = next(iter(win_widths))
    if ncols < 2:
        return None
    lim_widths = {len(r) for r in sut_lim} | {len(r) for r in orc_lim}
    if lim_widths != {ncols - 1}:
        return None
    if compare_unordered(sut_win, orc_win) is None:
        return None

    strict_rows: list[tuple[str, ...]] = []
    tie_rows: list[tuple[str, ...]] = []
    for row in orc_win:
        cmp = compare_key_cell(row[0], k_val)
        if cmp == 0:
            tie_rows.append(tuple(row[1:]))
        elif (cmp > 0 and desc) or (cmp < 0 and not desc):
            strict_rows.append(tuple(row[1:]))
        else:
            # Window contains a row strictly worse than the boundary; the SQL
            # predicate did not bound the query as expected.
            return None
    if len(strict_rows) > limit or len(strict_rows) + len(tie_rows) < limit:
        return None

    def consumed_ok(limited: list[list[str]]) -> bool:
        strict_pool = [list(r) for r in strict_rows]
        tie_pool = [list(r) for r in tie_rows]

        def take(pool: list[list[str]], row: list[str]) -> bool:
            for i, cand in enumerate(pool):
                if len(cand) == len(row) and all(
                    cell_equal(a, b) for a, b in zip(cand, row)
                ):
                    pool.pop(i)
                    return True
            return False

        for row in limited:
            # Allocate to strict rows first: identical projected tuples can
            # occur in both groups (order key is not part of the projection),
            # and strict rows must all be present in the LIMIT window.
            if not take(strict_pool, row):
                if not take(tie_pool, row):
                    return False
        return not strict_pool

    if not consumed_ok(sut_lim) or not consumed_ok(orc_lim):
        return None
    return "bounded_tie_verified"


def _read_window_rows_file(path: str, max_rows: int) -> list[list[str]] | None:
    rows: list[list[str]] = []
    with open(path, "r", encoding="utf-8", errors="replace", newline="") as fh:
        for line in fh:
            if line.endswith("\n"):
                line = line[:-1]
            if line.endswith("\r"):
                line = line[:-1]
            rows.append(line.split("\t"))
            if len(rows) > max_rows:
                return None
    return rows


def verify_with_bounded_order_window(
    query: str,
    sut_limited_text: str,
    oracle_limited_text: str,
    schema_cols: list[str],
    *,
    oracle_bin: str,
    sut_bin: str,
    oracle_state: str,
    sut_state: str,
    ensure_oracle_state: Any,
    timeout: float,
    sut_args: list[str] | None = None,
    max_window_rows: int = 100_000,
) -> dict[str, Any] | None:
    """Fast bounded tie-window verification for simple ORDER BY ... LIMIT N.

    Returns a matched comparison dict with verdict ``bounded_tie_verified`` on
    success, or None so the caller can fall back to the full-result path.
    """
    plan = build_bounded_order_window_plan(query, schema_cols)
    if plan is None:
        return None
    ostatus = ensure_oracle_state()
    if not isinstance(ostatus, dict) or ostatus.get("status") != "ok":
        return None
    boundary_res = execute_query(oracle_bin, oracle_state, plan["boundary_sql"], timeout)
    if boundary_res.get("status") != "ok":
        return None
    boundary_rows = parse_output(boundary_res.get("stdout", ""))
    if len(boundary_rows) != 1 or len(boundary_rows[0]) != 1:
        return None
    k_val = boundary_rows[0][0]
    k_lit = format_order_literal(k_val)
    if k_lit is None:
        return None
    window_sql = build_bounded_window_query(plan, k_lit)
    with tempfile.TemporaryDirectory(prefix="clickbench_window_") as win_dir:
        sut_win_path = os.path.join(win_dir, "sut_win.tsv")
        orc_win_path = os.path.join(win_dir, "orc_win.tsv")
        orc_res = execute_query_to_file(
            oracle_bin, oracle_state, window_sql, timeout, orc_win_path
        )
        if orc_res.get("status") != "ok":
            return None
        sut_res = execute_query_to_file(
            sut_bin, sut_state, window_sql, timeout, sut_win_path, extra_args=sut_args
        )
        if sut_res.get("status") != "ok":
            return None
        orc_win = _read_window_rows_file(orc_win_path, max_window_rows)
        sut_win = _read_window_rows_file(sut_win_path, max_window_rows)
        if orc_win is None or sut_win is None:
            return None
        verdict = verify_bounded_window_outputs(
            plan,
            sut_limited_text,
            oracle_limited_text,
            k_val,
            "\n".join("\t".join(r) for r in sut_win),
            "\n".join("\t".join(r) for r in orc_win),
        )
    if verdict is None:
        return None
    return {"matched": True, "verdict": verdict, "diff": None}


def strip_limit_offset(sql: str) -> str | None:
    """Returns *sql* with LIMIT/OFFSET removed, or None when there is no LIMIT."""
    positions = clause_positions(sql)
    starts: list[int] = []
    if "limit" in positions:
        starts.append(positions["limit"][0])
    if "offset" in positions:
        starts.append(positions["offset"][0])
    if not starts:
        return None
    start = min(starts)
    end = len(sql)
    for key in ("format", "settings"):
        pos = positions.get(key)
        if pos and pos[0] > start and pos[0] < end:
            end = pos[0]
    head = sql[:start].rstrip()
    tail = sql[end:].lstrip()
    if tail:
        return (head + " " + tail).strip()
    return head.strip()


def verify_with_full_results(
    query: str,
    sut_limited_text: str,
    oracle_limited_text: str,
    sut_full_text: str,
    oracle_full_text: str,
    schema_cols: list[str],
) -> str | None:
    """Verifies truncated LIMIT/OFFSET output against complete query results.

    Query results with ties at LIMIT boundaries (or without ORDER BY) can
    legitimately differ in which rows are returned.  Re-running the query
    without LIMIT/OFFSET and checking the complete multiset, then verifying
    that both limited results are valid sorted subsets of that complete result,
    gives a rigorous correctness check without requiring identical arbitrary
    tie selection.
    """
    sut_lim = parse_output(sut_limited_text)
    orc_lim = parse_output(oracle_limited_text)
    sut_full = parse_output(sut_full_text)
    orc_full = parse_output(oracle_full_text)
    if len(sut_lim) != len(orc_lim):
        return None
    if compare_unordered(sut_full, orc_full) is None:
        return None
    if not _multiset_subset_tolerant(sut_lim, sut_full):
        return None
    if not _multiset_subset_tolerant(orc_lim, orc_full):
        return None
    order_items = parse_order_by(query)
    if order_items:
        key_positions = resolve_order_key_positions(query, schema_cols, order_items)
        if key_positions is None or len(key_positions) != len(order_items):
            # ORDER BY keys not present in the projection (e.g. Q24 orders by
            # EventTime but selects SearchPhrase): complete result equality and
            # subset/count checks above already confirm the selected rows are
            # genuine result rows.
            return "full_result_verified"
        widths = {len(r) for r in sut_lim} | {len(r) for r in orc_lim}
        if len(widths) != 1:
            return None
        ncols = next(iter(widths))
        if any(p < 0 or p >= ncols for p in key_positions):
            return None
        dirs = [bool(o["desc"]) for o in order_items]

        def sorted_ok(rows: list[list[str]]) -> bool:
            for i in range(len(rows) - 1):
                for pos, desc in zip(key_positions, dirs):
                    cmp = compare_key_cell(rows[i][pos], rows[i + 1][pos])
                    if cmp == 0:
                        continue
                    if desc:
                        cmp = -cmp
                    if cmp > 0:
                        return False
                    break
            return True

        if not sorted_ok(sut_lim) or not sorted_ok(orc_lim):
            return None

        def key_tuple(row: list[str]) -> tuple[str, ...]:
            return tuple(row[p] for p in key_positions)

        if [key_tuple(r) for r in sut_lim] != [key_tuple(r) for r in orc_lim]:
            return None
        return "tie_equivalent"
    return "unordered_limit"


def diff_snippet(oracle_text: str, sut_text: str, max_lines: int = 40) -> str:
    oracle_lines = oracle_text.splitlines(keepends=True)
    sut_lines = sut_text.splitlines(keepends=True)
    diff = list(
        difflib.unified_diff(
            oracle_lines,
            sut_lines,
            fromfile="oracle",
            tofile="sut",
            n=2,
        )
    )
    if not diff:
        return (
            "byte lengths differ or trailing-newline mismatch: "
            f"oracle={len(oracle_text)} bytes, sut={len(sut_text)} bytes\n"
            f"oracle tail={oracle_text[-120:]!r}\n"
            f"sut tail={sut_text[-120:]!r}"
        )
    return "".join(diff[:max_lines])


def compare_outputs(
    query: str,
    sut_text: str,
    oracle_text: str,
    schema_cols: list[str],
) -> dict[str, Any]:
    """Compare SUT and oracle stdout for *query*.

    Returns ``{"matched": bool, "verdict": str, "diff": str | None}``.
    """
    sut_rows = parse_output(sut_text)
    oracle_rows = parse_output(oracle_text)
    order_items = parse_order_by(query)

    if order_items:
        rc = rows_equal_tolerant(sut_rows, oracle_rows)
        if rc is not None:
            return {"matched": True, "verdict": rc, "diff": None}
        tie = check_tie_equivalent(query, sut_rows, oracle_rows, schema_cols)
        if tie is not None:
            return {"matched": True, "verdict": tie, "diff": None}
    else:
        rc = compare_unordered(sut_rows, oracle_rows)
        if rc is not None:
            return {"matched": True, "verdict": rc, "diff": None}

    return {
        "matched": False,
        "verdict": "mismatch",
        "diff": diff_snippet(oracle_text, sut_text),
        "sut_rows": len(sut_rows),
        "oracle_rows": len(oracle_rows),
    }


# ---------------------------------------------------------------------------
# Loading / execution
# ---------------------------------------------------------------------------

def run_load_step(
    cmd: list[str],
    timeout: float,
    stdin_path: str | None = None,
    measure_rss: bool = False,
) -> dict[str, Any]:
    if measure_rss:
        return run_process_measured(cmd, timeout, stdin_path)
    t0 = time.perf_counter()
    try:
        if stdin_path is not None:
            with open(stdin_path, "rb") as fh:
                proc = subprocess.run(
                    cmd,
                    stdin=fh,
                    capture_output=True,
                    timeout=timeout,
                    env=utc_env(),
                )
        else:
            proc = subprocess.run(
                cmd,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=timeout,
                env=utc_env(),
            )
    except subprocess.TimeoutExpired as exc:
        return {
            "status": "timeout",
            "ms": round((time.perf_counter() - t0) * 1000.0, 3),
            "stdout": (exc.stdout or b"").decode("utf-8", "replace")
            if isinstance(exc.stdout, (bytes, bytearray))
            else "",
            "stderr": (exc.stderr or b"").decode("utf-8", "replace")
            if isinstance(exc.stderr, (bytes, bytearray))
            else "",
            "returncode": None,
        }
    except OSError as exc:
        return {
            "status": "error",
            "ms": round((time.perf_counter() - t0) * 1000.0, 3),
            "detail": str(exc),
            "returncode": None,
        }
    return {
        "status": "ok" if proc.returncode == 0 else "error",
        "ms": round((time.perf_counter() - t0) * 1000.0, 3),
        "returncode": proc.returncode,
        "stdout": proc.stdout.decode("utf-8", "replace"),
        "stderr": proc.stderr.decode("utf-8", "replace"),
    }


def load_dataset(
    binary: str,
    state_dir: str,
    create_sql_path: str,
    create_sql_text: str,
    data_file: str,
    format_name: str,
    expected_rows: int | None,
    timeout: float,
    extra_args: list[str] | None = None,
    load_timeout: float | None = None,
) -> dict[str, Any]:
    """Create the hits table and load the dataset into *state_dir* once."""
    base = base_command(binary) + list(extra_args or [])
    os.makedirs(state_dir, exist_ok=True)
    if load_timeout is None:
        load_timeout = max(timeout, 300.0)
    load_timeout = max(load_timeout, timeout)

    # 1. Create table from unmodified create.sql.
    if is_clickhouse_binary(binary):
        create_cmd = base + ["--path", state_dir, "--queries-file", create_sql_path]
    else:
        create_cmd = base + ["--path", state_dir, "-q", create_sql_text]
    create_res = run_load_step(create_cmd, load_timeout)
    if create_res["status"] != "ok":
        return {
            "status": "error",
            "stage": "create",
            "ms": create_res["ms"],
            "detail": create_res.get("stderr") or create_res.get("detail") or "create failed",
            "steps": {"create": create_res},
        }

    # 2. Insert the dataset using the requested format.
    # Parquet datasets load natively via `INSERT ... FROM INFILE ... FORMAT Parquet`
    # (streaming row groups), which is required for the 1M-row `hits_0.parquet` gate.
    if format_name == "Parquet":
        escaped = data_file.replace("'", "''")
        insert_cmd = base + [
            "--path",
            state_dir,
            "-q",
            f"INSERT INTO hits FROM INFILE '{escaped}' FORMAT Parquet",
        ]
        insert_res = run_load_step(insert_cmd, load_timeout, measure_rss=True)
    else:
        insert_cmd = base + [
            "--path",
            state_dir,
            "-q",
            f"INSERT INTO hits FORMAT {format_name}",
        ]
        insert_res = run_load_step(insert_cmd, load_timeout, stdin_path=data_file)
    if insert_res["status"] != "ok":
        return {
            "status": "error",
            "stage": "insert",
            "ms": round(create_res["ms"] + insert_res["ms"], 3),
            "detail": insert_res.get("stderr") or insert_res.get("detail") or "insert failed",
            "steps": {"create": create_res, "insert": insert_res},
        }

    # 3. Verify row count.
    count_cmd = base + ["--path", state_dir, "-q", "SELECT count() FROM hits"]
    count_res = run_load_step(count_cmd, max(timeout, 60.0))
    row_count: int | None = None
    if count_res["status"] == "ok":
        for line in count_res["stdout"].splitlines():
            line = line.strip()
            if line:
                try:
                    row_count = int(line)
                    break
                except ValueError:
                    pass
    ok = count_res["status"] == "ok" and (
        expected_rows is None or row_count == expected_rows
    )
    return {
        "status": "ok" if ok else "error",
        "stage": None if ok else "count",
        "ms": round(create_res["ms"] + insert_res["ms"] + count_res["ms"], 3),
        "ingest_ms": insert_res["ms"],
        "ingest_peak_rss_kb": insert_res.get("peak_rss_kb", 0),
        "row_count": row_count,
        "expected_rows": expected_rows,
        "detail": None
        if ok
        else (
            count_res.get("stderr")
            or f"expected {expected_rows} rows, got {row_count}"
        ),
        "steps": {
            "create": create_res,
            "insert": insert_res,
            "count": count_res,
        },
    }


def probe_table_rows(
    binary: str,
    state_dir: str,
    timeout: float,
    extra_args: list[str] | None = None,
) -> int | None:
    """Return SELECT count() FROM hits for an existing state dir, or None."""
    if not os.path.isdir(state_dir):
        return None
    cmd = base_command(binary) + list(extra_args or []) + [
        "--path",
        state_dir,
        "-q",
        "SELECT count() FROM hits",
    ]
    res = run_load_step(cmd, max(timeout, 60.0))
    if res["status"] != "ok":
        return None
    for line in res["stdout"].splitlines():
        line = line.strip()
        if line:
            try:
                return int(line)
            except ValueError:
                pass
    return None


def execute_query(
    binary: str,
    state_dir: str,
    sql: str,
    timeout: float,
    trace_path: str | None = None,
    extra_args: list[str] | None = None,
) -> dict[str, Any]:
    cmd = base_command(binary) + ["--path", state_dir]
    if extra_args:
        cmd += list(extra_args)
    if trace_path is not None:
        cmd += ["--trace-json", trace_path]
    cmd += ["-q", sql]
    out = run_process_measured(cmd, timeout)
    out.setdefault("stdout", "")
    out.setdefault("stderr", "")
    return _attach_trace(out, trace_path)


def _attach_trace(result: dict[str, Any], trace_path: str | None) -> dict[str, Any]:
    if trace_path is None:
        return result
    if not os.path.exists(trace_path):
        result["trace"] = None
        return result
    try:
        raw = open(trace_path, "r", encoding="utf-8", errors="replace").read()
    except OSError:
        result["trace"] = None
        return result
    try:
        result["trace"] = json.loads(raw)
    except json.JSONDecodeError:
        result["trace"] = raw
    return result


def get_oracle_version(binary: str, timeout: float) -> str:
    try:
        version = subprocess.check_output(
            [binary, "local", "-q", "SELECT version()"], text=True, timeout=timeout
        ).strip()
    except (OSError, subprocess.SubprocessError) as exc:
        raise ValueError(f"could not determine ClickHouse version from {binary}: {exc}") from exc
    if not version:
        raise ValueError(f"empty ClickHouse version from {binary}")
    return version


def oracle_cache_version_info(
    cache_dir: str, cache_meta: dict[str, Any], current_version: str | None
) -> dict[str, Any]:
    cached_version = cache_meta.get("oracle_version")
    if "oracle_version" not in cache_meta:
        legacy_oracle = cache_meta.get("oracle")
        if isinstance(legacy_oracle, str):
            match = re.match(
                r"\s*ClickHouse\b[^\r\n]*?\bversion\s+(\d+(?:\.\d+)+)\b",
                legacy_oracle,
                re.IGNORECASE,
            )
            if match:
                cached_version = match.group(1)
    stale = not cached_version or (
        current_version is not None and cached_version != current_version
    )
    if stale or current_version is None:
        print(
            f"warning: {'stale' if stale else 'unverified'} ClickHouse answer cache "
            f"{cache_dir}: cached version={cached_version or 'unknown'}, "
            f"current version={current_version or 'unknown'}",
            file=sys.stderr,
        )
    return {
        "oracle_cache_stale": stale if stale or current_version is not None else None,
        "cached_oracle_version": cached_version,
        "current_oracle_version": current_version,
    }


def _find_oracle_summary(cache_dir: str, scale: str) -> str | None:
    candidates = [
        f"oracle_{scale}_summary.json",
        f"oracle_{scale}_ref_summary.json",
        f"oracle_summary_{scale}.json",
        "oracle_summary.json",
        "summary.json",
    ]
    for name in candidates:
        path = os.path.join(cache_dir, name)
        if os.path.isfile(path):
            return path
    matches = sorted(glob.glob(os.path.join(cache_dir, "*summary*.json")))
    return matches[0] if matches else None


def _parse_summary_query_entries(summary: Any) -> dict[int, dict[str, Any]]:
    entries: dict[int, dict[str, Any]] = {}
    if not isinstance(summary, dict):
        return entries
    qlist = summary.get("queries")
    if qlist is None:
        qlist = summary.get("results")
    items: list[dict[str, Any]] = []
    if isinstance(qlist, list):
        items = [x for x in qlist if isinstance(x, dict)]
    elif isinstance(qlist, dict):
        for key, val in qlist.items():
            if isinstance(val, dict):
                item = dict(val)
                item.setdefault("id", key)
                items.append(item)
    for item in items:
        idx: int | None = None
        raw_idx = item.get("query_index")
        if isinstance(raw_idx, int):
            idx = raw_idx
        elif isinstance(raw_idx, str) and raw_idx.strip().isdigit():
            idx = int(raw_idx.strip())
        if idx is None:
            qid = str(item.get("id", "")).strip()
            m = re.fullmatch(r"[Qq]?(\d+)", qid)
            if m:
                idx = int(m.group(1))
        if idx is None:
            m = re.fullmatch(r"q(\d+)\.tsv", os.path.basename(str(item.get("file", ""))))
            if m:
                idx = int(m.group(1))
        if idx is not None:
            entries[idx] = item
    return entries


def _first_number(meta: dict[str, Any], keys: list[str]) -> float | int | None:
    for key in keys:
        val = meta.get(key)
        if isinstance(val, bool):
            continue
        if isinstance(val, (int, float)):
            return val
        if isinstance(val, str):
            try:
                return float(val)
            except ValueError:
                continue
    return None


def load_oracle_cache(cache_dir: str, scale: str) -> tuple[dict[int, dict[str, Any]], dict[str, Any], str | None]:
    """Load precomputed qNN.tsv outputs + timings from *cache_dir*."""
    cache: dict[int, dict[str, Any]] = {}
    summary_meta: dict[str, Any] = {}
    summary_path = _find_oracle_summary(cache_dir, scale)
    summary_entries: dict[int, dict[str, Any]] = {}
    if summary_path is not None:
        try:
            with open(summary_path, "r", encoding="utf-8") as fh:
                summary = json.load(fh)
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"failed to read oracle cache summary {summary_path}: {exc}")
        if isinstance(summary, dict):
            summary_meta = {
                k: v for k, v in summary.items() if k not in ("queries", "results")
            }
        summary_entries = _parse_summary_query_entries(summary)

    indices: set[int] = set(summary_entries)
    for path in glob.glob(os.path.join(cache_dir, "q*.tsv")):
        m = re.fullmatch(r"q(\d+)\.tsv", os.path.basename(path))
        if m:
            indices.add(int(m.group(1)))
    for idx in sorted(indices):
        path = os.path.join(cache_dir, f"q{idx:02d}.tsv")
        if not os.path.isfile(path):
            alt = os.path.join(cache_dir, f"q{idx}.tsv")
            if os.path.isfile(alt):
                path = alt
            else:
                continue
        try:
            with open(path, "r", encoding="utf-8", newline="") as fh:
                text = fh.read()
        except OSError:
            continue
        meta = summary_entries.get(idx, {})
        warm_ms = _first_number(meta, ["warm_ms", "warm_runtime_ms", "warm_ms_median"])
        cold_ms = _first_number(meta, ["cold_ms", "cold_runtime_ms"])
        timing_ms = _first_number(
            meta, ["ms", "elapsed_ms", "time_ms", "runtime_ms", "median_ms", "best_ms"]
        )
        if timing_ms is None:
            timing_ms = warm_ms if warm_ms is not None else cold_ms
        peak_rss_mib = _first_number(
            meta, ["peak_rss_mib", "peak_rss_mb", "max_rss_mib", "rss_mib"]
        )
        if peak_rss_mib is None:
            peak_kb = _first_number(meta, ["peak_rss_kb", "maxrss_kb"])
            if peak_kb is not None:
                peak_rss_mib = round(float(peak_kb) / 1024.0, 3)
        cache[idx] = {
            "stdout": text,
            "meta": meta,
            "timing_ms": timing_ms,
            "warm_ms": warm_ms,
            "cold_ms": cold_ms,
            "peak_rss_mib": peak_rss_mib,
            "file": path,
        }
    return cache, summary_meta, summary_path


def oracle_result_from_cache(entry: dict[str, Any]) -> dict[str, Any]:
    text = entry["stdout"]
    return {
        "status": "ok",
        "ms": entry.get("timing_ms"),
        "returncode": 0,
        "stdout": text,
        "stderr": "",
        "peak_rss_kb": (
            round(float(entry["peak_rss_mib"]) * 1024.0)
            if isinstance(entry.get("peak_rss_mib"), (int, float))
            else 0
        ),
        "cached": True,
        "cold_ms": entry.get("cold_ms"),
        "warm_ms": entry.get("warm_ms"),
        "peak_rss_mib": entry.get("peak_rss_mib"),
    }


def summarize_timings(results: list[dict[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for label, field in (("sut", "sut_ms"), ("oracle", "oracle_ms")):
        vals = [
            float(r[field])
            for r in results
            if isinstance(r.get(field), (int, float)) and not isinstance(r.get(field), bool)
        ]
        if not vals:
            continue
        out[label] = {
            "count": len(vals),
            "min_ms": round(min(vals), 3),
            "median_ms": round(statistics.median(vals), 3),
            "max_ms": round(max(vals), 3),
            "total_ms": round(sum(vals), 3),
        }
    return out


# ---------------------------------------------------------------------------
# Query loading / selection
# ---------------------------------------------------------------------------

def load_queries(path: str) -> list[str]:
    queries: list[str] = []
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if not s or s.startswith("--"):
                continue
            queries.append(s)
    return queries


def select_queries(queries: list[str], spec: str) -> list[tuple[int, str]]:
    if spec.strip().lower() == "all":
        return list(enumerate(queries))
    selected: list[tuple[int, str]] = []
    seen: set[int] = set()
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            idx = int(part)
        except ValueError:
            raise ValueError(f"invalid query index: {part!r}")
        if idx < 0 or idx >= len(queries):
            raise ValueError(f"query index out of range: {idx} (0..{len(queries) - 1})")
        if idx not in seen:
            selected.append((idx, queries[idx]))
            seen.add(idx)
    return selected


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Differential ClickBench verifier (SUT vs ClickHouse oracle)."
    )
    p.add_argument("--sut", default=DEFAULT_SUT, help=f"SUT binary (default: {DEFAULT_SUT})")
    p.add_argument(
        "--oracle", default=DEFAULT_ORACLE, help=f"oracle binary (default: {DEFAULT_ORACLE})"
    )
    p.add_argument(
        "--data-dir",
        default=DEFAULT_DATA_DIR,
        help=f"directory containing hits_<scale>.<format> (default: {DEFAULT_DATA_DIR})",
    )
    p.add_argument(
        "--scale",
        choices=["10k", "100k", "1m", "10m", "100m"],
        default="10k",
        help="dataset scale (default: 10k; 10m=parquet hits_0..9, 100m=all hits_*.parquet)",
    )
    p.add_argument(
        "--format",
        choices=["tsv", "parquet"],
        default="tsv",
        help="dataset/load format (default: tsv)",
    )
    p.add_argument(
        "--queries",
        default="all",
        help="comma-separated query indices (e.g. 0,1,2) or 'all' (default: all)",
    )
    p.add_argument(
        "--trace",
        action="store_true",
        help="pass --trace-json <tmp> to the SUT and capture per-query trace JSON",
    )
    p.add_argument(
        "--trace-dir",
        default=None,
        help="persist SUT trace JSON files in PATH (implies --trace)",
    )
    p.add_argument(
        "--sut-args",
        default="",
        help='extra arguments passed to the SUT (e.g. "--threads 18")',
    )
    p.add_argument(
        "--reuse-sut-dir",
        default=None,
        help="persistent SUT state directory; reuse existing hits table instead of re-ingesting",
    )
    p.add_argument(
        "--oracle-state-dir",
        default=None,
        help="persistent oracle ClickHouse state directory (reused/kept across runs)",
    )
    p.add_argument(
        "--oracle-cache-dir",
        default=None,
        help="precomputed oracle answers; stale answers fall back to live ClickHouse",
    )
    p.add_argument(
        "--write-oracle-cache",
        default=None,
        metavar="DIR",
        help="with --oracle-only, save all live answers and version metadata to a new DIR",
    )
    p.add_argument("--out", default=None, help="write structured JSON report to PATH")
    p.add_argument(
        "--timeout",
        type=float,
        default=60.0,
        help="per-query timeout in seconds (default: 60)",
    )
    p.add_argument(
        "--load-timeout",
        type=float,
        default=None,
        help="dataset load timeout in seconds (default: 300; 3600 for 10m/100m)",
    )
    p.add_argument(
        "--oracle-only",
        action="store_true",
        help="run queries against the oracle only (self-check mode)",
    )
    p.add_argument(
        "--create-sql",
        default=DEFAULT_CREATE_SQL,
        help=f"ClickBench schema file (default: {DEFAULT_CREATE_SQL})",
    )
    p.add_argument(
        "--queries-sql",
        default=DEFAULT_QUERIES_SQL,
        help=f"ClickBench queries file (default: {DEFAULT_QUERIES_SQL})",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    args.data_dir = os.path.expanduser(args.data_dir)
    if args.reuse_sut_dir:
        args.reuse_sut_dir = os.path.expanduser(args.reuse_sut_dir)
    if args.oracle_state_dir:
        args.oracle_state_dir = os.path.expanduser(args.oracle_state_dir)
    if args.oracle_cache_dir:
        args.oracle_cache_dir = os.path.expanduser(args.oracle_cache_dir)
    if args.write_oracle_cache:
        args.write_oracle_cache = os.path.abspath(os.path.expanduser(args.write_oracle_cache))
        if not args.oracle_only or args.oracle_cache_dir or args.queries != "all":
            print(
                "error: --write-oracle-cache requires --oracle-only and --queries all "
                "without --oracle-cache-dir",
                file=sys.stderr,
            )
            return 2
        if os.path.lexists(args.write_oracle_cache):
            print(f"error: oracle cache destination already exists: {args.write_oracle_cache}", file=sys.stderr)
            return 2
    if args.trace_dir:
        args.trace_dir = os.path.expanduser(args.trace_dir)
        args.trace = True
    try:
        sut_args = shlex.split(args.sut_args or "")
    except ValueError as exc:
        print(f"error: invalid --sut-args: {exc}", file=sys.stderr)
        return 2

    if not os.path.isfile(args.oracle) or not os.access(args.oracle, os.X_OK):
        print(f"error: oracle binary not executable: {args.oracle}", file=sys.stderr)
        return 2
    if not args.oracle_only and (
        not os.path.isfile(args.sut) or not os.access(args.sut, os.X_OK)
    ):
        print(f"error: SUT binary not executable: {args.sut}", file=sys.stderr)
        return 2
    if not os.path.isfile(args.create_sql):
        print(f"error: create.sql not found: {args.create_sql}", file=sys.stderr)
        return 2
    if not os.path.isfile(args.queries_sql):
        print(f"error: queries.sql not found: {args.queries_sql}", file=sys.stderr)
        return 2

    with open(args.create_sql, "r", encoding="utf-8") as fh:
        create_sql_text = fh.read()
    schema_pairs = parse_schema_columns(create_sql_text)
    schema_cols = [name for name, _ in schema_pairs]

    all_queries = load_queries(args.queries_sql)
    if len(all_queries) == 0:
        print(f"error: no queries found in {args.queries_sql}", file=sys.stderr)
        return 2
    try:
        selected = select_queries(all_queries, args.queries)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    ext = "tsv" if args.format == "tsv" else "parquet"
    data_files: list[str] = []
    if args.scale == "1m" and args.format == "parquet":
        # The official ClickBench 1M-row Parquet partition is `hits_0.parquet`
        # (the generated 10k/100k files are derived from it). Prefer it, with a
        # generated `hits_1m.parquet` accepted as a fallback.
        candidates = [
            os.path.join(args.data_dir, "hits_0.parquet"),
            os.path.join(args.data_dir, "hits_1m.parquet"),
        ]
        data_file = next(
            (p for p in candidates if os.path.isfile(p) and os.path.getsize(p) > 0),
            candidates[0],
        )
        if os.path.isfile(data_file):
            data_files = [data_file]
    elif args.scale == "10m" and args.format == "parquet":
        # hits_0.parquet .. hits_9.parquet (single-digit `?` glob works for both
        # ClickHouse and BloodHouse glob implementations).
        data_file = os.path.join(args.data_dir, "hits_?.parquet")
        data_files = sorted(
            p for p in glob.glob(data_file) if os.path.isfile(p) and os.path.getsize(p) > 0
        )
    elif args.scale == "100m" and args.format == "parquet":
        data_file = os.path.join(args.data_dir, "hits_*.parquet")
        data_files = sorted(
            p for p in glob.glob(data_file) if os.path.isfile(p) and os.path.getsize(p) > 0
        )
    else:
        data_file = os.path.join(args.data_dir, f"hits_{args.scale}.{ext}")
        if os.path.isfile(data_file) and os.path.getsize(data_file) > 0:
            data_files = [data_file]
    if not data_files:
        print(
            f"error: dataset not found: {data_file}\n"
            f"       run oracle/clickbench/fetch_clickbench.sh --data-dir {args.data_dir}",
            file=sys.stderr,
        )
        return 2
    format_name = "TabSeparated" if args.format == "tsv" else "Parquet"
    expected_rows = SCALE_ROWS[args.scale]
    if args.load_timeout is not None:
        load_timeout = args.load_timeout
    elif args.scale in ("10m", "100m"):
        load_timeout = max(args.timeout, 3600.0)
    else:
        load_timeout = max(args.timeout, 300.0)

    oracle_cache: dict[int, dict[str, Any]] = {}
    oracle_cache_meta: dict[str, Any] = {}
    oracle_cache_summary: str | None = None
    cache_version_info: dict[str, Any] = {}
    try:
        oracle_version = get_oracle_version(args.oracle, args.timeout)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    if args.oracle_cache_dir:
        if not os.path.isdir(args.oracle_cache_dir):
            print(
                f"error: oracle cache dir not found: {args.oracle_cache_dir}",
                file=sys.stderr,
            )
            return 2
        try:
            oracle_cache, oracle_cache_meta, oracle_cache_summary = load_oracle_cache(
                args.oracle_cache_dir, args.scale
            )
        except ValueError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        print(
            f"Loaded oracle cache: {len(oracle_cache)} queries from "
            f"{args.oracle_cache_dir}"
            + (f" (summary: {os.path.basename(oracle_cache_summary)})" if oracle_cache_summary else "")
        )
        cached_scale = oracle_cache_meta.get("scale")
        if isinstance(cached_scale, str) and cached_scale != args.scale:
            print(
                f"error: oracle cache {args.oracle_cache_dir} is for scale "
                f"{cached_scale!r}, not {args.scale!r}",
                file=sys.stderr,
            )
            return 2
        cache_version_info = oracle_cache_version_info(
            args.oracle_cache_dir, oracle_cache_meta, oracle_version
        )
        if cache_version_info["oracle_cache_stale"]:
            print("Using live ClickHouse answers instead of the stale cache", file=sys.stderr)
            oracle_cache.clear()

    tmp_root = tempfile.mkdtemp(prefix="clickbench_run_")
    oracle_state = args.oracle_state_dir or os.path.join(tmp_root, "oracle_state")
    sut_state = args.reuse_sut_dir or os.path.join(tmp_root, "sut_state")
    if args.trace_dir:
        trace_dir = args.trace_dir
        os.makedirs(trace_dir, exist_ok=True)
    else:
        trace_dir = os.path.join(tmp_root, "traces")
        if args.trace:
            os.makedirs(trace_dir, exist_ok=True)

    report: dict[str, Any] = {
        "scale": args.scale,
        "format": args.format,
        "sut": args.sut,
        "oracle": args.oracle,
        "oracle_version": oracle_version,
        **cache_version_info,
        "data_file": data_file,
        "data_files": data_files,
        "create_sql": args.create_sql,
        "queries_sql": args.queries_sql,
        "sut_args": sut_args,
        "reuse_sut_dir": args.reuse_sut_dir,
        "oracle_state_dir": args.oracle_state_dir,
        "oracle_cache_dir": args.oracle_cache_dir,
        "oracle_only": bool(args.oracle_only),
        "trace_enabled": bool(args.trace),
        "timeout_seconds": args.timeout,
        "load_timeout_seconds": load_timeout,
        "oracle_cache": {
            "dir": args.oracle_cache_dir,
            "summary": oracle_cache_summary,
            "queries_available": sorted(oracle_cache.keys()),
            "meta": oracle_cache_meta,
        }
        if args.oracle_cache_dir
        else None,
        "load": {},
        "summary": {},
        "timings": {},
        "results": [],
    }

    oracle_load_attempted = False
    oracle_load_status: dict[str, Any] | None = None

    def ensure_oracle_state() -> dict[str, Any]:
        nonlocal oracle_load_attempted, oracle_load_status
        if oracle_load_attempted:
            return oracle_load_status or {
                "status": "error",
                "detail": "oracle state unavailable",
            }
        oracle_load_attempted = True
        if args.oracle_state_dir:
            rows = probe_table_rows(args.oracle, oracle_state, args.timeout)
            if rows is not None and (expected_rows is None or rows == expected_rows):
                oracle_load_status = {
                    "status": "ok",
                    "reused": True,
                    "row_count": rows,
                    "expected_rows": expected_rows,
                    "ingest_ms": None,
                    "ingest_peak_rss_kb": 0,
                }
                report["load"]["oracle"] = oracle_load_status
                print(f"Oracle state reused from {oracle_state}: rows={rows}")
                return oracle_load_status
        print(
            f"Loading {os.path.basename(data_file)} ({args.format}) into "
            f"oracle state..."
        )
        res = load_dataset(
            args.oracle,
            oracle_state,
            args.create_sql,
            create_sql_text,
            data_file,
            format_name,
            expected_rows,
            args.timeout,
            extra_args=None,
            load_timeout=load_timeout,
        )
        oracle_load_status = res
        report["load"]["oracle"] = res
        if res["status"] == "ok":
            print(
                f"Oracle load ok: ingest={res.get('ingest_ms')}ms "
                f"peak_rss={round(res.get('ingest_peak_rss_kb', 0) / 1024.0, 1)}MiB "
                f"rows={res.get('row_count')}"
                + (" (reused)" if res.get("reused") else "")
            )
        return res

    results: list[dict[str, Any]] = []
    cache_answers: dict[int, str] = {}
    try:
        if not oracle_cache:
            oracle_load = ensure_oracle_state()
            if oracle_load["status"] != "ok":
                print(
                    f"error: oracle load failed ({oracle_load.get('stage')}): "
                    f"{oracle_load.get('detail', '')[:500]}",
                    file=sys.stderr,
                )
                report["summary"] = {
                    "total": len(selected),
                    "passed": 0,
                    "failed": 0,
                    "errors": len(selected),
                    "timeouts": 0,
                    "verdicts": {},
                }
                if args.out:
                    _write_report(args.out, report)
                return 1

        if not args.oracle_only:
            sut_load: dict[str, Any] | None = None
            if args.reuse_sut_dir:
                rows = probe_table_rows(args.sut, sut_state, args.timeout, sut_args)
                if rows is not None and (expected_rows is None or rows == expected_rows):
                    sut_load = {
                        "status": "ok",
                        "reused": True,
                        "row_count": rows,
                        "expected_rows": expected_rows,
                        "ingest_ms": None,
                        "ingest_peak_rss_kb": 0,
                    }
                    print(f"SUT state reused from {sut_state}: rows={rows}")
            if sut_load is None:
                print(
                    f"Loading {os.path.basename(data_file)} ({args.format}) into "
                    f"SUT state..."
                )
                sut_load = load_dataset(
                    args.sut,
                    sut_state,
                    args.create_sql,
                    create_sql_text,
                    data_file,
                    format_name,
                    expected_rows,
                    args.timeout,
                    extra_args=sut_args,
                    load_timeout=load_timeout,
                )
            report["load"]["sut"] = sut_load
            if sut_load["status"] == "ok":
                if sut_load.get("reused"):
                    print(
                        f"SUT load ok: reused rows={sut_load.get('row_count')}"
                    )
                else:
                    print(
                        f"SUT load ok: ingest={sut_load.get('ingest_ms')}ms "
                        f"peak_rss={round(sut_load.get('ingest_peak_rss_kb', 0) / 1024.0, 1)}MiB "
                        f"rows={sut_load.get('row_count')}"
                    )
            if sut_load["status"] != "ok":
                print(
                    f"error: SUT load failed ({sut_load.get('stage')}): "
                    f"{sut_load.get('detail', '')[:500]}",
                    file=sys.stderr,
                )
                report["summary"] = {
                    "total": len(selected),
                    "passed": 0,
                    "failed": 0,
                    "errors": len(selected),
                    "timeouts": 0,
                    "verdicts": {},
                }
                if args.out:
                    _write_report(args.out, report)
                return 1

        print(
            f"Running {len(selected)} ClickBench queries "
            f"({'oracle-only' if args.oracle_only else 'differential'})..."
        )
        for idx, sql in selected:
            qid = f"Q{idx}"
            entry: dict[str, Any] = {
                "id": qid,
                "query_index": idx,
                "sql": sql,
                "status": "fail",
                "verdict": "mismatch",
                "sut_ms": None,
                "oracle_ms": None,
                "sut_peak_rss_mib": None,
                "oracle_peak_rss_mib": None,
                "oracle_cached": False,
                "diff": None,
            }

            oracle_cached = False
            if idx in oracle_cache:
                oracle_res = oracle_result_from_cache(oracle_cache[idx])
                oracle_cached = True
            else:
                ostatus = ensure_oracle_state()
                if ostatus.get("status") != "ok":
                    oracle_res = {
                        "status": "error",
                        "ms": None,
                        "returncode": None,
                        "stdout": "",
                        "stderr": ostatus.get("detail", "oracle state unavailable"),
                    }
                else:
                    oracle_res = execute_query(args.oracle, oracle_state, sql, args.timeout)

            entry["oracle_ms"] = oracle_res.get("ms")
            entry["oracle_cached"] = oracle_cached
            if oracle_res.get("cold_ms") is not None:
                entry["oracle_cold_ms"] = oracle_res.get("cold_ms")
            if oracle_res.get("warm_ms") is not None:
                entry["oracle_warm_ms"] = oracle_res.get("warm_ms")
            if oracle_res.get("peak_rss_mib") is not None:
                entry["oracle_peak_rss_mib"] = oracle_res.get("peak_rss_mib")
            elif oracle_res.get("peak_rss_kb"):
                entry["oracle_peak_rss_mib"] = round(
                    oracle_res["peak_rss_kb"] / 1024.0, 3
                )
            entry["oracle"] = {
                "status": oracle_res.get("status"),
                "returncode": oracle_res.get("returncode"),
                "rows": len(parse_output(oracle_res.get("stdout", ""))),
                "stderr": oracle_res.get("stderr", "")[:500],
                "cached": oracle_cached,
            }
            if args.oracle_only:
                if oracle_res["status"] == "ok":
                    entry["status"] = "pass"
                    entry["verdict"] = "oracle_only"
                    if args.write_oracle_cache:
                        cache_answers[idx] = oracle_res["stdout"]
                elif oracle_res["status"] == "timeout":
                    entry["status"] = "timeout"
                    entry["verdict"] = "timeout"
                else:
                    entry["status"] = "error"
                    entry["verdict"] = "error"
                entry["oracle"]["stdout"] = oracle_res.get("stdout", "")[:2000]
                results.append(entry)
                print(
                    f"{qid} {entry['status']} ({entry['verdict']}) "
                    f"oracle={entry['oracle_ms']}ms"
                    + (" [cached]" if oracle_cached else "")
                )
                continue

            trace_path = (
                os.path.join(trace_dir, f"{qid}.json") if args.trace else None
            )
            sut_res = execute_query(
                args.sut,
                sut_state,
                sql,
                args.timeout,
                trace_path=trace_path,
                extra_args=sut_args,
            )
            entry["sut_ms"] = sut_res.get("ms")
            if sut_res.get("peak_rss_kb") is not None:
                entry["sut_peak_rss_mib"] = round(
                    sut_res["peak_rss_kb"] / 1024.0, 3
                )
            entry["sut"] = {
                "status": sut_res.get("status"),
                "returncode": sut_res.get("returncode"),
                "rows": len(parse_output(sut_res.get("stdout", ""))),
                "stderr": sut_res.get("stderr", "")[:500],
            }
            if args.trace:
                entry["trace"] = sut_res.get("trace")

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
                cmp_res = compare_outputs(
                    sql,
                    sut_res.get("stdout", ""),
                    oracle_res.get("stdout", ""),
                    schema_cols,
                )
                if not cmp_res["matched"]:
                    bounded = verify_with_bounded_order_window(
                        sql,
                        sut_res.get("stdout", ""),
                        oracle_res.get("stdout", ""),
                        schema_cols,
                        oracle_bin=args.oracle,
                        sut_bin=args.sut,
                        oracle_state=oracle_state,
                        sut_state=sut_state,
                        ensure_oracle_state=ensure_oracle_state,
                        timeout=args.timeout,
                        sut_args=sut_args,
                    )
                    if bounded is not None:
                        cmp_res = bounded
                if not cmp_res["matched"]:
                    full_sql = strip_limit_offset(sql)
                    if full_sql is not None and full_sql != sql:
                        ostatus = ensure_oracle_state()
                        if ostatus.get("status") == "ok":
                            with tempfile.TemporaryDirectory(prefix="clickbench_full_") as full_dir:
                                sut_full_path = os.path.join(full_dir, "sut_full.tsv")
                                oracle_full_path = os.path.join(full_dir, "oracle_full.tsv")
                                oracle_full = execute_query_to_file(
                                    args.oracle,
                                    oracle_state,
                                    full_sql,
                                    args.timeout,
                                    oracle_full_path,
                                )
                                sut_full = execute_query_to_file(
                                    args.sut,
                                    sut_state,
                                    full_sql,
                                    args.timeout,
                                    sut_full_path,
                                    extra_args=sut_args,
                                )
                                if (
                                    oracle_full["status"] == "ok"
                                    and sut_full["status"] == "ok"
                                ):
                                    verdict = verify_with_full_results_streamed(
                                        sql,
                                        sut_res.get("stdout", ""),
                                        oracle_res.get("stdout", ""),
                                        sut_full_path,
                                        oracle_full_path,
                                        full_dir,
                                        schema_cols,
                                    )
                                    if verdict is not None:
                                        cmp_res = {
                                            "matched": True,
                                            "verdict": verdict,
                                            "diff": None,
                                        }
                entry["status"] = "pass" if cmp_res["matched"] else "fail"
                entry["verdict"] = cmp_res["verdict"]
                entry["diff"] = cmp_res.get("diff")
                if "sut_rows" in cmp_res:
                    entry["sut_rows"] = cmp_res["sut_rows"]
                    entry["oracle_rows"] = cmp_res["oracle_rows"]

            results.append(entry)
            rss_str = (
                f" sut_rss={entry['sut_peak_rss_mib']}MiB"
                if entry.get("sut_peak_rss_mib") is not None
                else ""
            )
            print(
                f"{qid} {entry['status']} ({entry['verdict']}) "
                f"sut={entry['sut_ms']}ms oracle={entry['oracle_ms']}ms{rss_str}"
                + (" [oracle cached]" if oracle_cached else "")
            )
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)

    report["results"] = results
    report["timings"] = summarize_timings(results)

    verdict_counts: Counter[str] = Counter()
    passed = failed = errors = timeouts = 0
    for r in results:
        verdict_counts[r["verdict"]] += 1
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
        "verdicts": dict(sorted(verdict_counts.items())),
    }

    if args.out:
        _write_report(args.out, report)

    if args.write_oracle_cache and passed == len(selected) and selected:
        try:
            write_oracle_cache(args.write_oracle_cache, report, cache_answers)
        except OSError as exc:
            print(f"error: could not save oracle answers: {exc}", file=sys.stderr)
            return 1

    vc = report["summary"]["verdicts"]
    vc_str = ", ".join(f"{k}={v}" for k, v in vc.items())
    if args.oracle_only:
        print(
            f"Summary: {passed}/{len(results)} oracle queries ok"
            + (f" ({vc_str})" if vc_str else "")
        )
    else:
        print(
            f"Summary: {passed}/{len(results)} pass, {failed} fail, "
            f"{errors} error, {timeouts} timeout"
            + (f" ({vc_str})" if vc_str else "")
        )
    return 0 if passed == len(results) and len(results) > 0 else 1


def write_oracle_cache(path: str, report: dict[str, Any], answers: dict[int, str]) -> None:
    parent = os.path.dirname(path)
    os.makedirs(parent, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".oracle-cache-", dir=parent) as staging:
        cache = os.path.join(staging, "cache")
        os.mkdir(cache)
        for idx, answer in answers.items():
            with open(os.path.join(cache, f"q{idx:02d}.tsv"), "w", encoding="utf-8", newline="") as fh:
                fh.write(answer)
        _write_report(
            os.path.join(cache, f"oracle_{report['scale']}_summary.json"),
            {
                "scale": report["scale"],
                "oracle_version": report["oracle_version"],
                "queries": [
                    {
                        "query_index": result["query_index"],
                        "ms": result["oracle_ms"],
                        "peak_rss_mib": result["oracle_peak_rss_mib"],
                    }
                    for result in report["results"]
                ],
            },
        )
        os.rename(cache, path)


def _write_report(path: str, report: dict[str, Any]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2, sort_keys=False)
        fh.write("\n")


if __name__ == "__main__":
    raise SystemExit(main())
