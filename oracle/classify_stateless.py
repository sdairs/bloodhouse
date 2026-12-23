#!/usr/bin/env python3
"""Classify ClickHouse stateless SQL tests for BloodHouse V1 single-node scope.

Scans a ClickHouse ``tests/queries/0_stateless`` directory (pure Python stdlib),
skips tests that require out-of-scope ClickHouse features, and writes:

* ``in_scope_v1.txt`` - sorted relative filenames of selected in-scope tests.
* ``classification_summary.json`` - scan/selection counts and skip breakdown.

With ``--v2``, uses the expanded Phase 2 Wave 4A allowlist (time extraction /
truncation, regex replacement, TRUNCATE, OPTIMIZE ... DEDUPLICATE, NULLS
FIRST/LAST, CREATE OR REPLACE TABLE) and writes ``in_scope_v2.txt`` while
leaving ``in_scope_v1.txt`` untouched.

Optionally verifies the selected tests against the stock ClickHouse oracle
(``clickhouse local``) to confirm they pass cleanly in single-node mode.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import subprocess
import sys
import tempfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_TESTS_DIR = "/home/al/ClickHouse/tests/queries/0_stateless"
DEFAULT_ORACLE = os.path.join(SCRIPT_DIR, "bin", "clickhouse")
DEFAULT_MAX_IN_SCOPE = 500

# ---------------------------------------------------------------------------
# SQL normalization helpers
# ---------------------------------------------------------------------------

def strip_comments_strings(sql: str) -> str:
    """Remove comments and blank string literals while preserving structure.

    Single-quoted strings become ``'S'``. Backtick-quoted identifiers are kept
    (their contents cannot hide SQL keywords). Double-quoted identifiers are
    preserved because ClickHouse uses them for identifiers.
    """
    out = []
    i = 0
    n = len(sql)
    while i < n:
        c = sql[i]
        if c == "-" and i + 1 < n and sql[i + 1] == "-":
            j = sql.find("\n", i)
            if j == -1:
                break
            out.append("\n")
            i = j + 1
        elif c == "/" and i + 1 < n and sql[i + 1] == "*":
            j = sql.find("*/", i + 2)
            i = n if j == -1 else j + 2
            out.append(" ")
        elif c == "'":
            i += 1
            while i < n:
                if sql[i] == "\\":
                    i += 2
                elif sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                    else:
                        i += 1
                        break
                else:
                    i += 1
            out.append("'S'")
        elif c == "`":
            j = sql.find("`", i + 1)
            if j == -1:
                out.append(sql[i:])
                break
            out.append(sql[i : j + 1])
            i = j + 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def skip_paren(sql: str, open_idx: int) -> int:
    depth = 0
    i = open_idx
    n = len(sql)
    while i < n:
        if sql[i] == "(":
            depth += 1
        elif sql[i] == ")":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return n


CREATE_RE = re.compile(
    r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMPORARY\s+)?TABLE\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?(?:[A-Za-z_]\w*\s*\.\s*)?[A-Za-z_]\w*\s*\(",
    re.I,
)
INSERT_RE = re.compile(
    r"\bINSERT\s+INTO\s+(?:TABLE\s+)?(?:[A-Za-z_]\w*\s*\.\s*)?[A-Za-z_]\w*\s*\(",
    re.I,
)


def remove_schema_lists(sql: str) -> str:
    """Blank CREATE TABLE schemas and INSERT column lists.

    This prevents table/column names from being mistaken for function calls
    when extracting ``name(`` tokens.
    """
    for pat in (CREATE_RE, INSERT_RE):
        while True:
            m = pat.search(sql)
            if not m:
                break
            open_idx = m.end() - 1
            end = skip_paren(sql, open_idx)
            sql = sql[:open_idx] + " " + sql[end:]
    return sql


# ---------------------------------------------------------------------------
# Classification patterns
# ---------------------------------------------------------------------------

DIST_PAT = re.compile(
    r"https?://|s3://|\bON\s+CLUSTER\b"
    r"|\b(?:remote|cluster|clusterAllReplicas|url|s3|s3cluster|hdfs|kafka|mysql|"
    r"postgresql|iceberg|deltaLake|dictionary|dictGet|dictHas|dictGetString|"
    r"dictIsIn)\s*\("
    r"|\bENGINE\s*=\s*(?:Distributed|Replicated\w*|Dictionary|URL|S3|HDFS|Kafka|"
    r"MySQL|PostgreSQL|Iceberg|DeltaLake)\b"
    r"|\bsystem\s*\.\s*(?:clusters|zookeeper|replicas|distributed_ddl_queue|macros)\b"
    r"|\b(?:remote_servers|zookeeper|replicated_merge_tree|distributed_ddl)\b",
    re.I,
)

MUTATION_PAT = re.compile(
    r"\bALTER\s+TABLE\b|\bDELETE\s+FROM\b|\bTRUNCATE\s+TABLE\b|"
    r"(?:^|;)\s*UPDATE\s+\w",
    re.I,
)
# V2 allows single-node TRUNCATE (TABLE optional); other mutations stay skipped.
MUTATION_PAT_V2 = re.compile(
    r"\bALTER\s+TABLE\b|\bDELETE\s+FROM\b|"
    r"(?:^|;)\s*UPDATE\s+\w",
    re.I,
)

_DDL_PATTERN = (
    r"\b(VIEW|WINDOW|JOIN|UNION|EXCHANGE\s+TABLES|RENAME\s+TABLE|EXPLAIN|"
    r"GRANT|ATTACH|DETACH|QUOTA|PRIVILEGES|MATERIALIZED|EPHEMERAL)\b"
    r"|\bPARTITION\s+BY\b|\bWITH\b|\bSYSTEM\s"
    r"|\bCREATE\s+(FUNCTION|USER|DATABASE|DICTIONARY)\b"
    r"|\bDROP\s+DATABASE\b"
    r"|\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMPORARY\s+)?TABLE\b[^;]*\bAS\b"
    r"|\b(USE|SET)\s+\w|\bTEMPORARY\s+TABLE\b"
    r"|\bSHOW\s+(?!CREATE\s+(?:TABLE\b|[A-Za-z_]\w*\s*;)|TABLES\b)"
)
DDL_PAT = re.compile(_DDL_PATTERN, re.I)
# V2 allows CREATE OR REPLACE TABLE ... AS (the Phase 2 Wave 4A addition);
# plain CREATE TABLE ... AS stays out of scope.
DDL_PAT_V2 = re.compile(
    _DDL_PATTERN.replace(
        r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMPORARY\s+)?TABLE\b[^;]*\bAS\b",
        r"\bCREATE\s+(?:TEMPORARY\s+)?TABLE\b[^;]*\bAS\b",
    ),
    re.I,
)

TYPE_PAT = re.compile(
    r"\b(Variant|Dynamic|JSON|LowCardinality|FixedString|Decimal|Decimal32|"
    r"Decimal64|Decimal128|Decimal256|UUID|IPv4|IPv6|Enum\d*|DateTime64|Int128|"
    r"Int256|UInt128|UInt256|AggregateFunction|SimpleAggregateFunction|Geo|Point|"
    r"Ring|BFloat16|BFloat32|Float16)\b"
    r"|\b(Arrays?|Map|Tuple|Nested)\s*\(",
    re.I,
)

ENGINE_PAT = re.compile(r"\bENGINE\s*=\s*([A-Za-z_][A-Za-z0-9_]*)", re.I)

NONV1_PATS = [
    ("settings", re.compile(r"\bSETTINGS\b", re.I)),
    ("prewhere", re.compile(r"\bPREWHERE\b", re.I)),
    ("sample", re.compile(r"\bSAMPLE\b", re.I)),
    ("using", re.compile(r"\bUSING\b", re.I)),
    ("intersect", re.compile(r"\bINTERSECT\b", re.I)),
    ("except", re.compile(r"\bEXCEPT\b", re.I)),
    ("grouping_sets", re.compile(r"\bGROUPING\s+SETS\b", re.I)),
    ("rollup_cube_totals", re.compile(r"\bWITH\s+(ROLLUP|CUBE|TOTALS)\b", re.I)),
    ("limit_by", re.compile(r"\bLIMIT\s+\d+\s+BY\b", re.I)),
    ("partition_clause", re.compile(r"\bPARTITION\s+\w", re.I)),
    ("ttl", re.compile(r"\bTTL\b", re.I)),
    ("codec", re.compile(r"\bCODEC\s*\(", re.I)),
    ("ilike", re.compile(r"\b(ILIKE|RLIKE|REGEXP)\b", re.I)),
    ("collate", re.compile(r"\bCOLLATE\b", re.I)),
    ("respect_nulls", re.compile(r"\bRESPECT\s+NULLS\b", re.I)),
    ("group_by_all", re.compile(r"\bGROUP\s+BY\s+ALL\b", re.I)),
    ("exists_subquery", re.compile(r"\bEXISTS\s*\(", re.I)),
]

FORMAT_PAT = re.compile(r"\bFORMAT\s+([A-Za-z_][A-Za-z0-9_]*)", re.I)
ALLOWED_FORMATS = {
    "tabseparated",
    "tsv",
    "tabseparatedwithnames",
    "tsvwithnames",
    "csv",
    "jsoneachrow",
    "rowbinary",
    "null",
}

ALLOWED_FUNCS = {
    x.lower()
    for x in """
    plus minus multiply divide intDiv modulo negate abs equals notEquals less
    lessOrEquals greater greaterOrEquals and or not xor
    if multiIf coalesce ifNull nullIf isNull isNotNull assumeNotNull toNullable
    toUInt8 toUInt16 toUInt32 toUInt64 toInt8 toInt16 toInt32 toInt64
    toFloat32 toFloat64
    toString toDate toDateTime toYear toMonth toDayOfMonth
    length empty notEmpty lower upper concat substring substr startsWith endsWith
    position like notLike repeat reverse trimBoth
    cityHash64 CAST numbers tuple
    count sum avg min max any anyLast uniqExact countIf sumIf avgIf minIf maxIf
    bitAnd bitOr bitXor bitNot shiftLeft shiftRight
    mid lcase ucase mod locate trim year month day char_length character_length
    octet_length
    """.split()
}
ALLOWED_FUNC_RE = re.compile(
    r"^to(uint|int|float)(8|16|32|64)(orzero|ornull|ordefault)?$"
)

# Phase 2 Wave 4A additions (used only with --v2).
V2_EXTRA_FUNCS = {
    x.lower()
    for x in """
    extract dateTrunc DATE_TRUNC date_trunc
    toStartOfHour toStartOfMinute toStartOfSecond toStartOfInterval
    toStartOfDay toStartOfWeek toStartOfMonth toStartOfQuarter toStartOfYear
    toStartOfFiveMinute toStartOfTenMinutes toStartOfFifteenMinutes
    toHour toMinute toSecond toQuarter toDayOfWeek toDayOfYear
    replaceRegexpAll REGEXP_REPLACE replaceRegexpOne match
    """.split()
}
V2_ALLOWED_FUNCS = ALLOWED_FUNCS | V2_EXTRA_FUNCS
V2_FUNC_RE = re.compile(r"^tostartof[a-z0-9]*$")

ALLOWED_SYSTABLES = {"one", "numbers", "tables", "parts"}

STRUCTURAL = {
    x.lower()
    for x in """
    select from where in and or not as on having limit values create table drop
    insert into order by group engine default primary key partition settings
    format temporary if exists database use set union join with array explain
    optimize final prewhere sample offset desc asc nulls first last between case
    when then else end distinct all any some exists cast tuple nullable is like
    ilike regexp unique
    """.split()
}

OUT_OF_SCOPE_TAGS = {
    "stateful",
    "distributed",
    "shard",
    "zookeeper",
    "replica",
    "long",
}

# Map auxiliary/out-of-scope skip reasons to stable names.  Reasons named in the
# task brief are kept verbatim; runner/template/selection reasons are explicit.
SKIP_REASON_ORDER = [
    "missing_reference",
    "shell_test",
    "template",
    "runner_directive",
    "binary_content",
    "distributed_env",
    "mutation",
    "ddl_out_of_scope",
    "type_out_of_scope",
    "engine_out_of_scope",
    "non_v1_syntax",
    "non_deterministic",
    "unsupported_table",
    "unsupported_fn",
    "selection_cap",
]

# ---------------------------------------------------------------------------
# Core classifier
# ---------------------------------------------------------------------------

def has_top_level_cross_join(sql: str) -> bool:
    """Detect comma-separated table lists in top-level FROM clauses."""
    i = 0
    n = len(sql)
    lower = sql.lower()
    while i < n:
        m = re.search(r"\bfrom\b", lower[i:])
        if not m:
            return False
        start = i + m.end()
        depth = 0
        j = start
        while j < n:
            c = sql[j]
            if c == "(":
                depth += 1
            elif c == ")":
                if depth == 0:
                    break
                depth -= 1
            elif depth == 0:
                if c == ",":
                    return True
                if c == ";":
                    break
                if re.match(
                    r"\b(where|group|having|order|limit|offset|format|settings|"
                    r"union|intersect|except|prewhere|final|sample|into)\b",
                    lower[j:],
                ):
                    break
            j += 1
        i = j
    return False


def classify_test(
    path: str, reference_index: set[str], v2: bool = False
) -> str | None:
    """Return a skip reason for *path*, or None when the test is in scope.

    When *v2* is true, applies the expanded Phase 2 Wave 4A allowlist:
    ``extract``, ``dateTrunc``/``DATE_TRUNC``, ``toStartOf*``, ``toHour`` /
    ``toMinute`` / ``toSecond`` / ``toQuarter`` / ``toDayOfWeek`` /
    ``toDayOfYear``, ``replaceRegexpAll`` / ``REGEXP_REPLACE``,
    ``replaceRegexpOne``, ``match``, ``TRUNCATE``, ``OPTIMIZE ... DEDUPLICATE``,
    ``NULLS FIRST`` / ``NULLS LAST``, and ``CREATE OR REPLACE TABLE``.
    """
    name = os.path.basename(path)
    base = name[:-4]

    try:
        raw = open(path, errors="replace").read()
    except OSError:
        return "missing_reference"

    if base not in reference_index:
        return "missing_reference"
    if os.path.exists(os.path.join(os.path.dirname(path), base + ".sh")):
        return "shell_test"
    if os.path.exists(os.path.join(os.path.dirname(path), base + ".sql.j2")):
        return "template"
    if "\x00" in raw:
        return "binary_content"
    if "{{" in raw or "{CLICKHOUSE_" in raw or "{database}" in raw:
        return "template"
    if re.search(r"--[ \t]*\{", raw):
        return "runner_directive"

    tags_line = re.search(r"^--\s*Tags?:\s*(.+)$", raw, re.M | re.I)
    tags = (
        {t.strip().lower() for t in tags_line.group(1).split(",")}
        if tags_line
        else set()
    )
    if tags & OUT_OF_SCOPE_TAGS:
        return "distributed_env"

    sql = strip_comments_strings(raw)

    if DIST_PAT.search(sql):
        return "distributed_env"
    mut_pat = MUTATION_PAT_V2 if v2 else MUTATION_PAT
    if mut_pat.search(sql):
        return "mutation"
    ddl_pat = DDL_PAT_V2 if v2 else DDL_PAT
    if ddl_pat.search(sql):
        return "ddl_out_of_scope"
    if TYPE_PAT.search(sql):
        return "type_out_of_scope"
    if "[" in sql or "]" in sql:
        return "type_out_of_scope"

    for m in ENGINE_PAT.finditer(sql):
        if m.group(1).lower() not in ("mergetree", "memory", "null"):
            return "engine_out_of_scope"

    for _key, pat in NONV1_PATS:
        if pat.search(sql):
            return "non_v1_syntax"

    if re.search(r"\bFINAL\b", sql, re.I):
        # FINAL is allowed only as `OPTIMIZE TABLE ... FINAL`.
        sql2 = re.sub(
            r"\bOPTIMIZE\s+TABLE\b[^;]*\bFINAL\b", "", sql, flags=re.I | re.S
        )
        if re.search(r"\bFINAL\b", sql2, re.I):
            return "non_v1_syntax"

    for m in FORMAT_PAT.finditer(sql):
        if m.group(1).lower() not in ALLOWED_FORMATS:
            return "non_v1_syntax"

    # Non-deterministic or huge-row patterns.
    if re.search(r"\bnumbers\s*\(\s*\d{7,}", sql, re.I):
        return "non_deterministic"
    if re.search(r"\b(rand|sleep)\s*\(", sql, re.I):
        return "non_deterministic"

    # External files, input/output redirection, or stateful `test` database.
    if re.search(
        r"\b(INFILE|OUTFILE)\b|\bfile\s*\(|\bFROM\s+'S'|\bFROM\s+test\.",
        sql,
        re.I,
    ):
        return "non_v1_syntax"

    if has_top_level_cross_join(sql):
        return "ddl_out_of_scope"

    for m in re.finditer(r"\bsystem\s*\.\s*([A-Za-z_]\w*)", sql, re.I):
        if m.group(1).lower() not in ALLOWED_SYSTABLES:
            return "unsupported_table"

    # Function extraction after blanking schema/insert column lists.
    func_sql = remove_schema_lists(sql)
    allowed_funcs = V2_ALLOWED_FUNCS if v2 else ALLOWED_FUNCS
    for m in re.finditer(r"([A-Za-z_][A-Za-z0-9_]*)\s*\(", func_sql):
        fn = m.group(1)
        low = fn.lower()
        if low in STRUCTURAL or low in ("mergetree", "memory", "null"):
            continue
        if low in allowed_funcs:
            continue
        if ALLOWED_FUNC_RE.match(low):
            continue
        if v2 and V2_FUNC_RE.match(low):
            continue
        return "unsupported_fn"

    return None


# ---------------------------------------------------------------------------
# Optional oracle verification
# ---------------------------------------------------------------------------

def _run_oracle_test(
    test_name: str,
    tests_dir: str,
    oracle_bin: str,
    timeout: float,
    strict: bool,
) -> dict:
    base = test_name[:-4] if test_name.endswith(".sql") else test_name
    sql_path = os.path.join(tests_dir, test_name)
    ref_path = os.path.join(tests_dir, base + ".reference")
    try:
        sql_bytes = open(sql_path, "rb").read()
        ref_bytes = open(ref_path, "rb").read()
    except OSError as exc:
        return {"test": test_name, "status": "error", "detail": str(exc)}

    with tempfile.TemporaryDirectory(prefix="ch_oracle_") as tmp:
        # Use --queries-file: ClickHouse local's -q argument mangling of some
        # non-ASCII query text (e.g. U+2212 minus) would otherwise corrupt output.
        qfile = os.path.join(tmp, "query.sql")
        with open(qfile, "wb") as qfh:
            qfh.write(sql_bytes)
        state_dir = os.path.join(tmp, "state")
        os.makedirs(state_dir, exist_ok=True)
        cmd = [oracle_bin]
        if os.path.basename(oracle_bin).lower() == "clickhouse":
            cmd.append("local")
        cmd += ["--path", state_dir, "--queries-file", qfile]
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                timeout=timeout,
                cwd=tests_dir,
            )
        except subprocess.TimeoutExpired:
            return {"test": test_name, "status": "timeout"}
        except OSError as exc:
            return {"test": test_name, "status": "error", "detail": str(exc)}

    if proc.returncode != 0:
        return {
            "test": test_name,
            "status": "error",
            "returncode": proc.returncode,
            "stderr": proc.stderr.decode("utf-8", "replace")[:300],
        }
    same = (
        proc.stdout == ref_bytes
        if strict
        else proc.stdout.rstrip(b"\n") == ref_bytes.rstrip(b"\n")
    )
    if same:
        return {"test": test_name, "status": "pass"}
    return {
        "test": test_name,
        "status": "fail",
        "stdout": proc.stdout[:200].decode("utf-8", "replace"),
        "reference": ref_bytes[:200].decode("utf-8", "replace"),
    }


def verify_tests(
    selected: list[str],
    tests_dir: str,
    oracle_bin: str,
    timeout: float,
    strict: bool,
    workers: int,
) -> dict:
    summary = {
        "tested": 0,
        "passed": 0,
        "failed": 0,
        "timeout": 0,
        "error": 0,
        "strict": strict,
        "failures": [],
    }
    if not selected:
        return summary
    if not (os.path.isfile(oracle_bin) and os.access(oracle_bin, os.X_OK)):
        summary["skipped"] = f"oracle binary not executable: {oracle_bin}"
        return summary

    results = []
    with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
        futures = {
            ex.submit(_run_oracle_test, name, tests_dir, oracle_bin, timeout, strict): name
            for name in selected
        }
        for fut in as_completed(futures):
            try:
                results.append(fut.result())
            except Exception as exc:  # pragma: no cover - defensive
                results.append(
                    {"test": futures[fut], "status": "error", "detail": str(exc)}
                )

    results.sort(key=lambda r: r["test"])
    for r in results:
        summary["tested"] += 1
        status = r["status"]
        if status == "pass":
            summary["passed"] += 1
        elif status == "fail":
            summary["failed"] += 1
            if len(summary["failures"]) < 20:
                summary["failures"].append(r)
        elif status == "timeout":
            summary["timeout"] += 1
            if len(summary["failures"]) < 20:
                summary["failures"].append(r)
        else:
            summary["error"] += 1
            if len(summary["failures"]) < 20:
                summary["failures"].append(r)
    return summary


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Classify ClickHouse stateless tests for BloodHouse V1 scope."
    )
    p.add_argument(
        "tests_dir",
        nargs="?",
        default=DEFAULT_TESTS_DIR,
        help=f"stateless test directory (default: {DEFAULT_TESTS_DIR})",
    )
    p.add_argument(
        "--out-dir",
        default=SCRIPT_DIR,
        help="directory for in_scope_v1/v2.txt and classification_summary.json",
    )
    p.add_argument(
        "--v2",
        action="store_true",
        help=(
            "use the expanded Phase 2 Wave 4A allowlist and write "
            "in_scope_v2.txt (leaves in_scope_v1.txt untouched)"
        ),
    )
    p.add_argument(
        "--summary-out",
        default=None,
        help=(
            "classification summary JSON path (default: classification_summary.json "
            "for v1; no summary file for v2 unless this flag is given)"
        ),
    )
    p.add_argument(
        "--oracle",
        default=DEFAULT_ORACLE,
        help=f"ClickHouse oracle binary (default: {DEFAULT_ORACLE})",
    )
    p.add_argument(
        "--verify",
        action="store_true",
        help="verify all selected tests against the oracle binary",
    )
    p.add_argument(
        "--verify-sample",
        type=int,
        default=0,
        metavar="N",
        help="verify a deterministic sample of N selected tests (0 disables)",
    )
    p.add_argument(
        "--strict",
        action="store_true",
        help="require exact byte equality during oracle verification",
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="per-test timeout in seconds for verification (default: 10)",
    )
    p.add_argument(
        "--workers",
        type=int,
        default=8,
        help="parallel workers for verification (default: 8)",
    )
    p.add_argument(
        "--max-in-scope",
        type=int,
        default=DEFAULT_MAX_IN_SCOPE,
        help=f"cap on selected tests (default: {DEFAULT_MAX_IN_SCOPE})",
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    tests_dir = os.path.abspath(args.tests_dir)
    if not os.path.isdir(tests_dir):
        print(f"error: tests directory not found: {tests_dir}", file=sys.stderr)
        return 2

    os.makedirs(args.out_dir, exist_ok=True)
    sql_paths = sorted(glob.glob(os.path.join(tests_dir, "*.sql")))
    reference_index = {
        os.path.basename(p)[:-10]
        for p in glob.glob(os.path.join(tests_dir, "*.reference"))
    }

    counts: Counter[str] = Counter()
    candidates: list[str] = []
    for path in sql_paths:
        reason = classify_test(path, reference_index, v2=args.v2)
        if reason is None:
            candidates.append(os.path.basename(path))
        else:
            counts[reason] += 1

    candidates.sort()
    selected = candidates
    cap = max(1, args.max_in_scope)
    if len(candidates) > cap:
        # Deterministic evenly-spaced selection across sorted candidates.
        step = len(candidates) / float(cap)
        selected = sorted({candidates[int(i * step)] for i in range(cap)})
        dropped = len(candidates) - len(selected)
        counts["selection_cap"] += dropped

    in_scope_name = "in_scope_v2.txt" if args.v2 else "in_scope_v1.txt"
    in_scope_path = os.path.join(args.out_dir, in_scope_name)
    with open(in_scope_path, "w", encoding="utf-8") as fh:
        for name in selected:
            fh.write(name + "\n")

    summary = {
        "tests_dir": tests_dir,
        "total_scanned": len(sql_paths),
        "in_scope": len(selected),
        "in_scope_candidates": len(candidates),
        "in_scope_limit": cap,
        "skip_reasons": {
            reason: counts[reason]
            for reason in SKIP_REASON_ORDER
            if counts.get(reason, 0)
        },
        "skip_reasons_unlisted": {
            k: v for k, v in sorted(counts.items()) if k not in SKIP_REASON_ORDER
        },
        "in_scope_file": in_scope_path,
    }

    # Optional oracle verification.
    verify_list: list[str] = []
    if args.verify:
        verify_list = selected
    elif args.verify_sample > 0:
        n = len(selected)
        sample_n = min(args.verify_sample, n)
        if sample_n > 0:
            step = n / float(sample_n)
            verify_list = sorted(
                {selected[int(i * step)] for i in range(sample_n)}
            )
    if verify_list:
        verification = verify_tests(
            verify_list,
            tests_dir,
            args.oracle,
            args.timeout,
            args.strict,
            args.workers,
        )
        summary["verification"] = verification

    if args.summary_out is not None:
        summary_path = args.summary_out
    elif not args.v2:
        summary_path = os.path.join(args.out_dir, "classification_summary.json")
    else:
        summary_path = None
    if summary_path is not None:
        summary_parent = os.path.dirname(os.path.abspath(summary_path))
        if summary_parent:
            os.makedirs(summary_parent, exist_ok=True)
        with open(summary_path, "w", encoding="utf-8") as fh:
            json.dump(summary, fh, indent=2, sort_keys=False)
            fh.write("\n")

    print(f"Scanned {summary['total_scanned']} SQL tests in {tests_dir}")
    print(
        f"In scope: {summary['in_scope']} "
        f"(candidates: {summary['in_scope_candidates']})"
    )
    for reason, count in summary["skip_reasons"].items():
        print(f"  skip {reason}: {count}")
    if summary["skip_reasons_unlisted"]:
        for reason, count in summary["skip_reasons_unlisted"].items():
            print(f"  skip {reason}: {count}")
    print(f"Wrote {in_scope_path}")
    if summary_path is not None:
        print(f"Wrote {summary_path}")
    if "verification" in summary:
        v = summary["verification"]
        if "skipped" in v:
            print(f"Oracle verification skipped: {v['skipped']}")
        else:
            print(
                "Oracle verification: "
                f"{v['passed']}/{v['tested']} passed, {v['failed']} failed, "
                f"{v['timeout']} timeout, {v['error']} error"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
