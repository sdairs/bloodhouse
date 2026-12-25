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

With ``--v3``, uses the Phase 6 allowlist (Tier 1/2/3 types, JOIN/WITH/UNION/
window functions/LIMIT BY/ARRAY JOIN, minimal settings, Wave 6.5 functions and
combinators) while strictly excluding deferred items from
``docs/phase6_sql_types_plan.md`` section 2.4, and writes ``in_scope_v3.txt``.

With ``--v4``, uses the honest Phase 12 scope (clean v3 plus implemented Phase
12 syntax/functions/system tables, with permanent non-goals and unimplemented
Phase 15/18/19 DDL/SQL clauses excluded) and writes ``in_scope_v4.txt``.

All tiers exclude permanent non-goals (unimplemented formats and engines) and
unimplemented Phase 15/18/19 DDL/SQL clauses (DEFAULT/MATERIALIZED/ALIAS/
EPHEMERAL/TTL/INDEX/PROJECTION/CONSTRAINT, LIMIT AFTER/UNTIL, OPTIMIZE
DEDUPLICATE BY, GLOBAL JOIN/IN, BACKUP/RESTORE, Object('json')).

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
DEFAULT_MAX_IN_SCOPE_V3 = 1500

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

ALLOWED_ENGINES = {"mergetree", "memory", "null"}
ENGINE_PAT = re.compile(
    r"\bENGINE\s*=\s*([A-Za-z_][A-Za-z0-9_]*)"
    r"|\)\s*\bENGINE\s+([A-Za-z_][A-Za-z0-9_]*)\b",
    re.I,
)

# Permanent non-goal / unimplemented SQL clauses (all tiers).
_FMT_CLAUSE_PAT = re.compile(r"\bFORMAT\s+([A-Za-z_][A-Za-z0-9_]*)", re.I)
_FMT_FUNC_PAT = re.compile(
    r"\bformat\s*\(\s*(?:'([^']*)'|\"([^\"]*)\"|([A-Za-z_][A-Za-z0-9_]*))",
    re.I,
)
# Exact list accepted by packages/bh_formats/bh_formats.blood parse_format().
ALLOWED_FORMATS = {
    "tabseparated",
    "tsv",
    "tabseparatedwithnames",
    "tsvwithnames",
    "csv",
    "jsoneachrow",
    "rowbinary",
    "parquet",
    "arrow",
    "arrowstream",
    "native",
}
_DDL_SCHEMA_CLAUSE_PAT = re.compile(
    r"(?<![A-Za-z0-9_`'\"])(?:DEFAULT|MATERIALIZED|ALIAS|EPHEMERAL|TTL|INDEX|"
    r"PROJECTION|CONSTRAINT)(?![A-Za-z0-9_`'\"])",
    re.I,
)
_DDL_TABLE_TTL_PAT = re.compile(
    r"(?<![A-Za-z0-9_`'\"])TTL(?![A-Za-z0-9_`'\"])",
    re.I,
)
_LIMIT_AFTER_UNTIL_PAT = re.compile(
    r"\bLIMIT\b[^;]*?\b(?:AFTER|UNTIL)\b", re.I
)
_OPTIMIZE_DEDUP_BY_PAT = re.compile(
    r"\bOPTIMIZE\b[^;]*?\bDEDUPLICATE\s+BY\b", re.I
)
_GLOBAL_JOIN_IN_PAT = re.compile(
    r"\bGLOBAL\s+(?:(?:ANY|ALL|INNER|LEFT|RIGHT|FULL|CROSS|OUTER)\s+)*"
    r"(?:JOIN|IN)\b",
    re.I,
)
_BACKUP_RESTORE_PAT = re.compile(r"\b(?:BACKUP|RESTORE)\b", re.I)
_OBJECT_JSON_PAT = re.compile(r"\bObject\s*\(\s*'json'\s*\)", re.I)


def iter_engine_names(sql: str):
    for m in ENGINE_PAT.finditer(sql):
        name = m.group(1) or m.group(2)
        if name:
            yield name.lower()


def has_disallowed_format(sql: str, sql_nc: str) -> bool:
    for m in _FMT_CLAUSE_PAT.finditer(sql):
        if m.group(1).lower() not in ALLOWED_FORMATS:
            return True
    for m in _FMT_FUNC_PAT.finditer(sql_nc):
        name = (m.group(1) or m.group(2) or m.group(3) or "").strip()
        if name.lower() not in ALLOWED_FORMATS:
            return True
    return False


def has_unsupported_ddl_clauses(sql: str) -> bool:
    for stmt in sql.split(";"):
        if not re.search(
            r"\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMPORARY\s+)?TABLE\b",
            stmt,
            re.I,
        ):
            continue
        for m in CREATE_RE.finditer(stmt):
            open_idx = m.end() - 1
            end = skip_paren(stmt, open_idx)
            body = stmt[open_idx + 1 : max(open_idx + 1, end - 1)]
            if _DDL_SCHEMA_CLAUSE_PAT.search(body):
                return True
            tail = stmt[end:]
            if _DDL_TABLE_TTL_PAT.search(tail):
                return True
    return False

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

FORMAT_PAT = _FMT_CLAUSE_PAT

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

# ---------------------------------------------------------------------------
# Phase 6 (v3) allowlist and section 2.4 exclusions
# ---------------------------------------------------------------------------

V3_EXTRA_FUNCS = {
    x.lower()
    for x in """
    argMin argMax argMinIf argMaxIf
    quantile quantiles quantileExact quantileExactInclusive quantileExactExclusive
    quantilesExact quantilesExactInclusive quantilesExactExclusive
    quantileIf quantilesIf quantileExactIf quantileExactInclusiveIf quantileExactExclusiveIf
    groupArray groupArrayIf groupUniqArray groupUniqArrayIf
    uniqExactIf anyIf anyLastIf
    array arrayElement has hasAll hasAny indexOf arrayConcat arraySlice
    arrayPushBack arrayPushFront arrayPopBack arrayPopFront arrayReverse arraySort
    arrayDistinct arrayFlatten arrayUniq arrayResize arrayZip arrayStringConcat
    arrayEnumerate range
    tuple tupleElement untuple
    map mapKeys mapValues mapContains mapFromArrays
    toTypeName materialize hex unhex round floor ceil currentDatabase
    toBool toDate32 toDateTime64 toDecimal32 toDecimal64 toDecimal128
    toInt128 toUInt128 toUUID toIPv4 toIPv6 toFixedString toLowCardinality
    dateAdd dateSub dateDiff
    now today toTimeZone
    JSONExtract JSONExtractInt JSONExtractUInt JSONExtractFloat JSONExtractBool
    JSONExtractString JSONExtractRaw JSONExtractKeysAndValues JSONHas JSONLength JSONType
    row_number rank dense_rank ntile
    lag lead lagInFrame leadInFrame first_value last_value nth_value
    """.split()
}
V3_ALLOWED_FUNCS = V2_ALLOWED_FUNCS | V3_EXTRA_FUNCS

# Phase 12 (v4) implemented functions on top of honest v3.
V4_EXTRA_FUNCS = {
    x.lower()
    for x in """
    toIntervalNanosecond toIntervalMicrosecond toIntervalMillisecond
    toIntervalSecond toIntervalMinute toIntervalHour toIntervalDay
    toIntervalWeek toIntervalMonth toIntervalQuarter toIntervalYear
    toStartOfInterval
    toYYYYMM toUnixTimestamp
    toDecimal32OrZero toDecimal32OrNull
    toDecimal64OrZero toDecimal64OrNull
    toDecimal128OrZero toDecimal128OrNull
    toDateTime64OrDefault toDateTime64OrNull toDateTime64OrZero
    JSONExtractKeys JSONExtractStringCaseInsensitive
    left right trimLeft trimRight pow power sqrt exp ln log
    """.split()
}
V4_ALLOWED_FUNCS = V3_ALLOWED_FUNCS | V4_EXTRA_FUNCS
V3_FUNC_RE = re.compile(
    r"^(?:"
    r"to(?:interval[a-z0-9]*|bool|date32|datetime64|decimal(?:32|64|128)|"
    r"int128|uint128|uuid|ipv4|ipv6|fixedstring|lowcardinality)"
    r"(?:orzero|ornull|ordefault)?"
    r"|emptyarray[a-z0-9]*"
    r"|jsonextract[a-z0-9]*"
    r"|quantiles?(?:exact(?:inclusive|exclusive)?)?(?:if)?"
    r"|group(?:uniq)?array(?:if)?"
    r"|(?:add|subtract)(?:days|hours|minutes|seconds|weeks|months|quarters|years)"
    r")$",
    re.I,
)
# Deferred aggregate combinators / sketch aggregates from section 2.4.
V3_COMBINATOR_RE = re.compile(
    r"^(?:count|sum|avg|min|max|any|anylast|uniqexact|argmin|argmax|"
    r"quantiles?[a-z0-9]*|group(?:uniq)?array[a-z0-9]*)"
    r"(?:state|merge|array|foreach|resample)$",
    re.I,
)
V3_SKETCH_FUNC_RE = re.compile(
    r"^(?:uniq|uniqcombined\d*|uniqhll\d*|topk[a-z0-9]*|"
    r"stddev[a-z0-9]*|var[a-z0-9]*)$",
    re.I,
)
V3_LAMBDA_FUNC_RE = re.compile(
    r"^(?:arraymap|arrayfilter|arrayexists|arrayall|arrayreduce|"
    r"arrayenumerateuniq|arrayenumeratedense|arraycumsum[a-z0-9]*|"
    r"arraydifference|arraywithconstant|arrayintersect)$",
    re.I,
)
V3_TYPE_PAT = re.compile(
    r"\b(Variant|Dynamic|JSON|JSONAsObject|Int256|UInt256|Decimal256|Float16|"
    r"BFloat16|Nested|AggregateFunction|SimpleAggregateFunction|Geo|Point|"
    r"Ring|Polygon|MultiPolygon|LineString)\b",
    re.I,
)
# Same type names inside quoted schema strings (e.g. format(Values, 'x Int256')).
# Case-sensitive on purpose to avoid matching ordinary prose.
V3_STRING_TYPE_PAT = re.compile(
    r"\b(?:Int256|UInt256|Decimal256|Float16|BFloat16|Variant|Dynamic|JSON|"
    r"JSONAsObject|Nested|AggregateFunction|SimpleAggregateFunction|Geo|Point|"
    r"Ring|Polygon|MultiPolygon|LineString)\b"
)
V3_ALLOWED_SETTINGS = {
    "join_use_nulls",
    "max_threads",
    "max_bytes_before_external_group_by",
    "union_default_mode",
}
_DDL_PATTERN_V3 = (
    r"\b(VIEW|EXCHANGE\s+TABLES|RENAME\s+TABLE|EXPLAIN|"
    r"GRANT|ATTACH|DETACH|QUOTA|PRIVILEGES|MATERIALIZED|EPHEMERAL)\b"
    r"|\bSYSTEM\s"
    r"|\bCREATE\s+(FUNCTION|USER|DICTIONARY)\b"
    r"|\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMPORARY\s+)?TABLE\b[^;]*\bAS\b"
    r"|\bSET\s+\w|\bTEMPORARY\s+TABLE\b|\bROW\s+POLICY\b"
    r"|\bSHOW\s+(?!DATABASES\b|CREATE\s+(?:TABLE|DATABASE)\b|TABLES\b)"
)
DDL_PAT_V3 = re.compile(_DDL_PATTERN_V3, re.I)
V3_NONV1_PATS = [
    ("prewhere", re.compile(r"\bPREWHERE\b", re.I)),
    ("sample", re.compile(r"\bSAMPLE\b", re.I)),
    ("intersect", re.compile(r"\bINTERSECT\b", re.I)),
    ("except", re.compile(r"\bEXCEPT\b", re.I)),
    ("grouping_sets", re.compile(r"\bGROUPING\s+SETS\b", re.I)),
    ("rollup_cube_totals", re.compile(r"\bWITH\s+(ROLLUP|CUBE|TOTALS|TIES)\b", re.I)),
    ("recursive", re.compile(r"\bWITH\s+RECURSIVE\b", re.I)),
    ("partition_clause", re.compile(r"\bPARTITION\s+(?!BY\b)\w", re.I)),
    ("ttl", re.compile(r"\bTTL\b", re.I)),
    ("codec", re.compile(r"\bCODEC\s*\(", re.I)),
    ("ilike", re.compile(r"\b(ILIKE|RLIKE|REGEXP)\b", re.I)),
    ("collate", re.compile(r"\bCOLLATE\b", re.I)),
    ("respect_nulls", re.compile(r"\b(?:RESPECT|IGNORE)\s+NULLS\b", re.I)),
    ("group_by_all", re.compile(r"\bGROUP\s+BY\s+ALL\b", re.I)),
    ("exists_subquery", re.compile(r"\bEXISTS\s*\(", re.I)),
    ("qualify", re.compile(r"\bQUALIFY\b", re.I)),
    (
        "asof_paste_join",
        re.compile(r"\b(?:ASOF|PASTE|LATERAL)\s+JOIN\b|\bGLOBAL\s+(?:ANY\s+|ALL\s+)?"
                   r"(?:INNER\s+|LEFT\s+|RIGHT\s+|FULL\s+|CROSS\s+)?JOIN\b", re.I),
    ),
    (
        "groups_frame",
        re.compile(
            r"\bGROUPS\s+(?:BETWEEN|UNBOUNDED|\d+\s+(?:PRECEDING|FOLLOWING)|CURRENT)\b",
            re.I,
        ),
    ),
    (
        "exclude_frame",
        re.compile(r"\bEXCLUDE\s+(?:CURRENT\s+ROW|NO\s+OTHERS|GROUP|TIES)\b", re.I),
    ),
    ("lambda", re.compile(r"->")),
    ("filter_clause", re.compile(r"\bFILTER\s*\(\s*WHERE\b", re.I)),
    ("with_fill", re.compile(r"\bWITH\s+FILL\b", re.I)),
    ("format_pcap", re.compile(r"\bFORMAT\s+PCAP\b", re.I)),
    ("format_form", re.compile(r"\bFORMAT\s+Form\b", re.I)),
    ("log_engine", re.compile(r"\bENGINE\s*=\s*Log\b", re.I)),
]
# v4 allows what Phase 12 implemented (PREWHERE, GROUP BY ALL, deterministic
# system tables, PARTITION BY on MergeTree); TTL/format/engine non-goals are
# handled by the universal honesty checks above.
_V4_ALLOWED_NONV1_KEYS = {"prewhere", "group_by_all", "ttl", "format_pcap", "format_form", "log_engine"}
V4_NONV1_PATS = [
    (key, pat) for key, pat in V3_NONV1_PATS if key not in _V4_ALLOWED_NONV1_KEYS
]

ALLOWED_SYSTABLES = {"one", "numbers", "tables", "parts"}
V3_ALLOWED_SYSTABLES = ALLOWED_SYSTABLES | {"databases"}
V4_ALLOWED_SYSTABLES = V3_ALLOWED_SYSTABLES | {
    "columns",
    "functions",
    "formats",
    "settings",
    "merges",
    "build_options",
}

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
V3_STRUCTURAL = STRUCTURAL | {"over", "using"}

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
    sql_nc = strip_comments_only(raw)

    if DIST_PAT.search(sql):
        return "distributed_env"
    mut_pat = MUTATION_PAT_V2 if v2 else MUTATION_PAT
    if mut_pat.search(sql):
        return "mutation"
    ddl_pat = DDL_PAT_V2 if v2 else DDL_PAT
    if ddl_pat.search(sql):
        return "ddl_out_of_scope"
    if (
        has_unsupported_ddl_clauses(sql)
        or _BACKUP_RESTORE_PAT.search(sql)
        or _GLOBAL_JOIN_IN_PAT.search(sql)
        or _LIMIT_AFTER_UNTIL_PAT.search(sql)
        or _OPTIMIZE_DEDUP_BY_PAT.search(sql)
    ):
        return "ddl_out_of_scope"
    if TYPE_PAT.search(sql):
        return "type_out_of_scope"
    if _OBJECT_JSON_PAT.search(sql_nc):
        return "type_out_of_scope"
    if "[" in sql or "]" in sql:
        return "type_out_of_scope"

    for eng in iter_engine_names(sql):
        if eng not in ALLOWED_ENGINES:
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

    if has_disallowed_format(sql, sql_nc):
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
# Phase 6 (v3) classifier
# ---------------------------------------------------------------------------

def strip_comments_only(sql: str) -> str:
    """Remove SQL comments while preserving quoted strings and backticks."""
    out: list[str] = []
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
        elif c == "#":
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
            j = i + 1
            while j < n:
                if sql[j] == "\\":
                    j += 2
                elif sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        j += 2
                    else:
                        j += 1
                        break
                else:
                    j += 1
            out.append(sql[i:j])
            i = j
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


def _settings_clause_end(sql: str, start: int) -> int:
    depth = 0
    i = start
    n = len(sql)
    lower = sql.lower()
    stop_words = (
        "format",
        "union",
        "limit",
        "offset",
        "intersect",
        "except",
        "settings",
        "where",
        "group",
        "having",
        "order",
        "from",
        "select",
        "join",
        "prewhere",
    )
    while i < n:
        c = sql[i]
        if c == "(":
            depth += 1
            i += 1
        elif c == ")":
            if depth == 0:
                return i
            depth -= 1
            i += 1
        elif c == ";" and depth == 0:
            return i
        elif depth == 0:
            for kw in stop_words:
                if lower.startswith(kw, i):
                    before_ok = i == 0 or not (
                        lower[i - 1].isalnum() or lower[i - 1] == "_"
                    )
                    after = i + len(kw)
                    after_ok = after >= n or not (
                        lower[after].isalnum() or lower[after] == "_"
                    )
                    if before_ok and after_ok:
                        return i
            i += 1
        else:
            i += 1
    return n


def v3_settings_ok(sql: str) -> bool:
    """Allow SETTINGS clauses only with the minimal Phase 6 implemented keys."""
    for m in re.finditer(r"(?<![A-Za-z0-9_.])SETTINGS\b", sql, re.I):
        end = _settings_clause_end(sql, m.end())
        chunk = sql[m.end() : end]
        keys = re.findall(r"(?:^|,)\s*([A-Za-z_]\w*)\s*=", chunk)
        if not keys:
            return False
        for key in keys:
            if key.lower() not in V3_ALLOWED_SETTINGS:
                return False
    return True


def has_top_level_partition_by(sql: str) -> bool:
    """Detect DDL `PARTITION BY` while allowing window `OVER (... PARTITION BY ...)`."""
    depth = 0
    last = 0
    for m in re.finditer(r"\bPARTITION\s+BY\b", sql, re.I):
        for c in sql[last : m.start()]:
            if c == "(":
                depth += 1
            elif c == ")" and depth > 0:
                depth -= 1
        if depth == 0:
            return True
        last = m.end()
    return False


def classify_test_v3(
    path: str, reference_index: set[str], v4: bool = False
) -> str | None:
    """Classify one stateless test against the Phase 6 (v3) or Phase 12 (v4) scope."""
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
    sql_nc = strip_comments_only(raw)

    if DIST_PAT.search(sql):
        return "distributed_env"
    if MUTATION_PAT_V2.search(sql):
        return "mutation"
    if DDL_PAT_V3.search(sql):
        return "ddl_out_of_scope"
    if (
        has_unsupported_ddl_clauses(sql)
        or _BACKUP_RESTORE_PAT.search(sql)
        or _GLOBAL_JOIN_IN_PAT.search(sql)
        or _LIMIT_AFTER_UNTIL_PAT.search(sql)
        or _OPTIMIZE_DEDUP_BY_PAT.search(sql)
    ):
        return "ddl_out_of_scope"
    if V3_TYPE_PAT.search(sql) or _OBJECT_JSON_PAT.search(sql_nc):
        return "type_out_of_scope"
    if V3_STRING_TYPE_PAT.search(strip_comments_only(raw)):
        return "type_out_of_scope"

    engines = list(iter_engine_names(sql))
    for eng in engines:
        if eng not in ALLOWED_ENGINES:
            return "engine_out_of_scope"

    if has_top_level_partition_by(sql):
        if not v4:
            return "non_v1_syntax"
        if "mergetree" not in engines:
            return "non_v1_syntax"

    nonv1_pats = V4_NONV1_PATS if v4 else V3_NONV1_PATS
    for _key, pat in nonv1_pats:
        if pat.search(sql):
            return "non_v1_syntax"

    if not v3_settings_ok(sql):
        return "non_v1_syntax"

    if re.search(r"\bFINAL\b", sql, re.I):
        # FINAL is allowed only as `OPTIMIZE TABLE ... FINAL`.
        sql2 = re.sub(
            r"\bOPTIMIZE\s+TABLE\b[^;]*\bFINAL\b", "", sql, flags=re.I | re.S
        )
        if re.search(r"\bFINAL\b", sql2, re.I):
            return "non_v1_syntax"

    if has_disallowed_format(sql, sql_nc):
        return "non_v1_syntax"

    if re.search(r"\bnumbers\s*\(\s*\d{7,}", sql, re.I):
        return "non_deterministic"
    if re.search(r"\b(rand|sleep)\s*\(", sql, re.I):
        return "non_deterministic"

    if re.search(
        r"\b(INFILE|OUTFILE)\b|\bfile\s*\(|\bFROM\s+'S'|\bFROM\s+test\.",
        sql,
        re.I,
    ):
        return "non_v1_syntax"

    allowed_systables = V4_ALLOWED_SYSTABLES if v4 else V3_ALLOWED_SYSTABLES
    for m in re.finditer(r"\bsystem\s*\.\s*([A-Za-z_]\w*)", sql, re.I):
        if m.group(1).lower() not in allowed_systables:
            return "unsupported_table"

    func_sql = remove_schema_lists(sql)
    allowed_funcs = V4_ALLOWED_FUNCS if v4 else V3_ALLOWED_FUNCS
    for m in re.finditer(r"([A-Za-z_][A-Za-z0-9_]*)\s*\(", func_sql):
        fn = m.group(1)
        low = fn.lower()
        if low in V3_STRUCTURAL or low in ("mergetree", "memory", "null"):
            continue
        if (
            V3_COMBINATOR_RE.match(low)
            or V3_SKETCH_FUNC_RE.match(low)
            or V3_LAMBDA_FUNC_RE.match(low)
        ):
            return "unsupported_fn"
        if low in allowed_funcs:
            continue
        if ALLOWED_FUNC_RE.match(low):
            continue
        if V2_FUNC_RE.match(low):
            continue
        if V3_FUNC_RE.match(low):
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
        help="directory for in_scope_v1/v2/v3/v4.txt and classification_summary.json",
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
        "--v3",
        action="store_true",
        help=(
            "use the Phase 6 allowlist (Tier 1/2/3 types, analytical SQL, "
            "Wave 6.5 functions) and write in_scope_v3.txt "
            "(leaves in_scope_v1/v2.txt untouched)"
        ),
    )
    p.add_argument(
        "--v4",
        action="store_true",
        help=(
            "use the Phase 12 honest scope (clean v3 plus implemented Phase 12 "
            "functions/system tables/PREWHERE/PARTITION BY) and write "
            "in_scope_v4.txt (leaves in_scope_v1/v2/v3.txt untouched)"
        ),
    )
    p.add_argument(
        "--summary-out",
        default=None,
        help=(
            "classification summary JSON path (default: classification_summary.json "
            "for v1; no summary file for v2/v3/v4 unless this flag is given)"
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
        default=None,
        help=(
            f"cap on selected tests (default: {DEFAULT_MAX_IN_SCOPE} for "
            f"v1/v2, {DEFAULT_MAX_IN_SCOPE_V3} for v3/v4)"
        ),
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if sum(bool(x) for x in (args.v2, args.v3, args.v4)) > 1:
        print("error: --v2, --v3 and --v4 are mutually exclusive", file=sys.stderr)
        return 2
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
        if args.v4:
            reason = classify_test_v3(path, reference_index, v4=True)
        elif args.v3:
            reason = classify_test_v3(path, reference_index)
        else:
            reason = classify_test(path, reference_index, v2=args.v2)
        if reason is None:
            candidates.append(os.path.basename(path))
        else:
            counts[reason] += 1

    candidates.sort()
    selected = candidates
    if args.max_in_scope is None:
        cap = DEFAULT_MAX_IN_SCOPE_V3 if (args.v3 or args.v4) else DEFAULT_MAX_IN_SCOPE
    else:
        cap = max(1, args.max_in_scope)
    cap = max(1, cap)
    if len(candidates) > cap:
        # Deterministic evenly-spaced selection across sorted candidates.
        step = len(candidates) / float(cap)
        selected = sorted({candidates[int(i * step)] for i in range(cap)})
        dropped = len(candidates) - len(selected)
        counts["selection_cap"] += dropped

    if args.v4:
        in_scope_name = "in_scope_v4.txt"
    elif args.v3:
        in_scope_name = "in_scope_v3.txt"
    elif args.v2:
        in_scope_name = "in_scope_v2.txt"
    else:
        in_scope_name = "in_scope_v1.txt"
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
    elif not (args.v2 or args.v3 or args.v4):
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
