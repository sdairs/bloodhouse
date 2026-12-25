#!/usr/bin/env python3
"""Bidirectional ClickHouse 27.1 Parquet & generalized File I/O interop suite.

Plain Python stdlib only (no external pip deps required).

Exercises:
  A. Bidirectional `dist/bloodhouse-local` <-> `oracle/bin/clickhouse` Parquet:
     - Full Phase 1-6 schema covering UInt8..64, Int8..64, Int128, UInt128,
       Float32, Float64 (incl. NaN, +Inf, -Inf), Bool, String (empty, ASCII,
       UTF-8), FixedString(8), Date, Date32 (pre-1970 & modern), DateTime,
       DateTime64(1/2/3/5/6/7/9, 'UTC'), Decimal32(2), Decimal64(4),
       Decimal128(8), UUID, IPv4, IPv6, Enum8, Enum16, Nullable(T),
       LowCardinality(String), LowCardinality(Nullable(String)), Array(Int32),
       Array(Array(Nullable(Int32))), positional Tuple(Int32, String),
       named Tuple(k Int32, v String), Map(String, Int64),
       Map(String, LowCardinality(String))
     - BH -> CH 27.1: `-f Parquet`, `SELECT ... FORMAT Parquet`, `INTO OUTFILE`,
       verified in CH with `input_format_parquet_verify_checksums=1,
       input_format_parquet_use_native_reader_v3=1,
       input_format_parquet_use_offset_index=1` (both `INSERT ... FROM INFILE`
       exact schema & `DESCRIBE file(...)`), plus 0-row & multi-row-group (~200 rows)
     - CH 27.1 -> BH: all 6 codecs (none, snappy, gzip, zstd, lz4_raw, brotli),
       V1 & V2 data pages, plain & dictionary encoding, multi-row-group
       (`row_group_size=2`), and 0-row; read via `INSERT ... FROM INFILE`,
       `file()`, and `DESCRIBE file()`
     - Column matching: reordered named columns & projected subset in `file()` / `INFILE`
  B. `SELECT ... INTO OUTFILE` matrix:
     - All 9 formats: TabSeparated, TabSeparatedWithNames, CSV, JSONEachRow,
       RowBinary, Native, Arrow, ArrowStream, Parquet
     - Empty stdout (0 bytes) on success
     - `UNION ALL` + `ORDER BY` + `LIMIT ... INTO OUTFILE`
     - Non-clobber safety (existing file without TRUNCATE -> Code 504, bytes intact)
     - Overwrite safety (existing file with TRUNCATE -> replaces contents)
     - Compression: none, gzip, zstd + extension auto-detection (.tsv.gz, .csv.zst,
       .parquet.gz, .parquet.zst), verified by reading back in ClickHouse 27.1
     - Plain `.parquet` `INTO OUTFILE` starts with `b"PAR1"` (no double-compression)
  C. Live `dist/bloodhouse-server` HTTP tests (ephemeral free localhost port):
     - `GET /?query=SELECT+*+FROM+t+ORDER+BY+id&default_format=Parquet`
     - `POST /?query=INSERT+INTO+t2+FORMAT+Parquet` with CH-generated Parquet body
     - Security guard: `GET` and `POST` with `INTO OUTFILE` must return 400 with
       `Code: 48` and must NOT create the target file
  D. Generalized `file()`, `DESCRIBE file()`, and `INSERT ... FROM INFILE`:
     - All 9 formats (RowBinary with explicit structure)
     - 1-arg extension auto-detection, 2-arg explicit format, 3-arg explicit structure
     - Outer `.gz` and `.zst` transparent decompression on `file()`,
       `DESCRIBE file()`, and `INSERT ... FROM INFILE ... COMPRESSION '...'`
     - Multi-file glob expansion (`part_*.parquet`, `part_*.csv`, `part_*.tsv.gz`)
     - `file()` inside subquery (`SELECT count() FROM (SELECT * FROM file(...))`)
  E. Malformed / negative tests:
     - Corrupt/truncated Parquet, bad magic, `PARE` encrypted magic, CRC32 flip
     - `file('x.bin', 'RowBinary')` without explicit structure
     - `SELECT 1 INTO OUTFILE '...' APPEND`
     - Invalid compression name (`COMPRESSION 'lz99'`)
     - Unknown file extension with 1-arg `file('foo.unknown')`
     - Non-existent glob match
"""

from __future__ import annotations

import gzip
import http.client
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.parse
from typing import Callable

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CH_BIN = os.path.join(REPO_ROOT, "oracle", "bin", "clickhouse")
BH_LOCAL = os.path.join(REPO_ROOT, "dist", "bloodhouse-local")
BH_SERVER = os.path.join(REPO_ROOT, "dist", "bloodhouse-server")

PASSED = 0
FAILURES: list[str] = []

CH_VERIFY_SETTINGS = (
    "input_format_parquet_verify_checksums=1, "
    "input_format_parquet_use_native_reader_v3=1, "
    "input_format_parquet_use_offset_index=1"
)

ALL_9_FORMATS: list[str] = [
    "TabSeparated",
    "TabSeparatedWithNames",
    "CSV",
    "JSONEachRow",
    "RowBinary",
    "Native",
    "Arrow",
    "ArrowStream",
    "Parquet",
]

PARQUET_CODECS: list[str] = [
    "none",
    "snappy",
    "gzip",
    "zstd",
    "lz4",
    "brotli",
]

# Full Phase 1-6 Parquet interop schema.
FULL_COLUMNS: list[tuple[str, str]] = [
    ("u8", "UInt8"),
    ("u16", "UInt16"),
    ("u32", "UInt32"),
    ("u64", "UInt64"),
    ("i8", "Int8"),
    ("i16", "Int16"),
    ("i32", "Int32"),
    ("i64", "Int64"),
    ("i128", "Int128"),
    ("u128", "UInt128"),
    ("f32", "Float32"),
    ("f64", "Float64"),
    ("b", "Bool"),
    ("s", "String"),
    ("fs8", "FixedString(8)"),
    ("d", "Date"),
    ("d32", "Date32"),
    ("dt", "DateTime"),
    ("dt64_1", "DateTime64(1, 'UTC')"),
    ("dt64_2", "DateTime64(2, 'UTC')"),
    ("dt64_3", "DateTime64(3, 'UTC')"),
    ("dt64_5", "DateTime64(5, 'UTC')"),
    ("dt64_6", "DateTime64(6, 'UTC')"),
    ("dt64_7", "DateTime64(7, 'UTC')"),
    ("dt64_9", "DateTime64(9, 'UTC')"),
    ("dec32", "Decimal(9, 2)"),
    ("dec64", "Decimal(18, 4)"),
    ("dec128", "Decimal(38, 8)"),
    ("id", "UUID"),
    ("ip4", "IPv4"),
    ("ip6", "IPv6"),
    ("e8", "Enum8('b' = -2, 'a' = 1, 'c' = 10)"),
    ("e16", "Enum16('y' = -200, 'x' = 100, 'z' = 300)"),
    ("ni64", "Nullable(Int64)"),
    ("ns", "Nullable(String)"),
    ("lcs", "LowCardinality(String)"),
    ("lcns", "LowCardinality(Nullable(String))"),
    ("ai32", "Array(Int32)"),
    ("aani32", "Array(Array(Nullable(Int32)))"),
    ("tup_pos", "Tuple(Int32, String)"),
    ("tup_named", "Tuple(k Int32, v String)"),
    ("msi", "Map(String, Int64)"),
    ("mslcs", "Map(String, LowCardinality(String))"),
]

FULL_SCHEMA_SQL = ", ".join(f"{name} {dtype}" for name, dtype in FULL_COLUMNS)

# 4 rich rows covering edge values, pre-1970 Date32, NaN/+Inf/-Inf, UTF-8,
# NULLs, empty strings/containers, nested arrays, positional & named tuples, maps.
CH_FULL_INSERT_ROWS: list[str] = [
    (
        "(1, 1000, 100000, 1234567890123, -42, -1234, -123456, -9876543210, "
        "-17014118346046923173168730371588410572, 34028236692093846346337460743176821145, "
        "1.5, -2.25, true, 'hello\\tworld\\n', 'abc\\0\\0\\0\\0\\0', "
        "'2024-01-01', toDate32(-1000), toDateTime(1704067200), "
        "toDateTime64(1704067200.5, 1, 'UTC'), toDateTime64(1704067200.25, 2, 'UTC'), "
        "toDateTime64('2024-01-01 00:00:00.123', 3, 'UTC'), "
        "toDateTime64('2024-01-01 00:00:00.12345', 5, 'UTC'), "
        "toDateTime64('2024-01-01 00:00:00.123456', 6, 'UTC'), "
        "toDateTime64('2024-01-01 00:00:00.1234567', 7, 'UTC'), "
        "toDateTime64('2024-01-01 00:00:00.123456789', 9, 'UTC'), "
        "-12345.67, -9876543210.1234, -12345678901234567890.12345678, "
        "'550e8400-e29b-41d4-a716-446655440000', '192.168.1.42', '2001:db8::1', "
        "'a', 'y', 42, 'nonnull', "
        "'alpha', 'alpha', "
        "[10, -20, 30], [[1, NULL], []], "
        "(7, 'pos'), (99, 'one'), "
        "{'k1': 1, 'k2': -2}, {'m1': 'alpha', 'm2': 'beta'})"
    ),
    (
        "(0, 0, 0, 0, 0, 0, 0, 0, "
        "0, 0, "
        "nan, inf, false, '', '12345678', "
        "'1970-01-01', toDate32(0), toDateTime(0), "
        "toDateTime64(-0.5, 1, 'UTC'), toDateTime64(-0.25, 2, 'UTC'), "
        "toDateTime64(-0.125, 3, 'UTC'), "
        "toDateTime64(-0.12345, 5, 'UTC'), "
        "toDateTime64(-0.123456, 6, 'UTC'), "
        "toDateTime64(-0.1234567, 7, 'UTC'), "
        "toDateTime64(-0.123456789, 9, 'UTC'), "
        "0.00, 0.0000, 0.00000000, "
        "'00000000-0000-0000-0000-000000000000', '0.0.0.0', '::', "
        "'b', 'x', NULL, NULL, "
        "'', NULL, "
        "[], [], "
        "(0, ''), (0, ''), "
        "{}, {})"
    ),
    (
        "(255, 65535, 4294967295, 18446744073709551615, -128, -32768, -2147483648, -9223372036854775808, "
        "17014118346046923173168730371588410572, 340282366920938463463374607431768211455, "
        "inf, -inf, true, 'café 日本語', 'hi\\0world', "
        "toDate(65535), toDate32(120529), toDateTime(4294967295), "
        "toDateTime64(10.0, 1, 'UTC'), toDateTime64(2.00, 2, 'UTC'), "
        "toDateTime64('1970-01-01 00:00:00.500', 3, 'UTC'), "
        "toDateTime64('1970-01-01 00:00:00.00500', 5, 'UTC'), "
        "toDateTime64('1970-01-01 00:00:00.000500', 6, 'UTC'), "
        "toDateTime64('1970-01-01 00:00:00.0000700', 7, 'UTC'), "
        "toDateTime64('1970-01-01 00:00:00.000000009', 9, 'UTC'), "
        "9999999.99, 99999999999999.9999, 123456789012345678901234567890.12345678, "
        "'ffffffff-ffff-ffff-ffff-ffffffffffff', '255.255.255.255', '2001:db8:85a3::8a2e:370:7334', "
        "'c', 'z', -999, '', "
        "'gamma', 'gamma', "
        "[0], [[NULL]], "
        "(-1, 'end'), (-42, 'z'), "
        "{'solo': 7}, {'only': 'gamma'})"
    ),
    (
        "(1, 2, 3, 4, 127, 32767, 2147483647, 9223372036854775807, "
        "-1, 1, "
        "-inf, nan, false, 'backslash\\\\quote\"end', '\\0\\0\\0\\0\\0\\0\\0\\0', "
        "toDate(1), toDate32(-25567), toDateTime(1), "
        "toDateTime64(0.0, 1, 'UTC'), toDateTime64(0.00, 2, 'UTC'), "
        "toDateTime64(0.000, 3, 'UTC'), "
        "toDateTime64(0.00000, 5, 'UTC'), "
        "toDateTime64(0.000000, 6, 'UTC'), "
        "toDateTime64(0.0000000, 7, 'UTC'), "
        "toDateTime64(0.000000000, 9, 'UTC'), "
        "-1.01, -1.0001, -0.00000001, "
        "'01234567-89ab-cdef-0123-456789abcdef', '10.0.0.1', '::1', "
        "'a', 'x', 0, 'last', "
        "'beta', '', "
        "[], [[], [-42]], "
        "(1, 'a\\tb'), (2, 'w'), "
        "{'a': 0}, {'a': ''})"
    ),
]

BH_FULL_INSERT_ROWS: list[str] = [
    (
        "(1, 1000, 100000, 1234567890123, -42, -1234, -123456, -9876543210, "
        "-17014118346046923173168730371588410572, 34028236692093846346337460743176821145, "
        "1.5, -2.25, true, 'hello\\tworld\\n', 'abc\\0\\0\\0\\0\\0', "
        "'2024-01-01', '1967-04-07', 1704067200, "
        "'2024-01-01 00:00:00.5', '2024-01-01 00:00:00.25', "
        "'2024-01-01 00:00:00.123', "
        "'2024-01-01 00:00:00.12345', "
        "'2024-01-01 00:00:00.123456', "
        "'2024-01-01 00:00:00.1234567', "
        "'2024-01-01 00:00:00.123456789', "
        "'-12345.67', '-9876543210.1234', '-12345678901234567890.12345678', "
        "'550e8400-e29b-41d4-a716-446655440000', '192.168.1.42', '2001:db8::1', "
        "'a', 'y', 42, 'nonnull', "
        "'alpha', 'alpha', "
        "[10, -20, 30], [[1, NULL], []], "
        "(7, 'pos'), (99, 'one'), "
        "{'k1': 1, 'k2': -2}, {'m1': 'alpha', 'm2': 'beta'})"
    ),
    (
        "(0, 0, 0, 0, 0, 0, 0, 0, "
        "0, 0, "
        "nan, inf, false, '', '12345678', "
        "'1970-01-01', '1970-01-01', 0, "
        "'1969-12-31 23:59:59.5', '1969-12-31 23:59:59.75', "
        "'1969-12-31 23:59:59.875', "
        "'1969-12-31 23:59:59.87655', "
        "'1969-12-31 23:59:59.876544', "
        "'1969-12-31 23:59:59.8765433', "
        "'1969-12-31 23:59:59.876543211', "
        "'0.00', '0.0000', '0.00000000', "
        "'00000000-0000-0000-0000-000000000000', '0.0.0.0', '::', "
        "'b', 'x', NULL, NULL, "
        "'', NULL, "
        "[], [], "
        "(0, ''), (0, ''), "
        "{}, {})"
    ),
    (
        "(255, 65535, 4294967295, 18446744073709551615, -128, -32768, -2147483648, -9223372036854775808, "
        "17014118346046923173168730371588410572, 340282366920938463463374607431768211455, "
        "inf, -inf, true, 'café 日本語', 'hi\\0world', "
        "65535, '2299-12-31', 4294967295, "
        "'1970-01-01 00:00:10.0', '1970-01-01 00:00:02.00', "
        "'1970-01-01 00:00:00.500', "
        "'1970-01-01 00:00:00.00500', "
        "'1970-01-01 00:00:00.000500', "
        "'1970-01-01 00:00:00.0000700', "
        "'1970-01-01 00:00:00.000000009', "
        "'9999999.99', '99999999999999.9999', '123456789012345678901234567890.12345678', "
        "'ffffffff-ffff-ffff-ffff-ffffffffffff', '255.255.255.255', '2001:db8:85a3::8a2e:370:7334', "
        "'c', 'z', -999, '', "
        "'gamma', 'gamma', "
        "[0], [[NULL]], "
        "(-1, 'end'), (-42, 'z'), "
        "{'solo': 7}, {'only': 'gamma'})"
    ),
    (
        "(1, 2, 3, 4, 127, 32767, 2147483647, 9223372036854775807, "
        "-1, 1, "
        "-inf, nan, false, 'backslash\\\\quote\"end', '\\0\\0\\0\\0\\0\\0\\0\\0', "
        "1, '1900-01-01', 1, "
        "'1970-01-01 00:00:00.0', '1970-01-01 00:00:00.00', "
        "'1970-01-01 00:00:00.000', "
        "'1970-01-01 00:00:00.00000', "
        "'1970-01-01 00:00:00.000000', "
        "'1970-01-01 00:00:00.0000000', "
        "'1970-01-01 00:00:00.000000000', "
        "'-1.01', '-1.0001', '-0.00000001', "
        "'01234567-89ab-cdef-0123-456789abcdef', '10.0.0.1', '::1', "
        "'a', 'x', 0, 'last', "
        "'beta', '', "
        "[], [[], [-42]], "
        "(1, 'a\\tb'), (2, 'w'), "
        "{'a': 0}, {'a': ''})"
    ),
]

SIMPLE_SCHEMA = "id Int32, name String, val Float64"
SIMPLE_ROWS_SQL = "(1, 'alpha', 1.5), (2, 'beta', -2.25), (3, 'gamma', 0.0), (4, 'delta', 42.5)"

CH_CWD: str | None = None


def utc_env() -> dict[str, str]:
    """Always run clickhouse and bloodhouse in UTC so DST never shifts DateTime."""
    return {**os.environ, "TZ": "UTC"}


def sql_quote(s: str) -> str:
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def run_cmd(cmd: list[str], data: bytes = b"", timeout: int = 60) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        cmd,
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
        env=utc_env(),
    )


def ch_local(args: list[str], data: bytes = b"", timeout: int = 60) -> subprocess.CompletedProcess[bytes]:
    extra: list[str] = []
    if CH_CWD is not None:
        db_path = os.path.join(CH_CWD, f"db_{time.monotonic_ns()}")
        extra = ["--path", db_path]
    return subprocess.run(
        [CH_BIN, "local", *extra, *args],
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
        cwd=CH_CWD,
        env=utc_env(),
    )


def bh_local(args: list[str], data: bytes = b"", timeout: int = 60) -> subprocess.CompletedProcess[bytes]:
    return run_cmd([BH_LOCAL, *args], data=data, timeout=timeout)


def check_no_crash(res: subprocess.CompletedProcess[bytes], label: str) -> None:
    if res.returncode < 0:
        raise AssertionError(
            f"{label}: killed by signal {-res.returncode}\n"
            f"stderr={res.stderr.decode('utf-8', errors='replace')!r}"
        )


def must_ok(res: subprocess.CompletedProcess[bytes], label: str) -> bytes:
    check_no_crash(res, label)
    if res.returncode != 0:
        raise AssertionError(
            f"{label}: exit={res.returncode}\n"
            f"stderr={res.stderr.decode('utf-8', errors='replace')}\n"
            f"stdout_len={len(res.stdout)}"
        )
    return res.stdout


def must_fail(res: subprocess.CompletedProcess[bytes], label: str, *, expected_substr: str | None = None) -> str:
    check_no_crash(res, label)
    if res.returncode == 0:
        raise AssertionError(
            f"{label}: expected non-zero exit, got 0\n"
            f"stdout={res.stdout[:200]!r}\n"
            f"stderr={res.stderr[:200]!r}"
        )
    err_text = res.stderr.decode("utf-8", errors="replace")
    if expected_substr is not None and expected_substr not in err_text:
        raise AssertionError(
            f"{label}: expected stderr to contain {expected_substr!r}, got:\n{err_text}"
        )
    return err_text


def assert_tsv_eq(actual: bytes, expected: bytes, label: str, col_names: list[str] | None = None) -> None:
    if actual != expected:
        names = col_names if col_names is not None else [c[0] for c in FULL_COLUMNS]
        act_lines = actual.decode("utf-8", errors="replace").splitlines()
        exp_lines = expected.decode("utf-8", errors="replace").splitlines()
        diff_lines = [f"{label}: TSV mismatch (actual {len(act_lines)} lines, expected {len(exp_lines)} lines)"]
        for idx in range(max(len(act_lines), len(exp_lines))):
            a = act_lines[idx] if idx < len(act_lines) else "<EOF>"
            e = exp_lines[idx] if idx < len(exp_lines) else "<EOF>"
            if a != e:
                diff_lines.append(f"  row {idx}:")
                a_cols = a.split("\t")
                e_cols = e.split("\t")
                if len(a_cols) != len(e_cols):
                    diff_lines.append(f"    col count: actual={len(a_cols)} expected={len(e_cols)}")
                for ci in range(max(len(a_cols), len(e_cols))):
                    ac = a_cols[ci] if ci < len(a_cols) else "<MISSING>"
                    ec = e_cols[ci] if ci < len(e_cols) else "<MISSING>"
                    if ac != ec:
                        cname = names[ci] if ci < len(names) else f"c{ci}"
                        diff_lines.append(f"    col {ci} ({cname}): actual={ac!r} expected={ec!r}")
                if len(diff_lines) > 40:
                    diff_lines.append("    ... (truncated)")
                    break
        raise AssertionError("\n".join(diff_lines))


def run_test(name: str, fn: Callable[[], None]) -> None:
    global PASSED
    try:
        fn()
        PASSED += 1
        print(f"  [PASS] {name}")
    except Exception as exc:  # noqa: BLE001
        FAILURES.append(f"{name}: {exc}")
        print(f"  [FAIL] {name}\n         {exc}")


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_for_server(port: int, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1.0)
            conn.request("GET", "/ping")
            resp = conn.getresponse()
            body = resp.read()
            conn.close()
            if resp.status == 200 and body.strip() == b"Ok.":
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"bloodhouse-server did not become ready on port {port} within {timeout}s")


def http_req(
    port: int,
    method: str,
    path: str,
    body: bytes = b"",
    headers: dict[str, str] | None = None,
    timeout: float = 30.0,
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, hdrs, data
    finally:
        conn.close()


def seed_ch_full_script() -> str:
    return (
        f"CREATE TABLE t ({FULL_SCHEMA_SQL}) ENGINE = Memory; "
        f"INSERT INTO t VALUES {', '.join(CH_FULL_INSERT_ROWS)}; "
    )


def ch_canonical_tsv() -> bytes:
    sql = seed_ch_full_script() + "SELECT * FROM t ORDER BY u64 FORMAT TabSeparated"
    return must_ok(ch_local(["--multiquery", "--query", sql]), "ch canonical full TSV")


def ch_export_parquet_file(
    out_path: str,
    *,
    codec: str = "snappy",
    use_v2: int = 0,
    use_dict: int = 1,
    row_group_size: int = 1048576,
    empty: bool = False,
    write_checksums: int = 1,
) -> None:
    where = "WHERE 0" if empty else ""
    dict_setting = "" if use_dict else "output_format_parquet_max_dictionary_size=0, "
    settings = (
        f"output_format_parquet_compression_method='{codec}', "
        f"output_format_parquet_use_data_page_v2={use_v2}, "
        f"{dict_setting}"
        f"output_format_parquet_row_group_size={row_group_size}, "
        f"output_format_parquet_write_checksums={write_checksums}"
    )
    sql = (
        seed_ch_full_script()
        + f"SELECT * FROM t {where} ORDER BY u64 FORMAT Parquet SETTINGS {settings}"
    )
    data = must_ok(
        ch_local(["--multiquery", "--query", sql]),
        f"ch export parquet codec={codec} v2={use_v2} dict={use_dict} rg={row_group_size} empty={empty}",
    )
    with open(out_path, "wb") as f:
        f.write(data)


def ch_verify_parquet_to_tsv(
    pq_path: str,
    schema_sql: str,
    order_by: str,
    label: str,
    *,
    check_describe: bool = True,
    expected_cols: list[str] | None = None,
) -> bytes:
    """Read a Parquet file in ClickHouse 27.1 with strict verification settings."""
    if check_describe:
        desc_sql = f"DESCRIBE file({sql_quote(pq_path)}, 'Parquet') SETTINGS {CH_VERIFY_SETTINGS}"
        desc_out = must_ok(ch_local(["--query", desc_sql]), f"{label} CH DESCRIBE file()")
        desc_text = desc_out.decode("utf-8", errors="replace")
        assert len(desc_text.strip()) > 0, f"{label}: empty DESCRIBE file() output"
        if expected_cols:
            for col in expected_cols:
                assert col in desc_text, f"{label}: column {col!r} missing from DESCRIBE:\n{desc_text}"

    sql = (
        f"CREATE TABLE verify_t ({schema_sql}) ENGINE = Memory; "
        f"INSERT INTO verify_t FROM INFILE {sql_quote(pq_path)} FORMAT Parquet; "
        f"SELECT * FROM verify_t ORDER BY {order_by} FORMAT TabSeparated"
    )
    return must_ok(
        ch_local(["--multiquery", "--query", f"SET {CH_VERIFY_SETTINGS}; " + sql]),
        f"{label} CH verify parquet",
    )


def make_bh_full_table(db_dir: str, table: str = "t") -> None:
    os.makedirs(db_dir, exist_ok=True)
    create_sql = f"CREATE TABLE {table} ({FULL_SCHEMA_SQL}) ENGINE = MergeTree ORDER BY tuple()"
    must_ok(bh_local(["--path", db_dir, "-q", create_sql]), f"BH CREATE {table}")


def seed_bh_full_table(db_dir: str, table: str = "t") -> None:
    make_bh_full_table(db_dir, table)
    # Split into two INSERTs to exercise multi-part reads.
    for idx in range(0, len(BH_FULL_INSERT_ROWS), 2):
        batch = ", ".join(BH_FULL_INSERT_ROWS[idx : idx + 2])
        must_ok(
            bh_local(["--path", db_dir, "-q", f"INSERT INTO {table} VALUES {batch}"]),
            f"BH INSERT {table} batch {idx}",
        )


def make_bh_simple_table(db_dir: str, table: str = "s") -> None:
    os.makedirs(db_dir, exist_ok=True)
    must_ok(
        bh_local([
            "--path", db_dir, "-q",
            f"CREATE TABLE {table} ({SIMPLE_SCHEMA}) ENGINE = MergeTree ORDER BY id",
        ]),
        f"BH CREATE {table}",
    )
    must_ok(
        bh_local(["--path", db_dir, "-q", f"INSERT INTO {table} VALUES {SIMPLE_ROWS_SQL}"]),
        f"BH INSERT {table}",
    )


# ==============================================================================
# Section A: Bidirectional ClickHouse 27.1 Parquet
# ==============================================================================


def section_a_parquet_interop(tmp_dir: str, ref_tsv: bytes) -> None:
    print("\n=== Section A: Bidirectional ClickHouse 27.1 Parquet ===")
    bh_src = os.path.join(tmp_dir, "a_bh_src")
    seed_bh_full_table(bh_src)
    full_col_names = [c[0] for c in FULL_COLUMNS]

    # A1. BH -> CH via `-f Parquet`, `SELECT ... FORMAT Parquet`, `INTO OUTFILE`
    def _bh_to_ch_flag() -> None:
        out_path = os.path.join(tmp_dir, "a_bh_flag.parquet")
        data = must_ok(
            bh_local(["--path", bh_src, "-f", "Parquet", "-q", "SELECT * FROM t ORDER BY u64"]),
            "A.BH->CH.-f_Parquet",
        )
        assert data[:4] == b"PAR1" and data[-4:] == b"PAR1", "missing PAR1 magic"
        with open(out_path, "wb") as f:
            f.write(data)
        tsv = ch_verify_parquet_to_tsv(
            out_path, FULL_SCHEMA_SQL, "u64", "A.BH->CH.-f_Parquet",
            expected_cols=full_col_names,
        )
        assert_tsv_eq(tsv, ref_tsv, "A.BH->CH.-f_Parquet")

    def _bh_to_ch_sql_format() -> None:
        out_path = os.path.join(tmp_dir, "a_bh_sqlfmt.parquet")
        data = must_ok(
            bh_local(["--path", bh_src, "-q", "SELECT * FROM t ORDER BY u64 FORMAT Parquet"]),
            "A.BH->CH.SQL_FORMAT",
        )
        assert data[:4] == b"PAR1" and data[-4:] == b"PAR1", "missing PAR1 magic"
        with open(out_path, "wb") as f:
            f.write(data)
        tsv = ch_verify_parquet_to_tsv(
            out_path, FULL_SCHEMA_SQL, "u64", "A.BH->CH.SQL_FORMAT",
            expected_cols=full_col_names,
        )
        assert_tsv_eq(tsv, ref_tsv, "A.BH->CH.SQL_FORMAT")

    def _bh_to_ch_outfile() -> None:
        out_path = os.path.join(tmp_dir, "a_bh_outfile.parquet")
        stdout = must_ok(
            bh_local([
                "--path", bh_src, "-q",
                f"SELECT * FROM t ORDER BY u64 INTO OUTFILE {sql_quote(out_path)} FORMAT Parquet",
            ]),
            "A.BH->CH.INTO_OUTFILE",
        )
        assert stdout == b"", f"expected empty stdout for INTO OUTFILE, got {len(stdout)} bytes"
        with open(out_path, "rb") as f:
            data = f.read()
        assert data[:4] == b"PAR1" and data[-4:] == b"PAR1", "missing PAR1 magic"
        tsv = ch_verify_parquet_to_tsv(
            out_path, FULL_SCHEMA_SQL, "u64", "A.BH->CH.INTO_OUTFILE",
            expected_cols=full_col_names,
        )
        assert_tsv_eq(tsv, ref_tsv, "A.BH->CH.INTO_OUTFILE")

    def _bh_to_ch_empty() -> None:
        out_path = os.path.join(tmp_dir, "a_bh_empty.parquet")
        data = must_ok(
            bh_local(["--path", bh_src, "-q", "SELECT * FROM t WHERE 0 FORMAT Parquet"]),
            "A.BH->CH.0row",
        )
        assert data[:4] == b"PAR1" and data[-4:] == b"PAR1", "missing PAR1 magic on 0-row parquet"
        with open(out_path, "wb") as f:
            f.write(data)
        tsv = ch_verify_parquet_to_tsv(
            out_path, FULL_SCHEMA_SQL, "u64", "A.BH->CH.0row",
            expected_cols=full_col_names,
        )
        assert tsv == b"", f"expected 0 rows from CH, got {tsv!r}"

    def _bh_to_ch_multi_rg() -> None:
        multi_dir = os.path.join(tmp_dir, "a_bh_multi200")
        os.makedirs(multi_dir, exist_ok=True)
        schema = "id Int32, grp LowCardinality(String), val Int64, label String"
        must_ok(
            bh_local(["--path", multi_dir, "-q", f"CREATE TABLE m ({schema}) ENGINE = MergeTree ORDER BY id"]),
            "A.BH->CH.multi200 CREATE",
        )
        values = ", ".join(
            f"({i}, 'g{i % 7}', {i * 100 - 5000}, 'row_{i}')"
            for i in range(200)
        )
        must_ok(
            bh_local(["--path", multi_dir, "-q", f"INSERT INTO m VALUES {values}"]),
            "A.BH->CH.multi200 INSERT",
        )
        out_path = os.path.join(tmp_dir, "a_bh_multi200.parquet")
        data = must_ok(
            bh_local(["--path", multi_dir, "-q", "SELECT * FROM m ORDER BY id FORMAT Parquet"]),
            "A.BH->CH.multi200 EXPORT",
        )
        assert data[:4] == b"PAR1" and data[-4:] == b"PAR1"
        with open(out_path, "wb") as f:
            f.write(data)
        ch_tsv = ch_verify_parquet_to_tsv(
            out_path, schema, "id", "A.BH->CH.multi200",
            expected_cols=["id", "grp", "val", "label"],
        )
        bh_tsv = must_ok(
            bh_local(["--path", multi_dir, "-q", "SELECT * FROM m ORDER BY id FORMAT TabSeparated"]),
            "A.BH->CH.multi200 BH TSV",
        )
        assert_tsv_eq(ch_tsv, bh_tsv, "A.BH->CH.multi200", col_names=["id", "grp", "val", "label"])

    run_test("A.BH->CH.full.-f_Parquet", _bh_to_ch_flag)
    run_test("A.BH->CH.full.SQL_FORMAT_Parquet", _bh_to_ch_sql_format)
    run_test("A.BH->CH.full.INTO_OUTFILE", _bh_to_ch_outfile)
    run_test("A.BH->CH.0row", _bh_to_ch_empty)
    run_test("A.BH->CH.multi_row_200", _bh_to_ch_multi_rg)

    # A2. CH 27.1 -> BH across all 6 codecs, V1/V2 pages, plain/dict, multi-row-group, 0-row
    ch_matrix: list[tuple[str, str, int, int, int, bool]] = []
    for codec in PARQUET_CODECS:
        ch_matrix.append((f"codec_{codec}_v1_dict", codec, 0, 1, 1048576, False))
    ch_matrix.extend([
        ("v2_plain_snappy", "snappy", 1, 0, 1048576, False),
        ("v2_dict_zstd", "zstd", 1, 1, 1048576, False),
        ("v1_plain_none", "none", 0, 0, 1048576, False),
        ("multi_rg2_v1_zstd", "zstd", 0, 1, 2, False),
        ("multi_rg2_v2_lz4", "lz4", 1, 1, 2, False),
        ("empty_0row", "snappy", 0, 1, 1048576, True),
    ])

    for label, codec, v2, use_dict, rg_size, is_empty in ch_matrix:
        def _test_ch_to_bh(
            lbl: str = label,
            c: str = codec,
            v: int = v2,
            d: int = use_dict,
            rg: int = rg_size,
            emp: bool = is_empty,
        ) -> None:
            pq_path = os.path.join(tmp_dir, f"a_ch_{lbl}.parquet")
            ch_export_parquet_file(pq_path, codec=c, use_v2=v, use_dict=d, row_group_size=rg, empty=emp)

            # 1) DESCRIBE file() (schema inference) + inferred row count
            desc = must_ok(
                bh_local(["-q", f"DESCRIBE file({sql_quote(pq_path)})"]),
                f"A.CH->BH.{lbl} DESCRIBE",
            ).decode("utf-8", errors="replace")
            for col in full_col_names:
                assert col in desc, f"A.CH->BH.{lbl}: column {col!r} missing in DESCRIBE:\n{desc}"
            expected = b"" if emp else ref_tsv
            expected_rows = b"0" if emp else str(len(expected.strip().splitlines())).encode("ascii")
            inferred_cnt = must_ok(
                bh_local(["-q", f"SELECT count() FROM file({sql_quote(pq_path)}) FORMAT TabSeparated"]),
                f"A.CH->BH.{lbl} inferred count()",
            ).strip()
            assert inferred_cnt == expected_rows, f"A.CH->BH.{lbl} inferred count: {inferred_cnt!r} != {expected_rows!r}"

            # 2) Schema-guided file(path, 'Parquet', structure) — Parquet has no logical type for
            #    Int128/UInt128/IPv4/IPv6/DateTime64(1,2,5,7), so explicit structure verifies exact typed parity.
            full_struct = ", ".join(f"{name} {dtype}" for name, dtype in FULL_COLUMNS)
            bh_file_tsv = must_ok(
                bh_local([
                    "-q",
                    f"SELECT * FROM file({sql_quote(pq_path)}, 'Parquet', {sql_quote(full_struct)}) ORDER BY u64 FORMAT TabSeparated",
                ]),
                f"A.CH->BH.{lbl} file(structure)",
            )
            assert_tsv_eq(bh_file_tsv, expected, f"A.CH->BH.{lbl} file(structure)")

            # 3) INSERT ... FROM INFILE
            dst = os.path.join(tmp_dir, f"a_ch_dst_{lbl}")
            make_bh_full_table(dst)
            must_ok(
                bh_local([
                    "--path", dst, "-q",
                    f"INSERT INTO t FROM INFILE {sql_quote(pq_path)} FORMAT Parquet",
                ]),
                f"A.CH->BH.{lbl} INFILE",
            )
            bh_tbl_tsv = must_ok(
                bh_local(["--path", dst, "-q", "SELECT * FROM t ORDER BY u64 FORMAT TabSeparated"]),
                f"A.CH->BH.{lbl} SELECT after INFILE",
            )
            assert_tsv_eq(bh_tbl_tsv, expected, f"A.CH->BH.{lbl} INFILE")

        run_test(f"A.CH->BH.{label}", _test_ch_to_bh)

    # A3. Column matching: reordered named columns & projected subset in file() / INFILE
    def _col_match_reordered_and_subset() -> None:
        pq_path = os.path.join(tmp_dir, "a_colmatch.parquet")
        ch_export_parquet_file(pq_path, codec="zstd", use_v2=0, use_dict=1, row_group_size=2)

        # Subset projection via file()
        got_sub = must_ok(
            bh_local(["-q", f"SELECT s, u64, b FROM file({sql_quote(pq_path)}) ORDER BY u64 FORMAT TabSeparated"]),
            "A.colmatch.file_subset",
        )
        exp_sub = must_ok(
            ch_local([
                "--multiquery", "--query",
                seed_ch_full_script() + "SELECT s, u64, b FROM t ORDER BY u64 FORMAT TabSeparated",
            ]),
            "A.colmatch.ch_subset",
        )
        assert_tsv_eq(got_sub, exp_sub, "A.colmatch.file_subset", col_names=["s", "u64", "b"])

        # Reordered named columns via INSERT ... (col_list) FROM INFILE
        dst = os.path.join(tmp_dir, "a_colmatch_dst")
        os.makedirs(dst, exist_ok=True)
        sub_schema = "s String, b Bool, u64 UInt64"
        must_ok(
            bh_local(["--path", dst, "-q", f"CREATE TABLE sub ({sub_schema}) ENGINE = MergeTree ORDER BY u64"]),
            "A.colmatch.CREATE_sub",
        )
        must_ok(
            bh_local([
                "--path", dst, "-q",
                f"INSERT INTO sub (s, b, u64) FROM INFILE {sql_quote(pq_path)} FORMAT Parquet",
            ]),
            "A.colmatch.INFILE_reordered",
        )
        got_in = must_ok(
            bh_local(["--path", dst, "-q", "SELECT s, u64, b FROM sub ORDER BY u64 FORMAT TabSeparated"]),
            "A.colmatch.SELECT_sub",
        )
        assert_tsv_eq(got_in, exp_sub, "A.colmatch.INFILE_reordered", col_names=["s", "u64", "b"])

    run_test("A.colmatch.reordered_and_projected_subset", _col_match_reordered_and_subset)


# ==============================================================================
# Section B: SELECT ... INTO OUTFILE Matrix
# ==============================================================================


def section_b_into_outfile(tmp_dir: str) -> None:
    print("\n=== Section B: SELECT ... INTO OUTFILE Matrix ===")
    db_dir = os.path.join(tmp_dir, "b_db")
    make_bh_simple_table(db_dir)

    # Expected CH TSV for simple table
    expected_simple_tsv = must_ok(
        bh_local(["--path", db_dir, "-q", "SELECT id, name, val FROM s ORDER BY id FORMAT TabSeparated"]),
        "B.ref_tsv",
    )

    ext_map = {
        "TabSeparated": ".tsv",
        "TabSeparatedWithNames": ".tsvwn",
        "CSV": ".csv",
        "JSONEachRow": ".jsonl",
        "RowBinary": ".rowbin",
        "Native": ".native",
        "Arrow": ".arrow",
        "ArrowStream": ".arrows",
        "Parquet": ".parquet",
    }

    # B1. All 9 formats, verify stdout is 0 bytes and CH reads each back cleanly
    for fmt in ALL_9_FORMATS:
        def _test_outfile_fmt(f: str = fmt) -> None:
            out_path = os.path.join(tmp_dir, f"b_out_{f.lower()}{ext_map[f]}")
            stdout = must_ok(
                bh_local([
                    "--path", db_dir, "-q",
                    f"SELECT id, name, val FROM s ORDER BY id INTO OUTFILE {sql_quote(out_path)} FORMAT {f}",
                ]),
                f"B.INTO_OUTFILE.{f}",
            )
            assert stdout == b"", f"B.INTO_OUTFILE.{f}: expected 0-byte stdout, got {len(stdout)} bytes"
            assert os.path.isfile(out_path) and os.path.getsize(out_path) > 0, f"{out_path} missing or empty"

            if f == "Parquet":
                with open(out_path, "rb") as fh:
                    head = fh.read(4)
                assert head == b"PAR1", f"B.INTO_OUTFILE.Parquet: expected PAR1 magic, got {head!r}"

            # Read back in ClickHouse 27.1 and compare against expected_simple_tsv
            ch_sql = (
                f"CREATE TABLE rt ({SIMPLE_SCHEMA}) ENGINE = Memory; "
                f"INSERT INTO rt FROM INFILE {sql_quote(out_path)} FORMAT {f}; "
                "SELECT id, name, val FROM rt ORDER BY id FORMAT TabSeparated"
            )
            ch_tsv = must_ok(ch_local(["--multiquery", "--query", ch_sql]), f"B.CH_read.{f}")
            assert_tsv_eq(ch_tsv, expected_simple_tsv, f"B.INTO_OUTFILE.{f}", col_names=["id", "name", "val"])

        run_test(f"B.INTO_OUTFILE.format.{fmt}", _test_outfile_fmt)

    # B2. UNION ALL + ORDER BY + LIMIT ... INTO OUTFILE
    def _test_union_order_limit_outfile() -> None:
        out_path = os.path.join(tmp_dir, "b_union_limit.tsv")
        sql = (
            "SELECT * FROM ("
            "SELECT id, name FROM s WHERE id <= 2 "
            "UNION ALL "
            "SELECT id, name FROM s WHERE id >= 3"
            f") ORDER BY id LIMIT 3 INTO OUTFILE {sql_quote(out_path)} FORMAT TabSeparated"
        )
        stdout = must_ok(bh_local(["--path", db_dir, "-q", sql]), "B.union_limit")
        assert stdout == b"", f"expected empty stdout, got {stdout!r}"
        with open(out_path, "rb") as fh:
            got = fh.read()
        exp = must_ok(
            bh_local(["--path", db_dir, "-q", "SELECT id, name FROM s ORDER BY id LIMIT 3 FORMAT TabSeparated"]),
            "B.union_limit_ref",
        )
        assert_tsv_eq(got, exp, "B.union_limit", col_names=["id", "name"])

    run_test("B.INTO_OUTFILE.UNION_ALL_ORDER_LIMIT", _test_union_order_limit_outfile)

    # B3. Non-clobber (Code 504 FILE_ALREADY_EXISTS) & TRUNCATE overwrite
    def _test_non_clobber_and_truncate() -> None:
        out_path = os.path.join(tmp_dir, "b_clobber.tsv")
        sentinel = b"ORIGINAL_DO_NOT_CLOBBER\n"
        with open(out_path, "wb") as fh:
            fh.write(sentinel)

        # Without TRUNCATE -> must fail with Code 504 and keep original bytes
        err = must_fail(
            bh_local([
                "--path", db_dir, "-q",
                f"SELECT id, name FROM s ORDER BY id INTO OUTFILE {sql_quote(out_path)} FORMAT TabSeparated",
            ]),
            "B.non_clobber",
            expected_substr="504",
        )
        assert "FILE_ALREADY_EXISTS" in err or "504" in err, f"unexpected error: {err}"
        with open(out_path, "rb") as fh:
            assert fh.read() == sentinel, "original file contents were modified without TRUNCATE!"

        # With TRUNCATE -> must succeed and replace contents
        stdout = must_ok(
            bh_local([
                "--path", db_dir, "-q",
                f"SELECT id, name, val FROM s ORDER BY id INTO OUTFILE {sql_quote(out_path)} TRUNCATE FORMAT TabSeparated",
            ]),
            "B.truncate_overwrite",
        )
        assert stdout == b""
        with open(out_path, "rb") as fh:
            replaced = fh.read()
        assert_tsv_eq(replaced, expected_simple_tsv, "B.truncate_overwrite", col_names=["id", "name", "val"])

    run_test("B.INTO_OUTFILE.non_clobber_504_and_TRUNCATE", _test_non_clobber_and_truncate)

    # B4. Explicit compression + extension auto-detection, verified by ClickHouse 27.1
    comp_cases: list[tuple[str, str, str, str]] = [
        ("explicit_none_tsv", "b_comp_none.tsv", "COMPRESSION 'none'", "TabSeparated"),
        ("explicit_gzip_tsv", "b_comp_gz.out", "COMPRESSION 'gzip'", "TabSeparated"),
        ("explicit_zstd_tsv", "b_comp_zst.out", "COMPRESSION 'zstd'", "TabSeparated"),
        ("auto_tsv_gz", "b_auto.tsv.gz", "", "TabSeparated"),
        ("auto_csv_zst", "b_auto.csv.zst", "", "CSV"),
        ("auto_parquet_gz", "b_auto.parquet.gz", "", "Parquet"),
        ("auto_parquet_zst", "b_auto.parquet.zst", "", "Parquet"),
    ]
    for label, fname, comp_clause, fmt in comp_cases:
        def _test_comp(lbl: str = label, fn: str = fname, cc: str = comp_clause, f: str = fmt) -> None:
            out_path = os.path.join(tmp_dir, fn)
            sql = f"SELECT id, name, val FROM s ORDER BY id INTO OUTFILE {sql_quote(out_path)} {cc} FORMAT {f}"
            stdout = must_ok(bh_local(["--path", db_dir, "-q", sql]), f"B.comp.{lbl}")
            assert stdout == b"", f"B.comp.{lbl}: expected empty stdout"
            assert os.path.getsize(out_path) > 0

            with open(out_path, "rb") as fh:
                magic = fh.read(4)
            if "gzip" in cc or fn.endswith(".gz"):
                assert magic[:2] == b"\x1f\x8b", f"B.comp.{lbl}: expected gzip magic, got {magic!r}"
                ch_comp = "COMPRESSION 'gzip'"
            elif "zstd" in cc or fn.endswith(".zst"):
                assert magic == b"\x28\xb5\x2f\xfd", f"B.comp.{lbl}: expected zstd magic, got {magic!r}"
                ch_comp = "COMPRESSION 'zstd'"
            else:
                ch_comp = "COMPRESSION 'none'"

            ch_sql = (
                f"CREATE TABLE rt ({SIMPLE_SCHEMA}) ENGINE = Memory; "
                f"INSERT INTO rt FROM INFILE {sql_quote(out_path)} {ch_comp} FORMAT {f}; "
                "SELECT id, name, val FROM rt ORDER BY id FORMAT TabSeparated"
            )
            ch_tsv = must_ok(ch_local(["--multiquery", "--query", ch_sql]), f"B.comp.CH.{lbl}")
            assert_tsv_eq(ch_tsv, expected_simple_tsv, f"B.comp.{lbl}", col_names=["id", "name", "val"])

        run_test(f"B.INTO_OUTFILE.compression.{label}", _test_comp)


# ==============================================================================
# Section C: Live dist/bloodhouse-server HTTP Tests
# ==============================================================================


def section_c_http_server(tmp_dir: str) -> None:
    print("\n=== Section C: Live dist/bloodhouse-server HTTP Tests ===")
    port = find_free_port()
    data_dir = os.path.join(tmp_dir, "c_http_data")
    os.makedirs(data_dir, exist_ok=True)
    proc = subprocess.Popen(
        [
            BH_SERVER,
            "--host", "127.0.0.1",
            "--port", str(port),
            "--path", data_dir,
            "--merge-threads", "0",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=utc_env(),
    )
    try:
        wait_for_server(port, timeout=10.0)

        # Seed table `t` via HTTP
        st, _, body = http_req(
            port, "POST", "/",
            body=f"CREATE TABLE t ({SIMPLE_SCHEMA}) ENGINE = MergeTree ORDER BY id".encode("utf-8"),
        )
        assert st == 200, f"CREATE t failed: {st} {body!r}"
        st, _, body = http_req(
            port, "POST", "/",
            body=f"INSERT INTO t VALUES {SIMPLE_ROWS_SQL}".encode("utf-8"),
        )
        assert st == 200, f"INSERT t failed: {st} {body!r}"
        st, _, ref_tsv = http_req(
            port, "GET",
            "/?query=" + urllib.parse.quote("SELECT id, name, val FROM t ORDER BY id FORMAT TabSeparated", safe=""),
        )
        assert st == 200

        # C1. GET /?query=...&default_format=Parquet
        def _http_get_parquet() -> None:
            q = urllib.parse.quote("SELECT * FROM t ORDER BY id", safe="")
            status, hdrs, data = http_req(port, "GET", f"/?query={q}&default_format=Parquet")
            assert status == 200, f"GET Parquet: status={status} body={data[:200]!r}"
            assert hdrs.get("x-clickhouse-format") == "Parquet", (
                f"expected X-ClickHouse-Format: Parquet, got {hdrs.get('x-clickhouse-format')!r}"
            )
            assert data[:4] == b"PAR1" and data[-4:] == b"PAR1", "GET Parquet missing PAR1 magic"
            pq_path = os.path.join(tmp_dir, "c_http_get.parquet")
            with open(pq_path, "wb") as fh:
                fh.write(data)
            ch_tsv = ch_verify_parquet_to_tsv(
                pq_path, SIMPLE_SCHEMA, "id", "C.HTTP.GET.Parquet",
                expected_cols=["id", "name", "val"],
            )
            assert_tsv_eq(ch_tsv, ref_tsv, "C.HTTP.GET.Parquet", col_names=["id", "name", "val"])

        # C2. POST /?query=INSERT+INTO+t2+FORMAT+Parquet with CH-generated Parquet
        def _http_post_insert_parquet() -> None:
            st0, _, b0 = http_req(
                port, "POST", "/",
                body=f"CREATE TABLE t2 ({SIMPLE_SCHEMA}) ENGINE = MergeTree ORDER BY id".encode("utf-8"),
            )
            assert st0 == 200, f"CREATE t2 failed: {st0} {b0!r}"
            ch_pq = must_ok(
                ch_local([
                    "--multiquery", "--query",
                    f"CREATE TABLE s ({SIMPLE_SCHEMA}) ENGINE = Memory; "
                    f"INSERT INTO s VALUES {SIMPLE_ROWS_SQL}; "
                    "SELECT * FROM s ORDER BY id FORMAT Parquet",
                ]),
                "C.CH_gen_parquet",
            )
            q = urllib.parse.quote("INSERT INTO t2 FORMAT Parquet", safe="")
            st1, _, b1 = http_req(port, "POST", f"/?query={q}", body=ch_pq)
            assert st1 == 200, f"POST INSERT Parquet failed: {st1} {b1!r}"
            sel_q = urllib.parse.quote("SELECT id, name, val FROM t2 ORDER BY id FORMAT TabSeparated", safe="")
            st2, _, got_tsv = http_req(port, "GET", f"/?query={sel_q}")
            assert st2 == 200, f"SELECT t2 failed: {st2} {got_tsv!r}"
            assert_tsv_eq(got_tsv, ref_tsv, "C.HTTP.POST.INSERT.Parquet", col_names=["id", "name", "val"])

        # C3. Security guard: INTO OUTFILE forbidden over HTTP (GET & POST -> 400 + Code: 48)
        def _http_security_guard_get() -> None:
            evil_path = os.path.join(tmp_dir, "evil_get.tsv")
            q = urllib.parse.quote(f"SELECT 1 INTO OUTFILE {sql_quote(evil_path)}", safe="")
            status, _, data = http_req(port, "GET", f"/?query={q}")
            body_text = data.decode("utf-8", errors="replace")
            assert status == 400, f"GET INTO OUTFILE expected 400, got {status}: {body_text}"
            assert "Code: 48" in body_text, f"GET INTO OUTFILE expected 'Code: 48', got: {body_text}"
            assert not os.path.exists(evil_path), f"SECURITY FAILURE: {evil_path} was created via HTTP GET!"

        def _http_security_guard_post() -> None:
            evil_path = os.path.join(tmp_dir, "evil_post.tsv")
            sql = f"SELECT 1 INTO OUTFILE {sql_quote(evil_path)}".encode("utf-8")
            status, _, data = http_req(port, "POST", "/", body=sql)
            body_text = data.decode("utf-8", errors="replace")
            assert status == 400, f"POST INTO OUTFILE expected 400, got {status}: {body_text}"
            assert "Code: 48" in body_text, f"POST INTO OUTFILE expected 'Code: 48', got: {body_text}"
            assert not os.path.exists(evil_path), f"SECURITY FAILURE: {evil_path} was created via HTTP POST!"

        run_test("C.HTTP.GET.default_format=Parquet", _http_get_parquet)
        run_test("C.HTTP.POST.INSERT_Parquet", _http_post_insert_parquet)
        run_test("C.HTTP.security_guard.GET_INTO_OUTFILE_Code48", _http_security_guard_get)
        run_test("C.HTTP.security_guard.POST_INTO_OUTFILE_Code48", _http_security_guard_post)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


# ==============================================================================
# Section D: Generalized file(), DESCRIBE file(), and INSERT ... FROM INFILE
# ==============================================================================


def section_d_file_table_fn(tmp_dir: str) -> None:
    print("\n=== Section D: Generalized file(), DESCRIBE file(), INSERT ... FROM INFILE ===")
    db_dir = os.path.join(tmp_dir, "d_db")
    make_bh_simple_table(db_dir)
    expected_tsv = must_ok(
        bh_local(["--path", db_dir, "-q", "SELECT id, name, val FROM s ORDER BY id FORMAT TabSeparated"]),
        "D.ref_tsv",
    )

    # Generate all 9 format files using ClickHouse 27.1 (neutral oracle writer)
    fmt_files: dict[str, str] = {}
    ext_by_fmt = {
        "Parquet": ".parquet",
        "Arrow": ".arrow",
        "ArrowStream": ".arrows",
        "Native": ".native",
        "TabSeparated": ".tsv",
        "TabSeparatedWithNames": ".tsvwn",
        "CSV": ".csv",
        "JSONEachRow": ".jsonl",
        "RowBinary": ".rowbin",
    }
    for fmt, ext in ext_by_fmt.items():
        path = os.path.join(tmp_dir, f"d_src_{fmt.lower()}{ext}")
        data = must_ok(
            ch_local([
                "--multiquery", "--query",
                f"CREATE TABLE s ({SIMPLE_SCHEMA}) ENGINE = Memory; "
                f"INSERT INTO s VALUES {SIMPLE_ROWS_SQL}; "
                f"SELECT id, name, val FROM s ORDER BY id FORMAT {fmt}",
            ]),
            f"D.gen.{fmt}",
        )
        with open(path, "wb") as fh:
            fh.write(data)
        fmt_files[fmt] = path

    # D1. All 9 formats via file(), DESCRIBE file(), and INSERT ... FROM INFILE
    for fmt in ALL_9_FORMATS:
        def _test_fmt_io(f: str = fmt) -> None:
            fpath = fmt_files[f]
            if f == "RowBinary":
                fn_expr = f"file({sql_quote(fpath)}, 'RowBinary', {sql_quote(SIMPLE_SCHEMA)})"
            elif f in ("TabSeparatedWithNames",):
                fn_expr = f"file({sql_quote(fpath)}, {sql_quote(f)}, {sql_quote(SIMPLE_SCHEMA)})"
            else:
                fn_expr = f"file({sql_quote(fpath)}, {sql_quote(f)}, {sql_quote(SIMPLE_SCHEMA)})"

            # DESCRIBE file()
            desc = must_ok(bh_local(["-q", f"DESCRIBE {fn_expr}"]), f"D.DESCRIBE.{f}").decode("utf-8", errors="replace")
            for col in ("id", "name", "val"):
                assert col in desc, f"D.DESCRIBE.{f}: missing {col!r} in:\n{desc}"

            # SELECT FROM file()
            got = must_ok(
                bh_local(["-q", f"SELECT id, name, val FROM {fn_expr} ORDER BY id FORMAT TabSeparated"]),
                f"D.SELECT_file.{f}",
            )
            assert_tsv_eq(got, expected_tsv, f"D.SELECT_file.{f}", col_names=["id", "name", "val"])

            # INSERT ... FROM INFILE
            dst = os.path.join(tmp_dir, f"d_dst_{f.lower()}")
            os.makedirs(dst, exist_ok=True)
            must_ok(
                bh_local(["--path", dst, "-q", f"CREATE TABLE dst ({SIMPLE_SCHEMA}) ENGINE = MergeTree ORDER BY id"]),
                f"D.CREATE_dst.{f}",
            )
            must_ok(
                bh_local(["--path", dst, "-q", f"INSERT INTO dst FROM INFILE {sql_quote(fpath)} FORMAT {f}"]),
                f"D.INFILE.{f}",
            )
            got_in = must_ok(
                bh_local(["--path", dst, "-q", "SELECT id, name, val FROM dst ORDER BY id FORMAT TabSeparated"]),
                f"D.SELECT_after_INFILE.{f}",
            )
            assert_tsv_eq(got_in, expected_tsv, f"D.INFILE.{f}", col_names=["id", "name", "val"])

        run_test(f"D.file_and_INFILE.all9.{fmt}", _test_fmt_io)

    # D2. 1-arg extension auto-detection (.parquet, .arrow, .arrows, .native, .tsv, .csv, .jsonl)
    for fmt in ["Parquet", "Arrow", "ArrowStream", "Native", "TabSeparated", "CSV", "JSONEachRow"]:
        def _test_1arg_auto(f: str = fmt) -> None:
            fpath = fmt_files[f]
            cnt = must_ok(
                bh_local(["-q", f"SELECT count() FROM file({sql_quote(fpath)}) FORMAT TabSeparated"]),
                f"D.1arg.{f}",
            ).strip()
            assert cnt == b"4", f"D.1arg.{f}: expected count 4, got {cnt!r}"
            desc = must_ok(
                bh_local(["-q", f"DESCRIBE file({sql_quote(fpath)})"]),
                f"D.1arg.DESCRIBE.{f}",
            ).decode("utf-8", errors="replace")
            assert len(desc.strip().splitlines()) == 3, f"D.1arg.DESCRIBE.{f}: expected 3 cols, got:\n{desc}"

        run_test(f"D.1arg_autodetect.{fmt}", _test_1arg_auto)

    # D3. 2-arg explicit format (ignoring extension) & 3-arg explicit structure override
    def _test_2arg_and_3arg() -> None:
        raw_path = os.path.join(tmp_dir, "d_opaque.data")
        shutil.copyfile(fmt_files["JSONEachRow"], raw_path)
        cnt = must_ok(
            bh_local(["-q", f"SELECT count() FROM file({sql_quote(raw_path)}, 'JSONEachRow') FORMAT TabSeparated"]),
            "D.2arg.explicit_fmt",
        ).strip()
        assert cnt == b"4", f"D.2arg: expected 4, got {cnt!r}"

        # 3-arg override on CSV with explicit types
        got = must_ok(
            bh_local([
                "-q",
                f"SELECT id, name, val FROM file({sql_quote(fmt_files['CSV'])}, 'CSV', 'id Int64, name String, val Float64') "
                "ORDER BY id FORMAT TabSeparated",
            ]),
            "D.3arg.explicit_struct",
        )
        assert_tsv_eq(got, expected_tsv, "D.3arg.explicit_struct", col_names=["id", "name", "val"])

    run_test("D.2arg_explicit_format_and_3arg_structure_override", _test_2arg_and_3arg)

    # D4. Outer .gz and .zst transparent decompression on file(), DESCRIBE file(), INSERT ... FROM INFILE
    gz_tsv = os.path.join(tmp_dir, "d_comp.tsv.gz")
    with open(fmt_files["TabSeparated"], "rb") as src, gzip.open(gz_tsv, "wb") as dst:
        dst.write(src.read())

    zst_pq = os.path.join(tmp_dir, "d_comp.parquet.zst")
    must_ok(
        bh_local([
            "--path", db_dir, "-q",
            f"SELECT id, name, val FROM s ORDER BY id INTO OUTFILE {sql_quote(zst_pq)} FORMAT Parquet",
        ]),
        "D.gen_zst_pq",
    )

    for label, path, fmt, comp in [
        ("tsv_gz", gz_tsv, "TabSeparated", "gzip"),
        ("parquet_zst", zst_pq, "Parquet", "zstd"),
    ]:
        def _test_outer_comp(lbl: str = label, p: str = path, f: str = fmt, c: str = comp) -> None:
            desc = must_ok(
                bh_local(["-q", f"DESCRIBE file({sql_quote(p)}, {sql_quote(f)}, {sql_quote(SIMPLE_SCHEMA)})"]),
                f"D.comp.DESCRIBE.{lbl}",
            )
            assert b"id" in desc and b"name" in desc and b"val" in desc

            got = must_ok(
                bh_local([
                    "-q",
                    f"SELECT id, name, val FROM file({sql_quote(p)}, {sql_quote(f)}, {sql_quote(SIMPLE_SCHEMA)}) "
                    "ORDER BY id FORMAT TabSeparated",
                ]),
                f"D.comp.file.{lbl}",
            )
            assert_tsv_eq(got, expected_tsv, f"D.comp.file.{lbl}", col_names=["id", "name", "val"])

            dst_dir = os.path.join(tmp_dir, f"d_comp_dst_{lbl}")
            os.makedirs(dst_dir, exist_ok=True)
            must_ok(
                bh_local(["--path", dst_dir, "-q", f"CREATE TABLE dst ({SIMPLE_SCHEMA}) ENGINE = MergeTree ORDER BY id"]),
                f"D.comp.CREATE.{lbl}",
            )
            must_ok(
                bh_local([
                    "--path", dst_dir, "-q",
                    f"INSERT INTO dst FROM INFILE {sql_quote(p)} COMPRESSION {sql_quote(c)} FORMAT {f}",
                ]),
                f"D.comp.INFILE.{lbl}",
            )
            got_in = must_ok(
                bh_local(["--path", dst_dir, "-q", "SELECT id, name, val FROM dst ORDER BY id FORMAT TabSeparated"]),
                f"D.comp.SELECT.{lbl}",
            )
            assert_tsv_eq(got_in, expected_tsv, f"D.comp.INFILE.{lbl}", col_names=["id", "name", "val"])

        run_test(f"D.outer_decompression.{label}", _test_outer_comp)

    # D5. Multi-file glob expansion (part_*.parquet, part_*.csv, part_*.tsv.gz)
    glob_dir = os.path.join(tmp_dir, "d_glob")
    os.makedirs(glob_dir, exist_ok=True)
    for part_idx, (rid, rname, rval) in enumerate([(1, "p1", 10.0), (2, "p2", 20.0), (3, "p3", 30.0)]):
        # Parquet part
        p_pq = os.path.join(glob_dir, f"part_{part_idx}.parquet")
        pq_data = must_ok(
            ch_local(["--query", f"SELECT toInt32({rid}) AS id, '{rname}' AS name, toFloat64({rval}) AS val FORMAT Parquet"]),
            f"D.glob.gen_pq_{part_idx}",
        )
        with open(p_pq, "wb") as fh:
            fh.write(pq_data)
        # CSV part
        p_csv = os.path.join(glob_dir, f"part_{part_idx}.csv")
        with open(p_csv, "w", encoding="utf-8") as fh:
            fh.write(f'{rid},"{rname}",{rval}\n')
        # TSV.gz part
        p_tsvgz = os.path.join(glob_dir, f"part_{part_idx}.tsv.gz")
        with gzip.open(p_tsvgz, "wt", encoding="utf-8") as fh:
            fh.write(f"{rid}\t{rname}\t{rval}\n")

    for label, pattern, fmt in [
        ("parquet", os.path.join(glob_dir, "part_*.parquet"), "Parquet"),
        ("csv", os.path.join(glob_dir, "part_*.csv"), "CSV"),
        ("tsv_gz", os.path.join(glob_dir, "part_*.tsv.gz"), "TabSeparated"),
    ]:
        def _test_glob(lbl: str = label, pat: str = pattern, f: str = fmt) -> None:
            got = must_ok(
                bh_local([
                    "-q",
                    f"SELECT id, name FROM file({sql_quote(pat)}, {sql_quote(f)}, 'id Int32, name String, val Float64') "
                    "ORDER BY id FORMAT TabSeparated",
                ]),
                f"D.glob.{lbl}",
            )
            assert got == b"1\tp1\n2\tp2\n3\tp3\n", f"D.glob.{lbl}: unexpected output {got!r}"

        run_test(f"D.glob_expansion.{label}", _test_glob)

    # D6. file() inside subquery
    def _test_file_in_subquery() -> None:
        pq = fmt_files["Parquet"]
        cnt = must_ok(
            bh_local(["-q", f"SELECT count() FROM (SELECT * FROM file({sql_quote(pq)})) FORMAT TabSeparated"]),
            "D.subquery",
        ).strip()
        assert cnt == b"4", f"D.subquery: expected 4, got {cnt!r}"

    run_test("D.file_inside_subquery", _test_file_in_subquery)


# ==============================================================================
# Section E: Malformed / Negative Tests
# ==============================================================================


def section_e_negative_tests(tmp_dir: str) -> None:
    print("\n=== Section E: Malformed / Negative Tests ===")
    db_dir = os.path.join(tmp_dir, "e_db")
    os.makedirs(db_dir, exist_ok=True)
    must_ok(
        bh_local(["--path", db_dir, "-q", "CREATE TABLE t (id Int32, s String) ENGINE = MergeTree ORDER BY id"]),
        "E.CREATE",
    )

    good_pq = must_ok(
        ch_local([
            "--query",
            "SELECT toInt32(number) AS id, concat('val_', toString(number)) AS s "
            "FROM numbers(32) FORMAT Parquet "
            "SETTINGS output_format_parquet_compression_method='none', "
            "output_format_parquet_write_checksums=1",
        ]),
        "E.gen_good_parquet",
    )

    # Corrupt/truncated Parquet variants
    bad_truncated = os.path.join(tmp_dir, "e_trunc.parquet")
    with open(bad_truncated, "wb") as fh:
        fh.write(good_pq[: max(8, len(good_pq) // 2)])

    bad_magic = os.path.join(tmp_dir, "e_badmagic.parquet")
    with open(bad_magic, "wb") as fh:
        fh.write(b"NOPE" + good_pq[4:])

    bad_encrypted = os.path.join(tmp_dir, "e_pare.parquet")
    with open(bad_encrypted, "wb") as fh:
        fh.write(b"PARE" + good_pq[4:-4] + b"PARE")

    # Flip a byte inside the data page body to break CRC32 verification
    bad_crc = os.path.join(tmp_dir, "e_badcrc.parquet")
    flipped = bytearray(good_pq)
    flip_idx = min(64, max(8, len(flipped) // 4))
    flipped[flip_idx] ^= 0x55
    with open(bad_crc, "wb") as fh:
        fh.write(flipped)

    for label, path in [
        ("parquet_truncated", bad_truncated),
        ("parquet_bad_magic", bad_magic),
        ("parquet_encrypted_PARE", bad_encrypted),
        ("parquet_crc32_flip", bad_crc),
    ]:
        def _test_bad_pq(lbl: str = label, p: str = path) -> None:
            res = bh_local(["-q", f"SELECT * FROM file({sql_quote(p)}, 'Parquet')"])
            must_fail(res, f"E.{lbl}")

        run_test(f"E.negative.{label}", _test_bad_pq)

    # RowBinary without explicit structure
    def _test_rowbinary_no_struct() -> None:
        rb = os.path.join(tmp_dir, "e_empty.bin")
        with open(rb, "wb") as fh:
            fh.write(b"\x01\x00\x00\x00")
        must_fail(
            bh_local(["-q", f"SELECT * FROM file({sql_quote(rb)}, 'RowBinary')"]),
            "E.rowbinary_no_struct",
        )

    # SELECT 1 INTO OUTFILE '...' APPEND (unsupported)
    def _test_outfile_append() -> None:
        p = os.path.join(tmp_dir, "e_append.tsv")
        must_fail(
            bh_local(["-q", f"SELECT 1 INTO OUTFILE {sql_quote(p)} APPEND FORMAT TabSeparated"]),
            "E.outfile_append",
        )

    # Invalid compression name
    def _test_invalid_compression() -> None:
        p = os.path.join(tmp_dir, "e_badcomp.tsv")
        must_fail(
            bh_local(["-q", f"SELECT 1 INTO OUTFILE {sql_quote(p)} COMPRESSION 'lz99' FORMAT TabSeparated"]),
            "E.invalid_compression",
        )

    # Unknown file extension with 1-arg file()
    def _test_unknown_extension() -> None:
        p = os.path.join(tmp_dir, "e_foo.unknown")
        with open(p, "wb") as fh:
            fh.write(b"1\thello\n")
        must_fail(
            bh_local(["-q", f"SELECT * FROM file({sql_quote(p)})"]),
            "E.unknown_extension",
        )

    # Non-existent glob match
    def _test_nonexistent_glob() -> None:
        pat = os.path.join(tmp_dir, "does_not_exist_*.parquet")
        must_fail(
            bh_local(["-q", f"SELECT * FROM file({sql_quote(pat)}, 'Parquet')"]),
            "E.nonexistent_glob",
        )

    run_test("E.negative.file_rowbinary_without_structure", _test_rowbinary_no_struct)
    run_test("E.negative.into_outfile_APPEND", _test_outfile_append)
    run_test("E.negative.invalid_compression_lz99", _test_invalid_compression)
    run_test("E.negative.unknown_extension_1arg", _test_unknown_extension)
    run_test("E.negative.nonexistent_glob", _test_nonexistent_glob)


def main() -> int:
    for path in [CH_BIN, BH_LOCAL, BH_SERVER]:
        if not os.path.isfile(path):
            print(f"ERROR: missing required binary: {path}", file=sys.stderr)
            return 2

    global CH_CWD
    tmp_dir = tempfile.mkdtemp(prefix="bh_parquet_outfile_")
    CH_CWD = os.path.join(tmp_dir, "ch_cwd")
    os.makedirs(CH_CWD, exist_ok=True)
    try:
        ref_tsv = ch_canonical_tsv()
        section_a_parquet_interop(tmp_dir, ref_tsv)
        section_b_into_outfile(tmp_dir)
        section_c_http_server(tmp_dir)
        section_d_file_table_fn(tmp_dir)
        section_e_negative_tests(tmp_dir)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    print(f"\nSummary: {PASSED} passed, {len(FAILURES)} failed")
    if FAILURES:
        print("\nFailures:")
        for f in FAILURES:
            print(f"  - {f}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
