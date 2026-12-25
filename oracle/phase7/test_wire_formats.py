#!/usr/bin/env python3
"""Bidirectional ClickHouse 27.1 wire format interop suite (`Native`, `ArrowStream`, `Arrow`).

Plain Python stdlib only (no external pip deps required).

Exercises:
  A. Multi-block streaming writer parity (`dist/wire-probe` -> `oracle/bin/clickhouse`):
     - `Native` (multi-block incl. empty 0-row block + empty-only header block)
     - `ArrowStream` (`none`/`lz4`/`zstd` x `dict=0/1`, multi-block + empty-only)
     - `Arrow` file (`none`/`lz4`/`zstd` x `dict=0/1`, multi-block + empty-only)
  B. End-to-end bidirectional `dist/bloodhouse-local` <-> `oracle/bin/clickhouse`:
     - Full Phase 1-6 table (all scalars, NaN/+-Inf, Bool, String, FixedString(8),
       Date, Date32, DateTime, DateTime64 scales 1/2/5/7 UTC, Decimal32/64/128,
       Int128, UInt128, UUID, IPv4, IPv6, Enum8/16, Nullable, Array, nested Array,
       Array(LowCardinality(String)), positional & named Tuple, Map,
       Map(String, LowCardinality(String)), LowCardinality, LowCardinality(Nullable))
     - CH -> BH: multi-block (`max_block_size=2` + multiple inserts), all 3 Arrow codecs
       (`none`, `lz4_frame`, `zstd`), `low_cardinality_as_dictionary=0/1`, empty 0-row blocks
     - BH -> CH: `-f/--format`, SQL `SELECT ... FORMAT`, empty `WHERE 0 FORMAT`
     - Entry points: `-f`, `--format`, `SELECT ... FORMAT`, stdin pipe `INSERT ... FORMAT`,
       `INSERT ... FROM INFILE '<path>' FORMAT`
     - Column matching: reordered named columns, positional columns, arity & type mismatch errors
  C. Live `dist/bloodhouse-server` HTTP tests (ephemeral free localhost port):
     - `GET /?query=...&default_format=<fmt>` (status 200, exact `Content-Type` & `X-ClickHouse-Format`)
     - `POST /` with `X-ClickHouse-Format: <fmt>`
     - `POST /?query=INSERT+INTO+t+FORMAT+<fmt>` with raw binary body (CH-generated
       `Native`, `ArrowStream` lz4_frame, `Arrow` zstd)
  D. Adversarial / malformed negative tests (CLI & HTTP):
     - Truncated `Native` / `Arrow` / `ArrowStream`
     - Absurd `VarUInt` row/col/string counts in `Native`
     - Invalid UTF-8 in `Native` column name & type string
     - Corrupt FlatBuffer / bad `ARROW1` magic
"""

from __future__ import annotations

import http.client
import os
import shutil
import socket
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
WIRE_PROBE = os.path.join(REPO_ROOT, "dist", "wire-probe")

PASSED = 0
FAILURES: list[str] = []

# Full Phase 1-6 column list matching `tools/wire_probe/wire_probe.blood`.
FULL_COLUMNS: list[tuple[str, str]] = [
    ("u8", "UInt8"),
    ("u16", "UInt16"),
    ("u32", "UInt32"),
    ("u64", "UInt64"),
    ("i8", "Int8"),
    ("i16", "Int16"),
    ("i32", "Int32"),
    ("i64", "Int64"),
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
    ("dt64_5", "DateTime64(5, 'UTC')"),
    ("dt64_7", "DateTime64(7, 'UTC')"),
    ("dec32", "Decimal(9, 2)"),
    ("dec64", "Decimal(18, 4)"),
    ("dec128", "Decimal(38, 6)"),
    ("i128", "Int128"),
    ("u128", "UInt128"),
    ("id", "UUID"),
    ("ip4", "IPv4"),
    ("ip6", "IPv6"),
    ("e8", "Enum8('b' = -2, 'a' = 1, 'c' = 10)"),
    ("e16", "Enum16('y' = -200, 'x' = 100, 'z' = 300)"),
    ("ni64", "Nullable(Int64)"),
    ("ns", "Nullable(String)"),
    ("ai32", "Array(Int32)"),
    ("aans", "Array(Array(Nullable(String)))"),
    ("alcs", "Array(LowCardinality(String))"),
    ("tup_pos", "Tuple(UInt32, String)"),
    ("tup_named", "Tuple(x UInt32, y Array(String))"),
    ("msi", "Map(String, Int32)"),
    ("mslcs", "Map(String, LowCardinality(String))"),
    ("lcs", "LowCardinality(String)"),
    ("lcns", "LowCardinality(Nullable(String))"),
]

FULL_SCHEMA_SQL = ", ".join(f"{name} {dtype}" for name, dtype in FULL_COLUMNS)

# Same 4 rows as `tools/wire_probe/wire_probe.blood` blocks 1 & 2, as SQL VALUES.
FULL_INSERT_ROWS: list[str] = [
    (
        "(1, 1000, 100000, 1234567890123, -42, -1234, -123456, -9876543210, "
        "1.5, -2.25, true, 'hello\\tworld\\n', 'abc\\0\\0\\0\\0\\0', "
        "'2024-01-01', toDate32(-1000), toDateTime(1704067200), "
        "toDateTime64(1704067200.5, 1, 'UTC'), toDateTime64(1704067200.25, 2, 'UTC'), "
        "toDateTime64('2024-01-01 00:00:00.12345', 5, 'UTC'), toDateTime64('2024-01-01 00:00:00.1234567', 7, 'UTC'), "
        "-12345.67, -9876543210.1234, -12345678901234567890.123456, "
        "-17014118346046923173168730371588410572, 34028236692093846346337460743176821145, "
        "'550e8400-e29b-41d4-a716-446655440000', '192.168.1.42', '2001:db8::1', "
        "'a', 'y', 42, 'nonnull', "
        "[10, -20, 30], [['x', NULL], []], ['alpha', 'beta', 'alpha'], "
        "(7, 'pos'), (99, ['one', 'two']), "
        "{'k1': 1, 'k2': -2}, {'m1': 'alpha', 'm2': 'beta'}, "
        "'alpha', 'alpha')"
    ),
    (
        "(0, 0, 0, 0, 0, 0, 0, 0, "
        "nan, inf, false, '', '12345678', "
        "'1970-01-01', toDate32(0), toDateTime(0), "
        "toDateTime64(-0.5, 1, 'UTC'), toDateTime64(-0.25, 2, 'UTC'), "
        "toDateTime64(-0.12345, 5, 'UTC'), toDateTime64(-0.1234567, 7, 'UTC'), "
        "0.00, 0.0000, 0.000000, "
        "0, 0, "
        "'00000000-0000-0000-0000-000000000000', '0.0.0.0', '::', "
        "'b', 'x', NULL, NULL, "
        "[], [], [], "
        "(0, ''), (0, []), "
        "{}, {}, "
        "'', NULL)"
    ),
    (
        "(255, 65535, 4294967295, 18446744073709551615, -128, -32768, -2147483648, -9223372036854775808, "
        "inf, -inf, true, 'café 日本語', 'hi\\0world', "
        "toDate(65535), toDate32(120529), toDateTime(4294967295), "
        "toDateTime64(10.0, 1, 'UTC'), toDateTime64(2.00, 2, 'UTC'), "
        "toDateTime64('1970-01-01 00:00:00.00500', 5, 'UTC'), toDateTime64('1970-01-01 00:00:00.0000700', 7, 'UTC'), "
        "9999999.99, 99999999999999.9999, 123456789012345678901234567890.123456, "
        "17014118346046923173168730371588410572, 340282366920938463463374607431768211455, "
        "'ffffffff-ffff-ffff-ffff-ffffffffffff', '255.255.255.255', '2001:db8:85a3::8a2e:370:7334', "
        "'c', 'z', -999, '', "
        "[0], [[NULL]], ['gamma'], "
        "(4294967295, 'end'), (42, ['z']), "
        "{'solo': 7}, {'only': 'gamma'}, "
        "'gamma', 'gamma')"
    ),
    (
        "(1, 2, 3, 4, 127, 32767, 2147483647, 9223372036854775807, "
        "-inf, nan, false, 'backslash\\\\quote\"end', '\\0\\0\\0\\0\\0\\0\\0\\0', "
        "toDate(1), toDate32(-25567), toDateTime(1), "
        "toDateTime64(0.0, 1, 'UTC'), toDateTime64(0.00, 2, 'UTC'), "
        "toDateTime64(0.00000, 5, 'UTC'), toDateTime64(0.0000000, 7, 'UTC'), "
        "-1.01, -1.0001, -0.000001, "
        "-1, 1, "
        "'01234567-89ab-cdef-0123-456789abcdef', '10.0.0.1', '::1', "
        "'a', 'x', 0, 'last', "
        "[], [[], ['']], ['beta', 'gamma'], "
        "(1, 'a\\tb'), (2, ['', 'w']), "
        "{'a': 0}, {'a': ''}, "
        "'beta', '')"
    ),
]

# Insert rows in two separate INSERTs to also exercise multi-part / multi-block behavior.
BH_FULL_INSERT_ROWS: list[str] = [
    (
        "(1, 1000, 100000, 1234567890123, -42, -1234, -123456, -9876543210, "
        "1.5, -2.25, true, 'hello\\tworld\\n', 'abc\\0\\0\\0\\0\\0', "
        "'2024-01-01', '1967-04-07', 1704067200, "
        "'2024-01-01 00:00:00.5', '2024-01-01 00:00:00.25', '2024-01-01 00:00:00.12345', '2024-01-01 00:00:00.1234567', "
        "'-12345.67', '-9876543210.1234', '-12345678901234567890.123456', "
        "-17014118346046923173168730371588410572, 34028236692093846346337460743176821145, "
        "'550e8400-e29b-41d4-a716-446655440000', '192.168.1.42', '2001:db8::1', "
        "'a', 'y', 42, 'nonnull', "
        "[10, -20, 30], [['x', NULL], []], ['alpha', 'beta', 'alpha'], "
        "(7, 'pos'), (99, ['one', 'two']), "
        "{'k1': 1, 'k2': -2}, {'m1': 'alpha', 'm2': 'beta'}, "
        "'alpha', 'alpha')"
    ),
    (
        "(0, 0, 0, 0, 0, 0, 0, 0, "
        "nan, inf, false, '', '12345678', "
        "'1970-01-01', '1970-01-01', 0, "
        "'1969-12-31 23:59:59.5', '1969-12-31 23:59:59.75', '1969-12-31 23:59:59.87655', '1969-12-31 23:59:59.8765433', "
        "'0.00', '0.0000', '0.000000', "
        "0, 0, "
        "'00000000-0000-0000-0000-000000000000', '0.0.0.0', '::', "
        "'b', 'x', NULL, NULL, "
        "[], [], [], "
        "(0, ''), (0, []), "
        "{}, {}, "
        "'', NULL)"
    ),
    (
        "(255, 65535, 4294967295, 18446744073709551615, -128, -32768, -2147483648, -9223372036854775808, "
        "inf, -inf, true, 'café 日本語', 'hi\\0world', "
        "65535, '2299-12-31', 4294967295, "
        "'1970-01-01 00:00:10.0', '1970-01-01 00:00:02.00', '1970-01-01 00:00:00.00500', '1970-01-01 00:00:00.0000700', "
        "'9999999.99', '99999999999999.9999', '123456789012345678901234567890.123456', "
        "17014118346046923173168730371588410572, 340282366920938463463374607431768211455, "
        "'ffffffff-ffff-ffff-ffff-ffffffffffff', '255.255.255.255', '2001:db8:85a3::8a2e:370:7334', "
        "'c', 'z', -999, '', "
        "[0], [[NULL]], ['gamma'], "
        "(4294967295, 'end'), (42, ['z']), "
        "{'solo': 7}, {'only': 'gamma'}, "
        "'gamma', 'gamma')"
    ),
    (
        "(1, 2, 3, 4, 127, 32767, 2147483647, 9223372036854775807, "
        "-inf, nan, false, 'backslash\\\\quote\"end', '\\0\\0\\0\\0\\0\\0\\0\\0', "
        "1, '1900-01-01', 1, "
        "'1970-01-01 00:00:00.0', '1970-01-01 00:00:00.00', '1970-01-01 00:00:00.00000', '1970-01-01 00:00:00.0000000', "
        "'-1.01', '-1.0001', '-0.000001', "
        "-1, 1, "
        "'01234567-89ab-cdef-0123-456789abcdef', '10.0.0.1', '::1', "
        "'a', 'x', 0, 'last', "
        "[], [[], ['']], ['beta', 'gamma'], "
        "(1, 'a\\tb'), (2, ['', 'w']), "
        "{'a': 0}, {'a': ''}, "
        "'beta', '')"
    ),
]

CONTENT_TYPES = {
    "Native": "application/octet-stream",
    "Arrow": "application/octet-stream",
    "ArrowStream": "application/vnd.apache.arrow.stream",
}


def run_cmd(cmd: list[str], data: bytes = b"", timeout: int = 30) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        cmd,
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )


CH_CWD: str | None = None


def ch_local(args: list[str], data: bytes = b"") -> subprocess.CompletedProcess[bytes]:
    extra: list[str] = []
    if CH_CWD is not None:
        db_path = os.path.join(CH_CWD, f"db_{time.monotonic_ns()}")
        extra = ["--path", db_path]
    env = {**os.environ, "TZ": "UTC"}
    return subprocess.run(
        [CH_BIN, "local", *extra, *args],
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
        cwd=CH_CWD,
        env=env,
    )


def bh_local(args: list[str], data: bytes = b"") -> subprocess.CompletedProcess[bytes]:
    return run_cmd([BH_LOCAL, *args], data=data)


def check_no_crash(res: subprocess.CompletedProcess[bytes], label: str) -> None:
    if res.returncode < 0:
        raise AssertionError(f"{label}: killed by signal {-res.returncode}\nstderr={res.stderr!r}")


def must_ok(res: subprocess.CompletedProcess[bytes], label: str) -> bytes:
    check_no_crash(res, label)
    if res.returncode != 0:
        raise AssertionError(
            f"{label}: exit={res.returncode}\n"
            f"stderr={res.stderr.decode('utf-8', errors='replace')}\n"
            f"stdout_len={len(res.stdout)}"
        )
    return res.stdout


def assert_tsv_eq(actual: bytes, expected: bytes, label: str) -> None:
    if actual != expected:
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
                        cname = FULL_COLUMNS[ci][0] if ci < len(FULL_COLUMNS) else f"c{ci}"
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


def ch_read_stream_to_tsv(data: bytes, fmt: str, tmp_dir: str, schema_sql: str = FULL_SCHEMA_SQL) -> bytes:
    """Load `data` in format `fmt` into ClickHouse local and dump `SELECT * ORDER BY u8, i8` as TSV."""
    in_path = os.path.join(tmp_dir, f"in_{time.monotonic_ns()}.{fmt}")
    with open(in_path, "wb") as f:
        f.write(data)
    try:
        sql = (
            f"CREATE TABLE t ({schema_sql}) ENGINE = Memory; "
            f"INSERT INTO t FROM INFILE '{in_path}' FORMAT {fmt}; "
            f"SELECT * FROM t ORDER BY u64 FORMAT TabSeparated;"
        )
        res = ch_local(["-n", "--query", sql])
        return must_ok(res, f"ch read {fmt}")
    finally:
        if os.path.exists(in_path):
            os.remove(in_path)


def ch_read_stream_check_schema_and_count(
    data: bytes,
    fmt: str,
    tmp_dir: str,
    expected_count: int,
    schema_sql: str = FULL_SCHEMA_SQL,
) -> bytes:
    in_path = os.path.join(tmp_dir, f"chk_{time.monotonic_ns()}.{fmt}")
    with open(in_path, "wb") as f:
        f.write(data)
    try:
        sql = (
            f"CREATE TABLE t ({schema_sql}) ENGINE = Memory; "
            f"INSERT INTO t FROM INFILE '{in_path}' FORMAT {fmt}; "
            f"SELECT count() FROM t FORMAT TabSeparated;"
        )
        cnt = must_ok(ch_local(["-n", "--query", sql]), f"ch count {fmt}").decode().strip()
        if int(cnt) != expected_count:
            raise AssertionError(f"ch {fmt}: expected count={expected_count}, got {cnt}")
        if fmt == "Native":
            # Native carries exact ClickHouse type strings; verify ClickHouse parses it via DESCRIBE.
            desc_sql = f"DESCRIBE TABLE file('{in_path}', '{fmt}') FORMAT TabSeparated;"
            desc = must_ok(ch_local(["-n", "--query", desc_sql]), f"ch describe {fmt}")
            return desc
        desc_sql = f"DESCRIBE TABLE file('{in_path}', '{fmt}') FORMAT TabSeparated;"
        desc = must_ok(ch_local(["-n", "--query", desc_sql]), f"ch describe {fmt}")
        return desc
    finally:
        if os.path.exists(in_path):
            os.remove(in_path)


def ch_canonical_tsv(tmp_dir: str) -> bytes:
    """Create the canonical full Phase 1-6 table in ClickHouse and export TSV."""
    db_path = os.path.join(tmp_dir, "ch_ref_db")
    os.makedirs(db_path, exist_ok=True)
    # Use a single table populated via INSERT VALUES in ClickHouse.
    values = ", ".join(FULL_INSERT_ROWS)
    sql = (
        f"CREATE TABLE t ({FULL_SCHEMA_SQL}) ENGINE = Memory; "
        f"INSERT INTO t VALUES {values}; "
        f"SELECT * FROM t ORDER BY u64 FORMAT TabSeparated;"
    )
    return must_ok(ch_local(["-n", "--query", sql]), "ch canonical TSV")


def ch_export_format(
    fmt: str,
    extra_settings: list[str] | None = None,
    max_block_size: int = 2,
    empty: bool = False,
) -> bytes:
    """Export the canonical Phase 1-6 table from ClickHouse in `fmt`."""
    values1 = ", ".join(FULL_INSERT_ROWS[:2])
    values2 = ", ".join(FULL_INSERT_ROWS[2:])
    where_clause = "WHERE 0" if empty else ""
    settings_parts = [f"max_block_size = {max_block_size}"]
    if extra_settings:
        settings_parts.extend(extra_settings)
    settings_sql = ", ".join(settings_parts)
    sql = (
        f"CREATE TABLE t ({FULL_SCHEMA_SQL}) ENGINE = Memory; "
        f"INSERT INTO t VALUES {values1}; "
        f"INSERT INTO t VALUES {values2}; "
        f"SELECT * FROM t {where_clause} FORMAT {fmt} SETTINGS {settings_sql};"
    )
    return must_ok(ch_local(["-n", "--query", sql]), f"ch export {fmt} ({settings_sql})")


def check_varuint_encode(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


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
            time.sleep(0.05)
    raise TimeoutError(f"bloodhouse-server did not become ready on port {port}")


def http_req(
    port: int,
    method: str,
    path: str,
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15.0)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, hdrs, data
    finally:
        conn.close()


def normalize_ch_type_str(s: str) -> str:
    s = s.replace("\\'", "'").replace("\\n", "\n")
    s = " ".join(s.split())
    s = s.replace("( ", "(").replace(" )", ")")
    return s


def suite_a_wire_probe_to_ch(tmp_dir: str, ref_tsv: bytes) -> None:
    print("\n=== Suite A: Multi-block streaming writers (dist/wire-probe -> ClickHouse 27.1) ===")

    # Native multi-block (empty block + 2-row block + 2-row block)
    def test_native_multiblock() -> None:
        raw = must_ok(run_cmd([WIRE_PROBE, "emit-multiblock", "native"]), "wire-probe native multiblock")
        tsv = ch_read_stream_to_tsv(raw, "Native", tmp_dir)
        assert_tsv_eq(tsv, ref_tsv, "wire-probe native multiblock")
        desc = ch_read_stream_check_schema_and_count(raw, "Native", tmp_dir, 4)
        desc_lines = [line.split("\t") for line in desc.decode().splitlines()]
        assert len(desc_lines) == len(FULL_COLUMNS), f"Native DESCRIBE col count: {len(desc_lines)}"
        for idx, (cname, ctype) in enumerate(FULL_COLUMNS):
            got_name = desc_lines[idx][0]
            got_type = normalize_ch_type_str(desc_lines[idx][1])
            if got_name != cname or got_type != ctype:
                raise AssertionError(
                    f"Native DESCRIBE col {idx}: got ({got_name!r}, {got_type!r}), "
                    f"expected ({cname!r}, {ctype!r})"
                )

    run_test("A.native.multiblock", test_native_multiblock)

    def test_native_empty() -> None:
        raw = must_ok(run_cmd([WIRE_PROBE, "emit-empty", "native"]), "wire-probe native empty")
        desc = ch_read_stream_check_schema_and_count(raw, "Native", tmp_dir, 0)
        desc_lines = [line.split("\t") for line in desc.decode().splitlines()]
        assert len(desc_lines) == len(FULL_COLUMNS), f"Native empty DESCRIBE col count: {len(desc_lines)}"
        for idx, (cname, ctype) in enumerate(FULL_COLUMNS):
            got_name = desc_lines[idx][0]
            got_type = normalize_ch_type_str(desc_lines[idx][1])
            if got_name != cname or got_type != ctype:
                raise AssertionError(
                    f"Native empty DESCRIBE col {idx}: got ({got_name!r}, {got_type!r}), "
                    f"expected ({cname!r}, {ctype!r})"
                )

    run_test("A.native.empty_header", test_native_empty)

    for probe_fmt, ch_fmt in [("arrow-stream", "ArrowStream"), ("arrow-file", "Arrow")]:
        for codec in ["none", "lz4", "zstd"]:
            for as_dict in [False, True]:
                tag = f"{ch_fmt}.codec={codec}.dict={int(as_dict)}"
                extra_flags = ["--codec", codec] + (["--dict"] if as_dict else [])

                def _run_mb(pf: str = probe_fmt, cf: str = ch_fmt, fl: list[str] = extra_flags, t: str = tag) -> None:
                    raw = must_ok(
                        run_cmd([WIRE_PROBE, "emit-multiblock", pf, *fl]),
                        f"wire-probe multiblock {t}",
                    )
                    tsv = ch_read_stream_to_tsv(raw, cf, tmp_dir)
                    assert_tsv_eq(tsv, ref_tsv, f"wire-probe multiblock {t}")
                    ch_read_stream_check_schema_and_count(raw, cf, tmp_dir, 4)

                run_test(f"A.{tag}.multiblock", _run_mb)

                def _run_empty(pf: str = probe_fmt, cf: str = ch_fmt, fl: list[str] = extra_flags, t: str = tag) -> None:
                    raw = must_ok(
                        run_cmd([WIRE_PROBE, "emit-empty", pf, *fl]),
                        f"wire-probe empty {t}",
                    )
                    desc = ch_read_stream_check_schema_and_count(raw, cf, tmp_dir, 0)
                    desc_lines = [line.split("\t") for line in desc.decode().splitlines()]
                    assert len(desc_lines) == len(FULL_COLUMNS), f"{t} empty col count: {len(desc_lines)}"

                run_test(f"A.{tag}.empty_header", _run_empty)


def suite_b_bidirectional_local(tmp_dir: str, ref_tsv: bytes) -> None:
    print("\n=== Suite B: Bidirectional dist/bloodhouse-local <-> ClickHouse 27.1 ===")

    # Helper to create empty table in a fresh BH data dir
    def make_bh_table(name: str, schema_sql: str = FULL_SCHEMA_SQL) -> str:
        db_dir = os.path.join(tmp_dir, name)
        os.makedirs(db_dir, exist_ok=True)
        sql = f"CREATE TABLE t ({schema_sql}) ENGINE = MergeTree ORDER BY tuple()"
        must_ok(bh_local(["--path", db_dir, "-q", sql]), f"BH create {name}")
        return db_dir

    def bh_dump_tsv(db_dir: str, label: str) -> bytes:
        return must_ok(bh_local(["--path", db_dir, "-q", "SELECT * FROM t ORDER BY u64 FORMAT TabSeparated"]), label)

    def bh_count(db_dir: str, label: str) -> int:
        out = must_ok(bh_local(["--path", db_dir, "-q", "SELECT count() FROM t"]), label)
        return int(out.decode().strip())

    # 1. CH -> BH for Native, ArrowStream, Arrow (multi-block via max_block_size=2, all codecs, dict=0/1, empty)
    ch_cases: list[tuple[str, str, list[str], bool]] = [
        ("Native.multiblock", "Native", [], False),
        ("Native.empty", "Native", [], True),
    ]
    for fmt in ["ArrowStream", "Arrow"]:
        for codec in ["none", "lz4_frame", "zstd"]:
            for dict_flag in [0, 1]:
                ch_cases.append((
                    f"{fmt}.codec={codec}.dict={dict_flag}.multiblock",
                    fmt,
                    [
                        f"output_format_arrow_compression_method = '{codec}'",
                        f"output_format_arrow_low_cardinality_as_dictionary = {dict_flag}",
                    ],
                    False,
                ))
        ch_cases.append((f"{fmt}.empty", fmt, [], True))

    for label, fmt, settings, is_empty in ch_cases:
        def _test_ch_to_bh(
            lbl: str = label,
            f: str = fmt,
            st: list[str] = settings,
            emp: bool = is_empty,
        ) -> None:
            payload = ch_export_format(f, extra_settings=st, max_block_size=2, empty=emp)
            # Test via stdin pipe
            db_stdin = make_bh_table(f"ch2bh_stdin_{lbl.replace('.', '_').replace('=', '_')}")
            must_ok(
                bh_local(["--path", db_stdin, "-q", f"INSERT INTO t FORMAT {f}"], data=payload),
                f"BH stdin INSERT {lbl}",
            )
            if emp:
                cnt = bh_count(db_stdin, f"BH count {lbl}")
                assert cnt == 0, f"expected 0 rows for empty {lbl}, got {cnt}"
            else:
                tsv = bh_dump_tsv(db_stdin, f"BH dump {lbl}")
                assert_tsv_eq(tsv, ref_tsv, f"CH->BH stdin {lbl}")

        run_test(f"B.CH->BH.{label}", _test_ch_to_bh)

    # 2. INFILE test for all 3 formats (using multi-block CH output)
    for fmt in ["Native", "ArrowStream", "Arrow"]:
        def _test_infile(f: str = fmt) -> None:
            payload = ch_export_format(f, max_block_size=2, empty=False)
            in_path = os.path.join(tmp_dir, f"bh_infile.{f}")
            with open(in_path, "wb") as fp:
                fp.write(payload)
            db_dir = make_bh_table(f"ch2bh_infile_{f}")
            must_ok(
                bh_local(["--path", db_dir, "-q", f"INSERT INTO t FROM INFILE '{in_path}' FORMAT {f}"]),
                f"BH INFILE INSERT {f}",
            )
            tsv = bh_dump_tsv(db_dir, f"BH INFILE dump {f}")
            assert_tsv_eq(tsv, ref_tsv, f"CH->BH INFILE {f}")

        run_test(f"B.entry.INFILE.{fmt}", _test_infile)

    # 3. Populate full Phase 1-6 table directly in BH and test BH -> CH across all entry points
    bh_src_dir = make_bh_table("bh_full_src")
    # Insert via CH Native export first? Better: also test BH native SQL INSERT!
    # Wait: BH SQL INSERT accepts literal rows directly. Let's check exact BH TSV matches CH ref_tsv.
    # Insert as two batches (2 rows each).
    for bi, batch in enumerate([BH_FULL_INSERT_ROWS[:2], BH_FULL_INSERT_ROWS[2:]]):
        # Test inserting from CH Native into bh_full_src? No — test BH-generated data via SQL INSERT!
        vals = ", ".join(batch)
        res = bh_local(["--path", bh_src_dir, "-q", f"INSERT INTO t VALUES {vals}"])
        if res.returncode != 0:
            # Fallback note: report exact error so we know if SQL parser differs for a literal
            raise AssertionError(f"BH SQL INSERT batch {bi} failed: {res.stderr.decode('utf-8', errors='replace')}")

    for fmt in ["Native", "ArrowStream", "Arrow"]:
        def _test_bh_to_ch_sql(f: str = fmt) -> None:
            raw = must_ok(
                bh_local(["--path", bh_src_dir, "-q", f"SELECT * FROM t FORMAT {f}"]),
                f"BH SELECT FORMAT {f}",
            )
            tsv = ch_read_stream_to_tsv(raw, f, tmp_dir)
            assert_tsv_eq(tsv, ref_tsv, f"BH->CH SQL FORMAT {f}")

        def _test_bh_to_ch_flag(f: str = fmt) -> None:
            raw = must_ok(
                bh_local(["--path", bh_src_dir, "-f", f, "-q", "SELECT * FROM t"]),
                f"BH -f {f}",
            )
            tsv = ch_read_stream_to_tsv(raw, f, tmp_dir)
            assert_tsv_eq(tsv, ref_tsv, f"BH->CH -f {f}")
            raw_long = must_ok(
                bh_local(["--path", bh_src_dir, f"--format={f}", "-q", "SELECT * FROM t"]),
                f"BH --format={f}",
            )
            tsv_long = ch_read_stream_to_tsv(raw_long, f, tmp_dir)
            assert_tsv_eq(tsv_long, ref_tsv, f"BH->CH --format={f}")

        def _test_bh_to_ch_empty(f: str = fmt) -> None:
            raw = must_ok(
                bh_local(["--path", bh_src_dir, "-q", f"SELECT * FROM t WHERE 0 FORMAT {f}"]),
                f"BH WHERE 0 FORMAT {f}",
            )
            ch_read_stream_check_schema_and_count(raw, f, tmp_dir, 0)

        run_test(f"B.BH->CH.SQL.{fmt}", _test_bh_to_ch_sql)
        run_test(f"B.BH->CH.flag.{fmt}", _test_bh_to_ch_flag)
        run_test(f"B.BH->CH.empty.{fmt}", _test_bh_to_ch_empty)

    # 4. Column matching rules on INSERT (reordered names, positional, arity mismatch, type mismatch)
    pair_schema = "a Int32, b String"
    for fmt in ["Native", "ArrowStream", "Arrow"]:
        def _test_reordered_names(f: str = fmt) -> None:
            # Emit columns in reverse order (b, a) from ClickHouse
            ch_sql = f"SELECT 'hello' AS b, toInt32(10) AS a UNION ALL SELECT 'world' AS b, toInt32(20) AS a FORMAT {f}"
            payload = must_ok(ch_local(["--query", ch_sql]), f"ch reordered {f}")
            db_dir = make_bh_table(f"colmatch_reordered_{f}", pair_schema)
            must_ok(
                bh_local(["--path", db_dir, "-q", f"INSERT INTO t FORMAT {f}"], data=payload),
                f"BH reordered {f}",
            )
            out = must_ok(bh_local(["--path", db_dir, "-q", "SELECT a, b FROM t ORDER BY a"]), f"BH select reordered {f}")
            assert out == b"10\thello\n20\tworld\n", f"reordered {f}: got {out!r}"

        def _test_positional(f: str = fmt) -> None:
            ch_sql = f"SELECT toInt32(10), 'hello' UNION ALL SELECT toInt32(20), 'world' FORMAT {f}"
            payload = must_ok(ch_local(["--query", ch_sql]), f"ch positional {f}")
            db_dir = make_bh_table(f"colmatch_positional_{f}", pair_schema)
            must_ok(
                bh_local(["--path", db_dir, "-q", f"INSERT INTO t FORMAT {f}"], data=payload),
                f"BH positional {f}",
            )
            out = must_ok(bh_local(["--path", db_dir, "-q", "SELECT a, b FROM t ORDER BY a"]), f"BH select positional {f}")
            assert out == b"10\thello\n20\tworld\n", f"positional {f}: got {out!r}"

        def _test_arity_mismatch(f: str = fmt) -> None:
            ch_sql = f"SELECT toInt32(10) AS a FORMAT {f}"
            payload = must_ok(ch_local(["--query", ch_sql]), f"ch arity {f}")
            db_dir = make_bh_table(f"colmatch_arity_{f}", pair_schema)
            res = bh_local(["--path", db_dir, "-q", f"INSERT INTO t FORMAT {f}"], data=payload)
            check_no_crash(res, f"BH arity mismatch {f}")
            assert res.returncode != 0, f"expected non-zero exit for arity mismatch {f}"

        def _test_type_mismatch(f: str = fmt) -> None:
            ch_sql = f"SELECT 'not_an_int' AS a, 'hello' AS b FORMAT {f}"
            payload = must_ok(ch_local(["--query", ch_sql]), f"ch type mismatch {f}")
            db_dir = make_bh_table(f"colmatch_typemis_{f}", pair_schema)
            res = bh_local(["--path", db_dir, "-q", f"INSERT INTO t FORMAT {f}"], data=payload)
            check_no_crash(res, f"BH type mismatch {f}")
            assert res.returncode != 0, f"expected non-zero exit for type mismatch {f}"

        run_test(f"B.colmatch.reordered.{fmt}", _test_reordered_names)
        run_test(f"B.colmatch.positional.{fmt}", _test_positional)
        run_test(f"B.colmatch.arity_mismatch.{fmt}", _test_arity_mismatch)
        run_test(f"B.colmatch.type_mismatch.{fmt}", _test_type_mismatch)


def suite_c_http_server(tmp_dir: str, ref_tsv: bytes) -> None:
    print("\n=== Suite C: Live dist/bloodhouse-server HTTP wire format tests ===")
    port = find_free_port()
    data_dir = os.path.join(tmp_dir, "http_server_data")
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
    )
    try:
        wait_for_server(port, timeout=10.0)

        # Create the full Phase 1-6 table via HTTP POST
        create_sql = f"CREATE TABLE full_t ({FULL_SCHEMA_SQL}) ENGINE = MergeTree ORDER BY tuple()"
        status, _, body = http_req(port, "POST", "/", body=create_sql.encode("utf-8"))
        assert status == 200, f"CREATE full_t failed: {status} {body!r}"

        # Ingest CH-generated Native, ArrowStream (lz4_frame), and Arrow (zstd) via POST /?query=INSERT+INTO+...
        ingest_specs = [
            ("Native", []),
            ("ArrowStream", ["output_format_arrow_compression_method = 'lz4_frame'"]),
            ("Arrow", ["output_format_arrow_compression_method = 'zstd'"]),
        ]
        for idx, (fmt, settings) in enumerate(ingest_specs):
            tname = f"http_in_{idx}_{fmt.lower()}"
            def _test_http_ingest(tn: str = tname, f: str = fmt, st: list[str] = settings) -> None:
                c_sql = f"CREATE TABLE {tn} ({FULL_SCHEMA_SQL}) ENGINE = MergeTree ORDER BY tuple()"
                s0, _, b0 = http_req(port, "POST", "/", body=c_sql.encode("utf-8"))
                assert s0 == 200, f"CREATE {tn} failed: {s0} {b0!r}"
                payload = ch_export_format(f, extra_settings=st, max_block_size=2, empty=False)
                q = urllib.parse.quote(f"INSERT INTO {tn} FORMAT {f}", safe="")
                s1, _, b1 = http_req(port, "POST", f"/?query={q}", body=payload)
                assert s1 == 200, f"POST INSERT {f} failed: {s1} {b1!r}"
                sel_q = urllib.parse.quote(f"SELECT * FROM {tn} ORDER BY u64 FORMAT TabSeparated", safe="")
                s2, _, b2 = http_req(port, "GET", f"/?query={sel_q}")
                assert s2 == 200, f"GET SELECT {tn} failed: {s2} {b2!r}"
                assert_tsv_eq(b2, ref_tsv, f"HTTP POST ingest {f}")

            run_test(f"C.HTTP.POST_INSERT.{fmt}", _test_http_ingest)

        # Populate full_t from CH Native once for GET/POST query output tests
        native_payload = ch_export_format("Native", max_block_size=2, empty=False)
        q_ins = urllib.parse.quote("INSERT INTO full_t FORMAT Native", safe="")
        si, _, bi = http_req(port, "POST", f"/?query={q_ins}", body=native_payload)
        assert si == 200, f"seed full_t failed: {si} {bi!r}"

        # GET /?query=...&default_format=<fmt> & POST / with X-ClickHouse-Format: <fmt>
        for fmt in ["Native", "Arrow", "ArrowStream"]:
            expected_ct = CONTENT_TYPES[fmt]

            def _test_get(f: str = fmt, ct: str = expected_ct) -> None:
                q = urllib.parse.quote("SELECT * FROM full_t", safe="")
                st, hdrs, body = http_req(port, "GET", f"/?query={q}&default_format={f}")
                assert st == 200, f"GET default_format={f}: status={st} body={body[:200]!r}"
                assert hdrs.get("content-type") == ct, (
                    f"GET {f}: content-type={hdrs.get('content-type')!r}, expected {ct!r}"
                )
                assert hdrs.get("x-clickhouse-format") == f, (
                    f"GET {f}: x-clickhouse-format={hdrs.get('x-clickhouse-format')!r}, expected {f!r}"
                )
                tsv = ch_read_stream_to_tsv(body, f, tmp_dir)
                assert_tsv_eq(tsv, ref_tsv, f"HTTP GET default_format={f}")

            def _test_post_header(f: str = fmt, ct: str = expected_ct) -> None:
                st, hdrs, body = http_req(
                    port,
                    "POST",
                    "/",
                    body=b"SELECT * FROM full_t",
                    headers={"X-ClickHouse-Format": f},
                )
                assert st == 200, f"POST X-ClickHouse-Format={f}: status={st} body={body[:200]!r}"
                assert hdrs.get("content-type") == ct, (
                    f"POST {f}: content-type={hdrs.get('content-type')!r}, expected {ct!r}"
                )
                assert hdrs.get("x-clickhouse-format") == f, (
                    f"POST {f}: x-clickhouse-format={hdrs.get('x-clickhouse-format')!r}, expected {f!r}"
                )
                tsv = ch_read_stream_to_tsv(body, f, tmp_dir)
                assert_tsv_eq(tsv, ref_tsv, f"HTTP POST X-ClickHouse-Format={f}")

            run_test(f"C.HTTP.GET.default_format={fmt}", _test_get)
            run_test(f"C.HTTP.POST.X-ClickHouse-Format={fmt}", _test_post_header)

        # HTTP malformed / adversarial negative tests (server must return 4xx/5xx and stay alive)
        bad_payloads = [
            ("Native.truncated", "Native", native_payload[: len(native_payload) // 2]),
            ("Native.absurd_cols", "Native", check_varuint_encode(10_000_000) + check_varuint_encode(1)),
            ("Native.absurd_rows", "Native", check_varuint_encode(1) + check_varuint_encode(10**12)),
            ("Native.invalid_utf8", "Native", check_varuint_encode(1) + check_varuint_encode(0) + check_varuint_encode(2) + b"\xff\xfe" + check_varuint_encode(5) + b"Int32"),
            ("Arrow.bad_magic", "Arrow", b"NOTARR00garbage"),
            ("ArrowStream.corrupt_fb", "ArrowStream", b"\xff\xff\xff\xff\x10\x00\x00\x00" + b"\xde\xad\xbe\xef" * 4),
        ]
        for label, fmt, payload in bad_payloads:
            def _test_http_bad(lbl: str = label, f: str = fmt, p: bytes = payload) -> None:
                q = urllib.parse.quote(f"INSERT INTO full_t FORMAT {f}", safe="")
                st, _, _ = http_req(port, "POST", f"/?query={q}", body=p)
                assert 400 <= st < 600, f"HTTP bad {lbl}: expected 4xx/5xx, got {st}"
                # Server must still be alive
                ps, _, pb = http_req(port, "GET", "/ping")
                assert ps == 200 and pb.strip() == b"Ok.", f"server unhealthy after {lbl}: {ps} {pb!r}"

            run_test(f"D.HTTP.bad.{label}", _test_http_bad)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5.0)


def suite_d_adversarial_cli(tmp_dir: str) -> None:
    print("\n=== Suite D: Adversarial / malformed negative CLI tests ===")
    db_dir = os.path.join(tmp_dir, "adv_cli_db")
    os.makedirs(db_dir, exist_ok=True)
    must_ok(
        bh_local(["--path", db_dir, "-q", "CREATE TABLE t (a Int32, b String) ENGINE = MergeTree ORDER BY tuple()"]),
        "adv CREATE t",
    )

    good_native = must_ok(
        ch_local(["--query", "SELECT toInt32(1) AS a, 'ok' AS b FORMAT Native"]),
        "adv good native",
    )
    good_arrow_stream = must_ok(
        ch_local(["--query", "SELECT toInt32(1) AS a, 'ok' AS b FORMAT ArrowStream"]),
        "adv good arrow stream",
    )
    good_arrow_file = must_ok(
        ch_local(["--query", "SELECT toInt32(1) AS a, 'ok' AS b FORMAT Arrow"]),
        "adv good arrow file",
    )

    cases: list[tuple[str, str, bytes]] = [
        ("Native.truncated_mid", "Native", good_native[: max(1, len(good_native) // 2)]),
        ("Native.truncated_1byte", "Native", good_native[:-1]),
        ("Native.absurd_cols", "Native", check_varuint_encode(10_000_000) + check_varuint_encode(1)),
        ("Native.absurd_rows", "Native", check_varuint_encode(2) + check_varuint_encode(10**12)),
        (
            "Native.absurd_strlen",
            "Native",
            check_varuint_encode(1) + check_varuint_encode(0) + check_varuint_encode(10**12),
        ),
        (
            "Native.invalid_utf8_colname",
            "Native",
            check_varuint_encode(1)
            + check_varuint_encode(0)
            + check_varuint_encode(2)
            + b"\xff\xfe"
            + check_varuint_encode(5)
            + b"Int32",
        ),
        (
            "Native.invalid_utf8_typename",
            "Native",
            check_varuint_encode(1)
            + check_varuint_encode(0)
            + check_varuint_encode(1)
            + b"a"
            + check_varuint_encode(2)
            + b"\xc3\x28",
        ),
        ("ArrowStream.truncated", "ArrowStream", good_arrow_stream[: max(1, len(good_arrow_stream) // 2)]),
        (
            "ArrowStream.corrupt_fb",
            "ArrowStream",
            b"\xff\xff\xff\xff\x18\x00\x00\x00" + b"\xaa" * 24,
        ),
        ("Arrow.truncated", "Arrow", good_arrow_file[: max(1, len(good_arrow_file) // 2)]),
        ("Arrow.bad_magic", "Arrow", b"BADMAG\x00\x00" + good_arrow_file[8:]),
        ("Arrow.bad_footer_magic", "Arrow", good_arrow_file[:-6] + b"BADMAG"),
        ("Arrow.corrupt_fb", "Arrow", b"ARROW1\x00\x00\xff\xff\xff\xff\x18\x00\x00\x00" + b"\x55" * 24),
    ]

    for label, fmt, payload in cases:
        def _test_bad(lbl: str = label, f: str = fmt, p: bytes = payload) -> None:
            res = bh_local(["--path", db_dir, "-q", f"INSERT INTO t FORMAT {f}"], data=p)
            check_no_crash(res, f"CLI bad {lbl}")
            assert res.returncode != 0, f"CLI bad {lbl}: expected non-zero exit, got 0"

        run_test(f"D.CLI.bad.{label}", _test_bad)


def main() -> int:
    for path in [CH_BIN, BH_LOCAL, BH_SERVER, WIRE_PROBE]:
        if not os.path.isfile(path):
            print(f"ERROR: missing required binary: {path}", file=sys.stderr)
            return 2

    global CH_CWD
    tmp_dir = tempfile.mkdtemp(prefix="bh_wire_formats_")
    CH_CWD = os.path.join(tmp_dir, "ch_cwd")
    os.makedirs(CH_CWD, exist_ok=True)
    try:
        ref_tsv = ch_canonical_tsv(tmp_dir)
        suite_a_wire_probe_to_ch(tmp_dir, ref_tsv)
        suite_b_bidirectional_local(tmp_dir, ref_tsv)
        suite_c_http_server(tmp_dir, ref_tsv)
        suite_d_adversarial_cli(tmp_dir)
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
