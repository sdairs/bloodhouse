#!/usr/bin/env python3
"""Bidirectional Apache Parquet 2.x conformance suite against pyarrow 27.0.0.

Exercises `dist/parquet-probe` (Pure Blood `packages/parquet`, zero FFI):
  1. Suite 1: pyarrow 27.0.0 -> parquet-probe -> pyarrow 27.0.0
     - All modern physical types (required & nullable)
     - INT96 deprecated timestamp read via `read-int96`
     - All logical types (string, signed/unsigned ints, date32, time32/64,
       timestamp, decimal128, uuid, float16, json, null)
     - Nested Dremel schemas (struct, list, list<list>, list<struct>,
       struct<list, map>, map)
     - V1 and V2 data pages
     - All 6 read codecs (NONE, SNAPPY, GZIP, ZSTD, LZ4_RAW, BROTLI) and
       all 5 write codecs (none, snappy, gzip, zstd, lz4_raw)
     - Encodings (plain, dict + fallback, delta, delta_len, bss, rle) and
       reading pyarrow DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY,
       DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT, RLE_DICTIONARY, PLAIN
     - Multi-page & multi-row-group with page index & column orders
     - 0-row schema-only round-trip
  2. Suite 2: parquet-probe emit-all -> pyarrow 27.0.0
     - All 5 write codecs, V1 & V2 pages, and --bloom
     - Schema/type/value verification, row-group statistics, page index,
       column orders, and `verify-bloom` checks
  3. Suite 3: Adversarial / malformed negative tests
     - Bad leading/trailing magic, encrypted PARE magic, truncated files,
       bit-flipped V1/V2 CRC32 page bodies (with & without --no-verify-crc),
       absurd footer length, unsupported codecs (LZO=3, LZ4=5)
     - Clean non-zero exit required (no crash signals)
"""

from __future__ import annotations

import datetime
import decimal
import io
import json
import math
import os
import struct
import subprocess
import sys
import tempfile
import uuid
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PROBE_BIN = os.path.join(REPO_ROOT, "dist", "parquet-probe")

READ_CODECS = ["NONE", "SNAPPY", "GZIP", "ZSTD", "LZ4_RAW", "BROTLI"]
WRITE_CODECS = ["none", "snappy", "gzip", "zstd", "lz4_raw"]

FAILURES: list[str] = []
PASSED = 0


def ok(name: str) -> None:
    global PASSED
    PASSED += 1
    print(f"  [PASS] {name}")


def fail(name: str, detail: str) -> None:
    FAILURES.append(f"{name}: {detail}")
    print(f"  [FAIL] {name}: {detail}")


def run_probe(args: list[str], timeout: int = 30) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [PROBE_BIN, *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
    )


def float_sign_equal(a: float, b: float) -> bool:
    if math.isnan(a) and math.isnan(b):
        return True
    if math.isnan(a) or math.isnan(b):
        return False
    if a == 0.0 and b == 0.0:
        return math.copysign(1.0, a) == math.copysign(1.0, b)
    return a == b


def values_equal(a: Any, b: Any, *, check_zero_sign: bool = False) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    if isinstance(a, float) and isinstance(b, float):
        if math.isnan(a) and math.isnan(b):
            return True
        if check_zero_sign:
            return float_sign_equal(a, b)
        return a == b
    if isinstance(a, bytes) and isinstance(b, (bytes, bytearray)):
        return bytes(a) == bytes(b)
    if isinstance(a, uuid.UUID) and isinstance(b, uuid.UUID):
        return a == b
    if isinstance(a, uuid.UUID) and isinstance(b, (bytes, bytearray)):
        return a.bytes == bytes(b)
    if isinstance(b, uuid.UUID) and isinstance(a, (bytes, bytearray)):
        return bytes(a) == b.bytes
    if isinstance(a, decimal.Decimal) and isinstance(b, decimal.Decimal):
        return a == b
    if isinstance(a, dict) and isinstance(b, dict):
        if set(a.keys()) != set(b.keys()):
            return False
        return all(values_equal(a[k], b[k], check_zero_sign=check_zero_sign) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            return False
        return all(values_equal(x, y, check_zero_sign=check_zero_sign) for x, y in zip(a, b))
    if isinstance(a, tuple) and isinstance(b, tuple):
        if len(a) != len(b):
            return False
        return all(values_equal(x, y, check_zero_sign=check_zero_sign) for x, y in zip(a, b))
    return a == b


def _normalize_map_value(val: Any) -> Any:
    """Convert pyarrow map list-of-tuples [(k, v), ...] to a comparable form."""
    if val is None:
        return None
    if isinstance(val, list) and (len(val) == 0 or (isinstance(val[0], tuple) and len(val[0]) == 2)):
        return sorted(val, key=lambda kv: (kv[0] is None, str(kv[0])))
    return val


def _column_to_pylist(col: pa.ChunkedArray, field_type: pa.DataType) -> list[Any]:
    if pa.types.is_time64(field_type) and field_type.unit == "ns":
        return col.cast(pa.int64()).to_pylist()
    if pa.types.is_timestamp(field_type) and field_type.unit == "ns":
        return col.cast(pa.int64()).to_pylist()
    return col.to_pylist()


def tables_equal(
    expected: pa.Table,
    actual: pa.Table,
    *,
    check_zero_sign: bool = False,
) -> tuple[bool, str]:
    if expected.num_rows != actual.num_rows:
        return False, f"row count mismatch: expected {expected.num_rows}, got {actual.num_rows}"
    if expected.column_names != actual.column_names:
        return False, f"column names mismatch: expected {expected.column_names}, got {actual.column_names}"
    for name in expected.column_names:
        c_exp = expected.column(name)
        c_act = actual.column(name)
        field_type = expected.schema.field(name).type
        exp_list = _column_to_pylist(c_exp, field_type)
        act_list = _column_to_pylist(c_act, actual.schema.field(name).type)
        is_top_map = pa.types.is_map(field_type)
        for row_idx, (ve, va) in enumerate(zip(exp_list, act_list)):
            if is_top_map:
                ve = _normalize_map_value(ve)
                va = _normalize_map_value(va)
            if not values_equal(ve, va, check_zero_sign=check_zero_sign):
                return (
                    False,
                    f"col={name!r} row={row_idx}: expected {ve!r} ({type(ve).__name__}), "
                    f"got {va!r} ({type(va).__name__})",
                )
    return True, ""


def write_pq(path: str, table: pa.Table, **kwargs: Any) -> None:
    pq.write_table(table, path, **kwargs)


def inspect_json(path: str, extra_args: list[str] | None = None) -> dict[str, Any]:
    args = ["inspect", path]
    if extra_args:
        args.extend(extra_args)
    res = run_probe(args)
    if res.returncode != 0:
        raise RuntimeError(
            f"inspect failed (rc={res.returncode}): {res.stderr.decode(errors='replace').strip()}"
        )
    return json.loads(res.stdout.decode("utf-8"))


def roundtrip_check(
    name: str,
    tmpdir: str,
    table: pa.Table,
    *,
    write_kwargs: dict[str, Any] | None = None,
    probe_args: list[str] | None = None,
    check_zero_sign: bool = False,
    check_page_index: bool = False,
    check_column_orders: bool = False,
) -> pa.Table | None:
    in_path = os.path.join(tmpdir, f"{name}.in.parquet")
    out_path = os.path.join(tmpdir, f"{name}.out.parquet")
    wk = write_kwargs or {}
    pa_args = probe_args or []
    try:
        write_pq(in_path, table, **wk)
        res = run_probe(["roundtrip", in_path, out_path, *pa_args])
        if res.returncode != 0:
            fail(
                name,
                f"probe roundtrip failed (rc={res.returncode}): "
                f"{res.stderr.decode(errors='replace').strip()}",
            )
            return None
        actual = pq.read_table(out_path)
        eq, msg = tables_equal(table, actual, check_zero_sign=check_zero_sign)
        if not eq:
            fail(name, msg)
            return None
        if check_page_index or check_column_orders:
            info = inspect_json(out_path)
            if check_page_index and not info.get("has_page_index"):
                fail(name, f"expected has_page_index=True, got {info.get('has_page_index')}")
                return None
            if check_column_orders and not info.get("has_column_orders"):
                fail(name, f"expected has_column_orders=True, got {info.get('has_column_orders')}")
                return None
        ok(name)
        return actual
    except Exception as exc:
        fail(name, f"exception: {exc}")
        return None


# ---------------------------------------------------------------------------
# Minimal Thrift Compact Protocol helpers (for surgical negative tests)
# ---------------------------------------------------------------------------


class _CompactReader:
    def __init__(self, data: bytes, pos: int = 0) -> None:
        self.data = data
        self.pos = pos

    def read_u8(self) -> int:
        b = self.data[self.pos]
        self.pos += 1
        return b

    def read_varint(self) -> int:
        result = 0
        shift = 0
        while True:
            b = self.read_u8()
            result |= (b & 0x7F) << shift
            if (b & 0x80) == 0:
                return result
            shift += 7

    def read_zigzag_i32(self) -> int:
        n = self.read_varint()
        return (n >> 1) ^ -(n & 1)

    def read_field_header(self, last_id: int) -> tuple[int, int]:
        """Returns (field_type, field_id); (0, 0) on STOP."""
        b = self.read_u8()
        if b == 0:
            return 0, 0
        delta = (b >> 4) & 0x0F
        ftype = b & 0x0F
        if delta == 0:
            fid = self.read_zigzag_i32()
        else:
            fid = last_id + delta
        return ftype, fid

    def skip_type(self, ftype: int) -> None:
        if ftype in (1, 2):  # BOOL_TRUE, BOOL_FALSE (in struct header)
            return
        if ftype == 3:  # BYTE
            self.pos += 1
        elif ftype in (4, 5, 6):  # I16, I32, I64
            self.read_varint()
        elif ftype == 7:  # DOUBLE
            self.pos += 8
        elif ftype == 8:  # BINARY
            ln = self.read_varint()
            self.pos += ln
        elif ftype in (9, 10):  # LIST, SET
            hdr = self.read_u8()
            size = (hdr >> 4) & 0x0F
            elem_type = hdr & 0x0F
            if size == 15:
                size = self.read_varint()
            for _ in range(size):
                self.skip_type(elem_type)
        elif ftype == 11:  # MAP
            size = self.read_varint()
            if size == 0:
                return
            kv = self.read_u8()
            kt = (kv >> 4) & 0x0F
            vt = kv & 0x0F
            for _ in range(size):
                self.skip_type(kt)
                self.skip_type(vt)
        elif ftype == 12:  # STRUCT
            last = 0
            while True:
                ft, fid = self.read_field_header(last)
                if ft == 0:
                    break
                last = fid
                self.skip_type(ft)
        else:
            raise ValueError(f"unknown Thrift compact type {ftype}")


def locate_first_page_payload(data: bytes) -> tuple[int, int]:
    """Return (payload_offset, compressed_page_size) for the page starting at byte 4."""
    assert data[:4] == b"PAR1", "missing leading PAR1"
    r = _CompactReader(data, pos=4)
    compressed_size = -1
    last_id = 0
    while True:
        ft, fid = r.read_field_header(last_id)
        if ft == 0:
            break
        last_id = fid
        if fid == 3 and ft == 5:  # PageHeader.compressed_page_size (i32)
            compressed_size = r.read_zigzag_i32()
        else:
            r.skip_type(ft)
    if compressed_size <= 0:
        raise ValueError(f"invalid compressed_page_size: {compressed_size}")
    return r.pos, compressed_size


def patch_first_column_codec(data: bytes, new_codec: int) -> bytes:
    """Patch FileMetaData.row_groups[0].columns[0].meta_data.codec to new_codec (1-byte zigzag)."""
    assert data[:4] == b"PAR1" and data[-4:] == b"PAR1"
    footer_len = struct.unpack_from("<I", data, len(data) - 8)[0]
    footer_start = len(data) - 8 - footer_len
    r = _CompactReader(data, pos=footer_start)
    # Walk FileMetaData -> field 4 (row_groups: list<RowGroup>)
    last_id = 0
    while True:
        ft, fid = r.read_field_header(last_id)
        if ft == 0:
            raise ValueError("row_groups not found")
        last_id = fid
        if fid == 4 and ft == 9:
            hdr = r.read_u8()
            size = (hdr >> 4) & 0x0F
            if size == 15:
                size = r.read_varint()
            if size == 0:
                raise ValueError("no row groups")
            break
        r.skip_type(ft)
    # Inside RowGroup[0] -> field 1 (columns: list<ColumnChunk>)
    last_id = 0
    while True:
        ft, fid = r.read_field_header(last_id)
        if ft == 0:
            raise ValueError("columns not found")
        last_id = fid
        if fid == 1 and ft == 9:
            hdr = r.read_u8()
            size = (hdr >> 4) & 0x0F
            if size == 15:
                size = r.read_varint()
            if size == 0:
                raise ValueError("no columns")
            break
        r.skip_type(ft)
    # Inside ColumnChunk[0] -> field 3 (meta_data: ColumnMetaData)
    last_id = 0
    while True:
        ft, fid = r.read_field_header(last_id)
        if ft == 0:
            raise ValueError("meta_data not found")
        last_id = fid
        if fid == 3 and ft == 12:
            break
        r.skip_type(ft)
    # Inside ColumnMetaData -> field 4 (codec: i32)
    last_id = 0
    while True:
        ft, fid = r.read_field_header(last_id)
        if ft == 0:
            raise ValueError("codec field not found")
        last_id = fid
        if fid == 4 and ft == 5:
            val_start = r.pos
            _ = r.read_zigzag_i32()
            val_end = r.pos
            if val_end - val_start != 1:
                raise ValueError("expected 1-byte codec varint")
            new_zz = (new_codec << 1) ^ (new_codec >> 31)
            assert new_zz < 128
            out = bytearray(data)
            out[val_start] = new_zz
            return bytes(out)
        r.skip_type(ft)


# ---------------------------------------------------------------------------
# Suite 1: pyarrow 27.0.0 -> parquet-probe -> pyarrow 27.0.0
# ---------------------------------------------------------------------------


def build_physical_table() -> pa.Table:
    schema = pa.schema(
        [
            pa.field("req_bool", pa.bool_(), nullable=False),
            pa.field("opt_bool", pa.bool_(), nullable=True),
            pa.field("req_i32", pa.int32(), nullable=False),
            pa.field("opt_i32", pa.int32(), nullable=True),
            pa.field("req_i64", pa.int64(), nullable=False),
            pa.field("opt_i64", pa.int64(), nullable=True),
            pa.field("req_f32", pa.float32(), nullable=False),
            pa.field("opt_f32", pa.float32(), nullable=True),
            pa.field("req_f64", pa.float64(), nullable=False),
            pa.field("opt_f64", pa.float64(), nullable=True),
            pa.field("req_bin", pa.binary(), nullable=False),
            pa.field("opt_bin", pa.binary(), nullable=True),
            pa.field("req_flba4", pa.binary(4), nullable=False),
            pa.field("opt_flba4", pa.binary(4), nullable=True),
        ]
    )
    return pa.table(
        {
            "req_bool": [True, False, True, False, True, False],
            "opt_bool": [True, None, False, None, True, False],
            "req_i32": [0, 1, -1, 2147483647, -2147483648, 42],
            "opt_i32": [10, None, -20, 0, None, 999999],
            "req_i64": [0, 1, -1, 9223372036854775807, -9223372036854775808, 1234567890123],
            "opt_i64": [None, 42, -999999999999, None, 0, 7],
            "req_f32": [0.0, -0.0, 1.5, -3.25, float("inf"), float("-inf")],
            "opt_f32": [float("nan"), None, 0.0, -0.0, 42.5, None],
            "req_f64": [0.0, -0.0, math.pi, -math.e, float("inf"), float("-inf")],
            "opt_f64": [float("nan"), None, 1.23456789012345, None, -0.0, 0.0],
            "req_bin": [b"", b"a", b"\x00\x01\xff", b"hello", b"parquet", b"\xde\xad\xbe\xef"],
            "opt_bin": [b"x", None, b"", b"\x00\xff", None, b"end"],
            "req_flba4": [b"abcd", b"\x00\x00\x00\x00", b"\xff\xff\xff\xff", b"1234", b"wxyz", b"\x01\x02\x03\x04"],
            "opt_flba4": [b"aaaa", None, b"bbbb", None, b"\x00\x01\x02\x03", b"zzzz"],
        },
        schema=schema,
    )


def build_logical_table() -> pa.Table:
    uuids = [
        uuid.UUID("00000000-0000-0000-0000-000000000000"),
        uuid.UUID("550e8400-e29b-41d4-a716-446655440000"),
        None,
        uuid.UUID("ffffffff-ffff-ffff-ffff-ffffffffffff"),
    ]
    fields: list[pa.Field] = [
        pa.field("c_str", pa.string(), nullable=True),
        pa.field("c_i8", pa.int8(), nullable=True),
        pa.field("c_i16", pa.int16(), nullable=True),
        pa.field("c_i32", pa.int32(), nullable=True),
        pa.field("c_i64", pa.int64(), nullable=True),
        pa.field("c_u8", pa.uint8(), nullable=True),
        pa.field("c_u16", pa.uint16(), nullable=True),
        pa.field("c_u32", pa.uint32(), nullable=True),
        pa.field("c_u64", pa.uint64(), nullable=True),
        pa.field("c_date32", pa.date32(), nullable=True),
        pa.field("c_time32_ms", pa.time32("ms"), nullable=True),
        pa.field("c_time64_us", pa.time64("us"), nullable=True),
        pa.field("c_time64_ns", pa.time64("ns"), nullable=True),
        pa.field("c_ts_ms_utc", pa.timestamp("ms", tz="UTC"), nullable=True),
        pa.field("c_ts_us_utc", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("c_ts_ns_utc", pa.timestamp("ns", tz="UTC"), nullable=True),
        pa.field("c_ts_us_naive", pa.timestamp("us", tz=None), nullable=True),
        pa.field("c_dec_7_2", pa.decimal128(7, 2), nullable=True),
        pa.field("c_dec_15_2", pa.decimal128(15, 2), nullable=True),
        pa.field("c_dec_25_2", pa.decimal128(25, 2), nullable=True),
        pa.field("c_dec_38_10", pa.decimal128(38, 10), nullable=True),
    ]
    data: dict[str, Any] = {
        "c_str": ["hello", "", None, "unicode-\u00e9\u4e2d\U0001f600"],
        "c_i8": [-128, 0, None, 127],
        "c_i16": [-32768, 0, None, 32767],
        "c_i32": [-2147483648, 0, None, 2147483647],
        "c_i64": [-9223372036854775808, 0, None, 9223372036854775807],
        "c_u8": [0, 127, None, 255],
        "c_u16": [0, 32767, None, 65535],
        "c_u32": [0, 2147483647, None, 4294967295],
        "c_u64": [0, 9223372036854775807, None, 18446744073709551615],
        "c_date32": [datetime.date(1970, 1, 1), datetime.date(2025, 12, 31), None, datetime.date(1960, 6, 15)],
        "c_time32_ms": [datetime.time(0, 0, 0), datetime.time(12, 34, 56, 789000), None, datetime.time(23, 59, 59, 999000)],
        "c_time64_us": [datetime.time(0, 0, 0), datetime.time(12, 34, 56, 789123), None, datetime.time(23, 59, 59, 999999)],
        "c_time64_ns": [0, 12345678901234, None, 86399999999999],
        "c_ts_ms_utc": [
            datetime.datetime(1970, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc),
            datetime.datetime(2025, 6, 15, 10, 20, 30, 456000, tzinfo=datetime.timezone.utc),
            None,
            datetime.datetime(1969, 12, 31, 23, 59, 59, 500000, tzinfo=datetime.timezone.utc),
        ],
        "c_ts_us_utc": [
            datetime.datetime(1970, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc),
            datetime.datetime(2025, 6, 15, 10, 20, 30, 456789, tzinfo=datetime.timezone.utc),
            None,
            datetime.datetime(2000, 2, 29, 12, 0, 0, 1, tzinfo=datetime.timezone.utc),
        ],
        "c_ts_ns_utc": [0, 1750000000123456789, None, -1000000000],
        "c_ts_us_naive": [
            datetime.datetime(1970, 1, 1, 0, 0, 0),
            datetime.datetime(2025, 6, 15, 10, 20, 30, 456789),
            None,
            datetime.datetime(1999, 12, 31, 23, 59, 59, 999999),
        ],
        "c_dec_7_2": [decimal.Decimal("0.00"), decimal.Decimal("12345.67"), None, decimal.Decimal("-99999.99")],
        "c_dec_15_2": [decimal.Decimal("0.00"), decimal.Decimal("1234567890123.45"), None, decimal.Decimal("-1234567890123.45")],
        "c_dec_25_2": [decimal.Decimal("0.00"), decimal.Decimal("12345678901234567890123.45"), None, decimal.Decimal("-99999999999999999999999.99")],
        "c_dec_38_10": [
            decimal.Decimal("0.0000000000"),
            decimal.Decimal("1234567890123456789012345678.1234567890"),
            None,
            decimal.Decimal("-1234567890123456789012345678.1234567890"),
        ],
    }
    if hasattr(pa, "uuid"):
        fields.append(pa.field("c_uuid", pa.uuid(), nullable=True))
        data["c_uuid"] = pa.array([u.bytes if u is not None else None for u in uuids], type=pa.binary(16)).cast(pa.uuid())
    if hasattr(pa, "float16"):
        fields.append(pa.field("c_f16", pa.float16(), nullable=True))
        data["c_f16"] = pa.array([0.0, 1.5, None, -2.25], type=pa.float16())
    if hasattr(pa, "json_"):
        fields.append(pa.field("c_json", pa.json_(), nullable=True))
        data["c_json"] = pa.array(['{"a":1}', "[]", None, '{"k":"v"}'], type=pa.utf8()).cast(pa.json_())
    if hasattr(pa, "null"):
        fields.append(pa.field("c_null", pa.null(), nullable=True))
        data["c_null"] = pa.nulls(4, type=pa.null())
    return pa.table(data, schema=pa.schema(fields))


def build_nested_table() -> pa.Table:
    schema = pa.schema(
        [
            pa.field(
                "s_nested",
                pa.struct(
                    [
                        pa.field("a", pa.int32(), nullable=True),
                        pa.field("b", pa.string(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
            pa.field("l_i32", pa.list_(pa.int32()), nullable=True),
            pa.field("ll_i32", pa.list_(pa.list_(pa.int32())), nullable=True),
            pa.field(
                "l_struct",
                pa.list_(
                    pa.struct(
                        [
                            pa.field("a", pa.int32(), nullable=True),
                            pa.field("b", pa.string(), nullable=True),
                        ]
                    )
                ),
                nullable=True,
            ),
            pa.field(
                "s_list_map",
                pa.struct(
                    [
                        pa.field("l", pa.list_(pa.int32()), nullable=True),
                        pa.field("m", pa.map_(pa.string(), pa.int64()), nullable=True),
                    ]
                ),
                nullable=True,
            ),
            pa.field("m_str_i64", pa.map_(pa.string(), pa.int64()), nullable=True),
        ]
    )
    return pa.table(
        {
            "s_nested": [
                {"a": 1, "b": "x"},
                None,
                {"a": None, "b": "y"},
                {"a": 4, "b": None},
                {"a": None, "b": None},
                {"a": -5, "b": ""},
            ],
            "l_i32": [
                [1, 2, 3],
                [],
                None,
                [None],
                [10, None, 20],
                [42],
            ],
            "ll_i32": [
                [[1, 2], [], None, [None, 3]],
                [],
                None,
                [[]],
                [None],
                [[7, 8, 9]],
            ],
            "l_struct": [
                [{"a": 1, "b": "one"}, {"a": 2, "b": None}],
                [],
                None,
                [None, {"a": None, "b": "only_b"}],
                [{"a": 9, "b": "nine"}],
                [None],
            ],
            "s_list_map": [
                {"l": [1, 2], "m": [("k1", 10), ("k2", None)]},
                None,
                {"l": [], "m": []},
                {"l": None, "m": None},
                {"l": [None], "m": [("only", 99)]},
                {"l": [3, 4, 5], "m": [("a", 1), ("b", 2)]},
            ],
            "m_str_i64": [
                [("alpha", 1), ("beta", 2)],
                [],
                None,
                [("null_val", None)],
                [("neg", -100), ("zero", 0)],
                [("solo", 777)],
            ],
        },
        schema=schema,
    )


def suite1_pyarrow_roundtrip(tmpdir: str) -> None:
    print("\n=== Suite 1: pyarrow 27.0.0 -> parquet-probe -> pyarrow 27.0.0 ===")

    phys = build_physical_table()
    roundtrip_check("s1_physical_v1", tmpdir, phys, write_kwargs={"data_page_version": "1.0"}, check_zero_sign=True)
    roundtrip_check("s1_physical_v2", tmpdir, phys, write_kwargs={"data_page_version": "2.0"}, probe_args=["--v2"], check_zero_sign=True)

    # INT96 deprecated timestamp read test
    int96_tbl = pa.table(
        {
            "ts_req": pa.array(
                [
                    datetime.datetime(1970, 1, 1, 0, 0, 0),
                    datetime.datetime(2024, 6, 15, 12, 30, 45),
                    datetime.datetime(2000, 2, 29, 23, 59, 59),
                ],
                type=pa.timestamp("ns"),
            ),
            "ts_opt": pa.array(
                [
                    datetime.datetime(2025, 1, 1, 0, 0, 0),
                    None,
                    datetime.datetime(1999, 12, 31, 23, 59, 59),
                ],
                type=pa.timestamp("ns"),
            ),
        },
        schema=pa.schema(
            [
                pa.field("ts_req", pa.timestamp("ns"), nullable=False),
                pa.field("ts_opt", pa.timestamp("ns"), nullable=True),
            ]
        ),
    )
    int96_path = os.path.join(tmpdir, "s1_int96.parquet")
    try:
        write_pq(int96_path, int96_tbl, use_deprecated_int96_timestamps=True)
        pf = pq.ParquetFile(int96_path)
        assert pf.schema.column(0).physical_type == "INT96"
        res = run_probe(["read-int96", int96_path])
        out_str = res.stdout.decode("utf-8", errors="replace").strip()
        if res.returncode != 0:
            fail("s1_int96_read", f"rc={res.returncode}: {res.stderr.decode(errors='replace').strip()}")
        elif out_str != "rows=3 values=5":
            fail("s1_int96_read", f"expected 'rows=3 values=5', got {out_str!r}")
        else:
            ok("s1_int96_read")
    except Exception as exc:
        fail("s1_int96_read", f"exception: {exc}")

    # Logical types
    logical = build_logical_table()
    roundtrip_check("s1_logical_v1", tmpdir, logical, write_kwargs={"data_page_version": "1.0"})
    roundtrip_check("s1_logical_v2", tmpdir, logical, write_kwargs={"data_page_version": "2.0"}, probe_args=["--v2"])

    # Nested Dremel schemas
    nested = build_nested_table()
    roundtrip_check("s1_nested_v1", tmpdir, nested, write_kwargs={"data_page_version": "1.0"})
    roundtrip_check("s1_nested_v2", tmpdir, nested, write_kwargs={"data_page_version": "2.0"}, probe_args=["--v2"])

    # All 6 read codecs -> parquet-probe -> pyarrow
    for rcodec in READ_CODECS:
        roundtrip_check(
            f"s1_read_codec_{rcodec.lower()}",
            tmpdir,
            phys,
            write_kwargs={"compression": rcodec, "data_page_version": "1.0"},
        )

    # All 5 write codecs
    for wcodec in WRITE_CODECS:
        roundtrip_check(
            f"s1_write_codec_{wcodec}",
            tmpdir,
            phys,
            write_kwargs={"compression": "NONE"},
            probe_args=["--codec", wcodec],
        )
        roundtrip_check(
            f"s1_write_codec_{wcodec}_v2",
            tmpdir,
            nested,
            write_kwargs={"compression": "NONE", "data_page_version": "2.0"},
            probe_args=["--codec", wcodec, "--v2"],
        )

    # Probe write encodings (plain, dict, dict fallback, delta, delta_len, bss, rle)
    enc_tbl = pa.table(
        {
            "i32": pa.array([(i * 17) % 1000 if i % 7 != 0 else None for i in range(60)], type=pa.int32()),
            "i64": pa.array([i * 1000000 - 50000 for i in range(60)], type=pa.int64()),
            "f32": pa.array([float(i) * 0.25 for i in range(60)], type=pa.float32()),
            "f64": pa.array([float(i) * 0.125 for i in range(60)], type=pa.float64()),
            "s": pa.array([f"item_{i % 20:03d}" if i % 9 != 0 else None for i in range(60)], type=pa.string()),
            "b": pa.array([i % 2 == 0 for i in range(60)], type=pa.bool_()),
        }
    )
    for enc in ["plain", "dict", "delta", "delta_len", "bss", "rle"]:
        roundtrip_check(
            f"s1_probe_enc_{enc}",
            tmpdir,
            enc_tbl,
            probe_args=["--encoding", enc],
        )
    roundtrip_check(
        "s1_probe_enc_dict_fallback",
        tmpdir,
        enc_tbl,
        probe_args=["--encoding", "dict", "--dict-limit", "5"],
    )

    # Reading pyarrow-written encodings
    pa_enc_num = pa.table(
        {
            "i32": pa.array([i * 13 - 200 if i % 5 != 0 else None for i in range(50)], type=pa.int32()),
            "i64": pa.array([i * 99999999 for i in range(50)], type=pa.int64()),
            "f32": pa.array([float(i) * 1.5 for i in range(50)], type=pa.float32()),
            "f64": pa.array([float(i) * -0.75 for i in range(50)], type=pa.float64()),
        }
    )
    for pa_enc in ["PLAIN", "DELTA_BINARY_PACKED", "BYTE_STREAM_SPLIT"]:
        col_enc = {"i32": pa_enc, "i64": pa_enc}
        if pa_enc in ("PLAIN", "BYTE_STREAM_SPLIT"):
            col_enc["f32"] = pa_enc
            col_enc["f64"] = pa_enc
        roundtrip_check(
            f"s1_pa_read_enc_{pa_enc.lower()}",
            tmpdir,
            pa_enc_num,
            write_kwargs={"use_dictionary": False, "column_encoding": col_enc},
        )

    pa_enc_str = pa.table(
        {
            "s": pa.array(
                [f"prefix_{i % 5}_value_{i:04d}" if i % 6 != 0 else None for i in range(50)],
                type=pa.string(),
            ),
            "bin": pa.array([f"bin_{i:03d}".encode("ascii") for i in range(50)], type=pa.binary()),
        }
    )
    for pa_enc in ["PLAIN", "DELTA_LENGTH_BYTE_ARRAY", "DELTA_BYTE_ARRAY"]:
        roundtrip_check(
            f"s1_pa_read_str_enc_{pa_enc.lower()}",
            tmpdir,
            pa_enc_str,
            write_kwargs={
                "use_dictionary": False,
                "column_encoding": {"s": pa_enc, "bin": pa_enc},
            },
        )

    roundtrip_check(
        "s1_pa_read_enc_rle_dictionary",
        tmpdir,
        pa_enc_str,
        write_kwargs={"use_dictionary": True},
    )

    # Multi-page & multi-row-group with page index and column orders
    mp_tbl = pa.table(
        {
            "id": pa.array(list(range(100)), type=pa.int32()),
            "val": pa.array([i * 3.5 if i % 10 != 0 else None for i in range(100)], type=pa.float64()),
            "label": pa.array([f"row_label_{i:04d}" for i in range(100)], type=pa.string()),
        }
    )
    roundtrip_check(
        "s1_multipage_multirg",
        tmpdir,
        mp_tbl,
        write_kwargs={"data_page_size": 256, "row_group_size": 10, "write_page_index": True},
        probe_args=["--page-size", "128", "--rg-rows", "15"],
        check_page_index=True,
        check_column_orders=True,
    )

    # 0-row schema-only round-trip
    empty_tbl = pa.table(
        {
            "a": pa.array([], type=pa.int32()),
            "b": pa.array([], type=pa.string()),
            "c": pa.array([], type=pa.list_(pa.int64())),
        }
    )
    roundtrip_check("s1_empty_0row", tmpdir, empty_tbl)


# ---------------------------------------------------------------------------
# Suite 2: parquet-probe emit-all -> pyarrow 27.0.0
# ---------------------------------------------------------------------------


def suite2_emit_all(tmpdir: str) -> None:
    print("\n=== Suite 2: parquet-probe emit-all -> pyarrow 27.0.0 ===")

    baseline: pa.Table | None = None
    for codec in WRITE_CODECS:
        for v2 in (False, True):
            tag = f"s2_emit_all_{codec}_{'v2' if v2 else 'v1'}"
            out_path = os.path.join(tmpdir, f"{tag}.parquet")
            args = ["emit-all", out_path, "--codec", codec, "--bloom"]
            if v2:
                args.append("--v2")
            try:
                res = run_probe(args)
                if res.returncode != 0:
                    fail(tag, f"emit-all failed (rc={res.returncode}): {res.stderr.decode(errors='replace').strip()}")
                    continue
                pf = pq.ParquetFile(out_path)
                tbl = pq.read_table(out_path)
                if tbl.num_rows <= 0:
                    fail(tag, f"expected >0 rows, got {tbl.num_rows}")
                    continue
                # Verify row-group metadata & statistics are readable by pyarrow
                rg0 = pf.metadata.row_group(0)
                if rg0.num_rows <= 0:
                    fail(tag, f"expected rg0.num_rows > 0, got {rg0.num_rows}")
                    continue
                for col_i in range(rg0.num_columns):
                    col_meta = rg0.column(col_i)
                    st = col_meta.statistics
                    if st is not None:
                        _ = st.null_count
                        _ = st.has_min_max
                        if st.has_min_max:
                            if st.physical_type == "INT64" and "nanos" in str(st.logical_type).lower():
                                _ = st.min_raw
                                _ = st.max_raw
                            else:
                                _ = st.min
                                _ = st.max

                info = inspect_json(out_path)
                if not info.get("has_column_orders"):
                    fail(tag, f"expected has_column_orders=True, got {info}")
                    continue
                if not info.get("has_page_index"):
                    fail(tag, f"expected has_page_index=True, got {info}")
                    continue
                if not info.get("has_bloom_filter"):
                    fail(tag, f"expected has_bloom_filter=True, got {info}")
                    continue

                if baseline is None:
                    baseline = tbl
                else:
                    eq, msg = tables_equal(baseline, tbl, check_zero_sign=True)
                    if not eq:
                        fail(tag, f"mismatch vs baseline: {msg}")
                        continue
                ok(tag)

                # Verify bloom filters for c_i32, c_i64, c_str once (codec=none, v1)
                if codec == "none" and not v2:
                    bloom_checks = [
                        ("c_i32", "i32"),
                        ("c_i64", "i64"),
                        ("c_str", "str"),
                    ]
                    for col_name, btype in bloom_checks:
                        btag = f"s2_verify_bloom_{col_name}"
                        if col_name not in tbl.column_names:
                            fail(btag, f"column {col_name!r} not in {tbl.column_names}")
                            continue
                        col_idx = tbl.schema.get_field_index(col_name)
                        col_vals = [v for v in tbl.column(col_name).to_pylist() if v is not None]
                        if not col_vals:
                            fail(btag, f"no non-null values in {col_name}")
                            continue
                        sample = col_vals[0]
                        bres = run_probe(["verify-bloom", out_path, "0", str(col_idx), btype, str(sample)])
                        bout = bres.stdout.decode("utf-8", errors="replace").strip()
                        if bres.returncode != 0:
                            fail(btag, f"rc={bres.returncode}: {bres.stderr.decode(errors='replace').strip()}")
                        elif bout != "true":
                            fail(btag, f"expected 'true' for {col_name}={sample!r} (col_idx={col_idx}), got {bout!r}")
                        else:
                            ok(btag)
            except Exception as exc:
                fail(tag, f"exception: {exc}")


# ---------------------------------------------------------------------------
# Suite 3: Adversarial / Malformed Negative Tests
# ---------------------------------------------------------------------------


def expect_clean_reject(name: str, tmpdir: str, data: bytes, extra_args: list[str] | None = None) -> None:
    path = os.path.join(tmpdir, f"bad_{name}.parquet")
    with open(path, "wb") as f:
        f.write(data)
    args = ["inspect", path]
    if extra_args:
        args.extend(extra_args)
    res = run_probe(args)
    if res.returncode < 0:
        fail(name, f"CRASHED with signal {-res.returncode}")
    elif res.returncode == 0:
        fail(name, f"expected non-zero exit, got 0 (stdout={res.stdout.decode(errors='replace')[:120]!r})")
    else:
        ok(name)


def suite3_negative(tmpdir: str) -> None:
    print("\n=== Suite 3: Adversarial / Malformed Negative Tests ===")

    simple_tbl = pa.table(
        {
            "a": pa.array([i for i in range(16)], type=pa.int32()),
            "s": pa.array([f"val_{i:02d}" for i in range(16)], type=pa.string()),
        }
    )

    def make_bytes(**kwargs: Any) -> bytes:
        buf = io.BytesIO()
        pq.write_table(simple_tbl, buf, **kwargs)
        return buf.getvalue()

    valid = make_bytes(compression="NONE", use_dictionary=False, data_page_version="1.0", write_page_checksum=True)
    valid_v2 = make_bytes(compression="NONE", use_dictionary=False, data_page_version="2.0", write_page_checksum=True)
    valid_snappy = make_bytes(compression="SNAPPY", use_dictionary=False, data_page_version="1.0")

    # Magic bytes
    expect_clean_reject("bad_leading_magic", tmpdir, b"XXXX" + valid[4:])
    expect_clean_reject("bad_trailing_magic", tmpdir, valid[:-4] + b"XXXX")
    expect_clean_reject("encrypted_pare_head", tmpdir, b"PARE" + valid[4:])
    expect_clean_reject("encrypted_pare_tail", tmpdir, valid[:-4] + b"PARE")
    expect_clean_reject("encrypted_pare_both", tmpdir, b"PARE" + valid[4:-4] + b"PARE")

    # Truncations
    expect_clean_reject("truncated_under_12", tmpdir, b"PAR1\x00\x00\x00")
    expect_clean_reject("truncated_footer_len", tmpdir, valid[:12])
    expect_clean_reject("truncated_page_payload", tmpdir, valid[: len(valid) // 2])

    # Absurd footer length (0x7FFFFFFF)
    absurd = bytearray(valid)
    absurd[-8:-4] = struct.pack("<I", 0x7FFFFFFF)
    expect_clean_reject("absurd_footer_len", tmpdir, bytes(absurd))

    # Bit-flip inside V1 CRC32 page body
    try:
        off_v1, size_v1 = locate_first_page_payload(valid)
        corrupt_v1 = bytearray(valid)
        corrupt_v1[off_v1 + size_v1 // 2] ^= 0xFF
        expect_clean_reject("bitflip_v1_crc32", tmpdir, bytes(corrupt_v1))
        corrupt_v1_path = os.path.join(tmpdir, "bad_bitflip_v1_crc32.parquet")
        res_bypass = run_probe(["inspect", corrupt_v1_path, "--no-verify-crc"])
        if res_bypass.returncode < 0:
            fail("bitflip_v1_no_verify_crc", f"CRASHED with signal {-res_bypass.returncode}")
        elif res_bypass.returncode != 0:
            fail(
                "bitflip_v1_no_verify_crc",
                f"expected 0 with --no-verify-crc on uncompressed body, got rc={res_bypass.returncode}: "
                f"{res_bypass.stderr.decode(errors='replace').strip()}",
            )
        else:
            ok("bitflip_v1_no_verify_crc")
    except Exception as exc:
        fail("bitflip_v1_crc32", f"setup error: {exc}")

    # Bit-flip inside V2 CRC32 page body
    try:
        off_v2, size_v2 = locate_first_page_payload(valid_v2)
        corrupt_v2 = bytearray(valid_v2)
        corrupt_v2[off_v2 + size_v2 // 2] ^= 0xFF
        expect_clean_reject("bitflip_v2_crc32", tmpdir, bytes(corrupt_v2))
    except Exception as exc:
        fail("bitflip_v2_crc32", f"setup error: {exc}")

    # Unsupported codecs: LZO (3) and Hadoop LZ4 (5)
    try:
        lzo_bytes = patch_first_column_codec(valid_snappy, 3)
        expect_clean_reject("unsupported_codec_lzo", tmpdir, lzo_bytes)
    except Exception as exc:
        fail("unsupported_codec_lzo", f"setup error: {exc}")

    try:
        lz4_bytes = patch_first_column_codec(valid_snappy, 5)
        expect_clean_reject("unsupported_codec_hadoop_lz4", tmpdir, lz4_bytes)
    except Exception as exc:
        fail("unsupported_codec_hadoop_lz4", f"setup error: {exc}")


def main() -> int:
    if not os.path.isfile(PROBE_BIN):
        print(f"ERROR: probe binary not found at {PROBE_BIN}", file=sys.stderr)
        return 2
    print(f"pyarrow version: {pa.__version__}")
    print(f"parquet-probe:   {PROBE_BIN}")
    with tempfile.TemporaryDirectory(prefix="bloodhouse_parquet_spec_") as tmpdir:
        suite1_pyarrow_roundtrip(tmpdir)
        suite2_emit_all(tmpdir)
        suite3_negative(tmpdir)
    print()
    if FAILURES:
        print(f"FAILED: {len(FAILURES)} failure(s), {PASSED} passed")
        for f in FAILURES:
            print(f"  - {f}")
        return 1
    print(f"ALL PASSED: {PASSED} checks passed, 0 failures against pyarrow {pa.__version__}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
