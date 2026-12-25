#!/usr/bin/env python3
"""Bidirectional Apache Arrow IPC conformance suite against pyarrow 27.0.0.

Exercises `dist/arrow-probe` (Pure Blood `packages/arrow`, caps: [], zero FFI):
  1. pyarrow -> Blood -> pyarrow across every Arrow Schema.fbs type, stream & file,
     none/lz4/zstd, stream-to-file, file-to-stream, --align 64, --incremental,
     --slice, 0-row & multi-batch, multi-buffer & 0-buffer Utf8View/BinaryView,
     out-of-order & overlapping ListView/LargeListView, replacement & delta dicts,
     nested dicts inside List/Struct/Map/Union/REE, extension metadata, flight-roundtrip.
  2. Blood emit-all-types -> pyarrow across stream & file and none/lz4/zstd,
     checking exact schema, types, metadata, null bitmaps, and row values.
  3. Malformed/corrupt IPC negative tests (clean non-zero exit, no crash signal).
"""

from __future__ import annotations

import decimal
import math
import os
import struct
import subprocess
import sys
import uuid
from typing import Any

import pyarrow as pa
import pyarrow.ipc as ipc

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PROBE_BIN = os.path.join(REPO_ROOT, "dist", "arrow-probe")

CODECS = ["none", "lz4", "zstd"]
PA_CODEC_MAP = {
    "none": None,
    "lz4": "lz4",
    "zstd": "zstd",
}

FAILURES: list[str] = []
PASSED = 0


def run_probe(args: list[str], data: bytes = b"") -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        [PROBE_BIN, *args],
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )


def pa_write_stream(
    schema: pa.Schema,
    batches: list[pa.RecordBatch],
    codec: str | None = None,
    unify_dictionaries: bool = False,
) -> bytes:
    sink = pa.BufferOutputStream()
    opts = ipc.IpcWriteOptions(compression=codec)
    with ipc.new_stream(sink, schema, options=opts) as writer:
        for b in batches:
            writer.write_batch(b)
    return sink.getvalue().to_pybytes()


def pa_write_file(
    schema: pa.Schema,
    batches: list[pa.RecordBatch],
    codec: str | None = None,
) -> bytes:
    sink = pa.BufferOutputStream()
    opts = ipc.IpcWriteOptions(compression=codec)
    with ipc.new_file(sink, schema, options=opts) as writer:
        for b in batches:
            writer.write_batch(b)
    return sink.getvalue().to_pybytes()


def pa_read_stream(data: bytes) -> pa.Table:
    return ipc.open_stream(pa.BufferReader(data)).read_all()


def pa_read_file(data: bytes) -> pa.Table:
    return ipc.open_file(pa.BufferReader(data)).read_all()


def values_equal(a: Any, b: Any) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    if isinstance(a, float) and isinstance(b, float):
        if math.isnan(a) and math.isnan(b):
            return True
        return a == b
    if isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            return False
        return all(values_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, tuple) and isinstance(b, tuple):
        if len(a) != len(b):
            return False
        return all(values_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        if set(a.keys()) != set(b.keys()):
            return False
        return all(values_equal(a[k], b[k]) for k in a)
    return a == b


def col_to_comparable(col: pa.Array | pa.ChunkedArray, typ: pa.DataType) -> list[Any]:
    if pa.types.is_date(typ) or pa.types.is_time(typ) or pa.types.is_timestamp(typ) or pa.types.is_duration(typ):
        phys = pa.int32() if typ.bit_width == 32 else pa.int64()
        return col.cast(phys).to_pylist()
    if typ == pa.month_interval():
        return [None if v is None else v[0] for v in col.to_pylist()]
    if typ == pa.day_time_interval():
        return [None if v is None else (v.days, v.milliseconds) for v in col.to_pylist()]
    return col.to_pylist()


def assert_tables_equal(expected: pa.Table, actual: pa.Table, label: str, check_metadata: bool = True) -> None:
    if expected.num_rows != actual.num_rows:
        raise AssertionError(f"{label}: row count mismatch: expected {expected.num_rows}, got {actual.num_rows}")
    if expected.num_columns != actual.num_columns:
        raise AssertionError(f"{label}: col count mismatch: expected {expected.num_columns}, got {actual.num_columns}")
    for i in range(expected.num_columns):
        ef = expected.schema.field(i)
        af = actual.schema.field(i)
        if ef.name != af.name:
            raise AssertionError(f"{label}: col {i} name mismatch: {ef.name!r} vs {af.name!r}")
        if ef.nullable != af.nullable:
            raise AssertionError(f"{label}: col {ef.name} nullable mismatch: {ef.nullable} vs {af.nullable}")
        if ef.type != af.type:
            raise AssertionError(f"{label}: col {ef.name} type mismatch: {ef.type!r} vs {af.type!r}")
        if check_metadata and (ef.metadata or {}) != (af.metadata or {}):
            raise AssertionError(f"{label}: col {ef.name} metadata mismatch: {ef.metadata!r} vs {af.metadata!r}")
        ecol = expected.column(i)
        acol = actual.column(i)
        # Check null bitmap / null count on non-union/non-ree/non-null columns
        if not (pa.types.is_union(ef.type) or pa.types.is_run_end_encoded(ef.type) or pa.types.is_null(ef.type)):
            if ecol.null_count != acol.null_count:
                raise AssertionError(f"{label}: col {ef.name} null_count mismatch: {ecol.null_count} vs {acol.null_count}")
        ev = col_to_comparable(ecol, ef.type)
        av = col_to_comparable(acol, af.type)
        if not values_equal(ev, av):
            raise AssertionError(f"{label}: col {ef.name} values mismatch:\n  expected: {ev!r}\n  actual:   {av!r}")
        # For Union columns, also verify exact type_codes and child type_ids
        if pa.types.is_union(ef.type):
            ec = ecol.combine_chunks()
            ac = acol.combine_chunks()
            if ec.type_codes.to_pylist() != ac.type_codes.to_pylist():
                raise AssertionError(f"{label}: col {ef.name} union type_codes mismatch")
    if check_metadata and (expected.schema.metadata or {}) != (actual.schema.metadata or {}):
        raise AssertionError(
            f"{label}: schema metadata mismatch: {expected.schema.metadata!r} vs {actual.schema.metadata!r}"
        )


def check(name: str, fn) -> None:
    global PASSED
    try:
        fn()
        PASSED += 1
        print(f"  PASS  {name}")
    except Exception as exc:
        FAILURES.append(f"{name}: {exc}")
        print(f"  FAIL  {name}: {exc}")


# ---------------------------------------------------------------------------
# Builders for test tables
# ---------------------------------------------------------------------------

def make_float16_array(vals: list[float | None]) -> pa.Array:
    import struct as _st

    # Convert via numpy if available, otherwise pack IEEE 754 float16 directly
    def f32_to_f16_bits(v: float) -> int:
        if math.isnan(v):
            return 0x7E00
        if math.isinf(v):
            return 0xFC00 if v < 0 else 0x7C00
        if v == 0.0:
            return 0x8000 if math.copysign(1.0, v) < 0 else 0x0000
        # Exact values we use: 1.5, -2.0, 0.5, -0.25, 3.25
        lut = {
            1.5: 0x3E00,
            -2.0: 0xC000,
            0.5: 0x3800,
            -0.25: 0xB400,
            3.25: 0x4280,
            1.0: 0x3C00,
            -1.0: 0xBC00,
            2.0: 0x4000,
        }
        if v in lut:
            return lut[v]
        raise ValueError(f"add {v} to f16 LUT")

    raw = bytearray()
    valid = 0
    for i, x in enumerate(vals):
        if x is None:
            raw += _st.pack("<H", 0)
        else:
            raw += _st.pack("<H", f32_to_f16_bits(x))
            valid |= 1 << i
    nbuf = pa.py_buffer(bytes([valid])) if any(x is None for x in vals) else None
    vbuf = pa.py_buffer(bytes(raw))
    return pa.Array.from_buffers(pa.float16(), len(vals), [nbuf, vbuf])


def make_listview_overlapping(large: bool = False) -> pa.Array:
    values = pa.array([10, 20, 30, 40, 50], type=pa.int32())
    if large:
        offsets = pa.array([3, 1, 0, 0, 2], type=pa.int64())
        sizes = pa.array([2, 3, 2, 0, 2], type=pa.int64())
        typ = pa.large_list_view(pa.field("item", pa.int32(), nullable=True))
    else:
        offsets = pa.array([3, 1, 0, 0, 2], type=pa.int32())
        sizes = pa.array([2, 3, 2, 0, 2], type=pa.int32())
        typ = pa.list_view(pa.field("item", pa.int32(), nullable=True))
    mask = pa.array([False, False, False, True, False], type=pa.bool_())
    if large:
        return pa.LargeListViewArray.from_arrays(offsets, sizes, values, mask=mask)
    return pa.ListViewArray.from_arrays(offsets, sizes, values, mask=mask)


def make_all_types_pa_table() -> pa.Table:
    # 5 rows so slicing 1:2, 2:3, 0:0 all work cleanly!
    fields_and_cols: list[tuple[pa.Field, pa.Array]] = []

    def add(name: str, arr: pa.Array, nullable: bool = True, metadata: dict[bytes, bytes] | None = None):
        fields_and_cols.append((pa.field(name, arr.type, nullable=nullable, metadata=metadata), arr))

    add("c_null", pa.array([None, None, None, None, None], type=pa.null()))
    add("c_bool", pa.array([True, False, None, True, False], type=pa.bool_()))
    add("c_i8", pa.array([-128, 0, None, 127, -1], type=pa.int8()))
    add("c_i16", pa.array([-32768, 42, None, 32767, 0], type=pa.int16()))
    add("c_i32", pa.array([-100000, 0, None, 200000, 7], type=pa.int32()))
    add("c_i64", pa.array([-9000000000, 1, None, 9000000000, -42], type=pa.int64()))
    add("c_u8", pa.array([0, 127, None, 255, 1], type=pa.uint8()))
    add("c_u16", pa.array([0, 1000, None, 65535, 2], type=pa.uint16()))
    add("c_u32", pa.array([0, 123456, None, 4294967295, 3], type=pa.uint32()))
    add("c_u64", pa.array([0, 1234567890123, None, (1 << 64) - 1, 4], type=pa.uint64()))
    add("c_f16", make_float16_array([1.5, -2.0, None, float("inf"), float("nan")]))
    add("c_f32", pa.array([1.25, -0.0, None, float("nan"), float("-inf")], type=pa.float32()))
    add("c_f64", pa.array([3.141592653589793, float("-inf"), None, float("nan"), float("inf")], type=pa.float64()))
    add("c_utf8", pa.array(["hello", "", None, "héllo 🚀", "αβγδε"], type=pa.utf8()))
    add("c_large_utf8", pa.array(["large", "αβγ", None, "", "🦀🔥"], type=pa.large_utf8()))
    add("c_binary", pa.array([b"\x00\x01\xff", b"", None, b"\xde\xad\xbe\xef", b"z"], type=pa.binary()))
    add("c_large_binary", pa.array([b"\x0a\x14", None, b"", b"\x63", b"\xff\x00"], type=pa.large_binary()))
    add("c_fsb4", pa.array([b"abcd", None, b"\x00\x01\x02\x03", b"WXYZ", b"1234"], type=pa.binary(4)))
    add("c_fsb0", pa.array([b"", None, b"", b"", b""], type=pa.binary(0)))
    add(
        "c_utf8_view",
        pa.array(
            ["short", "this string is definitely longer than twelve bytes!", None, "🚀✨🌟💫", ""],
            type=pa.string_view(),
        ),
    )
    add(
        "c_utf8_view_inline_only",
        pa.array(["a", "bc", None, "123456789012", ""], type=pa.string_view()),
    )
    add(
        "c_bin_view",
        pa.array(
            [b"\x01\x02\x03", bytes(range(20)), None, b"", b"\xff" * 13],
            type=pa.binary_view(),
        ),
    )
    add("c_date32", pa.array([0, 19000, None, -100, 20000], type=pa.date32()))
    add("c_date64", pa.array([0, 1641513600000, None, -86400000, 86400000], type=pa.date64()))
    add("c_time32_s", pa.array([0, 3661, None, 86399, 1], type=pa.time32("s")))
    add("c_time32_ms", pa.array([0, 3661234, None, 86399999, 2], type=pa.time32("ms")))
    add("c_time64_us", pa.array([0, 3661234567, None, 86399999999, 3], type=pa.time64("us")))
    add("c_time64_ns", pa.array([0, 3661234567890, None, 86399999999999, 4], type=pa.time64("ns")))
    add("c_ts_s", pa.array([0, 1700000000, None, -10, 42], type=pa.timestamp("s")))
    add("c_ts_ms", pa.array([0, 1700000000123, None, -500, 42], type=pa.timestamp("ms", tz="UTC")))
    add("c_ts_us", pa.array([0, 1700000000123456, None, -1000, 42], type=pa.timestamp("us")))
    add("c_ts_ns", pa.array([0, 1700000000123456789, None, -1, 42], type=pa.timestamp("ns", tz="UTC")))
    add("c_dur_s", pa.array([-5, 0, None, 3600, 1], type=pa.duration("s")))
    add("c_dur_ms", pa.array([-500, 0, None, 3600000, 2], type=pa.duration("ms")))
    add("c_dur_us", pa.array([-500000, 0, None, 3600000000, 3], type=pa.duration("us")))
    add("c_dur_ns", pa.array([-12345, 0, None, 987654321, 4], type=pa.duration("ns")))
    add("c_iv_ym", pa.array([(14,), (-3,), None, (0,), (12,)], type=pa.month_interval()))
    add(
        "c_iv_dt",
        pa.array([(5, 1500), (-2, -250), None, (0, 0), (1, 1)], type=pa.day_time_interval()),
    )
    add(
        "c_iv_mdn",
        pa.array(
            [
                pa.MonthDayNano([1, 2, 3000]),
                pa.MonthDayNano([-1, -5, -100]),
                None,
                pa.MonthDayNano([0, 0, 0]),
                pa.MonthDayNano([12, 30, 999999999]),
            ],
            type=pa.month_day_nano_interval(),
        ),
    )
    add(
        "c_dec32",
        pa.array([decimal.Decimal("123.45"), decimal.Decimal("-99.99"), None, decimal.Decimal("0.00"), decimal.Decimal("1.01")], type=pa.decimal32(9, 2)),
    )
    add(
        "c_dec64",
        pa.array([decimal.Decimal("123456.7890"), decimal.Decimal("-42.0001"), None, decimal.Decimal("0.0000"), decimal.Decimal("9.1234")], type=pa.decimal64(18, 4)),
    )
    add(
        "c_dec128",
        pa.array([decimal.Decimal("1.234567"), decimal.Decimal("-1.000000"), None, decimal.Decimal("0.000000"), decimal.Decimal("99999999999999.123456")], type=pa.decimal128(38, 6)),
    )
    add(
        "c_dec256",
        pa.array([decimal.Decimal("1.0000000000"), decimal.Decimal("-1.0000000000"), None, decimal.Decimal("0.0000000000"), decimal.Decimal("123456789012345678901234567890.0000000001")], type=pa.decimal256(76, 10)),
    )
    add("c_list", pa.array([[1, 2], [], None, [3], [4, None, 5]], type=pa.list_(pa.int32())))
    add("c_large_list", pa.array([["a"], None, [], ["b", "c"], ["d"]], type=pa.large_list(pa.utf8())))
    add("c_fsl", pa.array([[10, 20], None, [30, 40], [50, 60], [70, None]], type=pa.list_(pa.int16(), 2)))
    add("c_list_view", make_listview_overlapping(large=False))
    add("c_large_list_view", make_listview_overlapping(large=True))
    add(
        "c_struct",
        pa.array(
            [{"a": 1, "b": "x"}, None, {"a": 3, "b": "z"}, {"a": 4, "b": None}, {"a": None, "b": "w"}],
            type=pa.struct([("a", pa.int32()), ("b", pa.utf8())]),
        ),
    )
    add(
        "c_map_unsorted",
        pa.array(
            [[("k2", 2), ("k1", 1)], [], None, [("k3", None)], [("k4", 4)]],
            type=pa.map_(pa.utf8(), pa.int32(), keys_sorted=False),
        ),
    )
    add(
        "c_map_sorted",
        pa.array(
            [[("a", 10), ("b", 20)], [("c", 30)], [], [("d", 40)], [("e", 50)]],
            type=pa.map_(pa.utf8(), pa.int32(), keys_sorted=True),
        ),
    )
    # SparseUnion with custom non-contiguous type_ids [2, 7]
    su_type_ids = pa.array([2, 7, 2, 7, 2], type=pa.int8())
    su_c0 = pa.array([10, 0, None, 0, 50], type=pa.int32())
    su_c1 = pa.array(["", "hi", "", "bye", ""], type=pa.utf8())
    su_arr = pa.UnionArray.from_sparse(
        su_type_ids, [su_c0, su_c1], field_names=["a", "b"], type_codes=[2, 7]
    )
    add("c_sparse_union", su_arr, nullable=False)
    # DenseUnion with custom non-contiguous type_ids [5, 9]
    du_type_ids = pa.array([5, 9, 5, 9, 5], type=pa.int8())
    du_offsets = pa.array([0, 0, 1, 1, 2], type=pa.int32())
    du_c0 = pa.array([42, 99, None], type=pa.int32())
    du_c1 = pa.array(["foo", None], type=pa.utf8())
    du_arr = pa.UnionArray.from_dense(
        du_type_ids, du_offsets, [du_c0, du_c1], field_names=["x", "y"], type_codes=[5, 9]
    )
    add("c_dense_union", du_arr, nullable=False)
    # RunEndEncoded int16/int32/int64
    add(
        "c_ree16",
        pa.RunEndEncodedArray.from_arrays(
            pa.array([2, 3, 5], type=pa.int16()),
            pa.array([7, None, 8], type=pa.int32()),
        ),
        nullable=False,
    )
    add(
        "c_ree32",
        pa.RunEndEncodedArray.from_arrays(
            pa.array([2, 4, 5], type=pa.int32()),
            pa.array(["alpha", "beta", "gamma"], type=pa.utf8()),
        ),
        nullable=False,
    )
    add(
        "c_ree64",
        pa.RunEndEncodedArray.from_arrays(
            pa.array([3, 5], type=pa.int64()),
            pa.array([100, 200], type=pa.int64()),
        ),
        nullable=False,
    )
    # Dictionaries signed & unsigned
    add(
        "c_dict_i8",
        pa.DictionaryArray.from_arrays(
            pa.array([0, 1, None, 0, 1], type=pa.int8()),
            pa.array(["red", "blue"], type=pa.utf8()),
            ordered=False,
        ),
    )
    add(
        "c_dict_u16",
        pa.DictionaryArray.from_arrays(
            pa.array([0, 2, None, 1, 2], type=pa.uint16()),
            pa.array([10, 20, 30], type=pa.int32()),
            ordered=True,
        ),
    )
    add(
        "c_dict_i32",
        pa.DictionaryArray.from_arrays(
            pa.array([1, 0, 1, None, 0], type=pa.int32()),
            pa.array([b"aa", b"bb"], type=pa.binary()),
            ordered=False,
        ),
    )
    add(
        "c_dict_u8",
        pa.DictionaryArray.from_arrays(
            pa.array([0, 0, 1, None, 1], type=pa.uint8()),
            pa.array([1.5, 2.5], type=pa.float64()),
            ordered=True,
        ),
    )
    # Extension type: custom metadata + arrow.uuid
    u0 = uuid.UUID("00010203-0405-0607-0809-0a0b0c0d0e0f").bytes
    u1 = uuid.UUID("10111213-1415-1617-1819-1a1b1c1d1e1f").bytes
    u3 = uuid.UUID("ffeeddcc-bbaa-9988-7766-554433221100").bytes
    u4 = uuid.UUID("01020304-0506-0708-090a-0b0c0d0e0f10").bytes
    uuid_storage = pa.array([u0, u1, None, u3, u4], type=pa.binary(16))
    uuid_field = pa.field(
        "c_uuid",
        pa.uuid(),
        nullable=True,
        metadata={b"ARROW:extension:name": b"arrow.uuid"},
    )
    fields_and_cols.append((uuid_field, pa.ExtensionArray.from_storage(pa.uuid(), uuid_storage)))
    # Custom extension metadata preservation (unregistered ext name + metadata)
    add(
        "c_ext_custom",
        pa.array([1, 2, None, 4, 5], type=pa.int64()),
        metadata={
            b"ARROW:extension:name": b"my.custom.id",
            b"ARROW:extension:metadata": b'{"version":1}',
            b"extra": b"val",
        },
    )

    schema = pa.schema(
        [f for f, _ in fields_and_cols],
        metadata={b"producer": b"pyarrow-27", b"suite": b"7A.6"},
    )
    return pa.Table.from_arrays([c for _, c in fields_and_cols], schema=schema)


def make_multibuffer_view_table() -> pa.Table:
    # Construct a StringViewArray & BinaryViewArray with MULTIPLE variadic data buffers
    # by concatenating two arrays backed by separate buffers (pa.concat_arrays keeps separate buffers!).
    a1 = pa.array(["first long string over 12 bytes!", "short"], type=pa.string_view())
    a2 = pa.array(["second long string from buffer 2!!", None, "third buffer item > 12 bytes"], type=pa.string_view())
    sv_multi = pa.concat_arrays([a1, a2])
    assert len(sv_multi.buffers()) >= 4, f"expected multi-buffer string_view, got {len(sv_multi.buffers())} buffers"

    b1 = pa.array([b"A" * 20, b"xy"], type=pa.binary_view())
    b2 = pa.array([b"B" * 24, None, b"C" * 15], type=pa.binary_view())
    bv_multi = pa.concat_arrays([b1, b2])
    assert len(bv_multi.buffers()) >= 4

    # 0-buffer all-inline / all-null view arrays constructed directly via from_buffers
    sv_zero_raw = pa.array(["tiny", None, "123456789012"], type=pa.string_view())
    b0, b1 = sv_zero_raw.buffers()[0], sv_zero_raw.buffers()[1]
    sv_zero = pa.Array.from_buffers(pa.string_view(), len(sv_zero_raw), [b0, b1], null_count=sv_zero_raw.null_count)
    assert len(sv_zero.buffers()) == 2
    sv_null_raw = pa.array([None, None, None], type=pa.string_view())
    sv_all_null = pa.Array.from_buffers(pa.string_view(), len(sv_null_raw), [sv_null_raw.buffers()[0], sv_null_raw.buffers()[1]], null_count=sv_null_raw.null_count)
    assert len(sv_all_null.buffers()) == 2

    # Separate 0-buffer table (keep 0 variadic buffers intact without concat adding empty buffer)
    return pa.table(
        {
            "sv_multi": sv_multi,
            "bv_multi": bv_multi,
            "sv_zero": pa.concat_arrays([sv_zero, pa.array(["ok", ""], type=pa.string_view())]),
            "sv_all_null": pa.concat_arrays([sv_all_null, pa.array([None, None], type=pa.string_view())]),
        }
    )


def make_nested_dicts_table() -> pa.Table:
    dict_type = pa.dictionary(pa.int8(), pa.utf8(), ordered=False)
    dict_vals = pa.array(["alpha", "beta", "gamma"], type=pa.utf8())

    def darr(idx):
        return pa.DictionaryArray.from_arrays(pa.array(idx, type=pa.int8()), dict_vals)

    # Dict inside List
    list_dict = pa.ListArray.from_arrays(
        pa.array([0, 2, 2, 4, 5], type=pa.int32()),
        darr([0, 1, 2, None, 0]),
    )
    # Dict inside Struct
    struct_dict = pa.StructArray.from_arrays(
        [darr([0, 1, 2, None]), pa.array([10, 20, 30, 40], type=pa.int32())],
        fields=[pa.field("d", dict_type), pa.field("n", pa.int32())],
    )
    # Dict inside Map (value)
    map_dict = pa.MapArray.from_arrays(
        pa.array([0, 2, 2, 3, 4], type=pa.int32()),
        pa.array(["k1", "k2", "k3", "k4"], type=pa.utf8()),
        darr([0, 2, 1, None]),
    )
    # Dict inside SparseUnion
    su_dict = pa.UnionArray.from_sparse(
        pa.array([3, 8, 3, 8], type=pa.int8()),
        [darr([0, 0, 2, 0]), pa.array([0, 11, 0, 22], type=pa.int32())],
        field_names=["d", "i"],
        type_codes=[3, 8],
    )
    # Dict inside DenseUnion
    du_dict = pa.UnionArray.from_dense(
        pa.array([1, 4, 1, 4], type=pa.int8()),
        pa.array([0, 0, 1, 1], type=pa.int32()),
        [darr([1, None]), pa.array([100, 200], type=pa.int32())],
        field_names=["d", "i"],
        type_codes=[1, 4],
    )
    # Dict inside RunEndEncoded
    ree_dict = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 4], type=pa.int32()),
        darr([0, 2]),
    )
    return pa.table(
        {
            "list_dict": list_dict,
            "struct_dict": struct_dict,
            "map_dict": map_dict,
            "su_dict": su_dict,
            "du_dict": du_dict,
            "ree_dict": ree_dict,
        }
    )


def make_flight_table() -> pa.Table:
    return pa.table(
        {
            "i64": pa.array([1, -2, None, 4], type=pa.int64()),
            "sv": pa.array(["hi", "longer than twelve bytes!", None, "🚀✨🌟💫"], type=pa.string_view()),
            "bv": pa.array([b"a", bytes(range(16)), None, b""], type=pa.binary_view()),
            "m": pa.array([[("k", 1)], [], None, [("a", 2), ("b", None)]], type=pa.map_(pa.utf8(), pa.int32())),
            "du": pa.UnionArray.from_dense(
                pa.array([5, 9, 5, 9], type=pa.int8()),
                pa.array([0, 0, 1, 1], type=pa.int32()),
                [pa.array([10, 20], type=pa.int32()), pa.array(["u", None], type=pa.utf8())],
                field_names=["n", "s"],
                type_codes=[5, 9],
            ),
            "ree": pa.RunEndEncodedArray.from_arrays(
                pa.array([2, 4], type=pa.int32()),
                pa.array(["run1", "run2"], type=pa.utf8()),
            ),
            "d": pa.DictionaryArray.from_arrays(
                pa.array([0, 1, None, 0], type=pa.int8()),
                pa.array(["x", "y"], type=pa.utf8()),
            ),
        }
    )


def make_delta_or_replace_dict_stream(is_delta: bool) -> tuple[bytes, pa.Table]:
    dict_type = pa.dictionary(pa.int8(), pa.utf8(), ordered=False)
    schema = pa.schema([pa.field("d", dict_type, nullable=True)])
    if is_delta:
        b1 = pa.RecordBatch.from_arrays(
            [pa.DictionaryArray.from_arrays(pa.array([0, 1, None], type=pa.int8()), pa.array(["a", "b"], type=pa.utf8()))],
            schema=schema,
        )
        b2 = pa.RecordBatch.from_arrays(
            [pa.DictionaryArray.from_arrays(pa.array([1, 2, 3], type=pa.int8()), pa.array(["a", "b", "c", "d"], type=pa.utf8()))],
            schema=schema,
        )
    else:
        b1 = pa.RecordBatch.from_arrays(
            [pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), pa.array(["cat", "dog"], type=pa.utf8()))],
            schema=schema,
        )
        b2 = pa.RecordBatch.from_arrays(
            [pa.DictionaryArray.from_arrays(pa.array([0, 1, None], type=pa.int8()), pa.array(["red", "green"], type=pa.utf8()))],
            schema=schema,
        )
    sink = pa.BufferOutputStream()
    opts = ipc.IpcWriteOptions(emit_dictionary_deltas=is_delta)
    with ipc.new_stream(sink, schema, options=opts) as writer:
        writer.write_batch(b1)
        writer.write_batch(b2)
    raw = sink.getvalue().to_pybytes()
    expected = pa.Table.from_arrays(
        [pa.array(b1.column(0).to_pylist() + b2.column(0).to_pylist(), type=pa.utf8())],
        names=["d"],
    )
    return raw, expected


# ---------------------------------------------------------------------------
# Suite 1: pyarrow -> Blood -> pyarrow
# ---------------------------------------------------------------------------

def test_pyarrow_to_blood_to_pyarrow() -> None:
    print("=== Suite 1: pyarrow -> Blood -> pyarrow ===")
    full_tbl = make_all_types_pa_table()
    full_batches = full_tbl.to_batches(max_chunksize=100)

    for codec in CODECS:
        pa_codec = PA_CODEC_MAP[codec]
        stream_in = pa_write_stream(full_tbl.schema, full_batches, codec=pa_codec)
        file_in = pa_write_file(full_tbl.schema, full_batches, codec=pa_codec)

        def _rt_stream(c=codec, raw=stream_in):
            r = run_probe(["roundtrip-stream", "--codec", c], raw)
            assert r.returncode == 0, r.stderr.decode(errors="replace")
            out = pa_read_stream(r.stdout)
            assert_tables_equal(full_tbl, out, f"rt-stream[{c}]")

        def _rt_file(c=codec, raw=file_in):
            r = run_probe(["roundtrip-file", "--codec", c], raw)
            assert r.returncode == 0, r.stderr.decode(errors="replace")
            out = pa_read_file(r.stdout)
            assert_tables_equal(full_tbl, out, f"rt-file[{c}]")

        def _s2f(c=codec, raw=stream_in):
            r = run_probe(["stream-to-file", "--codec", c], raw)
            assert r.returncode == 0, r.stderr.decode(errors="replace")
            out = pa_read_file(r.stdout)
            assert_tables_equal(full_tbl, out, f"stream-to-file[{c}]")

        def _f2s(c=codec, raw=file_in):
            r = run_probe(["file-to-stream", "--codec", c], raw)
            assert r.returncode == 0, r.stderr.decode(errors="replace")
            out = pa_read_stream(r.stdout)
            assert_tables_equal(full_tbl, out, f"file-to-stream[{c}]")

        check(f"all_types roundtrip-stream [{codec}]", _rt_stream)
        check(f"all_types roundtrip-file [{codec}]", _rt_file)
        check(f"all_types stream-to-file [{codec}]", _s2f)
        check(f"all_types file-to-stream [{codec}]", _f2s)

    # --align 64 & --incremental
    raw_stream = pa_write_stream(full_tbl.schema, full_batches)
    raw_file = pa_write_file(full_tbl.schema, full_batches)

    def _align64_stream():
        r = run_probe(["roundtrip-stream", "--align", "64"], raw_stream)
        assert r.returncode == 0, r.stderr.decode(errors="replace")
        assert_tables_equal(full_tbl, pa_read_stream(r.stdout), "align64-stream")

    def _align64_file():
        r = run_probe(["roundtrip-file", "--align", "64"], raw_file)
        assert r.returncode == 0, r.stderr.decode(errors="replace")
        assert_tables_equal(full_tbl, pa_read_file(r.stdout), "align64-file")

    def _incremental():
        r = run_probe(["roundtrip-stream", "--incremental", "--codec", "lz4"], raw_stream)
        assert r.returncode == 0, r.stderr.decode(errors="replace")
        assert_tables_equal(full_tbl, pa_read_stream(r.stdout), "incremental-lz4")

    check("all_types roundtrip-stream --align 64", _align64_stream)
    check("all_types roundtrip-file --align 64", _align64_file)
    check("all_types roundtrip-stream --incremental --codec lz4", _incremental)

    # Non-zero slices on all types (stream & file)
    for sl in ["1:2", "2:3", "0:0"]:
        off, ln = (int(x) for x in sl.split(":"))
        expected_sl = full_tbl.slice(off, ln)

        def _sl_stream(s=sl, exp=expected_sl):
            r = run_probe(["roundtrip-stream", "--slice", s], raw_stream)
            assert r.returncode == 0, r.stderr.decode(errors="replace")
            assert_tables_equal(exp, pa_read_stream(r.stdout), f"slice-stream[{s}]")

        def _sl_file(s=sl, exp=expected_sl):
            r = run_probe(["roundtrip-file", "--slice", s], raw_file)
            assert r.returncode == 0, r.stderr.decode(errors="replace")
            assert_tables_equal(exp, pa_read_file(r.stdout), f"slice-file[{s}]")

        check(f"all_types roundtrip-stream --slice {sl}", _sl_stream)
        check(f"all_types roundtrip-file --slice {sl}", _sl_file)

    # 0-row batch & multi-batch streams
    def _empty_batch():
        empty_tbl = full_tbl.slice(0, 0)
        empty_rb = pa.RecordBatch.from_arrays([c.combine_chunks() for c in empty_tbl.columns], schema=empty_tbl.schema)
        raw = pa_write_stream(empty_tbl.schema, [empty_rb])
        r = run_probe(["roundtrip-stream"], raw)
        assert r.returncode == 0, r.stderr.decode(errors="replace")
        assert_tables_equal(empty_tbl, pa_read_stream(r.stdout), "0-row-stream")

        raw_f = pa_write_file(empty_tbl.schema, [empty_rb])
        r2 = run_probe(["roundtrip-file"], raw_f)
        assert r2.returncode == 0, r2.stderr.decode(errors="replace")
        assert_tables_equal(empty_tbl, pa_read_file(r2.stdout), "0-row-file")

    def _multi_batch():
        b0 = full_tbl.slice(0, 2).to_batches()[0]
        empty_tbl = full_tbl.slice(2, 0)
        b1 = pa.RecordBatch.from_arrays([c.combine_chunks() for c in empty_tbl.columns], schema=empty_tbl.schema)
        b2 = full_tbl.slice(2, 3).to_batches()[0]
        raw = pa_write_stream(full_tbl.schema, [b0, b1, b2])
        r = run_probe(["roundtrip-stream", "--incremental"], raw)
        assert r.returncode == 0, r.stderr.decode(errors="replace")
        assert_tables_equal(full_tbl, pa_read_stream(r.stdout), "multi-batch-stream")

    check("0-row batch stream & file", _empty_batch)
    check("multi-batch stream (with embedded 0-row batch)", _multi_batch)

    # Multi-buffer & 0-buffer Utf8View / BinaryView
    mv_tbl = make_multibuffer_view_table()
    mv_batches = mv_tbl.to_batches()
    for codec in CODECS:
        def _mv(c=codec):
            raw = pa_write_stream(mv_tbl.schema, mv_batches, codec=PA_CODEC_MAP[c])
            r = run_probe(["roundtrip-stream", "--codec", c], raw)
            assert r.returncode == 0, r.stderr.decode(errors="replace")
            assert_tables_equal(mv_tbl, pa_read_stream(r.stdout), f"multibuf-view[{c}]")
        check(f"multi-buffer Utf8View/BinaryView [{codec}]", _mv)

    # Pure 0-variadic-buffer Utf8View (all-inline & all-null; buffers length strictly 2)
    def _zero_buf_view():
        sv_raw = pa.array(["tiny", None, "123456789012"], type=pa.string_view())
        sv0 = pa.Array.from_buffers(pa.string_view(), len(sv_raw), [sv_raw.buffers()[0], sv_raw.buffers()[1]], null_count=sv_raw.null_count)
        sn_raw = pa.array([None, None, None], type=pa.string_view())
        sn0 = pa.Array.from_buffers(pa.string_view(), len(sn_raw), [sn_raw.buffers()[0], sn_raw.buffers()[1]], null_count=sn_raw.null_count)
        z_tbl = pa.table({"sv0": sv0, "sn0": sn0})
        assert len(z_tbl.column("sv0").chunk(0).buffers()) == 2
        assert len(z_tbl.column("sn0").chunk(0).buffers()) == 2
        for codec in CODECS:
            raw = pa_write_stream(z_tbl.schema, z_tbl.to_batches(), codec=PA_CODEC_MAP[codec])
            r = run_probe(["roundtrip-stream", "--codec", codec], raw)
            assert r.returncode == 0, r.stderr.decode(errors="replace")
            out = pa_read_stream(r.stdout)
            assert len(out.column("sv0").chunk(0).buffers()) == 2
            assert len(out.column("sn0").chunk(0).buffers()) == 2
            assert_tables_equal(z_tbl, out, f"zero-buf-view[{codec}]")
    check("pure 0-buffer Utf8View (all-inline & all-null) [none/lz4/zstd]", _zero_buf_view)

    # Nested dictionaries inside List/Struct/Map/Union/REE
    nd_tbl = make_nested_dicts_table()
    nd_batches = nd_tbl.to_batches()
    for fmt in ["stream", "file"]:
        def _nd(f=fmt):
            if f == "stream":
                raw = pa_write_stream(nd_tbl.schema, nd_batches)
                r = run_probe(["roundtrip-stream"], raw)
                assert r.returncode == 0, r.stderr.decode(errors="replace")
                out = pa_read_stream(r.stdout)
            else:
                raw = pa_write_file(nd_tbl.schema, nd_batches)
                r = run_probe(["roundtrip-file"], raw)
                assert r.returncode == 0, r.stderr.decode(errors="replace")
                out = pa_read_file(r.stdout)
            assert_tables_equal(nd_tbl, out, f"nested-dicts[{f}]")
        check(f"nested dictionaries [{fmt}]", _nd)

    # Replacement & delta dictionaries in stream
    for is_delta, label in [(False, "replacement-dict"), (True, "delta-dict")]:
        def _dict_stream(delta=is_delta, lbl=label):
            raw, expected = make_delta_or_replace_dict_stream(delta)
            r = run_probe(["roundtrip-stream"], raw)
            assert r.returncode == 0, r.stderr.decode(errors="replace")
            out = pa_read_stream(r.stdout)
            actual_vals = out.column(0).to_pylist()
            exp_vals = expected.column(0).to_pylist()
            assert actual_vals == exp_vals, f"{lbl}: expected {exp_vals}, got {actual_vals}"
        check(f"stream {label}", _dict_stream)

    # flight-roundtrip (none, lz4, zstd) including Utf8View, BinaryView, Map, DenseUnion, REE, Dict
    fl_tbl = make_flight_table()
    fl_batches = fl_tbl.to_batches()
    for codec in CODECS:
        def _flight(c=codec):
            raw = pa_write_stream(fl_tbl.schema, fl_batches, codec=PA_CODEC_MAP[c])
            r = run_probe(["flight-roundtrip", "--codec", c], raw)
            assert r.returncode == 0, r.stderr.decode(errors="replace")
            assert_tables_equal(fl_tbl, pa_read_stream(r.stdout), f"flight-roundtrip[{c}]")
        check(f"flight-roundtrip [{codec}]", _flight)

    # flight-roundtrip on full_tbl (every single type!)
    def _flight_full():
        raw = pa_write_stream(full_tbl.schema, full_batches)
        r = run_probe(["flight-roundtrip"], raw)
        assert r.returncode == 0, r.stderr.decode(errors="replace")
        assert_tables_equal(full_tbl, pa_read_stream(r.stdout), "flight-roundtrip-all-types")
    check("flight-roundtrip all types [none]", _flight_full)


# ---------------------------------------------------------------------------
# Suite 2: Blood emit-all-types -> pyarrow
# ---------------------------------------------------------------------------

EXPECTED_EMIT_COLUMNS: dict[str, tuple[pa.DataType, list[Any]]] = {
    "c_null": (pa.null(), [None, None, None, None]),
    "c_bool": (pa.bool_(), [True, False, None, True]),
    "c_i8": (pa.int8(), [-128, 0, None, 127]),
    "c_i16": (pa.int16(), [-32768, 42, None, 32767]),
    "c_i32": (pa.int32(), [-100000, 0, None, 200000]),
    "c_i64": (pa.int64(), [-9000000000, 1, None, 9000000000]),
    "c_u8": (pa.uint8(), [0, 127, None, 255]),
    "c_u16": (pa.uint16(), [0, 1000, None, 65535]),
    "c_u32": (pa.uint32(), [0, 123456, None, 4294967295]),
    "c_u64": (pa.uint64(), [0, 1234567890123, None, 18446744073709551615]),
    "c_f16": (pa.float16(), [1.5, -2.0, None, float("inf")]),
    "c_f32": (pa.float32(), [1.25, -3.5, None, float("nan")]),
    "c_f64": (pa.float64(), [3.141592653589793, float("-inf"), None, float("nan")]),
    "c_utf8": (pa.utf8(), ["hello", "", None, "héllo 🚀"]),
    "c_large_utf8": (pa.large_utf8(), ["large", "αβγ", None, ""]),
    "c_binary": (pa.binary(), [b"\x00\x01\xff", b"", None, b"\xde\xad"]),
    "c_large_binary": (pa.large_binary(), [b"\x0a\x14", None, b"", b"\x63"]),
    "c_fsb4": (pa.binary(4), [b"abcd", None, b"\x00\x01\x02\x03", b"WXYZ"]),
    "c_utf8_view": (pa.string_view(), ["short", "this is longer than twelve bytes!", None, "🚀✨🌟💫"]),
    "c_bin_view": (pa.binary_view(), [b"\x01\x02\x03", bytes(range(16)), None, b""]),
    "c_date32": (pa.date32(), [0, 19000, None, -100]),
    "c_date64": (pa.date64(), [0, 1641513600000, None, -86400000]),
    "c_time32_s": (pa.time32("s"), [0, 3661, None, 86399]),
    "c_time32_ms": (pa.time32("ms"), [0, 3661234, None, 86399999]),
    "c_time64_us": (pa.time64("us"), [0, 3661234567, None, 86399999999]),
    "c_time64_ns": (pa.time64("ns"), [0, 3661234567890, None, 86399999999999]),
    "c_ts_s": (pa.timestamp("s"), [0, 1700000000, None, -10]),
    "c_ts_ms": (pa.timestamp("ms", tz="UTC"), [0, 1700000000123, None, -500]),
    "c_ts_us": (pa.timestamp("us"), [0, 1700000000123456, None, -1000]),
    "c_ts_ns": (pa.timestamp("ns", tz="UTC"), [0, 1700000000123456789, None, -1]),
    "c_dur_s": (pa.duration("s"), [-5, 0, None, 3600]),
    "c_dur_ms": (pa.duration("ms"), [-500, 0, None, 3600000]),
    "c_dur_us": (pa.duration("us"), [-500000, 0, None, 3600000000]),
    "c_dur_ns": (pa.duration("ns"), [-12345, 0, None, 987654321]),
    "c_iv_ym": (pa.month_interval(), [14, -3, None, 0]),
    "c_iv_dt": (pa.day_time_interval(), [(5, 1500), (-2, -250), None, (0, 0)]),
    "c_iv_mdn": (
        pa.month_day_nano_interval(),
        [pa.MonthDayNano([1, 2, 3000]), pa.MonthDayNano([-1, -5, -100]), None, pa.MonthDayNano([0, 0, 0])],
    ),
    "c_dec32": (pa.decimal32(9, 2), [decimal.Decimal("123.45"), decimal.Decimal("-99.99"), None, decimal.Decimal("0.00")]),
    "c_dec64": (pa.decimal64(18, 4), [decimal.Decimal("123456.7890"), decimal.Decimal("-42.0001"), None, decimal.Decimal("0.0000")]),
    "c_dec128": (pa.decimal128(38, 6), [decimal.Decimal("1.234567"), decimal.Decimal("-1.000000"), None, decimal.Decimal("0.000000")]),
    "c_dec256": (pa.decimal256(76, 10), [decimal.Decimal("1.0000000000"), decimal.Decimal("-1.0000000000"), None, decimal.Decimal("0.0000000000")]),
    "c_list": (pa.list_(pa.int32()), [[1, 2], [], None, [3]]),
    "c_large_list": (pa.large_list(pa.utf8()), [["a"], None, [], ["b", "c"]]),
    "c_fsl": (pa.list_(pa.int16(), 2), [[10, 20], None, [30, 40], [50, 60]]),
    "c_list_view": (pa.list_view(pa.int32()), [[20, 30], [10, 20], None, []]),
    "c_large_list_view": (pa.large_list_view(pa.int32()), [[300], [100, 200, 300], None, [200, 300]]),
    "c_struct": (pa.struct([("a", pa.int32()), ("b", pa.utf8())]), [{"a": 1, "b": "x"}, None, {"a": 3, "b": "z"}, {"a": 4, "b": None}]),
    "c_map_unsorted": (pa.map_(pa.utf8(), pa.int32(), keys_sorted=False), [[("k2", 2), ("k1", 1)], [], None, [("k3", None)]]),
    "c_map_sorted": (pa.map_(pa.utf8(), pa.int32(), keys_sorted=True), [[("a", 10), ("b", 20)], [("c", 30)], [], [("d", 40)]]),
    "c_sparse_union": (
        pa.sparse_union([pa.field("a", pa.int32()), pa.field("b", pa.utf8())], type_codes=[2, 7]),
        [10, "hi", None, "bye"],
    ),
    "c_dense_union": (
        pa.dense_union([pa.field("x", pa.int32()), pa.field("y", pa.utf8())], type_codes=[5, 9]),
        [42, "foo", 99, None],
    ),
    "c_ree16": (pa.run_end_encoded(pa.int16(), pa.int32()), [7, 7, None, 8]),
    "c_ree32": (pa.run_end_encoded(pa.int32(), pa.utf8()), ["alpha", "alpha", "beta", "beta"]),
    "c_ree64": (pa.run_end_encoded(pa.int64(), pa.int64()), [100, 100, 100, 200]),
    "c_dict_i8": (pa.dictionary(pa.int8(), pa.utf8(), ordered=False), ["red", "blue", None, "red"]),
    "c_dict_u16": (pa.dictionary(pa.uint16(), pa.int32(), ordered=True), [10, 30, None, 20]),
    "c_uuid": (
        pa.uuid(),
        [
            uuid.UUID("00010203-0405-0607-0809-0a0b0c0d0e0f"),
            uuid.UUID("10111213-1415-1617-1819-1a1b1c1d1e1f"),
            None,
            uuid.UUID("fffefdfc-fbfa-f9f8-f7f6-f5f4f3f2f1f0"),
        ],
    ),
}


def verify_emitted_table(tbl: pa.Table, label: str) -> None:
    assert tbl.num_rows == 4, f"{label}: expected 4 rows, got {tbl.num_rows}"
    assert tbl.num_columns == len(EXPECTED_EMIT_COLUMNS), (
        f"{label}: expected {len(EXPECTED_EMIT_COLUMNS)} cols, got {tbl.num_columns}"
    )
    assert (tbl.schema.metadata or {}) == {b"producer": b"bloodhouse", b"wave": b"7A"}, (
        f"{label}: schema metadata mismatch: {tbl.schema.metadata!r}"
    )
    for col_name, (exp_type, exp_vals) in EXPECTED_EMIT_COLUMNS.items():
        field = tbl.schema.field(col_name)
        assert field.type == exp_type, f"{label}: {col_name} type mismatch: expected {exp_type!r}, got {field.type!r}"
        col = tbl.column(col_name)
        if col_name == "c_uuid":
            # pyarrow >= 18 consumes ARROW:extension:name="arrow.uuid" into the canonical pa.uuid() ExtensionType
            assert field.type == pa.uuid(), f"{label}: expected pa.uuid(), got {field.type!r}"
            got_uuids = col.to_pylist()
            assert got_uuids == exp_vals, f"{label}: c_uuid mismatch: {got_uuids!r} vs {exp_vals!r}"
            continue
        # Compare raw physical ints for Date/Time/Timestamp/Duration to avoid Python datetime truncation
        if (
            pa.types.is_date(exp_type)
            or pa.types.is_time(exp_type)
            or pa.types.is_timestamp(exp_type)
            or pa.types.is_duration(exp_type)
        ):
            phys = pa.int32() if exp_type.bit_width == 32 else pa.int64()
            got_vals = col.cast(phys).to_pylist()
        elif exp_type == pa.month_interval():
            got_vals = [None if v is None else v[0] for v in col.to_pylist()]
        elif exp_type == pa.day_time_interval():
            got_vals = [
                None if v is None else (v.days, v.milliseconds)
                for v in col.to_pylist()
            ]
        else:
            got_vals = col.to_pylist()
        if not values_equal(got_vals, exp_vals):
            raise AssertionError(f"{label}: {col_name} mismatch:\n  expected: {exp_vals!r}\n  actual:   {got_vals!r}")


def test_blood_emit_all_types() -> None:
    print("=== Suite 2: Blood emit-all-types -> pyarrow ===")
    for fmt in ["stream", "file"]:
        for codec in CODECS:
            def _emit(f=fmt, c=codec):
                r = run_probe(["emit-all-types", f, "--codec", c])
                assert r.returncode == 0, r.stderr.decode(errors="replace")
                tbl = pa_read_stream(r.stdout) if f == "stream" else pa_read_file(r.stdout)
                verify_emitted_table(tbl, f"emit-all-types[{f},{c}]")
            check(f"emit-all-types {fmt} [{codec}]", _emit)


# ---------------------------------------------------------------------------
# Suite 3: Malformed / corrupt IPC negative tests
# ---------------------------------------------------------------------------

def expect_clean_reject(name: str, subcmd: str, payload: bytes) -> None:
    def _neg():
        r = run_probe([subcmd], payload)
        assert r.returncode > 0, (
            f"{name}: expected clean non-zero exit (>0), got returncode={r.returncode} "
            f"(stderr={r.stderr.decode(errors='replace')!r})"
        )
    check(f"reject: {name}", _neg)


def test_malformed_ipc() -> None:
    print("=== Suite 3: Malformed/corrupt IPC negative tests ===")

    # Valid small fixtures for surgical corruption
    t_utf8 = pa.table({"s": pa.array(["hello", "world"], type=pa.utf8())})
    raw_utf8_stream = pa_write_stream(t_utf8.schema, t_utf8.to_batches())
    raw_utf8_file = pa_write_file(t_utf8.schema, t_utf8.to_batches())

    # 1. Truncated stream & file
    expect_clean_reject("empty stream", "roundtrip-stream", b"")
    expect_clean_reject("truncated stream (half)", "roundtrip-stream", raw_utf8_stream[: len(raw_utf8_stream) // 2])
    expect_clean_reject("truncated stream (header only + 1B)", "roundtrip-stream", raw_utf8_stream[:5])
    expect_clean_reject("empty file", "roundtrip-file", b"")
    expect_clean_reject("truncated file (half)", "roundtrip-file", raw_utf8_file[: len(raw_utf8_file) // 2])
    expect_clean_reject("truncated file (missing trailing magic)", "roundtrip-file", raw_utf8_file[:-3])

    # 2. Bad ARROW1 leading / trailing magic
    bad_lead = b"BRROW1" + raw_utf8_file[6:]
    bad_trail = raw_utf8_file[:-6] + b"ARROW2"
    expect_clean_reject("bad leading ARROW1 magic", "roundtrip-file", bad_lead)
    expect_clean_reject("bad trailing ARROW1 magic", "roundtrip-file", bad_trail)

    # 3. Corrupt FlatBuffer header bytes
    corrupt_fb = bytearray(raw_utf8_stream)
    for i in range(8, 24):
        corrupt_fb[i] = 0xFF
    expect_clean_reject("corrupt FlatBuffer header bytes", "roundtrip-stream", bytes(corrupt_fb))

    # 4. Invalid UTF-8 in Utf8
    bad_utf8 = bytearray(raw_utf8_stream)
    idx = bad_utf8.find(b"hello")
    assert idx > 0
    bad_utf8[idx] = 0xFF
    bad_utf8[idx + 1] = 0xFE
    expect_clean_reject("invalid UTF-8 in Utf8", "roundtrip-stream", bytes(bad_utf8))

    # 5. Invalid UTF-8 in Utf8View (both inline and outline!)
    t_uv_inline = pa.table({"s": pa.array(["hello"], type=pa.string_view())})
    raw_uv_inline = bytearray(pa_write_stream(t_uv_inline.schema, t_uv_inline.to_batches()))
    idx = raw_uv_inline.find(b"hello")
    assert idx > 0
    raw_uv_inline[idx] = 0xC3
    raw_uv_inline[idx + 1] = 0x28  # invalid 2-byte sequence
    expect_clean_reject("invalid UTF-8 in Utf8View (inline)", "roundtrip-stream", bytes(raw_uv_inline))

    t_uv_outline = pa.table({"s": pa.array(["abcdefghijklmnop"], type=pa.string_view())})
    raw_uv_outline = bytearray(pa_write_stream(t_uv_outline.schema, t_uv_outline.to_batches()))
    idx = raw_uv_outline.find(b"abcdefghijklmnop")
    assert idx > 0
    raw_uv_outline[idx + 6] = 0xFF
    expect_clean_reject("invalid UTF-8 in Utf8View (outline)", "roundtrip-stream", bytes(raw_uv_outline))

    # 6. Out-of-bounds List offset
    t_list = pa.table({"l": pa.array([[1, 2], [3]], type=pa.list_(pa.int32()))})
    raw_list = bytearray(pa_write_stream(t_list.schema, t_list.to_batches()))
    # Find offsets buffer [0, 2, 3] in LE i32
    off_pat = struct.pack("<iii", 0, 2, 3)
    idx = raw_list.find(off_pat)
    assert idx > 0
    raw_list[idx + 8 : idx + 12] = struct.pack("<i", 99)
    expect_clean_reject("out-of-bounds List offset", "roundtrip-stream", bytes(raw_list))

    # 7. Out-of-bounds ListView offset
    t_lv = pa.table({"lv": pa.ListViewArray.from_arrays(
        pa.array([0, 1], type=pa.int32()),
        pa.array([1, 2], type=pa.int32()),
        pa.array([10, 20, 30], type=pa.int32()),
    )})
    raw_lv = bytearray(pa_write_stream(t_lv.schema, t_lv.to_batches()))
    off_lv_pat = struct.pack("<ii", 0, 1)
    # Locate inside body (after second continuation marker)
    second_cont = raw_lv.find(b"\xff\xff\xff\xff", 4)
    assert second_cont > 0
    meta_len = struct.unpack_from("<i", raw_lv, second_cont + 4)[0]
    body_start = second_cont + 8 + meta_len
    raw_lv[body_start : body_start + 4] = struct.pack("<i", 500)
    expect_clean_reject("out-of-bounds ListView offset", "roundtrip-stream", bytes(raw_lv))

    # 8. Nullable Map key & nullable Map entries
    # Use pa.field directly to craft a schema with nullable key or nullable entries
    def _write_raw_schema_msg(schema_fb_bytes: bytes) -> bytes:
        meta_len = len(schema_fb_bytes)
        pad = (8 - (meta_len % 8)) % 8
        return struct.pack("<Ii", 0xFFFFFFFF, meta_len + pad) + schema_fb_bytes + b"\x00" * pad + struct.pack("<Ii", 0xFFFFFFFF, 0)

    # Start from a valid Map stream and flip the `nullable` byte in the Schema FlatBuffer for entries or key
    t_map = pa.table({"m": pa.array([[("k", 1)]], type=pa.map_(pa.utf8(), pa.int32()))})
    raw_map = bytearray(pa_write_stream(t_map.schema, t_map.to_batches()))
    # Patch via pyarrow: actually build invalid Map schema via Struct + flipping Field.nullable in raw FB
    # Walk the Schema message's FlatBuffer carefully using a helper to find Field(name).nullable offset.
    def patch_field_nullable_in_schema_msg(stream_bytes: bytes, target_name: bytes, new_nullable: int) -> bytes:
        b = bytearray(stream_bytes)
        # Schema message starts at 0: cont(4) + meta_len(4) + fb
        assert b[:4] == b"\xff\xff\xff\xff"
        meta_len = struct.unpack_from("<i", b, 4)[0]
        fb_off = 8
        # Locate string table entry: u32 length + target_name + NUL
        needle = struct.pack("<I", len(target_name)) + target_name + b"\x00"
        str_pos = b.find(needle, fb_off, fb_off + meta_len)
        assert str_pos > 0, f"could not find field name {target_name!r}"
        # Find the uoffset in the Field table pointing to str_pos
        found = False
        for pos in range(fb_off, fb_off + meta_len - 4):
            rel = struct.unpack_from("<i", b, pos)[0]
            if pos + rel == str_pos:
                # Found field.name slot! Read its vtable to locate field 1 (nullable: bool).
                # Back-scan up to 24 bytes for table start whose soffset points to a valid vtable
                for tbl_start in range(pos - 4, max(fb_off - 1, pos - 24), -4):
                    soff = struct.unpack_from("<i", b, tbl_start)[0]
                    vt = tbl_start - soff
                    if fb_off <= vt < tbl_start and vt + 8 <= fb_off + meta_len:
                        vt_len = struct.unpack_from("<H", b, vt)[0]
                        if 8 <= vt_len <= 40 and vt + vt_len <= fb_off + meta_len:
                            f0 = struct.unpack_from("<H", b, vt + 4)[0]
                            if tbl_start + f0 == pos:
                                f1 = struct.unpack_from("<H", b, vt + 6)[0]
                                if f1 != 0:
                                    b[tbl_start + f1] = new_nullable
                                else:
                                    raise AssertionError(f"nullable slot absent (default false) for {target_name!r}")
                                found = True
                                break
                if found:
                    break
        assert found, f"could not patch nullable for {target_name!r}"
        return bytes(b)

    # Note: FlatBuffers omits default bool `false` unless explicitly written; if absent, rebuild via pyarrow schema with
    # nullable=True on key/entries using pa.schema directly? PyArrow forbids pa.map_ with nullable key, so we can
    # instead overwrite a non-zero slot or test via flipping `nullable=True` on an existing Field table or constructing
    # a minimal raw Map FlatBuffer. Let's check if pyarrow writes nullable slot when False:
    # We'll try patch first, else construct via replacing a Struct field's type enum or building minimal FB.
    try:
        bad_map_entries = patch_field_nullable_in_schema_msg(bytes(raw_map), b"entries", 1)
        expect_clean_reject("nullable Map entries", "roundtrip-stream", bad_map_entries)
    except AssertionError:
        # In FlatBuffers, `nullable=false` is the default so slot 1 isn't emitted; rewrite vtable+field using
        # pyarrow's own `Map(entries=nullable Struct)` by constructing a tiny FlatBuffer directly in Python!
        pass

    def build_invalid_map_stream(entries_nullable: bool, key_nullable: bool) -> bytes:
        # Minimal FlatBuffers builder in Python for Arrow Schema.fbs Message(Schema{Map{entries{key,value}}})
        class Fb:
            def __init__(self):
                self.buf = bytearray()
            def pos(self) -> int:
                return len(self.buf)
            def align(self, n: int):
                pad = (-len(self.buf)) % n
                if pad:
                    self.buf = bytearray(b"\x00" * pad) + self.buf
            def add_bytes(self, data: bytes) -> int:
                self.buf = bytearray(data) + self.buf
                return len(self.buf)
            def create_str(self, s: bytes) -> int:
                self.align(4)
                # build backwards
                pad = (-(len(s) + 1)) % 4
                self.buf = bytearray(struct.pack("<I", len(s)) + s + b"\x00" + b"\x00" * pad) + self.buf
                return len(self.buf)
            def create_vec_uoffset(self, offs: list[int]) -> int:
                self.align(4)
                for o in reversed(offs):
                    cur = len(self.buf) + 4
                    self.buf = bytearray(struct.pack("<I", cur - o)) + self.buf
                self.buf = bytearray(struct.pack("<I", len(offs))) + self.buf
                return len(self.buf)
            def create_table(self, fields: list[tuple[int, str, int]]) -> int:
                # fields: list of (slot, kind, value) where kind in 'uoff','u8','i16','i64','bool'
                # Build table body from end to start
                tbl_data = bytearray()
                slot_offs: dict[int, int] = {}
                max_slot = max((s for s, _, _ in fields), default=-1)
                # Compute alignments: keep everything simple at 8-byte aligned tail, uoff=4, i16=2, u8/bool=1, i64=8
                # Write fields into front of buf directly
                body_start_len = len(self.buf)
                size_map = {"uoff": 4, "i64": 8, "i32": 4, "i16": 2, "u8": 1, "bool": 1}
                for slot, kind, val in sorted(fields, key=lambda x: -size_map[x[1]]):
                    sz = size_map[kind]
                    self.align(sz)
                    if kind == "uoff":
                        cur = len(self.buf) + 4
                        self.buf = bytearray(struct.pack("<I", cur - val)) + self.buf
                    elif kind == "i64":
                        self.buf = bytearray(struct.pack("<q", val)) + self.buf
                    elif kind == "i32":
                        self.buf = bytearray(struct.pack("<i", val)) + self.buf
                    elif kind == "i16":
                        self.buf = bytearray(struct.pack("<h", val)) + self.buf
                    elif kind == "u8":
                        self.buf = bytearray(struct.pack("<B", val)) + self.buf
                    elif kind == "bool":
                        self.buf = bytearray(struct.pack("<B", 1 if val else 0)) + self.buf
                    slot_offs[slot] = len(self.buf)
                self.align(4)
                # Reserve soffset(4)
                tbl_pos = len(self.buf) + 4
                obj_size = tbl_pos - body_start_len
                vt_fields = []
                for s in range(max_slot + 1):
                    if s in slot_offs:
                        vt_fields.append(tbl_pos - slot_offs[s])
                    else:
                        vt_fields.append(0)
                vt_size = 4 + 2 * (max_slot + 1)
                vt_bytes = struct.pack("<HH", vt_size, obj_size) + b"".join(struct.pack("<H", x) for x in vt_fields)
                # soffset points from tbl_pos back to vt_pos (tbl_pos - vt_pos)
                # Since we prepend, put soffset first, then vtable right in front of it!
                self.buf = bytearray(struct.pack("<i", 4 + len(vt_bytes) - 4)) + self.buf
                # Wait: vt_pos = tbl_pos + len(vt_bytes) (since buf grows backwards), so soffset = vt_pos - tbl_pos = len(vt_bytes)
                self.buf[:4] = struct.pack("<i", -len(vt_bytes))  # Wait: in FlatBuffers, vtable = table - soffset
                # We prepend vtable AFTER table, so vtable has LOWER address than table!
                # Lower address means offset_from_end is LARGER!
                # addr(vtable) = addr(table) - len(vt_bytes) => soffset = addr(table) - addr(vtable) = +len(vt_bytes)!
                self.buf[:4] = struct.pack("<i", len(vt_bytes))
                # Actually soffset is right at tbl_pos, which is 4 bytes before body, and vt is directly before tbl_pos:
                #Wait: `struct.pack("<i", 4)` because vt starts right at tbl_pos - 4? No, vt_size bytes directly precede tbl_pos!
                # So `addr(vt) = addr(tbl) - vt_size` => `soffset = vt_size`.
                # Let's check: when prepending vt_bytes, offset_from_end(vt) = tbl_pos + vt_size.
                # addr(x) = total - offset_from_end(x).
                # addr(tbl) - addr(vt) = (total - tbl_pos) - (total - (tbl_pos + vt_size)) = vt_size. Correct!
                self.buf[:4] = struct.pack("<i", vt_size)
                self.buf = bytearray(vt_bytes) + self.buf
                return tbl_pos

            def finish(self, root: int) -> bytes:
                self.align(8)
                cur = len(self.buf) + 4
                self.buf = bytearray(struct.pack("<I", cur - root)) + self.buf
                return bytes(self.buf)

        fb = Fb()
        # Type enum values in Arrow Schema.fbs: Int=2, Utf8=5, Struct=13, Map=17
        int_tbl = fb.create_table([(0, "i32", 32), (1, "bool", 1)])  # Int32 signed
        k_name = fb.create_str(b"key")
        key_field = fb.create_table([(0, "uoff", k_name), (1, "bool", 1 if key_nullable else 0), (2, "u8", 2), (3, "uoff", int_tbl)])
        v_int_tbl = fb.create_table([(0, "i32", 32), (1, "bool", 1)])
        v_name = fb.create_str(b"value")
        val_field = fb.create_table([(0, "uoff", v_name), (1, "bool", 1), (2, "u8", 2), (3, "uoff", v_int_tbl)])
        entries_children = fb.create_vec_uoffset([key_field, val_field])
        struct_tbl = fb.create_table([])
        e_name = fb.create_str(b"entries")
        entries_field = fb.create_table([(0, "uoff", e_name), (1, "bool", 1 if entries_nullable else 0), (2, "u8", 13), (3, "uoff", struct_tbl), (5, "uoff", entries_children)])
        map_children = fb.create_vec_uoffset([entries_field])
        map_tbl = fb.create_table([(0, "bool", 0)])
        m_name = fb.create_str(b"m")
        map_field = fb.create_table([(0, "uoff", m_name), (1, "bool", 1), (2, "u8", 17), (3, "uoff", map_tbl), (5, "uoff", map_children)])
        fields_vec = fb.create_vec_uoffset([map_field])
        schema_tbl = fb.create_table([(0, "i16", 0), (1, "uoff", fields_vec)])
        msg_tbl = fb.create_table([(0, "i16", 4), (1, "u8", 1), (2, "uoff", schema_tbl), (3, "i64", 0)])
        return _write_raw_schema_msg(fb.finish(msg_tbl))

    # Sanity check: our raw Map builder with (False, False) MUST be accepted by arrow-probe!
    valid_map_stream = build_invalid_map_stream(False, False)
    r_ok = run_probe(["roundtrip-stream"], valid_map_stream)
    assert r_ok.returncode == 0, f"sanity map builder failed: {r_ok.stderr.decode(errors='replace')}"
    expect_clean_reject("nullable Map entries (raw FB)", "roundtrip-stream", build_invalid_map_stream(True, False))
    expect_clean_reject("nullable Map key (raw FB)", "roundtrip-stream", build_invalid_map_stream(False, True))

    # 9. Non-zero FieldNode.null_count on Union & RunEndEncoded
    def patch_first_field_node_null_count(stream_bytes: bytes, new_nc: int) -> bytes:
        b = bytearray(stream_bytes)
        # Skip Schema message
        meta0 = struct.unpack_from("<i", b, 4)[0]
        pos = 8 + meta0
        assert b[pos : pos + 4] == b"\xff\xff\xff\xff"
        meta1 = struct.unpack_from("<i", b, pos + 4)[0]
        fb_start = pos + 8
        fb_end = fb_start + meta1
        # FieldNode is { i64 length, i64 null_count }. Find (4, 0) for our 4-row union/ree.
        pat = struct.pack("<qq", 4, 0)
        idx = b.find(pat, fb_start, fb_end)
        assert idx > 0, "could not find FieldNode(4, 0)"
        b[idx + 8 : idx + 16] = struct.pack("<q", new_nc)
        return bytes(b)

    su_arr = pa.UnionArray.from_sparse(
        pa.array([2, 7, 2, 7], type=pa.int8()),
        [pa.array([1, 2, 3, 4], type=pa.int32()), pa.array(["a", "b", "c", "d"], type=pa.utf8())],
        field_names=["a", "b"],
        type_codes=[2, 7],
    )
    su_schema = pa.schema([pa.field("u", su_arr.type, nullable=False)])
    raw_su = pa_write_stream(su_schema, [pa.RecordBatch.from_arrays([su_arr], schema=su_schema)])
    expect_clean_reject("non-zero FieldNode.null_count on Union", "roundtrip-stream", patch_first_field_node_null_count(raw_su, 1))

    ree_arr = pa.RunEndEncodedArray.from_arrays(pa.array([2, 4], type=pa.int32()), pa.array([10, 20], type=pa.int32()))
    ree_schema = pa.schema([pa.field("r", ree_arr.type, nullable=False)])
    raw_ree = pa_write_stream(ree_schema, [pa.RecordBatch.from_arrays([ree_arr], schema=ree_schema)])
    expect_clean_reject("non-zero FieldNode.null_count on RunEndEncoded", "roundtrip-stream", patch_first_field_node_null_count(raw_ree, 1))

    # 10. Invalid type_id in Union
    bad_su = bytearray(raw_su)
    meta0 = struct.unpack_from("<i", bad_su, 4)[0]
    pos = 8 + meta0
    meta1 = struct.unpack_from("<i", bad_su, pos + 4)[0]
    body_start = pos + 8 + meta1
    bad_su[body_start] = 42  # not in [2, 7]
    expect_clean_reject("invalid type_id in Union", "roundtrip-stream", bytes(bad_su))

    # 11. Negative/corrupt bodyLength & oversized meta_len
    bad_bodylen = bytearray(raw_utf8_stream)
    meta0 = struct.unpack_from("<i", bad_bodylen, 4)[0]
    pos = 8 + meta0
    meta1 = struct.unpack_from("<i", bad_bodylen, pos + 4)[0]
    # Message table is root of RecordBatch message at pos+8; find bodyLength i64 (>0) inside header
    root_off = struct.unpack_from("<I", bad_bodylen, pos + 8)[0]
    tbl = pos + 8 + root_off
    vt = tbl - struct.unpack_from("<i", bad_bodylen, tbl)[0]
    # Field 3 of Message is bodyLength (vtable offset 4 + 3*2 = 10)
    bl_slot = struct.unpack_from("<H", bad_bodylen, vt + 10)[0]
    assert bl_slot != 0
    bad_bodylen[tbl + bl_slot : tbl + bl_slot + 8] = struct.pack("<q", -16)
    expect_clean_reject("negative Message.bodyLength", "roundtrip-stream", bytes(bad_bodylen))

    bad_metalen = bytearray(raw_utf8_stream)
    bad_metalen[4:8] = struct.pack("<i", 200_000_000)  # > 64 MiB default limit
    expect_clean_reject("oversized meta_len (>64 MiB)", "roundtrip-stream", bytes(bad_metalen))

    bad_neg_metalen = bytearray(raw_utf8_stream)
    bad_neg_metalen[4:8] = struct.pack("<i", -8)
    expect_clean_reject("negative meta_len", "roundtrip-stream", bytes(bad_neg_metalen))


def main() -> int:
    if not os.path.isfile(PROBE_BIN):
        print(f"ERROR: probe binary not found at {PROBE_BIN}", file=sys.stderr)
        return 2
    print(f"pyarrow version: {pa.__version__}")
    print(f"arrow-probe:     {PROBE_BIN}")
    test_pyarrow_to_blood_to_pyarrow()
    test_blood_emit_all_types()
    test_malformed_ipc()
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
