#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CH="${CH:-$ROOT/oracle/bin/clickhouse}"
CH_SRC="/home/al/ClickHouse"
FIX="$ROOT/oracle/fixtures"

if [ ! -x "$CH" ]; then
    echo "Missing $CH; run oracle/fetch_clickhouse.sh first." >&2
    exit 1
fi

rm -rf "$FIX"
mkdir -p "$FIX/parts" "$FIX/hashes" "$FIX/funcs" "$FIX/formats"

gen_part() {
    local name="$1"
    local codec="$2"
    local gran="$3"
    local substreams="$4"
    local extra_rows="$5"
    local tmp
    tmp="$(mktemp -d)"
    trap 'rm -rf "$tmp"' RETURN

    local codec_clause=""
    if [ "$codec" != "DEFAULT" ]; then
        codec_clause="CODEC($codec)"
    fi

    "$CH" local --path "$tmp/db" -q "
CREATE TABLE t (
    u8 UInt8 $codec_clause,
    u16 UInt16 $codec_clause,
    u32 UInt32 $codec_clause,
    u64 UInt64 $codec_clause,
    i8 Int8 $codec_clause,
    i16 Int16 $codec_clause,
    i32 Int32 $codec_clause,
    i64 Int64 $codec_clause,
    f32 Float32 $codec_clause,
    f64 Float64 $codec_clause,
    s String $codec_clause,
    d Date $codec_clause,
    dt DateTime $codec_clause
) ENGINE = MergeTree()
ORDER BY (u64, s)
SETTINGS
    index_granularity = $gran,
    min_bytes_for_wide_part = 1000000000,
    write_marks_for_substreams_in_compact_parts = $substreams,
    compress_marks = 1,
    compress_primary_key = 1;
INSERT INTO t VALUES
    (0, 0, 0, 0, 0, 0, 0, 0, 0.0, 0.0, '', '1970-01-01', '1970-01-01 00:00:00'),
    (1, 2, 3, 4, -1, -2, -3, -4, 1.5, -2.5, 'hello', '2024-01-15', '2024-01-15 12:34:56'),
    (255, 65535, 4294967295, 18446744073709551615, -128, -32768, -2147483648, -9223372036854775808, -0.5, 3.141592653589793, 'tab\tline\n\\\\end', '2099-12-31', '2099-12-31 23:59:59'),
    (127, 32767, 2147483647, 9223372036854775807, 127, 32767, 2147483647, 9223372036854775807, 42.25, -1234.5, 'héllo 🚀', '2000-02-29', '2000-02-29 01:02:03'),
    (10, 20, 30, 100, -10, -20, -30, -100, 0.25, 0.75, 'g2_a', '2025-05-01', '2025-05-01 08:00:00'),
    (11, 21, 31, 200, -11, -21, -31, -200, 0.5, 1.0, 'g2_b', '2025-05-02', '2025-05-02 09:00:00'),
    (12, 22, 32, 300, -12, -22, -32, -300, 1.0, 2.0, 'g2_c', '2025-05-03', '2025-05-03 10:00:00'),
    (13, 23, 33, 400, -13, -23, -33, -400, 2.0, 4.0, 'g2_d', '2025-05-04', '2025-05-04 11:00:00'),
    (14, 24, 34, 500, -14, -24, -34, -500, 4.0, 8.0, 'g3_a', '2025-05-05', '2025-05-05 12:00:00');
"
    if [ "$extra_rows" -gt 0 ]; then
        "$CH" local --path "$tmp/db" -q "
INSERT INTO t SELECT
    number % 256,
    number % 65536,
    number,
    number * 1000 + 7,
    toInt8((number % 200) - 100),
    toInt16((number % 20000) - 10000),
    toInt32(number) - 500,
    toInt64(number) * -17,
    toFloat32(number) * 0.5,
    toFloat64(number) * 0.125,
    concat('row_', toString(number), '_', repeat('x', number % 17)),
    toDate('2020-01-01') + (number % 1000),
    toDateTime('2020-01-01 00:00:00') + number
FROM numbers($extra_rows);
OPTIMIZE TABLE t FINAL;
"
    fi

    local part_dir
    part_dir="$(find "$tmp/db" -maxdepth 4 -type d -name 'all_*' | head -n 1)"
    mkdir -p "$FIX/parts/$name"
    cp -r "$part_dir"/* "$FIX/parts/$name/"
    "$CH" local --path "$tmp/db" -q "SELECT * FROM t ORDER BY u64, s FORMAT TabSeparated" > "$FIX/parts/$name.expected.tsv"
    "$CH" local --path "$tmp/db" -q "SELECT name, type FROM system.columns WHERE database = 'default' AND table = 't' FORMAT TabSeparated" > "$FIX/parts/$name.schema.tsv"
    "$CH" local --path "$tmp/db" -q "SELECT name, rows, marks, part_type FROM system.parts WHERE database = 'default' AND table = 't' AND active = 1 FORMAT TabSeparated" > "$FIX/parts/$name.meta.tsv"
}

echo "Generating Compact MergeTree fixture parts..."
gen_part "compact_lz4_9rows"      "LZ4"     4    1 0
gen_part "compact_zstd_9rows"     "ZSTD"    4    1 0
gen_part "compact_none_9rows"     "NONE"    4    1 0
gen_part "compact_cmrk3_9rows"    "LZ4"     4    0 0
gen_part "compact_cmrk3_zstd"     "ZSTD"    4    0 0
gen_part "compact_single_granule" "LZ4"     8192 1 0
gen_part "compact_large_2500"     "LZ4"     64   0 2491

# Also generate a simple 2-column part for minimal parser sanity
TMP_MIN="$(mktemp -d)"
"$CH" local --path "$TMP_MIN/db" -q "
CREATE TABLE t (id UInt64, name String) ENGINE = MergeTree() ORDER BY id SETTINGS index_granularity = 4, min_bytes_for_wide_part = 1000000000, write_marks_for_substreams_in_compact_parts = 0;
INSERT INTO t VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma'), (4, 'delta'), (5, 'epsilon'), (6, 'zeta'), (7, 'eta'), (8, 'theta'), (9, 'iota');
"
PART_MIN="$(find "$TMP_MIN/db" -maxdepth 4 -type d -name 'all_*' | head -n 1)"
mkdir -p "$FIX/parts/compact_simple_cmrk3"
cp -r "$PART_MIN"/* "$FIX/parts/compact_simple_cmrk3/"
"$CH" local --path "$TMP_MIN/db" -q "SELECT * FROM t ORDER BY id FORMAT TabSeparated" > "$FIX/parts/compact_simple_cmrk3.expected.tsv"
rm -rf "$TMP_MIN"

echo "Generating golden CityHash64 / CityHash128 / HashingWriteBuffer / SipHash128 vectors..."
TMP_HASH="$(mktemp -d)"
cat > "$TMP_HASH/gen_hashes.cpp" <<'EOF'
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>
#include <city.h>

static uint64_t rotl64(uint64_t x, int b) {
    return (x << b) | (x >> (64 - b));
}

static uint64_t load_le64(const uint8_t* p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; i++) v |= uint64_t(p[i]) << (8 * i);
    return v;
}

static uint64_t load_tail(const uint8_t* p, size_t n) {
    uint64_t v = 0;
    for (size_t i = 0; i < n; i++) v |= uint64_t(p[i]) << (8 * i);
    return v;
}

// ClickHouse non-reference SipHash128 (matches src/Common/SipHash.h with is_reference_128 = false)
static std::pair<uint64_t, uint64_t> ch_siphash128(const uint8_t* data, size_t len, uint64_t k0 = 0, uint64_t k1 = 0) {
    uint64_t v0 = 0x736f6d6570736575ULL ^ k0;
    uint64_t v1 = 0x646f72616e646f6dULL ^ k1;
    uint64_t v2 = 0x6c7967656e657261ULL ^ k0;
    uint64_t v3 = 0x7465646279746573ULL ^ k1;
    auto sipround = [&]() {
        v0 += v1; v1 = rotl64(v1, 13); v1 ^= v0; v0 = rotl64(v0, 32);
        v2 += v3; v3 = rotl64(v3, 16); v3 ^= v2;
        v0 += v3; v3 = rotl64(v3, 21); v3 ^= v0;
        v2 += v1; v1 = rotl64(v1, 17); v1 ^= v2; v2 = rotl64(v2, 32);
    };
    size_t i = 0;
    while (len - i >= 8) {
        uint64_t w = load_le64(data + i);
        v3 ^= w; sipround(); sipround(); v0 ^= w;
        i += 8;
    }
    uint64_t last = load_tail(data + i, len - i) | (uint64_t(uint8_t(len)) << 56);
    v3 ^= last; sipround(); sipround(); v0 ^= last;
    v2 ^= 0xff;
    sipround(); sipround(); sipround(); sipround();
    return {v0 ^ v1, v2 ^ v3};
}

// ClickHouse HashingWriteBuffer: chunked CityHash128WithSeed with block_size = 2048
static CityHash_v1_0_2::uint128 ch_hashing_buf(const uint8_t* data, size_t len) {
    constexpr size_t BS = 2048;
    CityHash_v1_0_2::uint128 state(0, 0);
    size_t off = 0;
    while (len - off >= BS) {
        state = CityHash_v1_0_2::CityHash128WithSeed(reinterpret_cast<const char*>(data + off), BS, state);
        off += BS;
    }
    if (off < len) {
        state = CityHash_v1_0_2::CityHash128WithSeed(reinterpret_cast<const char*>(data + off), len - off, state);
    }
    return state;
}

static std::string make_pattern(size_t len, uint32_t kind) {
    std::string s(len, '\0');
    if (kind == 0) {
        for (size_t i = 0; i < len; i++) s[i] = char((i * 37 + 13) & 0xff);
    } else if (kind == 1) {
        for (size_t i = 0; i < len; i++) s[i] = 'a';
    } else {
        for (size_t i = 0; i < len; i++) s[i] = char(i & 0xff);
    }
    return s;
}

int main() {
    printf("algo\tkind\tlen\tlo_hex\thi_hex\n");
    std::vector<size_t> lens = {
        0, 1, 2, 3, 4, 5, 7, 8, 9, 12, 15, 16, 17, 23, 24, 31, 32, 33,
        48, 63, 64, 65, 96, 100, 127, 128, 129, 192, 255, 256, 512,
        1024, 2047, 2048, 2049, 4095, 4096, 4100, 100000
    };
    for (uint32_t kind = 0; kind < 2; kind++) {
        for (size_t len : lens) {
            if (kind == 1 && len > 2049 && len != 100000) continue;
            std::string buf = make_pattern(len, kind);
            const char* p = buf.data();
            const uint8_t* u = reinterpret_cast<const uint8_t*>(p);

            uint64_t c64 = CityHash_v1_0_2::CityHash64(p, len);
            printf("city64\t%u\t%zu\t%016llx\t0000000000000000\n", kind, len, (unsigned long long)c64);

            auto c128 = CityHash_v1_0_2::CityHash128(p, len);
            printf("city128\t%u\t%zu\t%016llx\t%016llx\n", kind, len, (unsigned long long)c128.low64, (unsigned long long)c128.high64);

            auto c128s = CityHash_v1_0_2::CityHash128WithSeed(p, len, {0x0123456789abcdefULL, 0xfedcba9876543210ULL});
            printf("city128_seed\t%u\t%zu\t%016llx\t%016llx\n", kind, len, (unsigned long long)c128s.low64, (unsigned long long)c128s.high64);

            auto hbuf = ch_hashing_buf(u, len);
            printf("hashing_buf\t%u\t%zu\t%016llx\t%016llx\n", kind, len, (unsigned long long)hbuf.low64, (unsigned long long)hbuf.high64);

            auto sip = ch_siphash128(u, len);
            printf("ch_sip128\t%u\t%zu\t%016llx\t%016llx\n", kind, len, (unsigned long long)sip.first, (unsigned long long)sip.second);
        }
    }
    return 0;
}
EOF
clang++ -O2 -std=c++20 -I"$CH_SRC/contrib/cityhash102/include" \
    "$CH_SRC/contrib/cityhash102/src/city.cc" "$TMP_HASH/gen_hashes.cpp" \
    -o "$TMP_HASH/gen_hashes"
"$TMP_HASH/gen_hashes" > "$FIX/hashes/vectors.tsv"
rm -rf "$TMP_HASH"

echo "Cross-checking hash vectors against clickhouse local..."
"$CH" local -q "SELECT lower(hex(reinterpretAsFixedString(cityHash64('')))), lower(hex(reinterpretAsFixedString(cityHash64(repeat('a', 100))))), lower(hex(sipHash128(''))), lower(hex(sipHash128(repeat('a', 100)))) FORMAT TabSeparated" > "$FIX/hashes/clickhouse_crosscheck.tsv"

echo "Generating differential function vectors..."
"$CH" local -q "SELECT
    cityHash64(''),
    cityHash64('hello'),
    cityHash64(repeat('a', 100)),
    lower('HeLLo WoRLd'),
    upper('HeLLo WoRLd'),
    length('hello'),
    length(''),
    concat('ab', 'cd', 'ef'),
    substring('abcdef', 2, 3),
    startsWith('hello', 'he'),
    startsWith('hello', 'lo'),
    endsWith('hello', 'lo'),
    endsWith('hello', 'he'),
    position('hello world', 'world'),
    position('hello world', 'xyz'),
    intDiv(17, 5),
    intDiv(-17, 5),
    abs(-42),
    toYear(toDate('2024-02-29')),
    toMonth(toDate('2024-02-29')),
    toUInt64(toDate('2024-02-29')),
    toUInt64(toDateTime('2024-01-15 12:34:56'))
FORMAT TabSeparated" > "$FIX/funcs/basic_vectors.tsv"

echo "Generating format edge vectors..."
"$CH" local -q "SELECT * FROM VALUES('id UInt64, s String, n Int64, f Float64', (0, '', 0, 0.0), (1, 'hello', -1, -1.5), (2, 'a\tb\nc\\\\d', 9223372036854775807, 3.25), (3, 'quote\"here,comma', -9223372036854775808, -0.25), (4, 'héllo 🚀', 42, 100.5)) FORMAT TabSeparated" > "$FIX/formats/edge.tsv"
"$CH" local -q "SELECT * FROM VALUES('id UInt64, s String, n Int64, f Float64', (0, '', 0, 0.0), (1, 'hello', -1, -1.5), (2, 'a\tb\nc\\\\d', 9223372036854775807, 3.25), (3, 'quote\"here,comma', -9223372036854775808, -0.25), (4, 'héllo 🚀', 42, 100.5)) FORMAT TabSeparatedWithNames" > "$FIX/formats/edge_names.tsv"
"$CH" local -q "SELECT * FROM VALUES('id UInt64, s String, n Int64, f Float64', (0, '', 0, 0.0), (1, 'hello', -1, -1.5), (2, 'a\tb\nc\\\\d', 9223372036854775807, 3.25), (3, 'quote\"here,comma', -9223372036854775808, -0.25), (4, 'héllo 🚀', 42, 100.5)) FORMAT CSV" > "$FIX/formats/edge.csv"
"$CH" local -q "SELECT * FROM VALUES('id UInt64, s String, n Int64, f Float64', (0, '', 0, 0.0), (1, 'hello', -1, -1.5), (2, 'a\tb\nc\\\\d', 9223372036854775807, 3.25), (3, 'quote\"here,comma', -9223372036854775808, -0.25), (4, 'héllo 🚀', 42, 100.5)) FORMAT JSONEachRow" > "$FIX/formats/edge.jsonl"
"$CH" local -q "SELECT * FROM VALUES('id UInt64, s String, n Int64, f Float64', (0, '', 0, 0.0), (1, 'hello', -1, -1.5), (2, 'a\tb\nc\\\\d', 9223372036854775807, 3.25), (3, 'quote\"here,comma', -9223372036854775808, -0.25), (4, 'héllo 🚀', 42, 100.5)) FORMAT RowBinary" > "$FIX/formats/edge.rowbin"

echo "Generating ClickHouse codec fixtures (Delta/T64/DoubleDelta/Gorilla/Multiple)..."
CODEC_FIX="$FIX/codecs"
mkdir -p "$CODEC_FIX"
TMP_RAW="$(mktemp -d)"

python3 - "$TMP_RAW" <<'PYGEN'
import os
import struct
import sys

out = sys.argv[1]
os.makedirs(out, exist_ok=True)


def write(name, data):
    with open(os.path.join(out, name), "wb") as f:
        f.write(data)


class XorShift:
    def __init__(self, seed):
        self.s = seed & 0xFFFFFFFFFFFFFFFF or 0x9E3779B97F4A7C15

    def next(self):
        s = self.s
        s ^= (s << 13) & 0xFFFFFFFFFFFFFFFF
        s ^= s >> 7
        s ^= (s << 17) & 0xFFFFFFFFFFFFFFFF
        self.s = s & 0xFFFFFFFFFFFFFFFF
        return self.s


def rnd_bytes(n, seed):
    r = XorShift(seed)
    return bytes(r.next() & 0xFF for _ in range(n))


def to_signed(v, bits):
    v &= (1 << bits) - 1
    return v - (1 << bits) if v >= (1 << (bits - 1)) else v


def pack_signed(vals, width):
    fmt = {1: "b", 2: "h", 4: "i", 8: "q"}[width]
    return struct.pack("<" + fmt * len(vals), *vals)


def pack_unsigned(vals, width):
    fmt = {1: "B", 2: "H", 4: "I", 8: "Q"}[width]
    return struct.pack("<" + fmt * len(vals), *vals)


def gen_signed_edges(n, width, seed):
    bits = width * 8
    vals = [to_signed(x, bits) for x in [-(1 << (bits - 1)), (1 << (bits - 1)) - 1, -1, 0, 1]]
    r = XorShift(seed)
    while len(vals) < n:
        vals.append(to_signed(r.next(), bits))
    return vals[:n]


def gen_unsigned_edges(n, width, seed):
    bits = width * 8
    vals = [0, 1, (1 << (bits - 1)), (1 << bits) - 1, (1 << (bits - 1)) + 1]
    r = XorShift(seed)
    while len(vals) < n:
        vals.append(r.next() & ((1 << bits) - 1))
    return vals[:n]


def bucket_sequence(initial, first_delta, dd_pattern, width, n):
    mask = (1 << (width * 8)) - 1
    cur = initial & mask
    prev_delta = first_delta & mask
    vals = [to_signed(cur, width * 8)]
    cur = (cur + prev_delta) & mask
    vals.append(to_signed(cur, width * 8))
    i = 0
    while len(vals) < n:
        dd = dd_pattern[i % len(dd_pattern)]
        i += 1
        delta = (prev_delta + dd) & mask
        cur = (cur + delta) & mask
        vals.append(to_signed(cur, width * 8))
        prev_delta = delta
    return vals


# Empty stream (0 rows / 0 bytes).
write("empty.raw", b"")

# Signed/unsigned edge payloads across every width.
i8_65 = [-128, -127, -100, -10, -1, 0, 1, 10, 100, 127]
r = XorShift(0x0102030405060708)
while len(i8_65) < 65:
    i8_65.append(to_signed(r.next(), 8))
write("i8_65.raw", pack_signed(i8_65, 1))

i16_65 = gen_signed_edges(65, 2, 0x1112131415161718)
write("i16_65.raw", pack_signed(i16_65, 2))
for n in (63, 64, 65):
    write(f"i16_{n}.raw", pack_signed(gen_signed_edges(n, 2, 0x2122232425262728 + n), 2))

i32_65 = gen_signed_edges(65, 4, 0x3132333435363738)
write("i32_65.raw", pack_signed(i32_65, 4))
for n in (63, 64, 65):
    write(f"i32_{n}.raw", pack_signed(gen_signed_edges(n, 4, 0x4142434445464748 + n), 4))

i64_65 = gen_signed_edges(65, 8, 0x5152535455565758)
write("i64_65.raw", pack_signed(i64_65, 8))
u64_65 = gen_unsigned_edges(65, 8, 0x6162636465666768)
write("u64_65.raw", pack_unsigned(u64_65, 8))
u32_65 = gen_unsigned_edges(65, 4, 0x7172737475767778)
write("u32_65.raw", pack_unsigned(u32_65, 4))

write("i64_single_min.raw", pack_signed([-9223372036854775808], 8))
write("i32_zeros_100.raw", bytes(400))
write("i64_zeros_100.raw", bytes(800))
write("i32_random_4096.raw", rnd_bytes(4096 * 4, 0x8182838485868788))
write("i64_random_4096.raw", rnd_bytes(4096 * 8, 0x9192939495969798))
write("i8_random_4096.raw", rnd_bytes(4096, 0xA1A2A3A4A5A6A7A8))
write("unaligned_37.raw", bytes(((i * 29 + 7) & 0xFF) for i in range(37)))

# DoubleDelta bit-bucket coverage sequences.
dd_i8 = bucket_sequence(
    -120,
    3,
    [0, 1, -1, 50, -50, 100, -100, -63, 63, 64, -128, 127],
    1,
    129,
)
write("dd_i8_buckets_129.raw", pack_signed(dd_i8, 1))
dd_i16 = bucket_sequence(
    -30000,
    7,
    [0, 1, -1, 50, -50, 200, -200, 500, -500, 1500, -1500, 3000, -3000, -32768, 32767],
    2,
    129,
)
write("dd_i16_buckets_129.raw", pack_signed(dd_i16, 2))
dd_i32 = bucket_sequence(
    -1000000000,
    17,
    [0, 1, -1, 63, -63, 64, -64, 255, -255, 2047, -2047, 2048, -2048, 65535, -65535,
     2147483647, -2147483648],
    4,
    129,
)
write("dd_i32_buckets_129.raw", pack_signed(dd_i32, 4))
dd_i64 = bucket_sequence(
    -9000000000000000000,
    19,
    [0, 1, -1, 63, -63, 255, -255, 2047, -2047, 2147483647, -2147483648,
     9000000000000, -9000000000000, 9223372036854775807, -9223372036854775808],
    8,
    129,
)
write("dd_i64_buckets_129.raw", pack_signed(dd_i64, 8))

# Gorilla float bit patterns including NaN, +/-Inf, -0.0 and random mantissas.
f32_base = [
    0x00000000, 0x80000000, 0x3F800000, 0xBF800000, 0x7F800000, 0xFF800000,
    0x7FC00000, 0x7FA00001, 0x7F7FFFFF, 0xFF7FFFFF, 0x00000001, 0x80000001,
    0x41200000, 0xC1200000,
]
r = XorShift(0xB1B2B3B4B5B6B7B8)
f32_bits = f32_base + [r.next() & 0xFFFFFFFF for _ in range(65 - len(f32_base))]
write("f32_edges_65.raw", pack_unsigned(f32_bits, 4))

f64_base = [
    0x0000000000000000, 0x8000000000000000, 0x3FF0000000000000, 0xBFF0000000000000,
    0x7FF0000000000000, 0xFFF0000000000000, 0x7FF8000000000000, 0x7FF0000000000001,
    0x7FEFFFFFFFFFFFFF, 0xFFEFFFFFFFFFFFFF, 0x0000000000000001, 0x8000000000000001,
    0x4024000000000000, 0xC024000000000000,
]
r = XorShift(0xC1C2C3C4C5C6C7C8)
f64_bits = f64_base + [r.next() for _ in range(65 - len(f64_base))]
write("f64_edges_65.raw", pack_unsigned(f64_bits, 8))

# T64-specific payloads.
u8_edges = [0, 255, 1, 128, 127, 2, 254, 3, 253]
r = XorShift(0xD1D2D3D4D5D6D7D8)
while len(u8_edges) < 65:
    u8_edges.append(r.next() & 0xFF)
write("u8_edges_65.raw", bytes(u8_edges))
write("u8_small_65.raw", bytes([0, 1, 2, 3] * 16 + [2]))
write("u8_const_65.raw", bytes([42] * 65))
write("u8_zeros_65.raw", bytes(65))
i8_negonly = [-1 - ((i * 37) % 128) for i in range(65)]
write("i8_negonly_65.raw", pack_signed(i8_negonly, 1))
write("i8_const_neg_63.raw", pack_signed([-5] * 63, 1))
write("date_65.raw", pack_unsigned([18000 + i * 37 for i in range(65)], 2))
write("datetime_65.raw", pack_unsigned([1700000000 + i * 60 for i in range(65)], 4))
write("decimal32_65.raw", pack_signed([i * 1234 - 40000 for i in range(65)], 4))
write("decimal64_65.raw", pack_signed([i * 123456789 - 4000000000 for i in range(65)], 8))
write("i64_small_range_65.raw", pack_signed([1000 + i for i in range(65)], 8))
write("i64_const_65.raw", pack_signed([1234567890123] * 65, 8))
write("i64_zeros_65.raw", bytes(65 * 8))
PYGEN

printf 'name\tcodec\tbytes\tsigned\tencode_match\tkind\n' > "$CODEC_FIX/manifest.tsv"

gen_comp_codec() {
    local name="$1"
    local codec="$2"
    local raw_tpl="$3"
    local width="$4"
    local signed="$5"
    local encode_match="$6"
    cp "$TMP_RAW/$raw_tpl" "$CODEC_FIX/$name.raw"
    "$CH" compressor --codec "$codec" --input "$CODEC_FIX/$name.raw" --output "$CODEC_FIX/$name.bin"
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$codec" "$width" "$signed" "$encode_match" "compressor" >> "$CODEC_FIX/manifest.tsv"
}

gen_t64_codec() {
    local name="$1"
    local ch_type="$2"
    local codec="$3"
    local raw_tpl="$4"
    local width="$5"
    local signed="$6"
    local encode_match="$7"
    local kind="$8"
    local tmp
    tmp="$(mktemp -d)"
    "$CH" local --path "$tmp/db" -q "CREATE TABLE t (x $ch_type CODEC($codec)) ENGINE = MergeTree() ORDER BY tuple() SETTINGS index_granularity = 8192, ratio_of_defaults_for_sparse_serialization = 1.0, enable_t64_codec_mask_variants = 1;"
    cat "$TMP_RAW/$raw_tpl" | "$CH" local --path "$tmp/db" --query "INSERT INTO t FORMAT RowBinary"
    local data_bin
    data_bin="$(find "$tmp/db" -type f -name data.bin | head -n 1 || true)"
    if [ -z "$data_bin" ]; then
        echo "No data.bin generated for $name" >&2
        exit 1
    fi
    cp "$data_bin" "$CODEC_FIX/$name.bin"
    "$CH" compressor --decompress --input "$CODEC_FIX/$name.bin" --output "$CODEC_FIX/$name.raw"
    if ! cmp -s "$TMP_RAW/$raw_tpl" "$CODEC_FIX/$name.raw"; then
        echo "Raw payload mismatch for $name" >&2
        exit 1
    fi
    local manifest_codec="$codec"
    if [ "$kind" = "t64_bit" ] || [ "$kind" = "t64_mask" ]; then
        manifest_codec="T64"
    fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$manifest_codec" "$width" "$signed" "$encode_match" "$kind" >> "$CODEC_FIX/manifest.tsv"
    rm -rf "$tmp"
}

# Delta (0x92) single-method fixtures.
gen_comp_codec "delta_empty" "Delta(1)" "empty.raw" 1 0 0
gen_comp_codec "delta_i8_65" "Delta(1)" "i8_65.raw" 1 1 1
gen_comp_codec "delta_i16_65" "Delta(2)" "i16_65.raw" 2 1 1
gen_comp_codec "delta_i32_65" "Delta(4)" "i32_65.raw" 4 1 1
gen_comp_codec "delta_i64_minmax_65" "Delta(8)" "i64_65.raw" 8 1 1
gen_comp_codec "delta_u64_minmax_65" "Delta(8)" "u64_65.raw" 8 0 1
gen_comp_codec "delta_i32_zeros_100" "Delta(4)" "i32_zeros_100.raw" 4 1 1
gen_comp_codec "delta_i32_random_4096" "Delta(4)" "i32_random_4096.raw" 4 1 1
gen_comp_codec "delta_i32_63" "Delta(4)" "i32_63.raw" 4 1 1
gen_comp_codec "delta_i32_64" "Delta(4)" "i32_64.raw" 4 1 1
gen_comp_codec "delta_unaligned_37" "Delta(4)" "unaligned_37.raw" 4 1 1
gen_comp_codec "multi_delta_lz4_4" "Delta(4), LZ4" "i32_random_4096.raw" 4 1 0
gen_comp_codec "multi_delta_lz4_i64_65" "Delta(8), LZ4" "i64_65.raw" 8 1 0
gen_comp_codec "multi_delta_lz4_empty" "Delta(4), LZ4" "empty.raw" 4 1 0

# DoubleDelta (0x94) single-method fixtures.
gen_comp_codec "dd_empty" "DoubleDelta(1)" "empty.raw" 1 0 0
gen_comp_codec "dd_i8_65" "DoubleDelta(1)" "i8_65.raw" 1 1 1
gen_comp_codec "dd_i8_buckets_129" "DoubleDelta(1)" "dd_i8_buckets_129.raw" 1 1 1
gen_comp_codec "dd_i16_buckets_129" "DoubleDelta(2)" "dd_i16_buckets_129.raw" 2 1 1
gen_comp_codec "dd_i32_buckets_129" "DoubleDelta(4)" "dd_i32_buckets_129.raw" 4 1 1
gen_comp_codec "dd_i64_buckets_129" "DoubleDelta(8)" "dd_i64_buckets_129.raw" 8 1 1
gen_comp_codec "dd_i32_63" "DoubleDelta(4)" "i32_63.raw" 4 1 1
gen_comp_codec "dd_i32_64" "DoubleDelta(4)" "i32_64.raw" 4 1 1
gen_comp_codec "dd_i32_65" "DoubleDelta(4)" "i32_65.raw" 4 1 1
gen_comp_codec "dd_i32_zeros_100" "DoubleDelta(4)" "i32_zeros_100.raw" 4 1 1
gen_comp_codec "dd_i32_random_4096" "DoubleDelta(4)" "i32_random_4096.raw" 4 1 1
gen_comp_codec "dd_i64_random_4096" "DoubleDelta(8)" "i64_random_4096.raw" 8 1 1
gen_comp_codec "dd_unaligned_37" "DoubleDelta(4)" "unaligned_37.raw" 4 1 1
gen_comp_codec "multi_dd_zstd_4" "DoubleDelta(4), ZSTD" "i32_random_4096.raw" 4 1 0
gen_comp_codec "multi_dd_zstd_8" "DoubleDelta(8), ZSTD" "i64_random_4096.raw" 8 1 0
gen_comp_codec "multi_dd_zstd_empty" "DoubleDelta(4), ZSTD" "empty.raw" 4 1 0

# Gorilla (0x95) single-method fixtures.
gen_comp_codec "gorilla_empty" "Gorilla(4)" "empty.raw" 4 0 0
gen_comp_codec "gorilla_f32_edges_65" "Gorilla(4)" "f32_edges_65.raw" 4 0 1
gen_comp_codec "gorilla_f64_edges_65" "Gorilla(8)" "f64_edges_65.raw" 8 0 1
gen_comp_codec "gorilla_i8_65" "Gorilla(1)" "i8_65.raw" 1 1 1
gen_comp_codec "gorilla_i16_65" "Gorilla(2)" "i16_65.raw" 2 1 1
gen_comp_codec "gorilla_i32_63" "Gorilla(4)" "i32_63.raw" 4 1 1
gen_comp_codec "gorilla_i32_64" "Gorilla(4)" "i32_64.raw" 4 1 1
gen_comp_codec "gorilla_i32_65" "Gorilla(4)" "i32_65.raw" 4 1 1
gen_comp_codec "gorilla_f64_zeros_100" "Gorilla(8)" "i64_zeros_100.raw" 8 0 1
gen_comp_codec "gorilla_f64_random_4096" "Gorilla(8)" "i64_random_4096.raw" 8 0 1
gen_comp_codec "gorilla_unaligned_37" "Gorilla(4)" "unaligned_37.raw" 4 0 1
gen_comp_codec "multi_gorilla_lz4_f64_65" "Gorilla(8), LZ4" "f64_edges_65.raw" 8 0 0
gen_comp_codec "multi_gorilla_lz4_4096" "Gorilla(8), LZ4" "i64_random_4096.raw" 8 0 0
gen_comp_codec "multi_gorilla_lz4_empty" "Gorilla(8), LZ4" "empty.raw" 8 0 0

gen_empty_codec() {
    local name="$1"
    local codec="$2"
    local width="$3"
    local signed="$4"
    local kind="$5"
    : > "$CODEC_FIX/$name.raw"
    : > "$CODEC_FIX/$name.bin"
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$name" "$codec" "$width" "$signed" "0" "$kind" >> "$CODEC_FIX/manifest.tsv"
}

# T64 (0x93) fixtures generated from real MergeTree part data.bin streams.
gen_empty_codec "t64_empty" "T64" 8 1 "t64"
gen_empty_codec "multi_t64_zstd_empty" "T64, ZSTD" 8 1 "multi_t64_zstd"
gen_t64_codec "t64_u8_zeros_65" "UInt8" "T64" "u8_zeros_65.raw" 1 0 1 "t64"
gen_t64_codec "t64_u8_const_65" "UInt8" "T64" "u8_const_65.raw" 1 0 1 "t64"
gen_t64_codec "t64_u8_small_65" "UInt8" "T64" "u8_small_65.raw" 1 0 1 "t64"
gen_t64_codec "t64_u8_edges_65" "UInt8" "T64" "u8_edges_65.raw" 1 0 1 "t64"
gen_t64_codec "t64_i8_edges_65" "Int8" "T64" "i8_65.raw" 1 1 1 "t64"
gen_t64_codec "t64_i8_negonly_65" "Int8" "T64" "i8_negonly_65.raw" 1 1 1 "t64"
gen_t64_codec "t64_i8_neg_63" "Int8" "T64" "i8_const_neg_63.raw" 1 1 1 "t64"
gen_t64_codec "t64_i16_63" "Int16" "T64" "i16_63.raw" 2 1 1 "t64"
gen_t64_codec "t64_i16_64" "Int16" "T64" "i16_64.raw" 2 1 1 "t64"
gen_t64_codec "t64_i16_65" "Int16" "T64" "i16_65.raw" 2 1 1 "t64"
gen_t64_codec "t64_i32_63" "Int32" "T64" "i32_63.raw" 4 1 1 "t64"
gen_t64_codec "t64_i32_64" "Int32" "T64" "i32_64.raw" 4 1 1 "t64"
gen_t64_codec "t64_i32_65" "Int32" "T64" "i32_65.raw" 4 1 1 "t64"
gen_t64_codec "t64_i64_min_single" "Int64" "T64" "i64_single_min.raw" 8 1 1 "t64"
gen_t64_codec "t64_i64_minmax_65" "Int64" "T64" "i64_65.raw" 8 1 1 "t64"
gen_t64_codec "t64_u64_minmax_65" "UInt64" "T64" "u64_65.raw" 8 0 1 "t64"
gen_t64_codec "t64_date_65" "Date" "T64" "date_65.raw" 2 0 0 "t64_date"
gen_t64_codec "t64_datetime_65" "DateTime" "T64" "datetime_65.raw" 4 0 0 "t64_datetime"
gen_t64_codec "t64_decimal32_65" "Decimal32(2)" "T64" "decimal32_65.raw" 4 1 0 "t64_decimal"
gen_t64_codec "t64_decimal64_65" "Decimal64(2)" "T64" "decimal64_65.raw" 8 1 0 "t64_decimal"
gen_t64_codec "t64_i64_constant_65" "Int64" "T64" "i64_const_65.raw" 8 1 1 "t64"
gen_t64_codec "t64_i64_small_range_65" "Int64" "T64" "i64_small_range_65.raw" 8 1 1 "t64"
gen_t64_codec "t64_i64_zeros_65" "Int64" "T64" "i64_zeros_65.raw" 8 1 1 "t64"
gen_t64_codec "t64_i64_random_4096" "Int64" "T64" "i64_random_4096.raw" 8 1 1 "t64"
gen_t64_codec "t64_i64_bit_65" "Int64" "T64('bit')" "i64_65.raw" 8 1 0 "t64_bit"
gen_t64_codec "t64_i32_bit_65" "Int32" "T64('bit')" "i32_65.raw" 4 1 0 "t64_bit"
gen_t64_codec "t64_i64_bit_small_65" "Int64" "T64('bit')" "i64_small_range_65.raw" 8 1 0 "t64_bit"
gen_t64_codec "t64_i64_byte_mask_65" "Int64" "T64('byte_mask')" "i64_65.raw" 8 1 0 "t64_mask"
gen_t64_codec "t64_i64_bit_mask_65" "Int64" "T64('bit_mask')" "i64_65.raw" 8 1 0 "t64_mask"
gen_t64_codec "t64_i8_byte_mask_65" "Int8" "T64('byte_mask')" "i8_65.raw" 1 1 0 "t64_mask"
gen_t64_codec "t64_i8_bit_mask_65" "Int8" "T64('bit_mask')" "i8_65.raw" 1 1 0 "t64_mask"
gen_t64_codec "t64_i8_negonly_byte_mask_65" "Int8" "T64('byte_mask')" "i8_negonly_65.raw" 1 1 0 "t64_mask"
gen_t64_codec "t64_i8_negonly_bit_mask_65" "Int8" "T64('bit_mask')" "i8_negonly_65.raw" 1 1 0 "t64_mask"
gen_t64_codec "t64_u8_byte_mask_65" "UInt8" "T64('byte_mask')" "u8_edges_65.raw" 1 0 0 "t64_mask"
gen_t64_codec "t64_u8_bit_mask_65" "UInt8" "T64('bit_mask')" "u8_edges_65.raw" 1 0 0 "t64_mask"
gen_t64_codec "t64_i64_const_byte_mask_65" "Int64" "T64('byte_mask')" "i64_const_65.raw" 8 1 0 "t64_mask"
gen_t64_codec "multi_t64_zstd_i64_65" "Int64" "T64, ZSTD" "i64_65.raw" 8 1 0 "multi_t64_zstd"
gen_t64_codec "multi_t64_zstd_i8_4096" "Int8" "T64, ZSTD" "i8_random_4096.raw" 1 1 0 "multi_t64_zstd"
gen_t64_codec "multi_t64_zstd_u32_65" "UInt32" "T64, ZSTD" "u32_65.raw" 4 0 0 "multi_t64_zstd"
gen_t64_codec "multi_t64_zstd_date_65" "Date" "T64, ZSTD" "date_65.raw" 2 0 0 "multi_t64_zstd_date"

rm -rf "$TMP_RAW"

echo "Codec fixtures written to $CODEC_FIX ($(wc -l < "$CODEC_FIX/manifest.tsv") manifest lines)."

# Record ClickHouse version metadata
"$CH" local -q "SELECT version()" > "$FIX/clickhouse_version.txt"
echo "Done! Fixtures written to $FIX"
