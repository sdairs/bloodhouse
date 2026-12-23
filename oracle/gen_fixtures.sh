#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CH="$ROOT/oracle/bin/clickhouse"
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

# Record ClickHouse version metadata
"$CH" local -q "SELECT version()" > "$FIX/clickhouse_version.txt"
echo "Done! Fixtures written to $FIX"
