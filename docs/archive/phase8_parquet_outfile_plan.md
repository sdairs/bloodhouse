# BloodHouse Phase 8 Plan — Full-Spec Pure-Blood `parquet`, `bh_parquet`, `INTO OUTFILE` & Generalized File I/O

> **Phase Scope & Swarm-Ready Plan**
> **Depends On:** Phase 7 Complete (`main` @ `9ba021d`, full-spec Pure-Blood `packages/arrow`, `packages/bh_arrow`, ClickHouse `Native`, single-source format dispatch across CLI/INFILE/HTTP, `pyarrow 27.0` + ClickHouse `27.1.1.1793` bidirectional interop)
> **Unblocks:**
> - **Phase 9** (`file()` / `DESCRIBE file()` / `INTO OUTFILE` / `INFILE` infrastructure & format-dispatch hooks ready for Vortex)
> - **Real-world ETL & data lake workflows** (lossless Parquet export/import across all Phase 1–6 scalar, nullable, dictionary, and nested types, plus multi-format compressed local file I/O)
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — **local gates (~2 min)** + bidirectional **`pyarrow.parquet 27.0.0`** spec conformance suite (for `packages/parquet`) + bidirectional **ClickHouse 27.1 (`oracle/bin/clickhouse`)** interop suite (for `bh_parquet`, `INTO OUTFILE`, `file()`, `DESCRIBE file()`, `INFILE`) + 1M ClickBench (`43/43`) + **1× remote `bench_ingest_merge.sh --scale 10m`** on `rust-worker` (~1 min) at phase end to confirm zero ClickBench parallel Parquet ingest regression.

---

## 1. Phase Goal & What We Are Achieving

Parquet is the universal interchange format of modern data lakes, yet today BloodHouse's Parquet support is fundamentally constrained at the foundation:
- Upstream Blood `pkg/parquet` (`v0.0.22`) is a narrow, read-only benchmark reader (~15% of the Parquet spec) with no writer, no column materialization API, no `LogicalType` preservation, missing physical types/encodings/codecs/indexes, and a metadata parser that **hard-rejects every nested schema and `REPEATED` column**. Because Blood does not accept upstream PRs, `packages/bh_parquet` was already forced to duplicate Thrift and page decoding while remaining completely blocked on nested schemas and Parquet writing.
- `Format.Parquet` output fails in `bh_formats`, `bh_parquet` lacks Phase 6 type parity (`Array`, `Tuple`, `Map`, `FLBA`/`BYTE_ARRAY` `Decimal*`, `DateTime64`, `Int128`/`UInt128`, `UUID`, `Enum8/16`), SQL has no `SELECT ... INTO OUTFILE` clause, and `file()` / `DESCRIBE file()` hard-fail on every format except Parquet.

Mirroring Phase 7's layered architecture (`packages/arrow` + `packages/bh_arrow`), **Phase 8 builds a production-grade, standalone Pure-Blood Parquet library and completes BloodHouse's local file I/O story in 100% Pure Blood (`0` FFI, `0` `unsafe`):**

1. **Wave 8A — Complete Production Pure-Blood `packages/parquet` (Our Own Standalone Parquet Library):**
   - Replace upstream `Dep { name: "parquet", source: .Blood }` with our own standalone, BloodHouse-agnostic workspace package `packages/parquet` (`caps: []`, `namespace parquet`, zero `bh_*` deps, zero `arrow` dep).
   - Deliver complete read + write support for the modern **Apache Parquet Format 2.x specification**: Thrift TCompactProtocol R/W, arbitrary-depth nested schemas & Dremel definition/repetition levels, all 8 physical types (read) / 7 modern physical types (write), all core & modern logical types (+ legacy `ConvertedType`), V1 & V2 data pages, all 9 standard encodings (read) and core modern encodings (write), all 6 real-world compression codecs (read) / 5 Pure-Blood codecs (write), row-group `Statistics` + pruning, IEEE `CRC32` page checksums, `ColumnIndex` + `OffsetIndex` (Page Index), and Split-Block `BloomFilter` (XXH64).
2. **Wave 8B — `packages/bh_parquet` Bridge Rewrite, Phase 1–6 Type Parity & `Format.Parquet` Output:**
   - Rebuild `packages/bh_parquet` cleanly on top of our own `packages/parquet` (deleting the old duplicated Thrift/page-decoder workarounds) while keeping positioned `std.sys.Fs` chunk reads (`pread` only projected column chunks) and direct `bh_types.Block` conversion for zero-overhead ClickBench ingest.
   - Achieve full bidirectional read + write parity across every Phase 1–6 type (including `Array`, `Tuple`, `Map`, `Decimal32/64/128`, `Date32`, `DateTime64`, `UUID`, `IPv4/6`, `Int128`/`UInt128`, `Enum8/16`, `FixedString`, `LowCardinality`, `Nullable`) and wire `Format.Parquet` output into `bh_formats` & `bh_http`.
3. **Wave 8C — `SELECT ... INTO OUTFILE` & Generalized `file()` / `DESCRIBE file()` / `INFILE`:**
   - Add `SELECT ... INTO OUTFILE '<path>' [TRUNCATE] [COMPRESSION 'none|gzip|zstd'] [FORMAT <fmt>]` across `bh_ast`, `bh_exec`, and `bh_engine` (enabled in `bloodhouse-local`, rejected cleanly over HTTP in `bloodhouse-server`).
   - Generalize `file(path[, format[, structure]])`, `DESCRIBE file(...)`, and `INSERT INTO ... FROM INFILE '<path>' [COMPRESSION '...'] FORMAT <fmt>` uniformly across `Parquet`, `Arrow`, `ArrowStream`, `Native`, `TabSeparated`, `TabSeparatedWithNames`, `CSV`, `JSONEachRow`, and `RowBinary` (with explicit structure), including format & compression extension auto-detection and a clean extension hook for Phase 9 `Vortex`.

---

## 2. Engineering & Quality Bar

Phase 8 sets a **production data-lake interchange bar** — not a flat-schema prototype:

1. **Dual-Oracle Conformance (Zero Self-Round-Trip Blind Spots):**
   - `packages/parquet` (Wave 8A) is verified bidirectionally against **`pyarrow.parquet 27.0.0`** via a dedicated `tools/parquet_probe` + `oracle/phase8/test_parquet_spec.py` harness across every physical/logical type, nested structure, V1/V2 page, encoding, codec, page index, CRC32 checksum, and Bloom filter.
   - `bh_parquet`, `INTO OUTFILE`, `file()`, `DESCRIBE file()`, and `INFILE` (Waves 8B–8C) are verified bidirectionally against **`oracle/bin/clickhouse` (`27.1.1.1793`)** via `oracle/phase8/test_parquet_outfile.py`.
2. **Clean Library Separation & Zero Double-Conversion Overhead:**
   - `packages/parquet` stays **100% BloodHouse-agnostic and Arrow-independent** (`caps: []`, zero `bh_*` deps, zero `arrow` dep; only pure-Blood `snappy`, `lz4`, `brotli` from `.Blood` plus `std.compress.{zstd,gzip}` and `std.hash.xxh64`).
   - `bh_parquet` decodes and encodes **directly** between `packages/parquet` column buffers and `bh_types.Block` (column-wise bulk loops — never row-by-row `Field` boxing and never a `Parquet → Arrow → Block` double copy), preserving or beating Phase 6 parallel Parquet ingest throughput on ClickBench.
3. **Positioned I/O & Streaming Multi-Row-Group Architecture:**
   - **Reads** never require loading an entire Parquet file into memory when reading from disk: `packages/parquet` exposes footer-only parsing and exact column-chunk / page-index / bloom-filter byte spans so `bh_parquet` uses positioned `pread` (`read_exact_at`) strictly for the projected columns and row groups.
   - **Writes** expose an **incremental multi-row-group `FileWriter`** (bounded by configurable row-group row count and uncompressed byte budget, e.g., 64K–128K rows / target bytes, and configurable data-page size) emitting per-row-group `Statistics`, optional `ColumnIndex`/`OffsetIndex`, optional page `CRC32` checksums, optional Split-Block `BloomFilter`s, and automatic `RLE_DICTIONARY` encoding with clean fallback to `PLAIN` when dictionary cardinality/size exceeds threshold.
4. **Honest ClickHouse 27.1 vs. Pure Parquet Semantics:**
   - `packages/parquet` preserves **exact Apache Parquet semantics** (including true `OPTIONAL` nullability on `LIST`, `MAP`, and `STRUCT` groups for 100% `pyarrow` conformance).
   - `bh_parquet` translates cleanly between Parquet semantics and ClickHouse 27.1's verified wire conventions (Section 4 below), clearly distinguishing **schema-guided ingest** (coercing valid Parquet physical/logical representations into target table column types, including all 4 physical `DECIMAL` encodings) from **schema-inferred reads** (`DESCRIBE file()` / `file()`).
5. **Untrusted / Malformed Input Safety (Fail Closed):**
   - Truncated files, bad `PAR1` magic, encrypted `PARE` files, excessive Thrift depth / list / footer / page / dictionary / row-group counts, decompression bombs, corrupt IEEE `CRC32` page checksums, out-of-range definition/repetition levels or dictionary codes, invalid UTF-8 where required, and unsupported encodings/codecs must **fail closed with descriptive `Error`s** — never panic, OOM, or hang.
6. **File Safety & Server Security Boundary:**
   - `SELECT ... INTO OUTFILE` refuses to clobber an existing file unless `TRUNCATE` is specified (matching ClickHouse `FILE_ALREADY_EXISTS` safety).
   - `INTO OUTFILE` is permitted in `bloodhouse-local` and **rejected cleanly over HTTP `:8123` in `bloodhouse-server`** (enforced through the `ExternalFiles` service boundary so remote HTTP callers cannot write arbitrary host files).

---

## 3. What Good Looks Like (Acceptance Criteria)

Phase 8 is complete when **all** of the following are demonstrated and automated:

1. **Wave 8A — Production Pure-Blood `packages/parquet` (`pyarrow.parquet 27.0.0` Conformance):**
   - `packages/parquet` passes 100% bidirectional conformance against `pyarrow.parquet 27.0.0` (`oracle/phase8/test_parquet_spec.py`) across:
     - **Physical types:** Read all 8 (`BOOLEAN`, `INT32`, `INT64`, `INT96`, `FLOAT`, `DOUBLE`, `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY`); write all 7 modern types.
     - **Logical types:** Read & write `STRING`, `MAP`, `LIST`, `ENUM`, `DECIMAL` (`INT32`/`INT64`/`FLBA`/`BYTE_ARRAY`), `DATE`, `TIME` (`MILLIS`/`MICROS`/`NANOS`), `TIMESTAMP` (`MILLIS`/`MICROS`/`NANOS`, `isAdjustedToUTC` true & false), `INTEGER` (`8/16/32/64` signed & unsigned), `UNKNOWN` (Null), `JSON`, `BSON`, `UUID`, `FLOAT16` (`FLBA(2)`), plus legacy `ConvertedType` interoperability.
     - **Nested schemas (Dremel):** Arbitrary-depth `STRUCT`, 3-level compliant `LIST` & `MAP` (read + write), legacy 2-level `LIST` & `MAP_KEY_VALUE` (read), empty lists/maps, null lists/maps, lists of nulls, nested lists of lists, lists of structs, structs of lists/maps.
     - **Page formats:** Both `DATA_PAGE` (V1) and `DATA_PAGE_V2` (read + write), plus `DICTIONARY_PAGE`, multi-page column chunks, and multi-row-group files (including 0-row schema-only files).
     - **Encodings:** Read all 9 (`PLAIN`, `PLAIN_DICTIONARY`, `RLE_DICTIONARY`, `RLE`, `BIT_PACKED`, `DELTA_BINARY_PACKED`, `DELTA_LENGTH_BYTE_ARRAY`, `DELTA_BYTE_ARRAY`, `BYTE_STREAM_SPLIT`); write `PLAIN`, `RLE_DICTIONARY` (with automatic fallback), `RLE`, `DELTA_BINARY_PACKED`, `DELTA_LENGTH_BYTE_ARRAY`, `BYTE_STREAM_SPLIT`.
     - **Compression:** Read all 6 (`UNCOMPRESSED`, `SNAPPY`, `GZIP`, `ZSTD`, `LZ4_RAW`, `BROTLI`); write all 5 (`UNCOMPRESSED`, `SNAPPY`, `GZIP`, `ZSTD`, `LZ4_RAW`).
     - **Integrity & indexing:** Valid `Statistics` (`TYPE_DEFINED_ORDER`, NaN/signed-zero/unsigned/decimal safe) + row-group pruning, page IEEE `CRC32` checksums (written & verified on read), `ColumnIndex` + `OffsetIndex` (written & read/verified by `pyarrow`), and Split-Block `BloomFilter` (XXH64, read + write verified against `pyarrow`/ClickHouse).
     - **Negative safety:** Corrupt magic, `PARE` encrypted files, truncated footers/pages, bad page CRC32, allocation/decompression bombs, and invalid RLE/Dremel streams fail closed cleanly.
2. **Wave 8B — Bidirectional ClickHouse 27.1 Parquet Parity (`packages/bh_parquet` & `Format.Parquet`):**
   - BloodHouse exports tables covering **every Phase 1–6 type** (`UInt8..64`, `Int8..64`, `Int128`, `UInt128`, `Float32/64` incl. `NaN`/`Inf`/`-Inf`, `Bool`, `String`, `FixedString(N)`, `Date`, `Date32`, `DateTime`, `DateTime64(P, tz)` incl. non-aligned scales `1, 2, 5, 7`, `Decimal32/64/128`, `UUID`, `IPv4`, `IPv6`, `Enum8/16`, `Nullable(T)`, `LowCardinality(T)`, `LowCardinality(Nullable(T))`, `Array(T)` incl. `Array(Array(Nullable(T)))`, positional & named `Tuple(...)`, `Map(K, V)`) via `FORMAT Parquet` (CLI, HTTP, and `INTO OUTFILE`).
   - `oracle/bin/clickhouse` (`27.1.1.1793`, with default `input_format_parquet_verify_checksums = 1`, `use_native_reader_v3 = 1`, `use_offset_index = 1`) reads BloodHouse-written Parquet files with **100% exact row, type, statistics, checksum, and page-index parity**.
   - Conversely, `oracle/bin/clickhouse` writes Parquet files across codecs (`ZSTD`, `SNAPPY`, `GZIP`, `LZ4_RAW`, `BROTLI`, `NONE`), V1 & V2 pages, plain & dictionary encoding, multi-row-group, and all Phase 1–6 scalar + nested types, and BloodHouse reads them via `file()`, `DESCRIBE file()`, `INSERT ... FROM INFILE`, and `FORMAT Parquet` with **100% exact row & type parity**.
   - Multi-row-group output splits cleanly on configured bounds, dictionary encoding engages automatically for repetitive columns and falls back cleanly on high-cardinality columns, and upstream `Dep { name: "parquet", source: .Blood }` is completely removed from the workspace.
3. **Wave 8C — `INTO OUTFILE` & Generalized `file()` / `DESCRIBE file()` / `INFILE`:**
   - `SELECT ... INTO OUTFILE '<path>' [TRUNCATE] [COMPRESSION 'none|gzip|zstd'] [FORMAT <fmt>]` works cleanly (including after `UNION ALL` / `LIMIT` / `ORDER BY`, emitting empty stdout, failing if target exists without `TRUNCATE`, overwriting with `TRUNCATE`, auto-inferring format & compression from extensions, and rejecting cleanly over HTTP `:8123` in `bloodhouse-server`).
   - `SELECT * FROM file('<glob>'[, '<Format>'[, '<structure>']])`, `DESCRIBE file(...)`, and `INSERT INTO t FROM INFILE '<glob>' [COMPRESSION '...'] FORMAT <Format>` work uniformly across `Parquet`, `Arrow`, `ArrowStream`, `Native`, `TabSeparated`, `TabSeparatedWithNames`, `CSV`, `JSONEachRow`, and `RowBinary` (with explicit structure), including `.gz` / `.zst` transparent compression wrapping without double-compressing self-compressed formats unless explicitly requested.
4. **Zero Performance or Parity Regression:**
   - `blood check`, `blood lint packages apps`, `blood test --all-reaching --format=compact`, release builds (`bloodhouse-local`, `bloodhouse-server`), `0_stateless` (`v1`/`v2`/`v3`), `fuzz_diff.py` (base + `--phase6`), `fuzz_clickbench_mutants.py`, and 1M ClickBench (`43/43`) all pass cleanly.
   - Remote 10m ClickBench ingest check (`bench_ingest_merge.sh --scale 10m`) confirms parallel multi-file Parquet ingest stays at or faster than Phase 6 baseline.

---

## 4. Verified Ground Truth & Wire / SQL Contracts

All facts below were empirically verified against `.blood/pkgs/.../parquet` (`v0.0.22`), `oracle/bin/clickhouse` (`27.1.1.1793`), `/home/al/ClickHouse/src/Processors/Formats/Impl/Parquet/`, and `pyarrow 27.0.0`:

### Upstream `pkg/parquet` Audit & Local Ownership
- Upstream `pkg/parquet` (`v0.0.22`) is read-only, has no column materialization API, strips `LogicalType` from `SchemaElement`, hard-rejects nested/repeated schemas in `build_leaves`, lacks `BOOLEAN`/`FLOAT`/`INT96`/`FLBA` reader decoding, lacks `DELTA_LENGTH_BYTE_ARRAY`/`DELTA_BYTE_ARRAY`/`BYTE_STREAM_SPLIT`, lacks `LZ4_RAW`/`BROTLI`, and lacks page indexes, checksums, and Bloom filters.
- BloodHouse owns **`packages/parquet`** directly in `workspace.blood` (`caps: []`, `namespace parquet`, `deps: [snappy, lz4, brotli]` from `.Blood`), and `packages/bh_parquet` depends on `Dep { name: "parquet" }` locally. All Pure-Blood compression & hash primitives needed (`std.compress.zstd`, `std.compress.gzip`, `std.hash.xxh64`, `pkg/snappy`, `pkg/lz4`, `pkg/brotli`) are already present in Blood `0.0.22`.

### ClickHouse 27.1 Parquet Wire & Schema Contract (Verified Empirically)
- **ClickHouse 27.1 Writer Defaults:** `version = 2.latest`, `compression = zstd`, `use_data_page_v2 = 0` (V1 data pages by default), `write_checksums = 1`, `write_page_index = 1`, `write_bloom_filter = 1`, `compliant_nested_types = 1`, `string_as_string = 1`, `enum_as_byte_array = 1`.
  - **BloodHouse Writer Defaults:** `ZSTD` compression, V1 data pages (V2 configurable via `WriterOptions`), `RLE_DICTIONARY` with automatic `PLAIN` fallback, row-group `Statistics` + `ColumnOrder::TYPE_ORDER`, IEEE `CRC32` page checksums, `ColumnIndex` + `OffsetIndex`, and optional Split-Block `BloomFilter` (enabled by default in `bh_parquet` or configurable via options).
- **Exact Type & Byte-Order Contract:**
  - `Bool` ↔ `BOOLEAN`; `Float32` ↔ `FLOAT`; `Float64` ↔ `DOUBLE`
  - `Int8/16/32`, `UInt8/16/32` ↔ `INT32` + `LogicalType::INTEGER(bits, isSigned)` (+ matching `ConvertedType`)
  - `Int64`, `UInt64` ↔ `INT64` + `LogicalType::INTEGER(64, isSigned)` (+ matching `ConvertedType`)
  - `String` ↔ `BYTE_ARRAY` + `LogicalType::STRING` (`ConvertedType::UTF8`); `FixedString(N)` ↔ `FIXED_LEN_BYTE_ARRAY(N)` (no `STRING` annotation)
  - `Date`, `Date32` ↔ `INT32` + `LogicalType::DATE` (`ConvertedType::DATE`). On schema inference, infer `Date32` (preserves full Parquet `INT32` date range including pre-1970 / post-2149 without truncation; schema-guided ingest into `Date` clamps/converts cleanly)
  - `DateTime` ↔ `INT64` + `LogicalType::TIMESTAMP(isAdjustedToUTC=true, MILLIS)` on write (also accept `UINT_32` / `INT32` / `TIMESTAMP(MILLIS|MICROS|NANOS)` / legacy `INT96` on schema-guided read)
  - `DateTime64(P, tz)` ↔ `INT64` + `LogicalType::TIMESTAMP(isAdjustedToUTC=true, unit)` where `P <= 3 → MILLIS`, `4..6 → MICROS`, `7..9 → NANOS` (upscale on write; rescale cleanly to target `P` on schema-guided read; infer `DateTime64(3|6|9, 'UTC')` from Parquet `TIMESTAMP` on schema inference)
  - `Decimal32(P, S)` / `Decimal64(P, S)` / `Decimal128(P, S)` ↔ `FIXED_LEN_BYTE_ARRAY(4/8/16)` in **big-endian two's-complement** + `LogicalType::DECIMAL(scale, precision)` (+ `ConvertedType::DECIMAL`, `scale`, `precision`) on write (matching ClickHouse 27.1); on read, accept **all 4** Parquet decimal encodings (`INT32`, `INT64`, `FIXED_LEN_BYTE_ARRAY`, `BYTE_ARRAY`) and rescale accurately
  - `UUID` ↔ `FIXED_LEN_BYTE_ARRAY(16)` in **RFC 4122 big-endian byte order** + `LogicalType::UUID` (flip from BloodHouse's internal ClickHouse word-swapped layout!)
  - `IPv4` ↔ `INT32` + `LogicalType::INTEGER(32, false)`; `IPv6` ↔ `FIXED_LEN_BYTE_ARRAY(16)` in **big-endian** network byte order
  - `Int128` / `UInt128` ↔ `FIXED_LEN_BYTE_ARRAY(16)` in **little-endian** two's-complement / unsigned byte order (no logical type)
  - `Enum8` / `Enum16` ↔ `BYTE_ARRAY` + `LogicalType::ENUM` containing variant **string labels** on write (matching ClickHouse 27.1 `output_format_parquet_enum_as_byte_array = 1`); on schema-guided read, accept both variant string labels and integer codes
  - `Nullable(T)` ↔ `OPTIONAL` leaf/group with Dremel definition levels
  - `LowCardinality(T)` / `LowCardinality(Nullable(T))` ↔ underlying `T` / `Nullable(T)` schema (naturally leverages Parquet `RLE_DICTIONARY` encoding on write; wraps decoded column in `LowCardinality` on schema-guided read)
  - `Array(T)` ↔ compliant 3-level Parquet `LIST`: `group col (LIST) { repeated group list { <req|opt> T element; } }` (reader also accepts legacy 2-level `LIST` and `REPEATED` bare fields)
  - `Tuple(...)` ↔ Parquet `group`: positional tuples use field names `"1"`, `"2"`, ...; named tuples preserve field names
  - `Map(K, V)` ↔ compliant 3-level Parquet `MAP`: `group col (MAP) { repeated group key_value { required K key; <req|opt> V value; } }` (reader also accepts legacy `MAP_KEY_VALUE` naming)
  - **ClickHouse Null Folding (`bh_parquet` only):** Because ClickHouse's type system has no `Nullable(Array|Map|Tuple)`, `bh_parquet` maps Parquet `OPTIONAL` null lists/maps to `[]`/`{}` and null structs to tuples of `NULL` fields (while `packages/parquet` retains full Dremel nullability for `pyarrow` parity).
- **Column Matching on Schema-Guided Read:** Match columns by **name** (supporting projected subset & reordered columns) with clear errors on missing required columns or incompatible types.

### `INTO OUTFILE`, `file()`, `DESCRIBE file()` & `INFILE` SQL Contract (Verified Empirically)
- **`SELECT ... INTO OUTFILE '<path>' [TRUNCATE] [COMPRESSION '<algo>'] [FORMAT <fmt>] [SETTINGS ...]`:**
  - Clause attaches at the outer query level (after `UNION ALL` / `UNION DISTINCT`, `ORDER BY`, `LIMIT`, `LIMIT BY`, before `FORMAT` and `SETTINGS`).
  - Fails with `FILE_ALREADY_EXISTS` if `<path>` exists and `TRUNCATE` is omitted; atomically/cleanly overwrites when `TRUNCATE` is present; returns empty stdout (`0` bytes) on success.
  - Rejects cleanly over HTTP `:8123` in `bloodhouse-server` (enabled in `bloodhouse-local` via `ExternalFiles`).
- **`INSERT INTO t [(cols)] FROM INFILE '<glob>' [COMPRESSION '<algo>'] FORMAT <fmt>`:**
  - Supports glob expansion across all formats; retains fast parallel multi-file positioned Parquet ingest for `FORMAT Parquet` (uncompressed outer file); supports transparent `gzip` / `zstd` outer stream decompression via `COMPRESSION` or `.gz`/`.zst` extension.
- **`file('<glob>'[, '<Format>'[, '<structure>']])` & `DESCRIBE file(...)`:**
  - 1-arg: infers compression (`.gz`, `.zst`) and format from extension (`.parquet`, `.arrow`, `.arrows`, `.native`, `.tsv`, `.csv`, `.jsonl`/`.ndjson`) and infers schema.
  - 2-arg: explicit format (all `bh_formats.Format` variants via single-source `bh_formats.parse_format`), schema inferred (self-describing binary schema for `Parquet`/`Arrow`/`ArrowStream`/`Native`, existing `infer_format_display` for `TabSeparated`/`TabSeparatedWithNames`/`CSV`/`JSONEachRow`).
  - 3-arg: explicit ClickHouse column structure string (`'a Int32, b String'`) via existing `parse_schema_columns`, overriding inferred schema (and enabling `RowBinary` / typed text reads).
- **Compression Wrapping Rules:** `COMPRESSION 'none'|'gzip'|'zstd'` wraps/unwraps the outer byte stream via `std.compress.{gzip,zstd}`. When `COMPRESSION` is omitted, infer from `.gz` / `.zst` suffix; never double-compress `.parquet` unless `COMPRESSION` is explicitly specified or `.parquet.gz`/`.parquet.zst` is used.

---

## 5. Locked Scope Boundaries

### In Scope
- Standalone Pure-Blood **`packages/parquet`** (`caps: []`, `namespace parquet`, `deps: [snappy, lz4, brotli]` from `.Blood`) with full Apache Parquet 2.x spec coverage: Thrift TCompactProtocol R/W, full nested schema tree & Dremel levels, 8 read / 7 write physical types, all core & modern 2.10 `LogicalType`s + `ConvertedType`, V1 & V2 pages, 9 read / 6 write encodings, 6 read / 5 write codecs, `Statistics` + pruning, page IEEE `CRC32`, `ColumnIndex` + `OffsetIndex`, Split-Block `BloomFilter` (XXH64), positioned-read span APIs, incremental multi-RG writer, and fail-closed safety.
- **`tools/parquet_probe`** + **`oracle/phase8/test_parquet_spec.py`** (`pyarrow.parquet 27.0.0` bidirectional conformance suite).
- Rewritten **`packages/bh_parquet`** over local `packages/parquet` (removing upstream `pkg/parquet` dependency), full Phase 1–6 read + write, positioned I/O, `Format.Parquet` output in `bh_formats` & `bh_http`.
- **`SELECT ... INTO OUTFILE`**, **`INSERT ... FROM INFILE ... [COMPRESSION]`**, and generalized **`file()` / `DESCRIBE file()`** across all Phase 7–8 formats (with clean extension hook for Phase 9 `Vortex`), plus HTTP server `INTO OUTFILE` security guard.
- **`oracle/phase8/test_parquet_outfile.py`** (full bidirectional ClickHouse 27.1 Parquet + `INTO OUTFILE` / `file()` / `DESCRIBE file()` / `INFILE` matrix + negative tests).

### Explicitly Out of Scope
- **Parquet Modular Encryption (`PARE` magic / `CryptoMetadata`)** — fail closed with descriptive error (Blood crypto is unaudited pre-alpha).
- **Deprecated/extinct codecs:** Hadoop-framed `LZ4` (codec 5) and `LZO` (codec 3) — fail closed cleanly.
- **Bleeding-edge `2.12–2.14` specialized extensions:** `GEOMETRY`/`GEOGRAPHY` (`GeospatialStatistics`), shredded `VARIANT`, `FILE` logical type, and preview `ALP` encoding — Thrift reader cleanly skips/preserves unknown fields so unrelated columns still read, while decoding those specific columns fails closed (matches BloodHouse's deferred `Geo`/`Variant` backlog).
- **External `ColumnChunk.file_path` references** and remote object stores (`s3://`, `http://`, `gs://`) — local filesystem only.
- **`INTO OUTFILE ... APPEND`** (focus on safe non-clobber default + `TRUNCATE`).
- **`Vortex` format** (Phase 9) and HTTP chunked streaming / HTTP `gzip`/`zstd` transport compression (Phase 10).

---

## 6. Wave Structure & Final Release Gates

### Wave 8A — Complete Standalone `packages/parquet` (`pyarrow.parquet 27.0.0` Conformance)
- Create `packages/parquet` (`caps: []`, `namespace parquet`, `deps: [snappy, lz4, brotli]` from `.Blood`) and register in `workspace.blood`.
- Implement Thrift TCompactProtocol full reader & writer, arbitrary-depth schema tree + Dremel definition/repetition level encoder & decoder, all physical & logical types (+ `ConvertedType`), V1 & V2 page R/W, all 9 read / 6 write encodings, all 6 read / 5 write codecs, row-group `Statistics` + pruning, page IEEE `CRC32`, `ColumnIndex` + `OffsetIndex`, Split-Block `BloomFilter` (XXH64), positioned byte-range reader helpers, and incremental multi-RG `FileWriter`.
- Build `tools/parquet_probe` and run **`oracle/phase8/test_parquet_spec.py`** bidirectionally against `pyarrow.parquet 27.0.0`.
- **Wave 8A Gate:** `packages/parquet` unit & negative tests + 100% pass on `oracle/phase8/test_parquet_spec.py` (every type, nested Dremel cases, V1/V2, encodings, codecs, stats, CRC32, Page Index, Bloom filters, malformed files).

### Wave 8B — `packages/bh_parquet` Full Read/Write, Phase 1–6 Parity & `Format.Parquet` Output
- Migrate `packages/bh_parquet` from upstream `pkg/parquet` to local `Dep { name: "parquet" }` (removing the upstream dependency completely from `package.lock` / workspace) and remove old duplicated `thrift.blood` / ad-hoc decoder logic.
- Implement full Phase 1–6 read + write (all scalar, nullable, `LowCardinality`, `Decimal*`, `Date32`, `DateTime64`, `UUID`, `IPv4/6`, `Int128`/`UInt128`, `Enum8/16`, `FixedString`, `Array`, `Tuple`, `Map`), positioned chunk reads, multi-RG streaming writes with auto-dictionary fallback, stats, checksums, and page indexes.
- Wire `Format.Parquet` output in `bh_formats` (enabling CLI `-f Parquet`, `SELECT ... FORMAT Parquet`, HTTP `?default_format=Parquet`).
- **Wave 8B Gate:** `bh_parquet` + `bh_formats` unit tests + bidirectional ClickHouse 27.1 Parquet parity across all Phase 1–6 types & codecs + local 1M ClickBench `43/43`.

### Wave 8C — `INTO OUTFILE`, Generalized `file()` / `DESCRIBE file()` / `INFILE` & Full Phase 8 Gate
- Extend `bh_ast` (`SelectQuery` outer `into_outfile` clause; `InsertSource.FromInfile` optional `compression`), `ExternalFiles` service (file existence / non-clobber write, enabled in `bloodhouse-local`, rejected in `bloodhouse-server`), `bh_exec`, and `bh_engine`.
- Generalize `file(path[, format[, structure]])`, `DESCRIBE file(...)`, and `INSERT ... FROM INFILE` across all Phase 7–8 formats with extension auto-detection (format + `.gz`/`.zst` compression) and clean dispatch ready for Phase 9 `Vortex`.
- Build and run **`oracle/phase8/test_parquet_outfile.py`** covering the full ClickHouse 27.1 Parquet + `INTO OUTFILE` + `file()` + `DESCRIBE file()` + `INFILE` matrix (plus `TRUNCATE` safety, HTTP server rejection, and malformed input checks).

### Final Phase 8 Release Gates
| # | Gate | Target |
|---:|---|---|
| 1 | `blood check` & `blood lint packages apps` | `0` errors / `0` warnings across entire workspace (incl. `packages/parquet` & `packages/bh_parquet`) |
| 2 | `blood test --all-reaching --format=compact` | 100% pass (all existing + `parquet` + `bh_parquet` + `INTO OUTFILE` / `file()` / `INFILE` unit & negative tests) |
| 3 | Local release builds (`bloodhouse-local`, `bloodhouse-server`) | Clean `--release --opt 3 --lto thin` |
| 4 | **`packages/parquet` ↔ `pyarrow.parquet 27.0.0` Spec Conformance** (`oracle/phase8/test_parquet_spec.py`) | 100% bidirectional parity across physical/logical types, nested Dremel schemas, V1/V2 pages, encodings, codecs, `Statistics`, page `CRC32`, `ColumnIndex`/`OffsetIndex`, Split-Block `BloomFilter`, and malformed input fail-closed checks |
| 5 | **Bidirectional ClickHouse 27.1 Parquet & File I/O Interop** (`oracle/phase8/test_parquet_outfile.py`) | 100% exact row & type parity in both directions across all Phase 1–6 scalar, nullable, dictionary, and nested (`Array`/`Tuple`/`Map`) types, multi-RG files, all codecs, `INTO OUTFILE` (`TRUNCATE`, `COMPRESSION`, HTTP server rejection), and generalized `file()` / `DESCRIBE file()` / `INFILE` across all Phase 7–8 formats |
| 6 | **Regression & Ingest Guard** (`0_stateless` v1/v2/v3, `fuzz_diff.py` base + `--phase6`, `fuzz_clickbench_mutants.py`, 1M ClickBench, remote 10m ClickBench ingest) | `0` regressions, `43/43` 1M ClickBench, and `bench_ingest_merge.sh --scale 10m` confirms parallel multi-file Parquet ingest throughput intact |
