# BloodHouse Phase 7 Plan — Foundational Columnar Wire Formats (`arrow` Full Spec, `bh_arrow`, `Native`)

> **Phase Scope & Swarm-Ready Plan**
> **Depends On:** Phase 6 Complete (`main` @ `9b80ea0`, all Tier 1–3 data types implemented with full ClickHouse 27.1 MergeTree binary parity, `721/721` tests, `43/43` 100M ClickBench)
> **Unblocks:**
> - **Phase 8** (`INTO OUTFILE` / generalized `file()` / `DESCRIBE file()` / `INFILE` for `Native`, `Arrow`, `ArrowStream`)
> - **Phase 10** (streaming chunked HTTP `:8123` columnar transport without full-result buffering)
> - **Phase 11** (Arrow Flight SQL `:8815` over `bh_arrow`, including native `DenseUnion` for `CommandGetSqlInfo` and zero-copy raw FlatBuffer `FlightData` framing)
> - **Phase 12** (`bloodhouse-client` binary `Native` & `--flight` transport; `PrettyCompact` human table formatting is deferred to Phase 12 alongside TTY/REPL width & truncation)
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — **local gates only** (~2 min) + bidirectional **Apache Arrow `pyarrow`** conformance suite (for `packages/arrow`) + bidirectional **ClickHouse 27.1 (`oracle/bin/clickhouse`)** interop suite (for `Native`, `ArrowStream`, and `Arrow`). **Skip** remote 100M benchmarks (execution/storage hot paths are untouched).

---

## 1. Phase Goal & What We Are Achieving

BloodHouse currently exchanges data only through text formats (`TabSeparated`, `TabSeparatedWithNames`, `CSV`, `JSONEachRow`), row-oriented `RowBinary`, and read-only `Parquet`. Every downstream Phase 8–12 capability — fast HTTP transfers, Arrow Flight SQL (`:8815`), file export/import, and a fast binary `bloodhouse-client` — rests on having a **rock-solid, streaming-ready, bulk columnar wire layer** at the foundation of BloodHouse.

Rather than bolting fragile workarounds onto an incomplete Arrow subset, Phase 7 takes a **foundational, layered approach** in 100% Pure Blood (`0` FFI, `0` `unsafe`):

1. **Wave 7A — Complete, 100% Latest-Spec Pure-Blood `packages/arrow` (Our Own Standalone Arrow Library):**
   - Build our own first-class Pure-Blood `packages/arrow` workspace package (seeding from `/home/al/blood/pkg/arrow` as a starting base where useful, kept cleanly BloodHouse-agnostic with `caps: []`, zero `bh_*` dependencies, and `namespace arrow`).
   - Bring it to **100% compliance with the latest Apache Arrow Columnar Format & IPC v5 specification** (including `Map`, `DenseUnion`/`SparseUnion`, `Float16`, `Decimal32/64/128/256`, `Interval`, `Utf8View`/`BinaryView`, `ListView`/`LargeListView`, `RunEndEncoded`, full dictionary nesting/deltas, Flight raw FlatBuffer framing, and incremental streaming `StreamWriter`).
2. **Wave 7B — BloodHouse ↔ Arrow Bridge (`packages/bh_arrow`):**
   - Build a clean, zero-capability (`caps: []`) bulk columnar bridge translating BloodHouse `DataType` / `Block` ↔ Arrow `Schema` / `RecordBatch` across **every** Phase 1–6 type, with streaming multi-batch `ArrowStream` & `Arrow` (File / Feather v2) writers/readers (`None`, `LZ4_FRAME`, `ZSTD`) and Flight-ready raw FlatBuffer framing helpers for Phase 11.
3. **Wave 7C — ClickHouse `Native` (`client_revision = 0`), Single-Source Format Wiring & Bidirectional Oracle Gate:**
   - Implement bulk columnar ClickHouse `Native` read + write across all Phase 1–6 types (multi-block, empty header blocks, streaming writer API).
   - Wire `Native`, `Arrow`, and `ArrowStream` cleanly across `bh_formats`, `bh_http`, `bh_exec`, and `bloodhouse-local` through a single format parser, and prove end-to-end bidirectional parity against `oracle/bin/clickhouse` (`27.1.1.1793`) and `pyarrow`.

---

## 2. Engineering & Quality Bar

Phase 7 sets a **production interchange bar** — not "passes one happy-path demo":

1. **100% Latest Arrow Spec Compliance (Wave 7A):**
   - `packages/arrow` is verified bidirectionally against the **reference Apache Arrow implementation (`pyarrow`)**, not merely self-round-tripped. Every logical type in `Schema.fbs`, both IPC Stream and File (Feather v2) containers, `None`/`LZ4_FRAME`/`ZSTD` body compression, non-zero array slices, replacement & delta dictionaries, and extension metadata must interoperate cleanly.
   - `packages/arrow` stays **cleanly decoupled and BloodHouse-agnostic** (`caps: []`, zero `bh_*` dependencies, `Dep { name: "lz4", source: .Blood }`, clean `namespace arrow` public API) as our own general-purpose Pure-Blood Arrow library.
2. **Columnar Bulk Execution (No Row-Wise Boxing Shortcuts):**
   - `Native` and `bh_arrow` encoders/decoders must operate **column-wise on typed buffers** (`Vec<T>`, `StringColumn` offsets/bytes, `NullBuffer` bitmaps, `ArrayColumn` cumulative offsets, dictionary indices) — **never** via row-by-row `ColumnData.get_field(r)` / `push_field(...)` boxing loops on hot scalar, string, nullable, or composite paths.
3. **Streaming & Multi-Block Architecture (Zero Rework in Phases 8, 10, 11, 12):**
   - **Readers** (`Native`, `ArrowStream`, `Arrow`) must consume multi-block / multi-batch streams cleanly (including empty blocks, multiple replacement/delta `DictionaryBatch`es, and `LZ4_FRAME` / `ZSTD` compressed bodies).
   - **Writers** must expose **incremental/streaming multi-block APIs** (emit schema/header once → write block by block → finalize/EOS without buffering the entire output stream in RAM), alongside the existing single-block `Formats.write_block` contract.
   - Because `bh_exec` currently emits a single `Block` per `SELECT`, multi-block **writing** must be explicitly proven by feeding multi-block `Native`, `ArrowStream`, and `Arrow` streams emitted through the writer APIs directly into `oracle/bin/clickhouse` (and multi-block **reading** by ingesting ClickHouse outputs generated with small `max_block_size`, e.g., `max_block_size = 2`).
4. **Honest ClickHouse 27.1 Wire Semantics (No Silent Byte-Order or Type Corruption):**
   - Distinguish **schema-guided ingest** (`INSERT INTO typed_table FORMAT Arrow|ArrowStream|Native`, where wire types coerce accurately into target BloodHouse column types) from **schema-inferred / self-describing read** (no target schema, used by Phase 8 `DESCRIBE file()` and Phase 11 Flight SQL `GetSchema`).
   - Honor exact verified ClickHouse 27.1 wire conventions (Section 4 below), especially `UUID` endianness flipping between `Native` (ClickHouse word-swapped LE) and `Arrow` (RFC 4122 big-endian + `ARROW:extension:name = arrow.uuid`), `IPv6` big-endian bytes, `DateTime64` scale alignment, and ClickHouse's default `LZ4_FRAME` Arrow output compression.
5. **Input Column Matching & Schema Evolution Rules:**
   - On `INSERT INTO t (...) FORMAT Native|Arrow|ArrowStream`: match columns by **name** when all incoming column names match the target schema (even if reordered), fall back to **positional** matching when arity matches and names are generic/aliased (e.g., `SELECT 1, 'x'`), and fail cleanly with a descriptive error on arity or incompatible-type mismatches.
6. **Untrusted / Malformed Input Safety (Fail Closed):**
   - Truncated streams, corrupt FlatBuffers/magic/footers, absurd `VarUInt` row/column/string/offset counts (OOM/allocation-bomb caps), invalid UTF-8 in `Native` column names or type strings, out-of-range dictionary/union indices, unknown type strings, and compressed decompression bombs must **fail closed with a descriptive `Error`** — never panic, OOM, or loop infinitely.
7. **Single Source of Truth & Clean Workspace DAG:**
   - `bh_formats` sits *below* `bh_mergetree` in `workspace.blood` and must never depend on `bh_mergetree`.
   - Consolidate format name parsing onto `bh_formats.parse_format` (eliminate duplicated hardcoded format lists such as `parse_format_name_loose` in `bh_exec_impl.blood`).

---

## 3. What Good Looks Like (Acceptance Criteria)

Phase 7 is complete when **all** of the following are demonstrated and automated:

1. **Wave 7A — 100% Latest Arrow Spec Conformance (`packages/arrow`):**
   - Full support (arrays, validation, O(1) slicing, Stream & File IPC read/write, `None`/`LZ4_FRAME`/`ZSTD` compression) for **all** Arrow `Schema.fbs` types:
     - Existing core types (`Null`, `Boolean`, `Int8..64`, `UInt8..64`, `Float32/64`, `Utf8`/`LargeUtf8`/`Binary`/`LargeBinary`/`FixedSizeBinary`, `Date32/64`, `Time32/64`, `Timestamp`, `Duration`, `Decimal128`, `List`/`LargeList`/`FixedSizeList`, `Struct`, `Dictionary`)
     - Plus all newly added types: **`Float16`**, **`Decimal32`**, **`Decimal64`**, **`Decimal256`**, **`Interval`** (`YearMonth`, `DayTime`, `MonthDayNano`), **`Map`** (`FB_TYPE_MAP = 17`, `keys_sorted`), **`DenseUnion` & `SparseUnion`** (`FB_TYPE_UNION = 14`), **`Utf8View` & `BinaryView`** (`FB_TYPE_UTF8_VIEW = 22`, `FB_TYPE_BINARY_VIEW = 23` + `variadicBufferCounts`), **`ListView` & `LargeListView`** (`FB_TYPE_LIST_VIEW = 24`, `FB_TYPE_LARGE_LIST_VIEW = 25`), and **`RunEndEncoded`** (`FB_TYPE_RUN_END_ENCODED = 26`).
   - Full nested & delta dictionary support, field extension-metadata helpers (`ARROW:extension:name` / `ARROW:extension:metadata`), public **raw FlatBuffer message** encode/decode APIs (for Flight `FlightData`), and an **incremental streaming `StreamWriter`** that flushes per batch without retaining the full stream.
   - **Bidirectional `pyarrow` conformance suite** passes 100% across the entire Arrow type matrix (Stream + File, uncompressed + `LZ4_FRAME` + `ZSTD`, non-zero slices, empty batches, nested nulls, replacement & delta dictionaries) plus malformed/corrupt IPC negative tests.
2. **Wave 7B — Bidirectional `ArrowStream` & `Arrow` (File / Feather v2) Parity (`packages/bh_arrow`):**
   - Bidirectional round-trip with `oracle/bin/clickhouse` (`FORMAT ArrowStream` and `FORMAT Arrow`) across **every** Phase 1–6 type:
     - `UInt8..64`, `Int8..64`, `Int128`, `UInt128`, `Float32/64` (incl. `NaN`, `Inf`, `-Inf`), `Bool`, `String`, `FixedString(N)`, `Date`, `Date32`, `DateTime`, `DateTime64(P, tz)` (including non-aligned scales like `1, 2, 5, 7`), `Decimal32/64/128`, `UUID`, `IPv4`, `IPv6`, `Enum8/16`, `Nullable(T)`, `Array(T)` (incl. nested `Array(Array(Nullable(T)))`), positional & named `Tuple(...)`, `Map(K, V)` (using native Arrow `Type_Map`!), and `LowCardinality(T)` / `LowCardinality(Nullable(T))` (both plain and `SETTINGS output_format_arrow_low_cardinality_as_dictionary = 1`).
   - Verified across **uncompressed (`none`)**, **`LZ4_FRAME`** (ClickHouse's default!), and **`ZSTD`**, multi-batch streams, and 0-row schema-only streams.
   - `bh_arrow` exposes clean **encapsulated `Schema` bytes** (`FlightInfo.schema` / `SchemaResult`) and **raw FlatBuffer `(data_header, data_body)`** (`FlightData`) helpers ready for Phase 11 Flight SQL with zero IPC framing duplication.
3. **Wave 7C — Bidirectional ClickHouse `Native` Parity (`client_revision = 0`):**
   - BloodHouse encodes single-block, multi-block, and empty-result header blocks (0 rows, >0 columns) containing **all** Phase 1–6 types as `FORMAT Native`, and `oracle/bin/clickhouse` reads them with **100% exact row & type parity**.
   - Conversely, `oracle/bin/clickhouse` writes multi-block (`max_block_size = 2` and large) and empty-header `FORMAT Native` streams across the exact same type matrix, and BloodHouse decodes/inserts them with **100% exact row & type parity**.
   - Malformed/truncated/adversarial `Native` & `Arrow` inputs fail closed with clean errors (never panic/OOM).
4. **End-to-End Format Wiring (All Entry Points):**
   - `FORMAT Native`, `FORMAT Arrow`, and `FORMAT ArrowStream` work seamlessly across:
     - `bloodhouse-local -f/--format <fmt>`
     - SQL `SELECT ... FORMAT <fmt>`
     - `INSERT INTO ... FORMAT <fmt>` via binary `stdin` pipe and HTTP `POST /?query=...`
     - `INSERT INTO ... FROM INFILE '...' FORMAT <fmt>`
     - HTTP `?default_format=<fmt>` and `X-ClickHouse-Format: <fmt>` with exact `Content-Type` headers (`application/octet-stream` for `Native` and `Arrow`, `application/vnd.apache.arrow.stream` for `ArrowStream`).
5. **Zero Regression:**
   - `blood check`, `blood lint packages apps`, `blood test --all-reaching --format=compact`, release builds (`bloodhouse-local`, `bloodhouse-server`), `0_stateless` (`v1`/`v2`/`v3`), `fuzz_diff.py` (base + `--phase6`), `fuzz_clickbench_mutants.py`, and 1M ClickBench (`43/43`) all pass cleanly.

---

## 4. Verified Ground Truth & ClickHouse 27.1 Wire Contract

All facts below were empirically verified against `oracle/bin/clickhouse` (`27.1.1.1793`), `/home/al/ClickHouse/src/`, and `/home/al/blood/pkg/arrow`:

### Local `packages/arrow` Ownership & Starting Base
- **`/home/al/blood/pkg/arrow`** (upstream Blood `v0.0.22`) already provides a clean zero-`unsafe` foundation for core Arrow arrays, validity bitmaps, SIMD compute kernels, and v5 FlatBuffers IPC (Stream & File with `LZ4_FRAME`/`ZSTD`), but intentionally omits `Map`, `Union`, `Float16`, `Decimal32/64/256`, `Interval`, `*View`, `RunEndEncoded`, raw Flight framing, and incremental `StreamWriter` draining.
- **Ownership Strategy:** Because Blood does not take upstream PRs, we own and maintain **`packages/arrow`** directly inside `/home/al/bloodhouse` as a standalone workspace member (seeded from `/home/al/blood/pkg/arrow` as a starting base where useful, updating its `lz4` dependency to `Dep { name: "lz4", source: .Blood }`, and keeping `caps: []` with zero `bh_*` dependencies). BloodHouse packages depend on it locally via `Dep { name: "arrow" }`.

### ClickHouse 27.1 `Arrow` / `ArrowStream` Wire Mapping (Verified Empirically)
- **ClickHouse default Arrow settings:** `output_format_arrow_compression_method = lz4_frame`, `output_format_arrow_string_as_string = 1` (`Utf8`), `output_format_arrow_date_as_uint16 = 0` (`Date32`), `output_format_arrow_low_cardinality_as_dictionary = 0`.
- **BloodHouse default SQL output compression:** Default SQL `FORMAT Arrow` / `ArrowStream` writes uncompressed (`None`), while `bh_arrow` exposes `IpcWriteOptions` (`None`, `Lz4Frame`, `Zstd`) and tests all 3 codecs bidirectionally with ClickHouse.
- **Exact Type & Byte-Order Contract:**
  - `Bool` ↔ Arrow `Boolean` (LSB-first bit-packed)
  - `Int8..64`, `UInt8..64`, `Float32/64` ↔ matching Arrow primitives
  - `String` ↔ Arrow `Utf8` (accept `LargeUtf8`, `Binary`, `LargeBinary`, `Utf8View`, `BinaryView` on schema-guided read)
  - `FixedString(N)` ↔ Arrow `FixedSizeBinary(N)`
  - `Date`, `Date32` ↔ Arrow `Date32` (also accept `UInt16` on schema-guided `Date` read)
  - `DateTime` ↔ Arrow `UInt32` (also accept `Timestamp(Second)` on schema-guided read)
  - `DateTime64(P, tz)` ↔ Arrow `Timestamp(unit, tz)`: align scales `0 → Second`, `1..3 → Millisecond`, `4..6 → Microsecond`, `7..9 → Nanosecond` (upscaling on write to match ClickHouse 27.1; scaling cleanly to target `P` on schema-guided read)
  - `Decimal32(P, S)` / `Decimal64(P, S)` / `Decimal128(P, S)` ↔ Arrow `Decimal128(P, S)` (also accept `Decimal32`/`Decimal64` on schema-guided read)
  - `UUID` ↔ Arrow `FixedSizeBinary(16)` in **RFC 4122 big-endian byte order** with field metadata `ARROW:extension:name = arrow.uuid` (flip from BloodHouse's internal ClickHouse word-swapped layout!)
  - `IPv4` ↔ Arrow `UInt32`; `IPv6` ↔ Arrow `FixedSizeBinary(16)` (**big-endian** network byte order)
  - `Int128` / `UInt128` ↔ Arrow `FixedSizeBinary(16)` (**little-endian** two's-complement / unsigned bytes)
  - `Enum8` / `Enum16` ↔ Arrow `Int8` / `Int16`
  - `Nullable(T)` ↔ Arrow field `nullable: true` + `NullBuffer` validity bitmap (`1` = valid, `0` = null — inverted from ClickHouse's `nulls` byte map!)
  - `Array(T)` ↔ Arrow `List` (also accept `LargeList` / `ListView` / `FixedSizeList` on schema-guided read)
  - `Tuple(...)` ↔ Arrow `Struct` (positional tuples use ClickHouse field names `"1"`, `"2"`, ...)
  - `Map(K, V)` ↔ native Arrow `Map` (`FB_TYPE_MAP = 17`, `entries: Struct<key, value>`, `keys_sorted = false`; also accept `List<Struct<key, value>>` on schema-guided read)
  - `LowCardinality(T)` / `LowCardinality(Nullable(T))` ↔ Arrow `Dictionary` (write as `Dictionary` or plain per option, with proper null bitmap rather than ClickHouse's sentinel index `0`; accept **both** `Dictionary` and plain arrays on schema-guided read)

### ClickHouse 27.1 `Native` Wire Contract (`client_revision = 0`, Verified Empirically)
- Authoritative reference: `/home/al/ClickHouse/src/Formats/NativeWriter.cpp`, `NativeReader.cpp`, `NativeFormat.cpp`.
- No `BlockInfo` header at `client_revision = 0`.
- Per block: `VarUInt(num_cols)`, `VarUInt(num_rows)`, then for each column: LEB128-prefixed column name, LEB128-prefixed canonical ClickHouse type string, and **only when `num_rows > 0`**, the bulk `ISerialization` substreams (zero data bytes when `num_rows == 0`, even for `LowCardinality`!).
- Exact ClickHouse `ISerialization` layouts (matching `packages/bh_mergetree/tier23_io.blood` semantics, implemented cleanly inside `bh_formats` with no upward dependency on `bh_mergetree`):
  - `UUID`: two little-endian `u64`s (high 64-bit word LE, then low 64-bit word LE).
  - `LowCardinality(T)` / `LowCardinality(Nullable(T))`: state prefix `version: u64 = 1`, then `flags: u64` (`0x0600 | key_type_bits`), `dict_size: u64`, dictionary values (index `0` sentinel/NULL), `num_keys: u64`, index array (1/2/4/8-byte keys matching `flags & 0xFF`).
  - `Nullable(T)`: `num_rows` null-map bytes (`1` = NULL, `0` = non-NULL), then `num_rows` inner values.
  - `Array(T)`: `num_rows` cumulative `u64` offsets, then flattened element values.
  - `Tuple(...)`: child column substreams serialized consecutively.
  - `Map(K, V)`: `num_rows` cumulative `u64` offsets, then all keys, then all values.
  - Tolerate `DateTime('tz')` type strings on `Native` input cleanly.

---

## 5. Locked Scope Boundaries

### In Scope
- Local Pure-Blood `packages/arrow` (`caps: []`, `namespace arrow`, `Dep { name: "lz4", source: .Blood }`) upgraded to **100% latest Apache Arrow Columnar Format & IPC v5 compliance** + Flight raw message framing + incremental streaming `StreamWriter` + `pyarrow` conformance suite.
- New Pure-Blood `packages/bh_arrow` (`deps: bh_types, arrow; caps: []`) covering all Phase 1–6 types, streaming multi-batch `ArrowStream` & `Arrow` File IPC (`None` / `LZ4_FRAME` / `ZSTD`), and Phase 11 Flight framing helpers.
- `Format.Native` (read + write, `client_revision = 0`, all Phase 1–6 types, multi-block, empty header block, streaming writer API, fail-closed bounds checking).
- `Format.ArrowStream` & `Format.Arrow` (read + write via `bh_arrow`, multi-batch, empty schema-only stream).
- Single-source format dispatch across `bh_formats`, `bh_http` (`Content-Type` headers), `bh_exec` (removing duplicate `parse_format_name_loose`), and `bloodhouse-local`.
- Automated external conformance & interop suites under `oracle/phase7/` (`pyarrow` for `packages/arrow` + `oracle/bin/clickhouse` for `Native`, `ArrowStream`, `Arrow`).

### Explicitly Out of Scope
- **`PrettyCompact` / `PrettyCompactMonoBlock` / `PrettyCompactNoEscapes`** — **deferred to Phase 12** (designed alongside `bh_repl`, TTY width detection, row-cap truncation, and TTY color handling).
- ClickHouse `Native` protocol revisions `> 0` (`BlockInfo`, `Sparse`/`Replicated` custom serialization markers, `NativeWithDefaults`).
- Big-endian Arrow IPC decoding (keep clean fail-closed `Error.UnsupportedType`, documented explicitly).
- `Parquet` writer or `INTO OUTFILE` / generalized `file()` (Phase 8).
- `Vortex` format (Phase 9).
- HTTP chunked streaming or HTTP `gzip`/`zstd` transport compression (Phase 10).
- Arrow Flight SQL gRPC server (Phase 11).
- Interactive CLI / REPL (Phase 12).
- Legacy ClickHouse text formats (`Pretty`, `PrettySpace`, `Vertical`, `XML`, `TSKV`, `Markdown`, etc.).

---

## 6. Wave Structure & Final Release Gates

### Wave 7A — Complete `packages/arrow` (100% Latest Arrow IPC v5 Spec)
- Seed `packages/arrow` locally from `/home/al/blood/pkg/arrow` and register in `workspace.blood` (strictly `caps: []`, BloodHouse-agnostic).
- Implement all remaining Arrow Columnar Format & IPC v5 types: `Float16`, `Decimal32/64/256`, `Interval` (`YearMonth`/`DayTime`/`MonthDayNano`), `Map`, `DenseUnion` & `SparseUnion`, `Utf8View`/`BinaryView` (`variadicBufferCounts`), `ListView`/`LargeListView`, and `RunEndEncoded`.
- Complete nested/delta dictionary support, extension-type metadata helpers, public raw FlatBuffer IPC message encode/decode helpers (for Flight), and incremental streaming `StreamWriter`.
- **Wave 7A Gate:** Pure-Blood unit tests + **bidirectional `pyarrow` conformance suite** (`oracle/phase7/test_arrow_spec.py`) passing 100% across every Arrow type, Stream & File IPC, `None`/`LZ4_FRAME`/`ZSTD`, slicing, dictionaries, and malformed IPC fuzz tests.

### Wave 7B — `packages/bh_arrow` (BloodHouse ↔ Arrow Columnar Bridge)
- Create `packages/bh_arrow` (`deps: bh_types, arrow; caps: []`).
- Implement bulk columnar `DataType`/`Block` ↔ Arrow `Schema`/`RecordBatch` conversion across all Phase 1–6 types, honoring ClickHouse 27.1's exact wire semantics (`UUID` BE + `arrow.uuid`, `IPv6` BE, `Int128`/`UInt128`, `Date`/`Date32`, `DateTime`/`IPv4`, `DateTime64` scale alignment, `Decimal32/64/128`, `Enum8/16`, `Nullable`, `Array`, positional & named `Tuple`, native Arrow `Map`, `LowCardinality` plain & `Dictionary`).
- Implement both schema-guided ingest conversion and schema-inferred decoding, streaming multi-batch `ArrowStream` & `Arrow` File writers/readers (`None`/`LZ4_FRAME`/`ZSTD`), and Flight raw FlatBuffer `(data_header, data_body)` + encapsulated `Schema` helpers.
- **Wave 7B Gate:** `bh_arrow` unit tests + bidirectional `oracle/bin/clickhouse` `Arrow` / `ArrowStream` interop across all Phase 1–6 types, all 3 compression modes, multi-batch streams, and empty streams.

### Wave 7C — ClickHouse `Native`, Workspace Wiring & Full Phase 7 Gate
- Implement bulk columnar `Native` reader + writer (`bh_formats/native.blood`, `client_revision = 0`, all Phase 1–6 types, multi-block, empty header block, streaming writer API, fail-closed bounds checking).
- Wire `Native`, `Arrow`, and `ArrowStream` into `bh_formats`, `bh_http` (`content_type_for`), `bh_exec` (single-source format parsing), and `bloodhouse-local`.
- Add full bidirectional ClickHouse 27.1 interop & negative/malformed-input suite (`oracle/phase7/test_wire_formats.py`) covering CLI `-f`, SQL `SELECT ... FORMAT`, binary stdin `INSERT ... FORMAT`, `INSERT ... FROM INFILE`, and HTTP `?default_format=` / `X-ClickHouse-Format` / `POST` binary ingest.

### Final Phase 7 Release Gates
| # | Gate | Target |
|---:|---|---|
| 1 | `blood check` & `blood lint packages apps` | `0` errors / `0` warnings across entire workspace (incl. `packages/arrow` & `packages/bh_arrow`) |
| 2 | `blood test --all-reaching --format=compact` | 100% pass (existing `721+` + complete `arrow` + `bh_arrow` + `Native` unit & negative tests) |
| 3 | Local release builds (`bloodhouse-local`, `bloodhouse-server`) | Clean `--release --opt 3 --lto thin` |
| 4 | **`packages/arrow` ↔ `pyarrow` Full Arrow Spec Conformance** (`oracle/phase7/test_arrow_spec.py`) | 100% bidirectional parity across every Arrow IPC v5 type (`Map`, `Union`, `Float16`, `Decimal32..256`, `Interval`, `*View`, `RunEndEncoded`, dictionaries, etc.), Stream & File, `None`/`LZ4_FRAME`/`ZSTD`, plus malformed IPC fail-closed checks |
| 5 | **Bidirectional ClickHouse 27.1 Wire Interop** (`oracle/phase7/test_wire_formats.py`) | 100% exact row & type parity in both directions for `Native`, `ArrowStream`, and `Arrow` across all Phase 1–6 types, multi-block streams, empty header blocks, all 3 Arrow codecs, CLI/INFILE/HTTP surfaces, and malformed input checks |
| 6 | Regression Guard (`0_stateless` v1/v2/v3, `fuzz_diff.py` base + `--phase6`, `fuzz_clickbench_mutants.py`, 1M ClickBench) | `0` regressions, `43/43` 1M ClickBench |
