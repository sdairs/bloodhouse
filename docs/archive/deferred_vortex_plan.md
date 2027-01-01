# BloodHouse Deferred Plan — Pure-Blood Vortex (`VTXF` v1) Columnar Format

> [!NOTE]
> **PARKED / DEFERRED (Post-Phase 8 Pivot):** This plan is intentionally parked while BloodHouse executes the core foundational database functionality & performance roadmap (**Phases 9–22**; see [ROADMAP.md](ROADMAP.md)). Phases 7–8 already ship the 9 core formats that matter (`Native`, `Arrow`, `ArrowStream`, `Parquet` R/W, `RowBinary`, `JSONEachRow`, `CSV`, `TSV`, `TSVWithNames`). Revisit this plan only if Vortex interop becomes a priority later.

> **Phase Scope & High-Level Plan** *(for dedicated deep-dive planning & swarm execution)*
> **Depends On:** Phase 8 Complete (generalized `file()`, `DESCRIBE file()`, `INFILE`, `INTO OUTFILE` infrastructure)
> **Unblocks:** Next-generation columnar lakehouse file interoperability with ClickHouse 27.1, DuckDB, Polars, and Apache/LF Vortex tools
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — **local gates only** (~2 min) + bidirectional ClickHouse 27.1 (`oracle/bin/clickhouse`, embedded `vortex 0.95.0`) interop & projection/pruning benchmarks. **Skip** remote 100M benchmarks.

---

## 1. Phase Goal & What We Are Achieving

Vortex (`VTXF` v1, LF AI & Data Foundation) is the next-generation extensible columnar format designed to supersede Parquet for analytical workloads — offering zero-copy FlatBuffers metadata, recursive layouts (`Struct`, `Chunked`, `Zoned`, `Flat`), cascaded lightweight compression (`FastLanes BitPacked/FoR/RLE`, `ALP`, `FSST`, `Dict`, `RunEnd`, `Constant`, `Zstd`), and fast random access without row-group decompression penalties. Stock ClickHouse `27.1.1.1793` already ships native `FORMAT Vortex` (input + output, `vortex 0.95.0`).

**Phase 9 builds `packages/bh_vortex` in 100% Pure Blood (`0` FFI, `0` unsafe):**
1. **Complete `VTXF` v1 Container & Metadata Engine:** Pure-Blood FlatBuffers reader & builder for Vortex `Postscript`, `Footer`, `DType`, `Layout`, `ArrayNode`, `SegmentSpec`, and `Statistics`.
2. **High-Craft Vortex Writer:** Writes compact, standards-compliant `.vortex` files using `vortex.struct` + `vortex.zoned`/`vortex.chunked` + `vortex.flat` layouts and cascaded compression (`Constant`, `Dict`, `FastLanes BitPacked + FoR`, `VarBinView`, `Zstd`).
3. **Full ClickHouse 27.1-Compatible Vortex Reader with Projection & Zone-Map Pruning:** Reads `.vortex` files written by ClickHouse 27.1 (`vortex 0.95.0`) via positioned `Fs.read_exact_at` I/O — reading **only** projected column segments, skipping chunks via `vortex.zoned` min/max statistics, and decoding ClickHouse's cascaded encodings.
4. **Full SQL & Wire Integration:** `FORMAT Vortex`, `file('*.vortex', Vortex)`, `DESCRIBE file(...)`, `INSERT INTO ... FROM INFILE ... FORMAT Vortex`, and `SELECT ... INTO OUTFILE ... FORMAT Vortex`.

---

## 2. What Good Looks Like (Acceptance Criteria)

Phase 9 is complete when **all** of the following are demonstrated and automated:

1. **Bidirectional ClickHouse 27.1 (`vortex 0.95.0`) Interop:**
   - BloodHouse writes ClickBench-shaped and Phase-6-typed `.vortex` files (`INTO OUTFILE ... FORMAT Vortex`), and `oracle/bin/clickhouse` reads them back with **100% exact row & type parity** (scalars, nulls, strings, dates, timestamps, decimals, booleans, arrays, structs).
   - `oracle/bin/clickhouse` writes `.vortex` files using its **default** cascaded compressor (which empirically emits combinations of `vortex.primitive`, `vortex.varbinview`, `vortex.bool`, `vortex.null`, `vortex.struct`, `vortex.list`, `vortex.decimal`, `vortex.ext`, `vortex.constant`, `vortex.dict`, `vortex.zstd`, `vortex.runend`, `vortex.sparse`, `vortex.sequence`, `vortex.zigzag`, `vortex.fsst`, `vortex.alp`, `vortex.alprd`, `vortex.decimal_byte_parts`, `vortex.datetimeparts`, `fastlanes.bitpacked`, `fastlanes.for`, `fastlanes.rle`, `vortex.masked`), and BloodHouse decodes them with **100% exact row & type parity**.
2. **True Random-Access Column Projection & Zone-Map Pruning:**
   - Reading 2 columns from a 20-column `.vortex` file via `SELECT c1, c2 FROM file('wide.vortex', Vortex)` performs positioned `read_exact_at` I/O **only** on the metadata and those 2 columns' segments (verified by byte-read counters in tests).
   - A selective range query (`WHERE id BETWEEN 900000 AND 900100`) on a multi-chunk `vortex.zoned` file skips non-matching chunks via zone-map min/max stats without decoding skipped segments (verified by chunk-skip counters in tests).
3. **Competitive Compression Ratio:**
   - BloodHouse-written `.vortex` files on ClickBench-shaped datasets achieve real columnar compression (cascaded `Constant` / `Dict` / `FastLanes FoR+BitPacked` / `Zstd`), materially smaller than uncompressed raw/Arrow IPC.
4. **Fail-Closed Safety on Unsupported / Corrupt Inputs:**
   - Malformed magic, truncated segments, invalid FlatBuffer offsets, or unknown exotic extension encodings (e.g., `vortex.pco`) fail cleanly with descriptive `bh_vortex.Error` diagnostics (zero panics/traps).
5. **Zero Regression:**
   - Full local workspace checks (`blood check`, `blood lint`, `blood test --all-reaching`), `0_stateless`, `fuzz_diff.py`, and 1M ClickBench (`43/43`) pass cleanly.

---

## 3. Verified Ground Truth (Probed Directly on `oracle/bin/clickhouse`)

We probed `oracle/bin/clickhouse local -q "... FORMAT Vortex"` and inspected `/home/al/ClickHouse/contrib/vortex-cmake/Cargo.toml`:
- ClickHouse 27.1 embeds **`vortex = "0.95.0"`** (`features = ["files", "zstd"]`).
- Wire framing verified empirically:
  - Bytes `0..4`: Header magic `VTXF` (`0x56 0x54 0x58 0x46`).
  - Segments: aligned data, layout, dtype, stats, and footer byte segments.
  - Tail 8 bytes: `[version: u16 LE = 1][postscript_len: u16 LE][magic: "VTXF"]`, immediately preceded by `postscript_len` bytes of FlatBuffers `Postscript`.
- Layout IDs observed in ClickHouse 27.1 output: `vortex.struct`, `vortex.zoned`, `vortex.flat`, `vortex.chunked`, `vortex.dict`.
- Encoding IDs observed in ClickHouse 27.1 output:
  - **Canonical:** `vortex.primitive`, `vortex.varbinview`, `vortex.varbin`, `vortex.bool`, `vortex.bytebool`, `vortex.null`, `vortex.struct`, `vortex.list`, `vortex.listview`, `vortex.fixed_size_list`, `vortex.decimal`, `vortex.ext`, `vortex.constant`, `vortex.chunked`, `vortex.masked`.
  - **Cascaded compression:** `vortex.zstd`, `vortex.dict`, `vortex.runend`, `vortex.sparse`, `vortex.sequence`, `vortex.zigzag`, `vortex.fsst`, `vortex.alp`, `vortex.alprd`, `vortex.decimal_byte_parts`, `vortex.datetimeparts`, `fastlanes.bitpacked`, `fastlanes.for`, `fastlanes.rle` (plus `vortex.pco` registered in Vortex's registry).

---

## 4. Locked Scope Boundaries

### In Scope
- New Pure-Blood package `packages/bh_vortex` (`deps: bh_types, bh_codec; caps: [.Fs]`).
- `VTXF` v1 file framing, FlatBuffers reader & builder (`Postscript`, `Footer`, `DType`, `Layout`, `ArrayNode`, `SegmentSpec`, `Statistics`).
- Layouts: `vortex.flat`, `vortex.struct`, `vortex.chunked`, `vortex.zoned` (with min/max pruning), `vortex.dict`.
- Write-path encodings: `vortex.primitive`, `vortex.bool`, `vortex.null`, `vortex.varbinview`, `vortex.decimal`, `vortex.ext` (`vortex.date`/`vortex.timestamp`), `vortex.struct`, `vortex.list`, `vortex.constant`, `vortex.dict`, `fastlanes.for` + `fastlanes.bitpacked`, `vortex.zstd`.
- Read-path encodings: all write-path encodings PLUS ClickHouse 27.1's cascaded decoders (`vortex.varbin`, `vortex.bytebool`, `vortex.listview`, `vortex.fixed_size_list`, `vortex.runend`, `vortex.sparse`, `vortex.sequence`, `vortex.zigzag`, `vortex.fsst`, `vortex.alp`, `vortex.alprd`, `vortex.decimal_byte_parts`, `vortex.datetimeparts`, `fastlanes.rle`, `vortex.masked`).
- Positioned column-projected reading (`Fs.read_exact_at`) and zone-map predicate pruning.
- Full wiring into `Format.Vortex`, `bh_formats`, `bh_exec` (`file()`, `DESCRIBE file()`, `INFILE`, `INTO OUTFILE`), `bh_engine`, and `bh_http`.

### Explicitly Out of Scope
- `vortex.pco` (Pcodec) and `vortex.onpair` unless empirically triggered by ClickHouse 27.1 default compressor on standard data (fail closed with clear error if encountered).
- Vortex file encryption (`EncryptionSpec`).
- Vortex as an internal MergeTree storage replacement (MergeTree stays ClickHouse 27.1 binary compatible; Vortex is a first-class open lakehouse/interchange format).
- Remote object-store range reads (`s3://`, `http://`).

---

## 5. Deep-Dive Areas for the Phase 9 Detailed Planning Session

Vortex `0.95.0` has rich binary encoding details; the Phase 9 planning session MUST empirically dissect exact wire bytes generated by `oracle/bin/clickhouse` before writing code:
1. **Exact FlatBuffers Schemas for Vortex `0.95.0`:** Verify exact field slot indices for `Postscript`, `PostscriptSegment`, `Footer`, `DType` (union tags + `Extension` metadata for `vortex.date`/`vortex.timestamp`), `Layout` (children + `SegmentId`s + metadata bytes), `ArrayNode` (recursive encoding tree + buffer indices + Prost/Protobuf encoding metadata!).
   - *Critical check:* Vortex `0.95` stores per-encoding metadata (e.g., `BitPackedMetadata`, `FoRMetadata`, `RunEndMetadata`, `ALPMetadata`, `ZstdMetadata`, `FSSTMetadata`, `DecimalBytePartsMetadata`, `DateTimePartsMetadata`) as **Protobuf** bytes inside `ArrayNode.metadata` (reusing Blood's `pkg/proto`!). Inspect exact field numbers against Vortex `0.95.0` spec & live ClickHouse fixture dumps.
2. **FastLanes 1024-Element Interleaved Bit-Packing Layout:** Verify exact FastLanes transpose/order (`1024`-element vectors, lane stride, `bit_width`, patch lists for outliers in `fastlanes.bitpacked` & `alp`!) — this is subtle and deserves dedicated unit tests comparing decoded vectors against ClickHouse byte-for-byte.
3. **ClickHouse Compressor Trigger Matrix:** Generate 10–15 targeted `.vortex` fixtures with `oracle/bin/clickhouse` (monotonic ints, clustered ints, random floats, low-cardinality strings, long repetitive strings, sparse nulls, constant columns, dates, timestamps, decimals, arrays, structs) and dump the exact encoding trees ClickHouse `vortex 0.95.0` produces so we have 100% coverage of real ClickHouse outputs with zero guesswork.
4. **Validity Encoding:** Verify Vortex's 4 validity representations (`NonNullable`, `AllValid`, `AllInvalid`, `Array` child bool validity) across both canonical and nested/cascaded nodes.

---

## 6. Suggested Wave Structure & Final Release Gates

- **Wave 9A:** `bh_vortex` FlatBuffers + `VTXF` v1 container (`Postscript`/`Footer`/`DType`/`Layout`) + canonical encodings (`primitive`, `bool`, `bytebool`, `null`, `varbin`, `varbinview`, `constant`, `struct`, `list`, `listview`, `fixed_size_list`, `decimal`, `ext`, `masked`) + canonical reader/writer round-trip vs ClickHouse 27.1.
- **Wave 9B:** Cascaded compression codecs (`fastlanes.bitpacked`/`for`/`rle`, `vortex.zstd`, `vortex.dict`, `vortex.runend`, `vortex.sparse`, `vortex.sequence`, `vortex.zigzag`, `vortex.fsst`, `vortex.alp`/`alprd`, `vortex.decimal_byte_parts`, `vortex.datetimeparts`) + writer compressor selector.
- **Wave 9C:** Positioned-I/O column projection + `vortex.zoned` zone-map pruning + SQL/format integration (`Format.Vortex`, `file()`, `DESCRIBE file()`, `INFILE`, `INTO OUTFILE`) + full bidirectional ClickHouse 27.1 interop suite.

### Final Phase 9 Release Gates
| # | Gate | Target |
|---:|---|---|
| 1 | `blood check` & `blood lint packages apps` | `0` errors / `0` warnings |
| 2 | `blood test --all-reaching --format=compact` | 100% pass (including FastLanes/ALP/FSST/Zstd/Dict/Zone-Map unit tests) |
| 3 | Local release builds (`bloodhouse-local`, `bloodhouse-server`) | Clean `--release --opt 3 --lto thin` |
| 4 | Bidirectional ClickHouse 27.1 `FORMAT Vortex` Interop | 100% exact row & type parity in both directions across the full encoding trigger matrix (ClickBench-shaped data + Phase 6 types) |
| 5 | Projection & Zone-Map Pruning Proof | Verified byte-read reduction on projected wide `.vortex` scans and chunk skipping on selective range queries |
| 6 | Regression Guard (`0_stateless` v1/v2/v3, `fuzz_diff.py`, 1M ClickBench) | `0` regressions, `43/43` 1M ClickBench |
