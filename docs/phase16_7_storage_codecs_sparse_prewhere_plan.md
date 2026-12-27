# BloodHouse Phase 16.7 — Storage Read Path, Codecs, `ColumnSparse` & Multi-Step `PREWHERE`

> **Outcome Charter** *(Pre-Phase-17 foundational pass #2; defines **what** Phase 16.7 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 16.6 complete (truthful `io_read`/`decompress`/`decode`/`prewhere` telemetry & `EXPLAIN ANALYZE`)
> **Sets Up:** A zero-copy, cache-friendly, vectorized storage-read layer for **Phases 16.8–16.10** (including Runtime Join Filter pushdown into `PREWHERE`), clean granule hooks for **Arc 3** (`ALTER` defaults, `FINAL`, Phase 22 `_row_exists` as Stage 0 of multi-step `PREWHERE`, Phase 24 skip indices), and `ColumnSparse` for **Phase 25**.

---

## 1. Goal

Eliminate decompression zero-fill, `mmap`/block re-decompression amplification on large single-part files, scalar fixed-width and sparse decoding overhead, and single-step `PREWHERE` limitations — closing the `lz4` and wide-scan gap to ClickHouse `27.1` while keeping `verify_checksum = true` and exact granule boundaries.

---

## 2. Focus & What We Want to Achieve

- **Zero-`memset` Decompression Buffers & Fast `CityHash128` (`bh_codec`, `bh_hash`, `bh_mergetree`):**
  - Replace per-block `clear()` + zero-filled resize in codec decompression with reusable high-water-mark worker decompression buffers held across morsels, eliminating redundant `memset(0)` and 1 MiB anonymous `mmap`/`munmap` churn.
  - Inline internal `CityHash128` helpers and prove 64-bit loads inside the 128-byte loop (`3×–4×` faster block checksum verification while keeping `verify_checksum = true` by default).
- **Eliminate Large-File `mmap` Thrash & Block Re-Decompression (`bh_mergetree`):**
  - Replace per-chunk `open`/`mmap`/`munmap` on large `.bin` files (`> 16 MiB`) with bounded pooled `Fd` + `pread` into reusable worker buffers (or scan-scoped shared mappings) — eliminating kernel `mmap_lock` and TLB shootdowns without inflating RSS.
  - Assign workers contiguous mark ranges aligned to compressed-block boundaries while still emitting cache-sized L2 chunks internally with a persistent worker `BlockCache`, collapsing `4×–8×` block re-decompression down to `1.0×`.
- **Vectorized Fixed-Width, Pre-Sized String & Direct `ColumnSparse` Decoders (`bh_mergetree`, `bh_types`, `bh_funcs`, `bh_agg`):**
  - Vectorize fixed-width column mark decoders (SIMD / bulk loads into pre-sized slices) and replace scalar element-push loops in `ColumnData.append_from` with bulk copies; pre-size string column byte buffers via two-pass granule-size summation to eliminate multi-MB `realloc`/`munmap` storms.
  - Decode sparse streams directly into destination buffers without temporary dense granules, and introduce first-class **`ColumnSparse`** so sparse predicates (`<> 0`, `<> ''`) and basic numeric aggregates execute in $O(\text{nnz})$ with transparent `.to_dense()` fallback for general operators.
- **Planner-Backed Multi-Step Granule `PREWHERE` & Filtered Decode (`bh_plan`, `bh_exec`):**
  - Lift cost-ordered **multi-step `PREWHERE`** into `bh_plan` (ordered by actual column width/compressed size/sparse status/predicate cost and surfaced in `EXPLAIN PLAN`).
  - Eliminate redundant stage-column deep clones; allow dead-mark skipping whenever **any** mark is eliminated (`active_marks < total_marks`) across both variable- and fixed-width columns while sharing the worker `BlockCache`; add selection-filtered string decoding directly from decompressed spans so surviving rows never materialize full granules before `take_block`.

---

## 3. What This Sets Up for Phase 16.8 & Later Phases

- **Phase 16.8 (`EvalCol` & Kernels) & Phase 16.10 (Runtime Join Filters):** Runtime join filters and borrowed expression evaluation plug straight into multi-step `PREWHERE` and zero-copy decoded blocks.
- **Arc 3 (Phases 18–24):** Preserves exact granule boundaries; Phase 22 `_row_exists` drops cleanly into Stage 0 of multi-step `PREWHERE`, and Phase 24 skip indices directly exploit unrestricted mark-skipping and worker `BlockCache` reuse.
- **Phase 25 (`ColumnConst` & `LowCardinality`):** Builds alongside `ColumnSparse` using the same encoding-dispatch pattern.

---

## 4. Out of Scope

- Expression evaluation (`EvalCol`), Top-K, regex/`LIKE` kernels, and logical optimizer passes (**Phase 16.8**).
- Hash-table aggregation, `ChunkedArena`, `uniqExact`, and spill engine overhaul (**Phase 16.9**).
- Join and window execution optimizations (**Phase 16.10**); PGO builds remain parked.

---

## 5. Done Looks Like (Outcome Gate)

- 1-part `lz4` ClickBench eliminates the `Q22`/`Q23` inversion vs. 27-part `zstd_t64`, brings `Q01`/`Q02` to ClickHouse `27.1` parity (`≤ 25 ms`), cuts `Q20`/`Q22` dramatically, and drops total 100M `lz4` latency from `11.81 s` to **`≤ 8.5 s`** (`verify_checksum = true`).
- `EXPLAIN PLAN` and `EXPLAIN ANALYZE` show multi-step `PREWHERE` stages, sharply lower `decompress_ns`/`decode_ns`, and reduced `heap_allocs`/`buffer_copies` on wide string and sparse scans.
- `CHECK TABLE = 1` passes on both `zstd_t64` and `lz4` parts, and all fast local gates + 100M `zstd_t64` gate pass with zero regressions.
