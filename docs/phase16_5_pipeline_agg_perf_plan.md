# BloodHouse Phase 16.5 — Pipeline Zero-Copy, Cache-Friendly Scans & High-Cardinality Aggregation Perf

> **Outcome Charter** *(Arc 2 closing performance & memory-hygiene checkpoint; defines **what** Phase 16.5 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Arc 2 complete (Phases 13–16 unified parallel-lane pipeline, direct `BoundExpr` eval, `MemoryTracker` + universal spill, shared Robin Hood hash, parallel `JOIN`, $O(N)$ `WINDOW`/`QUALIFY`)
> **Sets Up:** A lean, zero-copy, cache-friendly execution foundation with a verified post-Arc-2 performance baseline before **Phase 17** (CLI/REPL), **Arc 3** (Phases 18–24 storage/modeling features that add read-path hooks), and **Phase 25** (`ColumnConst` & dictionary-native `LowCardinality`).

---

## 1. Goal

Close the performance and memory-hygiene gaps exposed at the end of Arc 2—eliminating redundant chunk/column deep clones across the unified pipeline, right-sizing scan morsels for CPU cache and RSS efficiency, pushing deterministic `Top-K` filtering into `GROUP BY ... LIMIT N`, cutting high-cardinality aggregation memory amplification, and establishing an honest 3-run + PGO performance baseline across `zstd_t64`, `lz4`, joins, and windows.

---

## 2. Focus & What We Want to Achieve

- **Zero-Clone Pipeline & Expression Ownership (`bh_exec`):**
  - Eliminate avoidable full-block and full-column deep clones along the unified parallel-lane execution path: no-op stateless transform chains, per-item projection/filter expression evaluation, scan-to-aggregator key/argument extraction, join schema inspection, and `PipeSink` handoffs.
  - Ensure chunks flow from storage scans through stateless operators and into pipeline breakers by borrowing or moving buffers (right-sizing scan `MemoryTracker` reservations accordingly), while preserving incremental chunk streaming for `PipeSink` (`HTTP :8123` `Native` streaming and bounded-batch `INSERT ... SELECT`).
- **Cache-Sized, Mark-Aligned Scan Morsels & Memory Hygiene (`bh_mergetree`, `bh_exec`):**
  - Replace oversized 262K-row (`32`-mark) default scan chunks with L2/SLC-friendly, strictly mark-aligned morsel sizing: keep an `8`-mark (`65,536`-row) floor on narrow fixed-width numeric scans so adjacent workers never re-decompress shared `64 KiB` `ZSTD+T64` blocks, and step down to `1–4` marks when projecting wide or variable-length (`String`/`Array`/`Map`) columns.
  - Slash scan-only memory bloat (e.g., wide string filter queries holding > 2 GiB RSS vs. ClickHouse's ~400 MiB), improve CPU cache locality, reduce premature spill pressure under the 3 GiB `MemoryTracker` cap, and preserve clean granule boundaries for Arc 3 read hooks (`ALTER` defaults, `_row_exists`/patch parts, skip indices).
- **Aggregator `Top-K` Key Pushdown for `GROUP BY ... LIMIT N` (`bh_plan`, `bh_agg`, `bh_exec`):**
  - Implement ClickHouse `27.1`'s `GROUP BY ... LIMIT N [OFFSET M]` ($K = N + M \le 100{,}000$) Top-K optimization (parameterized by per-key sort direction so unordered synthesized key order and explicit key-ordered `GROUP BY` share one path): maintain and share a dynamic $K$-th distinct-key threshold across lanes so rows strictly worse than the threshold are skipped and displaced $(K+1)$-th groups are evicted while admitted keys retain exact aggregates.
  - Enforce ClickHouse `27.1`'s exact soundness exclusions: disable when `HAVING`, `WINDOW`, `QUALIFY`, `DISTINCT`, `LIMIT BY`, `WITH TIES`, `COLLATE`, or future `ROLLUP`/`CUBE`/`GROUPING SETS`/`WITH TOTALS` is present (and gate any scan-level dynamic filter off on `FINAL` reads).
- **Surgical High-Cardinality Aggregation & `uniqExact` Efficiency (`bh_agg`):**
  - Attack the 1.5×–2.1× RAM amplification and probe/DRAM stall gap on multi-million-group `GROUP BY` and `COUNT(DISTINCT)` via targeted, high-leverage `bh_agg` wins: drain/free radix-scatter buffers incrementally per merged bucket to eliminate scatter-to-table double-buffering, tighten existing key/row/arena memory density, and batch/accelerate `uniqExact` probes.
  - Speed up genuine 3 GiB external spill merging while preserving `≤ 3.5 GiB` peak RSS and `0` leaked spill files—avoiding wholesale `bh_agg` table rewrites or new hardcoded `(KeyMode × AggKind)` AoS specializations that would complicate Phase 20's extensible `AggState` (`-State`/`-Merge`) registry.
- **Arc-2-Wide General PGO Workload & Full Post-Arc-2 Scoreboard:**
  - Extend the synthetic, general-purpose PGO training workload (`scripts/build_pgo.sh`) to cover Arc 2's full operator surface (parallel `JOIN`, external `ORDER BY`, `DISTINCT`, `LIMIT BY`, `WINDOW`/`QUALIFY`, `GROUP BY ... LIMIT N`, `ZSTD+T64` codecs, and spill), batching training queries so 2-stage PGO builds stay within the `~3–4 min` budget.
  - Record an honest, reproducible 3-run 100M ClickBench baseline on both identical `zstd_t64` (27 parts) and identical `lz4` (1 part) — both non-PGO and PGO — alongside multi-million-row `JOIN` and `WINDOW` benchmarks.

---

## 3. What This Sets Up for Later Phases

- **Phase 17 (CLI/REPL):** Interactive sessions and HTTP `Native` streaming feel snappy with lower memory footprint and faster high-cardinality preview queries (`GROUP BY ... LIMIT N`).
- **Arc 3 (Phases 18–24):** `ALTER` read-time schema reconciliation, `Replacing`/`Summing`/`AggregatingMergeTree` `FINAL` + extensible `AggState` `-State`/`-Merge`, `MATERIALIZED VIEW` cascades, mark-aligned lightweight delete/patch masks, and secondary skip indices plug into a verified zero-copy, cache-sized pipeline without hidden cloning or soundness traps.
- **Phase 25 (`ColumnConst` & `LowCardinality`) & Future Perf Work:** Gives a clean, truthful PGO + `zstd_t64`/`lz4` benchmark floor so future vectorization and potential Blood stdlib hardware primitives (`crc32c`, `prefetch`) can be measured without noise.

---

## 4. Out of Scope

- Blood compiler or stdlib primitive additions (hardware `crc32c`, software `prefetch`, new SIMD intrinsics).
- Wholesale `bh_agg` table architecture rewrites or proliferating new fused `(KeyMode × AggKind)` AoS variants.
- `ColumnConst` and dictionary-native `LowCardinality` execution (**Phase 25**).
- 100M fresh Parquet ingest / background merge tuning (separate storage-write focus).
- Interactive CLI/REPL (**Phase 17**) and Arc 3 data-modeling features (**Phases 18–24**).
- Query-, table-, or benchmark-specific hardcoding of any kind.

---

## 5. Done Looks Like (Outcome Gate)

- Zero unnecessary full-block or full-column clones remain on the primary scan → stateless ops → `bh_agg` / `JOIN` / `PipeSink` hot paths (verified by audit and micro-benchmarks).
- Unordered `GROUP BY ... LIMIT N` executes with in-aggregator `Top-K` pruning, cutting high-cardinality limited grouping latency and peak RSS by > 3× (e.g., ClickBench `Q17` dropping from `~534 ms / 3.0 GiB` toward ClickHouse's `~100 ms / 0.35 GiB`) with exact ClickHouse `27.1` parity.
- Wide-string scan peak RSS drops substantially (e.g., `Q20` well below `1.0 GiB` vs. `2.1 GiB`), and high-cardinality `GROUP BY` peak RSS and latency move meaningfully closer to ClickHouse `27.1` across both In-Mem and 3 GiB Spill.
- 3-run 100M ClickBench identical-parts `zstd_t64` scoreboard beats the Phase 10 baseline (`< 12.28 s` non-PGO; target **`~9.5–10.5 s` with PGO** vs. ClickHouse `8.58 s`, with `20+/43` query wins and `≤ 3.5 GiB` 3 GiB Spill peak RSS / `0` leaked spill files), plus fresh `lz4` 1-part and Phase 15/16 `JOIN`/`WINDOW` numbers recorded in a Phase 16.5 report.
- Zero regressions across all local gates (`blood check`, `blood lint`, `blood test --all-reaching`, `0_stateless` `v1`–`v4`, `fuzz_diff` 1,000 seeds, 200 ClickBench mutants, 1M ClickBench `43/43`).
