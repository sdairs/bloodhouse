# BloodHouse Phase 16.11 — Lock-Free Scan/Cache Read Path, `SelectionView` & Hot-Loop Hygiene

> **Outcome Charter** *(Pre-Phase-17 foundational pass #6; defines **what** Phase 16.11 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phases 16.6–16.10 complete (`EXPLAIN ANALYZE`, `pread`/`WorkerReadCtx`, multi-step `PREWHERE`, zero-copy pipeline)
> **Sets Up:** Contention-free multi-threaded storage reads, zero-copy high-selectivity filtering, and clean codegen right before **Phase 16.12** (L2-Adaptive Aggregation) — plus the `SelectionView` foundation reused directly by **Phase 19** (`FINAL`), **Phase 22** (lightweight `DELETE` `_row_exists` masks), and **Phase 24** (skip indices).

---

## 1. Goal

Eliminate multi-thread storage cache contention, redundant mark/plan cloning, high-selectivity filter string-copy churn, post-aggregation wasted work on filtered `HAVING` groups, and avoidable hot-loop codegen traps — cutting scan/cache allocation storms and CPU overhead across wide, selective, and single-part MergeTree workloads.

---

## 2. Focus & What We Want to Achieve

- **Contention-Free Storage & Metadata Read Path (`bh_mergetree`, `bh_exec`):**
  - Eliminate per-chunk global mutex contention on `ReadMapCache` and `FdCache` (which causes ~10× CPU inflation on 18-thread warm page-cache scans) by caching open `(part, stream)` read handles inside worker-local scan state and replacing global linear-scan lookups with sharded/indexed cache access.
  - Add single-flight coalescing to `MarksCache` so parallel workers opening wide tables (e.g., 100+ column `SELECT *` late-materialization reads) never redundantly read, decompress, and parse the same `.mrk`/`.cmrk` files simultaneously.
  - Share immutable `CachedPlanMarks` via shared ownership instead of repeatedly deep-cloning mark and primary-index vectors on every query, and wire `WorkerScope` / operator profiling consistently across parallel part planning and Stage-2 late-materialization workers so `EXPLAIN ANALYZE` accounting is truthful across both 1-part and multi-part tables.
  - Eliminate quadratic `O(n_chunks²)` scan-plan cloning inside streaming Top-K and late-materialization chunk loops.
- **Zero-Copy `SelectionView` Filter Pass-Through (`bh_exec`, `bh_agg`, `bh_types`):**
  - Introduce a lightweight selection-vector boundary (`All` vs. active row indices) between `ReadFromMergeTree` and downstream expression/aggregation operators.
  - Guarantee true zero-clone moves when 100% of rows in a chunk pass (`full_local`), and bypass eager full-column `take_indices` compaction on high-pass-rate filters (especially on variable-length `String` columns) by evaluating expressions and feeding aggregation directly over selected row indices — eliminating multi-GB transient string copies when most rows survive `WHERE`.
- **Dependency-Driven `HAVING` Aggregate Pre-Filter (`bh_plan`, `bh_agg`, `bh_exec`):**
  - When a `HAVING` predicate contains conjuncts depending only on cheap scalar aggregate states (e.g., `COUNT(*)`, `SUM(...)`), evaluate that filter per group before finalizing expensive secondary aggregates (e.g., string `MIN`/`MAX`, `uniqExact`, `groupArray`) or materializing output keys, skipping millions of disqualified groups cleanly.
- **Hot-Loop ARM64 Codegen Hygiene (`bh_mergetree`, `bh_agg`, `bh_exec`):**
  - Audit and apply wrapping arithmetic (`@overflow(wrap)`) across tight storage column/offset decoders (such as string-length prefix-sum decoding) to eliminate per-row overflow and bounds-check traps.
  - Keep hash-table mask derivation bound directly to the local slice length inside linear-probe and Robin Hood hot loops so LLVM elides redundant per-probe bounds checks.

---

## 3. What This Sets Up for Phase 16.12 & Arc 3–4

- **Phase 16.12 (Adaptive Aggregation & `RadixUniqExact`):** Delivers clean, low-churn, contention-free scan chunks (`~10×` fewer scan/cache allocations) so aggregation gains translate directly to wall-time and CPU wins without scan/allocator noise.
- **Phase 19 (`ReplacingMergeTree`/`FINAL`), Phase 22 (Lightweight `DELETE`), & Phase 24 (Skip Indices):** Directly reuse `SelectionView` pass-through for deduplication, `_row_exists` deletion masks, and row-level pruning without re-copying surviving wide/string columns.

---

## 4. Out of Scope

- L2-Adaptive Aggregation, Bucket Top-K pruning, `RadixUniqExact`, and hash-table load-factor / slot-density redesign (**Phase 16.12**).
- Part-level `_statistics_projection` / metadata-only aggregates (**Phase 24** / deferred Projections), `ColumnConst` / dictionary-native `LowCardinality` (**Phase 25**), and Blood compiler/allocator changes (tracked upstream; PGO remains parked).

---

## 5. Done Looks Like (Outcome Gate)

- **Allocation & Copy Hygiene (`EXPLAIN ANALYZE`):** Total 43-query 100M `lz4` `heap_allocs` drops from `~50M` to **`≤ 15M`** and `buffer_copies` from `~20M` to **`≤ 5M`** (eliminating the `Q23–Q26` `O(n²)` clone spike and `Q23` Stage-2 `MarksCache` thundering herd, with `Q23` LZ4 dropping from `~177 ms` to **`≤ 105 ms`** and `eff_parallelism ≥ 14×`).
- **Storage Cache Contention & Filter Churn:** Aggregate 43-query `io_read_ns` drops by **`≥ 50%`** on both `zstd_t64` and `lz4` (with `Q10`/`Q11` `io_read_ns` cut sharply); high-pass-rate string-filter queries (`Q27`, `Q28`) eliminate eager full-string compaction copies (`Q27` LZ4 `≤ 80 ms`, `Q28` scan heap churn cut by **`≥ 40%`** and `HAVING` pre-filter visibly skipping disqualified groups in `EXPLAIN ANALYZE`).
- **Codegen Verification:** Disassembly confirms zero overflow/bounds traps inside the hot string-offset decoder and linear-probe loops audited in this phase.
- **100M ClickBench Gate (10-run or 3-run interleaved vs. fresh ClickHouse `27.1`, `--release --opt 3 --lto thin`, zero PGO):** `zstd_t64` In-Mem reaches **`≤ 8.05 s`** (beating fresh interleaved CH `~8.19 s`), `zstd_t64` 3 GiB Spill **`≤ 10.80 s`** (`≤ 3.2 GiB` RSS, `0` leaked files), and 1-part `lz4` **`≤ 6.90 s`**, with zero regressions across all unit, `0_stateless`, `fuzz_diff`, ClickBench mutant, 1M Parquet, `JOIN`, and `WINDOW` parity suites.
