# BloodHouse Phase 16.12 — L2-Adaptive Aggregation, Sound Bucket Top-K, Compact Hash Density & `RadixUniqExact`

> **Outcome Charter** *(Pre-Phase-17 foundational pass #7 — final Arc 2 performance phase before Phase 17 / Arc 3; defines **what** Phase 16.12 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 16.11 complete (clean zero-copy scan/cache pipeline, `SelectionView`, `HAVING` pre-filter)
> **Sets Up:** ClickHouse-beating raw performance across all 3 100M ClickBench configurations, near-1.0× pure-execution CPU efficiency, and a compact, L2-friendly aggregation & row-state foundation right before **Phase 17** (CLI/REPL) and **Phase 20** (`AggregateFunction` `-State`/`-Merge` / `AggregatingMergeTree`).

---

## 1. Goal

Close BloodHouse's remaining `~2×` CPU and `1.6×–2.1×` memory-footprint gap on high-cardinality `GROUP BY`, `ORDER BY <agg> DESC LIMIT K`, and `COUNT(DISTINCT)` workloads by moving from 18-way duplicated large hash tables to L2-resident adaptive heavy-hitter aggregation with compact radix staging, mathematically exact Bucket Top-K pruning, radix-partitioned `uniqExact`, and native-width hash-slot density.

---

## 2. Focus & What We Want to Achieve

- **L2-Bounded Adaptive Aggregation & Compact Radix Staging (`bh_agg`, `bh_exec`):**
  - Start each worker in a compact L2-resident heavy-hitter table; once cardinality exceeds the L2 freeze threshold, freeze the local table so skewed hot keys continue folding inline in L2 cache while cold misses route into fine-grained (`1,024–2,048`) append-only typed radix staging buckets storing native-width keys and preserved hash bits (zero rehashing).
  - Add an adaptive local-probe bypass for uniform/unique workloads (when local hit rate drops below a small floor, radix-stage chunks directly without probing the frozen table).
  - Make radix staging spill-native: under a memory cap, flush large staged buckets directly to per-bucket spill files without serializing hash tables during scan, and never read back pruned buckets.
- **Sound, Exact Bucket Top-K Pruning (`bh_plan`, `bh_agg`, `bh_exec`):**
  - For eligible `GROUP BY ... ORDER BY <monotone_agg> DESC [tie-breakers] LIMIT K [OFFSET M]` queries (provably upper-bounded aggregates such as `COUNT(*)`, `COUNT(col)`, non-negative `SUM`, and `uniqExact`, with no non-monotone `HAVING`), merge the small frozen heavy-hitter tables first to seed an exact global Top-K threshold `T`.
  - Compute each radix bucket's exact sound upper bound (`max heavy-hitter count in bucket + total staged upper bound in bucket`), process buckets largest-first in parallel with an atomic `T`, and discard any bucket with `UB(b) < T` (strict inequality guaranteeing 100% exact tie-breaking and `OFFSET` semantics) without allocating a merge hash table or reading spilled waves.
  - Reuse one L2-resident merge hash table per worker across unpruned buckets to slash peak merge RAM and allocation churn.
- **4-Stage `RadixUniqExact` Pipeline (`bh_agg`, `bh_exec`):**
  - Execute scalar (0-key) `COUNT(DISTINCT x)` / `uniqExact(x)` via parallel native-width radix scatter into partitions, barrier, parallel partition deduplication using one reused L2/L3 worker-local hash set per thread, and final count sum — eliminating 18-way full-table duplication and halving peak RSS.
- **Compact Hash Density, Native-Width Fast Paths & Spill Hysteresis (`bh_agg`, `bh_exec`):**
  - Raise linear-probed hash load factors from `50%` to `~66.7%` with exact post-sizing to eliminate power-of-two capacity cliffs (e.g., `68.9k → 262k` slots/bucket) and cut resident table RSS by `25%–35%`.
  - Eliminate key/argument type widening and missed fast paths across typed tables and scatter buckets: add native 32-bit integer count slots (`SlotI32Count`), keep `u8`/`i16`/`i32` keys and aggregate arguments native in multi-key staging and slots (avoiding `u64`/`u32` widening), add `IntStrCountMap` zero-copy owned merges, wire missing `.Int16`/`.Int8` fast-path arms across `IntStrCount` and fixed-pair scatter/two-level paths, and remove artificial low cardinality cutoffs that kick `StrCountMap` off its single-pass update loop.
  - Compact keyed `uniqExact` (`KeyedU64Flat`) representation and eliminate redundant multi-pass pair-hash / scatter-vector duplication during merges.
  - Fix external-spill trigger hysteresis on live accounted memory so borderline ~1.6–2.0 GiB queries do not bimodally false-spill under a 3 GiB budget.

---

## 3. What This Sets Up for Phase 17 & Arc 3–4

- **Hard Stop for Arc 2 Perf:** Locks in durable, general-purpose aggregation and distinct efficiency before **Phase 17 (CLI/REPL)** and **Arc 3** begin.
- **Phase 20 (`AggregatingMergeTree` & `-State`/`-Merge`), Phase 19 (`SummingMergeTree`/`FINAL`), Phase 21 (`MATERIALIZED VIEW`), & Phase 27 (OLAP Rollups):** All build directly on compact, L2-friendly aggregation and radix-partitioned merge machinery without needing a painful post-Phase-20 layout rewrite.

---

## 4. Out of Scope

- Further Arc 2 micro-optimization phases after 16.12 (proceed directly to **Phase 17** and **Arc 3**).
- Part-level `_statistics_projection` / metadata-only aggregates (**Phase 24** / deferred Projections), `ColumnConst` / dictionary-native `LowCardinality` (**Phase 25**), and Blood compiler/allocator changes (`jemalloc`, `--perf-counters=off`, `prfm`, `crc32c` — tracked upstream; PGO remains parked).

---

## 5. Done Looks Like (Outcome Gate)

- **100M ClickBench 10-Run Interleaved Scoreboard vs. Fresh ClickHouse `27.1` (`--release --opt 3 --lto thin`, zero PGO):**
  - **`zstd_t64` In-Mem (27 parts):** **`≤ 7.15 s`** raw (beating fresh CH `~8.19 s` by `> 1.0 s`, reaching `≤ 1.03×` `SELECT 1`-adjusted pure execution parity).
  - **`zstd_t64` 3 GiB Spill (27 parts):** **`≤ 9.35 s`** raw (beating fresh CH `~10.67 s` by `> 1.3 s`, beating CH on `SELECT 1`-adjusted pure execution), max Peak RSS **`≤ 3.2 GiB`**, `0` false/bimodal spills on `Q13` (and `Q16` no longer spilling), `0` leaked spill files.
  - **`lz4` In-Mem (1 part):** **`≤ 5.75 s`** raw (beating fresh CH `~5.95 s`, closing `SELECT 1`-adjusted pure execution from `1.43×` to **`≤ 1.12×`**).
- **CPU & Memory Efficiency (`EXPLAIN ANALYZE`):** Total summed CPU across the 24 focus queries drops from `~2.02×` CH to **`≤ 1.25×`** CH (`≥ 45 cpu-s` saved); peak RSS drops sharply on `Q4` (`≤ 450 MiB`), `Q15` (`≤ 650 MiB`), `Q16` (`≤ 1.5 GiB`), `Q18` (`≤ 2.3 GiB`), `Q32` (`≤ 2.4 GiB`), and `Q35` (`≤ 450 MiB`).
- **Zero-Cheating & Parity Verification:** Exact ClickHouse `27.1` result parity (including ties, `OFFSET`, nullable/negative values, and `HAVING` edge cases) across `1,800+` unit tests, `0_stateless`, `1,000` `fuzz_diff` seeds, `200` ClickBench mutants, `1M` Parquet, `JOIN`/`WINDOW` suites, and all three 100M identical-parts suites with zero regressions.
