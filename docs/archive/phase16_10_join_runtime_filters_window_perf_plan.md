# BloodHouse Phase 16.10 — Morsel-Parallel `JOIN`, Runtime Join Filters & `WINDOW`/Relational Operator Perf

> **Outcome Charter** *(Pre-Phase-17 foundational pass #5; defines **what** Phase 16.10 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phases 16.6–16.9 complete (`EXPLAIN ANALYZE`, multi-step `PREWHERE`, `Block.concat_many`, overhauled spill engine)
> **Sets Up:** ClickHouse-beating star-schema `JOIN`, `WINDOW`, and relational-operator performance right before **Phase 17** (CLI/REPL) and **Arc 3–4**.

---

## 1. Goal

Eliminate quadratic sorting, excessive memory amplification, thread-pool synchronization overhead, and missing runtime filter pushdown across `WINDOW`, `JOIN`, `Sort`, `Distinct`, and `LIMIT BY` — bringing multi-million-row `JOIN` and `WINDOW` benchmarks to parity with or faster than ClickHouse `27.1`.

---

## 2. Focus & What We Want to Achieve

- **`WINDOW` Engine Performance & Memory Hygiene (`bh_exec`):**
  - Fix partition-local key extraction in columnar sorting (pack keys only for the partition's row indices in `bh_exec_sort_core` instead of scanning all `N` rows per partition, eliminating the $O(P \times N)$ quadratic bottleneck and transient RSS), add an already-sorted monotonicity fast path, and use radix sorting for large numeric partitions.
  - Deduplicate shared argument evaluations (reusing borrowed column refs / `EvalCol` instead of per-call full-column clones), per-partition `take_indices`, and frame-bound computations across calls sharing a `WINDOW` spec; move instead of cloning base/window columns during assembly (`append_block_columns`) and stop cloning `orig_rows` per column; parallelize window output assembly and fuse per-partition `QUALIFY` / outer `Aggregate` directly above `Window` where applicable to slash peak RSS.
  - Add PK-order partition streaming (`ReadInOrder` for `Window`) when `PARTITION BY` matches a MergeTree primary-key prefix.
- **Morsel-Parallel `JOIN`, Perfect Hashing & Parallel Grace Spill (`bh_exec`):**
  - Execute `Scan -> Join -> Agg` end-to-end across parallel scan lanes (mirroring `exec_parallel_scan_to_agg`) sharing frozen build tables and thread-local aggregators — eliminating coordinator channel hops, per-chunk thread-pool barriers, `Block.slice_rows` copies, triple probe-key clones, per-chunk full build-column clones in `htj_materialize_chunk`, and single-threaded post-join aggregation.
  - Add dense-integer **Perfect Hash Arrays** (`Vec<u32>` direct indexing for tight integer build key ranges), compact inline `(key, slot)` Robin Hood tables, single-pass sharded probe lookups (removing 16-bucket scatter/gather + `take_indices` double-hashing), and inlined pre-reserved output builders; upgrade `RobinHoodKeyTable` (`bh_exec_hashtable`) from its `80%` load factor / contiguous `Vec<u8>` arena to `50%` load + Phase 16.9's `ChunkedArena` (benefiting `JOIN`, `DISTINCT`, `LIMIT BY`, and `WINDOW PARTITION BY`).
  - Parallelize 32-partition Grace Hash Join replay across worker threads on top of Phase 16.9's buffered open-FD `SpillBlockWriter`/`Reader` and raw spill frames.
- **Runtime Join Filter Pushdown (`bh_plan`, `bh_exec`):**
  - Wire end-to-end runtime filters onto the existing Phase 16.7 `PrewhereStageKind.RuntimeFilter` / `runtime_filter_id` IR and `EXPLAIN` hooks: build compact filters from selective `INNER`/`RIGHT`/`SEMI` join build sides (exact bitset for dense integer ranges, or blocked Bloom filter + `[min, max]`) and push them down into probe MergeTree scan `PREWHERE` / late materialization (reusing Phase 16.7's multi-step `PREWHERE` and dead-mark skipping).
- **`Sort`, `Distinct` & `LIMIT BY` Zero-Copy Polish (`bh_exec`):**
  - Borrow key columns without cloning across `Sort`, `Distinct`, and `LIMIT BY`; add zero-copy pass-through when all rows survive `Distinct`/`LIMIT BY`; remove `Field` boxing from `ReadInOrder` multi-part merge, late-mat/streaming Top-K scan workers (`bh_exec_scan_node`), and `ARRAY JOIN` (`bh_exec_window`).

---

## 3. What This Sets Up for Phase 17 & Arc 3–4

- Completes the pre-Phase-17 foundational performance series so **Phase 17 (CLI/REPL)** and **Arc 3–4** launch on a verified, self-diagnosing, ClickHouse-class analytical engine across scans, aggregations, joins, windows, and spills.

---

## 4. Out of Scope

- Interactive CLI/REPL (**Phase 17**) and Arc 3–4 storage/DDL/SQL features (**Phases 18–28**).
- Full `ColumnConst` propagation and dictionary-native `LowCardinality` (**Phase 25**); PGO remains parked.

---

## 5. Done Looks Like (Outcome Gate)

- 2M-row sliding `WINDOW` benchmarks (`oracle/phase16_parity_bench.py`) drop from post-16.9 baselines (`rows` `248.8 ms / 1,094 MiB`, `range` `142.6 ms / 650 MiB`, `float` `209.2 ms / 655 MiB`) to **`≤ 75 ms`** (`rows`) / **`≤ 65 ms`** (`range`, `float`) and **`< 350 MiB` RSS** — beating ClickHouse `27.1` (`81.0 ms / 528 MiB`, `72.1 ms / 323 MiB`, `70.8 ms / 339 MiB`) with exact checksum parity and linear $O(N)$ scaling.
- 2M-row `star4_join` (`oracle/phase15_parity_bench.py`) beats ClickHouse `27.1` (`92.2 ms → ≤ 42 ms` vs. CH `49.2 ms`, keeping `star3_join` ahead of CH `54.0 ms`), Runtime Join Filter pushdown visibly reduces probe rows/columns read in `EXPLAIN ANALYZE` across `star4_join` and a dedicated high-selectivity (`1%–5%`) star-schema filter check, and 4 MiB forced Grace Hash Join spill drops from post-16.9 `90.8 ms` (already down from `150 ms`) to **`≤ 50 ms`** (`0` leaked spill files).
- Full post-16.10 3-run 100M ClickBench (`zstd_t64` In-Mem `≤ 8.86 s` + 3 GiB Spill `≤ 11.31 s` + `lz4` `≤ 6.86 s`) + `JOIN` + Runtime Join Filter + `WINDOW` scoreboard report recorded, with zero regressions across all local and 100M gates.
