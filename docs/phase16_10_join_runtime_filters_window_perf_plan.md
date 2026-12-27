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
  - Fix partition-local key extraction in columnar sorting (pack keys only for the partition's row indices instead of scanning all `N` rows per partition, eliminating the $O(P \times N)$ quadratic bottleneck and transient RSS), add an already-sorted monotonicity fast path, and use radix sorting for large numeric partitions.
  - Deduplicate shared argument evaluations and frame-bound computations across calls sharing a `WINDOW` spec; move instead of cloning base/window columns during assembly; parallelize window output assembly and fuse per-partition `QUALIFY` / outer `Aggregate` directly above `Window` where applicable to slash peak RSS.
  - Add PK-order partition streaming (`ReadInOrder` for `Window`) when `PARTITION BY` matches a MergeTree primary-key prefix.
- **Morsel-Parallel `JOIN`, Perfect Hashing & Parallel Grace Spill (`bh_exec`):**
  - Execute `Scan -> Join -> Agg` end-to-end across parallel scan lanes sharing frozen build tables and thread-local aggregators — eliminating coordinator channel hops, per-chunk thread-pool barriers, slice copies, build-column clones during materialization, and single-threaded post-join aggregation.
  - Add dense-integer **Perfect Hash Arrays** (`Vec<u32>` direct indexing for tight integer build key ranges), compact inline `(key, slot)` Robin Hood tables, single-pass sharded probe lookups (removing 16-bucket scatter/gather double-hashing), and inlined pre-reserved output builders.
  - Parallelize 32-partition Grace Hash Join replay across worker threads on top of Phase 16.9's fast spill reader/writer.
- **Runtime Join Filter Pushdown (`bh_plan`, `bh_exec`):**
  - Build compact runtime filters from selective `INNER`/`RIGHT`/`SEMI` join build sides (exact bitset for dense integer ranges, or blocked Bloom filter + `[min, max]`) and push them down into probe MergeTree scan `PREWHERE` / late materialization (reusing Phase 16.7's multi-step `PREWHERE` and dead-mark skipping).
- **`Sort`, `Distinct` & `LIMIT BY` Zero-Copy Polish (`bh_exec`):**
  - Borrow key columns without cloning across `Sort`, `Distinct`, and `LIMIT BY`; add zero-copy pass-through when all rows survive `Distinct`/`LIMIT BY`; remove `Field` boxing from `ReadInOrder` multi-part merge and `ARRAY JOIN`.

---

## 3. What This Sets Up for Phase 17 & Arc 3–4

- Completes the pre-Phase-17 foundational performance series so **Phase 17 (CLI/REPL)** and **Arc 3–4** launch on a verified, self-diagnosing, ClickHouse-class analytical engine across scans, aggregations, joins, windows, and spills.

---

## 4. Out of Scope

- Interactive CLI/REPL (**Phase 17**) and Arc 3–4 storage/DDL/SQL features (**Phases 18–28**).
- Full `ColumnConst` propagation and dictionary-native `LowCardinality` (**Phase 25**); PGO remains parked.

---

## 5. Done Looks Like (Outcome Gate)

- 2M-row sliding `WINDOW` benchmarks (`rows`, `range`, `float`) drop from `276–307 ms / 648–1,105 MiB` to **`≤ 90 ms`** and **`< 350 MiB` RSS** (matching or beating ClickHouse `27.1`'s `80–93 ms / 317–524 MiB`) with exact checksum parity and linear $O(N)$ scaling.
- 2M-row `star4_join` beats ClickHouse `27.1` (`90 ms → ≤ 50 ms` vs. CH `57 ms`), Runtime Join Filter pushdown visibly reduces probe rows/columns read in `EXPLAIN ANALYZE`, and 4 MiB forced Grace Hash Join spill drops from `150 ms` to **`≤ 65 ms`** (`0` leaked spill files).
- Full post-16.10 3-run 100M ClickBench (`zstd_t64` In-Mem + 3 GiB Spill + `lz4`) + `JOIN` + `WINDOW` scoreboard report recorded, with zero regressions across all local and 100M gates.
