# BloodHouse Phase 15 — Parallel & Spillable Hash `JOIN` + Subqueries

> **Outcome Charter** *(re-phased from old Phase 14; defines **what** Phase 15 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 10 (`MemoryTracker`), Phase 12 (`bh_plan` binder, predicate pushdown, `USING` semantics), Phase 13 (parallel-lane pipeline & direct `BoundExpr` eval), Phase 14 (shared Robin Hood hash & universal LZ4 block spill engine)
> **Sets Up:** Real-world star-schema, multi-table analytics, and TPC-H-scale workloads without OOM or quadratic blowups, leaving Phase 16 (`WINDOW` + `QUALIFY`) as the final piece of Arc 2.
> **Frontier Note (ClickHouse 26.10–27.1):** Built directly on Phase 14's typed Robin Hood / Swiss hash table and Grace Hash Join partitioning — no legacy per-worker block cloning or string-keyed maps.

---

## 1. Goal

Replace the legacy join and subquery paths with a **parallel, streaming, memory-bounded Hash `JOIN` and subquery execution engine** built directly on Phase 13's parallel-lane pipeline and Phase 14's shared Robin Hood hash and spill substrate.

---

## 2. Focus & What We Want to Achieve

- **Single-Build Shared Typed Hash Table & Parallel Streaming Probe:**
  - Build the hash table once in parallel (partitioned build, zero full-block cloning per worker) using Phase 14's typed Robin Hood / Swiss hash substrate, and probe read-only across all parallel streaming lanes.
  - Cover full ClickHouse join semantics: `INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `LEFT/RIGHT SEMI`, `LEFT/RIGHT ANTI`, `ANY`/`ALL`, `ON`/`USING`, `join_use_nulls = 0|1`, residual non-equi filters, and `IS [NOT] DISTINCT FROM`.
- **Grace Hash Join Spill Under `MemoryTracker`:**
  - When the build side exceeds memory budget, reuse Phase 14's partitioned LZ4 block spill engine to partition both build and probe streams into disk-backed buckets and join bucket-by-bucket within the cap (with guaranteed spill cleanup on completion or cancellation).
- **Planner Join Optimizations & `ASOF JOIN`:**
  - Cardinality-aware build-side selection (smaller side on build when semantics permit, using table/part stats) and basic left-deep multi-way join ordering in `bh_plan`.
  - Sorted-key nearest-match `ASOF JOIN` (`>=`, `<=`, `>`, `<`).
- **Fast Subqueries (`IN` & `EXISTS`):**
  - Replace linear-scan `IN (SELECT ...)` with spillable typed hash-set evaluation (reusing Phase 14's hash substrate) and semi-join lowering where profitable.
  - Implement `EXISTS (SELECT ...)` and `NOT EXISTS` (including common correlated patterns).
- **Delete Legacy Join `OrderedMap`:** Retire the old `OrderedMap<str>` join code completely.

---

## 3. What This Sets Up for Phase 16

- Completes parallel multi-table joins and subqueries, so **Phase 16** (`WINDOW` + `QUALIFY`) finishes Arc 2's relational execution core with zero `OrderedMap<str>` operators anywhere in `bh_exec`.

---

## 4. Out of Scope

- Distributed / `GLOBAL` remote joins (single-node engine).
- `WINDOW` & `QUALIFY` (**Phase 16**), `MATERIALIZED VIEW` triggers (**Phase 21**), and dictionary-native `LowCardinality` join probes (**Phase 25**).

---

## 5. Done Looks Like (Outcome Gate)

- Zero `OrderedMap<str>` or per-worker full-table cloning remains in `bh_exec_join`.
- Multi-million-row star-schema / TPC-H-style joins run cleanly under a **3 GiB `MemoryTracker` cap** with `0` OOM, `0` leaked spill files, exact ClickHouse `27.1` parity, and order-of-magnitude speedups over legacy joins.
- `IN (SELECT ...)` scales linearly $O(N + M)$, `EXISTS` / `ASOF JOIN` pass ClickHouse `27.1` parity, and all `0_stateless`, fuzzer, and 100M ClickBench regression gates pass cleanly.
