# BloodHouse Phase 14 — Shared Robin Hood Hash & Universal Spill (`ORDER BY`, `DISTINCT`, `LIMIT BY`)

> **Outcome Charter** *(defines **what** Phase 14 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 10 (`MemoryTracker`), Phase 13 (unified parallel-lane pipeline & direct `BoundExpr` execution)
> **Sets Up:** Phase 15 (reuses this phase's exact Robin Hood hash table and LZ4 block spill engine for parallel Grace Hash `JOIN` and hash-set `IN (SELECT ...)`) and Phase 16 (reuses this phase's hash partitioning & columnar sort for $O(N)$ parallel `WINDOW`).
> **Frontier Note (ClickHouse 26.10–27.1):** ClickHouse 26.10 adopted Robin Hood hashing for large hash tables to cut RAM roughly in half while speeding up probes, and ClickHouse 26.12 extended disk spilling all the way to **`LIMIT BY`** (`max_bytes_before_external_limit_by`). Build one shared substrate directly on that frontier.

---

## 1. Goal

Build **one shared, memory-tracked Robin Hood / Swiss hash substrate** and **one shared universal compressed block spill engine** under `MemoryTracker`, and upgrade `ORDER BY`, `DISTINCT`, `UNION DISTINCT`, and `LIMIT BY` to fast, parallel, columnar, bounded-memory execution — eliminating every `OrderedMap<str>` and boxed-`Field` sort in those operators.

---

## 2. Focus & What We Want to Achieve

- **Universal Spill Engine & CH 26.12 Settings:**
  - One shared compressed columnar block spill substrate (reusing ClickHouse `Native` encoding + LZ4) with guaranteed cleanup on completion, error, or query cancellation (`KILL QUERY` / HTTP disconnect).
  - First-class CH 26.12/27.1 spill controls (`max_bytes_before_external_sort`, `max_bytes_before_external_distinct`, `max_bytes_before_external_limit_by`, plus `bloodhouse-local` `--max-memory-usage` / `--spill-dir`) coordinated with `MemoryTracker`.
- **Shared Typed Robin Hood / Swiss Hash Substrate:**
  - Memory-tracked typed hash tables (specialized for raw integer, string, and composite binary keys — zero stringified `OrderedMap<str>` keys!) designed cleanly from day one to power `DISTINCT`, `LIMIT BY`, Phase 15's `JOIN` / `IN (SELECT ...)`, and Phase 16's `WINDOW PARTITION BY`.
- **Parallel Columnar `ORDER BY` + External Merge-Sort Spill:**
  - Replace single-threaded boxed-`Field` heapsort with parallel columnar run-sorting and bounded-memory K-way external merge-sort spilling under `MemoryTracker` (preserving Phase 13's `TopKHeap` / `ReadInOrder` fast paths when `LIMIT` applies).
- **Spillable `DISTINCT`, `UNION DISTINCT` & Order-Preserving `LIMIT BY`:**
  - Stream in-memory fast paths with zero payload buffering (avoiding spills on duplicate-heavy `DISTINCT` inputs).
  - Spill cleanly via hash-partitioned runs under memory pressure — with **`LIMIT BY` strictly preserving global `ORDER BY` row order** across spilled partitions (CH 26.12 parity).

---

## 3. What This Sets Up for Phases 15 & 16

- **Phase 15 (`JOIN` + Subqueries)** reuses Phase 14's exact typed Robin Hood hash table (zero duplicate hashing code) and partitioned LZ4 block spill engine (for Grace Hash Join spill) inside Phase 13's parallel-lane pipeline.
- **Phase 16 (`WINDOW` + `QUALIFY`)** reuses Phase 14's typed hash partitioning and columnar sorting directly.

---

## 4. Out of Scope

- Parallel/spillable hash `JOIN`, `ASOF JOIN`, and `IN`/`EXISTS` subqueries (**Phase 15**).
- $O(N)$ parallel `WINDOW` engine & `QUALIFY` (**Phase 16**).
- `ColumnConst` and dictionary-native `LowCardinality` vectorization (**Phase 25**).

---

## 5. Done Looks Like (Outcome Gate)

- Zero legacy `OrderedMap<str>` or boxed-`Field` heapsorts remain in `ORDER BY`, `DISTINCT`, `UNION DISTINCT`, or `LIMIT BY`.
- Multi-million-row `ORDER BY` (no `LIMIT`), `DISTINCT`, `UNION DISTINCT`, and order-preserving `LIMIT BY` match ClickHouse `27.1` identically and complete under a **3 GiB `MemoryTracker` cap** with `0` OOM, `0` leaked spill files (including on cancellation), and major speedups over legacy fallbacks.
- Full local parity (`0_stateless`, fuzzers, 1M ClickBench) and 1× remote 100M `zstd_t64` ClickBench pass with zero regressions.
