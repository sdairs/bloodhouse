# BloodHouse Phase 16 — Parallel `O(N)` `WINDOW` Engine & `QUALIFY`

> **Outcome Charter** *(given its own dedicated phase for deep algorithmic focus, pairing `WINDOW` with `QUALIFY`; defines **what** Phase 16 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 12 (`bh_plan`), Phase 13 (parallel-lane pipeline & direct `BoundExpr` eval), Phase 14 (shared Robin Hood hash substrate & columnar sort engine)
> **Sets Up:** Completes **Arc 2** — 100% of relational SQL operators are now parallel, columnar, `BoundExpr`-native, memory-tracked, and free of `OrderedMap<str>` fallbacks — immediately unlocking **Phase 17** (interactive client & REPL) and **Arc 3** (ClickHouse data modeling).

---

## 1. Goal

Replace the single-threaded, string-partitioned, $O(N^2)$ window evaluator with a **parallel, columnar, $O(N)$ sliding-window execution engine** (reusing Phase 14's typed hash partitioning and columnar sort) and add first-class **`QUALIFY`** window-result filtering in `bh_plan` and `bh_exec`.

---

## 2. Focus & What We Want to Achieve

- **Typed Partitioning & Parallel Per-Partition Execution:**
  - Replace stringified `OrderedMap<str, u64>` partitioning and boxed `Field` sort keys with Phase 14's typed hash partitioning and columnar per-partition sorting.
  - Execute partitions in parallel across worker threads, respecting `MemoryTracker` and query cancellation/timeouts.
- **$O(N)$ Frame Bounds & Exact Sliding-Window Aggregates:**
  - Replace $O(N^2)$ `RANGE` linear scans with monotonic two-pointer $O(N)$ frame bounds across numeric/date/datetime keys (`ASC`/`DESC`, `NULL` peers, `PRECEDING`/`FOLLOWING`).
  - Replace $O(N^2)$ per-row slicing/re-aggregation with $O(N)$ incremental evaluators: running accumulators for `UNBOUNDED PRECEDING`, monotonic deque for `min`/`max`, and an exact associative sliding-window queue for `sum`/`count`/`avg`/`any`/`anyLast` (zero floating-point subtraction loss or `NaN`/`Inf` drift).
  - Share partition/order work across multiple window functions sharing the same `OVER (...)` specification.
- **First-Class `QUALIFY` Clause:**
  - Parse, bind (`bh_plan`), optimize, and execute `QUALIFY <pred>` directly over window outputs without requiring manual subquery wrappers.

---

## 3. What This Sets Up for Later Phases

- Finishes **Arc 2** cleanly: **zero** legacy `OrderedMap<str>` or boxed-`Field` sorting remains anywhere in `bh_exec` or `bh_agg`.
- Immediately enables **Phase 17** (interactive `bloodhouse-local` REPL & `bloodhouse-client` over a complete analytical SQL engine).

---

## 4. Out of Scope

- Higher-order lambdas (`->`), `ROLLUP`/`CUBE`/`GROUPING SETS`, and probabilistic aggregates (**Phases 26–27**).

---

## 5. Done Looks Like (Outcome Gate)

- Zero `OrderedMap<str>` remains anywhere in `packages/bh_exec/` or `packages/bh_agg/`.
- Multi-million-row partitioned `ROWS`/`RANGE` sliding windows (`sum`, `avg`, `min`, `max`, `count`, `rank`, `dense_rank`, `row_number`, `ntile`, `lag`/`lead`, `first_value`/`last_value`/`nth_value`) scale linearly $O(N)$ and match ClickHouse `27.1` identically (including `Float64`/`NULL`/`NaN` edge cases).
- `QUALIFY` works across `SELECT`, CTEs, subqueries, and `EXPLAIN`, with zero regressions across `0_stateless`, fuzzers, and 100M ClickBench.
