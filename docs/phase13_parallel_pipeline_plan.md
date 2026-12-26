# BloodHouse Phase 13 — Unified Parallel-Lane Execution Engine, Direct `BoundExpr` Eval & Universal `bh_agg`

> **Outcome Charter** *(defines **what** Phase 13 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 10 (`MemoryTracker`), Phase 11 (streaming HTTP `:8123` `StreamEvent` / `Outcome.Pull`), Phase 12 (`bh_plan` unified Analyzer + `LogicalPlan` / `PhysicalPlan` IR)
> **Sets Up:** Phase 14 (universal Robin Hood hash & spill operators plugging directly into this parallel pipeline), Phase 15 (parallel-lane streaming hash `JOIN` probe), Phase 16 (parallel $O(N)$ `WINDOW` & `QUALIFY`), Phase 19 (streaming `FINAL`), and every Arc 3 storage/modeling feature.

---

## 1. Goal

Finish killing the Dual-Engine Cliff at the execution layer by replacing `bh_exec`'s fragmented AST-driven execution paths with **one unified, parallel-lane (morsel-driven), chunk-streaming execution runtime** that executes `bh_plan.PhysicalPlan` and `BoundExpr` directly, routes **every** `GROUP BY` onto spillable `bh_agg`, and streams chunks end-to-end to HTTP `:8123` and `INSERT INTO ... SELECT`.

---

## 2. Focus & What We Want to Achieve

- **100% Universal Planning (Zero `SELECT` Bypasses):** Close the remaining `bh_plan` binder gaps (volatile runtime functions like `now()`/`today()`/`rand()`/`version()`/`currentDatabase()`/`uptime()`, `nan`/`inf`, implicit `system.one.dummy`, table functions) so every `SELECT` and `INSERT ... SELECT` executes through `bh_plan` with zero `Passthrough` escape hatches.
- **Direct `BoundExpr` Evaluation:** Evaluate typed, resolved `bh_plan.BoundExpr` directly inside the execution engine and retire the `BoundSelect → bh_ast.SelectQuery` round-trip, shrinking the monolithic `bh_exec_impl` file and eliminating per-chunk string/alias re-resolution.
- **One Parallel-Lane (Morsel-Driven) Pipeline Runtime:**
  - Execute `PhysicalPlan` as **pipelines separated by pipeline breakers**, with parallel workers stealing bounded chunks from sources (MergeTree parts/granules, `numbers()`, Parquet files, `system.*`, `UNION ALL`) through per-lane stateless transforms (`PREWHERE`, `Filter`, `Project`, `ArrayJoin`, early-stop `Limit`) into parallel-aware sinks.
  - Preserve existing ClickBench 100M fast paths (`ScalarFastCount`, `ReadInOrder`, `TopKHeap` + late materialization, parallel `bh_agg` with `MemoryTracker` hysteresis) as **native nodes of this single pipeline** — not separate engine forks.
- **100% Unified `bh_agg`:** Close remaining aggregate feature gaps (`agg(DISTINCT ...)` beyond `count`, all Phase 6/12 types, post-agg `WINDOW`/`untuple`/`LIMIT BY`) so **every** `GROUP BY` (MergeTree, CTEs, subqueries, `UNION`s, `JOIN`s, `ARRAY JOIN`, `system.*`, `file()`) executes on parallel/chunk-fed spillable `bh_agg`, and delete the legacy single-threaded `exec_aggregate` fallback completely.
- **True End-to-End Chunk Streaming:** Wire the pipeline directly into Phase 11's HTTP `:8123` chunked streaming sink (`Native`, `ArrowStream`, `TSV`, `CSV`, `JSONEachRow`, `RowBinary`) and streaming bounded-batch `INSERT INTO ... SELECT` (retiring ad-hoc `numbers()`-only streaming and full-result buffering).
- **Honest `EXPLAIN PIPELINE`:** Reflect the actual parallel-lane pipeline structure in `EXPLAIN PIPELINE`.

---

## 3. What This Sets Up for Phase 14

- **Phase 14** inherits a single, modular, `BoundExpr`-native parallel execution runtime with clean **Pipeline Breaker / Sink seams** — so parallel external `ORDER BY`, spillable `DISTINCT`/`UNION DISTINCT`, and order-preserving `LIMIT BY` plug straight in as first-class operators without touching transport, planning, or AST shims.
- **Phase 15** inherits per-lane stateless transform hooks so parallel streaming hash `JOIN` probes drop directly into the same parallel lanes.

---

## 4. Out of Scope

- External merge-sort `ORDER BY`, spillable `DISTINCT`/`LIMIT BY`, and shared Robin Hood hash table (**Phase 14**).
- Parallel/spillable hash `JOIN`, `ASOF JOIN`, and hash-set `IN`/`EXISTS` subqueries (**Phase 15**).
- Parallel $O(N)$ `WINDOW` engine & `QUALIFY` (**Phase 16**).
- `ColumnConst` and dictionary-native `LowCardinality` vectorization (**Phase 25**).

---

## 5. Done Looks Like (Outcome Gate)

- Zero `Passthrough` `SELECT` bypasses, zero `BoundSelect → AST` round-trips, and zero legacy `exec_aggregate` code paths remain.
- Every relational query executes through the single parallel-lane chunk pipeline; HTTP `:8123` streams first chunks immediately across MergeTree, `UNION ALL`, and table functions; `INSERT INTO ... SELECT` copies multi-million-row tables in bounded memory; `LIMIT` early-stops upstream scans.
- `GROUP BY` over CTEs, subqueries, `UNION`s, `JOIN`s, `ARRAY JOIN`, and `system.*` all run on spillable `bh_agg`.
- Full local parity (`0_stateless` `v1`–`v4`, fuzzers, 1M ClickBench `43/43`) and 1× remote 100M `zstd_t64` ClickBench show zero regressions in accuracy, latency, or 3 GiB spill RSS.
