# BloodHouse Phase 20 — `AggregateFunction`, `-State`/`-Merge`, Implicit Merge & `AggregatingMergeTree`

> **Outcome Charter** *(split cleanly from old Phase 17; defines **what** Phase 20 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 12 (`bh_plan`), Phase 13 & 16.9 (unified `bh_agg`, decoupled `(KeyMap, StateBuffer)` + `ChunkedArena` row-state foundation & parallel pipeline), Phase 18 (persisted engine args), Phase 19 (specialized vertical merge & streaming `FINAL` framework)
> **Sets Up:** Phase 21 (enables ClickHouse's killer `raw INSERT → MATERIALIZED VIEW → AggregatingMergeTree` rollup workflow) and Phase 27 (extensible aggregate-state registry so probabilistic/statistical aggregates automatically inherit `-State`/`-Merge`/implicit merge).
> **Frontier Note (ClickHouse 26.12 / 27.1):** ClickHouse 26.12 enabled **implicit `-Merge` of aggregate function states** by default (`sum(state)` acts as `sumMerge(state)`, alongside generic `merge(state)`). Build directly on this frontier.

---

## 1. Goal

Implement ClickHouse's incremental pre-aggregation type and storage foundation: **`AggregateFunction(fn, T...)`** and **`SimpleAggregateFunction(fn, T...)`** with binary ClickHouse `27.1` MergeTree compatibility, **`-State`/`-Merge`/`merge(state)`** combinators + **CH 26.12 implicit `-Merge`**, and the **`AggregatingMergeTree`** engine (merge-time & `FINAL` state combination).

---

## 2. Focus & What We Want to Achieve

- **Binary `AggregateFunction` & `SimpleAggregateFunction` Types:**
  - First-class type representation and exact ClickHouse `27.1` on-disk binary serialization for core aggregate states (`count`, `sum`, `avg`, `min`, `max`, `uniqExact`, `quantile*`, `argMin`/`argMax`, `groupArray`/`groupUniqArray`), plus plain-value `SimpleAggregateFunction`.
  - Clean, extensible aggregate-state registry in `bh_agg` so later aggregates (`uniq` HLL, `uniqCombined`, `topK`, `stddev*` in Phase 27) automatically gain binary state persistence and combinators.
- **`-State`, `-Merge`, `merge(state)` & CH 26.12 Implicit Merge:**
  - Support `-State` emission, explicit `-Merge`, generic `merge(state)` (inferring function/params from the column type), and CH 26.12 implicit merge (`sum(state)` controlled by `implicit_merge_of_aggregate_function_states`).
- **`AggregatingMergeTree` + `FINAL`:**
  - Plug aggregate-state combining directly into Phase 19's vertical merge and streaming `FINAL` K-way merge framework.

---

## 3. What This Sets Up for Phase 21

- **Phase 21 (Views, `CTAS` & `MATERIALIZED VIEW`)** immediately pairs trigger-on-insert materialized views with `AggregatingMergeTree` to prove ClickHouse's end-to-end streaming rollup architecture.
- **Phase 27** plugs probabilistic/statistical aggregates and `-Array`/`-ForEach`/`-OrNull`/`-OrDefault` into the combinator registry built here.

---

## 4. Out of Scope

- `CREATE VIEW`, `CREATE MATERIALIZED VIEW`, and `CREATE TABLE ... AS SELECT` (**Phase 21**).
- Probabilistic aggregates (`uniq` HLL, `topK`) and `-Array`/`-ForEach`/`-OrNull`/`-OrDefault` combinators (**Phase 27**).

---

## 5. Done Looks Like (Outcome Gate)

- Bidirectional ClickHouse `27.1` `ATTACH PART` + `CHECK TABLE = 1` passes on `AggregateFunction` and `SimpleAggregateFunction` parts.
- `-State`, `-Merge`, `merge(state)`, and CH 26.12 implicit `-Merge` (`sum(state)`) match ClickHouse `27.1` identically before merge (`FINAL`) and after `OPTIMIZE FINAL`.
- Zero regressions across all local and 100M gates.
