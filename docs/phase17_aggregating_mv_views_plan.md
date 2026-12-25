# BloodHouse Phase 17 Plan — `AggregateFunction`, `-State`/`-Merge`, `AggregatingMergeTree` & Views / MVs

> **Phase Scope & High-Level Charter** *(expand to wave-level briefs when kicking off the Phase 17 swarm)*
> **Depends On:** Phase 12 (`bh_plan`), Phase 13 (streaming pipeline), Phase 15 (`bh_catalog` engine args & column expressions), Phase 16 (`FINAL` infrastructure)
> **Unblocks:** ClickHouse's killer real-time streaming rollup pattern: raw `INSERT` → `MATERIALIZED VIEW` → `AggregatingMergeTree` → sub-second dashboard queries.
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates + bidirectional ClickHouse 27.1 `ATTACH PART` on `AggregateFunction` / `SimpleAggregateFunction` parts + end-to-end streaming MV rollup parity tests.
> **Frontier Note:** ClickHouse 26.12 enabled **implicit `-Merge` of aggregate function states** by default (`sum(state)` acts as `sumMerge(state)`, plus generic `merge(state)`). Adopt that frontier directly alongside explicit `-State`/`-Merge`.

---

## 1. Phase Goal & Tight Scope

Deliver ClickHouse's signature incremental pre-aggregation stack:
1. **`AggregateFunction(fn, T...)` & `SimpleAggregateFunction(fn, T...)`** types with binary ClickHouse 27.1 MergeTree storage compatibility.
2. **`-State` / `-Merge` / `merge(state)`** combinators + **CH 26.12 implicit `-Merge`** (`sum(state)`).
3. **`AggregatingMergeTree`** engine (merge-time state merging + `FINAL`).
4. **`CREATE VIEW`**, **`CREATE MATERIALIZED VIEW ... [TO target] AS SELECT ...`** (trigger-on-insert pipelines), and **`CREATE TABLE ... AS SELECT` (CTAS)**.

**Out of scope:** Refreshable materialized views (`REFRESH EVERY ...`), distributed views, `-Array`/`-ForEach` combinators (Phase 21).

---

## 2. Grounded Technical Design

- **Binary State Types (`packages/bh_types`, `packages/bh_agg`, `packages/bh_mergetree`):**
  - Core `AggregateFunction` states first: `count`, `sum`, `avg`, `min`, `max`, `uniqExact`, `quantile*`, `argMin`/`argMax`, `groupArray`/`groupUniqArray`.
  - Match ClickHouse 27.1's exact on-disk binary serialization in MergeTree parts (plus `Native` / `Arrow` fallback or binary interop).
  - `SimpleAggregateFunction(sum|min|max|any|anyLast|groupArrayArray|..., T)` stores plain values of `T` and merges with the declared op.
- **Combinators & CH 26.12 Implicit Merge (`packages/bh_plan`, `packages/bh_agg`):**
  - `-State` emits `AggregateFunction(...)` column values; `-Merge` merges state values; generic `merge(state)` infers function/params from the argument's `AggregateFunction` type.
  - Implicit merge: when an aggregate function receives a matching `AggregateFunction` state column, automatically lower to `-Merge` (CH 26.12 default semantics; respect `implicit_merge_of_aggregate_function_states = 0|1`).
- **Views, Materialized Views & CTAS (`packages/bh_catalog`, `packages/bh_exec`):**
  - `CREATE [OR REPLACE] VIEW v AS SELECT ...`: persisted in `bh_catalog`, expanded inline by `bh_plan` (so predicate/projection pushdown works straight through views!).
  - `CREATE MATERIALIZED VIEW mv [TO target] [ENGINE = ...] [ORDER BY ...] AS SELECT ...`: supports both explicit `TO target` and managed hidden `.inner_id.<uuid>` storage; attached to the source table's `INSERT` path so inserted blocks trigger the MV `SELECT` and insert resulting rows atomically per batch into `target` (respecting cascades cleanly).
  - `CREATE TABLE t [ENGINE = ...] [ORDER BY ...] AS SELECT ...`: infers schema from `bh_plan` and streams inserted rows.

---

## 3. Recommended Single-Job Subagent Waves

1. **Wave 17A — `AggregateFunction` & `SimpleAggregateFunction` Types + Binary Serialization:** Type AST/representation, CH 27.1 binary serialize/deserialize, MergeTree part interop.
2. **Wave 17B — `-State`, `-Merge`, `merge(state)` & CH 26.12 Implicit Merge:** Combinator lowering in `bh_plan` & `bh_agg`.
3. **Wave 17C — `AggregatingMergeTree` + `FINAL`:** Merge-time state combination & query-time `FINAL`.
4. **Wave 17D — `CREATE VIEW` & `CREATE TABLE ... AS SELECT`:** Catalog persistence, inline `bh_plan` expansion, streaming CTAS.
5. **Wave 17E — Trigger-on-Insert `MATERIALIZED VIEW` & CH 27.1 Interop Gate:** `TO target` + inner tables, multi-MV insert dispatch, end-to-end raw → MV → `AggregatingMergeTree` parity tests.

---

## 4. Acceptance Criteria & Proof Gate

- `INSERT` into raw `events` automatically populates downstream `MATERIALIZED VIEW` into `AggregatingMergeTree`; querying with `sum(s)`, `sumMerge(s)`, and `merge(s)` matches ClickHouse 27.1 identically.
- Bidirectional `ATTACH PART` + `CHECK TABLE = 1` passes with ClickHouse 27.1 on `AggregateFunction` and `SimpleAggregateFunction` parts.
- `CREATE VIEW` predicates/projections push cleanly into underlying MergeTree scans (verified via `EXPLAIN PLAN`).
