# BloodHouse Phase 21 — Views, `CTAS` & Trigger-on-Insert `MATERIALIZED VIEW`

> **Outcome Charter** *(split cleanly from old Phase 17; defines **what** Phase 21 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 9 (atomic `.sql` catalog), Phase 12 (`bh_plan` binder & pushdown), Phase 13 (streaming `INSERT ... SELECT`), Phase 18 (catalog schema evolution), Phase 20 (`AggregatingMergeTree` & `-State`/`-Merge`)
> **Sets Up:** ClickHouse's signature real-time streaming rollup and transformation pattern (`raw INSERT → MATERIALIZED VIEW → AggregatingMergeTree / MergeTree`) plus composable analytical views.

---

## 1. Goal

Deliver composable logical views and real-time incremental pipelines: **`CREATE [OR REPLACE] VIEW`**, **`CREATE TABLE ... AS SELECT` (CTAS)**, and trigger-on-insert **`CREATE MATERIALIZED VIEW ... [TO target] AS SELECT ...`**.

---

## 2. Focus & What We Want to Achieve

- **Logical Views (`CREATE [OR REPLACE] VIEW`):**
  - Persist view definitions durably in the catalog (`SHOW CREATE VIEW`, `DROP VIEW`, `system.tables`).
  - Expand views inline inside `bh_plan` so predicate pushdown, projection pruning, and primary-key/partition pruning flow straight through views into underlying MergeTree scans.
- **Streaming `CREATE TABLE ... AS SELECT` (CTAS):**
  - Infer output schema from `bh_plan` when explicit columns are omitted, create the target table atomically, and stream rows via Phase 13's bounded-batch `INSERT ... SELECT` sink.
- **Trigger-on-Insert `MATERIALIZED VIEW`:**
  - Support both `TO existing_target` and managed hidden `.inner_id.<uuid>` storage (plus clean `POPULATE` or explicit honest handling).
  - Dispatch inserted batches through attached MVs into their target tables atomically per batch, supporting multi-MV fan-out and chained MV cascades cleanly without deadlocks or double-counting.

---

## 3. What This Sets Up for Later Phases

- Completes the real-time ingestion + pre-aggregation story alongside Phases 19–20, so **Phases 22–24** (lightweight mutations, `TTL`, skip indices) can focus purely on row lifecycle and non-PK indexing.

---

## 4. Out of Scope

- Refreshable materialized views (`REFRESH EVERY ...`) and distributed views.

---

## 5. Done Looks Like (Outcome Gate)

- End-to-end streaming rollup (`INSERT` into raw table → `MATERIALIZED VIEW` → `AggregatingMergeTree` → `SELECT sum(s) / sumMerge(s) / merge(s)`) matches ClickHouse `27.1` identically (including cascades and multi-MV fan-out).
- `CREATE VIEW` pushes predicates and column pruning into underlying MergeTree scans (verified via `EXPLAIN PLAN`).
- `CREATE TABLE ... AS SELECT` streams large inputs in bounded memory with zero regressions across existing gates.
