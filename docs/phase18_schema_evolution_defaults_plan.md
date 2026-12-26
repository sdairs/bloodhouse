# BloodHouse Phase 18 — Schema Evolution (`ALTER TABLE`) & Column Expressions

> **Outcome Charter** *(re-phased from old Phase 15; defines **what** Phase 18 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 9 (atomic `.sql` catalog persistence), Phase 12 (`bh_plan` binder & strict honesty), Phase 13 (direct `BoundExpr` execution)
> **Sets Up:** The catalog, expression, and read-time schema reconciliation foundation required by every remaining Arc 3 phase — persisted engine args (Phases 19–20), `MATERIALIZED VIEW` / `DEFAULT` semantics (Phase 21), mutations & `TTL` (Phases 22–23), `ALTER TABLE ADD/DROP INDEX` (Phase 24), and `JSON` lazy type hints (Phase 28).

---

## 1. Goal

Deliver real, durable, ClickHouse-compatible schema lifecycle semantics: **column expression kinds** (`DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL`), **metadata-instant `ALTER TABLE` schema evolution** with lazy read-time reconciliation across older parts, **separate `PRIMARY KEY` from `ORDER BY`**, and **persisted engine arguments** in the catalog.

---

## 2. Focus & What We Want to Achieve

- **Full Column Expression Semantics:**
  - Replace Phase 12's honest `Code: 48` errors with real `DEFAULT` (evaluated on omitted `INSERT` and as read fallback for older parts), `MATERIALIZED` (computed on `INSERT` and persisted), `ALIAS` (computed at query time via `bh_plan`, never stored), and `EPHEMERAL` (available to `DEFAULT`/`MATERIALIZED` on `INSERT`, never stored or emitted by `SELECT *`).
  - Surface accurate metadata in `SHOW CREATE TABLE`, `DESCRIBE TABLE`, and `system.columns`.
- **Metadata-Instant `ALTER TABLE` & Lazy Read-Time Reconciliation:**
  - Support `ADD COLUMN`, `DROP COLUMN`, `MODIFY COLUMN`, `RENAME COLUMN`, `CLEAR COLUMN [IN PARTITION ...]`, and `COMMENT COLUMN` with atomic catalog durability and ClickHouse safety checks on key columns.
  - Reconcile schema differences lazily on read (filling defaults for missing columns, coercing modified types without rewriting old parts) and materialize the current schema naturally during background merges.
- **Separate `PRIMARY KEY` & Persisted Engine Arguments:**
  - Support `PRIMARY KEY` distinct from `ORDER BY` (prefix validation, shorter `primary.cidx` matching ClickHouse `27.1`).
  - Persist arbitrary table engine arguments cleanly through catalog `.sql` round-trips.

---

## 3. What This Sets Up for Phase 19

- **Phase 19** (`ReplacingMergeTree` & `SummingMergeTree`) immediately uses persisted engine arguments in the catalog.
- **Phases 22–24** (mutations, `TTL`, skip indices) reuse the atomic `ALTER TABLE` framework and read-time part reconciliation hooks.

---

## 4. Out of Scope

- Lightweight `DELETE`/`UPDATE` (**Phase 22**), `TTL` evaluation (**Phase 23**), and secondary index DDL (**Phase 24**).

---

## 5. Done Looks Like (Outcome Gate)

- `DEFAULT`, `MATERIALIZED`, `ALIAS`, and `EPHEMERAL` match ClickHouse `27.1` across `INSERT`, `SELECT`, `SELECT *`, `DESCRIBE`, and `SHOW CREATE TABLE`.
- `ALTER TABLE` column operations complete instantaneously without rewriting existing parts; reading mixed old/new parts and merging via `OPTIMIZE FINAL` produces exact results and bidirectional ClickHouse `27.1` `ATTACH PART` + `CHECK TABLE = 1`.
- Separate `PRIMARY KEY` vs `ORDER BY` writes ClickHouse-identical `primary.cidx`.
