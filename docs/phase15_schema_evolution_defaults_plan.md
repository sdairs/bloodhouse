# BloodHouse Phase 15 Plan — Schema Evolution (`ALTER TABLE`) & Column Expressions

> **Phase Scope & High-Level Charter** *(expand to wave-level briefs when kicking off the Phase 15 swarm)*
> **Depends On:** Phase 9 (`bh_catalog` atomic `.sql` persistence), Phase 12 (`bh_plan` binder & honesty pass)
> **Unblocks:** Phase 16 (persisted engine args), Phase 17 (`CREATE MATERIALIZED VIEW` / `AggregatingMergeTree`), Phase 18 (`TTL` & schema-backed lightweight deletes/updates), Phase 19 (`ALTER TABLE ADD/DROP INDEX`)
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates + bidirectional ClickHouse 27.1 `ATTACH PART` + `CHECK TABLE = 1` on schema-evolved parts + `0_stateless` DDL/default parity tests.

---

## 1. Phase Goal & Tight Scope

Give BloodHouse real, durable, ClickHouse-compatible schema lifecycle semantics: **column expression kinds** (`DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL`), **metadata-instant `ALTER TABLE` schema evolution** with lazy read-time reconciliation across older parts, **separate `PRIMARY KEY` from `ORDER BY`**, and **persisted table engine arguments** in `bh_catalog`.

**Out of scope:** `TTL` evaluation (Phase 18), `ALTER TABLE ... DELETE/UPDATE` (Phase 18), secondary index DDL (Phase 19).

---

## 2. Grounded Codebase Touchpoints & Key Design

Current gaps uncovered in audit:
- `bh_storage.ColumnDef` (`packages/bh_storage/bh_storage.blood:23-27`) stores only `{ name, dtype, codec }`.
- `bh_ast.blood:4190-4198` previously skipped `DEFAULT`/`MATERIALIZED`/`ALIAS`/`EPHEMERAL` while emitting ordinary physical columns, corrupting semantics (and Phase 12 makes them explicit errors until implemented here).
- `bh_ast.blood:4210-4212` discards engine arguments `(...)`; `bh_ast.blood:4235-4237` collapses `PRIMARY KEY` into `ORDER BY`.
- `reader.blood` / `cache.blood` assume every part's `columns.txt` contains every requested column with the exact current type.

Target design:
- **Column Expression Semantics:** Extend `ColumnDef` & `bh_catalog` `.sql` serialization with `default_kind` (`Default | Materialized | Alias | Ephemeral`), `default_expr`, and `comment`.
  - Evaluate `DEFAULT` when omitted on `INSERT` (and as fallback on read for older parts).
  - Compute `MATERIALIZED` on `INSERT` and persist in parts.
  - Compute `ALIAS` purely at query time via `bh_plan` (never written to disk).
  - Evaluate `EPHEMERAL` only for `DEFAULT`/`MATERIALIZED` expressions on `INSERT` (never stored or returned by `SELECT *`).
- **Metadata-Instant `ALTER TABLE` & Read-Time Reconciliation:**
  - `ADD COLUMN [IF NOT EXISTS] col T [default] [AFTER c | FIRST]`, `DROP COLUMN [IF EXISTS] col`, `MODIFY COLUMN col T [default] [CODEC(...)]`, `RENAME COLUMN a TO b`, `CLEAR COLUMN col [IN PARTITION p]`, `COMMENT COLUMN`.
  - Atomic catalog swap via `bh_catalog` (`write_durable` + `sync_dir`).
  - Older parts missing newly-added columns fill default expression/zero at read time without rewriting existing parts; modified columns coerce lazily on read; merges materialize the new schema naturally.
  - Enforce ClickHouse safety checks (reject dropping/modifying key columns when unsafe).
- **Separate `PRIMARY KEY` vs `ORDER BY` & Persisted Engine Args:**
  - Persist `primary_key` (must be a prefix of `order_by`) and `engine_args` in `TableSpec` and `bh_catalog` `.sql` round-trip.

---

## 3. Recommended Single-Job Subagent Waves

1. **Wave 15A — Catalog & Spec Extensions:** `default_kind`/`default_expr`/`comment`, separate `primary_key`, persisted `engine_args`, round-trip `SHOW CREATE TABLE` & `DESCRIBE`.
2. **Wave 15B — `INSERT` & Query-Time Column Expressions:** `DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL` across `bh_plan`, `INSERT`, and `SELECT *` expansion.
3. **Wave 15C — Read-Time Part Schema Reconciliation:** Missing-column default fill & safe type-conversion reader wrapper in `bh_mergetree/reader.blood` + merge materialization.
4. **Wave 15D — `ALTER TABLE` DDL Commands & Interop Gate:** `ADD`, `DROP`, `MODIFY`, `RENAME`, `CLEAR`, `COMMENT` + bidirectional CH 27.1 `ATTACH PART` tests.

---

## 4. Acceptance Criteria & Proof Gate

- `DEFAULT`, `MATERIALIZED`, `ALIAS`, and `EPHEMERAL` match ClickHouse 27.1 on `INSERT`, `SELECT`, `SELECT *`, `DESCRIBE`, and `SHOW CREATE TABLE`.
- `ALTER TABLE ADD/DROP/MODIFY/RENAME/CLEAR COLUMN` succeed instantly without rewriting existing parts; reading old + new parts together and running `OPTIMIZE FINAL` produces exact results and `CHECK TABLE = 1`.
- Separate `PRIMARY KEY (a) ORDER BY (a, b)` stores shorter `primary.cidx` matching ClickHouse 27.1.
