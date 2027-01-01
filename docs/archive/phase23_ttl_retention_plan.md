# BloodHouse Phase 23 — Automated Data Retention (`TTL ... DELETE` & Partition Fast Drop)

> **Outcome Charter** *(split cleanly from Phase 22 lightweight mutations; defines **what** Phase 23 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 9 (atomic catalog & partition drop), Phase 18 (column expressions & `DEFAULT` fallbacks), Phase 22 (lightweight `UPDATE` hooks)
> **Sets Up:** Automated single-node data retention (table and column expiry) with instant whole-partition eviction and full ClickHouse `26.12`/`27.1` TTL safety semantics.

---

## 1. Goal

Replace Phase 12's honest `Code: 48` error for `TTL` with durable **table-level and column-level `TTL <expr> DELETE`**, including whole-partition fast drop via partition `minmax` metadata and merge-time row/column expiry.

---

## 2. Focus & What We Want to Achieve

- **Durable `TTL` Metadata & CH 26.12 Validation:**
  - Persist table-level and column-level `TTL` expressions in the catalog (`SHOW CREATE TABLE`, `DESCRIBE`, `system.columns.ttl_expression`, `ALTER TABLE MODIFY/REMOVE TTL`).
  - Enforce ClickHouse 26.12 safety rules: reject `TTL` on `ALIAS`/`EPHEMERAL` columns at `CREATE`/`ALTER` time, and reject unsafe lightweight `UPDATE` on columns referenced by `TTL` expressions.
- **Whole-Partition Fast Drop:**
  - Drop entire expired partitions instantly without reading data when partition `minmax` proves 100% expiry.
- **Merge-Time Row & Column Expiry + `OPTIMIZE` / `MATERIALIZE TTL`:**
  - Drop expired rows on table `TTL` and reset expired column values to their `DEFAULT` / zero values on column `TTL` during merges and `ALTER TABLE MATERIALIZE TTL`.

---

## 3. What This Sets Up for Later Phases

- Completes the operational data lifecycle (mutations + retention) cleanly before **Phase 24** adds secondary data-skipping indices.

---

## 4. Out of Scope

- `TTL ... TO VOLUME` / multi-disk tiering and `TTL ... RECOMPRESS` / `GROUP BY` (optional follow-ups).

---

## 5. Done Looks Like (Outcome Gate)

- Fully expired partitions drop instantly via `minmax` without rewriting part bytes; partially expired parts drop expired rows (table TTL) or reset expired columns to defaults (column TTL) cleanly on merge and `MATERIALIZE TTL`.
- CH 26.12 validation rules match ClickHouse `27.1`, and concurrent `INSERT` / `TTL` / merge stress passes with `0` races and `CHECK TABLE = 1`.
