# BloodHouse Phase 22 — Lightweight `DELETE`, Patch-Part `UPDATE` & `system.mutations`

> **Outcome Charter** *(split cleanly from `TTL` so row mutations and patch-part concurrency get undivided focus; defines **what** Phase 22 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 9 (5-component mutated part names, durable catalog, safe merges), Phase 16.7 (multi-step granule `PREWHERE` & filtered decode), Phase 18 (catalog column expressions & read-time part reconciliation)
> **Sets Up:** Fast GDPR/operational row deletes and point updates without full-part rewrites, plus **delete-aware and patch-aware merge hooks** consumed by Phase 23 (`TTL`) and Phase 24 (secondary skip indices).
> **Frontier Note (ClickHouse 26.x / 27.1):** Skip heavy rewrite-everything `ALTER TABLE ... DELETE/UPDATE` as the primary path. Adopt ClickHouse 26.x's modern architecture: **Lightweight `DELETE` (`_row_exists`)** + **Patch-Part Lightweight `UPDATE` (`_block_number`, `_block_offset`)** materialized lazily on read and compacted on merge.

---

## 1. Goal

Deliver fast, crash-safe single-node row mutations without full-part rewrites: **Lightweight `DELETE`**, **Patch-Part Lightweight `UPDATE`**, and **`system.mutations`** observability.

---

## 2. Focus & What We Want to Achieve

- **Virtual System Columns (`_part`, `_block_number`, `_block_offset`, `_row_exists`):**
  - Zero-overhead storage and scan support when absent in unmodified parts, enforcing ClickHouse 26.12 immutability rules for block-number/offset table settings.
- **Lightweight `DELETE FROM t WHERE <pred>`:**
  - Write compact `_row_exists` delete masks atomically with incremented 5-component mutated part versions, filter deleted rows automatically at scan time (fast-path skipped on clean parts), and physically drop deleted rows during merges.
- **Patch-Part Lightweight `UPDATE t SET ... WHERE <pred>`:**
  - Write compact patch parts containing only row coordinates and changed columns, overlay multiple active patches in exact precedence order at granule read time, compact updates into base parts during background merges, and survive restarts cleanly.
- **Mutation Observability (`system.mutations`):**
  - Track mutation status, command, and `affected_rows` (CH 26.12 parity).

---

## 3. What This Sets Up for Phases 23 & 24

- **Phase 23 (`TTL`)** enforces CH 26.12 safety rules against unsafe lightweight updates to `TTL`-dependency columns.
- **Phase 24 (Secondary Skip Indices)** plugs straight into the delete-aware and patch-aware merge hooks built here so skip indices remain accurate across deletes and updates.

---

## 4. Out of Scope

- Table and column `TTL ... DELETE` (**Phase 23**).
- Heavy legacy rewrite-everything `ALTER TABLE ... DELETE/UPDATE` mutations.

---

## 5. Done Looks Like (Outcome Gate)

- Selective `DELETE` and `UPDATE` on multi-million-row tables complete without rewriting unmodified columns; changes are immediately visible, survive restarts, and compact cleanly on merge.
- Bidirectional ClickHouse `27.1` `ATTACH PART` + `CHECK TABLE = 1` passes on `_row_exists` parts.
- Concurrent `INSERT` / `DELETE` / `UPDATE` / `SELECT` / merge torture tests pass with `0` races, `0` leaked parts, and `CHECK TABLE = 1`.
