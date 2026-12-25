# BloodHouse Phase 18 Plan — Lightweight `DELETE`, Patch-Part `UPDATE` & `TTL`

> **Phase Scope & High-Level Charter** *(expand to wave-level briefs when kicking off the Phase 18 swarm)*
> **Depends On:** Phase 9 (5-component mutated part names, durable `bh_catalog`, safe merges), Phase 15 (`bh_catalog` column/table expressions)
> **Unblocks:** GDPR/operational row deletes, point updates without full-part rewrites, and automated data retention (`TTL`) — the complete single-node lifecycle.
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates + bidirectional ClickHouse 27.1 `_row_exists` & mutated part interop + concurrent delete/update/TTL/merge stress tests.
> **Frontier Note:** Skip heavy rewrite-everything `ALTER TABLE ... DELETE/UPDATE` as the primary design. Adopt **ClickHouse 26.x's frontier architecture**: **Lightweight `DELETE` (`_row_exists`)** + **Patch-Part Lightweight `UPDATE` (`_block_number`, `_block_offset`)** applied lazily on read and compacted away during background merges.

---

## 1. Phase Goal & Tight Scope

Give BloodHouse production-grade, fast single-node row lifecycle operations:
1. **Lightweight `DELETE FROM t WHERE <pred>`** via ClickHouse's hidden `_row_exists` column (fast mask write, read-time filter, physical row drop on merge).
2. **Lightweight `UPDATE t SET col = expr, ... WHERE <pred>`** via **patch parts** (`_block_number`, `_block_offset`, modified columns only; overlaid on read, compacted into base parts on merge).
3. **Observability via `system.mutations`** (status, command, `affected_rows` per CH 26.12).
4. **Table & column `TTL <expr> DELETE`** (including whole-partition fast drop when partition `minmax` is fully expired, plus CH 26.12 validation rejecting `TTL` on `ALIAS`/`EPHEMERAL` columns and unsafe updates to `TTL`-dependency columns).

**Out of scope:** `TTL ... TO VOLUME` / multi-disk tiering, `TTL ... RECOMPRESS` / `GROUP BY` (follow-up if needed), heavy legacy mutation rewrites.

---

## 2. Grounded Technical Design

- **Hidden System Columns (`packages/bh_mergetree`):**
  - Support `_part`, `_block_number`, `_block_offset`, and `_row_exists` (`UInt8`, implicit `1` when absent in legacy parts) in reader/writer.
  - Validate table settings (`enable_block_number_column`, `enable_block_offset_column` immutable after `CREATE TABLE`, matching CH 26.12 safety rules).
- **Lightweight `DELETE`:**
  - Evaluate `WHERE <pred>` per affected part, write updated `_row_exists` stream (or delete-mask patch) atomically with incremented 5-component mutation version.
  - Filter `_row_exists = 1` automatically in scans (fast path skips mask entirely for parts without deletes).
  - Physical merge drops rows where `_row_exists = 0`.
- **Patch-Part Lightweight `UPDATE`:**
  - For matching rows, write a compact patch part containing only `_block_number`, `_block_offset`, patch sequence, and updated columns.
  - Read path overlays active patch parts on matching granules (no-op when table has no active patches).
  - Background merges materialize updates into base parts and retire compacted patch parts.
  - Reject lightweight `UPDATE` on columns referenced by `TTL` expressions (CH 26.12 safety rule).
- **`TTL ... DELETE`:**
  - Persist table-level and column-level `TTL` expressions in `bh_catalog`.
  - Fast path: drop entire partition when `minmax_<col>.idx` proves 100% expired.
  - Row-level expiry during merges drops expired rows (table TTL) or resets expired columns to defaults (column TTL).
  - Reject `TTL` on `ALIAS` or `EPHEMERAL` columns at `CREATE`/`ALTER` time (CH 26.12 rule).

---

## 3. Recommended Single-Job Subagent Waves

1. **Wave 18A — Virtual Columns (`_block_number`, `_block_offset`, `_row_exists`) & Settings:** Storage/reader support with zero overhead when absent.
2. **Wave 18B — Lightweight `DELETE FROM ... WHERE`:** Mask writing, read-time filtering, merge-time physical drop, CH 27.1 `_row_exists` interop.
3. **Wave 18C — Patch-Part Lightweight `UPDATE`:** Patch writer, read-time granule overlay, merge-time compaction, `system.mutations` (`affected_rows`).
4. **Wave 18D — Table & Column `TTL ... DELETE`:** Parser/catalog persistence, validation rules, whole-partition fast drop, merge-time row/column expiry.
5. **Wave 18E — Concurrent Stress & CH 27.1 Interop Gate.**

---

## 4. Acceptance Criteria & Proof Gate

- `DELETE FROM t WHERE ...` on 10M rows matching 1% deletes runs without rewriting non-affected columns; deleted rows vanish immediately from queries and are physically removed after merge.
- `UPDATE t SET ... WHERE ...` via patch parts avoids full-part rewrites, survives restarts, and compacts cleanly on merge.
- Bidirectional `ATTACH PART` + `CHECK TABLE = 1` passes with ClickHouse 27.1 for parts containing `_row_exists`.
- Concurrent `INSERT` / `DELETE` / `UPDATE` / `SELECT` / `TTL` / merge stress passes with `0` races, `0` leaked parts, and `CHECK TABLE = 1`.
