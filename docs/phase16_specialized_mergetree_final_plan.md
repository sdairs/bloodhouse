# BloodHouse Phase 16 Plan — `ReplacingMergeTree`, `SummingMergeTree` & `FINAL`

> **Phase Scope & High-Level Charter** *(expand to wave-level briefs when kicking off the Phase 16 swarm)*
> **Depends On:** Phase 10 (vertical/columnar merge), Phase 13 (streaming pipeline), Phase 15 (persisted engine args in `bh_catalog`)
> **Unblocks:** Real-world CDC/upsert (`ReplacingMergeTree`) and pre-aggregated rollup (`SummingMergeTree`) workloads without application-side dedup.
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates + bidirectional ClickHouse 27.1 part + `FINAL` parity tests + upsert/rollup stress tests.

---

## 1. Phase Goal & Tight Scope

Implement ClickHouse's two workhorse specialized MergeTree engines — **`ReplacingMergeTree([ver[, is_deleted]])`** and **`SummingMergeTree([cols])`** — with merge-time deduplication/summation, streaming **`SELECT ... FROM t FINAL`**, and real **`OPTIMIZE TABLE ... DEDUPLICATE BY <cols>`**.

**Out of scope:** `AggregatingMergeTree` / `AggregateFunction` (Phase 17), `CollapsingMergeTree` / `GraphiteMergeTree` (lower priority).

---

## 2. Grounded Technical Design

- **Engine Representation (`packages/bh_storage`, `packages/bh_catalog`):**
  - Add `ReplacingMergeTree { ver_col: Option<str>, is_deleted_col: Option<str> }` and `SummingMergeTree { sum_cols: Vec<str> }` to `EngineKind` / engine config persisted via `bh_catalog`.
- **Merge-Time Semantics (`packages/bh_mergetree/merge.blood`):**
  - **`ReplacingMergeTree`:** Within each sorting key group, retain the row with the highest `ver` (or last inserted part/row when no `ver`), dropping rows where `is_deleted != 0` when configured. Run on the vertical/columnar merge path from Phase 10.
  - **`SummingMergeTree`:** Within each sorting key group, sum numeric non-key columns (either explicit `sum_cols` or auto-detected numeric columns outside `order_by`) and drop all-zero rows per ClickHouse semantics.
- **Query-Time `SELECT ... FROM t FINAL` (`packages/bh_plan`, `packages/bh_exec`, `packages/bh_mergetree`):**
  - Parse `FINAL` on table references in `FROM` / `JOIN`.
  - Streaming K-way merge over overlapping primary-key ranges across active parts (in `ORDER BY` order), emitting deduplicated/summed chunks directly into the Phase 13 pipeline.
  - **Fast path:** Partition/range-overlap analysis skips K-way merge entirely for parts whose PK ranges do not overlap any other active part (matching ClickHouse's `do_not_merge_across_partitions_select_final` / non-overlapping optimization).
- **Honest `OPTIMIZE TABLE ... DEDUPLICATE [BY <cols>]`:**
  - Implement key-column subset deduplication matching ClickHouse (`EXCEPT (...)` and explicit column lists).

---

## 3. Recommended Single-Job Subagent Waves

1. **Wave 16A — Engine Config & DDL:** `ReplacingMergeTree` / `SummingMergeTree` args, validation, catalog persistence, `SHOW CREATE TABLE`.
2. **Wave 16B — Merge-Time Dedup & Summation:** Vertical/columnar merge operators for `ReplacingMergeTree` (`ver`, `is_deleted`) and `SummingMergeTree` (`sum_cols` + zero-row drop).
3. **Wave 16C — Streaming `SELECT ... FINAL`:** Overlap detection fast path + K-way streaming `FINAL` operator in `bh_exec` / `bh_plan`.
4. **Wave 16D — `OPTIMIZE DEDUPLICATE BY` & CH 27.1 Interop Gate:** Real `BY` column support + bidirectional CH 27.1 part/`FINAL` parity & stress tests.

---

## 4. Acceptance Criteria & Proof Gate

- `ReplacingMergeTree`, `ReplacingMergeTree(ver)`, `ReplacingMergeTree(ver, is_deleted)`, and `SummingMergeTree([cols])` match ClickHouse 27.1 identically before merge (via `FINAL`), after `OPTIMIZE FINAL`, and on `ATTACH PART`.
- Non-overlapping parts under `FINAL` bypass the K-way merge heap (verified in `EXPLAIN PIPELINE`).
- `OPTIMIZE TABLE ... DEDUPLICATE BY <cols>` matches ClickHouse 27.1 exactly.
