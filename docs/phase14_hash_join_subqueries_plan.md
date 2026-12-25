# BloodHouse Phase 14 Plan — Parallel & Spillable Hash `JOIN` + Subqueries

> **Phase Scope & High-Level Charter** *(expand to wave-level briefs when kicking off the Phase 14 swarm)*
> **Depends On:** Phase 10 (`MemoryTracker`), Phase 12 (`bh_plan` binder, predicate pushdown, `USING` fixes), Phase 13 (chunk-streaming pipeline)
> **Unblocks:** Real-world star-schema, multi-table analytics, and TPC-H-scale workloads without OOM or 100× blowups.
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates + ClickHouse `0_stateless` join/subquery parity + multi-million-row star-schema / TPC-H join suite (In-Mem & 3 GiB Spill).
> **Frontier Note:** ClickHouse 26.10 moved large hash tables (`JOIN`, `GROUP BY`, `DISTINCT`) to **Robin Hood hashing** to cut memory roughly in half while speeding up probes. Build Phase 14's join table directly on a modern single-build typed Robin Hood / Swiss hash table — delete the legacy `OrderedMap<str>` join code completely.

---

## 1. Phase Goal & Tight Scope

Ground-up rewrite of **`packages/bh_exec/bh_exec_join.blood`** and subquery execution (`IN (SELECT ...)`, `EXISTS (SELECT ...)`) so joins and subqueries are **fast, parallel, streaming, and disk-spillable** instead of rebuilding a string-keyed B-tree per thread on fully cloned blocks.

**Out of scope:** Distributed / `GLOBAL` remote joins (single-node engine), `MATERIALIZED VIEW` triggers (Phase 17).

---

## 2. Grounded Codebase Touchpoints & Key Design

Current defects in `bh_exec_join.blood` & `bh_exec_impl.blood:2500`:
- `resolve_join_source` runs `SELECT *` with `WHERE = None` and materializes both sides in RAM.
- `exec_join_step` (`:710`) **clones both entire blocks per worker** and **rebuilds a `std.OrderedMap<str, u64>` of the entire right side on every worker thread** (`:253`).
- `IN (SELECT ...)` (`:2508-2519`) performs an **$O(N \times M)$ linear scan**.

Replacement architecture:
- **Single-build shared typed hash table (Robin Hood / Swiss):** Build once in parallel (partitioned build) using binary/typed keys (no `Field` boxing, no string encoding); share read-only across all streaming probe workers with **zero block cloning**.
- **Streaming chunked probe:** Probe left-side chunks through the pipeline (emitting joined chunks downstream without materializing the full join output); cover `INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `LEFT/RIGHT SEMI`, `LEFT/RIGHT ANTI`, `ANY`/`ALL`, `ON`/`USING`, `join_use_nulls = 0|1`, and `IS [NOT] DISTINCT FROM`.
- **Grace Hash Join Disk Spill:** When the build side exceeds `MemoryTracker` budget, partition both build and probe streams into disk-backed buckets and join bucket-by-bucket within the memory cap.
- **Planner Join Optimizations (`packages/bh_plan`):** Build-side cardinality selection (put smaller input on build side when semantics allow, using part row-count stats) + basic left-deep join reordering.
- **`ASOF JOIN`:** Sorted-key nearest-match (`>=`, `<=`, `>`, `<`) join implementation.
- **Fast Subqueries:** Hash-set build (with spill) for `IN (SELECT ...)` (killing the $O(N \times M)$ scan) + semi-join rewrite where profitable + **`EXISTS (SELECT ...)`** / `NOT EXISTS` support (incl. common correlated cases).

---

## 3. Recommended Single-Job Subagent Waves

1. **Wave 14A — Typed Shared Robin Hood Join Table:** Binary key packing + parallel partitioned build + zero-clone shared probe table.
2. **Wave 14B — Streaming Probe & All Join Semantics:** Wire all join kinds, `ANY`/`ALL`, `USING`, `join_use_nulls`, `IS [NOT] DISTINCT FROM`, and residual filters into the Phase 13 pipeline; delete old `OrderedMap<str>` join path.
3. **Wave 14C — Grace Hash Join Spill:** Partitioned disk spill integrated with `MemoryTracker`.
4. **Wave 14D — Join Reordering & `ASOF JOIN`:** Build-side cardinality swap, basic multi-way ordering, and `ASOF JOIN`.
5. **Wave 14E — Hash-Set `IN (SELECT ...)` & `EXISTS`:** Spillable subquery hash sets + `EXISTS` / `NOT EXISTS` + star-schema/TPC-H benchmark gate.

---

## 4. Acceptance Criteria & Proof Gate

- Zero `OrderedMap<str>` or per-worker full-table cloning remains in `bh_exec_join.blood`.
- Multi-million-row star-schema / TPC-H-style joins run **10×–100× faster** than Phase 8 and succeed under a **3 GiB `MemoryTracker` cap** with `0` OOM.
- `IN (SELECT ...)` scales as $O(N + M)$ (verified on 1M × 100k test) and `0_stateless` join tests pass (incl. `00050`, `00053`, `00055`, `00056`, `00702`, `01669`).
