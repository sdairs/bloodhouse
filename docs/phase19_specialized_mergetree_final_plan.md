# BloodHouse Phase 19 — `ReplacingMergeTree`, `SummingMergeTree` & Streaming `FINAL`

> **Outcome Charter** *(re-phased from old Phase 16; defines **what** Phase 19 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 10 (vertical/columnar merge), Phase 13 (parallel-lane streaming pipeline), Phase 18 (persisted engine arguments in catalog)
> **Sets Up:** The reusable specialized-MergeTree vertical merge hook and streaming `FINAL` K-way merge architecture that Phase 20 (`AggregatingMergeTree`) immediately extends to binary aggregate states.

---

## 1. Goal

Deliver ClickHouse's two workhorse specialized MergeTree engines — **`ReplacingMergeTree([ver[, is_deleted]])`** and **`SummingMergeTree([cols])`** — with merge-time deduplication/summation, streaming **`SELECT ... FROM t FINAL`** (including ClickHouse's non-overlapping range bypass), and real **`OPTIMIZE TABLE ... DEDUPLICATE [BY <cols>]`**.

---

## 2. Focus & What We Want to Achieve

- **Specialized MergeTree Engines & Merge-Time Semantics:**
  - Persist and validate `ReplacingMergeTree([ver[, is_deleted]])` and `SummingMergeTree([cols])` engine definitions.
  - Execute deduplication (latest `ver` / last inserted row, dropping `is_deleted != 0` when configured) and key-group numeric summation (explicit `sum_cols` or auto-detected non-key numerics, dropping all-zero rows) directly on the vertical/columnar merge path.
- **Streaming `SELECT ... FROM t FINAL`:**
  - Parse, bind, and execute `FINAL` as a streaming K-way merge operator feeding directly into Phase 13's parallel pipeline.
  - Implement ClickHouse's non-overlapping part/range fast path so parts whose primary-key ranges do not overlap any other active part bypass the K-way merge heap completely (visible in `EXPLAIN PIPELINE`).
- **Honest `OPTIMIZE TABLE ... DEDUPLICATE [BY <cols>]`:**
  - Replace Phase 12's honest `Code: 48` error for `DEDUPLICATE BY` with real key-subset deduplication (including `EXCEPT (...)` and explicit column lists) matching ClickHouse `27.1`.

---

## 3. What This Sets Up for Phase 20

- **Phase 20 (`AggregatingMergeTree`)** drops straight onto the specialized vertical-merge and streaming `FINAL` K-way merge hooks established here — only swapping the row-combining logic from dedup/sum to binary aggregate-state merging.

---

## 4. Out of Scope

- `AggregatingMergeTree`, `AggregateFunction`, and `-State`/`-Merge` (**Phase 20**).
- `CollapsingMergeTree` / `VersionedCollapsingMergeTree` / `GraphiteMergeTree` (lower priority).

---

## 5. Done Looks Like (Outcome Gate)

- `ReplacingMergeTree` (all arg variants) and `SummingMergeTree([cols])` match ClickHouse `27.1` identically before merge (via `FINAL`), after `OPTIMIZE FINAL`, and under bidirectional `ATTACH PART` + `CHECK TABLE = 1`.
- Non-overlapping parts under `FINAL` demonstrably bypass K-way merging.
- `OPTIMIZE TABLE ... DEDUPLICATE BY <cols>` matches ClickHouse `27.1`, with zero regressions on local/100M gates.
