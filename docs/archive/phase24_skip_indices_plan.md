# BloodHouse Phase 24 — Secondary Data-Skipping Indices

> **Outcome Charter** *(re-phased from old Phase 19; defines **what** Phase 24 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 12 (`bh_plan` predicate extraction & `EXPLAIN indexes = 1`), Phase 16.7 (unrestricted dead-mark skipping & worker-local `BlockCache`), Phase 18 (`ALTER TABLE` & catalog plumbing), Phase 22 (delete-aware and patch-aware merge hooks)
> **Sets Up:** 10×–100× faster selective non-PK point, range, set-membership, and log-search queries — and reusable secondary-index plumbing for **Phase 28** (`JSON` subcolumn skip indices).
> **Frontier Note (ClickHouse 26.x / 27.1):** Include ClickHouse 26.x's built-in **`text` inverted index** (compact posting lists with lazy evaluation) alongside `minmax`, `set`, `bloom_filter`, and `tokenbf_v1`.

---

## 1. Goal

Deliver full **secondary data-skipping index** support — DDL, write-time generation, delete-aware merge maintenance, `ALTER TABLE ADD / DROP / MATERIALIZE INDEX`, scan-time granule pruning, and exact `EXPLAIN indexes = 1` reporting across `minmax`, `set`, `bloom_filter`, `tokenbf_v1`, and `text`.

---

## 2. Focus & What We Want to Achieve

- **Durable Index DDL & `ALTER TABLE`:**
  - Replace Phase 12's honest `Code: 48` error for `INDEX name (expr) TYPE ... GRANULARITY N` with persisted index definitions, `SHOW CREATE TABLE` round-tripping, and `ALTER TABLE ADD / DROP / MATERIALIZE INDEX [IN PARTITION ...]`.
- **On-Disk Index Generation & Merge Maintenance:**
  - Persist checksummed skip-index files alongside MergeTree parts (verified by `CHECK TABLE`), honoring `GRANULARITY N`, incremental build on `INSERT`, and accurate rebuilds across normal and delete/patch-aware merges.
- **Scan-Time Pruning & `EXPLAIN indexes = 1`:**
  - Prune granule ranges right after PK/partition pruning before opening column `.bin` streams, reporting per-index `Granules: selected/total` in `EXPLAIN indexes = 1`.
  - Cover range/equality (`minmax`), membership (`set`, `bloom_filter`), and substring/token/`LIKE`/log search (`tokenbf_v1`, CH 26.x `text` inverted index).

---

## 3. What This Sets Up for Later Phases

- Completes **Arc 3** (Core ClickHouse Data Modeling).
- **Phase 28 (`JSON` / `Dynamic` / `Variant`)** attaches secondary skip indices directly to `JSON` subcolumns (including lazy-hinted paths) using this exact framework.

---

## 4. Out of Scope

- Vector similarity indices and `PROJECTION`s (optional standalone add-ons).

---

## 5. Done Looks Like (Outcome Gate)

- `EXPLAIN indexes = 1` reports exact pruned granule counts across all 5 index types, and `CHECK TABLE = 1` validates index checksums and corruption detection.
- Selective non-PK point lookups, range filters, and log searches demonstrate **10×–100×** speedups, with zero regressions on local and 100M ClickBench gates.
