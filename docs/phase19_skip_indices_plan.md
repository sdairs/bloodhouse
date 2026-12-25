# BloodHouse Phase 19 Plan — Secondary Data-Skipping Indices

> **Phase Scope & High-Level Charter** *(expand to wave-level briefs when kicking off the Phase 19 swarm)*
> **Depends On:** Phase 12 (`bh_plan` predicate extraction), Phase 15 (`bh_catalog` & `ALTER TABLE` plumbing), Phase 18 (delete-aware merge hooks)
> **Unblocks:** 10×–100× faster selective point, set-membership, substring, and log-search queries on non-primary-key columns.
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates + exact `EXPLAIN indexes = 1` granule-pruning verification + non-PK point/log-search benchmark suite.
> **Frontier Note:** Include ClickHouse 26.x's **built-in `text` inverted index** (with lazy posting-list evaluation / compact consecutive row-ID runs) alongside `minmax`, `set`, `bloom_filter`, and `tokenbf_v1`.

---

## 1. Phase Goal & Tight Scope

Add full **secondary data-skipping index** support — DDL, write-time generation, merge maintenance (including delete-aware merges), `ALTER TABLE ADD / DROP / MATERIALIZE INDEX`, scan-time granule pruning, and `EXPLAIN indexes = 1` reporting.

Supported index types:
1. `minmax`
2. `set(max_rows)`
3. `bloom_filter([false_positive])`
4. `tokenbf_v1(size_bytes, num_hashes, seed)`
5. `text(...)` (ClickHouse 26.x inverted index for token/`LIKE`/regex log search)

**Out of scope:** Vector similarity indices, `PROJECTION`s (optional standalone follow-up).

---

## 2. Grounded Technical Design

- **Catalog & DDL (`packages/bh_ast`, `packages/bh_catalog`):**
  - Replace Phase 12's explicit unsupported error for `INDEX name (expr) TYPE ... GRANULARITY N` with structured `SkipIndexDef` persisted in `bh_catalog`.
  - Support `ALTER TABLE t ADD INDEX ...`, `DROP INDEX ...`, `MATERIALIZE INDEX ... [IN PARTITION p]`.
- **On-Disk Layout (`packages/bh_mergetree`):**
  - Write `skp_idx_<name>.idx` + `skp_idx_<name>.cmrk2` alongside parts (checksummed in `checksums.txt`, validated by `CHECK TABLE`).
  - Handle `GRANULARITY N` (1 index granule = `N` table mark granules).
  - Maintain indices incrementally on `INSERT` and rebuild/merge cleanly during background merges (including delete-aware merges per CH 26.12).
- **Scan-Time Pruning (`packages/bh_plan`, `packages/bh_mergetree/key_cond.blood`):**
  - Evaluate secondary indices right after PK/partition pruning in `plan_scan`, narrowing the selected mark ranges before opening `.bin` files.
  - Report per-index `Granules: X/Y` counts inside `EXPLAIN indexes = 1`.
  - For `text` index: compact posting lists with lazy decode for token equality, `hasToken`, and literal-token `LIKE` filtering.

---

## 3. Recommended Single-Job Subagent Waves

1. **Wave 19A — `SkipIndexDef` AST, Catalog & `ALTER` DDL:** Persistence, validation, `SHOW CREATE TABLE`.
2. **Wave 19B — `minmax`, `set` & `bloom_filter` Indices:** Write, merge, prune, `EXPLAIN indexes = 1`.
3. **Wave 19C — `tokenbf_v1` & CH 26.x `text` Inverted Index:** Tokenizers, compact posting lists, lazy apply, `LIKE`/`hasToken` pruning.
4. **Wave 19D — `MATERIALIZE INDEX`, Delete-Aware Merges & Benchmark Gate:** Verify 10×–100× speedup on non-PK point/log-search benchmarks and zero ClickBench regression.

---

## 4. Acceptance Criteria & Proof Gate

- `EXPLAIN indexes = 1` reports exact pruned granule counts matching ClickHouse 27.1 semantics across all 5 index types.
- `CHECK TABLE = 1` verifies skip-index checksums and corruption detection.
- Non-PK point lookups (`bloom_filter`/`set`), range queries (`minmax`), and log searches (`tokenbf_v1`/`text`) demonstrate **10×–100×** speedup on selective queries.
