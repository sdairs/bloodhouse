# BloodHouse Phase 22 Plan — Modern Columnar `JSON` / `Dynamic` / `Variant` Type

> **Phase Scope & High-Level Charter** *(expand to wave-level briefs when kicking off the Phase 22 swarm)*
> **Depends On:** Phase 12 (`bh_plan` subcolumn binding), Phase 15 (`bh_catalog` schema plumbing), Phase 19 (skip-index integration)
> **Unblocks:** Schema-less observability/event/log analytics at true columnar speed.
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates + bidirectional ClickHouse 27.1 `JSON` MergeTree part interop (`ATTACH PART` + `CHECK TABLE = 1`) + semi-structured subcolumn-pruning benchmarks.
> **Frontier Note:** **Completely skip deprecated `Object('json')`.** Implement **ClickHouse 26.x's modern native columnar `JSON` type** (built on `Variant` & `Dynamic`) with **lazy type hints** and subcolumn pruning.

---

## 1. Phase Goal & Tight Scope

Implement ClickHouse 26.x/27.1's modern semi-structured type triad:
1. **`Variant(T1, T2, ...)`** (discriminated union columnar storage).
2. **`Dynamic[(max_types=N)]`** (self-describing column with dynamic type discovery + shared-data fallback).
3. **`JSON[(...)]`** (typed path hints, lazy type hints, dynamic subcolumn storage, subcolumn pruning `col.a.b`, shared-data storage for rare paths, skip-index compatibility on subcolumns).

**Out of scope:** Deprecated `Object('json')`, legacy experimental JSON formats.

---

## 2. Grounded Technical Design

- **Type & Execution Layer (`packages/bh_types`, `packages/bh_plan`, `packages/bh_funcs`):**
  - First-class `DataType.Variant`, `DataType.Dynamic`, and `DataType.Json` (with typed path declarations & `max_dynamic_paths`/`max_dynamic_types` params).
  - Resolve subcolumn paths (`data.user.id`, `data.latency.:Float64`) directly inside `bh_plan` so queries **read only referenced subcolumns** from disk (never deserializing whole JSON blobs).
  - Support CH 26.x **lazy type hints** (`enable_json_lazy_type_hints`) to promote/hint subcolumn types without rewriting existing parts.
- **MergeTree Binary Interop (`packages/bh_mergetree/tier23_io.blood`):**
  - Wide & Compact serialization matching ClickHouse 27.1's `JSON`/`Dynamic`/`Variant` substream layout (prefix metadata + per-path streams + shared data stream).
  - Handle merges across parts with differing dynamic path sets cleanly (union paths, route overflow into shared data).
- **Skip-Index Compatibility:**
  - Allow Phase 19 skip indices over `JSON` subcolumns (including lazy-hinted subcolumns) without rewriting base data.

---

## 3. Recommended Single-Job Subagent Waves

1. **Wave 22A — `Variant` & `Dynamic` Types + MergeTree Binary Interop.**
2. **Wave 22B — Native `JSON` Column Representation, Typed Paths & Lazy Type Hints.**
3. **Wave 22C — `bh_plan` Subcolumn Resolution & Subcolumn Pruning Pushdown.**
4. **Wave 22D — Skip-Index Integration, Semi-Structured Benchmarks & CH 27.1 Interop Gate.**

---

## 4. Acceptance Criteria & Proof Gate

- Bidirectional `ATTACH PART` + `CHECK TABLE = 1` passes with ClickHouse 27.1 on `Variant`, `Dynamic`, and `JSON` parts (including heterogeneous paths merged together).
- Queries projecting `SELECT doc.a.b FROM logs WHERE doc.status = 500` read only `doc.a.b` and `doc.status` substreams (verified via trace `compressed_bytes` and `EXPLAIN PLAN`).
