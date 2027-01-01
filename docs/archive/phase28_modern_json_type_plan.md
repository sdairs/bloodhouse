# BloodHouse Phase 28 — Modern Columnar `JSON` / `Dynamic` / `Variant` Type

> **Outcome Charter** *(re-phased from old Phase 22; defines **what** Phase 28 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 12 (`bh_plan` subcolumn binding & pruning), Phase 18 (read-time schema reconciliation), Phase 24 (secondary skip-index plumbing), Phase 25 (vectorized column encodings)
> **Sets Up:** True columnar-speed schema-less observability, event, and log analytics with full ClickHouse `27.1` MergeTree interoperability.
> **Frontier Note (ClickHouse 26.x / 27.1):** Completely skip deprecated `Object('json')`. Build directly on ClickHouse 26.x's modern native columnar `JSON` type (layered over `Variant` & `Dynamic`) with lazy type hints and subcolumn pruning.

---

## 1. Goal

Implement ClickHouse `26.x`/`27.1`'s modern semi-structured type triad — **`Variant(T1, T2, ...)`**, **`Dynamic[(max_types=N)]`**, and native columnar **`JSON[(...)]`** — with subcolumn pruning, lazy type hints, MergeTree binary interop, and skip-index compatibility.

---

## 2. Focus & What We Want to Achieve

- **`Variant` & `Dynamic` Foundation:**
  - Discriminated-union columnar `Variant` and self-describing `Dynamic` types with shared-data overflow and ClickHouse `27.1` MergeTree Wide/Compact substream interop.
- **Native Columnar `JSON` Type & Lazy Type Hints:**
  - Per-path dynamic subcolumn storage with typed path declarations, `max_dynamic_paths`/`max_dynamic_types` limits, shared-data fallback for rare paths, heterogeneous-path merging, and CH 26.x lazy type hints without rewriting existing parts.
- **Subcolumn Pruning & Skip-Index Integration:**
  - Resolve subcolumn paths (`doc.user.id`, `doc.latency.:Float64`) directly inside `bh_plan` so scans read **only referenced substreams** from disk (never deserializing whole JSON blobs).
  - Allow Phase 24 secondary skip indices over `JSON` subcolumns (including lazy-hinted paths).

---

## 3. What This Sets Up

- Completes the core single-node ClickHouse `27.1` roadmap across structured, semi-structured, analytical, streaming, and operational workloads.

---

## 4. Out of Scope

- Deprecated `Object('json')` and legacy experimental JSON formats.

---

## 5. Done Looks Like (Outcome Gate)

- Bidirectional ClickHouse `27.1` `ATTACH PART` + `CHECK TABLE = 1` passes on `Variant`, `Dynamic`, and `JSON` parts (including merges across heterogeneous dynamic paths).
- Queries projecting `SELECT doc.a.b FROM logs WHERE doc.status = 500` demonstrably read only the referenced substreams (verified via scan telemetry and `EXPLAIN PLAN`).
- Zero regressions across all prior local and 100M gates.
