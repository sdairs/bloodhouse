# BloodHouse Phase 25 — Column Encodings & Vectorization (`ColumnConst` & Dictionary-Native `LowCardinality`)

> **Outcome Charter** *(spun out from old Phase 13 and paired with `ColumnConst`; defines **what** Phase 25 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Arc 2 complete (Phases 13–16.10 unified parallel pipeline, `ColumnSparse`, `EvalCol` constant-arg kernel boundary, direct `BoundExpr` eval, universal hash/spill, `JOIN`, `WINDOW`), Arc 3 complete (Phases 18–24 core MergeTree engines, `ALTER`/defaults, MVs, mutations, `TTL`, skip indices)
> **Sets Up:** Zero-waste vectorized column execution across the entire completed engine surface before Phase 26 (lambdas), Phase 27 (OLAP rollups & probabilistic aggregates), and Phase 28 (`JSON`/`Dynamic`/`Variant`).

---

## 1. Goal

Eliminate unnecessary column materialization across the finished execution engine by adding ClickHouse's two highest-leverage column encodings end-to-end: **`ColumnConst`** (zero-allocation scalar constant columns) and **dictionary-native `LowCardinality` execution** across predicates, scalar functions, `GROUP BY`, `ORDER BY`, and `JOIN`.

---

## 2. Focus & What We Want to Achieve

- **First-Class `ColumnConst`:**
  - Promote Phase 16.8's expression-boundary `EvalCol` constant fast paths into first-class end-to-end `ColumnConst` propagation ($O(1)$ constant columns across storage, projections, filters, aggregation, sorting, joins, and formats) so constants never allocate $N$-row dense copies anywhere in the pipeline.
  - Extend specialized `Column op Const` / `Const op Column` kernels across the full function surface without broadcasting constants into temporary vectors.
- **Dictionary-Native `LowCardinality` Hot Paths:**
  - Evaluate scalar predicates and common transforms (`=`, `!=`, `<`/`>`, `LIKE`, `startsWith`, string/date ops, `IN`) once over the compact dictionary ($D$ entries) and map via integer indices instead of eagerly materializing $N$ strings.
  - Keep `LowCardinality` dictionary-encoded across `GROUP BY` key mapping, aggregate state updates, `ORDER BY` sorting (via compact dictionary ranks), and hash `JOIN` probes.
- **Hot-Loop Vectorization Polish:**
  - Audit hot inner loops across the finished Arc 2–3 pipeline and remove any remaining per-row `Field` boxing or avoidable buffer copies.

---

## 3. What This Sets Up for Later Phases

- Ensures **Phases 26–28** (lambdas, OLAP rollups, and columnar `JSON`/`Dynamic`/`Variant`) run on a lean, zero-waste columnar execution layer.

---

## 4. Out of Scope

- New storage formats, new DDL syntax, or SQL feature expansion (**Phases 26–28**).

---

## 5. Done Looks Like (Outcome Gate)

- Scalar constants flow through expression evaluation and predicates in $O(1)$ space without dense per-chunk allocation.
- `LowCardinality(String)` predicates, `GROUP BY`, aggregates, `ORDER BY`, and `JOIN` execute dictionary-natively with measurable speedups vs. dense `String` and exact ClickHouse `27.1` type/null parity.
- Full local parity (`0_stateless`, fuzzers, 1M ClickBench) and remote 100M ClickBench `zstd_t64` pass with zero regressions and net latency/allocation improvements.
