# BloodHouse Phase 27 — OLAP Rollups, Set Ops & Probabilistic/Statistical Aggregates

> **Outcome Charter** *(split cleanly from lambdas and `QUALIFY`; defines **what** Phase 27 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 12 (`bh_plan`), Phase 13 (unified `bh_agg` & parallel pipeline), Phase 14 (shared Robin Hood hash & universal spill), Phase 20 (extensible `AggregateFunction` `-State`/`-Merge` registry)
> **Sets Up:** Complete analytical OLAP SQL parity across grouping sets, set operations, probabilistic sketches, statistical aggregates, and generic aggregate combinators.

---

## 1. Goal

Complete ClickHouse's everyday analytical OLAP surface: **`WITH ROLLUP` / `WITH CUBE` / `GROUPING SETS` / `WITH TOTALS`**, spillable **`DISTINCT ON` / `INTERSECT` / `EXCEPT`**, core **probabilistic & statistical aggregates**, and generic **aggregate combinators**.

---

## 2. Focus & What We Want to Achieve

- **OLAP Grouping & Totals:**
  - `WITH ROLLUP`, `WITH CUBE`, `GROUPING SETS`, `grouping(...)`, and `WITH TOTALS` lowered cleanly onto parallel spillable `bh_agg`.
- **Spillable Set Operations & `DISTINCT ON`:**
  - `DISTINCT ON (...)`, `INTERSECT [ALL|DISTINCT]`, and `EXCEPT [ALL|DISTINCT]` built on Phase 14's shared Robin Hood hash & spill engine.
- **Probabilistic & Statistical Aggregates + Generic Combinators:**
  - Plug `uniq` (HLL), `uniqCombined`, `topK`, `stddevPop`/`stddevSamp`, `varPop`/`varSamp`, `covar*`, `corr`, and `groupBitAnd/Or/Xor` into Phase 20's aggregate-state registry (automatically inheriting `-If`, `-State`, `-Merge`, and CH 26.12 implicit merge!).
  - Implement generic `-Array`, `-ForEach`, `-OrNull`, and `-OrDefault` combinators.

---

## 3. What This Sets Up for Phase 28

- Completes analytical SQL expressiveness so **Phase 28** (`JSON`/`Dynamic`/`Variant`) focuses exclusively on modern semi-structured columnar storage and subcolumn pruning.

---

## 4. Out of Scope

- Higher-order array lambdas (**Phase 26**), `QUALIFY` (**Phase 16**), and ClickHouse's long tail of niche geo/ML/HTML helpers.

---

## 5. Done Looks Like (Outcome Gate)

- All OLAP grouping, set-op, probabilistic/statistical aggregate, and combinator features match ClickHouse `27.1` identically in differential tests and expanded `0_stateless` suites (`0` timeouts, `0` regressions).
- Spillable `DISTINCT ON` / `INTERSECT` / `EXCEPT` and `ROLLUP`/`CUBE` respect `MemoryTracker` cleanly, and new probabilistic aggregates interoperate with `-State`/`-Merge`/`AggregatingMergeTree`.
