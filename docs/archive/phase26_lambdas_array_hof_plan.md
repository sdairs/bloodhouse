# BloodHouse Phase 26 — Higher-Order Lambdas (`->`) & Vectorized Array Functions

> **Outcome Charter** *(split cleanly from old Phase 21 so lambda compilation/binding and vectorized array evaluation get dedicated focus; defines **what** Phase 26 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 12 (`bh_plan` unified analyzer & function registry), Phase 13 (direct `BoundExpr` evaluator), Phase 25 (`ColumnConst` & vectorized kernels)
> **Sets Up:** Expressive, vectorized array transformations matching ClickHouse `27.1` without per-row boxing.

---

## 1. Goal

Add first-class ClickHouse **higher-order lambda expressions (`->`)** — parsing, lexical type/capture binding in `bh_plan`, and vectorized array execution across the core `array*` higher-order functions.

---

## 2. Focus & What We Want to Achieve

- **Lambda Syntax & Semantic Binding (`bh_ast`, `bh_plan`):**
  - Support single- and multi-parameter lambdas (`x -> expr`, `(x, y) -> expr`), nested lambdas, and lexical captures of outer columns and expressions inside `bh_plan`.
  - Infer exact parameter and return types cleanly against input array element types (including `Nullable`, `Tuple`, and multi-array arguments).
- **Vectorized Higher-Order Array Execution:**
  - Execute `arrayMap`, `arrayFilter`, `arrayExists`, `arrayAll`, `arrayFirst`, `arrayCount`, `arrayReduce`, and `arraySort(lambda, arr)` directly over flat array element buffers and offset arrays (avoiding per-element `Field` boxing wherever possible).

---

## 3. What This Sets Up for Later Phases

- Unlocks idiomatic ClickHouse array analytics and pairs seamlessly with **Phase 27** (OLAP rollups & `-Array`/`-ForEach` combinators) and **Phase 28** (`JSON` array-of-objects processing).

---

## 4. Out of Scope

- `ROLLUP`/`CUBE`/`GROUPING SETS`, set operations, probabilistic aggregates, and aggregate combinators (**Phase 27**).
- Niche geo/ML/HTML scalar helpers.

---

## 5. Done Looks Like (Outcome Gate)

- All listed higher-order array functions (including multi-array, captured columns, nested lambdas, and `Nullable` elements) match ClickHouse `27.1` identically in differential tests and expanded `0_stateless` suites (`0` timeouts, `0` regressions).
- Vectorized lambda evaluation scales cleanly over multi-million-element arrays.
