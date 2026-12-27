# BloodHouse Phase 16.8 — `EvalCol` Expression Boundary, Typed Top-K, String/Regex Kernels & Planner Passes

> **Outcome Charter** *(Pre-Phase-17 foundational pass #3; defines **what** Phase 16.8 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 16.6 (`EXPLAIN ANALYZE`) and Phase 16.7 (fast zero-copy scans & multi-step `PREWHERE`)
> **Sets Up:** Zero-clone expression evaluation, zero-`Field` post-aggregation Top-K, single-pass multi-block concatenation, fast string/regex/SIMD kernels, and foundational SQL planner optimizations before **Phase 16.9** (hash aggregation & spill) and **Phase 25** (`ColumnConst`).

---

## 1. Goal

Eliminate hidden column deep-clones and constant scans in expression evaluation, remove boxed `Field` Top-K and quadratic block concatenation regressions introduced during Arc 2, accelerate hot SIMD/string/regex kernels, and land high-leverage foundational optimizer passes in `bh_plan`.

---

## 2. Focus & What We Want to Achieve

- **Borrowed & $O(1)$ Constant Expression Boundary (`bh_exec`, `bh_funcs`):**
  - Introduce a zero-copy expression evaluation value boundary (`EvalCol`: borrowed block column, owned intermediate column, or $O(1)$ scalar constant) between `eval_bound_expr` and `bh_funcs`, eliminating hidden full-column `StringColumn` clones on every chunk and removing full-column constant-detection scans (`col_is_const` / `string_col_is_constant`) on literal arguments.
  - Fix signed/unsigned constant-comparison SIMD dispatch (so non-negative integer literals execute SIMD on signed integer columns instead of falling back to scalar loops), add SIMD for remaining fixed-width numeric types, hoist operator/swap branching, and replace scalar zero-fill loops with bulk fills.
- **Zero-`Field` Typed Top-K, Pre-Materialization Top-K & Single-Pass `Block.concat_many` (`bh_exec`, `bh_agg`, `bh_types`):**
  - Eliminate boxed `Field` cloning and per-row `Vec<Field>` allocation in post-aggregation Top-K via hoisted typed primary-key threshold rejection and cross-worker `SharedTopKBound` sharing.
  - When `HAVING` is absent and `ORDER BY` targets raw aggregate/key columns, select the $\le K$ winning groups directly from `BucketState` / AoS tables before materializing remaining output columns — avoiding 100M-row block allocations for `LIMIT 10`.
  - Replace all quadratic repeated `Block.concat` loops across the execution engine with a single-pass pre-sized `Block.concat_many`.
- **String, `LIKE`, Regex & `MIN`/`MAX` Kernel Performance (`bh_funcs`, `bh_agg`):**
  - Add ARM64 NEON first+last byte scanning for short `LIKE` needles (`m <= 12`) and eliminate by-value 64 KiB lookup-table passing in Volnitsky search.
  - Add a possessive-quantifier pass, inline short-literal opcodes (`1–4 B`), and compiled regex/replacement caching to `bh_funcs_regex_fast` to eliminate unnecessary backtracking and per-chunk recompilation.
  - Skip the already-matched 8-byte prefix with word-at-a-time comparison in prefixed string `MIN`/`MAX` aggregation.
- **Foundational Planner & Optimizer Passes (`bh_plan`):**
  - Push `HAVING` and outer `WHERE` predicates on group keys through `Aggregate` and `Distinct` down into scans.
  - Strip constant and duplicate `GROUP BY` / `ORDER BY` keys in `bh_plan` (unlocking in-order aggregation and accurate `EXPLAIN`), prune dead `Project` items and unused `Aggregate` outputs, order residual/filter conjuncts by cost, push `LIMIT` into `UNION ALL` and `ReadInOrder` `Sort`, and normalize single-element `IN` to scalar equality.

---

## 3. What This Sets Up for Phase 16.9 & Later Phases

- **Phase 16.9 (`bh_agg` & Spill):** Hash-aggregation and spill improvements measure cleanly without boxed Top-K or quadratic concat noise distorting `Q15–Q18`, `Q32–Q35`, and `Q41`.
- **Phase 25 (`ColumnConst` & `LowCardinality`):** Promotes `EvalCol` constant-arg fast paths directly into full end-to-end `ColumnConst` propagation across storage, joins, aggregation, and formats.

---

## 4. Out of Scope

- Hash-table load factors, `ChunkedArena`, `StringHashMap`/`uniqExact` redesign, and external spill engine overhaul (**Phase 16.9**).
- Morsel-parallel joins, Runtime Join Filters, and Window engine optimizations (**Phase 16.10**).
- Full `ColumnData.Const` propagation and dictionary-native `LowCardinality` (**Phase 25**); PGO remains parked.

---

## 5. Done Looks Like (Outcome Gate)

- `Q32` In-Mem recovers and beats Phase 10 cleanly (`941 ms → ≤ 620 ms`), `Q41` recovers Phase 10 (`76 ms → ≤ 35 ms`), `Q28` drops substantially (`1,255 ms → ≤ 950 ms`), and `Q20_LZ4` drops further on NEON `LIKE` + zero-clone `EvalCol`.
- All new `bh_plan` optimizer passes (`HAVING`/group-key pushdown, constant key stripping, dead projection pruning, `LIMIT` pushdown) are verified via `EXPLAIN PLAN` and differential ClickHouse `27.1` parity tests.
- Zero regressions across all fast local gates (`blood check`, `blood lint`, `blood test --all-reaching`, `0_stateless` `v1`–`v4`, `fuzz_diff` 1,000 seeds, 200 ClickBench mutants, 1M ClickBench `43/43`) and 100M `zstd_t64` gate.
