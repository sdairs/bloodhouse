# BloodHouse Phase 21 Plan — Higher-Order Lambdas, OLAP Rollups & Probabilistic Aggregates

> **Phase Scope & High-Level Charter** *(expand to wave-level briefs when kicking off the Phase 21 swarm)*
> **Depends On:** Phase 12 (`bh_plan` unified analyzer & function registry), Phase 13 (streaming pipeline), Phase 17 (`-State`/`-Merge` combinator framework)
> **Unblocks:** Broad day-to-day analytical SQL parity with ClickHouse 27.1 without chasing the 1,000+ function long tail.
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates + expanded ClickHouse `0_stateless` `v4` suite + differential SQL fuzzer (`--phase21`).

---

## 1. Phase Goal & Tight Scope

Add the **highest-leverage everyday ClickHouse SQL features** still deferred after Phase 14–19:
1. **Higher-order array lambdas (`->`):** `arrayMap`, `arrayFilter`, `arrayExists`, `arrayAll`, `arrayFirst`, `arrayCount`, `arrayReduce`, `arraySort(lambda, arr)`.
2. **OLAP grouping & set/filter modifiers:** `WITH ROLLUP`, `WITH CUBE`, `GROUPING SETS`, `WITH TOTALS`, `QUALIFY`, `DISTINCT ON (...)`, `INTERSECT` / `EXCEPT`.
3. **Core probabilistic & statistical aggregates:** `uniq` (HLL), `uniqCombined`, `topK`, `stddevPop` / `stddevSamp`, `varPop` / `varSamp`, `covar*`, `corr`, `groupBitAnd/Or/Xor`.
4. **High-value aggregate combinators:** `-Array`, `-ForEach`, `-OrNull`, `-OrDefault`.

**Out of scope:** Geo polygons/H3, crypto/ML/HTML-scraping functions, niche `removeGarbageParametersFromURL`-style helpers.

---

## 2. Grounded Technical Design

- **Lambdas (`packages/bh_ast`, `packages/bh_plan`, `packages/bh_funcs`):**
  - Add `->` token and `Expr.Lambda { params, body }`.
  - Bind lambda parameter types inside `bh_plan` (including captures of outer columns/expressions).
  - Execute vectorized across array offsets without per-row `Field` boxing where possible.
- **OLAP Grouping & Set Ops (`packages/bh_plan`, `packages/bh_exec`, `packages/bh_agg`):**
  - `ROLLUP` / `CUBE` / `GROUPING SETS` + `grouping(...)` function lowered through `bh_agg`.
  - `WITH TOTALS` computed cleanly from pre-`HAVING` / post-`HAVING` aggregate states.
  - `QUALIFY` filters window outputs cleanly via `bh_plan` (eliminating manual subquery wrappers).
  - `DISTINCT ON`, `INTERSECT [ALL|DISTINCT]`, `EXCEPT [ALL|DISTINCT]` built on Phase 13's spillable hash/sort operators.
- **Aggregates & Combinators (`packages/bh_agg`):**
  - Plug `uniq`, `uniqCombined`, `topK`, `stddev*`, `var*`, `covar*`, `corr`, `groupBit*` cleanly into the `bh_agg` registry (automatically gaining `-If`, `-State`, `-Merge`, and implicit merge!).
  - Implement generic `-Array`, `-ForEach`, `-OrNull`, and `-OrDefault` combinator wrappers.

---

## 3. Recommended Single-Job Subagent Waves

1. **Wave 21A — Lambda AST, Binder & Vectorized Array Higher-Order Functions.**
2. **Wave 21B — `ROLLUP` / `CUBE` / `GROUPING SETS` / `WITH TOTALS` & `QUALIFY`.**
3. **Wave 21C — `DISTINCT ON`, `INTERSECT` & `EXCEPT` (Spillable).**
4. **Wave 21D — Probabilistic/Stats Aggregates & `-Array`/`-ForEach`/`-OrNull`/`-OrDefault` Combinators.**
5. **Wave 21E — Expanded `0_stateless` `v4` Parity & Differential Fuzzer Gate.**

---

## 4. Acceptance Criteria & Proof Gate

- All listed lambda, OLAP grouping, set-op, aggregate, and combinator features match ClickHouse 27.1 in differential tests (`0` regressions on `v1`/`v2`/`v3`/fuzzers).
- Expanded `in_scope_v4.txt` `0_stateless` gate reaches high pass rate with `0` timeouts.
