# BloodHouse Phase 12 Plan — Unified Analyzer, Plan IR & Type/Scoping Foundation

> **Phase Scope & High-Level Charter** *(expand to wave-level briefs when kicking off the Phase 12 swarm)*
> **Depends On:** Phase 11 Complete (solid server, storage, and performance floor)
> **Unblocks:**
> - **Phase 13** (unified chunk-streaming execution pipeline built directly on the new Plan IR)
> - **Phase 14** (cost-aware hash `JOIN` reordering, pushdown, and subquery decorrelation)
> - **Phase 15–22** (clean semantic binding for `DEFAULT`/`MATERIALIZED`/`ALIAS`, `FINAL`, `MATERIALIZED VIEW`, `AggregateFunction`, skip indices, lambdas, `JSON`)
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates + expanded `0_stateless` `v3` parity (`oracle/run_stateless.py`) + `fuzz_diff.py` + `fuzz_clickbench_mutants.py` + 1× remote 100M `zstd_t64` regression check.
> **Frontier Note:** ClickHouse 26.10 **deleted the legacy pre-analyzer completely**. We build **one unified Analyzer & Plan IR** directly — no dual analyzer paths, no keeping the ad-hoc AST walkers around.

---

## 1. Phase Goal & Tight Scope

Kill the **Dual-Engine Cliff** at the planning/binding layer by replacing ad-hoc AST walking inside `packages/bh_exec/bh_exec_impl.blood` (17.1k LOC) with a clean **`packages/bh_plan` Analyzer/Binder + Logical/Physical Plan IR**, while fixing the foundational ClickHouse type, scoping, parser, and honesty bugs driving most of the `0_stateless` `v3` failures (`504/724` today).

**Out of scope:** Physical streaming pipeline execution (Phase 13), hash join rewrite (Phase 14), views/MVs/ALTER/lambdas (Phases 15–21).

---

## 2. Grounded Codebase Touchpoints & Key Design

- **New `packages/bh_plan` (Analyzer + Logical/Physical IR):**
  - Single-pass semantic binder resolving tables, databases, columns, qualified names, `USING` columns, CTEs, and ClickHouse global expression aliases **in every clause** (`JOIN ON`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, sibling `SELECT`, and nested/IN subqueries — fixing the 35 `unknown identifier` / `unknown table` errors where `Expr.Subquery` dropped CTEs and aliases).
  - Real `EXPLAIN AST|SYNTAX|PLAN|PIPELINE` printed directly from the executable Plan IR (replacing ad-hoc AST reconstruction at `bh_exec_impl.blood:16402-16725`).
- **Core Optimization Passes on the Logical IR:**
  - General **constant folding** (so `WHERE pk = 1 + 2` and `WHERE d >= toDate('2020-01-01') + 1` prune!).
  - **Predicate pushdown & projection pruning** across subqueries, CTEs, `UNION`s, and `JOIN`s (eliminating `resolve_join_source`'s `SELECT *` with `WHERE = None`).
  - Expanded **PK & partition pruning**: support `OR`, `LIKE 'prefix%'` / `startsWith`, monotonic functions (`toYYYYMM(d)`, `toDate(ts)`, `toStartOfHour`), and **wire `ScanRequest.partition_id_filter`** (`bh_storage.blood:97` is currently never populated by `bh_exec`).
- **Type-System & Expression Semantics Fixes (`packages/bh_types`, `packages/bh_funcs`, `packages/bh_ast`):**
  - Add **`DataType.Nothing`** (fixing `NULL` typed as `Nullable(UInt8)` and empty array `[]` hacks like `is_empty_array_literal_col`).
  - **Smallest-fit integer literal typing** (`UInt8`/`Int8` instead of hardcoded `UInt64`/`Int64`).
  - **First-class `Interval*` types** (replacing the `+`/`-` rewrite hack at `bh_exec_impl.blood:3556`, enabling `toIntervalMillisecond`/`toStartOfInterval`).
  - **Unified case-sensitivity-aware scalar function registry** (fixing `NULLIF`, `OcTet_lenGtH` and eliminating fragmented special-cases across `bh_funcs_impl.blood` / `bh_exec_impl.blood`).
  - Fix **`JOIN USING` bugs**: `a.*, b.*` visibility (`00050`, `00053`, `00702`) and unparenthesized multi-column `USING k1, k2` (`00055`, `00056`); fix `GROUP BY ALL` / `ORDER BY ALL` over JOINs/CTEs/subqueries.
- **Strict Honesty Pass (Zero Silent Syntax Drops):**
  - Eliminate silent discarding of `DEFAULT`/`MATERIALIZED`/`ALIAS`/`EPHEMERAL`/`TTL`/`INDEX`/`PROJECTION` (`bh_ast.blood:4166, 4181`), `LIMIT ... AFTER/UNTIL` (`:3236`), `GLOBAL` (`:3097`), and `OPTIMIZE DEDUPLICATE BY` (`:4447`). Return explicit ClickHouse error codes until implemented in their target phase.

---

## 3. Recommended Single-Job Subagent Waves

1. **Wave 12A — Type & Registry Foundations:** `DataType.Nothing`, smallest-fit integer literals, first-class `Interval*`, unified case-sensitivity function registry.
2. **Wave 12B — Parser & Honesty Fixes:** `USING k1, k2`, `IS [NOT] DISTINCT FROM`, explicit SQL `PREWHERE` parse, explicit errors for all currently-silently-dropped DDL/SQL clauses.
3. **Wave 12C — `bh_plan` Binder & CH Scoping:** Full alias/CTE/subquery/USING scope resolution, eliminating the ~10 manual recursive AST walkers in `bh_exec_impl.blood`.
4. **Wave 12D — Logical/Physical IR, Passes & Real `EXPLAIN`:** Constant folding, predicate/projection pushdown across CTEs/subqueries/JOINs, expanded PK & `partition_id_filter` pruning (`OR`, `LIKE` prefix, monotonic transforms), real `EXPLAIN PLAN`/`PIPELINE`.
5. **Wave 12E — `0_stateless` `v3` Parity Sweep & Regression Gate:** Clean up remaining high-value array/tuple/date/TZ/JSON semantics regressions and verify 100M `zstd_t64` parity.

---

## 4. Acceptance Criteria & Proof Gate

- `packages/bh_plan` is the **single** binding/planning entry point (no legacy AST-walker fallback); `EXPLAIN PLAN` prints the actual plan consumed by execution.
- `0` silently dropped SQL/DDL clauses anywhere in `bh_ast`.
- `oracle/run_stateless.py` (`v3`) pass rate rises from **`69.6%` (504/724)** to **`>85%`** with `0` timeouts and `0` regressions on `v1`/`v2`/fuzzers.
- `43/43` 100M ClickBench (`zstd_t64`) with zero performance regression vs Phase 10 baseline.
