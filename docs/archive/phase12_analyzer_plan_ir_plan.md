# BloodHouse Phase 12 Plan — Unified Analyzer, Plan IR & Type/Scoping Foundation

> **Phase Scope & Swarm-Ready Plan**
> **Depends On:** Phase 11 Complete (`243f80a` — concurrent streaming HTTP `:8123`, `KILL QUERY`, all 13 `system.*` tables, `1,021/1,021` unit tests, 100M `zstd_t64` `11.66 s` In-Mem / `20.97 s` 3 GiB Spill / `3.42 GiB` peak RSS)
> **Unblocks:**
> - **Phase 13** (unified chunk-streaming execution pipeline built directly on `bh_plan`'s `PhysicalPlan` IR)
> - **Phase 14** (cost-aware hash `JOIN` reordering, predicate pushdown, and subquery decorrelation)
> - **Phase 15–22** (clean semantic binding for `DEFAULT`/`MATERIALIZED`/`ALIAS`, `FINAL`, `MATERIALIZED VIEW`, `AggregateFunction`, skip indices, lambdas, `JSON`)
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates (~2 min) + honestly re-baselined `0_stateless` parity (`oracle/run_stateless.py`) + `fuzz_diff.py --seeds 1000` + `fuzz_clickbench_mutants.py --count 200` + 1M ClickBench (`43/43`) + **1× remote 100M `zstd_t64` regression check** (`--runs 1 --reuse-db`).
> **Frontier Note:** ClickHouse 26.9 made the new Analyzer mandatory (`enable_analyzer` obsolete) and ClickHouse 26.10 **deleted the legacy pre-analyzer completely**. We build **one unified `AST → QueryTree (Analyzer) → LogicalPlan → PhysicalPlan` stack** directly in `packages/bh_plan` — zero dual analyzer paths, zero legacy AST-walker fallbacks.

---

## 1. Phase Goal & What We Are Achieving

Kill the **Dual-Engine Cliff** at the planning and semantic-binding layer by replacing ~10 scattered ad-hoc AST walkers inside `packages/bh_exec/bh_exec_impl.blood` (17,790 LOC) and `packages/bh_exec/bh_exec_planner.blood` with a single, clean **`packages/bh_plan` Analyzer (`QueryTree`) + Logical/Physical Plan IR**, while fixing the foundational ClickHouse 27.1 type, scoping, pruning, parser, and honesty gaps driving the bulk of real `0_stateless` failures.

**Concrete outcomes:**
1. **Honest Type & Function Foundations (`bh_types`, `bh_funcs`):**
   - First-class `DataType.Nothing` (`NULL` → `Nullable(Nothing)`, `[]` → `Array(Nothing)` — deleting hacks like `is_empty_array_literal_col`).
   - Full ClickHouse 27.1 **smallest-fit integer literal typing** (`0..255` → `UInt8`, `-128..-1` → `Int8`, `256..65535` → `UInt16`, etc.) with proper CH arithmetic/modulo/comparison type promotion.
   - First-class **`Interval*` types** (`IntervalNanosecond` through `IntervalYear`), deleting the `+`/`-` AST rewrite hack at `bh_exec_impl.blood:2205-2245, 3556` and enabling `toIntervalMillisecond`/`toIntervalNanosecond`/`toStartOfInterval`.
   - **Unified case-sensitivity-aware function registry** in `bh_funcs` serving both dispatch and `system.functions` (fixing `NULLIF`, `OcTet_lenGtH`, `toIntervalNANOSECOND`, etc., and eliminating fragmented alias checks).
2. **Strict Honesty & Parser Fixes (`bh_ast`, `bh_catalog`, `bh_storage`, `bh_plan`):**
   - **Zero silently dropped clauses in `bh_ast`:** Parse `DEFAULT`/`MATERIALIZED`/`ALIAS`/`EPHEMERAL`/`TTL`/`INDEX`/`PROJECTION`/`CONSTRAINT`/`COMMENT` (`bh_ast.blood:4177-4205`), `GLOBAL` (`:3106`), `LIMIT ... AFTER/UNTIL` (`:3249`), and `OPTIMIZE ... DEDUPLICATE BY` (`:4455`) into explicit typed AST fields.
   - **Store `COMMENT '...'`** honestly on `TableSpec`/`ColumnDef` (persisted in `bh_catalog` and surfaced in `system.tables.comment` / `system.columns.comment`).
   - **Throw explicit `Code: 48 (NOT_IMPLEMENTED)`** in `bh_plan` for every unimplemented clause (`DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL`, `TTL`, `INDEX`, `PROJECTION`, `CONSTRAINT`, `GLOBAL JOIN`, `LIMIT AFTER/UNTIL`, `OPTIMIZE DEDUPLICATE BY`) until its target phase implements it.
   - **Honest Parity Re-Baseline:** Per `.agents/skills/bloodhouse-dev/SKILL.md`, remove the ~25 fake-passing Phase 15/19 DDL tests (`INDEX`/`DEFAULT`/`ALIAS`/`PROJECTION`/`CONSTRAINT`) and 15 Permanent Non-Goal tests (`Form`/`PCAP`/`Npy`/`GeoJSON`/`Log`/etc.) from `oracle/in_scope_v1..v3.txt` and emit clean `oracle/in_scope_v4.txt` so parity numbers reflect truthful progress.
   - **Missing SQL Syntax:** Unparenthesized multi-column `USING k1, k2` (`bh_ast.blood:3171-3192`), `IS [NOT] DISTINCT FROM`, explicit SQL `PREWHERE <expr>`, `EXPLAIN AST | SYNTAX | QUERY TREE | PLAN [indexes=1] | PIPELINE`, parenthesized `SELECT`/`WITH`/`UNION` edge cases, and `SHOW DATABASES LIKE ... LIMIT ...`.
3. **Unified Analyzer (`QueryTree`) & Scoping (`packages/bh_plan`):**
   - Single-pass semantic binder resolving databases, tables, columns, qualified names, `USING` columns (`a.*`, `b.*`, `a.k`, `b.k`, coalesced `k`), tuple/map/nested subcolumns, `ARRAY JOIN` aliases, `GROUP BY ALL` / `ORDER BY ALL`, CTEs, and ClickHouse global expression aliases **in every clause** (`JOIN ON`, `PREWHERE`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT BY`, sibling `SELECT`, and **nested/`IN` subqueries** — fixing the 35 `unknown identifier`/`unknown table` errors).
4. **Logical/Physical IR, Optimizations, Expanded Pruning & Real `EXPLAIN` (`packages/bh_plan`, `bh_storage`, `bh_mergetree`):**
   - General **constant folding** (pure deterministic expressions folded before pruning; volatile functions like `now()`/`today()`/`rand()`/`uptime()`/`currentDatabase()` never folded).
   - **Predicate pushdown & projection pruning** across subqueries, CTEs, `UNION`s, and `JOIN`s (eliminating `resolve_join_source`'s `SELECT *` with `WHERE = None`).
   - **Expanded PK & Partition Pruning:** Disjunctive (`OR`) PK branches (`ScanRequest.key_or_branches` + DNF mask union in `bh_mergetree/key_cond.blood`), `LIKE 'prefix%'` / `startsWith` → `[prefix, next_prefix)` bounds, monotonic functions (`toYYYYMM`, `toYear`, `toDate`, `toStartOf*`, `toUnixTimestamp`, constant shifts), and **multi-partition pruning via `ScanRequest.partition_ids: Option<Vec<str>>`** wired end-to-end.
   - **Real `EXPLAIN`** (`AST`, `SYNTAX`, `QUERY TREE`, `PLAN [indexes=1]`, `PIPELINE`) rendered directly from `bh_plan`'s actual bound `QueryTree` and executable `PhysicalPlan`, respecting active `current_db`.

**Explicitly out of scope:** Chunk-streaming physical operator pipeline & spillable `ORDER BY`/`DISTINCT`/`LIMIT BY`/`WINDOW` (Phase 13), parallel/spillable hash `JOIN` rewrite & `ASOF`/`EXISTS` (Phase 14), `DEFAULT`/`MATERIALIZED`/`ALIAS`/`ALTER TABLE` evaluation (Phase 15), `FINAL` / `DEDUPLICATE BY` (Phase 16), `AggregateFunction`/views/MVs (Phase 17), `DELETE`/`UPDATE`/`TTL` (Phase 18), skip indices (Phase 19), lambdas/rollups (Phase 21), modern `JSON` type (Phase 22).

---

## 2. Locked Design Decisions (Grounded in `main` @ `243f80a` & CH `27.1.1.1793`)

All line numbers, APIs, and semantics below were verified directly against `main` @ `243f80a` and `./oracle/bin/clickhouse` (`27.1.1.1793`).

### A. Verified Ground Truth & Current Defects
- **`packages/bh_exec/bh_exec_impl.blood` (17,790 LOC):**
  - Scattered ad-hoc AST walkers: `substitute_aliases` (`:3973`, drops `Expr.Subquery`!), `collect_aliases` (`:3938`), `collect_expr_columns` (`:4993`), `collect_query_columns` (`:5055`), `collect_where_columns` (`:5173`), `rewrite_size_subcolumns` (`:5651`), `extract_bounds` (`:4875`), `extract_in_sets` (`:16313`), and ad-hoc AST `EXPLAIN` (`:16450-16782`, which hardcodes `"default"` DB at `:16505` and omits `JOIN`/`CTE`/`UNION`/`WINDOW`/`PREWHERE`).
  - `Interval` `+`/`-` AST rewrite hack (`:2205-2245`, `:3556`) fails on `toIntervalMillisecond`, `toIntervalNanosecond`, `toStartOfInterval`, `toTypeName(toIntervalDay(1))`, and `LowCardinality(Interval*)`.
- **`packages/bh_exec/bh_exec_relational.blood` (1,319 LOC):**
  - `resolve_join_source` (`:1132-1190`) builds `scan_query(q)` with `projection: [Star]` and `where_clause: None` — disabling both projection pruning and predicate pushdown on every `JOIN`.
  - `is_empty_array_literal_col` (`:984-1025`) is a hack compensating for missing `DataType.Nothing`.
- **`packages/bh_exec/bh_exec_planner.blood` (308 LOC):**
  - Contains functional-dependency `GROUP BY` pruning (`fd_try_rewrite_derived_key`) and `detect_in_order_prefix_len`. Absorb into `packages/bh_plan` and delete `bh_exec_planner.blood`.
- **`packages/bh_ast/bh_ast.blood` (4,920 LOC):**
  - Silent drops at `:3106` (`GLOBAL`), `:3249-3261` (`LIMIT AFTER/UNTIL`), `:4177-4178` (`INDEX`/`CONSTRAINT`/`PROJECTION`), `:4199-4205` (`DEFAULT`/`MATERIALIZED`/`ALIAS`/`TTL`/`COMMENT`/`EPHEMERAL`), `:4455-4462` (`OPTIMIZE ... DEDUPLICATE BY`).
  - Unparenthesized `USING` (`:3171-3192`) parses only 1 identifier (`USING k1, k2` fails with `unknown table: default.k2` in `00055`/`00056`).
  - `IS [NOT] DISTINCT FROM` unparsed (fails `03214`, `04064`, `04099`).
  - `PREWHERE` reserved as keyword (`:1466`) but never parsed in `parse_select_core`.
  - `EXPLAIN` (`:4541-4575`) parses only `AST | PLAN | PIPELINE` (missing `SYNTAX` and `QUERY TREE`).
- **`packages/bh_storage/bh_storage.blood` (260 LOC) & `packages/bh_mergetree/`:**
  - `ScanRequest` (`bh_storage.blood:92-98`) supports only conjunctive `key_bounds` + `in_sets` and single `partition_id_filter: Option<str>` (never populated by `bh_exec`).
- **Empirical `0_stateless` `v3` audit (`oracle/compat_score.json`, `504/724` passing, `220` non-passing):**
  - **25** `unknown identifier`, **16** `unknown scalar function`, **10** `unknown table`, **3** `IS [NOT] DISTINCT FROM`, **22** parser syntax errors, **90** `output_mismatch` (dominated by `JOIN USING`, `DataType.Nothing`, smallest-fit int literals, `Interval*`, tuple/array/date comparisons, `LIMIT AFTER/UNTIL`×5).
  - **15** failures are Permanent Non-Goals (`Form`×6, `PCAP`×3, `Npy`×1, `GeoJSON`×1, `CSVWithNamesAndTypes`×1, `JSONCompactEachRow`×1, `Log`×2).
  - **25** currently-passing tests (`INDEX`×18, `DEFAULT`×3, `ALIAS`×2, `CONSTRAINT`×1, `PROJECTION`×1, incl. 6 in `v1`) only passed due to silent DDL dropping — must become honest `Code: 48` and be removed from `in_scope_v1..v4.txt`.

### B. ClickHouse 27.1 Semantics Verified Against `./oracle/bin/clickhouse`
- **Alias scoping:** `SELECT a + 1 AS b FROM (SELECT 1 AS a) WHERE b = 2` → valid (`2`); `SELECT a + 1 AS b, b * 10 AS c FROM ...` → valid (`2, 20`); scalar `WITH` & `SELECT` aliases are visible across `JOIN ON`, `PREWHERE`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT BY`, sibling `SELECT`, and subqueries where unambiguous; source column wins over circular self-alias (`SELECT a + 1 AS a FROM t WHERE a > 0` resolves `a` inside `a + 1` to source `t.a`). Qualified `t.col` resolves to table `t`'s schema, never to a top-level expression alias.
- **Type literals & `Nothing`:**
  - `toTypeName(NULL)` = `Nullable(Nothing)`
  - `toTypeName([])` = `Array(Nothing)`
  - `toTypeName(1)` = `UInt8`, `toTypeName(255)` = `UInt8`, `toTypeName(256)` = `UInt16`, `toTypeName(65536)` = `UInt32`, `toTypeName(4294967296)` = `UInt64`
  - `toTypeName(-1)` = `Int8`, `toTypeName(-128)` = `Int8`, `toTypeName(-129)` = `Int16`, `toTypeName(-32769)` = `Int32`, `toTypeName(-2147483649)` = `Int64`
  - `toTypeName(toIntervalDay(1))` = `IntervalDay`
  - Supertype rules: `supertype(Nothing, T) = T`, `supertype(Nullable(Nothing), T) = Nullable(T)`, `supertype(Array(Nothing), Array(T)) = Array(T)`, `supertype(UInt8, UInt8) = UInt8`, arithmetic widening (`plus`/`minus`/`multiply` widen by 1 step up to 64-bit; `modulo` preserves divisor width / promotes signed+unsigned per CH 27.1 rules).
- **`JOIN USING` visibility:** Coalesced key `k` appears once in unqualified `*` output (at its left-side position); `a.*` emits left table's columns (including `a.k`), `b.*` emits right table's columns (including `b.k`); qualified `a.k` and `b.k` remain accessible even when `k` is coalesced.
- **`EXPLAIN` formats (CH 27.1):**
  - `EXPLAIN AST`: indented AST dump
  - `EXPLAIN SYNTAX`: canonical SQL reconstruction from AST/normalized query
  - `EXPLAIN QUERY TREE`: bound semantic tree (`QUERY id: ...`, `PROJECTION COLUMNS`, `PROJECTION`, `JOIN TREE`, `PREWHERE`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT` with resolved `result_type` and `source_id`)
  - `EXPLAIN PLAN [indexes=1]`: executable `PhysicalPlan` tree (`Expression`, `Limit`, `Sorting`, `Distinct`, `Aggregating`, `Filter`, `Join`, `ArrayJoin`, `Union`, `ReadFromMergeTree` / `ReadFromSystemTable` / `ReadFromTableFunction` / `ReadFromSubquery` / `ReadFromSystemOne`, with real `PrimaryKey` condition, `Partition` pruning, `Parts: sel/total`, `Granules: sel/total`, `Prewhere`, `LateMaterialization`)
  - `EXPLAIN PIPELINE`: processor graph derived directly from `PhysicalPlan`

### C. Package DAG & `packages/bh_plan` Contract (Phase 13 & 14 Ready)
- **Acyclic dependency placement:**
  ```
  bh_types, bh_ast, bh_funcs, bh_storage
                    │
                    ▼
                 bh_plan   (zero deps on bh_exec, bh_mergetree, bh_formats, bh_http)
                    │
                    ▼
                 bh_exec
  ```
- **Read-only metadata seam (`PlanCatalog` service in `bh_plan`):**
  - `bh_plan` resolves schemas through `TableStore` + a tiny `SystemTableCatalog` callback/service (provided by `bh_exec_system.blood` so `system.*` schemas live in one place, never duplicated!).
- **Three clean layers inside `packages/bh_plan`:**
  1. **Analyzer / `QueryTree` (`types.blood`, `binder.blood`):** `BoundStmt`, `BoundSelect`, `BoundExpr` (typed, resolved `ColumnRef { source_id, col_idx, name, qualifier }`, `Constant(Field, DataType)`, canonical `FuncCall`, `AggCall`, `WindowCall`, `Subquery`, `InSubquery`, `IsDistinctFrom`), `BoundSource` (`MergeTree`, `Memory`, `Null`, `System`, `TableFunction`, `Cte`, `Subquery`, `Join`, `One`).
  2. **Logical Plan (`logical.blood`, `optimizer.blood`):** `LogicalPlan` tree (`Scan`, `SystemScan`, `TableFuncScan`, `One`, `Filter`, `Project`, `ArrayJoin`, `Join`, `Aggregate`, `Window`, `Distinct`, `Sort`, `LimitBy`, `Limit`, `Union`) — passes run cleanly over this tree (constant folding, predicate pushdown, projection pruning).
  3. **Physical Plan (`physical.blood`, `pruning.blood`, `explain.blood`):** `PhysicalPlan` tree carrying exact execution decisions:
     - `ScanSpec` (`db`, `table`, `projected_columns`, `prewhere_expr`, `prewhere_cols`, `late_mat_cols`, `size_subcols`, `scan_req: bh_storage.ScanRequest` with `key_or_branches` + `partition_ids`)
     - `AggSpec` (grouping keys, FD-pruned derived keys, `in_order_prefix_len`, aggregate defs, `ScalarFastCount` eligibility)
     - `SortSpec` (`TopKHeap` / `ReadInOrder` / `FullSort`)
     - `JoinSpec` (`kind`, `strictness`, `using_cols`, `equi_keys`, `residual_expr`, `output_schema` — ready for Phase 14's Robin Hood hash join without changing IR!)
     - `PlanError { code: u32, msg: str }` mapping directly to ClickHouse error codes (`47`, `46`, `60`, `48`, `184`, `36`, `352`).

### D. `ScanRequest` Disjunctive PK & Multi-Partition Contract (`bh_storage` + `bh_mergetree`)
- Add to `packages/bh_storage/bh_storage.blood`:
  ```blood
  /// One conjunctive branch inside a DNF primary-key filter.
  pub struct KeyBranch {
      pub bounds: Vec<KeyBound>
      pub in_sets: Vec<KeyInSet> = []
  }

  pub struct ScanRequest {
      pub projected_columns: Vec<str>
      pub key_bounds: Vec<KeyBound>
      pub in_sets: Vec<KeyInSet> = []
      pub key_or_branches: Vec<KeyBranch> = []
      pub limit: Option<u64>
      pub partition_ids: Option<Vec<str>> = .None
  }
  ```
- **Semantics in `bh_mergetree`:**
  - When `key_or_branches` is non-empty, `select_granules_dnf` runs `select_granules_with_in` on each branch and computes the **boolean OR (union)** of granule masks (and part `minmax` pruning drops a part only if **every** branch is rejected by `minmax`). If any branch is empty/unconstrained, pruning conservatively keeps all granules (never false-negatives!).
  - When `partition_ids` is `Some(ids)`, `plan_one_part` keeps part `p` iff `ids.contains(p.partition_id)` (empty `Some([])` prunes all parts cleanly).
- **`ColumnDef.comment` & `TableSpec.comment`:** Add `pub comment: str = ""` to `bh_storage.ColumnDef` and `bh_storage.TableSpec`, persisted by `bh_catalog` and returned by `system.columns.comment` / `system.tables.comment`.

---

## 3. Acceptance Criteria

Phase 12 is complete when **all** of the following are demonstrated and automated:

1. **Single Unified Analyzer & Plan IR (Zero Legacy Fallback):**
   - `packages/bh_plan` is the **only** binding/planning entry point for `SELECT`, `EXPLAIN`, and `INSERT ... SELECT`.
   - `packages/bh_exec/bh_exec_planner.blood` is deleted; legacy ad-hoc AST walkers (`substitute_aliases`, `collect_query_columns`, `extract_bounds`, `extract_in_sets`, `rewrite_size_subcolumns`, ad-hoc `build_explain_block`, `interval_call_fn` rewrite hack, `is_empty_array_literal_col`) are deleted from `bh_exec`.
   - `EXPLAIN AST | SYNTAX | QUERY TREE | PLAN [indexes=1] | PIPELINE` all render directly from `bh_plan`'s actual AST, bound `QueryTree`, and executable `PhysicalPlan` (using active `current_db`, reporting exact pruned parts/granules).
2. **Type System, Intervals & Unified Function Registry:**
   - `DataType.Nothing` works end-to-end (`toTypeName(NULL)` = `Nullable(Nothing)`, `toTypeName([])` = `Array(Nothing)`, clean coercion in `UNION`/`coalesce`/`if`/`multiIf`).
   - Smallest-fit integer literals (`1` → `UInt8`, `-1` → `Int8`, `256` → `UInt16`, etc.) and CH 27.1 arithmetic/modulo widening match `./oracle/bin/clickhouse`.
   - First-class `IntervalNanosecond`..`IntervalYear` types work with date/datetime arithmetic, `toStartOfInterval`, `toTypeName`, and `LowCardinality(Interval*)`.
   - Single case-sensitivity-aware function registry drives both dispatch and `system.functions` (`NULLIF`, `OcTet_lenGtH`, `toIntervalNANOSECOND` work; case-sensitive functions remain case-sensitive).
3. **Full ClickHouse Scoping, Pushdown & Expanded Pruning:**
   - Global expression aliases, CTEs, and qualified names resolve cleanly across `JOIN ON`, `PREWHERE`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT BY`, sibling `SELECT`, and nested/`IN` subqueries.
   - `JOIN USING k1, k2` (parenthesized and unparenthesized) and `a.*`/`b.*`/`a.k`/`b.k` visibility match CH 27.1 (`00050`, `00053`, `00055`, `00056`, `00702`, `05259`).
   - `IS [NOT] DISTINCT FROM` and explicit SQL `PREWHERE` parse, bind, and execute cleanly.
   - Constant folding, predicate pushdown, and projection pruning operate across CTEs, subqueries, `UNION`s, and `JOIN`s (verified by unit tests + `EXPLAIN PLAN` showing pushed filters & pruned columns on join inputs).
   - Expanded PK pruning (`OR`, `LIKE 'prefix%'` / `startsWith`, monotonic functions `toYYYYMM`/`toDate`/`toStartOfHour`/etc.) and multi-partition pruning (`ScanRequest.partition_ids`) visibly prune parts & granules in `EXPLAIN PLAN indexes=1` and execution `ScanStats`.
4. **Strict Honesty & Truthful Parity Scoreboard:**
   - `0` silently dropped SQL/DDL clauses anywhere in `bh_ast`.
   - `COMMENT '...'` is stored and exposed in `system.tables`/`system.columns`; all unimplemented clauses (`DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL`, `TTL`, `INDEX`, `PROJECTION`, `CONSTRAINT`, `GLOBAL JOIN`, `LIMIT AFTER/UNTIL`, `OPTIMIZE DEDUPLICATE BY`) return explicit `Code: 48 (NOT_IMPLEMENTED)`.
   - Historical `oracle/in_scope_v1..v3.txt` re-baselined honestly (removing fake-passing Phase 15/19 DDL lies and Permanent Non-Goals) and clean **`oracle/in_scope_v4.txt`** generated via updated `oracle/classify_stateless.py`.
   - **`>85%`** pass rate on clean `in_scope_v4.txt` with **`0` timeouts** and **`0` genuine regressions** on genuinely passing tests or fuzzers (`fuzz_diff.py --seeds 1000`, `fuzz_clickbench_mutants.py --count 200`).
5. **Zero Performance Regression on 100M ClickBench:**
   - `43/43` exact pass on 1M local and 100M `zstd_t64` remote (`bench_identical_parts.sh --codec zstd_t64 --mode both --runs 1 --reuse-db`), `≤ 3.50 GiB` spill RSS, zero latency regression vs Phase 11 (`11.66 s` In-Mem / `20.97 s` Spill) and Phase 10 (`12.28 s` / `21.36 s`).

---

## 4. Swarm Execution Plan (Disjoint Worktrees, 20–35 Turns Per Worker)

Per `.agents/skills/bloodhouse-dev/SKILL.md` and `opencode-workers`:
- Open `worker_board(repo="/home/al/bloodhouse")` once per wave.
- Give every parallel `worker_run` a distinct `worktree` (`oc/<job>`).
- Scope every worker to **disjoint files** and **20–35 turns (~4–8 min)** — never bundle unrelated cross-cutting subsystems into one worker.
- Workers iterate with `blood test packages/<touched_pkg> -k <filter> --format=compact` and run `blood check && blood lint packages/<touched_pkg>` once before committing.
- Never run `ssh rust-worker` from inside workers; the orchestrator runs the 1× remote 100M check at the final gate.

### Wave 12A — Core Type-Enum Plumbing (1 Focused Sequenced Worker — Unblocks Zero-Conflict Parallel Waves)
*Because `DataType`, `Field`, and `ColumnData` are matched exhaustively across 10 packages, landing the enum variants and core `bh_types` helpers first eliminates merge conflicts across Waves 12B–12D.*

| Job | Worktree | Owner Files | Single Clear Deliverable |
|---|---|---|---|
| **12a-types-core** | `p12a-types-core` | `packages/bh_types/*` + minimal exhaustive `match` arms in `bh_part_format`, `bh_formats`, `bh_arrow`, `bh_parquet`, `bh_mergetree`, `bh_funcs`, `bh_agg`, `bh_exec` | Add `DataType.Nothing`, `IntervalKind` (`Nanosecond`..`Year`), `DataType.Interval(IntervalKind)`, `Field.Interval { kind, value }`, `ColumnData.Nothing(u64)`, `ColumnData.Interval { kind, values }`; add `type_name`/`parse_type`, `smallest_int_type_u64`/`i64`, `supertype` rules (`Nothing` + `Interval` + smallest-fit integers), and `ColumnData` cloning/take/fill/formatting (`\N` for `Nullable(Nothing)`, integer value for `Interval*`); add exhaustive match arms across downstream packages so `blood check && blood test packages/bh_types` passes 100%. |

### Wave 12B — Foundations in Parallel (4 Disjoint Workers, Zero File Overlap)
*Starts after Wave 12A merges cleanly.*

| Job | Worktree | Owner Files (Disjoint) | Single Clear Deliverable |
|---|---|---|---|
| **12b-funcs-registry** | `p12b-funcs-registry` | `packages/bh_funcs/*` | Build unified case-sensitivity-aware function registry in `bh_funcs` (single canonical catalog table driving both dispatch and `list_functions()` for `system.functions`; fixes `NULLIF`, `OcTet_lenGtH`, `toIntervalNANOSECOND`, etc.); implement first-class `Interval*` functions (`toIntervalNanosecond`..`toIntervalYear`, `Date`/`Date32`/`DateTime`/`DateTime64` ± `Interval*`, `toStartOfInterval` incl. origin & sub-second scales); implement `DataType.Nothing` & full CH 27.1 smallest-fit integer arithmetic/modulo/hex promotion rules; add high-value `v3` scalar functions (`toDecimal32/64/128OrZero/OrNull`, `toDateTime64OrDefault`, `JSONExtractKeys`, `JSONExtractStringCaseInsensitive`) + unit tests. |
| **12b-ast-honesty** | `p12b-ast-honesty` | `packages/bh_ast/bh_ast.blood`, `packages/bh_ast/bh_ast_tests.blood` | Eliminate **every** silent syntax drop by parsing into explicit AST fields: `ColumnDefaultKind` (`Default`/`Materialized`/`Alias`/`Ephemeral`), `ColumnDef.{default_kind, default_expr, ttl_expr, comment}`, `CreateTableStmt.{indices, projections, constraints, table_ttl, table_comment}`, `JoinClause.is_global`, `SelectQuery.{prewhere, limit_after, limit_until}`, `OptimizeTable.deduplicate_by`; fix unparenthesized multi-column `USING k1, k2`; add `BinaryOp.IsDistinctFrom` / `IsNotDistinctFrom`; parse SQL `PREWHERE <expr>`; add `ExplainKind.Syntax` & `ExplainKind.QueryTree` + explain options (`header`, `actions`, `indexes`); fix parenthesized `SELECT`/`WITH`/`UNION`, trailing comma in `CREATE TABLE`, `SHOW DATABASES LIKE ... LIMIT ...`; update `bh_ast_tests.blood:802` to assert captured fields. |
| **12b-storage-pruning** | `p12b-storage-pruning` | `packages/bh_storage/bh_storage.blood`, `packages/bh_mergetree/key_cond.blood`, `packages/bh_mergetree/key_cond_tests.blood`, `packages/bh_mergetree/bh_mergetree.blood`, `packages/bh_mergetree/partition_tests.blood`, `packages/bh_catalog/bh_catalog.blood`, `packages/bh_catalog/bh_catalog_tests.blood` | Add `KeyBranch`, `ScanRequest.key_or_branches: Vec<KeyBranch>`, replace `partition_id_filter: Option<str>` with `partition_ids: Option<Vec<str>>`; add `comment: str = ""` on `ColumnDef`/`TableSpec` persisted by `bh_catalog`; implement `select_granules_dnf` (union of branch granule masks + conservative fallback on unconstrained branch) and DNF `minmax` + `partition_ids` filtering in `plan_one_part`; add unit tests for `OR` PK pruning, multi-partition filtering, and `COMMENT` persistence. |
| **12b-plan-scaffold** | `p12b-plan-scaffold` | `workspace.blood`, `packages/bh_plan/package.blood` (new), `packages/bh_plan/bh_plan.blood` (new), `packages/bh_plan/ir.blood` (new), `packages/bh_plan/ir_tests.blood` (new) | Register new `packages/bh_plan` (`deps: [bh_types, bh_ast, bh_funcs, bh_storage]`); define `PlanError`, `SystemTableCatalog` service, `QueryTree` (`BoundStmt`, `BoundSelect`, `BoundExpr`, `BoundSource`, `BoundJoin`, `ColumnRef`, `Scope`), `LogicalPlan`, `PhysicalPlan` (`ScanSpec`, `AggSpec`, `SortSpec`, `JoinSpec`, `ExplainMode`), and public entry signatures (`analyze_statement`, `build_logical_plan`, `optimize_plan`, `plan_statement`) + IR construction/cloning tests. |

### Wave 12C — `bh_plan` Analyzer, Optimizer, Pruning & `EXPLAIN` (3 Parallel Disjoint Workers inside `packages/bh_plan/`)
*Starts after Wave 12B merges cleanly.*

| Job | Worktree | Owner Files (Disjoint) | Single Clear Deliverable |
|---|---|---|---|
| **12c-plan-binder** | `p12c-plan-binder` | `packages/bh_plan/binder.blood` (new), `packages/bh_plan/binder_tests.blood` (new) | Implement single-pass CH 27.1 Analyzer (`analyze_statement` / `analyze_select`): (1) **Strict Honesty** returning `Code: 48` for unimplemented `DEFAULT`/`MATERIALIZED`/`ALIAS`/`EPHEMERAL`/`TTL`/`INDEX`/`PROJECTION`/`CONSTRAINT`/`GLOBAL`/`LIMIT AFTER|UNTIL`/`DEDUPLICATE BY`; (2) full ClickHouse global expression alias, `WITH` CTE, and scalar alias scoping across `JOIN ON`, `PREWHERE`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT BY`, sibling `SELECT`, and **nested/`IN` subqueries**; (3) full `JOIN USING` & `a.*`/`b.*` star expansion; (4) `GROUP BY ALL` / `ORDER BY ALL` + positional ordinals; (5) tuple/map/nested subcolumn & `ARRAY JOIN` resolution; (6) smallest-fit integer literal typing + `DataType.Nothing` & `Interval*` type inference + comprehensive binder unit tests. |
| **12c-plan-optimizer** | `p12c-plan-optimizer` | `packages/bh_plan/logical.blood` (new), `packages/bh_plan/optimizer.blood` (new), `packages/bh_plan/optimizer_tests.blood` (new) | Translate `BoundSelect` → `LogicalPlan` → optimized `LogicalPlan` → `PhysicalPlan`: (1) general **constant folding** via `bh_funcs.Functions` (excluding volatile functions `now`/`today`/`rand`/`uptime`/`version`/`timezone`/`currentDatabase`); (2) **predicate pushdown** across `Project`, `Subquery`, `CTE`, `UNION`, and `JOIN` (join-kind-safe); (3) **projection pruning** top-down across `Project`, `Subquery`, `CTE`, `UNION`, and `JOIN`; (4) explicit `PREWHERE` + auto-`PREWHERE` / late-materialization / `__size__:` subcolumn rewrite + FD `GROUP BY` pruning & in-order prefix detection (migrated from `bh_exec_planner.blood`) + optimizer tests. |
| **12c-plan-pruning-explain** | `p12c-plan-pruning-explain` | `packages/bh_plan/pruning.blood` (new), `packages/bh_plan/explain.blood` (new), `packages/bh_plan/pruning_explain_tests.blood` (new) | Implement (1) **expanded PK pruning** into `ScanRequest.key_or_branches` (`AND`/`OR` DNF capped at 64 branches, `=`, `!=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `LIKE 'prefix%'` & `startsWith` → `[prefix, next_prefix)` bounds, monotonic functions `toYYYYMM`/`toYear`/`toDate`/`toStartOf*`/`toUnixTimestamp`/constant shifts); (2) **partition pruning** populating `ScanRequest.partition_ids` from `PARTITION BY` + active parts; (3) real **`EXPLAIN`** renderers (`AST`, `SYNTAX`, `QUERY TREE`, `PLAN [indexes=1]`, `PIPELINE`) driven directly from `QueryTree` and `PhysicalPlan` using active `current_db` + unit tests. |

### Wave 12D — Wire `bh_plan` as Single Planning Entry Point in `bh_exec` & Retire Legacy Walkers (2 Disjoint Workers)
*Starts after Wave 12C merges cleanly.*

| Job | Worktree | Owner Files (Disjoint) | Single Clear Deliverable |
|---|---|---|---|
| **12d-exec-wire** | `p12d-exec-wire` | `packages/bh_exec/package.blood`, `packages/bh_exec/bh_exec_impl.blood`, `packages/bh_exec/bh_exec_relational.blood`, `packages/bh_exec/bh_exec_system.blood`, `packages/bh_exec/bh_exec_tests.blood`, delete `packages/bh_exec/bh_exec_planner.blood` & `bh_exec_planner_tests.blood` (moved to `bh_plan`) | Add `bh_plan` dep to `bh_exec`; provide `SystemTableCatalog` layer from `bh_exec_system.blood` and expose `TableSpec.comment`/`ColumnDef.comment` in `system.tables`/`system.columns`; route **every** `SELECT`, `EXPLAIN`, and `INSERT ... SELECT` through `bh_plan.plan_statement` (single path, zero legacy fallback); execute `PhysicalPlan` scans with pushed predicates, pruned projections, `ScanRequest.key_or_branches`, `ScanRequest.partition_ids`, and explicit SQL `PREWHERE`; wire smallest-fit literal eval, `DataType.Nothing`, `Interval*`, `IS [NOT] DISTINCT FROM`, and `resolve_join_source` using planned sub-scans (eliminating `SELECT * WHERE None`); **delete** legacy `substitute_aliases`, `collect_*_columns`, `rewrite_size_subcolumns`, `extract_bounds`/`in_sets`, ad-hoc `build_explain_block`, `interval_call_fn` rewrite hack, and `is_empty_array_literal_col`. |
| **12d-exec-join-using** | `p12d-exec-join-using` | `packages/bh_exec/bh_exec_join.blood`, `packages/bh_exec/bh_exec_join_tests.blood` | Update `bh_exec_join.blood` to consume bound `JoinSpec` from `bh_plan`: fix `USING` column layout so coalesced unqualified `k` + qualified `a.k`/`b.k` + `a.*`/`b.*` match CH 27.1 (`00050`, `00053`, `00055`, `00056`, `00702`, `05139`, `05259`), support `IS [NOT] DISTINCT FROM` in join ON/residuals (`03214`, `04064`, `04099`), and support `GROUP BY ALL`/`ORDER BY ALL` over joins + unit tests. |

### Wave 12E — Honest Parity Re-Baseline, `0_stateless` Sweep & E2E Proofs (2 Disjoint Workers)
*Starts after Wave 12D merges cleanly.*

| Job | Worktree | Owner Files (Disjoint) | Single Clear Deliverable |
|---|---|---|---|
| **12e-honest-baseline** | `p12e-honest-baseline` | `oracle/classify_stateless.py`, `oracle/in_scope_v1.txt`, `oracle/in_scope_v2.txt`, `oracle/in_scope_v3.txt`, `oracle/in_scope_v4.txt` (new), `oracle/classification_summary.json` | Update `oracle/classify_stateless.py` to honestly exclude Permanent Non-Goals (`Form`, `PCAP`, `Npy`, `GeoJSON`, `CSVWithNamesAndTypes`, `JSONCompactEachRow`, `Log`, `BACKUP`) and unimplemented Phase 15/18/19 DDL/SQL (`DEFAULT`/`MATERIALIZED`/`ALIAS`/`EPHEMERAL`/`TTL`/`INDEX`/`PROJECTION`/`CONSTRAINT`/`LIMIT AFTER|UNTIL`); re-baseline `in_scope_v1..v3.txt` removing fake-pass lies and generate clean **`in_scope_v4.txt`**; verify selected tests against `./oracle/bin/clickhouse`. |
| **12e-parity-sweep** | `p12e-parity-sweep` | `packages/bh_plan/plan_e2e_tests.blood` (new), targeted fixes in `bh_plan`, `bh_funcs`, `bh_exec`, `bh_types` | Run `oracle/run_stateless.py` against `in_scope_v4.txt`, diagnose & fix remaining high-leverage in-scope failures (tuple/array/map coercion & comparison, `untuple`, `Date`/`Date32`/`DateTime64` comparisons & TZ preservation, `LowCardinality` return types, JSONExtract edge cases) until `in_scope_v4.txt` exceeds **`85%`** with `0` timeouts; add end-to-end Phase 12 proof tests (`OR`/prefix/monotonic PK pruning, `partition_ids` pruning, CTE/subquery alias scoping, `EXPLAIN QUERY TREE`/`PLAN`/`SYNTAX`/`PIPELINE`, strict honesty `Code: 48` assertions). |

**Orchestrator Final Gate (after Wave 12E merges):** Run all local gates (~2 min) + **1× remote 100M `zstd_t64` regression check** (`bench_identical_parts.sh --codec zstd_t64 --mode both --runs 1 --reuse-db`) on `rust-worker` + update `docs/ROADMAP.md` marking Phase 12 complete (documenting exact `v1`–`v4` honest parity numbers and 100M check).

---

## 5. Final Phase 12 Release Gates

| # | Gate | Target |
|---:|---|---|
| 1 | `blood check && blood lint packages apps` | `0` errors / `0` warnings |
| 2 | `blood test --all-reaching --format=compact` | 100% pass (`0` failed), incl. `bh_plan` & honesty tests |
| 3 | Local release builds (`bloodhouse-local`, `bloodhouse-server`) | Clean `--release --opt 3 --lto thin` |
| 4 | Strict Honesty & Single-Path Audit | `0` silent drops in `bh_ast`; `bh_plan` is sole planner (`bh_exec_planner.blood` & legacy AST walkers deleted); `EXPLAIN QUERY TREE`/`PLAN`/`SYNTAX`/`PIPELINE` driven by `bh_plan` |
| 5 | Honest `0_stateless` Parity (`oracle/run_stateless.py`) | **`>85%`** on clean `in_scope_v4.txt`, `0` timeouts, `0` genuine regressions on re-baselined `v1`/`v2`/`v3` (raw `v3` also logged for transparency) |
| 6 | Differential Fuzzers & 1M ClickBench | `fuzz_diff.py --seeds 1000` (`0` regressions), `fuzz_clickbench_mutants.py --count 200` (`200/200`), 1M ClickBench (`43/43`) |
| 7 | **1× Remote 100M `zstd_t64` Regression Check** (`bench_identical_parts.sh --codec zstd_t64 --mode both --runs 1 --reuse-db`) | `43/43` exact pass, `≤ 3.50 GiB` spill RSS, zero latency regression vs Phase 11 (`11.66 s` In-Mem / `20.97 s` Spill) & Phase 10 (`12.28 s` / `21.36 s`) |
