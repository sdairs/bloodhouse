# Milestone — Standard Analytical SQL Core (ClickHouse 27.1 Parity)

> WHAT-level capability map for ClickHouse `27.1.1.1793` parity in core relational and analytical SQL. Defines **what ClickHouse 27.1 supports that BloodHouse is missing or buggy on**, grouped by shared capability and dependency — intentionally omits code-level implementation design.

---

## Focus

Reach functional and semantic parity with **ClickHouse `27.1.1.1793`** across core relational and analytical SQL — matching *what* ClickHouse supports and its external contract (syntax, settings, edge cases, error codes), while staying free to reimplement execution cleaner, memory-bounded, and faster. Features that exist in ANSI SQL but are **not** supported by ClickHouse 27.1 are intentionally excluded.

---

## Worklist (Grouped & Dependency-Ordered)

### Group 1 — Correctness & Parity Fixes on Existing Features *(Independent)*

1. **`RANGE` window frames with `INTERVAL` units** *(Done)*
   - Honor interval units (`DAY`, `WEEK`, `MONTH`, `QUARTER`, `YEAR`, and sub-day on `DateTime`) across `Date`, `Date32`, and `DateTime` in `ASC` and `DESC`, including calendar arithmetic, out-of-type-range bounds, unit-aware frame deduplication, and CH 27.1 unit/type rejections (`DateTime64`, sub-day on `Date`, month/year on `DateTime`, non-temporal keys, DST `DAY` on `DateTime`).
   - Fix `Date32` negative-value and `Decimal` scale handling in `RANGE` offsets.
2. **Single evaluation of `CASE <operand> WHEN ...`**
   - Evaluate `<operand>` once per row instead of cloning per `WHEN` branch, matching CH 27.1 semantics (`CASE NULL WHEN NULL` matches; `Nullable` operands match cleanly).
3. **Bounded-memory spill for large `CROSS` & non-equi joins**
   - Eliminate full-build reload in spilled nested-loop join mode so large `CROSS` and non-equi joins remain memory-bounded (also protects decorrelated non-equi subqueries in Group 3).
4. **Join scoping, self-join qualifiers & `USING` parity**
   - Match CH 27.1 `USING` `SELECT *` output order (`USING` keys first in `USING (...)` order, then remaining left columns, then remaining right columns).
   - Thread `join_use_nulls` consistently through binder and executor for outer joins, composite `USING` keys, and qualified stars (`a.*`, `b.*`).
   - Match CH 27.1 self-join qualifier and duplicate-column rules (`03604`, `03716`, `05259`).
5. **Existing subquery parity fixes**
   - Exclude ungrouped aggregates and `QUALIFY` from the `EXISTS` equi fast path, and add memory-budget spill parity to it.
   - Return typed `Tuple(...)` / `Nullable(Tuple(...))` for multi-column uncorrelated scalar subqueries, and match CH's `Nullable(T)` static typing for scalar subqueries.
   - Include `QUALIFY` in subquery correlation/source-ID tracking.
6. **Remaining `in_scope_v4` relational `0_stateless` fixes (~24 failing tests)**
   - Close existing core failures: `WITH`/alias scoping (`00490`, `03041`, `04204`), join/outer-join identifier & inequality edge cases (`01938`, `03065`, `03370`, `03571`, `03604`, `04327`, `05139`), condition pushdown timeout (`03171`), negative `LIMIT`/`OFFSET` aggregation (`04055`), `IS DISTINCT FROM` composite-type syntax (`04099`), `FROM`-first `SELECT` (`02417`), and `VALUES` table-function/keyword edge cases (`02316`, `04209`).

---

### Group 2 — Set Operations (`UNION`, `INTERSECT`, `EXCEPT`)

7. **Set-op branch scope isolation, default-mode settings & error parity**
   - Prevent branch-1 `SELECT`/clause aliases from leaking into sibling branches while preserving CH 27.1 query-level `WITH` CTE & scalar-alias visibility across branches and branch-local `WITH` isolation.
   - Match CH 27.1 default modes & error codes: `union_default_mode = ''` (bare `UNION` → `Code: 558`), `intersect_default_mode = 'ALL'`, `except_default_mode = 'ALL'`, column-count mismatches `Code: 258` (`UNION`) and `Code: 596` (`INTERSECT`/`EXCEPT`).
   - Preserve CH 27.1 branch-local trailing `ORDER BY`/`LIMIT` semantics and trailing `SETTINGS`/`FORMAT` scoping.
8. **`INTERSECT [ALL | DISTINCT]` & `EXCEPT [ALL | DISTINCT]`** *(depends on #7)*
   - Full CH 27.1 precedence (`INTERSECT` tighter than `UNION`/`EXCEPT`, left-to-right within each tier) and parenthesized branches.
   - Spillable set (`DISTINCT`) and multiset (`ALL`: $\min(c_L, c_R)$ and $\max(0, c_L - c_R)$) execution with `NULL`/`NaN`/`-0.0` equality.
   - Sound optimizer rules (`LIMIT` pushdown stays `UNION ALL`-only; full column alignment on `INTERSECT`/`EXCEPT`/`UNION DISTINCT`; safe predicate pushdown).

---

### Group 3 — Correlated Subqueries, Quantified Comparisons & `LATERAL`

*Share a single decorrelation / unnesting engine to eliminate per-row quadratic fallbacks.*

9. **Correlated scalar subqueries** *(independent; benefits from #3 for non-equi spill)*
   - Support CH 27.1's correlated scalar subquery surface (`SELECT`, `WHERE`, `CASE`, scalar expressions; equi, non-equi, aggregates, nested `EXISTS`), matching CH's empty-input behavior (non-agg → `NULL`; agg → empty-input aggregate result) and `allow_experimental_correlated_subqueries` default `1`.
   - Match CH's rejections (`Code: 48` / `20`) for unsupported positions (`HAVING`, `ORDER BY`, aggregate args, `JOIN ON`) and multi-column correlated scalar subqueries.
10. **General & parent-chain nested correlated `EXISTS` / `NOT EXISTS`** *(shares decorrelation engine with #9)*
    - Replace per-row re-execution fallback with non-quadratic decorrelation across non-equi, `OR`/disjunctive predicates, `GROUP BY`/`HAVING`, ungrouped aggregates, `LIMIT`/`OFFSET`, `UNION`, `NULL` outer values (`IS NULL` / `isNotDistinctFrom`), inside `SELECT`/`CASE`/CTE/view, and multi-level parent-chain nesting (`a -> b -> c` where each level references its immediate parent).
11. **Quantified subquery comparisons (`ANY`, `ALL`, `SOME`)** *(shares subquery lowering with #9/#10)*
    - Support `=`, `!=`/`<>`, `<`, `<=`, `>`, `>=` with `ANY`, `SOME`, and `ALL` over subqueries, matching CH 27.1 behavior and rejections (non-subquery RHS, tuple RHS).
12. **`LATERAL` joins** *(depends on #9/#10 decorrelation engine)*
    - Support CH 27.1's `INNER JOIN LATERAL (SELECT ...) AS alias ON true` and `LEFT JOIN LATERAL (SELECT ...) AS alias ON true` (including `ORDER BY ... LIMIT` and correlated aggregation inside the lateral subquery), `enable_lateral_join` setting, and CH's explicit rejections for non-correlated or unsupported join kinds.

---

### Group 4 — OLAP Grouping, `WITH TOTALS` & `DISTINCT ON`

13. **`GROUPING SETS`, `ROLLUP`, `CUBE` & `GROUPING(...)`** *(independent)*
    - Support CH 27.1 syntax: `GROUP BY GROUPING SETS ((...), ...)`, `ROLLUP(...)` / `WITH ROLLUP`, `CUBE(...)` / `WITH CUBE`, composite tuple levels `ROLLUP((a, b), c)`, and empty `()` — while matching CH rejections of invalid combos (`WITH ROLLUP WITH CUBE`, `WITH ROLLUP` + `GROUPING SETS`, mixed regular key + `ROLLUP`/`CUBE`/`GROUPING SETS`).
    - Support `GROUPING(arg, ...)` (`UInt64`), `group_by_use_nulls` (default `0`, optional `1` wrapping rolled-up keys in `Nullable`), and `force_grouping_standard_compatibility` (default `1`).
    - Parallel, spillable multi-grouping-set aggregation distinguishing genuine `NULL` keys from rolled-up rows and honoring empty-input semantics (`GROUP BY ()` → 1 row; `ROLLUP`/`CUBE` → 0 rows).
14. **`WITH TOTALS`** *(pairs with #13)*
    - Strict CH placement (after `GROUP BY [WITH ROLLUP|CUBE]`, before `HAVING`/`ORDER BY`/`LIMIT`).
    - `totals_mode` (`after_having_exclusive` default, `after_having_inclusive`, `before_having`, `after_having_auto` + `totals_auto_threshold`).
    - Compute totals across all qualifying groups even under `ORDER BY` + `LIMIT` (including `LIMIT 0`) and empty inputs; reject `ROLLUP`/`CUBE` + `WITH TOTALS` + `HAVING` (`Code: 48`).
    - Emit totals in `TSV`/`TSVWithNames`/`CSV` (blank line + totals row), omit in `JSONEachRow`.
15. **`DISTINCT ON (...)`** *(independent; reuses existing spillable `LIMIT BY`)*
    - Match CH 27.1 syntax and semantics: arbitrary `ORDER BY` (no Postgres prefix restriction), projection-alias visibility, `LIMIT` applied after deduplication, `GROUP BY` interaction, `NULL`/`NaN`/`-0.0` equality, rejecting `DISTINCT`/`ALL`/`LIMIT BY` combos.

---

### Group 5 — ClickHouse SQL Clauses, CTEs & `information_schema`

16. **`FILTER (WHERE ...)` on aggregates & window aggregates** *(coordinates with Group 7 for window aggregates)*
    - Match CH 27.1 semantics (`-If` equivalence, `NULL` predicate excludes row, rejects combining `FILTER` with an existing `-If` combinator, preserves window frame boundaries).
17. **Materialized CTEs & global `WITH` scoping** *(independent)*
    - Support `WITH name AS MATERIALIZED (...)` and `enable_materialized_cte`, executing materialized/shared CTEs once across all consumers without letting one consumer's predicate corrupt another's result.
    - Expose `enable_global_with_statement` (default `1`) controlling outer `WITH` scalar-alias and CTE visibility inside subqueries.
18. **`WITH RECURSIVE`** *(depends on #7 & #19 CTE column alias lists)*
    - Match CH 27.1: `WITH RECURSIVE name [(cols)] AS (anchor UNION ALL recursive)`, `max_recursive_cte_evaluation_depth` (default `1000`, `TOO_DEEP_RECURSION`), supertype unification across iterations, and rejecting `UNION DISTINCT`.
19. **ClickHouse query-clause & syntax parity** *(independent; `VALUES` uses alias lists; `NATURAL JOIN` inherits #4)*
    - **`VALUES` derived tables**: `FROM (VALUES (...), ...) [AS t(c1, ...)]` (auto-named `c1, c2, ...`, supertype inference across rows).
    - **Column alias lists**: `WITH c(a, b) AS (...)` and `FROM (SELECT ... | VALUES ...) AS t(a, b)` with exact arity checking.
    - **`NATURAL [INNER | LEFT | RIGHT | FULL] JOIN`**: resolves common columns as `USING (common_cols)`, degrades to `CROSS JOIN` when zero columns match, honors `join_use_nulls`, rejects `ON`/`USING`/`CROSS`.
    - **`FETCH FIRST` / `OFFSET ... ROW[S]` / `WITH TIES`**: `OFFSET M ROW[S]`, `FETCH {FIRST | NEXT} N ROW[S] {ONLY | WITH TIES}`, and `LIMIT N WITH TIES` (`Code: 476` without `ORDER BY`, preserving all cutoff ties).
    - **ClickHouse 27.1 SQL syntax surface currently missing**:
      - `SELECT * EXCEPT (...)` / `REPLACE (...)` / `APPLY (...)` and `COLUMNS(regex)`
      - `DATE '...'` and `TIMESTAMP '...'` literals, `INTERVAL '14 days'` string syntax, `CURRENT_DATE` / `CURRENT_TIMESTAMP`
      - `SUBSTRING(x FROM y [FOR z])`, `TRIM([LEADING|TRAILING|BOTH] [c] FROM s)` / `TRIM(s)`, `LIKE ... ESCAPE`
      - `SHOW COLUMNS FROM`
      - `EXPLAIN ESTIMATE`, `EXPLAIN PLAN json=1`, `EXPLAIN QUERY TREE`
      - *(Note: `ILIKE`, `AT TIME ZONE`, and `groupConcat`/`string_agg` are also in CH 27.1 and coordinate with `milestone_types_casts_functions.md`.)*
20. **`information_schema` / `INFORMATION_SCHEMA` metadata views** *(integrates #21 & #23 metadata)*
    - Exact CH 27.1 case rules (`information_schema` & `INFORMATION_SCHEMA` only; lowercase & UPPERCASE view names; duplicate lowercase + UPPERCASE columns).
    - Core views: `schemata`, `tables` (`BASE TABLE` / `VIEW` / `LOCAL TEMPORARY`), `columns`, `views` (`view_definition`), plus lightweight CH compat views (`engines`, `character_sets`, `collations`, `statistics`, `key_column_usage`, `referential_constraints`).

---

### Group 6 — Logical Views, `CTAS` & Temporary Tables

21. **Logical Views (`CREATE [OR REPLACE] VIEW`, `DROP VIEW`)** *(independent)*
    - Full CH 27.1 DDL (`[(cols [Types])]`, `SHOW CREATE VIEW`, `EXISTS VIEW`), durable `.sql` catalog persistence across restarts, and CH cross-kind guards (`DROP VIEW` rejects tables `Code: 80`, `CREATE OR REPLACE VIEW` rejects tables `Code: 80`, `DROP TABLE` accepts views, `INSERT INTO view` rejected `Code: 48`).
    - Schema frozen at creation time, stale-view behavior (metadata readable, `SELECT` fails `Code: 60`), and cycle detection (`Code: 269`).
    - View expansion with predicate, projection, and eligible limit pushdown through views (respecting `LIMIT`/`DISTINCT ON`/window/aggregate barriers).
    - `system.tables` (`engine = 'View'`) and `system.columns` visibility.
22. **Streaming `CTAS` & structure copy (`CREATE TABLE dst AS src`)** *(coordinates with #21 & #23)*
    - `CREATE [OR REPLACE] TABLE [IF NOT EXISTS] ... [EMPTY] AS SELECT ...` (default `MergeTree ORDER BY tuple()`, inferred or explicit schema + positional renaming/coercion, rejecting explicit cols without `ENGINE` per CH) and `CREATE TABLE dst AS src` (rejecting views `Code: 80`).
    - Streaming bounded-batch fill via the insert sink.
    - **Failure atomicity**: stage/commit so a mid-query failure leaves no partial/corrupt table behind and preserves the prior table on `OR REPLACE`.
23. **Session lifecycle & `CREATE TEMPORARY TABLE`** *(coordinates with #22)*
    - First-class sessions: wire HTTP `session_id`, `session_timeout` expiry/reaping, and `session_check` on `bloodhouse-server`, and script/REPL session ownership on `bloodhouse-local`, with strict cross-session isolation and no disk persistence.
    - Full temp-table DDL (`CREATE [OR REPLACE] TEMPORARY TABLE ... [AS SELECT | EMPTY AS SELECT | AS src]`, `DROP TEMPORARY TABLE`, `SHOW TEMPORARY TABLES`, `SHOW CREATE TEMPORARY TABLE`, `EXISTS TEMPORARY TABLE`), default `Memory` engine, rejecting database qualifiers (`Code: 442`).
    - Unqualified name shadowing (`CTE` > temp > `system.*` > permanent), qualified `db.name` bypass, `DROP TABLE` dropping temp first, `readonly = 2` allowance, and `system.tables` (`is_temporary = 1`) / `system.columns` visibility.

---

### Group 7 — Window Completeness (ClickHouse 27.1 Surface)

24. **Ranking, navigation & `IGNORE`/`RESPECT NULLS`** *(independent)*
    - `percent_rank()` (and `percentRank()` alias), `cume_dist()`, and `denseRank()` alias.
    - CH 27.1 `IGNORE NULLS` / `RESPECT NULLS` (before `OVER` and on non-window aggregates for `first_value`, `last_value`, `any`, `anyLast`, preserving CH's `IGNORE NULLS` default while making `RESPECT NULLS` work properly).
    - `nth_value(x, <=0 | NULL)` / `ntile` / `lead` / `lag` error parity (`Code: 36`) and named `WINDOW` inheritance validation (no overriding non-empty `ORDER BY`, no inheriting a framed window, no forward/cyclic refs).
25. **`GROUPS` frame & `DISTINCT` in window aggregates** *(pairs cleanly with #1 `RANGE INTERVAL` & #24; coordinates with #16 for window `FILTER`)*
    - `GROUPS` frame unit over peer-group indices (`ASC`/`DESC`, `NULL` peers, `PRECEDING`/`FOLLOWING`/`UNBOUNDED`/`CURRENT ROW`, full-partition behavior without `ORDER BY`).
    - `DISTINCT` inside window aggregates (`count`/`sum`/`avg`/`groupArray(DISTINCT ...)` over partition, running, and sliding frames).

---

## Optional ClickHouse 27.1 Follow-Ups

Supported in ClickHouse 27.1 and cleanly separable from the core list above:

- Parameterized views (`{param:Type}`) and `CREATE TEMPORARY VIEW`.
- `ENGINE = MergeTree` for temporary tables (beyond default `Memory`).
- `WITH RECURSIVE ... USING KEY` (`enable_keyed_recursive_cte`).
- ClickHouse `JSON` wrapper output format (for `"totals": {...}` in `WITH TOTALS`).
- `0_stateless` classifier refresh (`v4` → `v5`) in `oracle/classify_stateless.py` as groups land (+99 tests across these groups, or +121 including `EXPLAIN`, plus the ~24 existing `v4` fixes).

---

## Boundaries / Out of Scope

- **Non-ClickHouse ANSI SQL features** (verified unsupported in ClickHouse `27.1.1.1793`): correlated `IN`/`NOT IN`, grandparent-level correlated `EXISTS`, correlated subqueries in `HAVING`/`ORDER BY`/aggregate args/`JOIN ON`, outer `ORDER BY`/`LIMIT`/`OFFSET` directly on `UNION`/set-op chains, mixed `GROUP BY a, ROLLUP(...)`/`GROUPING SETS(...)`, `GROUPING_ID`, `ORDER BY` inside aggregate arguments, `WITHIN GROUP`, `WITH RECURSIVE` `UNION DISTINCT`, `NOT MATERIALIZED`, standalone top-level `VALUES`, `CROSS`/comma/non-trivial-`ON` `LATERAL`, base-table column alias lists `FROM tbl AS u(a, b)`, `EXCLUDE` window frames, `IGNORE`/`RESPECT NULLS` after `OVER` or on `nth_value`/`lead`/`lag`, `DateTime64` `RANGE INTERVAL`, parenthesized `JOIN` associativity, `MINUS`, `BETWEEN SYMMETRIC`, `TABLE tbl`, and `EXPLAIN (FORMAT JSON)`.
- **ClickHouse-specific archived features**: specialized MergeTree engines (`ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`), `-State`/`-Merge` combinators, trigger-on-insert `MATERIALIZED VIEW`s, `TTL`, and secondary skip indices (archived in `docs/archive/`).
- **Other active milestones**: Data types / casts / supertype `Variant` / encodings / analytical functions (`milestone_types_casts_functions.md`), and schema evolution (`ALTER TABLE`) / row mutations (`UPDATE`/`DELETE`) / virtual columns / interactive CLI & REPL (`milestone_storage_lifecycle_ux.md`).
