# Milestone — Standard Analytical SQL Core

> High-level scope stub for a planning swarm. Defines **what gaps we are closing** and **what belongs in this area** — intentionally omits ordering, phasing, and implementation design.

---

## Focus

Close the core relational and analytical SQL gaps so real-world OLAP, BI, and benchmark queries (such as unmodified TPC-H, TPC-DS, and standard SQL workloads) run accurately and efficiently without manual query rewrites.

---

## Gaps We Are Closing

- **Correlated Subqueries & Quantified Comparisons**
  - Correlated scalar subqueries and correlated `IN` / `NOT IN` subqueries (binding and non-quadratic execution).
  - Multi-level correlated `EXISTS` / `NOT EXISTS` beyond single-level simple equi-predicates, eliminating per-row re-execution fallbacks at analytical scale.
  - Quantified subquery comparisons (`ANY`, `ALL`, `SOME`).

- **Set Operations & OLAP Grouping**
  - `INTERSECT [ALL | DISTINCT]` and `EXCEPT [ALL | DISTINCT]`.
  - Query-level `ORDER BY`, `LIMIT`, and `OFFSET` applied to the combined result of `UNION` / set operations, plus clean bare-`UNION` semantics and branch scope isolation.
  - `GROUPING SETS`, `ROLLUP`, `CUBE`, `GROUPING(...)`, `WITH TOTALS`, and `DISTINCT ON (...)`.

- **Standard SQL Query Clauses & CTEs**
  - Aggregate `FILTER (WHERE ...)`, `ORDER BY` inside aggregate arguments, and `WITHIN GROUP (ORDER BY ...)`.
  - Shared / materialized multi-referenced CTEs (avoiding $N\times$ recomputation) and `WITH RECURSIVE`.
  - `LATERAL` joins / subqueries, `NATURAL JOIN`, standalone `VALUES` queries and derived tables, table/CTE column alias lists (`AS t(a, b)`, `WITH c(a, b) AS (...)`), and ANSI `FETCH FIRST` / `WITH TIES`.
  - `information_schema` metadata views (`tables`, `columns`, `schemata`).

- **Logical Views & `CTAS`**
  - `CREATE [OR REPLACE] VIEW` and `DROP VIEW` with predicate/projection pushdown through view expansion.
  - Streaming `CREATE TABLE ... AS SELECT` (CTAS) and `CREATE TEMPORARY TABLE`.

- **Window Completeness & Relational Correctness Fixes**
  - `percent_rank`, `cume_dist`, `IGNORE NULLS` / `RESPECT NULLS`, `GROUPS` and `EXCLUDE` frame clauses, and `DISTINCT` inside window aggregates.
  - Closing existing relational bugs and edge cases: `RANGE` window frames honoring `INTERVAL` units properly, self-join qualifier ambiguity, single evaluation of `CASE <operand>`, bounded-memory spill for large non-equi / `CROSS` joins, `USING` nullability on composite keys, and remaining standard-SQL `0_stateless` edge cases.

---

## Boundaries / Out of Scope

- ClickHouse-specific MergeTree engines (`ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`), `-State`/`-Merge` combinators, trigger-on-insert `MATERIALIZED VIEW`s, `TTL`, and secondary skip indices (archived for later).
- Schema evolution (`ALTER TABLE`), row mutations (`UPDATE`/`DELETE`), and interactive CLI/REPL (covered in separate milestone stubs).
