# BloodHouse Roadmap

High-level index of current focus areas and permanent non-goals. Each milestone stub captures **what gaps we are closing** and **what belongs in that area** — leaving detailed phasing, ordering, and implementation design to the planning swarm against the live repo.

---

## Current Focus Areas

- **[Standard Analytical SQL Core](milestone_standard_sql_core.md)** — ClickHouse `27.1.1.1793` parity for correlated scalar/`EXISTS`/`LATERAL` subqueries & `ANY`/`ALL`/`SOME`, `INTERSECT`/`EXCEPT` & branch scope isolation, `GROUPING SETS`/`ROLLUP`/`CUBE`/`WITH TOTALS`/`DISTINCT ON`, aggregate/window `FILTER`, materialized CTEs & `WITH RECURSIVE`, `VALUES` derived tables/`NATURAL JOIN`/`FETCH FIRST`/`WITH TIES`/`* EXCEPT`/`REPLACE`/`APPLY`/`information_schema`, logical views, streaming `CTAS` & session temporary tables, window completeness (`percent_rank`, `cume_dist`, `GROUPS`, `IGNORE`/`RESPECT NULLS`, `DISTINCT`), and relational correctness fixes.
- **[Data Types, Casts, Encodings & Analytical Functions](milestone_types_casts_functions.md)** — Unified supertype/coercion rules, `Decimal128` & Parquet/Arrow fidelity, missing types (`DateTime(tz)`, `Time64`, 256-bit numerics, `BFloat16`, `TRY_CAST`, `JSON`/`Variant`/`Dynamic`), `ColumnConst` & dictionary-native `LowCardinality`, statistical/approximate aggregates, everyday scalar functions, and higher-order array lambdas.
- **[Schema Lifecycle, Row Mutations & Interactive UX](milestone_storage_lifecycle_ux.md)** — Metadata-instant `ALTER TABLE` & column expressions (`DEFAULT`/`MATERIALIZED`/`ALIAS`/`EPHEMERAL`), lightweight `DELETE` & patch-part `UPDATE`, cache/fast-path invalidation contracts for mutable storage, and interactive `PrettyCompact` CLI/REPL + `bloodhouse-client`.

---

## Archive

Historical completed phase charters (Phases 3–16.12), previously planned ClickHouse-specific Arc 3/4 charters (specialized MergeTree engines, `AggregateFunction`, trigger-on-insert `MATERIALIZED VIEW`s, `TTL`, secondary skip indices, etc.), and deferred format/protocol notes (`Vortex`, `Arrow Flight SQL`) live in [`docs/archive/`](archive/).

---

## Permanent Non-Goals

Distributed / `Replicated*` / Keeper / `ON CLUSTER`, legacy TCP `:9000`, ~60 legacy/niche text & binary formats (`PCAP`, `XLSX`, `Form`, `Npy`, `ORC`, `Avro`), external lakehouse catalogs (`Iceberg`/`Unity`/`Glue`), `Kafka`/`Mongo`/`HDFS`, deprecated `Object('json')`, `Log`/`TinyLog`/`StripeLog`, `Ordinary` DBs, RBAC/Kerberos, embedded AI agent, and ClickHouse's long tail of 1,000+ niche scalar functions.
