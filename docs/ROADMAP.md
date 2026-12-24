# BloodHouse Master Roadmap (Post-Phase 5)

> **Baseline:** `main` @ `1b3d1e8` (Phase 5 Complete — Blood `0.0.22`, 100% Pure Blood, 43/43 ClickBench 100M on ClickHouse 27.1's exact 27 `ZSTD+T64+Sparse` parts, `12.57 s` In-Mem / `1.05×` GeoMean vs CH 27.1, `3.31 GiB` Peak RSS under 3 GiB external spill, background merges + `PARTITION BY` complete).

With single-table query execution and MergeTree storage lifecycle complete, the remaining roadmap covers **core ClickHouse SQL/type parity** and **modern opinionated connectivity**.

---

## Roadmap Item 1 — Phase 5: Storage Lifecycle, Multi-Codec Interop, Background Merges & Partitions *(Complete)*
**Plan:** [phase5_storage_plan.md](phase5_storage_plan.md) · **100M Report:** [report_100m_p5.md](../oracle/clickbench/report_100m_p5.md)

- **5A — Multi-Codec Interop & Identical-Bits Benchmarking:**
  - Pure-Blood `0x91` (`Multiple`), `0x92` (`Delta`), `0x93` (`T64`), `0x94` (`DoubleDelta`), and `0x95` (`Gorilla`) codecs + write-side `ZSTD`/`CODEC(...)`.
  - Direct `ATTACH PART` on ClickHouse 27.1's exact 39 merged `ch_100m_db` parts (`CHECK TABLE hits = 1`, 43/43 exact ClickBench parity).
  - Split 100M benchmarking cleanly into **(1) Query-on-Identical-Bits** (byte-for-byte identical 39 parts on disk for both engines) and **(2) Ingest + Background Merge**.
- **5B — Background Merge Engine & Reader-Safe Part Lifecycle:**
  - Tiered LSM `SimpleMergeSelector`, min-heap K-way merge, parallel disjoint merges.
  - Refcounted `Active → Outdated` part snapshots (concurrent readers never race with part GC), per-table `merging_parts` lock set, startup crash recovery (`tmp_*` cleanup), `too_many_parts` backpressure.
  - Background merge pool in `bloodhouse-server` + async compaction during bulk `INSERT` in `bloodhouse-local`, plus `system.merges` / enriched `system.parts`.
- **5C — `PARTITION BY` & Partition Operations:**
  - `CREATE TABLE ... PARTITION BY <expr>`, ClickHouse-compatible `partition_id` formatting, `partition.dat` + `minmax_<col>.idx`, partitioned inserts, per-partition merges, partition pruning, and `DROP / DETACH / ATTACH PARTITION` + `OPTIMIZE TABLE ... PARTITION`.
  - *Explicitly deferred out of Phase 5:* `ReplacingMergeTree` / `SummingMergeTree` / `AggregatingMergeTree`, `ALTER TABLE ADD/DROP/MODIFY COLUMN`, and `DELETE`/`UPDATE` mutations.

---

## Roadmap Item 2 — Phase 6: Core Data Types, Analytical SQL & Functions Parity *(Scoped — Ready for Wave Planning)*
**Plan:** [phase6_sql_types_plan.md](phase6_sql_types_plan.md)

Strict build order **6B → 6A → 6C** so every new SQL operator and function is built once on top of the complete type system, with **full bidirectional ClickHouse 27.1 MergeTree binary interop** across all new types:

1. **6B — Essential Data Types (First):**
   - Tier 1 (fixed-width/single-stream): `Bool`, `Date32`, `DateTime64(P, tz)`, `Decimal(P, S)` (`Decimal32`/`64`/`128`), `Int128`/`UInt128`, `UUID`, `IPv4`/`IPv6`, `Enum8`/`Enum16`, `FixedString(N)`.
   - Tier 2 (multi-stream composites): `Array(T)`, `Tuple(...)`, `Map(K, V)` (including nested combinations).
   - Tier 3 (dictionary-encoded): `LowCardinality(T)` (dictionary-encoded on-disk interop & vectorized execution).
2. **6A — Core Analytical SQL (Second):**
   - `JOIN` (`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `LEFT/RIGHT SEMI`, `LEFT/RIGHT ANTI`, `ANY`/`ALL`, `ON`/`USING`, `join_use_nulls` — parallel in-memory hash join).
   - `WITH` CTEs (named subquery CTEs + ClickHouse scalar `WITH expr AS alias`).
   - `UNION ALL` / `UNION DISTINCT`.
   - Window functions (`OVER (PARTITION BY ... ORDER BY ... [ROWS|RANGE ...])`, `WINDOW`, `row_number`, `rank`, `dense_rank`, `ntile`, `lag`/`lead`/`lagInFrame`/`leadInFrame`, `first_value`/`last_value`, frame aggregates).
   - `LIMIT BY`, `[LEFT] ARRAY JOIN`, `CREATE/DROP/SHOW DATABASE` / `USE`, and minimal honest query-level `SETTINGS` (`join_use_nulls`, `max_threads`, `max_bytes_before_external_group_by`, `union_default_mode`).
3. **6C — Everyday Functions, Combinators & Parity Gate (Third):**
   - General `-If` combinators, `argMin`/`argMax`, `quantile`/`quantiles`/`quantileExact`, `groupArray`/`groupUniqArray`.
   - `INTERVAL` arithmetic (`toInterval*`, `dateAdd`/`dateSub`/`dateDiff`, `add*`/`subtract*`, `now`, `today`, `toTimeZone`), `JSONExtract*`, non-lambda `Array`/`Tuple`/`Map` functions, and high-leverage helpers (`toTypeName`, `materialize`, `hex`/`unhex`, `round`/`floor`/`ceil`, `currentDatabase`).
   - Expand ClickHouse `0_stateless` parity gate from 215 (`v2`) to **500–1,000+ passing tests** (`in_scope_v3.txt`).

---

## Roadmap Item 3 — Phase 7: Opinionated Modern Connectivity & Formats
**Plan:** `docs/phase7_connectivity_plan.md` *(third separate plan & swarm)*

Deliberately avoids ClickHouse's ~80 legacy text formats and sprawling TCP protocol surface in favor of a tight, modern, zero-copy analytical interface:

- **Core Formats (Small & High-Craft):**
  - **Arrow IPC** (streaming columnar wire format)
  - **Parquet** (full read + write, `INTO OUTFILE ... FORMAT Parquet`)
  - **ClickHouse `Native`** (fast native columnar ClickHouse wire format)
  - **Vortex** (extensible next-gen columnar format with cascaded encodings & fast random access)
  - Minimal human/test formats: `TabSeparated`, `JSONEachRow`, `PrettyCompact`
- **Core Transports & UX:**
  - **ADBC / Arrow Flight SQL** (zero-copy connectivity for Python, Polars, DuckDB, Go, Rust, BI tools)
  - Lean streaming HTTP `:8123` (wired `?database=`, gzip/zstd streaming bodies, concurrent queries, `X-ClickHouse-Query-Id` / `KILL QUERY`, minimal driver `system.*` tables)
  - Interactive CLI / REPL mode in `bloodhouse-local` / `bloodhouse-client`

---

## Deferred Backlog (Post-Phase 7 / As Needed)

- **Deferred from Phase 6 (SQL, Types & Functions):**
  - Higher-order array lambdas (`->`, `arrayMap`, `arrayFilter`, `arrayExists`, `arrayAll`, `arrayReduce`).
  - Additional SQL clauses: `QUALIFY`, `CREATE TABLE ... AS SELECT`, `INTERSECT` / `EXCEPT`, `WITH ROLLUP` / `CUBE` / `GROUPING SETS`, `WITH TOTALS`, `GROUPS` window frames / `EXCLUDE` / `RESPECT NULLS`, `CREATE VIEW` / `MATERIALIZED VIEW`, `ASOF JOIN` / `PASTE JOIN`, broader query-level `SETTINGS` coverage.
  - Additional types & combinators: `Int256`/`UInt256`, `Decimal256`, `Float16`/`BFloat16`, `JSON`/`Variant`/`Dynamic`, `Nested`, `AggregateFunction`/`SimpleAggregateFunction`, `Geo`/`Point`/`Ring`; `-State`/`-Merge`/`-Array`/`-ForEach` combinators, `uniq` HLL exact-sketch parity, `topK`, `stddev*`.
- **Specialized MergeTree Engines & Mutations:** `ReplacingMergeTree` (+ `FINAL`), `SummingMergeTree`, `AggregatingMergeTree`, `ALTER TABLE ADD / DROP / MODIFY COLUMN`, lightweight `DELETE` / `UPDATE` mutations.
- **Phase 8 — Return to Performance:** Revisit the remaining 8 high-cardinality/wide-string queries once Blood stdlib adds `prfm` software prefetch, hardware ARM64 `crc32c`, and `u64x2` SIMD, plus optimize `JOIN` (including disk-spilling hash join) and `LowCardinality` hot paths.
