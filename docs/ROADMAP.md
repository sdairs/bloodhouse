# BloodHouse Master Roadmap (Post-Phase 4)

> **Baseline:** `main` @ `f06c151` (Phase 4 Complete — Blood `0.0.22`, 100% Pure Blood, 43/43 ClickBench 100M passing, `11.05 s` vs ClickHouse 27.1's `10.78 s` on compacted 35 vs 39 parts, `3.36 GiB` Peak RSS under 3 GiB external spill).

With single-table query execution already competitive with stock ClickHouse 27.1, the next milestone sequence shifts from micro-optimization to **storage lifecycle, core ClickHouse parity, and modern opinionated connectivity** — executed as **three separate plans and autonomous swarms**.

---

## Roadmap Item 1 — Phase 5: Storage Lifecycle, Multi-Codec Interop, Background Merges & Partitions
**Plan:** [phase5_storage_plan.md](phase5_storage_plan.md) *(standalone plan & swarm)*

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

## Roadmap Item 2 — Phase 6: Core Data Types, Analytical SQL & Functions Parity
**Plan:** `docs/phase6_sql_types_plan.md` *(follow-up plan & swarm on top of Phase 5)*

Strict build order **6B → 6A → 6C** so every new SQL operator and function is built once on top of the complete type system:

1. **6B — Essential Data Types (First):**
   - `LowCardinality(T)` (dictionary-encoded storage & vectorized execution).
   - `DateTime64(precision, tz)` & `Date32` + proper timezone handling.
   - `Decimal(P, S)`, `Int128`/`UInt128`, `UUID`, `IPv4`/`IPv6`, `Bool`, `Enum8`/`Enum16`, `FixedString(N)`.
   - Composite types: `Array(T)`, `Tuple(...)`, `Map(K, V)`.
2. **6A — Core Analytical SQL (Second):**
   - `JOIN` (`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `SEMI`, `ANTI` — parallel hash join).
   - `WITH` CTEs (named subquery CTEs + ClickHouse scalar `WITH expr AS alias`).
   - `UNION ALL` / `UNION DISTINCT`.
   - Window functions (`OVER (PARTITION BY ... ORDER BY ...)`, `row_number`, `rank`, `dense_rank`, `lag`/`lead`, frame aggregates).
   - `LIMIT BY`, `ARRAY JOIN`, `CREATE DATABASE` / `USE`.
3. **6C — Everyday Functions, Combinators & Parity Gate (Third):**
   - Aggregate combinators (`-If`: `countIf`, `sumIf`, `uniqIf`, `avgIf`), `argMin`/`argMax`, `quantile`/`quantiles`.
   - `INTERVAL` arithmetic (`toInterval*`, `dateAdd`, `dateDiff`), `JSONExtract*`, core array functions.
   - Expand ClickHouse `0_stateless` parity gate from ~215 in-scope tests to **500–1,000+ passing tests**.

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

- **Specialized MergeTree Engines & Mutations:** `ReplacingMergeTree` (+ `FINAL`), `SummingMergeTree`, `AggregatingMergeTree`, `ALTER TABLE ADD / DROP / MODIFY COLUMN`, lightweight `DELETE` / `UPDATE` mutations.
- **Phase 8 — Return to Performance:** Revisit the remaining 8 high-cardinality/wide-string queries once Blood stdlib adds `prfm` software prefetch, hardware ARM64 `crc32c`, and `u64x2` SIMD, plus optimize `JOIN` and `LowCardinality` hot paths.
