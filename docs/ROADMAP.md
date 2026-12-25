# BloodHouse Master Roadmap (Post-Phase 8)

> **Baseline:** `main` @ `06f241d` (Phases 1–8 Complete — Blood `0.0.23`, 100% Pure Blood, `43/43` ClickBench 100M on ClickHouse 27.1's exact 27 `ZSTD+T64+Sparse` parts at `12.53 s` In-Mem / `3.39 GiB` Peak RSS under 3 GiB external spill, `504/724` ClickHouse `0_stateless` `v3` tests passing with `0` timeouts, full-spec Pure-Blood `arrow`/`bh_arrow`/ClickHouse `Native` and `parquet`/`bh_parquet` R/W + `INTO OUTFILE` + generalized `file()`/`DESCRIBE file()`/`INFILE`).

After Phase 8, BloodHouse already covers the **9 columnar & text formats that actually matter** (`Native`, `Arrow`, `ArrowStream`, `Parquet` R/W, `RowBinary`, `JSONEachRow`, `CSV`, `TSV`, `TSVWithNames`). Rather than endlessly chasing ClickHouse's long tail of niche formats and integrations, Phases 9–22 pivot squarely back to **core foundational database functionality, storage/server robustness, and performance**, grounded in **ClickHouse 26.12 / 27.1**.

---

## Engineering & Frontier-Over-Legacy Principles

### Adopt the ClickHouse 26.12 / 27.1 Frontier — Drop Legacy Baggage

| Legacy ClickHouse Baggage (Drop Immediately) | ClickHouse 26.12 / 27.1 Frontier (Build Directly) |
|---|---|
| Dual legacy pre-analyzer + modern Analyzer (deleted in CH 26.10) | **One unified Analyzer & Plan IR** — retire the dual-engine AST fallback completely. |
| Legacy TCP `:9000`, XML configs, ~60 legacy/niche formats (`PCAP`, `XLSX`, `Form`, `Npy`, `ORC`, `Avro`, `Vortex`) | **HTTP `:8123` + `Native` / `ArrowStream` / `Parquet`** (already shipped) + clean CLI flags/config. |
| Heavy rewrite-everything `ALTER TABLE ... DELETE/UPDATE` as primary mutation path | **Lightweight `DELETE` (`_row_exists`) + Patch-Part Lightweight `UPDATE`** materialized on read & compacted on merge, with 5-component mutated part compatibility. |
| Row-wise horizontal merges | **Vertical / Columnar Merges** (PK merge → row-source index → columnar gather) + disjoint parallel merges per table. |
| Verbose `sumMerge(state)` everywhere | **`AggregateFunction` + `-State`/`-Merge` + CH 26.12 implicit `-Merge`** (`sum(state)` / `merge(state)`). |
| `GROUP BY`-only spill + isolated per-worker memory guesses | **Shared `Atomic<u64>` `MemoryTracker` + Universal Spilling** (`GROUP BY`, `ORDER BY`, `JOIN`, `DISTINCT`, `LIMIT BY`). |
| Deprecated `Object('json')`, `Log`/`TinyLog`/`StripeLog`, `Ordinary` DBs | **MergeTree family + `Memory`/`Null`**, atomic `.sql` catalog (`bh_catalog`), and modern columnar `JSON`/`Dynamic`/`Variant`. |
| Silent syntax dropping (`DEFAULT`, `TTL`, `INDEX`, `LIMIT AFTER`, `DEDUPLICATE BY`) | **Strict honesty:** either implement completely or throw an explicit ClickHouse error code. |

### No-Backwards-Compat & Honest Regression Policy
BloodHouse is not carrying legacy production migrations. **Refactor cleanly and delete obsolete paths/formats/shims** (`.table_spec`, `spec_io.blood`, duplicate `spec_from_create`, global `sync_lock`, string-keyed `OrderedMap` fallbacks, legacy AST walkers) rather than keeping dual code paths or bolting on workarounds.

"Zero regressions" strictly means **zero regressions on tests that genuinely passed on real implemented capability**. If enforcing strict honesty (throwing `Code: 48 NOT_IMPLEMENTED` instead of silently dropping unimplemented DDL/SQL) causes a previously fake-passing test to fail honestly, that is an honesty fix — never keep a silent lie to preserve an inflated count; re-baseline `oracle/in_scope_v*.txt` honestly so progress metrics stay accurate.

### Tightly-Scoped Swarm Discipline
Every phase below targets **one cohesive architectural boundary** with **one crisp verification gate**. Inside each phase, keep subagents tightly scoped to **one single job each** — prefer spawning more small, focused subagents, letting them finish cleanly, and starting fresh ones rather than overloading one subagent with multiple jobs.

---

## Completed Phases (Phases 5–8)

- **Phase 5 — Storage Lifecycle, Multi-Codec Interop, Background Merges & Partitions *(Complete)*:** [phase5_storage_plan.md](phase5_storage_plan.md) · [report_100m_p5.md](../oracle/clickbench/report_100m_p5.md)
  - Pure-Blood `0x91`–`0x95` codecs + write-side `ZSTD`/`CODEC(...)`, byte-identical 27-part `ZSTD+T64+Sparse` ClickBench (`CHECK TABLE = 1`, `43/43`), tiered `SimpleMergeSelector` background merges, `PartRegistry`, `PARTITION BY` & partition ops.
- **Phase 6 — Core Data Types, Analytical SQL & Functions Parity *(Complete)*:** [phase6_sql_types_plan.md](phase6_sql_types_plan.md) · [in_scope_v3.txt](../oracle/in_scope_v3.txt)
  - Full bidirectional CH 27.1 MergeTree interop for Tier 1–3 types (`Bool`, `Date32`, `DateTime64`, `Decimal32/64/128`, `Int128`/`UInt128`, `UUID`, `IPv4`/`IPv6`, `Enum8`/`16`, `FixedString`, `Array`, `Tuple`, `Map`, `LowCardinality`); `JOIN`, `WITH` CTEs, `UNION`, Window functions, `LIMIT BY`, `ARRAY JOIN`, Multi-DB, `SETTINGS`, `-If` combinators, `INTERVAL`, `JSONExtract*`.
- **Phase 7 — Foundational Columnar Wire Formats (`arrow`, `bh_arrow`, `Native`) *(Complete — `9ba021d`)*:** [phase7_wire_formats_plan.md](phase7_wire_formats_plan.md)
  - Standalone Pure-Blood `packages/arrow` (verified against `pyarrow 27.0`), `packages/bh_arrow` (`ArrowStream`/`Arrow`), ClickHouse `Native` (`client_revision = 0`), single-source format dispatch.
- **Phase 8 — Full-Spec Pure-Blood `parquet`, `bh_parquet`, `INTO OUTFILE` & Generalized File I/O *(Complete — `06f241d`)*:** [phase8_parquet_outfile_plan.md](phase8_parquet_outfile_plan.md)
  - Standalone Pure-Blood `packages/parquet` replacing upstream `pkg/parquet`, rewritten `bh_parquet` R/W with full Phase 1–6 type parity, `SELECT ... INTO OUTFILE` (HTTP guarded), generalized `file()` / `DESCRIBE file()` / `INFILE`.

---

## Core Database & Performance Roadmap (Phases 9–22)

### Arc 1 — Core Storage, Performance & Usable Server *(Fix the Floor First)*

| Phase | Focus | Plan | Status |
|---|---|---|---|
| **Phase 9** | **Storage Durability, Concurrency & Atomic Catalog** — Wire `bh_catalog` atomic `.sql` + `fsync`, delete `.table_spec`, per-table locking outside disk I/O, fix `invalidate_table` global schema-cache corruption, live merge cancel & `system.merges` progress, safe `DROP`/`TRUNCATE`/`DETACH`, atomic `CREATE OR REPLACE`, persistent `.block_seq`, per-partition backpressure, multi-DB merges & `system.parts`, eager startup recovery, 5-component mutated part names. | [phase9_storage_durability_plan.md](phase9_storage_durability_plan.md) | **Complete (`c6e7e7d`)** |
| **Phase 10** | **Ingest, Vertical Merge, `MemoryTracker` & Spill Performance** — Reusable `CodecScratch`/`DecompressScratch`, zero-copy `Multiple[T64, ZSTD]` & word-at-a-time `T64`, open-once `ParquetReader` & batched `INFILE` ingest, column-by-column Wide writer (1–3 fds/worker), `block_matches_metas` zero-clone insert, lock-free byte-bounded `ReadMapCache` (16 MiB/128 MiB) & `MergePartCursor`, 2-phase Vertical/Columnar K-way Merge + disjoint parallel merges per table, shared `Atomic<u64>` `bh_storage.MemoryTracker` (optional `parent`) with live scan-block accounting + `52%/15%` hysteresis. **Verified:** 100M ingest `683.25 s → 158.72 s` (`4.30×`, `12.25 GiB < CH 14.38 GiB`, `12/12` parts, `check=1`), 100M In-Mem `zstd_t64` **`12.28 s`** (`1.009×` geo, `18/43` wins, `43/43`), 3 GiB Spill **`21.36 s`** (`1.135×` geo, `20/43` wins, `0` false spills on `Q8, Q9, Q12–Q15`, `<= 3.47 GiB` RSS, `0` leftover spill files). | [phase10_ingest_merge_spill_perf_plan.md](phase10_ingest_merge_spill_perf_plan.md) · [report_100m_p10.md](../oracle/clickbench/report_100m_p10.md) | **Complete** |
| **Phase 11** | **Concurrent Streaming HTTP `:8123`, `KILL QUERY` & Driver `system.*`** — Fixed server bugs (live per-query `Clock.wall()` for `now()`/`today()`, `spill_dir`, `--threads`, hierarchical server+query `MemoryTracker`, default-deny `ServerExternalFiles` + `--user-files-path` canonical read-only sandbox); Blood `0.0.23` Rung 2 `BoundServer` + `Exchange` + `WorkerPool` + `WorkerHandler` + `BoundServer.run_on_signals` (early `SignalWatcher` before `PoolTasks`), `< 1 ms` inline `/ping`, hybrid `Outcome.Reply` keep-alive + `Outcome.Pull` 64 KiB chunked streaming & `Exchange.on_close` disconnect cancel, `> 10 MiB` POST ingest, `gzip`/`zstd`/`lz4` HTTP compression & `?compress=1`/`?decompress=1` ClickHouse native LZ4 framing, `?database=`/`X-ClickHouse-*` routing & strict `Code: 115` settings, structured stderr JSON logging; `QueryRegistry` + `KILL QUERY WHERE ... [TEST\|ASYNC\|SYNC]` (`Code: 394`) + `max_execution_time` (`Code: 159`) + `max_memory_usage` (`Code: 241`) + `readonly=1` (`Code: 164`); `version()`/`timezone()`/`uptime()`/`currentDatabase()`/`toUnixTimestamp()`, 7-column `DESCRIBE TABLE`, and all 13 `system.*` tables. **Verified:** `1,021/1,021` unit tests (`0` lint findings), `16/16` live `:8123` suite (incl. `clickhouse-connect 1.14.0` & `curl --compressed`), `504/724` `0_stateless` `v3`, `0/1000` fuzz regressions, 1M ClickBench `43/43`, 100M `zstd_t64` smoke **`11.66 s`** In-Mem / **`20.97 s`** 3 GiB Spill / **`3.42 GiB`** peak RSS (`43/43`, `CHECK TABLE = 1`). | [phase11_http_system_plan.md](phase11_http_system_plan.md) | **Complete** |

### Arc 2 — Unified Analyzer, Streaming Pipeline & Relational Engine *(Kill the Dual-Engine Cliff)*

| Phase | Focus | Plan | Status |
|---|---|---|---|
| **Phase 12** | **Unified Analyzer, Plan IR & Type/Scoping Foundation** — New `packages/bh_plan` unified `AST → QueryTree (Analyzer) → LogicalPlan → PhysicalPlan` stack (sole planner; retired `bh_exec_planner.blood` and all legacy AST walkers), CH 27.1 alias & CTE scoping (incl. nested/`IN` subqueries, positional ordinals, `GROUP BY ALL`/`ORDER BY ALL`, tuple/map/nested subcolumns), CH 27.1 `JOIN USING` & `IS [NOT] DISTINCT FROM`, `DataType.Nothing`, smallest-fit integer literals & CH arithmetic/modulo widening, first-class `IntervalNanosecond`..`IntervalYear` + `toStartOfInterval`, unified case-sensitivity-aware `bh_funcs` registry driving dispatch & `system.functions`, constant folding, predicate pushdown & projection pruning across CTEs/subqueries/JOINs/UNIONs, real `EXPLAIN AST\|SYNTAX\|QUERY TREE\|PLAN [indexes=1]\|PIPELINE` (active `current_db`), DNF `OR` / `LIKE 'prefix%'` / `startsWith` / monotonic PK pruning + multi-partition `ScanRequest.partition_ids`, strict honesty (`0` silent drops in `bh_ast`, stored `COMMENT` in `bh_catalog`/`system.tables`/`system.columns`/`DESCRIBE`, explicit `Code: 48` for unimplemented DDL/SQL), and honest re-baseline of `oracle/in_scope_v1..v4.txt`. **Verified:** `1,122/1,122` unit tests (`0` errors/warnings), `0` legacy AST walkers, honest `0_stateless` parity: `v1` **`165/173` (`95.38%`)**, `v2` **`170/181` (`93.92%`)**, `v3` **`571/653` (`87.44%`)**, `v4` **`618/713` (`86.68%`)** (`0` timeouts), `fuzz_diff.py --seeds 1000` **`0` regressions**, `fuzz_clickbench_mutants.py` **`200/200`**, 1M ClickBench **`43/43`**, 100M `zstd_t64` regression check **`12.12 s`** In-Mem / **`21.90 s`** 3 GiB Spill / **`3.31 GiB`** peak RSS (`43/43`, `CHECK TABLE = 1`). | [phase12_analyzer_plan_ir_plan.md](phase12_analyzer_plan_ir_plan.md) | **Complete** |
| **Phase 13** | **Chunk-Streaming Pipeline & Universal Spill** — Pull/push chunk-streaming operator pipeline wired to streaming HTTP & streaming `INSERT ... SELECT`; route all `GROUP BY` (over JOINs/CTEs/subqueries) onto parallel spillable `bh_agg`; parallel vectorized `ORDER BY` + external merge-sort spill; hash-based spillable `DISTINCT` & `LIMIT BY` (CH 26.12 parity); `O(N)` sliding-window `WINDOW` with typed hash partitioning; dictionary-native `LowCardinality` hot paths. | [phase13_streaming_pipeline_spill_plan.md](phase13_streaming_pipeline_spill_plan.md) | **Next** |
| **Phase 14** | **Parallel & Spillable Hash `JOIN` + Subqueries** — Ground-up rewrite of `bh_exec_join`: single-build shared typed hash table (Robin Hood / Swiss hashing), streaming chunked probe, grace hash join disk spill under `MemoryTracker`, build-side selection & basic join reordering, `IS [NOT] DISTINCT FROM`, `ASOF JOIN`, hash-set `IN (SELECT ...)`, `EXISTS (SELECT ...)`. | [phase14_hash_join_subqueries_plan.md](phase14_hash_join_subqueries_plan.md) | Planned |

### Arc 3 — Core ClickHouse Data Modeling *(What Makes ClickHouse Actually ClickHouse)*

| Phase | Focus | Plan | Status |
|---|---|---|---|
| **Phase 15** | **Schema Evolution (`ALTER TABLE`) & Column Expressions** — Real `DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL` storage & evaluation; `ALTER TABLE ADD/DROP/MODIFY/RENAME/CLEAR COLUMN` (metadata-instant alters + lazy read-time schema reconciliation, materialized on merge); separate `PRIMARY KEY` from `ORDER BY`; persisted engine args in `bh_catalog`. | [phase15_schema_evolution_defaults_plan.md](phase15_schema_evolution_defaults_plan.md) | Planned |
| **Phase 16** | **`ReplacingMergeTree`, `SummingMergeTree` & `FINAL`** — `ReplacingMergeTree([ver[, is_deleted]])`, `SummingMergeTree([cols])`, vertical/columnar merge-time dedup & summation, streaming `SELECT ... FROM t FINAL` (fast-path for non-overlapping ranges), real `OPTIMIZE TABLE ... DEDUPLICATE BY <cols>`. | [phase16_specialized_mergetree_final_plan.md](phase16_specialized_mergetree_final_plan.md) | Planned |
| **Phase 17** | **`AggregateFunction`, `-State`/`-Merge`, `AggregatingMergeTree` & Views / MVs** — Binary CH 27.1 `AggregateFunction` & `SimpleAggregateFunction` storage, `-State`/`-Merge`/`merge(state)` + **CH 26.12 implicit `-Merge`** (`sum(state)`), `AggregatingMergeTree`, `CREATE VIEW`, `CREATE MATERIALIZED VIEW ... [TO target] AS SELECT ...`, `CREATE TABLE ... AS SELECT`. | [phase17_aggregating_mv_views_plan.md](phase17_aggregating_mv_views_plan.md) | Planned |
| **Phase 18** | **Lightweight `DELETE`, Patch-Part `UPDATE` & `TTL`** — Lightweight `DELETE FROM t WHERE ...` (`_row_exists`), Lightweight `UPDATE t SET ... WHERE ...` via **patch parts** (`_block_number`, `_block_offset` + changed cols), `system.mutations`, table & column `TTL ... DELETE` (incl. whole-partition fast drop on `minmax`). | [phase18_deletes_updates_ttl_plan.md](phase18_deletes_updates_ttl_plan.md) | Planned |
| **Phase 19** | **Secondary Data-Skipping Indices** — `INDEX name (expr) TYPE minmax \| set(N) \| bloom_filter \| tokenbf_v1 \| text GRANULARITY N`, write & delete-aware merge maintenance, `ALTER TABLE ADD/DROP/MATERIALIZE INDEX`, scan-time granule pruning & `EXPLAIN indexes = 1` reporting. | [phase19_skip_indices_plan.md](phase19_skip_indices_plan.md) | Planned |

### Arc 4 — Ergonomics & Everyday Analytical SQL

| Phase | Focus | Plan | Status |
|---|---|---|---|
| **Phase 20** | **Interactive CLI / REPL, `PrettyCompact` & `bloodhouse-client`** — `PrettyCompact` Unicode table formatter, pure `bh_repl` (history, multi-line, tab completion via `system.*`), interactive TTY mode in `bloodhouse-local`, dedicated `bloodhouse-client` over HTTP `Native` with `Ctrl-C` → `KILL QUERY`. | [phase20_cli_repl_plan.md](phase20_cli_repl_plan.md) | Planned |
| **Phase 21** | **Higher-Order Lambdas, OLAP Rollups & Probabilistic Aggregates** — `->` array lambdas (`arrayMap`, `arrayFilter`, `arrayExists`, `arrayAll`, `arrayReduce`, `arrayCount`, `arraySort`), `WITH ROLLUP`/`CUBE`/`GROUPING SETS`/`WITH TOTALS`, `QUALIFY`, `DISTINCT ON`, `INTERSECT`/`EXCEPT`, `uniq` (HLL)/`uniqCombined`/`topK`/`stddev*`/`var*`, `-Array`/`-ForEach`/`-OrNull`/`-OrDefault` combinators. | [phase21_lambdas_olap_aggs_plan.md](phase21_lambdas_olap_aggs_plan.md) | Planned |
| **Phase 22** | **Modern Columnar `JSON` / `Dynamic` / `Variant` Type** — ClickHouse 26.x native columnar `JSON` type (subcolumn storage, lazy type hints, subcolumn pruning, skip-index compatibility, bidirectional CH 27.1 MergeTree interop; skipping deprecated `Object('json')`). | [phase22_modern_json_type_plan.md](phase22_modern_json_type_plan.md) | Planned |

---

## Parked / Deferred Track

- **Vortex (`VTXF` v1) Columnar Format** — [deferred_vortex_plan.md](deferred_vortex_plan.md) *(parked post-Phase 8; Phases 7–8 already cover `Parquet`, `Arrow`, `ArrowStream`, and `Native`)*
- **ADBC / Arrow Flight SQL (`:8815`)** — [deferred_flightsql_plan.md](deferred_flightsql_plan.md) *(parked post-Phase 8; can drop cleanly on top of Phases 11 & 13 whenever wanted)*
- **Projections & Adaptive Codec Selection (CH 26.12 default)** — Optional targeted add-ons once core phases land.

## Permanent Non-Goals

Distributed / `Replicated*` / Keeper / `ON CLUSTER`, legacy TCP `:9000`, ~60 legacy/niche text & binary formats (`PCAP`, `XLSX`, `Form`, `Npy`, `ORC`, `Avro`), external lakehouse catalogs (`Iceberg`/`Unity`/`Glue`), `Kafka`/`Mongo`/`HDFS`, deprecated `Object('json')`, `Log`/`TinyLog`/`StripeLog`, RBAC/Kerberos, embedded AI agent, and ClickHouse's long tail of 1,000+ niche scalar functions.
