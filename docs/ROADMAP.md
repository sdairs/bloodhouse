# BloodHouse Roadmap

Short index of upcoming phase charters, deferred backlog items, and permanent non-goals. Each phase doc defines **what** to accomplish and **what** it sets up next; the swarm planner designs the *how* against the live repo at kickoff.

---

## Upcoming Phases

### Arc 2 — Parallel Execution Core

| Phase | System | Charter | Status |
|---|---|---|---|
| **13** | **Unified Parallel-Lane Execution Engine, Direct `BoundExpr` Eval & Universal `bh_agg`** | [phase13_parallel_pipeline_plan.md](phase13_parallel_pipeline_plan.md) | **Complete** (`43/43` 100M `zstd_t64` In-Mem `13.46 s` / 3 GiB Spill `24.01 s` / `3.38 GiB` peak RSS, `623/713` `0_stateless` `v4` (`+5`, `0` reg), `16/16` HTTP `:8123`, `0` `Passthrough` `SELECT` bypasses) |
| **14** | **Shared Robin Hood Hash & Universal Spill (`ORDER BY`, `DISTINCT`, `LIMIT BY`)** | [phase14_hash_spill_operators_plan.md](phase14_hash_spill_operators_plan.md) | **Complete** (shared typed Robin Hood hash + LZ4/`Native` universal spill engine; parallel columnar external merge-sort `ORDER BY`, spillable `DISTINCT`/`UNION DISTINCT`, order-preserving spillable `LIMIT BY`; `6/6` 2M-row 3 GiB `MemoryTracker` ClickHouse `27.1` parity with `0` OOM & `0` leaked spill files; `43/43` 100M `zstd_t64` In-Mem `12.82 s` / `13/13` 3 GiB Spill `19.13 s`; `623/713` `0_stateless` `v4` (`0` reg), `1000/1000` `fuzz_diff`, `200/200` ClickBench mutants, `1,287/1,287` unit tests) |
| **15** | **Parallel & Spillable Hash `JOIN` + Subqueries (`IN`/`EXISTS`/`ASOF`)** | [phase15_hash_join_subqueries_plan.md](phase15_hash_join_subqueries_plan.md) | **Complete** (single-build shared typed Robin Hood `JoinHashTable` with parallel 16-shard build, zero-boxing vectorized gather, end-to-end streaming `PipeSink` build/probe & `JOIN+AGG`, 32-partition Grace Hash Join spill under `max_bytes_in_join` / `MemoryTracker`, cardinality-aware build-side selection & connected left-deep join reordering, sorted-key spillable `ASOF JOIN`, O(N + M) spillable hash-set `IN (SELECT ...)` + `SubqueryCache`, uncorrelated & correlated `EXISTS`/`NOT EXISTS` + semi/anti-join lowering, zero `OrderedMap<str>` in `bh_exec_join*`; `61/61` Phase 15 ClickHouse `27.1` parity, 2M-row star3 `34.6 ms` / `98.5 MiB` RSS vs CH `58.0 ms`, 4 MiB forced Grace spill under 3 GiB cap `156.6 ms` / `0` OOM / `0` leaked spill files, `200K IN 100K` `11.4 ms` vs CH `23.5 ms`; `43/43` 100M `zstd_t64` In-Mem `12.78 s` / `13/13` 3 GiB Spill `20.30 s`, `43/43` 1M ClickBench, `623/713` `0_stateless` `v4` (`+5`, `0` reg), `1000/1000` `fuzz_diff`, `200/200` ClickBench mutants) |
| **16** | **Parallel `O(N)` `WINDOW` Engine & `QUALIFY`** | [phase16_window_qualify_plan.md](phase16_window_qualify_plan.md) | **Complete** (parallel columnar $O(N)$ window engine with typed Robin Hood CSR hash partitioning via `assign_group_ids`, two-level `PARTITION BY` / `ORDER BY` spec sharing, `OpMemAccount` memory tracking & `ExecGuard` cancellation, zero-boxing columnar sort/peers, monotonic two-pointer $O(N)$ `ROWS`/`RANGE` frame bounds across `ASC`/`DESC`/`NULL`/`NaN`/`Inf`/`Date`/`Decimal`/`Enum`, exact associative Two-Stack Sliding-Window Queue for `sum`/`avg` with zero Float64 subtraction loss or `NaN`/`Inf` drift, $O(N)$ monotonic deque for `min`/`max` with ClickHouse `NaN` parity, $O(N)$ columnar ranking/count/`any`/`anyLast`/`first_value`/`last_value`/`nth_value`/`lag`/`lead` + zero-boxing parallel assembler, first-class `QUALIFY` end-to-end across `bh_ast`/`bh_plan`/`bh_exec` + sound partition-key predicate pushdown through `Window` + all 5 `EXPLAIN` modes, zero `OrderedMap<str>` anywhere in `packages/bh_exec/` or `packages/bh_agg/`; `106/106` Phase 16 ClickHouse `27.1` parity, 2M-row partitioned `ROWS`/`RANGE`/`Float64` sliding windows scaling `1.91x–2.02x` from 1M→2M (`666.4 ms` / `421.0 ms` / `470.6 ms`) with exact ClickHouse `27.1` checksum parity, `12/12` `0_stateless` window tests, `625/713` `0_stateless` `v4` (`+2`, `0` reg), `43/43` 100M `zstd_t64` In-Mem `13.14 s` / `13/13` 3 GiB Spill `20.10 s`, `1000/1000` `fuzz_diff`, `200/200` ClickBench mutants) |
| **16.5** | **Pipeline Zero-Copy, Cache-Friendly Scans & High-Cardinality Aggregation Perf** | [phase16_5_pipeline_agg_perf_plan.md](phase16_5_pipeline_agg_perf_plan.md) | **Complete** (zero-clone unified pipeline & `PipeSink` ownership, schema-aware mark-aligned scan morsels [`8` marks narrow / `4` marks wide], skipped dead `row_idxs` & empty-output filter-only scans, ClickHouse `27.1` `GROUP BY ... [ORDER BY <keys>] LIMIT N [OFFSET M]` in-aggregator Top-K key pushdown with shared `TopKKeyGate` + dynamic PK scan prefilter, hoisted `uniqExact` batching, lazy short-string reserves, compact `FixedRowTable.dir32`, incremental scatter drain, direct AoS spill streaming, Arc-2-wide synthetic PGO script [`26.2 s`]; **Q17** `533.9 ms / 3,045 MiB → 72.5 ms / 90 MiB` [beats CH `100.2 ms / 345 MiB`], **Q20–Q23** RSS slashed 2.3×–4.7× [`Q20`: `2,138 → 913 MiB`, `Q23`: `1,139 → 243 MiB`], `Q4` `229 → 162 ms`, `2M` sliding windows **1.6×–2.15× faster** [`310/214/293 ms`]; 3-run 100M `zstd_t64` In-Mem `12.54 s` [Non-PGO] / `13.59 s` [PGO] vs CH `8.58 s`, 3 GiB Spill **`19.87 s` / `3.04 GiB` max RSS** [`0` leaked, `0` false spills], `lz4` 1-part `11.78 s`, `52/52` Phase 16.5 parity, `1,542/1,542` tests, `1000/1000` `fuzz_diff`, `200/200` ClickBench mutants, `43/43` 1M ClickBench; report: [report_100m_p16_5.md](../oracle/clickbench/report_100m_p16_5.md)) |
| **16.6** | **Runtime Observability & `EXPLAIN ANALYZE`** | [phase16_6_observability_explain_analyze_plan.md](phase16_6_observability_explain_analyze_plan.md) | **Complete** (zero-overhead-when-disabled `TraceLevel` [`Off`/`Stages`/`Operators`] & `QueryTracer default NoopTracer`, 20 dense `PE_*` profile events + stack-local `ProfileCounters`/`WorkerScope`, exclusive non-overlapping stage timers [`parse`, `plan`, `key_prune`, `io_read`, `decompress`, `decode`, `prewhere`, `filter`, `project`, `aggregate`, `topk_sort`, `join`, `window`, `spill`, `format`], Wall vs. Worker CPU + skew + parallelism, distinct `parts_read` vs. `chunks_read`, worker-inclusive `std.perf` alloc/copy accounting, consistent `peak_rss_bytes`, fixed waterfall units, MergeTree cache hit/miss counters, deterministic pre-order `OperatorProfile` tree across all 15 `PhysicalPlan` operators, `EXPLAIN ANALYZE [json = 1]`, 24-column `system.processors_profile_log` + `log_processors_profiles`, enriched `system.query_log`, truthful `X-ClickHouse-Summary` `read_bytes`/`written_rows`/`written_bytes`; `1,588/1,588` tests, `43/43` 1M ClickBench, `625/713` `0_stateless` `v4` [`0` reg], 100M `zstd_t64` In-Mem `12.08 s` / `13/13` 3 GiB Spill `14.60 s` [`3.04 GiB` max RSS]) |
| **16.7** | **Storage Read Path, Codecs, `ColumnSparse` & Multi-Step `PREWHERE`** | [phase16_7_storage_codecs_sparse_prewhere_plan.md](phase16_7_storage_codecs_sparse_prewhere_plan.md) | **Complete** (bounds-proven `CityHash128` [`29.35 GB/s`, `traps=0`], zero-`memset` high-water-mark `DecompressBuf` + `DecompressScratch` + word-store entropy codecs [`Delta(8)+LZ4` `4.2×`], bounded pooled `FdCache` + `pread` for `>16 MiB` `.bin` files eliminating `mmap_lock`/TLB churn, 1-slot-per-stream `WorkerReadCtx` block cache + compressed-block-aligned `ScanPlan.stripes` collapsing re-decompression to `~1.0×`, SIMD fixed-width decoders [`48–88 GB/s`] + bulk `ColumnData.append_from` [`11.4×–12.8×`] + two-pass pre-sized String decode, direct sparse decoding + first-class `ColumnSparse` with $O(\text{nnz})$ predicates & numeric/AoS aggregates + transparent `.to_dense()` fallback, metadata-backed cost-ordered multi-step `PREWHERE` in `bh_plan`/`EXPLAIN PLAN`/`EXPLAIN ANALYZE`, zero-clone stages, unrestricted `active_marks < total_marks` dead-mark skipping, selection-filtered String/fixed/sparse decode; 100M `lz4` 3-run In-Mem **`10.87 s`** [`16/43` CH wins; `Q1` `13.9 ms`, `Q2` `16.7 ms`, `Q3` `19.9 ms`, `Q7` `13.8 ms`, `Q21` `267 ms / 231 MiB`, `Q22` `345 ms / 279 MiB` inversion eliminated, `Q23` `177 ms`], 100M `zstd_t64` 3-run In-Mem **`12.25 s`** [`25/43` CH wins] / 13-query 3 GiB Spill **`15.00 s`**, `CHECK TABLE = 1` on `lz4` & `zstd_t64`, `1,607/1,607` tests, `43/43` 1M ClickBench, `625/713` `0_stateless` `v4` [`0` reg], `1000/1000` `fuzz_diff`, `200/200` ClickBench mutants) |
| **16.8** | **`EvalCol` Expression Boundary, Typed Top-K, String/Regex Kernels & Planner Passes** | [phase16_8_evalcol_topk_kernels_planner_plan.md](phase16_8_evalcol_topk_kernels_planner_plan.md) | Planned |
| **16.9** | **High-Cardinality Aggregation, `ChunkedArena`, `uniqExact` & Spill Engine Overhaul** | [phase16_9_agg_hash_uniq_spill_perf_plan.md](phase16_9_agg_hash_uniq_spill_perf_plan.md) | Planned |
| **16.10** | **Morsel-Parallel `JOIN`, Runtime Join Filters & `WINDOW`/Relational Operator Perf** | [phase16_10_join_runtime_filters_window_perf_plan.md](phase16_10_join_runtime_filters_window_perf_plan.md) | Planned |

### Milestone — Interactive Client & Terminal UX

| Phase | System | Charter | Status |
|---|---|---|---|
| **17** | **Interactive CLI / REPL, `PrettyCompact` & `bloodhouse-client`** | [phase17_cli_repl_plan.md](phase17_cli_repl_plan.md) | Planned |

### Arc 3 — Core ClickHouse Data Modeling

| Phase | System | Charter | Status |
|---|---|---|---|
| **18** | **Schema Evolution (`ALTER TABLE`) & Column Expressions (`DEFAULT`/`MATERIALIZED`/`ALIAS`/`EPHEMERAL`)** | [phase18_schema_evolution_defaults_plan.md](phase18_schema_evolution_defaults_plan.md) | Planned |
| **19** | **`ReplacingMergeTree`, `SummingMergeTree`, Streaming `FINAL` & `DEDUPLICATE BY`** | [phase19_specialized_mergetree_final_plan.md](phase19_specialized_mergetree_final_plan.md) | Planned |
| **20** | **`AggregateFunction`, `-State`/`-Merge`, Implicit Merge & `AggregatingMergeTree`** | [phase20_aggregating_mergetree_plan.md](phase20_aggregating_mergetree_plan.md) | Planned |
| **21** | **Views, `CTAS` & Trigger-on-Insert `MATERIALIZED VIEW`** | [phase21_views_materialized_views_plan.md](phase21_views_materialized_views_plan.md) | Planned |
| **22** | **Lightweight `DELETE`, Patch-Part `UPDATE` & `system.mutations`** | [phase22_lightweight_mutations_plan.md](phase22_lightweight_mutations_plan.md) | Planned |
| **23** | **Automated Data Retention (`TTL ... DELETE` & Partition Fast Drop)** | [phase23_ttl_retention_plan.md](phase23_ttl_retention_plan.md) | Planned |
| **24** | **Secondary Data-Skipping Indices (`minmax`, `set`, `bloom_filter`, `tokenbf_v1`, `text`)** | [phase24_skip_indices_plan.md](phase24_skip_indices_plan.md) | Planned |

### Arc 4 — Vectorization & Frontier Analytical SQL

| Phase | System | Charter | Status |
|---|---|---|---|
| **25** | **Column Encodings & Vectorization (`ColumnConst` & Dictionary-Native `LowCardinality`)** | [phase25_column_encodings_vectorization_plan.md](phase25_column_encodings_vectorization_plan.md) | Planned |
| **26** | **Higher-Order Lambdas (`->`) & Vectorized Array Functions** | [phase26_lambdas_array_hof_plan.md](phase26_lambdas_array_hof_plan.md) | Planned |
| **27** | **OLAP Rollups, Set Ops & Probabilistic/Statistical Aggregates + Combinators** | [phase27_olap_rollups_prob_aggs_plan.md](phase27_olap_rollups_prob_aggs_plan.md) | Planned |
| **28** | **Modern Columnar `JSON` / `Dynamic` / `Variant` Type** | [phase28_modern_json_type_plan.md](phase28_modern_json_type_plan.md) | Planned |

---

## Deferred / Backlog

- **Vortex (`VTXF` v1) Columnar Format** — [deferred_vortex_plan.md](deferred_vortex_plan.md) *(deferred; `Parquet`, `Arrow`, `ArrowStream`, and `Native` already cover core columnar I/O)*
- **ADBC / Arrow Flight SQL (`:8815`)** — [deferred_flightsql_plan.md](deferred_flightsql_plan.md) *(can drop on top of streaming HTTP & the parallel pipeline later)*
- **Projections & Adaptive Codec Selection** — Optional targeted add-ons once core MergeTree engines and skip indices land.
- **`TTL ... TO VOLUME` / `RECOMPRESS` / `GROUP BY`** — Optional follow-ups beyond `TTL ... DELETE`.
- **Profile-Guided Optimization (PGO)** — `scripts/build_pgo.sh` *(parked until post-Arc-4 release tuning; stock ClickHouse `27.1` ships without PGO [`-O3 -flto=thin`], and small synthetic training regressed 100M ClickBench due to unprofiled hot paths — do not maintain or run `--pgo` during feature/perf phases)*.

---

## Permanent Non-Goals

Distributed / `Replicated*` / Keeper / `ON CLUSTER`, legacy TCP `:9000`, ~60 legacy/niche text & binary formats (`PCAP`, `XLSX`, `Form`, `Npy`, `ORC`, `Avro`), external lakehouse catalogs (`Iceberg`/`Unity`/`Glue`), `Kafka`/`Mongo`/`HDFS`, deprecated `Object('json')`, `Log`/`TinyLog`/`StripeLog`, `Ordinary` DBs, RBAC/Kerberos, embedded AI agent, and ClickHouse's long tail of 1,000+ niche scalar functions.
