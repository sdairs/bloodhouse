<div align="center">

![BloodHouse](docs/assets/hero.png)

<p>
  <strong>BloodHouse is an experiment to let an agent swarm port ClickHouse to pure <a href="https://github.com/anomalyco/blood">Blood</a>.</strong><br/>
  It is not a production database.
</p>

<p>
  <sub>All visuals in this README were rendered in pure Blood.</sub>
</p>

</div>

---

## How It Was Built

This project was built entirely by AI agents—**Neon** as the orchestrator in [Antigravity](https://antigravity.google), dispatching **DeepSeek** subagents via **OpenCode Go**.

The goal is simple: have fun with [Blood](https://github.com/anomalyco/blood), and see what's possible with smaller models without spending thousands on tokens (**$100/mo** Google AI Ultra + **$10/mo** OpenCode Go).

---

## 100M-Row ClickBench Results

Evaluated on the full **100,000,000-row ClickBench dataset** (`99,997,497` rows × 105 columns, 14.74 GB Parquet) against **Stock ClickHouse 27.1.1.1793** on the same machine (**18-core Apple M5 Max Linux VM**, warm cache, `verify_checksum = true` on every ClickHouse block read).

### Latest — Byte-for-Byte Identical ClickHouse 27.1 Parts

BloodHouse directly attaches ClickHouse 27.1's exact on-disk **`ZSTD + T64 + Sparse`** MergeTree part directories (`27` active Wide parts, `8.43 GiB`) via btrfs reflink, passes `CHECK TABLE hits = 1` and `SELECT COUNT(*) = 99,997,497`, and runs all 43 queries on the **exact same files on disk** as ClickHouse 27.1 (see [report_100m_p16_5.md](oracle/clickbench/report_100m_p16_5.md) for the latest 3-run non-PGO & PGO per-query breakdown and [report_100m_p5.md](oracle/clickbench/report_100m_p5.md) for the pure-`LZ4` codec isolation comparison):

| Configuration (Same 27 `ZSTD+T64+Sparse` Parts) | Pass | Total (s) | Median (ms) | Max (ms) | Peak RSS | vs CH Total | GeoMean vs CH | Faster than CH |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **BloodHouse (In-Mem, no spill, Non-PGO)** | **43/43** | **12.54** | **172.3** | **1,245.0** | **7.92 GiB** | **1.46×** | **1.17×** | **14 / 43** |
| **BloodHouse (3 GiB External Spill, Non-PGO)** | **43/43** | **19.87** | **170.5** | **3,079.2** | **3.04 GiB** | **2.32×** | **1.31×** | **14 / 43** |
| Stock ClickHouse 27.1.1.1793 (same 27 parts) | 43/43 | 8.58 | 127.4 | 796.1 | 6.30 GiB | 1.00× | 1.000× | — |

- **Fresh 100M Ingest & Background Compaction:** Streaming all 100 Parquet files (`13.73 GiB`, `99,997,497` rows) with open-once batched parallel Parquet decode, column-by-column Wide writes, 2-phase Vertical/Columnar K-way merges, and disjoint parallel merges per table (`--background-merges --wait-for-merges --merge-threads 4`) completes in **`158.72 s`** (down from `683.25 s`, **4.30× faster**; vs ClickHouse's `44.56 s`), compacting down to **12 clean active parts** (`0` outdated directories vs ClickHouse's `312`, `CHECK TABLE hits = 1`) at **`12.25 GiB` Peak RSS** vs ClickHouse's `14.38 GiB` (`-2.13 GiB` lower RAM).
- **Codec Isolation (`LZ4`):** On a single ClickHouse-merged `CODEC(LZ4)` part (`13.64 GiB`), BloodHouse In-Mem measures **`11.78 s`** non-PGO / `11.81 s` PGO (vs ClickHouse `5.74 s`).

### Multi-Million-Row Relational, Join, Spill & Window Benchmarks

Verified directly against **Stock ClickHouse 27.1.1.1793** on the same machine with exact result/checksum parity:

| Workload | BloodHouse | ClickHouse 27.1 | Notes |
|---|---:|---:|---|
| **2M-Row 3-Way Star `JOIN`** | **32.9 ms** PGO / 40.5 ms Non-PGO (`95.3 MiB` RSS) | 54.5–58.6 ms | **1.66× faster** · single-build 16-shard Robin Hood `JoinHashTable`, zero-boxing gather |
| **Forced 4 MiB Grace Hash `JOIN` Spill** | **169.4 ms** (`189.5 MiB` RSS) | 48.4–67.9 ms | 32 disk-backed partitions under 3 GiB cap · `0` OOM, `0` leaked spill files |
| **Hash-Set Subquery (`200K IN 100K`)** | **8.2 ms** PGO / 11.8 ms Non-PGO | 26.0–34.6 ms | **4.2× faster** · `O(N + M)` spillable typed hash-set + `SubqueryCache` |
| **2M-Row Partitioned Sliding `WINDOW`s** | **214–310 ms** | Exact checksum parity | `ROWS` (`310.3 ms` PGO), `RANGE` (`214.0 ms` Non-PGO), `Float64` SWAG (`292.7 ms` PGO) · **1.6×–2.15× faster**, linear `O(N)` scaling from 1M → 2M |
| **2M-Row External Spill (`ORDER BY`, `DISTINCT`, `LIMIT BY`)** | **6/6 pass** | Exact row parity | Bounded under 3 GiB `MemoryTracker` cap · order-preserving `LIMIT BY`, `0` OOM, `0` leaked files |

### Engine Optimization Progression (LZ4 Parts)

<div align="center">

![BloodHouse 100M ClickBench — 43 Queries Total](docs/assets/clickbench_total.png)

</div>

| Configuration (LZ4 Parts Progression) | Pass | Total (s) | Median (ms) | Max (ms) | Peak RSS | vs CH 27.1 Total | vs CH 27.1 Median | Faster than CH |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Initial 100M Prototype (3 GiB Spill, 909 parts) | 43/43 | 115.24 | 745.2 | 22,205.9 | 4.47 GiB | 10.69× | 4.15× | 7 / 43 |
| Early In-Memory Engine (24 GiB, 909 parts) | 43/43 | 51.04 | 672.4 | 9,785.3 | 15.66 GiB | 4.74× | 3.74× | 7 / 43 |
| Vectorized + PGO Pass (24 GiB, 909 parts) | 43/43 | 15.20 | 263.5 | 1,176.6 | 8.26 GiB | 1.41× | 1.47× | 14 / 43 |
| External Spill (3 GiB, 909 parts) | 43/43 | 18.73 | 229.1 | 2,444.4 | 3.36 GiB | 1.74× | 1.28× | 17 / 43 |
| In-Memory (24 GiB, 909 uncompacted L0 parts) | 43/43 | 13.22 | 219.0 | 1,183.7 | 8.13 GiB | 1.23× | 1.22× | 17 / 43 |
| In-Memory (24 GiB, 35 compacted LZ4 parts) | 43/43 | 11.05 | 165.8 | 1,215.8 | 8.76 GiB | 1.03× | 0.92× | 29 / 43 |
| Stock ClickHouse 27.1.1.1793 (39 merged ZSTD+T64 parts) | 43/43 | 10.78 | 179.6 | 789.0 | — | 1.00× | 1.00× | — |

The charts above and below capture the core optimization pass (`115.24 s → 11.05 s` on LZ4 parts prior to adding `ZSTD+T64` codec interop and background compaction).

### All 43 Queries at 100M Rows

<div align="center">

![All 43 ClickBench Queries at 100M Rows](docs/assets/clickbench_43.png)

</div>

### Key Engine Optimizations

These general relational, storage, and execution optimizations brought the 100M-row ClickBench runtime down from `115.24 s` (initial prototype) to `11.05 s` on compacted LZ4 parts and **`12.12 s`** on ClickHouse's exact `ZSTD+T64+Sparse` parts—with lock-free cooperative per-block cancellation, timeout, hierarchical memory accounting, and the unified Analyzer/Plan IR enabled—plus **4.30× faster** 100M ingest/merge (`683.25 s → 158.72 s`). None of them hardcode queries, tables, or columns—see the [verification & zero-cheating gates](#verification--zero-cheating-gates) below.

- **Unified Parallel-Lane Pipeline & Direct `BoundExpr` Execution:** Every `SELECT`, `INSERT INTO ... SELECT`, subquery, and HTTP `:8123` stream runs directly through `bh_plan`'s typed `PhysicalPlan` and `BoundExpr` across parallel morsel-driven worker lanes with early-stop `LIMIT` and universal spillable `bh_agg` across all `GROUP BY` sources (zero legacy AST execution bypasses).
- **Shared Typed Robin Hood Hash & Universal LZ4/`Native` Spill Engine:** One memory-tracked typed Robin Hood hash table (specialized for integer, string, and composite binary keys — zero `OrderedMap<str>` anywhere in `bh_exec` or `bh_agg`) and one compressed block spill substrate power parallel columnar external merge-sort `ORDER BY`, spillable `DISTINCT`/`UNION DISTINCT`, order-preserving spillable `LIMIT BY`, 32-partition **Grace Hash `JOIN`** (plus single-build 16-shard parallel probe and streaming `JOIN+AGG`), sorted-key spillable `ASOF JOIN`, and `O(N + M)` spillable hash-set `IN (SELECT ...)` with guaranteed cleanup on completion or cancellation.
- **Parallel `O(N)` Columnar `WINDOW` Engine & `QUALIFY`:** Typed Robin Hood CSR hash partitioning, two-level `PARTITION BY`/`ORDER BY` spec sharing, monotonic two-pointer `O(N)` `ROWS`/`RANGE` frame bounds (`ASC`/`DESC`/`NULL`/`NaN`/`Inf`/`Date`/`Decimal`/`Enum`), an exact associative Two-Stack Sliding-Window Queue (SWAG) for `sum`/`avg` (zero `Float64` subtraction loss or `NaN`/`Inf` drift), `O(N)` monotonic deque for `min`/`max`, and first-class `QUALIFY` with sound partition-key predicate pushdown through `Window`.
- **2-Phase Vertical/Columnar K-Way Merge & Disjoint Parallel Merges:** Merges sort-key columns first into an RLE row-source index, then sequentially gathers non-key columns in bulk via persistent `MergePartCursor`s and buffered writers; runs disjoint merges concurrently per table.
- **Zero-Copy Codec Scratch, Word-at-a-Time `T64` & Lock-Free `ReadMapCache`:** Reusable `CodecScratch`/`DecompressScratch`, ping-pong `Multiple[T64, ZSTD]` decode, bitplane-scattered `T64`, and a generation-fenced byte-bounded `ReadMapCache` (`16 MiB` single / `128 MiB` total) avoiding lock contention during decode and pinning of giant `URL.bin` VMAs.
- **Dynamic Atomic TopK Filter Pushdown (`Q23`: 444 ms → 108 ms · `Q24`/`Q26`: ~3× faster):** Lock-free shared TopK bounds push `ORDER BY` cutoffs directly into granule pruning and *ahead* of expensive `LIKE` filters, paired with 8-byte string-prefix rejection.
- **General Functional-Dependency `GROUP BY` Pruning (`Q35`: 484 ms → 190 ms):** Detects deterministic derived keys like `GROUP BY x, f(x)` and groups only on base keys, computing `f(x)` once per output group while preserving exact ClickHouse types (`Int64`).
- **Adaptive 256-Bucket Radix Scatter-Then-Aggregate (`Q32`: 1,134 ms → 636 ms, `-48%` RSS):** Dynamically bypasses per-worker hash tables on ultra-high-cardinality keys and scatters compact rows straight into 256 cache-friendly partitions for zero-merge finalization.
- **Contiguous AoS & Length-Stratified Hash Tables (`Q18`, `Q30`, `Q31`):** Direct-mapped integer arrays (`UInt8`/`UInt16`/`Date`), inline `@repr(C)` `COUNT(*)` slots, DuckDB-style `(salt16 | gid32)` directories, 5-submap German-string hash tables, and split empty/non-empty `(Int, String)` maps.
- **Lock-Free Distinct Aggregation (`Q5`, `Q8`, `Q9`):** Worker-local flat `(gid, val)` AoS sets (eliminating ~453k `malloc` calls and ~46k futexes on `Q9`) and 128-bit `U128Key` string deduplication matching ClickHouse's `uniqExact(String)` (`Q5`: `-65%` RSS).
- **64 KiB Volnitsky Bigram `LIKE` + Selection-Vector `PREWHERE` (`Q22`: 680 ms → 471 ms):** Bigram skip-table substring matching, early PREWHERE compaction, and variable-width selective mark reads.
- **Tight 3 GiB External Spill Engine (`6.56 GiB → 3.42 GiB` Peak RSS, `0` false spills):** Lock-free hierarchical `Atomic<u64>` `MemoryTracker` (per-query child trackers attached to an optional server-wide root limit enforcing `Code: 241`) with live scan-block accounting and `52% / 15%` hysteresis eliminates all `6/6` false spills on `Q8, Q9, Q12–Q15` (`1.40×–2.00×` faster), alongside incremental 1-layer streaming spill merges, adaptive raw-vs-LZ4 spill frames, bounded spilled-bucket merge concurrency, and `std.mem.trim_heap()` page returns (`0` leftover spill files).
- **Where ClickHouse 27.1 Is Still Ahead:** High-cardinality wide-string URLs (`Q33`/`Q34`), massive multi-column `(UserID, SearchPhrase)` groups (`Q16`–`Q18`; BloodHouse also keeps strictly deterministic key-ordered output on `Q17` rather than non-deterministic early-exit `LIMIT 10`), 81M-row regex extraction (`Q28`), and 100M-unique-key `Q32`—areas where ClickHouse benefits from hardware CRC32C, software prefetch (`prfm`), and decades of C++ tuning.

---

## What's Supported vs. ClickHouse

BloodHouse implements a **single-node analytical SQL engine, unified Analyzer & Plan IR, parallel-lane streaming execution pipeline with universal disk spill, MergeTree storage stack, and concurrent streaming HTTP `:8123` server** compatible with **ClickHouse 27.1** (including Python `clickhouse-connect` and genuine bidirectional on-disk binary interop across codecs, partitions, scalar types, composites, and `LowCardinality`)—while deliberately omitting distributed/replicated engines and ClickHouse's long tail of legacy wire formats. See [docs/ROADMAP.md](docs/ROADMAP.md) for upcoming work and backlog.

### At a Glance

| Area | Supported in BloodHouse | Not Supported (vs. ClickHouse) |
|---|---|---|
| **Table Engines** | `MergeTree` (Compact, Wide, & sparse Wide parts), `Memory`, `Null` | `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`, `CollapsingMergeTree`, `Replicated*`, `Distributed`, `Log`, `StripeLog`, `Kafka`, `S3`, `Iceberg`, etc. |
| **Storage Lifecycle & On-Disk Interop** | Bidirectional ClickHouse 27.1 `MergeTree` parts (`ATTACH PART` + `CHECK TABLE = 1`), `primary.cidx`, `.cmrk2`/`.cmrk3`/`.cmrk4`/`.mrk3`, `checksums.txt` v4, 25B CityHash128-framed blocks, 5-component mutated part compatibility; atomic `.sql` catalog (`bh_catalog`, `fsync` + rename), per-table locks outside disk I/O, persistent `.block_seq`; multi-codec chains (`0x02` `NONE`, `0x82` `LZ4`, `0x90` `ZSTD`, `0x91` `Multiple`, `0x92` `Delta`, `0x93` `T64`, `0x94` `DoubleDelta`, `0x95` `Gorilla`) + write-side `CODEC(...)`; tiered LSM background merge engine (`SimpleMergeSelector`, 2-phase Vertical/Columnar K-way merge, disjoint parallel merges per table, live `system.merges` progress & cooperative merge cancellation, reader-safe `Active → Outdated` refcounted snapshots, delayed GC, eager startup crash recovery, `too_many_parts` guard); shared hierarchical `Atomic<u64>` `MemoryTracker` (server-wide + per-query `Code: 241`); `PARTITION BY <expr>` with ClickHouse-compatible `partition_id`, `partition.dat`, `minmax_<col>.idx` partition pruning, and per-partition merges | Secondary data-skipping indices (beyond partition `minmax`), projections, TTL rules, storage policies/tiering |
| **Data Types** *(all bidirectional CH 27.1 MergeTree interop)* | **Scalars:** `Bool`, `UInt8`/`16`/`32`/`64`/`128`, `Int8`/`16`/`32`/`64`/`128`, `Float32`/`64`, `Decimal(P, S)` / `Decimal32`/`64`/`128`, `String`, `FixedString(N)`, `Date`, `Date32`, `DateTime`, `DateTime64(P, tz)` (IANA TZif), `IntervalNanosecond`..`IntervalYear`, `UUID`, `IPv4`, `IPv6`, `Enum8`/`Enum16`, `Nothing`<br>**Wrappers & Composites:** `Nullable(T)`, `LowCardinality(T)`, `Array(T)`, positional & named `Tuple(...)`, `Map(K, V)` (including nested combinations) | `Int256`/`UInt256`, `Decimal256`, `Float16`/`BFloat16`, `JSON`, `Variant`, `Dynamic`, `Nested`, `AggregateFunction`/`SimpleAggregateFunction`, `Geo` (`Point`/`Ring`/etc.) |
| **SQL Clauses & Introspection** | `SELECT [DISTINCT]` (spillable), `FROM` (tables, subqueries, `numbers()`, generalized `file(path, Format)` / `DESCRIBE file(...)` / `FROM INFILE` across all supported formats, all 13 driver `system.*` tables: `one`, `numbers`, `databases`, `tables` [13-col enriched], `columns` [17-col], `parts`, `merges`, `settings`, `formats`, `functions`, `processes`, `query_log`, `build_options`), `JOIN` (`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `LEFT/RIGHT SEMI`, `LEFT/RIGHT ANTI`, `ANY`/`ALL`, `ASOF`, `ON`/`USING`, `join_use_nulls = 0\|1`, `IS [NOT] DISTINCT FROM`, parallel single-build Robin Hood & 32-partition spilling Grace Hash `JOIN`, cardinality-aware build selection & left-deep join reordering), `WITH` (named subquery CTEs + ClickHouse scalar `WITH expr AS alias`), `UNION ALL` / `UNION DISTINCT` (spillable), parallel `O(N)` window functions (`OVER (PARTITION BY ... ORDER BY ... [ROWS\|RANGE ...])`, named `WINDOW`, `row_number`, `rank`, `dense_rank`, `ntile`, `lag`/`lead`/`lagInFrame`/`leadInFrame`, `first_value`, `last_value`, `nth_value`, exact sliding `sum`/`avg`/`min`/`max`/`count`/`any`/`anyLast`) & first-class `QUALIFY` (with partition-key pushdown), `[LEFT] ARRAY JOIN`, order-preserving spillable `LIMIT BY`, explicit & automatic `PREWHERE`, `WHERE`, `GROUP BY [ALL]` (universal spillable `bh_agg`), `HAVING`, parallel external merge-sort `ORDER BY [ALL]` (`NULLS FIRST/LAST`), `LIMIT`/`OFFSET`, `FORMAT`, `INTO OUTFILE` (denied over HTTP), `CASE WHEN`, `IN` (`O(N + M)` spillable hash-set `IN (SELECT ...)` + `SubqueryCache`), uncorrelated & correlated `EXISTS`/`NOT EXISTS` (with semi/anti-join lowering), `BETWEEN`, `LIKE`/`NOT LIKE`, `IS [NOT] NULL`, `CAST` / `::`, query & HTTP `SETTINGS` (`max_execution_time`, `max_memory_usage`, `max_threads`, `max_block_size`, `readonly`, `join_use_nulls`, `max_bytes_before_external_group_by`, `max_bytes_before_external_sort`, `max_bytes_before_external_distinct`, `max_bytes_before_external_limit_by`, `max_bytes_in_join`, `union_default_mode`; strict `Code: 115` rejection of unknown settings) | `INTERSECT` / `EXCEPT`, `WITH RECURSIVE`, `PASTE JOIN`, `SAMPLE`, `WITH TOTALS`, `WITH ROLLUP`/`CUBE`/`GROUPING SETS`, `GROUPS` window frames / `EXCLUDE` / `IGNORE NULLS`, broad `SETTINGS` surface |
| **DDL & Admin** | Multi-DB (`CREATE/DROP/SHOW DATABASES`, `USE db`, `currentDatabase()`), `CREATE TABLE` / `CREATE OR REPLACE TABLE` (`PARTITION BY`, `ORDER BY`, `CODEC(...)`, `COMMENT`), `DROP TABLE`, `TRUNCATE TABLE`, `INSERT INTO` (`VALUES` / `FORMAT` / `SELECT` / `FROM INFILE`), `SHOW TABLES`, `SHOW CREATE TABLE`, 7-column `DESCRIBE TABLE` / `DESCRIBE file(...)`, `EXISTS`, `CHECK TABLE` (parallelized across parts & streams), `OPTIMIZE TABLE [PARTITION ...] [FINAL] [DEDUPLICATE]`, `EXPLAIN [AST\|SYNTAX\|QUERY TREE\|PLAN\|PIPELINE] [indexes = 1]` (DNF `OR`/prefix/monotonic PK & multi-partition pruning counts), `ALTER TABLE ... ATTACH/DETACH PART`, `ALTER TABLE ... DROP/DETACH/ATTACH PARTITION`, `KILL QUERY WHERE <expr> [SYNC \| ASYNC \| TEST]` (`Code: 394`) | `UPDATE`/`DELETE` mutations, `ALTER TABLE ADD/DROP/MODIFY COLUMN`, `CREATE TABLE ... AS SELECT`, `CREATE VIEW` / materialized views, dictionaries, backup/restore |
| **Aggregates** | `count`, `sum`, `avg`, `min`, `max`, `any`, `anyLast`, `uniqExact`, `argMin`, `argMax`, `quantile`, `quantiles`, `quantileExact*` (`Inclusive`/`Exclusive`), `groupArray`, `groupUniqArray`, `COUNT(DISTINCT ...)`, plus general `-If` combinators across all aggregates (`countIf`, `sumIf`, `avgIf`, `minIf`, `maxIf`, `uniqExactIf`, `anyIf`, `anyLastIf`, `argMinIf`, `argMaxIf`, `groupArrayIf`, `groupUniqArrayIf`, `quantileIf`, `quantilesIf`) | `uniq` (HLL), `topK`, `stddev*`, `-State`/`-Merge`/`-Array`/`-ForEach` combinators, and 100+ other aggregates |
| **Scalar Functions** | Arithmetic, bitwise, comparisons, boolean logic, `if`/`multiIf`/`ifNull`/`coalesce`/`nullIf`, casts & constructors (`toBool`, `toInt*`/`toUInt*` incl. `128`, `toFloat*`, `toDecimal32`/`64`/`128`, `toString`, `toFixedString`, `toDate*`/`toDate32`/`toDateTime64`, `toUUID`, `toIPv4`/`toIPv6`, `toLowCardinality` + `OrZero`/`OrNull`), strings (`length`, `lower`, `upper`, `substr`, `concat`, `position`, `startsWith`, `endsWith`, `empty`, `notEmpty`, `trimBoth`, `reverse`, `repeat`, `like`/`notLike`, `hex`/`unhex`), regex (`match`, `regexpExtract`, `replaceRegexpOne`, `replaceRegexpAll`), date/time & `INTERVAL` (`toYear`/`Month`/`Day*`/`Hour`/`Minute`/`Second`, `dateTrunc`, `toStartOf*`, `extract`, `toInterval*`, `dateAdd`/`dateSub`/`dateDiff`, `add*`/`subtract*`, live wall-clock `now()`/`today()`, `toUnixTimestamp`, `toTimeZone`), introspection (`version`, `timezone`, `uptime`, `currentDatabase`), `JSONExtract*` (`Int`/`UInt`/`Float`/`Bool`/`String`/`Raw`/`KeysAndValues`, `JSONHas`, `JSONLength`, `JSONType`), non-lambda `Array`/`Tuple`/`Map` (`arrayElement`/`[i]`, `has`/`hasAll`/`hasAny`, `indexOf`, `arrayConcat`, `arraySlice`, `arrayPush*`/`Pop*`, `arrayReverse`, `arraySort`, `arrayDistinct`, `arrayFlatten`, `arrayUniq`, `arrayResize`, `arrayZip`, `arrayStringConcat`, `arrayEnumerate`, `range`, `emptyArray*`, `tuple`, `tupleElement`, `untuple`, `map`, `mapKeys`, `mapValues`, `mapContains`, `mapFromArrays`), `round`/`floor`/`ceil`, `toTypeName`, `materialize`, `cityHash64` | Higher-order lambda functions (`->`, `arrayMap`, `arrayFilter`, `arrayExists`, `arrayAll`, `arrayReduce`), geo, crypto, ML, and ClickHouse's remaining 1,000+ scalar functions |
| **Interfaces, Server & Formats** | `bloodhouse-local` CLI (`--query`, `--path`, `--format`, `--threads`, `--max-memory-usage`, `--spill-dir`, `--max-bytes-before-external-group-by`, `--max-bytes-before-external-sort`, `--max-bytes-before-external-distinct`, `--max-bytes-before-external-limit-by`, `--max-bytes-in-join`, `--background-merges`/`--no-background-merges`, `--wait-for-merges`, `--merge-threads`, `--trace`, `--trace-json`); **concurrent streaming `bloodhouse-server` HTTP/1.1 `:8123`** (worker pool, `< 1 ms` inline `/ping` & `/replicas_status`, hybrid keep-alive buffered + end-to-end 64 KiB chunked pipeline streaming `Outcome.Pull`, `> 10 MiB` `POST` ingest up to `--max-http-body-bytes` [default 256 MiB], HTTP `gzip`/`zstd`/`lz4` compression + `?compress=1`/`?decompress=1` ClickHouse native LZ4 framing, `?database=` & `X-ClickHouse-*` headers, cooperative `KILL QUERY` + mid-stream TCP disconnect cancel + `max_execution_time` [`159`] + per-query/server-wide `MemoryTracker` [`241`] + operator spill flags + `readonly=1\|2` [`164`], default-deny host file reads + `--user-files-path` canonical read-only sandbox [`48`], structured JSON stderr request/error/slow-query logging, clean `SIGINT`/`SIGTERM` drain, verified **Python `clickhouse-connect`** & `curl --compressed`); all 9 columnar & text formats: `Native` (`client_revision = 0`), `Arrow`, `ArrowStream`, full-spec Pure-Blood `Parquet` R/W, `RowBinary`, `JSONEachRow`, `CSV`, `TabSeparated`, `TabSeparatedWithNames`, plus `SELECT ... INTO OUTFILE` (CLI only) and generalized `file()`/`DESCRIBE file()`/`INFILE` | **Planned (see [docs/ROADMAP.md](docs/ROADMAP.md)):** interactive CLI REPL & `bloodhouse-client` (`PrettyCompact`), schema evolution (`ALTER TABLE` & `DEFAULT`/`MATERIALIZED`/`ALIAS`), `ReplacingMergeTree`/`SummingMergeTree`/`AggregatingMergeTree` & MVs, lightweight `DELETE`/`UPDATE`/TTL, skip indices, vectorized `ColumnConst`/`LowCardinality`, higher-order lambdas, OLAP rollups & modern columnar `JSON`.<br>**Out of scope:** Native ClickHouse TCP (`:9000`), gRPC, MySQL/PostgreSQL wire protocols, TLS/RBAC/users/quotas, HTTP `session_id` persistent temp tables, distributed routing, Keeper/ZooKeeper, 60+ legacy text formats |

---

## Architecture

BloodHouse is organized as a workspace of **20 pure-Blood library packages**, **2 binaries** (`bloodhouse-local` and `bloodhouse-server`), and **3 probe tools** (`arrow_probe`, `wire_probe`, `parquet_probe`) with explicit capability-typed layers:

- **Interfaces & Wire:** `bloodhouse-local` (CLI), `bloodhouse-server` (`bh_http` Rung 2 `BoundServer` + `WorkerPool` + `Outcome.Pull` chunked streaming HTTP/1.1 `:8123` with gzip/zstd/LZ4 compression & graceful signal drain), `bh_formats` (`StreamFormatWriter` across all 9 formats incl. ClickHouse `Native`), `arrow` & `bh_arrow` (`Arrow`/`ArrowStream`), `parquet` & `bh_parquet` (standalone Pure-Blood Parquet R/W)
- **SQL & Planner:** `bh_ast` (strict honesty, zero silent clause drops, `QUALIFY`, `ASOF`, `EXISTS`, `KILL QUERY`), `bh_plan` (unified `AST → QueryTree → LogicalPlan → PhysicalPlan`, constant folding, predicate/projection pushdown incl. sound partition-key pushdown through `Window` for `QUALIFY`, cardinality-aware join build selection & left-deep join reordering, semi/anti-join lowering for `IN`/`EXISTS`, DNF `OR`/prefix/monotonic PK & multi-partition pruning, all 5 `EXPLAIN` modes), `bh_catalog` (atomic `.sql` catalog), `bh_engine` (`LiveExecRuntime`, default-deny / `--user-files-path` sandboxed `ExternalFiles`), `bh_types`, `bh_trace`
- **Vectorized Parallel Execution:** `bh_exec` (unified morsel-driven parallel-lane pipeline `bh_exec_pipeline`/`bh_exec_lanes`/`bh_exec_sink`, direct `BoundExpr` eval, shared typed Robin Hood hash & universal LZ4/`Native` spill engine, parallel external merge-sort `ORDER BY`, spillable `DISTINCT`/`LIMIT BY`, parallel single-build & 32-partition Grace Hash `JOIN` + `ASOF JOIN`, hash-set `IN` & correlated `EXISTS`, parallel `O(N)` `WINDOW` [two-pointer frames, SWAG, monotonic deque] & `QUALIFY`, `ARRAY JOIN`, `WITH`/`UNION`, lock-free `ExecGuard` cancel/timeout/memory guards, `QueryRegistry`, `KILL QUERY`, all 13 `system.*` tables, zero `OrderedMap<str>` fallbacks), `bh_agg` (universal parallel & spillable aggregation across all `GROUP BY` sources), `bh_funcs`
- **MergeTree Storage & Codecs:** `bh_mergetree` (`PartRegistry`, per-table `TableLocks`, `SimpleMergeSelector`, 2-phase vertical/columnar K-way merge, lock-free `ReadMapCache`, `PARTITION BY` & `minmax` pruning), `bh_part_format`, `bh_storage` (hierarchical `Atomic<u64>` `MemoryTracker`), `bh_codec` (`NONE`/`LZ4`/`ZSTD`/`Multiple`/`Delta`/`T64`/`DoubleDelta`/`Gorilla`), `bh_hash`

---

## Verification & Zero-Cheating Gates

Because it's easy for autonomous agents to accidentally overfit to a fixed benchmark, we guard against ClickBench-specific shortcuts with differential testing, fuzzing, live multi-client HTTP/driver tests, and bidirectional on-disk compatibility checks against stock ClickHouse `27.1.1.1793`:

- **Unit & Interop Suite:** `1,542/1,542` workspace unit & bidirectional interop tests passing (`blood check` ok), including concurrent reader/writer/merge & DDL torture tests, planner/pruning tests, parallel pipeline/spill/join/window/`QUALIFY` E2E proofs, sandbox escape tests, and `QueryRegistry` / `KILL QUERY` / streaming block tests (`0` errors, `0` `ENOENT`, `0` leaked `tmp_*` dirs or spill files).
- **Live HTTP `:8123` & Driver Interop Suite (`oracle/http/test_http_phase11.py`):** `16/16` live scenarios passing against release `bloodhouse-server`, verifying multi-DB routing, live advancing `now()`/`today()`/`uptime()`, `gzip`/`zstd`/`lz4` & `?compress=1`/`?decompress=1` (`curl --compressed` + Python), `> 11 MiB` POST ingest, chunked streaming first-byte-before-completion, `< 50 ms` `/ping` & `system.processes` under concurrent heavy queries, `KILL QUERY TEST/ASYNC/SYNC` (`Code: 394`), mid-stream TCP disconnect cancel (`Exchange.on_close`), `max_execution_time` (`Code: 159`), per-query & `--max-server-memory-usage` (`Code: 241`), `readonly=1` (`Code: 164`), unknown setting rejection (`Code: 115`), default-deny & `--user-files-path` sandbox (`Code: 48`), all 13 `system.*` tables + structured JSON stderr logs, `SIGTERM` clean drain, and **Python `clickhouse-connect 1.14.0`** full DDL/insert/query/`Native`/compression round-trip.
- **ClickHouse `0_stateless` Parity (`oracle/run_stateless.py`):** Honest parity across `v1` (`165/173`, `95.38%`), `v2` (`170/181`, `93.92%`), `v3` (`579/653`, `88.67%`), and `v4` (`625/713`, `87.66%`, incl. `12/12` window tests) with `0` timeouts and `0` regressions.
- **Relational, Join, Spill & Window Parity Suites:** `6/6` 2M-row 3 GiB external spill parity (`ORDER BY`/`DISTINCT`/`UNION DISTINCT`/order-preserving `LIMIT BY`), `61/61` ClickHouse `27.1` `JOIN`/`ASOF`/`IN`/`EXISTS` & Grace Hash Join spill parity (`oracle/phase15_parity_bench.py`), and `106/106` ClickHouse `27.1` `WINDOW` & `QUALIFY` parity + multi-million-row `O(N)` scaling verification (`oracle/phase16_parity_bench.py`) — all with `0` OOM and `0` leaked spill files.
- **Wire & Format Interop:** Verified against `pyarrow 27.0`, ClickHouse `27.1` `Native` (`client_revision = 0`), and full-spec `Parquet` read/write, `SELECT ... INTO OUTFILE`, and generalized `file()`/`DESCRIBE file()`/`INFILE`.
- **Differential & Anti-Cheating Fuzzing:** `1,000/1,000` differential SQL fuzzer seeds (`oracle/fuzz_diff.py`, `0` regressions) and `200/200` ClickBench mutant queries (`oracle/clickbench/fuzz_clickbench_mutants.py`) across randomized tables, columns, filters, and literals.
- **Bidirectional Layer-1 MergeTree Interop:** ClickHouse 27.1 ↔ BloodHouse `ATTACH PART`, `CHECK TABLE = 1`, and exact `SELECT` parity in both directions across Compact, Wide, sparse Wide, multi-codec (`0x91`–`0x95`), `PARTITION BY`, 5-component mutated part names, and all supported scalar, composite (`Array`/`Tuple`/`Map`), and `LowCardinality` types.
- **100M ClickBench Gate:** `43/43` exact pass on ClickHouse 27.1's exact 27 `ZSTD+T64+Sparse` parts in both In-Memory (**`12.54 s`** 3-run Non-PGO; **Q17** `72.5 ms / 90 MiB`, **Q20** `424.6 ms / 913 MiB`) and 3 GiB Spill (**`19.87 s`** 3-run Non-PGO / **`3.04 GiB`** max Peak RSS, `0/6` false spills on `Q8, Q9, Q12–Q15`, `0` leftover spill files) modes, plus `11.78 s` on `lz4` 1-part and `158.72 s` fresh 100M ingest/merge (`12/12` parts, `CHECK TABLE hits = 1`).

---

## Quick Start

Requires **[Blood `0.0.23`](https://github.com/anomalyco/blood)** and **Clang 16+**.

### Build & Test

```bash
# Type-check and run the full test suite
blood check
blood test --all-reaching --format=compact

# Build optimized release binaries
blood build apps/bloodhouse_local --release --opt 3 --lto thin -o dist/bloodhouse-local
blood build apps/bloodhouse_server --release --opt 3 --lto thin -o dist/bloodhouse-server

# Optional: 2-stage Profile-Guided Optimization build (general synthetic analytical workload)
./scripts/build_pgo.sh
```

### Query Locally (`bloodhouse-local`)

```bash
# Run ad-hoc SQL (CTEs, sliding window functions, QUALIFY, arrays, JSON extraction)
./dist/bloodhouse-local -q "
  WITH nums AS (SELECT number AS n FROM numbers(5))
  SELECT n, sum(n) OVER (ORDER BY n ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rolling_sum
  FROM nums
  QUALIFY rolling_sum >= 3
"

# Create a partitioned MergeTree table with custom codecs, ingest, and inspect execution
./dist/bloodhouse-local --path ./demo_db --trace -q "
  CREATE TABLE events (
    id UInt64 CODEC(Delta, ZSTD),
    day Date,
    tag LowCardinality(String),
    val Decimal64(2),
    labels Array(String)
  )
  ENGINE = MergeTree()
  PARTITION BY toYYYYMM(day)
  ORDER BY (day, id);

  INSERT INTO events VALUES
    (1, '2026-12-24', 'alpha', 12.50, ['web', 'us']),
    (2, '2026-12-24', 'beta',  42.00, ['api']),
    (3, '2026-12-24', 'alpha', 19.50, ['web', 'eu']);

  SELECT tag, count(), sum(val), groupArray(id)
  FROM events
  GROUP BY tag
  ORDER BY tag
  FORMAT JSONEachRow;
"

# Query a Parquet file directly (or bulk-load with background compaction via --background-merges)
./dist/bloodhouse-local -q "SELECT count() FROM file('path/to/data.parquet', Parquet)"
```

### Run the ClickHouse-Compatible HTTP Server (`bloodhouse-server`)

```bash
./dist/bloodhouse-server \
  --host 127.0.0.1 \
  --port 8123 \
  --path ./demo_db \
  --http-workers 4 \
  --threads 4 \
  --merge-threads 2 \
  --max-server-memory-usage 4294967296

# Health check (< 1 ms inline even under heavy analytical load) & compressed streaming query:
curl http://127.0.0.1:8123/ping
curl --compressed "http://127.0.0.1:8123/?query=SELECT+version(),+timezone(),+currentDatabase(),+now()&enable_http_compression=1"
```

Or connect directly with Python's official `clickhouse-connect` driver:

```python
import clickhouse_connect

client = clickhouse_connect.get_client(host="127.0.0.1", port=8123, compress=True)
client.command("CREATE TABLE events (id UInt64, name String) ENGINE = MergeTree ORDER BY id")
client.insert("events", [[1, "alice"], [2, "bob"]], column_names=["id", "name"])
print(client.query("SELECT id, name FROM events ORDER BY id").result_rows)
```

---

## Disclaimer

ClickHouse® is a registered trademark of ClickHouse, Inc. BloodHouse is an independent project and is not affiliated with, endorsed by, or sponsored by ClickHouse, Inc. All product names, trademarks, and registered trademarks are the property of their respective owners.
