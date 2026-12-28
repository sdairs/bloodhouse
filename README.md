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

Evaluated on the full **100,000,000-row ClickBench dataset** (`99,997,497` rows × 105 columns, 14.74 GB Parquet) against **Stock ClickHouse 27.1.1.1793** on the same machine (**18-core Apple M5 Max Linux VM**, warm cache, standard `--release --opt 3 --lto thin` with **zero PGO**, `verify_checksum = true` on every ClickHouse block read).

### Byte-for-Byte Identical ClickHouse 27.1 Parts

BloodHouse directly attaches ClickHouse 27.1's exact on-disk MergeTree part directories via btrfs reflink—both the **`ZSTD + T64 + Sparse`** dataset (`27` active Wide parts, `8.43 GiB`) and the single-part **`LZ4`** dataset (`1` active Wide part, `13.64 GiB`)—passes `CHECK TABLE hits = 1` and `SELECT COUNT(*) = 99,997,497`, and runs all 43 queries on the **exact same files on disk** as ClickHouse 27.1 (see [report_100m_p16_9.md](oracle/clickbench/report_100m_p16_9.md) for the full 3-run per-query breakdown and `EXPLAIN ANALYZE` telemetry):

<div align="center">

![BloodHouse 100M ClickBench — Identical ClickHouse 27.1 Parts](docs/assets/clickbench_total.png)

</div>

| Configuration (Byte-for-Byte Identical CH 27.1 Parts) | Pass | Total (s) | Median (ms) | Max (ms) | Peak RSS | vs CH Pair | GeoMean vs CH | Faster than CH |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **BloodHouse In-Mem (`ZSTD+T64+Sparse`, 27 parts)** | **43/43** | **8.86** | **123.7** | **1,021.3** | **6.23 GiB** | **1.03×** | **0.784×** | **29 / 43** |
| Stock ClickHouse 27.1.1.1793 In-Mem (`ZSTD+T64+Sparse`, same 27 parts) | 43/43 | 8.58 | 127.4 | 796.1 | 6.30 GiB | 1.00× | 1.000× | — |
| **BloodHouse 3 GiB Spill (`ZSTD+T64+Sparse`, 27 parts)** | **43/43** | **11.31** | **123.8** | **1,660.3** | **2.95 GiB** | **1.13×** | **0.856×** | **27 / 43** |
| Stock ClickHouse 27.1.1.1793 3 GiB Spill (`ZSTD+T64+Sparse`, same 27 parts) | 43/43 | 10.05 | 117.1 | 1,268.1 | 2.89 GiB | 1.00× | 1.000× | — |
| **BloodHouse In-Mem (`LZ4`, 1 part)** | **43/43** | **6.86** | **93.3** | **744.2** | **5.94 GiB** | **1.20×** | **0.885×** | **24 / 43** |
| Stock ClickHouse 27.1.1.1793 In-Mem (`LZ4`, same 1 part) | 43/43 | 5.74 | 74.3 | 600.0 | 6.05 GiB | 1.00× | 1.000× | — |

- **Lower Peak RAM than ClickHouse In-Memory, and Neck-and-Neck Under 3 GiB Spill:** BloodHouse In-Mem peaks at **`6.23 GiB`** (`6,382 MiB`) on `ZSTD+T64+Sparse` vs ClickHouse's `6.30 GiB` (`6,456 MiB`), and **`5.94 GiB`** on `LZ4` vs ClickHouse's `6.05 GiB`. Under a matched 3 GiB memory cap (ClickHouse run with `--max_memory_usage=3221225472 --max_bytes_before_external_group_by=1610612736 --max_bytes_before_external_sort=1610612736`), BloodHouse runs all 43 queries in **`11.31 s`** at **`2.95 GiB`** Peak RSS (`0` false spills, `0` leaked spill files) vs ClickHouse's **`10.05 s`** at **`2.89 GiB`** (**`1.13×`** total, **`0.856×`** geomean, **`27/43`** wins — beating ClickHouse even on spilling `Q28`!).
- **Fresh 100M Ingest & Background Compaction:** Streaming all 100 Parquet files (`13.73 GiB`, `99,997,497` rows) with open-once batched parallel Parquet decode, column-by-column Wide writes, 2-phase Vertical/Columnar K-way merges, and disjoint parallel merges per table (`--background-merges --wait-for-merges --merge-threads 4`) completes in **`158.72 s`** (down from `683.25 s`, **4.30× faster**; vs ClickHouse's `44.56 s`), compacting down to **12 clean active parts** (`0` outdated directories vs ClickHouse's `312`, `CHECK TABLE hits = 1`) at **`12.25 GiB` Peak RSS** vs ClickHouse's `14.38 GiB` (`-2.13 GiB` lower RAM).

### All 43 Queries at 100M Rows (`ZSTD+T64+Sparse`, Same 27 Parts)

<div align="center">

![All 43 ClickBench Queries at 100M Rows](docs/assets/clickbench_43.png)

</div>

### Multi-Million-Row Relational, Join, Spill & Window Benchmarks

Verified directly against **Stock ClickHouse 27.1.1.1793** on the same machine (`--release --opt 3 --lto thin`, zero PGO) with exact result/checksum parity:

| Workload | BloodHouse | ClickHouse 27.1 | Notes |
|---|---:|---:|---|
| **2M-Row 3-Way Star `JOIN`** | **40.5 ms** (`96.8 MiB` RSS) | 54.5–58.6 ms | **1.35×–1.45× faster** · single-build 16-shard Robin Hood `JoinHashTable`, zero-boxing gather |
| **Forced 4 MiB Grace Hash `JOIN` Spill** | **170.4 ms** (`193.2 MiB` RSS) | 48.4–67.9 ms | 32 disk-backed partitions under 3 GiB cap · `0` OOM, `0` leaked spill files |
| **Hash-Set Subquery (`200K IN 100K`)** | **11.8 ms** | 26.0–34.6 ms | **2.2×–2.9× faster** · `O(N + M)` spillable typed hash-set + `SubqueryCache` |
| **2M-Row Partitioned Sliding `WINDOW`s** | **214–334 ms** | Exact checksum parity | `ROWS` (`334.4 ms`), `RANGE` (`214.0 ms`), `Float64` SWAG (`295.5 ms`) · linear `O(N)` scaling from 1M → 2M |
| **2M-Row External Spill (`ORDER BY`, `DISTINCT`, `LIMIT BY`)** | **6/6 pass** | Exact row parity | Bounded under 3 GiB `MemoryTracker` cap · order-preserving `LIMIT BY`, `0` OOM, `0` leaked files |

### Key Engine Optimizations

These general storage, planner, execution, aggregation, and spill optimizations brought 100M-row ClickBench on ClickHouse's exact `ZSTD+T64+Sparse` parts down to **`8.86 s`** In-Mem (`0.784×` geo mean, **`29/43`** wins, **`6.23 GiB`** Peak RSS) and **`11.31 s`** under 3 GiB Spill (**`2.95 GiB`** Peak RSS), plus **`6.86 s`** on identical 1-part `LZ4` (`0.885×` geo, **`24/43`** wins)—all with zero PGO, lock-free cooperative cancellation/timeout/memory accounting, and the unified Analyzer/Plan IR enabled. None of them hardcode queries, tables, or columns—see the [verification & zero-cheating gates](#verification--zero-cheating-gates) below.

- **Unified Parallel-Lane Pipeline & Zero-Copy `EvalCol` Expression Engine:** Every `SELECT`, `INSERT INTO ... SELECT`, subquery, and HTTP `:8123` stream runs directly through `bh_plan`'s typed `PhysicalPlan` and `BoundExpr` across parallel morsel-driven worker lanes with zero-copy `EvalCol`/`ScalarArg` expression evaluation (eliminating per-chunk string clones and full-column constant scans), single-pass pre-sized `Block.concat_many`, SIMD constant-comparison dispatch, zero-alloc scalar registry lookup, and early-stop `LIMIT`.
- **Storage Read Path, Codecs, `ColumnSparse` & Multi-Step `PREWHERE`:** Bounds-proven `CityHash128` (`29.35 GB/s`, `traps=0`), zero-`memset` high-water-mark `DecompressBuf`/word-store codecs, bounded pooled `FdCache` + `pread` for `>16 MiB` `.bin` files (eliminating `mmap_lock`/TLB churn), 1-slot-per-stream `WorkerReadCtx` block cache with compressed-block-aligned `ScanPlan.stripes` (`~1.0×` decompression), SIMD fixed-width decoders, first-class `ColumnSparse` with `O(nnz)` predicates and aggregates, and metadata-backed cost-ordered multi-step `PREWHERE` with unrestricted dead-mark skipping.
- **High-Cardinality Hash Core, `ChunkedArena`, `StringHashMap` & Composite Keys:** Single-wide-multiply `fast_hash_u64` / parallel pair & quad hashes / zero-alloc `fast_hash_packed{8,16,24}`, `50%` linear-probed load factors with `@overflow(wrap)`, compact `u16` `BucketScratch` and fused single-pass two-level AoS/scatter loops, paged zero-realloc `ChunkedArena` (`4 KiB..1 MiB` slabs, zero-copy `adopt`) across all string/composite/state arenas, 5-submap `StringHashMap` (17–24 B inline `SlotStr24`, `h32` discriminating prefix, suffix-first `u8x16` SIMD equality, `StrGidMap` on general string keys), compact 16 B `IntStrCountMap.m0_9`, direct AoS-to-`Block` finalization, hoisted zero-move composite key codecs with parallel high-cardinality merge promotion (`Q39`: `274 → 81 ms`), and 65k computed-key chunking (`Q18`: allocs `-90%`, heap `-58%`).
- **`uniqExact` Scalability & Phase 20 `(KeyMap, StateBuffer)` Foundation:** Direct per-group counting with worker-reusable dense counters (replacing post-dedup sorting), bounded atomic worker pools (`Q04/Q08/Q09` threads `274 → 36`), hoisted signed-integer selected batch updates, pair-hash partitioned `KeyedU64Flat` eliminating Zipfian skew (`Q08` skew `11.89× → 1.89×`), and a decoupled `(KeyMap, StateBuffer)` + `ChunkedArena` + 24 B `UniqExactRowState` foundation with verified ClickHouse `27.1` binary `-State`/`-Merge` hooks.
- **Low-Overhead 3 GiB External Spill Engine (`19.87 s → 11.31 s`, `2.95 GiB` Peak RSS, `0` false spills):** Lock-free hierarchical `Atomic<u64>` `MemoryTracker` with single-winner rate-limited `HeapTrimGate` (eliminating multi-thread `malloc_trim` storms), steady-state partial-bucket spilling (`53% / 31%`, keeping unspilled buckets hot for in-worker deduplication), raw-by-default temporary spill frames with reusable scratch, direct `StrCountMap` streaming, kept-open `WaveFilePool`, buffered open-FD `SpillBlockWriter`/`Reader` (64-FD cap), and mode-aware largest-first merge concurrency (`0` leftover spill files).
- **Pre-Materialization Top-K, String/Regex Kernels & Planner Passes:** Lock-free `SharedTopKBound` / `TopKKeyGate` pushdown into granule pruning and pre-materialization `finalize_topk` across all `AosTable` and `KeyTable` variants (`Q17`: `53.1 ms / 112 MiB` vs CH `100.2 ms / 345 MiB`), ARM64 NEON first+last byte `LIKE` scanner (`m <= 12`) + borrowed Volnitsky (`m > 12`), backward possessive-quantifier regex fast pass + `RegexCache`, word-at-a-time prefixed string `MIN`/`MAX`, functional-dependency `GROUP BY` pruning, and 6 optimizer passes (`HAVING`/outer `WHERE` pushdown, constant/duplicate key stripping, dead `Project`/unused `Aggregate` pruning, filter cost ordering, `LIMIT` pushdown, single-element `IN` → `=`).
- **Shared Typed Robin Hood Hash, Universal Spill Operators & Parallel `O(N)` `WINDOW`/`QUALIFY`:** One typed Robin Hood hash and compressed block spill substrate powers parallel columnar external merge-sort `ORDER BY`, spillable `DISTINCT`/`UNION DISTINCT`, order-preserving spillable `LIMIT BY`, 32-partition **Grace Hash `JOIN`** (plus single-build 16-shard parallel probe and streaming `JOIN+AGG`), sorted-key spillable `ASOF JOIN`, and `O(N + M)` spillable hash-set `IN (SELECT ...)`; parallel `O(N)` window engine with CSR partitioning, monotonic two-pointer `ROWS`/`RANGE` frames, exact Two-Stack SWAG for `sum`/`avg`, monotonic deque for `min`/`max`, and first-class `QUALIFY` with partition-key pushdown.
- **2-Phase Vertical/Columnar K-Way Merge & Runtime Observability:** Merges sort-key columns first into an RLE row-source index and gathers non-key columns sequentially with disjoint parallel merges per table; zero-overhead-when-disabled `EXPLAIN ANALYZE [json = 1]`, exclusive stage timers, wall vs. worker CPU/skew/parallelism, and 24-column `system.processors_profile_log`.
- **Where ClickHouse 27.1 Is Still Ahead:** Narrowed to 14 of 43 queries on `ZSTD+T64+Sparse` (worst ratio `1.62×` on `Q18`), mostly high-cardinality `(UserID, SearchPhrase)` groups (`Q16`/`Q18`), wide-string URLs (`Q33`/`Q34`), and heavy `uniqExact` (`Q13`/`Q15`), where ClickHouse benefits from hardware CRC32C, software prefetch (`prfm`), and decades of C++ tuning.

---

## What's Supported vs. ClickHouse

BloodHouse implements a **single-node analytical SQL engine, unified Analyzer & Plan IR, parallel-lane streaming execution pipeline with universal disk spill, MergeTree storage stack, and concurrent streaming HTTP `:8123` server** compatible with **ClickHouse 27.1** (including Python `clickhouse-connect` and genuine bidirectional on-disk binary interop across codecs, partitions, scalar types, composites, and `LowCardinality`)—while deliberately omitting distributed/replicated engines and ClickHouse's long tail of legacy wire formats. See [docs/ROADMAP.md](docs/ROADMAP.md) for upcoming work and backlog.

### At a Glance

| Area | Supported in BloodHouse | Not Supported (vs. ClickHouse) |
|---|---|---|
| **Table Engines** | `MergeTree` (Compact, Wide, & sparse Wide parts), `Memory`, `Null` | `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`, `CollapsingMergeTree`, `Replicated*`, `Distributed`, `Log`, `StripeLog`, `Kafka`, `S3`, `Iceberg`, etc. |
| **Storage Lifecycle & On-Disk Interop** | Bidirectional ClickHouse 27.1 `MergeTree` parts (`ATTACH PART` + `CHECK TABLE = 1`), `primary.cidx`, `.cmrk2`/`.cmrk3`/`.cmrk4`/`.mrk3`, `checksums.txt` v4, 25B CityHash128-framed blocks, 5-component mutated part compatibility; atomic `.sql` catalog (`bh_catalog`, `fsync` + rename), per-table locks outside disk I/O, persistent `.block_seq`; multi-codec chains (`0x02` `NONE`, `0x82` `LZ4`, `0x90` `ZSTD`, `0x91` `Multiple`, `0x92` `Delta`, `0x93` `T64`, `0x94` `DoubleDelta`, `0x95` `Gorilla`) + write-side `CODEC(...)`; tiered LSM background merge engine (`SimpleMergeSelector`, 2-phase Vertical/Columnar K-way merge, disjoint parallel merges per table, live `system.merges` progress & cooperative merge cancellation, reader-safe `Active → Outdated` refcounted snapshots, delayed GC, eager startup crash recovery, `too_many_parts` guard); shared hierarchical `Atomic<u64>` `MemoryTracker` (server-wide + per-query `Code: 241`); `PARTITION BY <expr>` with ClickHouse-compatible `partition_id`, `partition.dat`, `minmax_<col>.idx` partition pruning, and per-partition merges | Secondary data-skipping indices (beyond partition `minmax`), projections, TTL rules, storage policies/tiering |
| **Data Types** *(all bidirectional CH 27.1 MergeTree interop)* | **Scalars:** `Bool`, `UInt8`/`16`/`32`/`64`/`128`, `Int8`/`16`/`32`/`64`/`128`, `Float32`/`64`, `Decimal(P, S)` / `Decimal32`/`64`/`128`, `String`, `FixedString(N)`, `Date`, `Date32`, `DateTime`, `DateTime64(P, tz)` (IANA TZif), `IntervalNanosecond`..`IntervalYear`, `UUID`, `IPv4`, `IPv6`, `Enum8`/`Enum16`, `Nothing`<br>**Wrappers & Composites:** `Nullable(T)`, `LowCardinality(T)`, `Array(T)`, positional & named `Tuple(...)`, `Map(K, V)` (including nested combinations) | `Int256`/`UInt256`, `Decimal256`, `Float16`/`BFloat16`, `JSON`, `Variant`, `Dynamic`, `Nested`, `AggregateFunction`/`SimpleAggregateFunction`, `Geo` (`Point`/`Ring`/etc.) |
| **SQL Clauses & Introspection** | `SELECT [DISTINCT]` (spillable), `FROM` (tables, subqueries, `numbers()`, generalized `file(path, Format)` / `DESCRIBE file(...)` / `FROM INFILE` across all supported formats, all 14 driver `system.*` tables: `one`, `numbers`, `databases`, `tables` [13-col enriched], `columns` [17-col], `parts`, `merges`, `settings`, `formats`, `functions`, `processes`, `query_log`, `processors_profile_log` [24-col], `build_options`), `JOIN` (`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `LEFT/RIGHT SEMI`, `LEFT/RIGHT ANTI`, `ANY`/`ALL`, `ASOF`, `ON`/`USING`, `join_use_nulls = 0\|1`, `IS [NOT] DISTINCT FROM`, parallel single-build Robin Hood & 32-partition spilling Grace Hash `JOIN`, cardinality-aware build selection & left-deep join reordering), `WITH` (named subquery CTEs + ClickHouse scalar `WITH expr AS alias`), `UNION ALL` / `UNION DISTINCT` (spillable), parallel `O(N)` window functions (`OVER (PARTITION BY ... ORDER BY ... [ROWS\|RANGE ...])`, named `WINDOW`, `row_number`, `rank`, `dense_rank`, `ntile`, `lag`/`lead`/`lagInFrame`/`leadInFrame`, `first_value`, `last_value`, `nth_value`, exact sliding `sum`/`avg`/`min`/`max`/`count`/`any`/`anyLast`) & first-class `QUALIFY` (with partition-key pushdown), `[LEFT] ARRAY JOIN`, order-preserving spillable `LIMIT BY`, explicit & metadata-backed multi-step `PREWHERE`, `WHERE`, `GROUP BY [ALL]` (universal spillable `bh_agg`), `HAVING`, parallel external merge-sort `ORDER BY [ALL]` (`NULLS FIRST/LAST`), `LIMIT`/`OFFSET`, `FORMAT`, `INTO OUTFILE` (denied over HTTP), `CASE WHEN`, `IN` (`O(N + M)` spillable hash-set `IN (SELECT ...)` + `SubqueryCache`), uncorrelated & correlated `EXISTS`/`NOT EXISTS` (with semi/anti-join lowering), `BETWEEN`, `LIKE`/`NOT LIKE`, `IS [NOT] NULL`, `CAST` / `::`, query & HTTP `SETTINGS` (`max_execution_time`, `max_memory_usage`, `max_threads`, `max_block_size`, `readonly`, `join_use_nulls`, `log_processors_profiles`, `max_bytes_before_external_group_by`, `max_bytes_before_external_sort`, `max_bytes_before_external_distinct`, `max_bytes_before_external_limit_by`, `max_bytes_in_join`, `union_default_mode`; strict `Code: 115` rejection of unknown settings) | `INTERSECT` / `EXCEPT`, `WITH RECURSIVE`, `PASTE JOIN`, `SAMPLE`, `WITH TOTALS`, `WITH ROLLUP`/`CUBE`/`GROUPING SETS`, `GROUPS` window frames / `EXCLUDE` / `IGNORE NULLS`, broad `SETTINGS` surface |
| **DDL & Admin** | Multi-DB (`CREATE/DROP/SHOW DATABASES`, `USE db`, `currentDatabase()`), `CREATE TABLE` / `CREATE OR REPLACE TABLE` (`PARTITION BY`, `ORDER BY`, `CODEC(...)`, `COMMENT`), `DROP TABLE`, `TRUNCATE TABLE`, `INSERT INTO` (`VALUES` / `FORMAT` / `SELECT` / `FROM INFILE`), `SHOW TABLES`, `SHOW CREATE TABLE`, 7-column `DESCRIBE TABLE` / `DESCRIBE file(...)`, `EXISTS`, `CHECK TABLE` (parallelized across parts & streams), `OPTIMIZE TABLE [PARTITION ...] [FINAL] [DEDUPLICATE]`, `EXPLAIN [AST\|SYNTAX\|QUERY TREE\|PLAN\|PIPELINE] [indexes = 1]` + `EXPLAIN ANALYZE [json = 1]` (DNF `OR`/prefix/monotonic PK & multi-partition pruning counts + live operator profiles), `ALTER TABLE ... ATTACH/DETACH PART`, `ALTER TABLE ... DROP/DETACH/ATTACH PARTITION`, `KILL QUERY WHERE <expr> [SYNC \| ASYNC \| TEST]` (`Code: 394`) | `UPDATE`/`DELETE` mutations, `ALTER TABLE ADD/DROP/MODIFY COLUMN`, `CREATE TABLE ... AS SELECT`, `CREATE VIEW` / materialized views, dictionaries, backup/restore |
| **Aggregates** | `count`, `sum`, `avg`, `min`, `max`, `any`, `anyLast`, `uniqExact`, `argMin`, `argMax`, `quantile`, `quantiles`, `quantileExact*` (`Inclusive`/`Exclusive`), `groupArray`, `groupUniqArray`, `COUNT(DISTINCT ...)`, plus general `-If` combinators across all aggregates (`countIf`, `sumIf`, `avgIf`, `minIf`, `maxIf`, `uniqExactIf`, `anyIf`, `anyLastIf`, `argMinIf`, `argMaxIf`, `groupArrayIf`, `groupUniqArrayIf`, `quantileIf`, `quantilesIf`) | `uniq` (HLL), `topK`, `stddev*`, `-State`/`-Merge`/`-Array`/`-ForEach` combinators, and 100+ other aggregates |
| **Scalar Functions** | Arithmetic, bitwise, comparisons, boolean logic, `if`/`multiIf`/`ifNull`/`coalesce`/`nullIf`, casts & constructors (`toBool`, `toInt*`/`toUInt*` incl. `128`, `toFloat*`, `toDecimal32`/`64`/`128`, `toString`, `toFixedString`, `toDate*`/`toDate32`/`toDateTime64`, `toUUID`, `toIPv4`/`toIPv6`, `toLowCardinality` + `OrZero`/`OrNull`), strings (`length`, `lower`, `upper`, `substr`, `concat`, `position`, `startsWith`, `endsWith`, `empty`, `notEmpty`, `trimBoth`, `reverse`, `repeat`, `like`/`notLike`, `hex`/`unhex`), regex (`match`, `regexpExtract`, `replaceRegexpOne`, `replaceRegexpAll`), date/time & `INTERVAL` (`toYear`/`Month`/`Day*`/`Hour`/`Minute`/`Second`, `dateTrunc`, `toStartOf*`, `extract`, `toInterval*`, `dateAdd`/`dateSub`/`dateDiff`, `add*`/`subtract*`, live wall-clock `now()`/`today()`, `toUnixTimestamp`, `toTimeZone`), introspection (`version`, `timezone`, `uptime`, `currentDatabase`), `JSONExtract*` (`Int`/`UInt`/`Float`/`Bool`/`String`/`Raw`/`KeysAndValues`, `JSONHas`, `JSONLength`, `JSONType`), non-lambda `Array`/`Tuple`/`Map` (`arrayElement`/`[i]`, `has`/`hasAll`/`hasAny`, `indexOf`, `arrayConcat`, `arraySlice`, `arrayPush*`/`Pop*`, `arrayReverse`, `arraySort`, `arrayDistinct`, `arrayFlatten`, `arrayUniq`, `arrayResize`, `arrayZip`, `arrayStringConcat`, `arrayEnumerate`, `range`, `emptyArray*`, `tuple`, `tupleElement`, `untuple`, `map`, `mapKeys`, `mapValues`, `mapContains`, `mapFromArrays`), `round`/`floor`/`ceil`, `toTypeName`, `materialize`, `cityHash64` | Higher-order lambda functions (`->`, `arrayMap`, `arrayFilter`, `arrayExists`, `arrayAll`, `arrayReduce`), geo, crypto, ML, and ClickHouse's remaining 1,000+ scalar functions |
| **Interfaces, Server & Formats** | `bloodhouse-local` CLI (`--query`, `--path`, `--format`, `--threads`, `--max-memory-usage`, `--spill-dir`, `--max-bytes-before-external-group-by`, `--max-bytes-before-external-sort`, `--max-bytes-before-external-distinct`, `--max-bytes-before-external-limit-by`, `--max-bytes-in-join`, `--background-merges`/`--no-background-merges`, `--wait-for-merges`, `--merge-threads`, `--trace`, `--trace-json`); **concurrent streaming `bloodhouse-server` HTTP/1.1 `:8123`** (worker pool, `< 1 ms` inline `/ping` & `/replicas_status`, hybrid keep-alive buffered + end-to-end 64 KiB chunked pipeline streaming `Outcome.Pull`, `> 10 MiB` `POST` ingest up to `--max-http-body-bytes` [default 256 MiB], HTTP `gzip`/`zstd`/`lz4` compression + `?compress=1`/`?decompress=1` ClickHouse native LZ4 framing, `?database=` & `X-ClickHouse-*` headers, cooperative `KILL QUERY` + mid-stream TCP disconnect cancel + `max_execution_time` [`159`] + per-query/server-wide `MemoryTracker` [`241`] + operator spill flags + `readonly=1\|2` [`164`], default-deny host file reads + `--user-files-path` canonical read-only sandbox [`48`], structured JSON stderr request/error/slow-query logging, clean `SIGINT`/`SIGTERM` drain, verified **Python `clickhouse-connect`** & `curl --compressed`); all 9 columnar & text formats: `Native` (`client_revision = 0`), `Arrow`, `ArrowStream`, full-spec Pure-Blood `Parquet` R/W, `RowBinary`, `JSONEachRow`, `CSV`, `TabSeparated`, `TabSeparatedWithNames`, plus `SELECT ... INTO OUTFILE` (CLI only) and generalized `file()`/`DESCRIBE file()`/`INFILE` | **Planned (see [docs/ROADMAP.md](docs/ROADMAP.md)):** interactive CLI REPL & `bloodhouse-client` (`PrettyCompact`), schema evolution (`ALTER TABLE` & `DEFAULT`/`MATERIALIZED`/`ALIAS`), `ReplacingMergeTree`/`SummingMergeTree`/`AggregatingMergeTree` & MVs, lightweight `DELETE`/`UPDATE`/TTL, skip indices, vectorized `ColumnConst`/`LowCardinality`, higher-order lambdas, OLAP rollups & modern columnar `JSON`.<br>**Out of scope:** Native ClickHouse TCP (`:9000`), gRPC, MySQL/PostgreSQL wire protocols, TLS/RBAC/users/quotas, HTTP `session_id` persistent temp tables, distributed routing, Keeper/ZooKeeper, 60+ legacy text formats |

---

## Architecture

BloodHouse is organized as a workspace of **20 pure-Blood library packages**, **2 binaries** (`bloodhouse-local` and `bloodhouse-server`), and **3 probe tools** (`arrow_probe`, `wire_probe`, `parquet_probe`) with explicit capability-typed layers:

- **Interfaces & Wire:** `bloodhouse-local` (CLI), `bloodhouse-server` (`bh_http` Rung 2 `BoundServer` + `WorkerPool` + `Outcome.Pull` chunked streaming HTTP/1.1 `:8123` with gzip/zstd/LZ4 compression & graceful signal drain), `bh_formats` (`StreamFormatWriter` across all 9 formats incl. ClickHouse `Native`), `arrow` & `bh_arrow` (`Arrow`/`ArrowStream`), `parquet` & `bh_parquet` (standalone Pure-Blood Parquet R/W)
- **SQL & Planner:** `bh_ast` (strict honesty, zero silent clause drops, `QUALIFY`, `ASOF`, `EXISTS`, `KILL QUERY`), `bh_plan` (unified `AST → QueryTree → LogicalPlan → PhysicalPlan`, constant folding, `HAVING`/outer `WHERE`/predicate/projection pushdown incl. sound partition-key pushdown through `Window` for `QUALIFY`, key stripping & dead-output pruning, metadata-backed multi-step `PREWHERE`, cardinality-aware join build selection & left-deep join reordering, semi/anti-join lowering for `IN`/`EXISTS`, DNF `OR`/prefix/monotonic PK & multi-partition pruning, all 5 `EXPLAIN` modes + `EXPLAIN ANALYZE`), `bh_catalog` (atomic `.sql` catalog), `bh_engine` (`LiveExecRuntime`, default-deny / `--user-files-path` sandboxed `ExternalFiles`), `bh_types` (incl. `ColumnSparse`), `bh_trace` (zero-overhead `TraceLevel`, exclusive stage timers, `OperatorProfile`)
- **Vectorized Parallel Execution:** `bh_exec` (unified morsel-driven parallel-lane pipeline `bh_exec_pipeline`/`bh_exec_lanes`/`bh_exec_sink`, zero-copy `EvalCol` direct `BoundExpr` eval, shared typed Robin Hood hash & universal buffered-FD spill engine, parallel external merge-sort `ORDER BY`, spillable `DISTINCT`/`LIMIT BY`, parallel single-build & 32-partition Grace Hash `JOIN` + `ASOF JOIN`, hash-set `IN` & correlated `EXISTS`, parallel `O(N)` `WINDOW` [two-pointer frames, SWAG, monotonic deque] & `QUALIFY`, `ARRAY JOIN`, `WITH`/`UNION`, lock-free `ExecGuard` cancel/timeout/memory guards, `QueryRegistry`, `KILL QUERY`, all 14 `system.*` tables, zero `OrderedMap<str>` fallbacks), `bh_agg` (`ChunkedArena`, 5-submap `StringHashMap`/`StrGidMap`, decoupled `(KeyMap, StateBuffer)`, `WaveFilePool` partial-bucket spill, universal parallel aggregation across all `GROUP BY` sources), `bh_funcs` (zero-alloc registry, NEON `LIKE`, fast regex, SIMD comparisons)
- **MergeTree Storage & Codecs:** `bh_mergetree` (`PartRegistry`, per-table `TableLocks`, `SimpleMergeSelector`, 2-phase vertical/columnar K-way merge, pooled `FdCache`/`pread` + `WorkerReadCtx` block cache + `ReadMapCache`, `PARTITION BY` & `minmax` pruning), `bh_part_format`, `bh_storage` (hierarchical `Atomic<u64>` `MemoryTracker` + `HeapTrimGate`), `bh_codec` (`NONE`/`LZ4`/`ZSTD`/`Multiple`/`Delta`/`T64`/`DoubleDelta`/`Gorilla`), `bh_hash` (bounds-proven `CityHash128`, single-wide-mul `fast_hash_u64*`)

---

## Verification & Zero-Cheating Gates

Because it's easy for autonomous agents to accidentally overfit to a fixed benchmark, we guard against ClickBench-specific shortcuts with differential testing, fuzzing, live multi-client HTTP/driver tests, and bidirectional on-disk compatibility checks against stock ClickHouse `27.1.1.1793`:

- **Unit & Interop Suite:** `1,713/1,713` workspace unit & bidirectional interop tests passing (`blood check && blood lint packages apps` clean), including concurrent reader/writer/merge & DDL torture tests, planner/pruning tests, `ChunkedArena`/`StringHashMap`/`StateBuffer` (incl. 21 live ClickHouse `27.1` binary state hex vectors), `EXPLAIN ANALYZE`/`ColumnSparse`, parallel pipeline/spill/join/window/`QUALIFY` E2E proofs, sandbox escape tests, and `QueryRegistry` / `KILL QUERY` / streaming block tests (`0` errors, `0` `ENOENT`, `0` leaked `tmp_*` dirs or spill files).
- **Live HTTP `:8123` & Driver Interop Suite (`oracle/http/test_http_phase11.py`):** `16/16` live scenarios passing against release `bloodhouse-server`, verifying multi-DB routing, live advancing `now()`/`today()`/`uptime()`, `gzip`/`zstd`/`lz4` & `?compress=1`/`?decompress=1` (`curl --compressed` + Python), `> 11 MiB` POST ingest, chunked streaming first-byte-before-completion, `< 50 ms` `/ping` & `system.processes` under concurrent heavy queries, `KILL QUERY TEST/ASYNC/SYNC` (`Code: 394`), mid-stream TCP disconnect cancel (`Exchange.on_close`), `max_execution_time` (`Code: 159`), per-query & `--max-server-memory-usage` (`Code: 241`), `readonly=1` (`Code: 164`), unknown setting rejection (`Code: 115`), default-deny & `--user-files-path` sandbox (`Code: 48`), all 14 `system.*` tables + structured JSON stderr logs, `SIGTERM` clean drain, and **Python `clickhouse-connect 1.14.0`** full DDL/insert/query/`Native`/compression round-trip.
- **ClickHouse `0_stateless` Parity (`oracle/run_stateless.py`):** Honest parity across `v1` (`165/173`, `95.38%`), `v2` (`170/181`, `93.92%`), `v3` (`579/653`, `88.67%`), and `v4` (`625/713`, `87.66%`, incl. `12/12` window tests) with `0` timeouts and `0` regressions.
- **Relational, Join, Spill & Window Parity Suites:** `6/6` 2M-row 3 GiB external spill parity (`ORDER BY`/`DISTINCT`/`UNION DISTINCT`/order-preserving `LIMIT BY`), `61/61` ClickHouse `27.1` `JOIN`/`ASOF`/`IN`/`EXISTS` & Grace Hash Join spill parity (`oracle/phase15_parity_bench.py`), and `106/106` ClickHouse `27.1` `WINDOW` & `QUALIFY` parity + multi-million-row `O(N)` scaling verification (`oracle/phase16_parity_bench.py`) — all with `0` OOM and `0` leaked spill files.
- **Wire & Format Interop:** Verified against `pyarrow 27.0`, ClickHouse `27.1` `Native` (`client_revision = 0`), and full-spec `Parquet` read/write, `SELECT ... INTO OUTFILE`, and generalized `file()`/`DESCRIBE file()`/`INFILE`.
- **Differential & Anti-Cheating Fuzzing:** `1,000/1,000` differential SQL fuzzer seeds (`oracle/fuzz_diff.py`, `0` regressions) and `200/200` ClickBench mutant queries (`oracle/clickbench/fuzz_clickbench_mutants.py`) across randomized tables, columns, filters, and literals.
- **Bidirectional Layer-1 MergeTree Interop:** ClickHouse 27.1 ↔ BloodHouse `ATTACH PART`, `CHECK TABLE = 1`, and exact `SELECT` parity in both directions across Compact, Wide, sparse Wide, multi-codec (`0x91`–`0x95`), `PARTITION BY`, 5-component mutated part names, and all supported scalar, composite (`Array`/`Tuple`/`Map`), and `LowCardinality` types.
- **100M ClickBench Gate:** `43/43` exact pass on ClickHouse 27.1's exact 27 `ZSTD+T64+Sparse` parts in both In-Memory (**`8.86 s`** 3-run median, **`0.784×`** geo, **`29/43`** wins, **`6.23 GiB`** Peak RSS vs CH `8.58 s` / `6.30 GiB`) and 3 GiB Spill (**`11.31 s`** 3-run median, **`2.95 GiB`** max Peak RSS, **`0.856×`** geo, **`27/43`** wins vs CH 3 GiB Spill `10.05 s` / `2.89 GiB`, `0` false spills, `0` leftover spill files) modes, plus **`6.86 s`** (`0.885×` geo, **`24/43`** wins) on ClickHouse's exact 1-part `LZ4` dataset, `CHECK TABLE hits = 1` on both datasets, and `158.72 s` fresh 100M ingest/merge (`12/12` parts).

---

## Quick Start

Requires **[Blood `0.0.25`](https://github.com/anomalyco/blood)** and **Clang 16+**.

### Build & Test

```bash
# Type-check and run the full test suite
blood check
blood test --all-reaching --format=compact

# Build optimized release binaries
blood build apps/bloodhouse_local --release --opt 3 --lto thin -o dist/bloodhouse-local
blood build apps/bloodhouse_server --release --opt 3 --lto thin -o dist/bloodhouse-server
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
