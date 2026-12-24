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

Evaluated on the full **100,000,000-row ClickBench dataset** (`99,997,497` rows × 105 columns, 14.74 GB Parquet) against **Stock ClickHouse 27.1.1.1793** on the exact same machine (**18-core Apple M5 Max Linux VM**, 47 GiB RAM, warm cache, `verify_checksum = true` on every ClickHouse block read).

<div align="center">

![BloodHouse 100M ClickBench — 43 Queries Total](docs/assets/clickbench_total.png)

</div>

### Scoreboard Summary (43 / 43 Queries Passing)

| Configuration | Pass | Total (s) | Median (ms) | Max (ms) | Peak RSS | vs CH 27.1 Total | vs CH 27.1 Median | Faster than CH |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Initial 100M Prototype (3 GiB Spill, 909 parts) | 43/43 | 115.24 | 745.2 | 22,205.9 | 4.47 GiB | 10.69× | 4.15× | 7 / 43 |
| Early In-Memory Engine (24 GiB, 909 parts) | 43/43 | 51.04 | 672.4 | 9,785.3 | 15.66 GiB | 4.74× | 3.74× | 7 / 43 |
| Vectorized + PGO Pass (24 GiB, 909 parts) | 43/43 | 15.20 | 263.5 | 1,176.6 | 8.26 GiB | 1.41× | 1.47× | 14 / 43 |
| **Latest — 3 GiB External Spill (909 parts)** | **43/43** | **18.73** | **229.1** | **2,444.4** | **3.36 GiB** | **1.74×** | **1.28×** | **17 / 43** |
| **Latest — 24 GiB In-Memory (909 uncompacted L0 parts)** | **43/43** | **13.22** | **219.0** | **1,183.7** | **8.13 GiB** | **1.23×** | **1.22×** | **17 / 43** |
| **Latest — 24 GiB In-Memory (35 compacted parts)** | **43/43** | **11.05** | **165.8** | **1,215.8** | **8.76 GiB** | **1.03×** | **0.92×** | **29 / 43** |
| Stock ClickHouse 27.1.1.1793 (18 cores, 39 merged parts) | 43/43 | 10.78 | 179.6 | 789.0 | — | 1.00× | 1.00× | — |

BloodHouse doesn't run a background merge daemon, so ingesting 100M rows left 909 small L0 parts while ClickHouse auto-merged into 39 parts. We report both the untouched 909-part table and a manually compacted 35-part table (`OPTIMIZE TABLE hits FINAL`) for an apples-to-apples comparison.

### All 43 Queries at 100M Rows

<div align="center">

![All 43 ClickBench Queries at 100M Rows](docs/assets/clickbench_43.png)

</div>

### Key Engine Optimizations

These general relational, storage, and execution optimizations brought the 100M-row ClickBench runtime down from 115.24 s (initial prototype) to 13.22 s uncompacted and 11.05 s compacted. None of them hardcode queries, tables, or columns—see the [verification & zero-cheating gates](#verification--zero-cheating-gates) below.

- **Dynamic Atomic TopK Filter Pushdown (`Q23`: 444 ms → 108 ms · `Q24`/`Q26`: ~3× faster):** Lock-free shared TopK bounds push `ORDER BY` cutoffs directly into granule pruning and *ahead* of expensive `LIKE` filters, paired with 8-byte string-prefix rejection.
- **General Functional-Dependency `GROUP BY` Pruning (`Q35`: 484 ms → 190 ms):** Detects deterministic derived keys like `GROUP BY x, f(x)` and groups only on base keys, computing `f(x)` once per output group while preserving exact ClickHouse types (`Int64`).
- **Adaptive 256-Bucket Radix Scatter-Then-Aggregate (`Q32`: 1,134 ms → 636 ms, `-48%` RSS):** Dynamically bypasses per-worker hash tables on ultra-high-cardinality keys and scatters compact rows straight into 256 cache-friendly partitions for zero-merge finalization.
- **Contiguous AoS & Length-Stratified Hash Tables (`Q18`, `Q30`, `Q31`):** Direct-mapped integer arrays (`UInt8`/`UInt16`/`Date`), inline `@repr(C)` `COUNT(*)` slots, DuckDB-style `(salt16 | gid32)` directories, 5-submap German-string hash tables, and split empty/non-empty `(Int, String)` maps.
- **Lock-Free Distinct Aggregation (`Q5`, `Q8`, `Q9`):** Worker-local flat `(gid, val)` AoS sets (eliminating ~453k `malloc` calls and ~46k futexes on `Q9`) and 128-bit `U128Key` string deduplication matching ClickHouse's `uniqExact(String)` (`Q5`: `-65%` RSS).
- **64 KiB Volnitsky Bigram `LIKE` + Selection-Vector `PREWHERE` (`Q22`: 680 ms → 471 ms):** Bigram skip-table substring matching, early PREWHERE compaction, and variable-width selective mark reads.
- **Tight 3 GiB External Spill Engine (`6.56 GiB → 3.36 GiB` Peak RSS):** Incremental 1-layer streaming spill merges, adaptive raw-vs-LZ4 spill frames, bounded spilled-bucket merge concurrency, and `std.mem.trim_heap()` page returns.
- **Where ClickHouse 27.1 Is Still Ahead:** High-cardinality wide-string URLs (`Q33`/`Q34`), massive multi-column `(UserID, SearchPhrase)` groups (`Q16`–`Q18`; BloodHouse also keeps strictly deterministic key-ordered output on `Q17` rather than non-deterministic early-exit `LIMIT 10`), 81M-row regex extraction (`Q28`), and 100M-unique-key `Q32`—areas where ClickHouse benefits from hardware CRC32C, software prefetch (`prfm`), and decades of C++ tuning.

---

## What's Supported vs. ClickHouse

BloodHouse implements a **focused, single-node analytical subset** of ClickHouse—with genuine binary compatibility at the MergeTree storage layer—while deliberately omitting the vast majority of ClickHouse's production feature set.

### At a Glance

| Area | Supported in BloodHouse | Not Supported (vs. ClickHouse) |
|---|---|---|
| **Table Engines** | `MergeTree` (Compact, Wide, & sparse Wide parts), `Memory`, `Null` | `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`, `CollapsingMergeTree`, `Replicated*`, `Distributed`, `Log`, `StripeLog`, `Kafka`, `S3`, `Iceberg`, etc. |
| **On-Disk Interop** | Bidirectional ClickHouse 27.1 `MergeTree` parts (`ATTACH PART` + `CHECK TABLE = 1`), `primary.cidx`, `.cmrk3`/`.cmrk4`/`.mrk3`, `checksums.txt` v4, 25B CityHash128-framed `NONE`/`LZ4`/`ZSTD` blocks | Background automatic merge daemon (compaction is manual via `OPTIMIZE TABLE ... FINAL`), secondary data-skipping indices, projections, TTL rules, custom codec chains (`Delta`, `DoubleDelta`, `Gorilla`, `T64`) |
| **Data Types** | `UInt8`, `UInt16`, `UInt32`, `UInt64`, `Int8`, `Int16`, `Int32`, `Int64`, `Float32`, `Float64`, `String`, `Date`, `DateTime`, `Nullable(T)` | `Decimal`, `LowCardinality`, `FixedString`, `Array`, `Map`, `Tuple`, `JSON`, `Variant`, `Dynamic`, `UUID`, `IPv4`/`IPv6`, `Date32`, `DateTime64`, `Enum8`/`Enum16`, `Int128`/`256`, `AggregateFunction` |
| **SQL Clauses** | `SELECT [DISTINCT]`, `FROM` (tables, subqueries, `numbers()`, `file(..., Parquet)`, `system.{one,numbers,tables,parts}`), `WHERE` (with automatic `PREWHERE`), `GROUP BY`, `HAVING`, `ORDER BY` (`NULLS FIRST/LAST`), `LIMIT`/`OFFSET`, `FORMAT`, `CASE WHEN`, `IN`, `BETWEEN`, `LIKE`/`NOT LIKE`, `IS [NOT] NULL`, `CAST` / `::` | `JOIN`s, `UNION` / `INTERSECT` / `EXCEPT`, `WITH` (CTEs), window functions (`OVER (...)`), `ARRAY JOIN`, `LIMIT BY`, `SAMPLE`, `WITH TOTALS`, `WITH ROLLUP`/`CUBE`, `SETTINGS` clauses |
| **DDL & Admin** | `CREATE TABLE`, `DROP TABLE`, `TRUNCATE TABLE`, `INSERT INTO` (`VALUES` / `FORMAT` / `SELECT`), `SHOW TABLES`, `SHOW CREATE TABLE`, `DESCRIBE`, `EXISTS`, `CHECK TABLE`, `OPTIMIZE TABLE [FINAL] [DEDUPLICATE]`, `EXPLAIN [AST\|SYNTAX\|PLAN\|PIPELINE] [indexes = 1]`, `ALTER TABLE ... ATTACH/DETACH PART` | `UPDATE`/`DELETE` mutations, `ALTER TABLE ADD/DROP/MODIFY COLUMN`, materialized views, dictionaries, databases/schemas beyond basic naming, backup/restore |
| **Aggregates** | `count`, `sum`, `avg`, `min`, `max`, `any`, `anyLast`, `uniqExact` + `*If` combinators (`countIf`, `sumIf`, `avgIf`, `minIf`, `maxIf`), `COUNT(DISTINCT ...)` | `quantile*`, `topK`, `groupArray`, `uniq` (HLL), `argMin`/`argMax`, `stddev*`, `-State`/`-Merge`/`-Array` combinators, and 100+ other aggregates |
| **Scalar Functions** | Arithmetic, bitwise, comparisons, boolean logic, `if`/`multiIf`/`ifNull`/`coalesce`/`nullIf`, casts (`toInt*`/`toUInt*`/`toFloat*`/`toString`/`toDate*` + `OrZero`/`OrNull`), strings (`length`, `lower`, `upper`, `substr`, `concat`, `position`, `startsWith`, `endsWith`, `empty`, `notEmpty`, `trimBoth`, `reverse`, `repeat`, `like`/`notLike`), regex (`match`, `regexpExtract`, `replaceRegexpOne`, `replaceRegexpAll`), date/time (`toYear`/`Month`/`Day*`/`Hour`/`Minute`/`Second`, `dateTrunc`, `toStartOf*`, `extract`), `cityHash64` | ClickHouse's 1,000+ remaining scalar, array, map, geo, JSON, crypto, ML, and higher-order lambda functions |
| **Interfaces & Formats** | `bloodhouse-local` CLI (`--query`, `--path`, `--format`, `--threads`, `--max-bytes-before-external-group-by`, `--trace`, `--trace-json`), `bloodhouse-server` HTTP/1.1 `:8123` (`/ping`, `GET`/`POST /?query=`, `X-ClickHouse-Format`, `X-ClickHouse-Summary`); formats: `TabSeparated`, `TabSeparatedWithNames`, `CSV`, `JSONEachRow`, `RowBinary`, `Parquet` (read) | Native ClickHouse TCP protocol (`:9000`) / `clickhouse-client`, gRPC, MySQL/PostgreSQL wire protocols, TLS/RBAC/users/quotas, distributed query routing, Keeper/ZooKeeper, 60+ additional wire formats |

---

## Architecture

BloodHouse is organized as a workspace of **16 pure-Blood library packages** and **2 binaries** (`bloodhouse-local` and `bloodhouse-server`) with explicit capability-typed layers:

- **Interfaces & Wire:** `bloodhouse-local` (CLI), `bloodhouse-server` (`bh_http` HTTP/1.1 `:8123`), `bh_formats` (`TabSeparated`, `CSV`, `JSONEachRow`, `RowBinary`, `Parquet`)
- **SQL & Planner:** `bh_ast`, `bh_catalog`, `bh_engine`, `bh_types`, `bh_trace`
- **Vectorized Execution:** `bh_exec`, `bh_agg`, `bh_funcs`
- **MergeTree Storage & Codecs:** `bh_mergetree`, `bh_part_format`, `bh_storage`, `bh_parquet`, `bh_codec`, `bh_hash` (bidirectional ClickHouse 27.1 Layer-1 `MergeTree` on-disk interop)

---

## Verification & Zero-Cheating Gates

Because it's easy for autonomous agents to accidentally overfit to a fixed benchmark, we guard against ClickBench-specific shortcuts with differential testing and fuzzing against stock ClickHouse 27.1. Beyond matching all 43 ClickBench queries at both 1M and 100M rows (in-memory and 3 GiB spill, with `CHECK TABLE hits = 1` and no leftover spill files), changes are checked against an anti-cheating mutant fuzzer (`oracle/clickbench/fuzz_clickbench_mutants.py`, 200/200 passing across randomized tables, columns, filters, and literals), a differential SQL fuzzer (`oracle/fuzz_diff.py`, 1,000/1,000 seeds with 0 regressions), ClickHouse's in-scope `0_stateless` suite (`oracle/run_stateless.py`, 171/207 v1 and 176/215 v2 with 0 timeouts), and bidirectional MergeTree part interop (`ATTACH PART`, `CHECK TABLE = 1`, and `SELECT` parity across Compact, Wide, and sparse Wide parts).

---

## Quick Start

Requires **[Blood `0.0.22`](https://github.com/anomalyco/blood)** and **Clang 16+**.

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
# Run ad-hoc SQL
./dist/bloodhouse-local -q "SELECT number, number * number AS sq FROM numbers(5)"

# Create a persistent MergeTree table, ingest, and inspect execution with --trace
./dist/bloodhouse-local --path ./demo_db --trace -q "
  CREATE TABLE events (id UInt64, day Date, tag String, val Float64)
  ENGINE = MergeTree() ORDER BY (day, id);
  INSERT INTO events VALUES
    (1, '2026-12-24', 'alpha', 12.5),
    (2, '2026-12-24', 'beta',  42.0),
    (3, '2026-12-24', 'alpha', 19.5);
  SELECT tag, count(), sum(val) FROM events GROUP BY tag ORDER BY tag FORMAT JSONEachRow;
"

# Query a Parquet file directly
./dist/bloodhouse-local -q "SELECT count() FROM file('path/to/data.parquet', Parquet)"
```

### Run the ClickHouse-Compatible HTTP Server (`bloodhouse-server`)

```bash
./dist/bloodhouse-server --host 127.0.0.1 --port 8123 --path ./demo_db

# In another terminal:
curl http://127.0.0.1:8123/ping
curl "http://127.0.0.1:8123/?query=SELECT+1+%2B+1"
```

---

## Disclaimer

ClickHouse® is a registered trademark of ClickHouse, Inc. BloodHouse is an independent project and is not affiliated with, endorsed by, or sponsored by ClickHouse, Inc. All product names, trademarks, and registered trademarks are the property of their respective owners.
