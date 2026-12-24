<div align="center">

![BloodHouse — Pure-Blood Experimental ClickHouse Port](docs/assets/hero.png)

<p>
  <strong>An experimental ClickHouse-compatible analytical engine written in 100% pure <a href="https://github.com/anomalyco/blood">Blood</a>.</strong><br/>
  Built from scratch in less than a day by autonomous agent swarms (<a href="https://antigravity.google">Antigravity</a> + Neon &amp; OpenCode Go + DeepSeek).
</p>

<p>
  <img alt="Language: 100% Pure Blood 0.0.22" src="https://img.shields.io/badge/Language-100%25%20Pure%20Blood%200.0.22-ef4444?style=for-the-badge" />
  <img alt="C FFI Shims: Zero" src="https://img.shields.io/badge/C%20FFI%20Shims-0-f59e0b?style=for-the-badge" />
  <img alt="ClickBench 100M: 43/43 Pass" src="https://img.shields.io/badge/ClickBench%20100M-43%2F43%20Pass-22c55e?style=for-the-badge" />
  <img alt="Status: Fun Experiment" src="https://img.shields.io/badge/Status-Fun%20Experiment-64748b?style=for-the-badge" />
</p>

<p>
  <sub>All visuals in this README were generated directly with Blood's built-in <code>pkg/svg</code>, <code>pkg/image</code>, and <code>pkg/color</code> packages (<a href="tools/readme_gfx/"><code>tools/readme_gfx</code></a>).</sub>
</p>

</div>

---

> [!NOTE]
> **This is a fun experiment, not a serious database.**
> BloodHouse is **not** trying to replace ClickHouse, claim superiority over ClickHouse, or run in production. ClickHouse is a massive, battle-tested database with over a decade of production engineering, distributed clusters, replication, 1,000+ functions, and dozens of table engines.
>
> BloodHouse started with a simple question: **how much of ClickHouse's core columnar engine—including real on-disk MergeTree binary compatibility—can a swarm of coding agents port to pure [Blood](https://github.com/anomalyco/blood) and optimize in under a day?**

---

## The 1-Day Agent Swarm Experiment

Everything in this repository—lexer, SQL parser, MergeTree Compact/Wide on-disk reader & writer, ClickHouse 25-byte CityHash128-framed LZ4/ZSTD block codecs, Parquet ingest, vectorized expression engine, adaptive hash aggregation, external disk spilling, HTTP/1.1 `:8123` server, CLI, differential fuzzers, and 521 tests—was built end-to-end by autonomous AI agents in **less than 1 day** of active sprints:

- **Architect, Profiler & Reviewer:** **Antigravity + Gemini Neon** (system design, `SIGPROF` / static-codegen profiling, optimization planning, commit-by-commit review, release gates)
- **Implementation & Verification Swarms:** Parallel **OpenCode Go + DeepSeek** workers operating in isolated git worktrees
- **By the Numbers:** **218 commits** · **~135,500 lines of pure Blood (`0.0.22`)** · **16 packages + 2 binaries** · **0 C FFI shims** · **~4.6 MiB** PGO release binary

---

## 100M-Row ClickBench Results

To keep the experiment grounded in reality (and prevent any benchmark gaming), we evaluated BloodHouse on the full **100,000,000-row ClickBench dataset** (`99,997,497` rows × 105 columns, 14.74 GB Parquet) against **Stock ClickHouse 27.1.1.1793** on the exact same machine (**18-core Apple M5 Max Linux VM**, 47 GiB RAM, warm cache, `verify_checksum = true` on every ClickHouse block read).

<div align="center">

![BloodHouse 100M ClickBench Optimization Progression](docs/assets/progression.svg)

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

> **Why show both 909 parts and 35 compacted parts?**
> BloodHouse doesn't run a background merge daemon, so ingesting 100M rows directly left **909 small L0 parts** (~131k rows each), whereas ClickHouse automatically compacted its table into **39 merged parts**. We kept the 909-part table as our primary untouched scoreboard (`13.22 s`), and also ran a non-destructive `OPTIMIZE TABLE hits FINAL` study down to **35 merged parts** for an apples-to-apples part-count comparison (`11.05 s` total—within **0.27 s** of ClickHouse 27.1, with a **165.8 ms** median vs ClickHouse's **179.6 ms**, and **29/43** queries faster!). On the 1M-row ClickBench run locally, BloodHouse completes in **0.79 s** vs ClickHouse's **2.02 s** (**40/43** faster).

### All 43 Queries at 100M Rows

<div align="center">

![All 43 ClickBench Queries at 100M Rows](docs/assets/clickbench_43.svg)

</div>

### What Drove the ~10× Speedup (Pure Blood, Zero Shortcuts)

Every optimization is a general relational, storage, or execution technique—no query/table/column hardcoding, verified against **200 randomized anti-cheating mutant queries**:

- **Dynamic Atomic TopK Filter Pushdown (`Q23`: 444 ms → 108 ms · `Q24`/`Q26`: ~3× faster):** Lock-free shared TopK bounds push `ORDER BY` cutoffs directly into granule pruning and *ahead* of expensive `LIKE` filters, paired with 8-byte string-prefix rejection.
- **General Functional-Dependency `GROUP BY` Pruning (`Q35`: 484 ms → 190 ms):** Detects deterministic derived keys like `GROUP BY x, f(x)` and groups only on base keys, computing `f(x)` once per output group while preserving exact ClickHouse types (`Int64`).
- **Adaptive 256-Bucket Radix Scatter-Then-Aggregate (`Q32`: 1,134 ms → 636 ms, `-48%` RSS):** Dynamically bypasses per-worker hash tables on ultra-high-cardinality keys and scatters compact rows straight into 256 cache-friendly partitions for zero-merge finalization.
- **Contiguous AoS & Length-Stratified Hash Tables (`Q18`, `Q30`, `Q31`):** Direct-mapped integer arrays (`UInt8`/`UInt16`/`Date`), inline `@repr(C)` `COUNT(*)` slots, DuckDB-style `(salt16 | gid32)` directories, 5-submap German-string hash tables, and split empty/non-empty `(Int, String)` maps.
- **Lock-Free Distinct Aggregation (`Q5`, `Q8`, `Q9`):** Worker-local flat `(gid, val)` AoS sets (eliminating ~453k `malloc` calls and ~46k futexes on `Q9`) and 128-bit `U128Key` string deduplication matching ClickHouse's `uniqExact(String)` (`Q5`: `-65%` RSS).
- **64 KiB Volnitsky Bigram `LIKE` + Selection-Vector `PREWHERE` (`Q22`: 680 ms → 471 ms):** Bigram skip-table substring matching, early PREWHERE compaction, and variable-width selective mark reads.
- **Tight 3 GiB External Spill Engine (`6.56 GiB → 3.36 GiB` Peak RSS):** Incremental 1-layer streaming spill merges, adaptive raw-vs-LZ4 spill frames, bounded spilled-bucket merge concurrency, and `std.mem.trim_heap()` page returns.
- **Where ClickHouse 27.1 Is Still Ahead:** High-cardinality wide-string URLs (`Q33`/`Q34`), massive multi-column `(UserID, SearchPhrase)` groups (`Q16`–`Q18`; BloodHouse also keeps strictly deterministic key-ordered output on `Q17` rather than non-deterministic early-exit `LIMIT 10`), 81M-row regex extraction (`Q28`), and 100M-unique-key `Q32`—areas where ClickHouse benefits from hardware CRC32C, software prefetch (`prfm`), and decades of C++ tuning.

<details>
<summary><strong>Click to expand the full 43-query 100M ClickBench table</strong> (full report in <a href="oracle/clickbench/report_100m_p4.md"><code>oracle/clickbench/report_100m_p4.md</code></a>)</summary>

| Query | Verdict | BH 909p (ms) | BH 35p Compact (ms) | BH 3G Spill (ms) | CH 27.1 (ms) | 35p / CH | RSS In-Mem / Spill (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| Q0 | pass (exact) | 28.7 | **2.3** | 31.9 | 98.9 | **0.02×** | 23.1 / 28.9 |
| Q1 | pass (exact) | 121.7 | **44.4** | 132.9 | 89.6 | **0.50×** | 67.7 / 66.2 |
| Q2 | pass (exact) | 94.6 | **51.4** | 111.3 | 101.2 | **0.51×** | 104.5 / 103.4 |
| Q3 | pass (exact) | 85.7 | **43.6** | 100.9 | 90.1 | **0.48×** | 133.6 / 132.7 |
| Q4 | pass (exact) | 246.3 | 215.8 | 254.7 | 157.7 | 1.37× | 574.1 / 580.1 |
| Q5 | pass (exact) | 246.8 | **179.3** | 235.2 | 228.0 | **0.79×** | 610.2 / 632.2 |
| Q6 | pass (exact) | 73.3 | **30.4** | 71.0 | 79.5 | **0.38×** | 91.9 / 93.3 |
| Q7 | pass (exact) | 74.9 | **44.5** | 83.8 | 101.3 | **0.44×** | 76.3 / 75.2 |
| Q8 | pass (exact) | 374.4 | 330.1 | 371.1 | 290.8 | 1.14× | 1,197.3 / 1,170.1 |
| Q9 | pass (exact) | 410.8 | 373.8 | 404.0 | 313.6 | 1.19× | 1,205.8 / 1,195.1 |
| Q10 | pass (exact) | 203.1 | **107.9** | 200.1 | 168.6 | **0.64×** | 179.6 / 171.2 |
| Q11 | pass (exact) | 197.0 | **119.1** | 181.8 | 179.9 | **0.66×** | 177.9 / 173.1 |
| Q12 | pass (exact) | 262.5 | **230.8** | 259.6 | 242.9 | **0.95×** | 1,375.5 / 1,389.8 |
| Q13 | pass (exact) | 403.7 | 355.9 | 633.2 | 326.6 | 1.09× | 1,772.6 / 1,703.9 |
| Q14 | pass (exact) | 318.8 | **266.8** | 417.8 | 285.9 | **0.93×** | 1,641.2 / 1,608.5 |
| Q15 | pass (exact) | 236.7 | 215.5 | 229.1 | 180.8 | 1.19× | 838.3 / 837.5 |
| Q16 | pass (exact) | 500.7 | 466.2 | 798.4 | 314.0 | 1.48× | 3,043.5 / 1,758.8 |
| Q17 | pass (exact) | 562.8 | 457.9 | 865.2 | 133.0 | 3.44× | 2,990.8 / 1,818.0 |
| Q18 | pass (exact) | 829.5 | 781.9 | 1,637.2 | 393.9 | 1.99× | 4,484.2 / 1,768.9 |
| Q19 | pass (exact) | 65.8 | **24.8** | 60.3 | 135.0 | **0.18×** | 82.4 / 79.2 |
| Q20 | pass (exact) | 434.6 | **352.0** | 423.5 | 430.0 | **0.82×** | 1,678.6 / 1,647.0 |
| Q21 | pass (exact) | 376.7 | **351.8** | 361.5 | 498.8 | **0.71×** | 1,352.5 / 1,372.5 |
| Q22 | pass (exact) | 596.6 | **471.4** | 550.4 | 534.2 | **0.88×** | 952.6 / 944.5 |
| Q23 | pass (exact) | 135.7 | **107.9** | 128.5 | 287.1 | **0.38×** | 603.5 / 569.8 |
| Q24 | pass (verified) | 99.1 | **60.3** | 93.0 | 145.3 | **0.41×** | 130.3 / 143.1 |
| Q25 | pass (exact) | 219.0 | **100.0** | 185.6 | 194.7 | **0.51×** | 328.2 / 326.7 |
| Q26 | pass (exact) | 141.5 | **64.6** | 149.9 | 154.1 | **0.42×** | 145.6 / 145.9 |
| Q27 | pass (exact) | 216.8 | **119.7** | 256.4 | 179.6 | **0.67×** | 212.0 / 214.6 |
| Q28 | pass (exact) | 1,183.7 | 1,125.5 | 1,474.2 | 789.0 | 1.43× | 3,243.4 / 2,550.9 |
| Q29 | pass (exact) | 82.2 | **37.8** | 88.2 | 101.6 | **0.37×** | 91.8 / 92.4 |
| Q30 | pass (tie-eq) | 280.2 | **165.8** | 295.1 | 205.8 | **0.81×** | 668.1 / 618.7 |
| Q31 | pass (tie-eq) | 262.9 | **180.7** | 274.7 | 225.0 | **0.80×** | 646.2 / 625.8 |
| Q32 | pass (tie-eq) | 657.9 | 635.7 | 1,643.2 | 440.9 | 1.44× | 4,276.6 / 2,417.5 |
| Q33 | pass (exact) | 1,152.5 | 1,215.8 | 2,444.4 | 774.3 | 1.57× | 8,320.3 / 3,437.9 |
| Q34 | pass (exact) | 1,112.3 | 1,140.8 | 2,405.6 | 788.2 | 1.45× | 8,199.8 / 3,337.6 |
| Q35 | pass (exact) | 214.8 | 190.0 | 207.2 | 159.9 | 1.19× | 784.7 / 808.2 |
| Q36 | pass (exact) | 119.4 | **77.9** | 118.8 | 138.7 | **0.56×** | 458.1 / 473.5 |
| Q37 | pass (exact) | 69.1 | **24.2** | 59.8 | 134.0 | **0.18×** | 155.2 / 159.6 |
| Q38 | pass (tie-eq) | 60.9 | **18.9** | 57.2 | 138.8 | **0.14×** | 106.3 / 110.8 |
| Q39 | pass (tie-eq) | 251.5 | 206.5 | 250.0 | 178.8 | 1.16× | 957.4 / 946.7 |
| Q40 | pass (verified) | 86.0 | **18.9** | 60.3 | 136.8 | **0.14×** | 60.5 / 60.6 |
| Q41 | pass (tie-eq) | 68.3 | **26.3** | 68.8 | 106.3 | **0.25×** | 65.3 / 67.1 |
| Q42 | pass (exact) | 56.7 | **15.0** | 52.6 | 125.9 | **0.12×** | 53.7 / 54.1 |

</details>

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

BloodHouse is organized as a clean workspace of **16 pure-Blood library packages** and **2 binaries** (`bloodhouse-local` and `bloodhouse-server`) with explicit capability-typed layers:

<div align="center">

![BloodHouse Architecture Diagram](docs/assets/architecture.svg)

</div>

---

## Verification & Zero-Cheating Gates

To keep the benchmark honest while iterating quickly with autonomous workers, every milestone had to pass a 10-gate verification suite:

| Gate | Result |
|---|---|
| `blood check` & `blood lint packages apps` | **PASS** (`0` warnings / findings) |
| Unit & integration test suite (`blood test`) | **521 / 521 passed** (`0` failed, `0` skipped) |
| 100M ClickBench differential vs ClickHouse 27.1 (In-Mem & 3 GiB Spill) | **43 / 43 passed** (`0` leftover spill files, `CHECK TABLE hits = 1`) |
| 1M ClickBench differential vs ClickHouse 27.1 | **43 / 43 passed** (`0.79 s` vs CH `2.02 s`, **40/43** faster) |
| Anti-cheating mutant fuzzer (`oracle/clickbench/fuzz_clickbench_mutants.py`) | **200 / 200 passed** (randomized tables, columns, filters, literals) |
| Differential SQL fuzzer (`oracle/fuzz_diff.py`) | **1,000 / 1,000 seeds**, `0` regressions |
| In-scope ClickHouse `0_stateless` tests (`oracle/run_stateless.py`) | **171 / 207** (v1 subset) · **176 / 215** (v2 subset), `0` timeouts |
| Bidirectional ClickHouse 27.1 Layer-1 MergeTree interop | **PASS** (`ATTACH PART` + `CHECK TABLE = 1` + `SELECT` parity on Compact, Wide & sparse Wide parts) |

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

### Regenerate the README Visuals (Pure Blood)

All visuals in [`docs/assets/`](docs/assets/) are generated by a standalone Blood tool using Blood's built-in `pkg/svg`, `pkg/image`, and `pkg/color` packages:

```bash
cd tools/readme_gfx
blood run --release
```

---

<div align="center">
  <sub>Built for fun in under a day with Blood 0.0.22, Antigravity + Neon, and OpenCode Go + DeepSeek.</sub>
</div>
