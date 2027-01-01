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

## Performance Results

Evaluated on the full **100,000,000-row ClickBench dataset** (`99,997,497` rows × 105 columns, 14.74 GB Parquet) against **Stock ClickHouse**, with standard `--release --opt 3 --lto thin` builds and **zero PGO**.

### Local Results (Apple M5 Max — Linux VM)

Run inside a **Linux VM on an Apple M5 Max** (`18`-core ARM64, `47 GiB` RAM, Ubuntu 26.04, NVMe), comparing `bloodhouse-local` against **Stock ClickHouse 27.1.1.1793** (`clickhouse local`) on **byte-for-byte identical** ClickHouse `27.1` MergeTree part directories (`27` `ZSTD+T64+Sparse` Wide parts at `8.43 GiB` and `1` `LZ4` Wide part at `13.64 GiB`, attached via btrfs reflink), warm cache, 3-run median, `verify_checksum = true` on every ClickHouse block read, `CHECK TABLE hits = 1`, and `SELECT COUNT(*) = 99,997,497` (see [report_100m_p16_12.md](oracle/clickbench/report_100m_p16_12.md) for the historical per-query methodology):

<div align="center">

![BloodHouse 100M ClickBench — Identical ClickHouse 27.1 Parts](docs/assets/clickbench_total.png)

</div>

| Configuration (Byte-for-Byte Identical CH 27.1 Parts) | Pass | Total (s) | Median (ms) | Max (ms) | Peak RSS | vs CH Pair | GeoMean vs CH | Faster than CH |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **BloodHouse In-Mem (`ZSTD+T64+Sparse`, 27 parts)** | **43/43** | **5.06** | **63.7** | **599.9** | **7.66 GiB** | **0.590×** | **0.328×** | **43 / 43** |
| Stock ClickHouse 27.1.1.1793 In-Mem (`ZSTD+T64+Sparse`, same 27 parts) | 43/43 | 8.58 | 127.4 | 796.1 | 6.30 GiB | 1.00× | 1.000× | — |
| **BloodHouse 3 GiB Spill (`ZSTD+T64+Sparse`, 27 parts)** | **43/43** | **5.66** | **68.3** | **818.8** | **2.97 GiB** | **0.563×** | **0.340×** *(vs CH In-Mem)* | **40 / 43** *(vs CH In-Mem)* |
| Stock ClickHouse 27.1.1.1793 3 GiB Spill (`ZSTD+T64+Sparse`, same 27 parts) | 43/43 | 10.05 | 117.1 | 1,268.1 | 2.89 GiB | 1.00× | 1.000× | — |
| **BloodHouse In-Mem (`LZ4`, 1 part)** | **43/43** | **5.72** | **54.1** | **1,594.5** | **6.87 GiB** | **0.996×** | **0.466×** | **38 / 43** |
| Stock ClickHouse 27.1.1.1793 In-Mem (`LZ4`, same 1 part) | 43/43 | 5.74 | 74.3 | 600.0 | 6.05 GiB | 1.00× | 1.000× | — |

- **43 / 43 Clean Sweep on ClickHouse 27.1 `ZSTD+T64+Sparse` Parts:** BloodHouse In-Mem finishes all 43 `ZSTD+T64+Sparse` queries in **`5.06 s`** (`5,061.6 ms`) vs ClickHouse's **`8.58 s`** (`8,582.6 ms`) — **`0.590×`** total wall time (**`3.52 s` faster**), **`0.328×`** geomean, winning **`43 / 43`** queries (`Q13` dropped from `319.9 ms → 156.7 ms` vs CH `250.5 ms`, `Q32` `234.0 ms` vs CH `402.8 ms`, `Q39` `44.3 ms` vs CH `121.0 ms`). Under single-part `LZ4`, BloodHouse finishes in **`5.72 s`** (`0.996×` total, **`0.466×`** geomean, **`38 / 43`** wins) vs ClickHouse's **`5.74 s`**.
- **3 GiB External Spill Beats Both Capped & Uncapped ClickHouse 27.1:** Under a matched 3 GiB memory cap (ClickHouse run with `--max_memory_usage=3221225472 --max_bytes_before_external_group_by=1610612736 --max_bytes_before_external_sort=1610612736`), BloodHouse finishes in **`5.66 s`** (`5,657.7 ms`) at **`2.97 GiB`** (`3,043 MiB`) Peak RSS (`0` leaked spill files) vs ClickHouse's **`10.05 s`** (`10,048.5 ms`) at **`2.89 GiB`** — **`0.563×`** vs CH Spill (**`4.39 s` faster**) and **`0.659×`** (**`2.92 s` faster**, **`0.340×`** geomean, **`40 / 43`** wins) vs uncapped CH In-Mem!
- **Fresh 100M Ingest & Background Compaction:** Streaming all 100 Parquet files (`13.73 GiB`, `99,997,497` rows) with open-once batched parallel Parquet decode, column-by-column Wide writes, 2-phase Vertical/Columnar K-way merges, and disjoint parallel merges per table (`--background-merges --wait-for-merges --merge-threads 4`) completes in **`158.72 s`** (down from `683.25 s`, **4.30× faster**; vs ClickHouse's `44.56 s`), compacting down to **12 clean active parts** (`0` outdated directories vs ClickHouse's `312`, `CHECK TABLE hits = 1`) at **`12.25 GiB` Peak RSS** vs ClickHouse's `14.38 GiB` (`-2.13 GiB` lower RAM).
- **Persistent HTTP Server Mode (`--engine server`, 0 ms startup):** Because fresh-process `clickhouse local` carries ~50 ms/query binary startup overhead (~2.15 s across 43 queries), `bench_identical_parts.sh --local --engine server` also benchmarks persistent `bloodhouse-server` vs. persistent `clickhouse server` over HTTP/1.1 keep-alive on the same 27 `ZSTD+T64+Sparse` parts: **`3.89 s`** vs **`3.85 s`** (`min`, **`1.01×` CH**, **`23/43` min & median wins**, `43/43` parity; down from `5.14 s → 4.11 s → 3.89 s`).

#### All 43 Queries at 100M Rows (`ZSTD+T64+Sparse`, Same 27 Parts)

<div align="center">

![All 43 ClickBench Queries at 100M Rows](docs/assets/clickbench_43.png)

</div>

### EC2 & ClickBench Results (`c6a.4xlarge`)

Now that BloodHouse is included in ClickBench, we benchmark on an AWS EC2 **`c6a.4xlarge`** (`16` vCPU x86-64 AMD EPYC, `30 GiB` RAM + `16 GiB` swap, `500 GB gp2` EBS, Ubuntu 24.04) first before submitting updated runs to ClickBench. The results below are from our own `c6a.4xlarge` runs comparing persistent `bloodhouse-server` (Round 4, default flags, default `ulimit -n = 1024`, unmodified `create.sql`, `ZSTD` + `ColumnSparse`, 2 settled parts from BloodHouse's own `INSERT ... FROM INFILE` ingest) over HTTP against persistent `clickhouse-server` `2026-12-29` (full breakdown in [report_ec2_c6a_4xlarge.md](oracle/clickbench/report_ec2_c6a_4xlarge.md)):

<p align="center">
  <a href="https://benchmark.clickhouse.com/#system=+BloodHouse|ClickHouse&amp;category=+elite|enthusiast"><strong>Compare BloodHouse vs. ClickHouse on ClickBench →</strong></a>
</p>

<div align="center">

![BloodHouse ClickBench EC2 c6a.4xlarge](docs/assets/clickbench_ec2_c6a_4xlarge.png)

</div>

| Metric (`c6a.4xlarge`, 100M `hits`) | BloodHouse (default flags) | ClickHouse (`2026-12-29`) | Notes |
|---|---:|---:|---|
| **Cold 43q sum** *(exact per-query `drop_caches` + restart)* | **`52.39 s`** | `89.30 s` | **`0.59×` / `1.70×` faster**, **`42/43` wins** (`52.90 s` in `ee8a6e1`, down from `56.87 s` Round 4 via stripe-bounded `512 KiB` sequential `pread`) |
| **Hot 43q sum (`min` / `min(R2, R3)` / `R3`)** | **`8.53 s`** / **`8.59 s`** / `8.64 s` *(3-try)* | `9.09 s` / `9.18 s` | **Beats ClickHouse (`0.94×` `min(R2,R3)`)**; **`6.58×` faster** than [ClickBench PR #4570](https://github.com/ClickHouse/ClickBench/pull/4570) (`56.17 s`); `Q08=0.18s`, `Q09=0.22s`, `Q10=0.05s`, `Q12=0.20s`, `Q13=0.28s`, `Q14=0.20s`, `Q18=0.66s`, `Q28=1.33s`, `Q32=0.63s`, `Q36=0.026s`, `Q39=0.093s` |
| **Concurrent 10-conn sustained** *(5 s `./check` watchdog, `ulimit -n = 1024`)* | **`4.11 QPS` steady** (`3.60–3.85 QPS` cold-start 300 s, `0` err) | `4.01 QPS` (`0` err, `600s`) | **`102.5%` of CH steady-state (`4.10 QPS` Round 4 warmed)**, **`0.0000` error ratio**, `0` restarts, **`18.7–19.1 GiB` `VmHWM`**, **`+0.0 MiB` swap**, `0` spill leaks |
| **On-disk data size** | **`9.57 GB`** (`2` settled parts) | `9.04 GB` | 100% `ZSTD` + `ColumnSparse`, `1 MiB` max block, `no-XXH64` (keeps `CityHash128`), `CHECK TABLE hits = 1`; `9.82 GB` unsettled fresh L0 |
| **100M Parquet ingest (`INSERT ... FROM INFILE`)** | **`153.15 s`** (`18.68 GiB` peak RSS) | `155 s` | **Beats ClickHouse**, `CHECK TABLE hits = 1` verified on fresh 100M ingest |
| **Small / Mid-RAM fleet cgroups** *(`gp2` EBS, `MemorySwapMax=0`)* | **`2G`: `Q34 19.05s`, `0.417 QPS`** · **`3.8G`: `16.89s`, `0.380 QPS`** · **`7.5G`: `8.08s`, `0.923 QPS`** · **`15G`: `3.42s`, `2.105 QPS`** | — | **43/43 OK across all 4 tiers**, **`0` OOMs**, **`0.0000` concurrent error ratio**, `0` leaked spill files (LZ4-compressed adaptive spill + smooth cache/spill curves) |

### EC2 High-Core & Multi-Socket NUMA Results (`c6a.48xlarge`, 192 vCPU / 369 GiB / 4 NUMA Nodes)

Evaluated on an AWS EC2 **`c6a.48xlarge`** (`192` vCPU = 2 × 48 cores × 2 SMT AMD EPYC 7R13, `384 MiB` L3, **4 NUMA nodes**, `369 GiB` RAM, `500 GB gp2` EBS) with **default flags** (`--release --opt 3 --lto thin`, zero PGO, `ulimit -n = 65536` matching `ClickBench/bloodhouse/start`, and verified `43/43` clean under `ulimit -n = 1024`) against persistent `clickhouse-server` `2026-12-30` on `c6a.metal` (full breakdown in [report_ec2_c6a_48xlarge.md](oracle/clickbench/report_ec2_c6a_48xlarge.md)):

<div align="center">

![BloodHouse ClickBench EC2 c6a.48xlarge](docs/assets/clickbench_ec2_c6a_48xlarge.png)

</div>

| Metric (`c6a.48xlarge`, 100M `hits`) | BloodHouse (default flags) | ClickHouse `2026-12-30` (`c6a.metal`) | Notes |
|---|---:|---:|---|
| **Cold 43q sum** *(exact per-query `drop_caches` + restart)* | **`48.69 s`** | `76.07 s` | **`0.64×` / `1.56×` faster**, **`41/43` wins**, `16.78 GB` exact `1.00×` `rchar` (down from `86.83 s` baseline) |
| **Hot 43q sum (`min(R2, R3)` / `R3` / `min(5)`)** | **`2.13 s`** / **`2.16 s`** / **`2.07 s`** | `2.61 s` / `2.68 s` | **Beats ClickHouse (`0.82×` `min(R2,R3)`, `32/43` wins; `34/43` `min(5)`)**, **`8.8×` faster** than `18.13 s` pre-pass baseline; **`121–123×` effective parallelism** on `Q33`/`Q34`; `Q18 200× + 43×10` (`630/630` HTTP 200, `0` errors) |
| **Concurrent 10-conn sustained (`300 s`)** *(5 s `./check` watchdog)* | **`36.40–37.06 QPS`** (`10,919–11,118` ok / `0` err) | `31.76 QPS` | **`114.6–116.7%` of CH (beats ClickHouse by `+4.6–5.3 QPS`!)**, `0.0000` error ratio, `0` restarts, `0` spill leaks, `64 GiB` 2-tier cache + `22.7 GiB` sharded `AdaptiveSlabPool` + native Linux `mallopt` & `MPOL_INTERLEAVE` |
| **Small/Medium & Asymmetric Host Non-Regression** | `c6a.4xl` **`8.47 s`** hot · `2G–15G` + `16vCPU/4G` cgroups **`0` OOM, `0.0000` err** | — | Adaptive Large-Tier ARC cache (`0 B` on `<= 2.5 GiB`, dynamic on `> 2.5 GiB`); `slab_pool=0` on `<= 48 GiB` or `< 1 GiB/vCPU`; `43/43` clean under `ulimit -n = 1024` |

<div align="center">

![All 43 ClickBench Queries on EC2 c6a.48xlarge](docs/assets/clickbench_ec2_c6a_48xlarge_43.png)

</div>

### Multi-Million-Row Relational, Join, Spill & Window Benchmarks

Verified directly against **Stock ClickHouse 27.1.1.1793** on the same machine (`--release --opt 3 --lto thin`, zero PGO) with exact result/checksum parity:

| Workload | BloodHouse | ClickHouse 27.1 | Notes |
|---|---:|---:|---|
| **2M-Row 3-Way Star `JOIN`** | **15.9 ms** (`86.8 MiB` RSS) | **55.0 ms** (`231.2 MiB`) | **3.5× faster, 2.7× less RAM** · single-pass sharded Robin Hood / Perfect Hash `JoinHashTable` |
| **2M-Row 4-Way Star `JOIN`** | **15.4 ms** (`94.2 MiB` RSS) | **48.0 ms** (`229.1 MiB`) | **3.1× faster, 2.4× less RAM** · end-to-end morsel-parallel `Scan → Join* → Agg` + Perfect Hash + Runtime Join Filters (`2M → 800K` probe rows in `PREWHERE`) |
| **Forced 4 MiB Grace Hash `JOIN` Spill** | **20.1 ms** (`105.5 MiB` RSS, `36.8 MiB` spilled) | **43.6 ms** (`218.7 MiB`, in-memory!) | **2.2× faster than ClickHouse in-memory** · parallel 32-partition Grace spill & replay, `0` OOM, `0` leaked files |
| **Runtime Join Filter Pushdown (1% Selectivity)** | **3.70 ms** (`66.2 MiB` RSS) | — | `2M → 20K` probe rows in `PREWHERE`, skips **83%** of deferred payload dead marks (`30.5 → 17.8 MiB` uncompressed) |
| **Hash-Set Subquery (`200K IN 100K`)** | **4.5 ms** | **23.6 ms** | **5.2× faster** · `O(N + M)` spillable typed hash-set + `SubqueryCache` |
| **2M-Row Partitioned Sliding `WINDOW`s** | **24.9–29.0 ms** (`121–169 MiB` RSS) | **74.7–103.3 ms** (`321–513 MiB`) | **3.0×–3.8× faster, 2.0×–3.0× less RAM** · `ROWS` (`27.4 ms`), `RANGE` (`24.9 ms`), `Float64` SWAG (`29.0 ms`), linear `O(N)` scaling |
| **5M–50M `RANGE BETWEEN INTERVAL` `WINDOW`s** *(M5 Max ARM64 & EC2 `c6a.48xlarge`)* | **M5 Max 5M: `10.5–14.9 ms`** · **`48xl` 20M: `35.2–70.2 ms`** · **`48xl` 50M: `140–170 ms`** | **M5 Max 5M: `47.8–1,538 ms`** · **`48xl` 20M: `138–3,624 ms`** · **`48xl` 50M: `380–4,001 ms`** | **64/64 wins on ARM64 (`0.007×–0.485×`) & 80/80 wins on 192-vCPU `48xl` (`0.014×–0.815×`, `0.198×–0.256×` at 20M 64-part `multi` = `325–568M rows/s`, `0.019×–0.042×` at 20M `single`)** · zero-concat scan-to-sharded (`bh_exec_window_sharded`) & bit-aligned quantile-split bucketed (`bh_exec_window_single`) engines, `0` `>32 MiB` `mmap`/`munmap` |
| **2M-Row External Spill (`ORDER BY`, `DISTINCT`, `LIMIT BY`)** | **6/6 pass** | Exact row parity | Bounded under 3 GiB `MemoryTracker` cap · order-preserving `LIMIT BY`, `0` OOM, `0` leaked files |

### Beyond ClickBench: Generalization, Chaos Torture & Self-Adapting Controllers

To verify that BloodHouse's correctness, memory safety, and performance generalize far beyond ClickBench's `hits` table and `c6a.*` defaults, we maintain an adversarial non-ClickBench suite ([`oracle/adversarial/`](oracle/adversarial/report_generalization.md)) tested head-to-head against **ClickHouse `27.1.1.1793`** (full scoreboard and root-cause log in [report_generalization.md](oracle/adversarial/report_generalization.md)):

| Adversarial Benchmark / Gate | BloodHouse | ClickHouse 27.1 | Notes |
|---|---:|---:|---|
| **SSB SF10** *(60M `lineorder` + 4 dims, 13/13 exact)* | **`297.8 ms`** (sum med) | `333.2 ms` | **`0.89×` (beats ClickHouse)**, `0` cliffs `> 2×`, zero-copy `LowCardinality` hash dedup + selectivity-ordered Runtime Join Filters |
| **TPC-H SF1 / SF10** *(6M / 60M `lineitem`, 22/22 exact)* | **`490.5 ms`** (SF1) · **`4.71 s`** (SF10) | `506.9 ms` · `3.06 s` | **`0.97×` at SF1 (wins 15/22)** · **`1.54×` at SF10** (wins Q04 `0.088×`, Q19 `0.234×`, Q17 `0.337×`, Q02 `0.547×`, Q08 `0.655×`, Q22 `0.782×`) |
| **25M–50M Skew & Cardinality Matrix** *(6 dists, 24/24 exact)* | **`1,572 ms`** (sum med) | `1,537 ms` | **`1.02×` overall** across Zipf `s=0.0` (100% unique), Zipf `s=1.5` (hot-key skew), incompressible UUIDs, `4–32 KiB` wide JSON, `1–8 B` short strings, and `99%` sparse strings |
| **Multi-Tenant Mixed Load** *(`MemoryMax=12G`, 3 heavy + 20 point clients)* | **`9,643 QPS` · `6.18 ms` p99** (`1.46 GiB` RSS) | `3,830 QPS` · `12.58 ms` p99 (`3.60 GiB` RSS) | **`2.52×` higher QPS, `2.04×` lower p99, `2.46×` lower RSS**, `0` errors, `0` OOM |
| **Adaptive Large-Tier Cache A/B** *(50 GB / 30G & 1.1 GB / 8G)* | **Thrash: `+108 MiB` RSS** · **Hot 8G: `70.8 ms`** | Hot 8G: `171.2 ms` (`135.3 ms` cache-off) | Shard-local byte-bounded ARC + utility gating rejects `99%` of 50 GB scan thrash while dynamically activating Large Tier below the old `6 GiB` floor (`1.91×` vs cache-off, `2.42×` vs CH) |
| **500-Part Fragmented LSM** *(`~20K` Wide files, `ulimit -n 1024`/`4096`)* | **`0` EMFILE** (`peak_fd = 272 / 1024`) | Exact parity | Concurrent 16-client scans + `OPTIMIZE TABLE FINAL` clean under `ulimit -n 1024` |
| **Asymmetric & Hostile Cgroups** *(EC2 `gp2` + local, `MemorySwapMax=0`)* | **`16 vCPU / 4 GiB`: `0.455 QPS`, `2.21 GiB` HWM** | — | `0` OOM & `0` EMFILE across `16vCPU/4G` (`0.25 GiB/vCPU`), `2vCPU/1.5G`, `memory.high`, `cpu.max=150%`, `125 MB/s io.max`, and `ulimit -n 256/512` |
| **Encoding-Matrix Fuzzer & 30-Min Chaos Torture** | **`10,000 / 10,000` fuzz · 30-min chaos `0` OOM / `0` leaks** | Exact parity | `0` mismatches, `0` spurious HTTP 400s (`5/5` HTTP 500 spill fault audit); 30-min `64t`/`24c`/`4G`/`nofile 512` run (~140M rows inserted, `22,467` `KILL`s, `2,781` TCP RSTs) with `MemoryTracking == 0` when idle |

### Key Engine Optimizations

These general storage, planner, execution, aggregation, join, window, and spill optimizations brought 100M-row ClickBench on ClickHouse's exact `ZSTD+T64+Sparse` parts down to **`5.85 s`** In-Mem (**`0.682×`** vs CH `8.58 s` — beating ClickHouse total wall time by **`2.73 s`**, **`0.440×`** geomean, **`42/43`** wins, **`6.40 GiB`** Peak RSS) and **`6.98 s`** under 3 GiB Spill (**`0.695×`** vs CH Spill `10.05 s`, **`0.489×`** geo, **`42/43`** wins, **`2.70 GiB`** Peak RSS — and **`0.814×`** faster than uncapped CH In-Mem!), plus **`5.51 s`** on identical 1-part `LZ4` (**`0.961×`** vs CH `5.74 s`, **`0.597×`** geo, **`29/43`** wins)—all with zero PGO, lock-free cooperative cancellation/timeout/memory accounting, and the unified Analyzer/Plan IR enabled. None of them hardcode queries, tables, or columns—see the [verification & zero-cheating gates](#verification--zero-cheating-gates) below.

- **Unified Parallel-Lane Pipeline & Zero-Copy `SelectionView` / `EvalCol` Engine:** Every `SELECT`, `INSERT INTO ... SELECT`, subquery, and HTTP `:8123` stream runs directly through `bh_plan`'s typed `PhysicalPlan` and `BoundExpr` across parallel morsel-driven worker lanes with zero-copy `EvalCol`/`ScalarArg` expression evaluation, zero-copy `SelectionView` filter pass-through and selected `REGEXP_REPLACE` (slashing 43-query `buffer_copies` by `83.5%`–`95.2%` and `heap_allocs` by `39.9%`–`75.9%`), single-pass pre-sized `Block.concat_many`, SIMD constant-comparison dispatch, zero-alloc scalar registry lookup, zero-copy `Sort`/`Distinct`/`LIMIT BY` (borrowed key columns & all-rows-survive pass-throughs), zero-`Field` `ReadInOrder`/Late-Mat/Streaming Top-K scan workers, columnar `filter_block`, `O(N)` unboxed `ARRAY JOIN`, and early-stop `LIMIT`.
- **Lock-Free / Sharded Storage Read Path, Codecs, `ColumnSparse` & Multi-Step `PREWHERE`:** Bounds-proven `CityHash128` (`29.35 GB/s`, `traps=0`), zero-`memset` high-water-mark `DecompressBuf`/word-store codecs, sharded `ShardedReadMapCache` / `ShardedFdCache` / `ShardedPartMetaCache` with `Shared<Fd>` + worker-local handle/marks caching and `pread` for `>16 MiB` `.bin` files, `WaitFlag` single-flight `MarksCache`/`PlanMarksCache` with inline 1-substream `Mark`s, column-sharded Stage-2 late materialization (halving `io_read_ns`), 1-slot-per-stream `WorkerReadCtx` block cache with compressed-block-aligned `ScanPlan.stripes` (`~1.0×` decompression), zero-trap ARM64 SIMD fixed-width & string-length decoders, first-class `ColumnSparse` with `O(nnz)` predicates and aggregates, and metadata-backed cost-ordered multi-step `PREWHERE` with unrestricted dead-mark skipping.
- **L2-Bounded Adaptive Aggregation, Compact Hash Density & `64 × 32 = 2,048` Radix Staging:** Workers start in an L2-resident heavy-hitter table (`10,922` fixed / `8,192` variable / `1 MiB` arena), freeze in place without splitting, probe read-only with periodic exponential-backoff bypass on uniform/unique streams, apply zero-alloc consecutive RLE pre-combining + L1d `512`-slot & rolling L2 `StrCountMap`/`IntStrCountMap` combiners (with mathematically sound `flush_max[b]` upper bounds), and write directly into progressive `8 KiB / 32 KiB / 256 KiB` uninitialized slab chains; Stage 2 reuses one L2-resident `AosTable` per thread (`aos_finalize*_ref` + `aos_clear_for_reuse`) with O(1) Chernoff pre-sized demux and immediate per-slab freeing. Across all linear-probed hash tables, `~66.7%` (`2/3`) load factors with overlap-aware lazy merge growth eliminate power-of-two capacity cliffs, paired with single-wide-multiply `fast_hash_u64` / pair & quad hashes / `fast_hash_packed{8,16,24}`, native 8-byte `SlotI32Count`/`SlotU32Count` tables (with lossless `u32.MAX` overflow promotion), `NativeScalarVec` native-width multi-key staging, zero-copy `IntStrCountMap.merge_from_owned` (`ChunkedArena.adopt`), full `.Int16`/`.Int8` two-level & scatter arms, paged zero-realloc `ChunkedArena` (`4 KiB..1 MiB` slabs), 5-submap `StringHashMap` (`SlotStr24`, `h32` prefix, `u8x16` SIMD equality), hoisted composite key codecs (`Q39`: `274 → 74 ms`), and 65k computed-key chunking (`Q18`: RSS `4,299 → 2,134 MiB`).
- **4-Stage `RadixUniqExact` Pipeline, SoA `KeyedU64Flat` & Decoupled `(KeyMap, StateBuffer)` Architecture:** Scalar `COUNT(DISTINCT)` / `uniqExact` runs a 4-stage native-width `RadixUniqExact` pipeline (`Bitset8`, `Bitset16`, `Radix32`, `Radix64`, `RadixStr`) with consecutive `last_val` skip, L2-resident 2-way LRU pre-dedup filter, 256-partition chunked scatter, and reused per-thread 66.7%-load dedup scratch with immediate buffer drops (`Q4`: `140.5 → 59.9 ms`, RSS `1,059 → 333 MiB`; `Q5`: `156.7 → 93.4 ms`, RSS `597 → 331 MiB`). Keyed `uniqExact` uses a compacted 12 B/slot SoA `KeyedU64Flat` (`gids: Vec<u32>`, `vals: Vec<u64>`) with `val_partitioned` zero-scatter parallel merges and reused per-thread `KeyedMergeScratch` (`Q8`/`Q9` RSS `1.57 GiB → ~575 MiB`), alongside a decoupled `(KeyMap, StateBuffer)` + `ChunkedArena` + 24 B `UniqExactRowState` foundation with verified ClickHouse `27.1` binary `-State`/`-Merge` hooks.
- **Spill-Native 3 GiB External Spill Engine (`19.87 s → 6.98 s`, `2.70 GiB` Peak RSS, `0` leaked files):** Lock-free hierarchical `Atomic<u64>` `MemoryTracker` with single-winner rate-limited `HeapTrimGate` + `128 MiB` burst-trim bypass (eliminating multi-thread `malloc_trim` storms and glibc trim lag spikes), calibrated hysteresis (`53% / 32%`, emergency `62%`, zero false spills on `Q13`/`Q16`), spill-native raw non-`fsync` streaming coarse-slab flushing (`fs_open_spill_writer` / `fs_write_fd_all`, never serializing hash tables during scan and never reading back Bucket Top-K pruned spill slices), kept-open `WaveFilePool`, buffered open-FD `SpillBlockWriter`/`Reader` (64-FD cap), and mode-aware largest-first merge concurrency (`0` leftover spill files).
- **Sound Bucket Top-K Pruning, Pre-Materialization Top-K, `HAVING` Pre-Filter, String/Regex Kernels & Planner Passes:** Planner-verified `BucketTopKSpec` (`CountAll`, `CountNonNull`, `SumUnsigned`, `SumSignedChecked` with runtime negative-value guard, `UniqExact`) runs parallel HH tree-merge seeding (`T_0`), steals surviving coarse groups largest-`UB` first with a global `k_eff` atomic threshold `shared_t`, strict `UB(b) < T` coarse early-`break` + 32-bit fine-bucket pruning masks (100% exact tie-breaking and `OFFSET` semantics), and skips pruned spill slices untouched (`Q33`/`Q34` Spill cut nearly `2×` to `847 / 823 ms`); paired with lock-free `SharedTopKBound` / `TopKKeyGate` granule pruning, NEON SIMD `topk_filter_*_rows`, pre-materialization `finalize_topk` across all `AosTable` and `KeyTable` variants (`Q17`: `41.4 ms / 86 MiB` vs CH `100.2 ms / 345 MiB`), dependency-driven `HAVING` aggregate pre-filtering (`3.01M` groups skipped across ClickBench), ARM64 NEON first+last byte `LIKE` scanner (`m <= 12`) + borrowed Volnitsky (`m > 12`), backward possessive-quantifier regex fast pass + `RegexCache`, word-at-a-time prefixed string `MIN`/`MAX`, functional-dependency `GROUP BY` pruning, and 6 optimizer passes (`HAVING`/outer `WHERE` pushdown, constant/duplicate key stripping, dead `Project`/unused `Aggregate` pruning, filter cost ordering, `LIMIT` pushdown, single-element `IN` → `=`).
- **Morsel-Parallel `JOIN`, Runtime Join Filters, Universal Spill & Fused `O(N)` `WINDOW`/`QUALIFY`:** Shared `50%`-load `RobinHoodKeyTable` (`ChunkedArena`, two-phase probe-first insert, SIMD `eq_slice`), dense-integer `JoinPerfectHash` arrays, compact 16 B `JoinInlineU64Table`, single-pass sharded probe with fused pre-reserved output builders, end-to-end morsel-parallel `Scan → Join* → Agg` and parallel 32-partition Grace Hash Join spill/replay (`SharedPartitionSpillWriters`, partition-scoped recursive arenas, empty-partition short-circuit), dynamic **Runtime Join Filters** (`Empty`/`PassAll`/`DenseRange`/exact `Bitset`/64 B split-block `BlockedBloom` + `[min, max]` `KeyBound`s + spill-safe `RfSpillMinMax`) pushed into MergeTree `PREWHERE`/PK+minmax pruning, sorted-key spillable `ASOF JOIN`, and `O(N + M)` spillable hash-set `IN (SELECT ...)`; parallel `O(N)` `WINDOW` engine with ClickHouse 27.1 `RANGE BETWEEN INTERVAL` calendar (`MONTH`/`QUARTER`/`YEAR` + `WfMonthShiftCache`) & fixed-duration (`DAY`/`WEEK`/`HOUR`/`MINUTE`/`SECOND`) frames across `Date`/`Date32`/`DateTime`, direct parallel scan-to-sharded-window (`bh_exec_window_sharded`, eliminating pre-window monolithic concat and `>32 MiB` `mmap`/`munmap` TLB shootdowns across 192 vCPUs), zero-concat bit-aligned 256-bucket quantile-split single-partition scan-to-window (`bh_exec_window_single`), pressure-gated `ExecGuard.release_memory` heap trimming (eliminating `malloc_trim` / kernel `folio_lruvec_lock` storms on multi-NUMA hosts), partition-local `O(plen)` key extraction, monotonicity fast path, parallel MSD/LSB radix sort, borrowed `WinEvalPool`, dense-range integer CSR (`span < 65,536`), deduplicated frame bounds, wrapping integer prefix sums + lean 4-`Vec` non-nullable `Float64` Two-Stack SWAG, direct `u32`-deque minmax, fused per-partition `QUALIFY`, fused parallel `Window → [QUALIFY] → [Project] → Aggregate`, and MergeTree PK-order streaming `Window`.
- **2-Phase Vertical/Columnar K-Way Merge & Runtime Observability:** Merges sort-key columns first into an RLE row-source index and gathers non-key columns sequentially with disjoint parallel merges per table; zero-overhead-when-disabled `EXPLAIN ANALYZE [json = 1]`, exclusive stage timers, wall vs. worker CPU/skew/parallelism, and 24-column `system.processors_profile_log`.
- **EC2 Production Hardening & Hot-Run Engine (`ColumnSparse`, Direct L0 `ZSTD`, `QueryConditionCache`, 2-Tier `ShardedUncompressedBlockCache`, Zero-Copy `Scan → HashAgg`, Part-Level Column Stats & Heavy-Query Admission Gate):** Byte-compatible ClickHouse `27.1` `ColumnSparse` Wide parts with direct large-L0 `CODEC(ZSTD)`, `1 MiB` max compressed blocks, and `no-XXH64` (keeping outer `CityHash128`), cutting EC2 ingest to `152.1 s` (beating ClickHouse `155 s`), settled disk to `9.57 GB` (`2` parts, `CHECK TABLE hits = 1` in `15.2 s`), and exact cold 43q to `57.08 s` (`41/43` wins vs ClickHouse `89.30 s`); plus a 32-shard `QueryConditionCache`, 64-shard 2-tier scan-resistant `ShardedUncompressedBlockCache` (`1.5 MiB` cap, 60% protected Small Tier + 2nd-touch Large Tier, proactive concurrency shedding + 2s single-winner `HeapTrimGate` eliminating glibc arena retention), `/proc/self/limits` dynamic FD capping (`274/1024` peak FDs), zero-copy `Scan → HashAgg` raw-mark streaming (`Q33` `1.29 s`, beating ClickHouse), exact sibling `.bh_part_stats/` column statistics (`Q02/Q03/Q06` in `0.7–1.0 ms`), `FixedRow` RLE + pigeonhole mark-jump (`Q27` `0.076 s`), `KeyedU64Flat` inline `Empty→Inline1→Inline2` small-set + single-hash SoA, general zero-copy `REGEXP_REPLACE` spans, `AdaptiveStage` cached slab cursors + L1 write-combining demux + parallel HH tree merge, and a re-entrant Heavy-Query Admission Gate (`10.45 s` hot / `19/43` wins, `3.60 QPS` sustained / `89.7%` of ClickHouse with `0.00%` error ratio & `+0 MiB` swap).
- **High-Core & Multi-Socket NUMA Scaling (`c6a.48xlarge`, 192 vCPU / 369 GiB / 4 NUMA Nodes):** Uncapped `bh_storage.par_for_n_bounded` / `par_for_n_unordered` bypassing `std.tasks.PAR_MAX_RUNS = 64` (achieving **`121–123×` effective parallelism** on `Q33`/`Q34` with `204` query threads), lifted `64`-worker caps across `bh_agg` and `build_chunk_stripes` (`768 → 2,048`), replaced serial coordinator Stage-2 splitting and HH tree-merge tails with a 2-step parallel 64-way CSR HH partition-merge + job-owned `fine_stripes` + Two-Wave Top-K Seed Scheduling (`Q33`/`Q34` Stage-2 heap `9.82 GiB → 38.6 MiB`) + reusable `AdaptiveStage.str_wc_buf` + block-chunked tie-exact `BanU64TopKHeap` (`Q39` `topk_sort` `85×` faster, `Q32` `0.63 ms`), collapsed `StrUniqStage` `11 → 3–4` barriers with sound exact Top-`2K` HH probe seeding (`Q13` groups `1,637 → 225`), scaled the 2-tier uncompressed cache to **`64 GiB`** (`65%` Large Tier, `100.00%` hit rate) with `256/128/64/64` sharding and pressure-gated shedding/trimming, added exact stripe-bounded `512 KiB` sequential `pread()` + zero-discard partial-tail compaction + `16`-permit `FdPermitPool.pread_sem` + `1 ns` cold-cache detection (`86.83 s → 48.77 s` Cold, `41/43` wins, exact `1.00×` `rchar`), built a 64-sharded reusable **`AdaptiveSlabPool`** (`22.7 GiB` Tier-A `256 KiB` slabs + `4 GiB` Tier-B `demux_bufs`, `0 B` on `<= 48 GiB` hosts) cutting `mmap`/`munmap`/`mprotect` `5–51×` and eliminating `osq_lock`, added startup native Linux `mallopt` (`arena_max=96, mmap_threshold=32 MiB, trim_threshold=-1, top_pad=4 MiB`) + multi-NUMA `set_mempolicy(MPOL_INTERLEAVE)` strictly on `> 48 GiB / >= 64` vCPU hosts, and sized multi-query `fair_threads_for_active` on `> 64` vCPU hosts to physical-core capacity (`Hot: 18.13 s → 2.16 s min(R2,R3) / 2.07 s min5`, **`32/43` wins** vs CH `c6a.metal` `2.61 s`; **`37.06 QPS`** sustained 300 s vs CH `31.76 QPS`, `0.0000` err).
- **43 / 43 Clean Sweep on Local M5 Max `ZSTD+T64+Sparse`:** BloodHouse now beats ClickHouse 27.1 on **all 43 / 43 queries** (`5.06 s` vs `8.58 s`, **`0.590×`** total, **`0.328×`** geomean), and reaches **`3.89 s` vs `3.85 s`** (`1.01×` CH, `23/43` wins) in persistent HTTP server mode!
- **Self-Adapting Controllers, Adversarial Hardening & Cross-Arch Linux Correctness:** Replaced static RAM/cache/spill knees with closed-loop controllers: smooth knee-free `resolve_uncompressed_cache_bytes` + shard-local byte-bounded ARC & 32-event utility-gated Large-Tier cache (winning both `50 GB / 30G` thrash and `1.1 GB / 8G` hot ZSTD tests), live `MemoryTracker`-pressure-driven `comb_map_bypass_max` backoff (`524K → 16K`), throughput-aware `AdaptiveSpillLz4State` (16 KiB fast probe + EWMA write-latency `accel ∈ {1,4,8,16}` + raw bypass), lazy infallible `BucketLayer.AdaptiveSpillSlice` spilled fallback, typed ClickHouse 27.1 HTTP `500` vs `400` error classification, decoupled multi-NUMA `MPOL_INTERLEAVE` (`node_count >= 2 && hw_threads >= 4`, non-fatal seccomp), `cpuset.mems.effective` + per-node `meminfo` & `memory.high` RAM bounding, `Cpus_allowed_list` / `cpuset.cpus.effective` / `cpu.max` CPU detection, sysfs `thread_siblings_list` SMT detection, proportional `RLIMIT_NOFILE` (`256/512/1024`) & RAM-density worker/merge/slab-pool caps, and compact-host glibc `M_ARENA_MAX <= 8` + single-slot `malloc_trim` reclamation. Non-ClickBench planner/exec hardening adds transitive equi-join closure + PK/FK output-cardinality join reordering, CTE/subquery `source_id` scope boundaries, disjunctive `OR` join pushdown + dense short-circuit eval, RF pushdown through `.Distinct`/`.Aggregate`/multi-target `.Join`, `O(D)` zero-copy `LowCardinalityColumn` hash dedup, parallel `SELECT DISTINCT`, and `system.metrics`.

---

## What's Supported vs. ClickHouse

BloodHouse implements a **single-node analytical SQL engine, unified Analyzer & Plan IR, parallel-lane streaming execution pipeline with universal disk spill, MergeTree storage stack, and concurrent streaming HTTP `:8123` server** compatible with **ClickHouse 27.1** (including Python `clickhouse-connect` and genuine bidirectional on-disk binary interop across codecs, partitions, scalar types, composites, and `LowCardinality`)—while deliberately omitting distributed/replicated engines and ClickHouse's long tail of legacy wire formats. See [docs/ROADMAP.md](docs/ROADMAP.md) for upcoming work and backlog.

### At a Glance

| Area | Supported in BloodHouse | Not Supported (vs. ClickHouse) |
|---|---|---|
| **Table Engines** | `MergeTree` (Compact, Wide, & sparse Wide parts), `Memory`, `Null` | `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`, `CollapsingMergeTree`, `Replicated*`, `Distributed`, `Log`, `StripeLog`, `Kafka`, `S3`, `Iceberg`, etc. |
| **Storage Lifecycle & On-Disk Interop** | Bidirectional ClickHouse 27.1 `MergeTree` parts (`ATTACH PART` + `CHECK TABLE = 1`), `primary.cidx`, `.cmrk2`/`.cmrk3`/`.cmrk4`/`.mrk3`, `checksums.txt` v4, 25B CityHash128-framed blocks, 5-component mutated part compatibility; atomic `.sql` catalog (`bh_catalog`, `fsync` + rename), per-table locks outside disk I/O, persistent `.block_seq`; multi-codec chains (`0x02` `NONE`, `0x82` `LZ4`, `0x90` `ZSTD`, `0x91` `Multiple`, `0x92` `Delta`, `0x93` `T64`, `0x94` `DoubleDelta`, `0x95` `Gorilla`) + write-side `CODEC(...)`; tiered LSM background merge engine (`SimpleMergeSelector`, 2-phase Vertical/Columnar K-way merge, disjoint parallel merges per table, live `system.merges` progress & cooperative merge cancellation, reader-safe `Active → Outdated` refcounted snapshots, delayed GC, eager startup crash recovery, `too_many_parts` guard); shared hierarchical `Atomic<u64>` `MemoryTracker` (server-wide + per-query `Code: 241`); `PARTITION BY <expr>` with ClickHouse-compatible `partition_id`, `partition.dat`, `minmax_<col>.idx` partition pruning, and per-partition merges | Secondary data-skipping indices (beyond partition `minmax`), projections, TTL rules, storage policies/tiering |
| **Data Types** *(all bidirectional CH 27.1 MergeTree interop)* | **Scalars:** `Bool`, `UInt8`/`16`/`32`/`64`/`128`, `Int8`/`16`/`32`/`64`/`128`, `Float32`/`64`, `Decimal(P, S)` / `Decimal32`/`64`/`128`, `String`, `FixedString(N)`, `Date`, `Date32`, `DateTime`, `DateTime64(P, tz)` (IANA TZif), `IntervalNanosecond`..`IntervalYear`, `UUID`, `IPv4`, `IPv6`, `Enum8`/`Enum16`, `Nothing`<br>**Wrappers & Composites:** `Nullable(T)`, `LowCardinality(T)`, `Array(T)`, positional & named `Tuple(...)`, `Map(K, V)` (including nested combinations) | `Int256`/`UInt256`, `Decimal256`, `Float16`/`BFloat16`, `JSON`, `Variant`, `Dynamic`, `Nested`, `AggregateFunction`/`SimpleAggregateFunction`, `Geo` (`Point`/`Ring`/etc.) |
| **SQL Clauses & Introspection** | `SELECT [DISTINCT]` (spillable), `FROM` (tables, subqueries, `numbers()`, generalized `file(path, Format)` / `DESCRIBE file(...)` / `FROM INFILE` across all supported formats, all 15 driver `system.*` tables: `one`, `numbers`, `databases`, `tables` [13-col enriched], `columns` [17-col], `parts`, `merges`, `metrics`, `settings`, `formats`, `functions`, `processes`, `query_log`, `processors_profile_log` [24-col], `build_options`), `JOIN` (`INNER`, `LEFT`, `RIGHT`, `FULL`, `CROSS`, `LEFT/RIGHT SEMI`, `LEFT/RIGHT ANTI`, `ANY`/`ALL`, `ASOF`, `ON`/`USING`, `join_use_nulls = 0\|1`, `IS [NOT] DISTINCT FROM`, parallel single-build Robin Hood & 32-partition spilling Grace Hash `JOIN`, cardinality-aware build selection & left-deep join reordering), `WITH` (named subquery CTEs + ClickHouse scalar `WITH expr AS alias`), `UNION ALL` / `UNION DISTINCT` (spillable), parallel `O(N)` window functions (`OVER (PARTITION BY ... ORDER BY ... [ROWS\|RANGE ...])`, full `RANGE BETWEEN INTERVAL` calendar/fixed units on `Date`/`Date32`/`DateTime`, named `WINDOW`, `row_number`, `rank`, `dense_rank`, `ntile`, `lag`/`lead`/`lagInFrame`/`leadInFrame`, `first_value`, `last_value`, `nth_value`, exact sliding `sum`/`avg`/`min`/`max`/`count`/`any`/`anyLast`) & first-class `QUALIFY` (with partition-key pushdown), `[LEFT] ARRAY JOIN`, order-preserving spillable `LIMIT BY`, explicit & metadata-backed multi-step `PREWHERE`, `WHERE`, `GROUP BY [ALL]` (universal spillable `bh_agg`), `HAVING`, parallel external merge-sort `ORDER BY [ALL]` (`NULLS FIRST/LAST`), `LIMIT`/`OFFSET`, `FORMAT`, `INTO OUTFILE` (denied over HTTP), `CASE WHEN`, `IN` (`O(N + M)` spillable hash-set `IN (SELECT ...)` + `SubqueryCache`), uncorrelated & correlated `EXISTS`/`NOT EXISTS` (with semi/anti-join lowering), `BETWEEN`, `LIKE`/`NOT LIKE`, `IS [NOT] NULL`, `CAST` / `::`, query & HTTP `SETTINGS` (`max_execution_time`, `max_memory_usage`, `max_threads`, `max_block_size`, `readonly`, `join_use_nulls`, `log_processors_profiles`, `max_bytes_before_external_group_by`, `max_bytes_before_external_sort`, `max_bytes_before_external_distinct`, `max_bytes_before_external_limit_by`, `max_bytes_in_join`, `union_default_mode`; strict `Code: 115` rejection of unknown settings) | `INTERSECT` / `EXCEPT`, `WITH RECURSIVE`, `PASTE JOIN`, `SAMPLE`, `WITH TOTALS`, `WITH ROLLUP`/`CUBE`/`GROUPING SETS`, `GROUPS` window frames / `EXCLUDE` / `IGNORE NULLS`, broad `SETTINGS` surface |
| **DDL & Admin** | Multi-DB (`CREATE/DROP/SHOW DATABASES`, `USE db`, `currentDatabase()`), `CREATE TABLE` / `CREATE OR REPLACE TABLE` (`PARTITION BY`, `ORDER BY`, `CODEC(...)`, `COMMENT`), `DROP TABLE`, `TRUNCATE TABLE`, `INSERT INTO` (`VALUES` / `FORMAT` / `SELECT` / `FROM INFILE`), `SHOW TABLES`, `SHOW CREATE TABLE`, 7-column `DESCRIBE TABLE` / `DESCRIBE file(...)`, `EXISTS`, `CHECK TABLE` (parallelized across parts & streams), `OPTIMIZE TABLE [PARTITION ...] [FINAL] [DEDUPLICATE]`, `EXPLAIN [AST\|SYNTAX\|QUERY TREE\|PLAN\|PIPELINE] [indexes = 1]` + `EXPLAIN ANALYZE [json = 1]` (DNF `OR`/prefix/monotonic PK & multi-partition pruning counts + live operator profiles), `ALTER TABLE ... ATTACH/DETACH PART`, `ALTER TABLE ... DROP/DETACH/ATTACH PARTITION`, `KILL QUERY WHERE <expr> [SYNC \| ASYNC \| TEST]` (`Code: 394`) | `UPDATE`/`DELETE` mutations, `ALTER TABLE ADD/DROP/MODIFY COLUMN`, `CREATE TABLE ... AS SELECT`, `CREATE VIEW` / materialized views, dictionaries, backup/restore |
| **Aggregates** | `count`, `sum`, `avg`, `min`, `max`, `any`, `anyLast`, `uniqExact`, `argMin`, `argMax`, `quantile`, `quantiles`, `quantileExact*` (`Inclusive`/`Exclusive`), `groupArray`, `groupUniqArray`, `COUNT(DISTINCT ...)`, plus general `-If` combinators across all aggregates (`countIf`, `sumIf`, `avgIf`, `minIf`, `maxIf`, `uniqExactIf`, `anyIf`, `anyLastIf`, `argMinIf`, `argMaxIf`, `groupArrayIf`, `groupUniqArrayIf`, `quantileIf`, `quantilesIf`) | `uniq` (HLL), `topK`, `stddev*`, `-State`/`-Merge`/`-Array`/`-ForEach` combinators, and 100+ other aggregates |
| **Scalar Functions** | Arithmetic, bitwise, comparisons, boolean logic, `if`/`multiIf`/`ifNull`/`coalesce`/`nullIf`, casts & constructors (`toBool`, `toInt*`/`toUInt*` incl. `128`, `toFloat*`, `toDecimal32`/`64`/`128`, `toString`, `toFixedString`, `toDate*`/`toDate32`/`toDateTime64`, `toUUID`, `toIPv4`/`toIPv6`, `toLowCardinality` + `OrZero`/`OrNull`), strings (`length`, `lower`, `upper`, `substr`, `concat`, `position`, `startsWith`, `endsWith`, `empty`, `notEmpty`, `trimBoth`, `reverse`, `repeat`, `like`/`notLike`, `hex`/`unhex`), regex (`match`, `regexpExtract`, `replaceRegexpOne`, `replaceRegexpAll`), date/time & `INTERVAL` (`toYear`/`Month`/`Day*`/`Hour`/`Minute`/`Second`, `dateTrunc`, `toStartOf*`, `extract`, `toInterval*`, `dateAdd`/`dateSub`/`dateDiff`, `add*`/`subtract*`, live wall-clock `now()`/`today()`, `toUnixTimestamp`, `toTimeZone`), introspection (`version`, `timezone`, `uptime`, `currentDatabase`), `JSONExtract*` (`Int`/`UInt`/`Float`/`Bool`/`String`/`Raw`/`KeysAndValues`, `JSONHas`, `JSONLength`, `JSONType`), non-lambda `Array`/`Tuple`/`Map` (`arrayElement`/`[i]`, `has`/`hasAll`/`hasAny`, `indexOf`, `arrayConcat`, `arraySlice`, `arrayPush*`/`Pop*`, `arrayReverse`, `arraySort`, `arrayDistinct`, `arrayFlatten`, `arrayUniq`, `arrayResize`, `arrayZip`, `arrayStringConcat`, `arrayEnumerate`, `range`, `emptyArray*`, `tuple`, `tupleElement`, `untuple`, `map`, `mapKeys`, `mapValues`, `mapContains`, `mapFromArrays`), `round`/`floor`/`ceil`, `toTypeName`, `materialize`, `cityHash64` | Higher-order lambda functions (`->`, `arrayMap`, `arrayFilter`, `arrayExists`, `arrayAll`, `arrayReduce`), geo, crypto, ML, and ClickHouse's remaining 1,000+ scalar functions |
| **Interfaces, Server & Formats** | `bloodhouse-local` CLI (`--query`, `--path`, `--format`, `--threads`, `--max-memory-usage`, `--spill-dir`, `--max-bytes-before-external-group-by`, `--max-bytes-before-external-sort`, `--max-bytes-before-external-distinct`, `--max-bytes-before-external-limit-by`, `--max-bytes-in-join`, `--background-merges`/`--no-background-merges`, `--wait-for-merges`, `--merge-threads`, `--trace`, `--trace-json`); **concurrent streaming `bloodhouse-server` HTTP/1.1 `:8123`** (worker pool, `< 1 ms` inline `/ping` & `/replicas_status`, hybrid keep-alive buffered + end-to-end 64 KiB chunked pipeline streaming `Outcome.Pull`, `> 10 MiB` `POST` ingest up to `--max-http-body-bytes` [default 256 MiB], HTTP `gzip`/`zstd`/`lz4` compression + `?compress=1`/`?decompress=1` ClickHouse native LZ4 framing, `?database=` & `X-ClickHouse-*` headers, cooperative `KILL QUERY` + mid-stream TCP disconnect cancel + `max_execution_time` [`159`] + per-query/server-wide `MemoryTracker` [`241`] + operator spill flags + `readonly=1\|2` [`164`], default-deny host file reads + `--user-files-path` canonical read-only sandbox [`48`], structured JSON stderr request/error/slow-query logging, clean `SIGINT`/`SIGTERM` drain, verified **Python `clickhouse-connect`** & `curl --compressed`); all 9 columnar & text formats: `Native` (`client_revision = 0`), `Arrow`, `ArrowStream`, full-spec Pure-Blood `Parquet` R/W, `RowBinary`, `JSONEachRow`, `CSV`, `TabSeparated`, `TabSeparatedWithNames`, plus `SELECT ... INTO OUTFILE` (CLI only) and generalized `file()`/`DESCRIBE file()`/`INFILE` | **Planned (see [docs/ROADMAP.md](docs/ROADMAP.md)):** interactive CLI REPL & `bloodhouse-client` (`PrettyCompact`), schema evolution (`ALTER TABLE` & `DEFAULT`/`MATERIALIZED`/`ALIAS`), `ReplacingMergeTree`/`SummingMergeTree`/`AggregatingMergeTree` & MVs, lightweight `DELETE`/`UPDATE`/TTL, skip indices, vectorized `ColumnConst`/`LowCardinality`, higher-order lambdas, OLAP rollups & modern columnar `JSON`.<br>**Out of scope:** Native ClickHouse TCP (`:9000`), gRPC, MySQL/PostgreSQL wire protocols, TLS/RBAC/users/quotas, HTTP `session_id` persistent temp tables, distributed routing, Keeper/ZooKeeper, 60+ legacy text formats |

---

## Architecture

BloodHouse is organized as a workspace of **20 pure-Blood library packages**, **2 binaries** (`bloodhouse-local` and `bloodhouse-server`), and **3 probe tools** (`arrow_probe`, `wire_probe`, `parquet_probe`) with explicit capability-typed layers:

- **Interfaces & Wire:** `bloodhouse-local` (CLI), `bloodhouse-server` (`bh_http` Rung 2 `BoundServer` + `WorkerPool` + `Outcome.Pull` chunked streaming HTTP/1.1 `:8123` with gzip/zstd/LZ4 compression & graceful signal drain), `bh_formats` (`StreamFormatWriter` across all 9 formats incl. ClickHouse `Native`), `arrow` & `bh_arrow` (`Arrow`/`ArrowStream`), `parquet` & `bh_parquet` (standalone Pure-Blood Parquet R/W)
- **SQL & Planner:** `bh_ast` (strict honesty, zero silent clause drops, `QUALIFY`, `ASOF`, `EXISTS`, `KILL QUERY`), `bh_plan` (unified `AST → QueryTree → LogicalPlan → PhysicalPlan`, constant folding, `HAVING`/outer `WHERE`/predicate/projection pushdown incl. sound partition-key pushdown through `Window` for `QUALIFY`, sound `BucketTopKSpec` monotone aggregate pruning lowering, key stripping & dead-output pruning, metadata-backed multi-step `PREWHERE`, Runtime Join Filter pushdown, cardinality-aware join build selection & left-deep join reordering, semi/anti-join lowering for `IN`/`EXISTS`, DNF `OR`/prefix/monotonic PK & multi-partition pruning, all 5 `EXPLAIN` modes + `EXPLAIN ANALYZE`), `bh_catalog` (atomic `.sql` catalog), `bh_engine` (`LiveExecRuntime`, default-deny / `--user-files-path` sandboxed `ExternalFiles`), `bh_types` (incl. `ColumnSparse`), `bh_trace` (zero-overhead `TraceLevel`, exclusive stage timers, `OperatorProfile`)
- **Vectorized Parallel Execution:** `bh_exec` (unified morsel-driven parallel-lane pipeline `bh_exec_pipeline`/`bh_exec_lanes`/`bh_exec_sink`, zero-copy `EvalCol` direct `BoundExpr` eval, `50%`-load `RobinHoodKeyTable` + `JoinPerfectHash` + 16 B `JoinInlineU64Table` + single-pass sharded probe + Runtime Join Filters [`BlockedBloom`/`Bitset`/`DenseRange`/spill-safe `RfSpillMinMax`] + end-to-end morsel-parallel `Scan → Join* → Agg`, parallel 32-partition Grace Hash `JOIN` replay + `ASOF JOIN`, hash-set `IN` & correlated `EXISTS`, parallel `O(N)` `WINDOW` [dense-range CSR, radix sort, borrowed `WinEvalPool`, integer prefix sums, 4-`Vec` `Float64` SWAG, `u32`-deque minmax] & fused `Window → QUALIFY → Agg` + PK-order streaming `Window`, zero-copy `Sort`/`Distinct`/`LIMIT BY`, zero-`Field` `ReadInOrder`/Top-K/`ARRAY JOIN`, lock-free `ExecGuard` cancel/timeout/memory guards, `QueryRegistry`, `KILL QUERY`, all 15 `system.*` tables, zero `OrderedMap<str>` fallbacks), `bh_agg` (`66.7%`-load compact hash tables, L2-adaptive heavy-hitter + `64 × 32 = 2,048` slab-chain radix staging & sound Bucket Top-K pruning, 4-stage `RadixUniqExact`, 12 B/slot SoA `KeyedU64Flat`, native `SlotI32Count`/`SlotU32Count` & `NativeScalarVec`, `ChunkedArena`, 5-submap `StringHashMap`/`StrGidMap`, decoupled `(KeyMap, StateBuffer)`, streaming non-`fsync` `WaveFilePool` spill, universal parallel aggregation across all `GROUP BY` sources), `bh_funcs` (zero-alloc registry, NEON `LIKE`, fast regex, SIMD comparisons)
- **MergeTree Storage & Codecs:** `bh_mergetree` (`PartRegistry`, per-table `TableLocks`, `SimpleMergeSelector`, 2-phase vertical/columnar K-way merge, sharded `ShardedFdCache`/`ShardedReadMapCache`/`ShardedPartMetaCache` + `WaitFlag` single-flight `MarksCache`/`PlanMarksCache` + `WorkerReadCtx` block cache, `PARTITION BY` & `minmax` pruning), `bh_part_format`, `bh_storage` (hierarchical `Atomic<u64>` `MemoryTracker` + `HeapTrimGate`), `bh_codec` (`NONE`/`LZ4`/`ZSTD`/`Multiple`/`Delta`/`T64`/`DoubleDelta`/`Gorilla`), `bh_hash` (bounds-proven `CityHash128`, single-wide-mul `fast_hash_u64*`)

---

## Verification & Zero-Cheating Gates

Because it's easy for autonomous agents to accidentally overfit to a fixed benchmark, we guard against ClickBench-specific shortcuts with differential testing, fuzzing, live multi-client HTTP/driver tests, and bidirectional on-disk compatibility checks against stock ClickHouse `27.1.1.1793`:

- **Unit & Interop Suite:** `2,167/2,167` workspace unit & bidirectional interop tests passing (`blood check` clean, `0` failures), including concurrent reader/writer/merge & DDL torture tests, lazy `AdaptiveSpillSlice` fallback & HTTP 500 vs. 400 error-code tests, spill FD-leak & `4 GiB` chaos memory-safety tests, adaptive ARC cache & LZ4 spill tests, sparse-key TopK & multi-threaded Q18 race tests, planner/pruning/join-reorder & Runtime Join Filter tests, `ChunkedArena`/`StringHashMap`/`StateBuffer` (incl. 21 live ClickHouse `27.1` binary state hex vectors), `EXPLAIN ANALYZE`/`ColumnSparse`, `RANGE BETWEEN INTERVAL` calendar/fixed-duration frame & parallel MSD/LSB sort tests, parallel pipeline/spill/join/window/`QUALIFY` E2E proofs, sandbox escape tests, and `QueryRegistry` / `KILL QUERY` / `system.metrics` tests (`0` errors, `0` `ENOENT`, `0` leaked `tmp_*` dirs or spill files).
- **Live HTTP `:8123` & Driver Interop Suite (`oracle/http/test_http_phase11.py`):** `16/16` live scenarios passing against release `bloodhouse-server`, verifying multi-DB routing, live advancing `now()`/`today()`/`uptime()`, `gzip`/`zstd`/`lz4` & `?compress=1`/`?decompress=1` (`curl --compressed` + Python), `> 11 MiB` POST ingest, chunked streaming first-byte-before-completion, `< 50 ms` `/ping` & `system.processes` under concurrent heavy queries, `KILL QUERY TEST/ASYNC/SYNC` (`Code: 394`), mid-stream TCP disconnect cancel (`Exchange.on_close`), `max_execution_time` (`Code: 159`), per-query & `--max-server-memory-usage` (`Code: 241`), `readonly=1` (`Code: 164`), unknown setting rejection (`Code: 115`), default-deny & `--user-files-path` sandbox (`Code: 48`), all 14 `system.*` tables + structured JSON stderr logs, `SIGTERM` clean drain, and **Python `clickhouse-connect 1.14.0`** full DDL/insert/query/`Native`/compression round-trip.
- **ClickHouse `0_stateless` Parity (`oracle/run_stateless.py`):** Honest parity across `v1` (`165/173`, `95.38%`), `v2` (`170/181`, `93.92%`), `v3` (`579/653`, `88.67%`), and `v4` (`625/713`, `87.66%`, incl. `12/12` window tests) with `0` timeouts and `0` regressions.
- **Relational, Join, Spill & Window Parity Suites:** `6/6` 2M-row 3 GiB external spill parity (`ORDER BY`/`DISTINCT`/`UNION DISTINCT`/order-preserving `LIMIT BY`), `61/61` ClickHouse `27.1` `JOIN`/`ASOF`/`IN`/`EXISTS` & Grace Hash Join spill parity (`oracle/phase15_parity_bench.py`), `106/106` ClickHouse `27.1` `WINDOW` & `QUALIFY` parity (`oracle/phase16_parity_bench.py`), and `RANGE BETWEEN INTERVAL` scaling & parity suites (`oracle/bench_range_interval.py`: `64/64` exact parity on ARM64 `100K–5M` and `80/80` + `50M` exact parity on 192-vCPU `c6a.48xlarge`; `oracle/fuzz_range_interval.py`: `2,000/2,000` positive + `600/600` negative differential fuzz cases across seeds `42` & `2027`, `0` mismatches) — all with `0` OOM and `0` leaked spill files.
- **Wire & Format Interop:** Verified against `pyarrow 27.0`, ClickHouse `27.1` `Native` (`client_revision = 0`), and full-spec `Parquet` read/write, `SELECT ... INTO OUTFILE`, and generalized `file()`/`DESCRIBE file()`/`INFILE`.
- **Differential & Anti-Cheating Fuzzing:** `10,000/10,000` randomized encoding-matrix differential fuzz queries (`oracle/adversarial/encoding_fuzz.py`, covering Sparse/Nullable/LowCardinality/FixedString/Decimal/DateTime64/Array/Tuple/Map across all 10 operator families + `5/5` HTTP 500 spill fault-injection checks, `0` mismatches, `0` spurious HTTP 400s), `1,000/1,000` differential SQL fuzzer seeds (`oracle/fuzz_diff.py`, `0` regressions), and `200/200` ClickBench mutant queries (`oracle/clickbench/fuzz_clickbench_mutants.py`) across randomized tables, columns, filters, and literals.
- **30-Minute Chaos Concurrency Torture (`oracle/adversarial/chaos_torture.py`):** Continuous `SELECT` + `INSERT` (~140M rows) + `OPTIMIZE` + background merges + `22,467` `KILL QUERY` snipes + `2,781` mid-stream TCP RST disconnects (`64` threads, `24` clients, `MemoryMax=4G`, `MemorySwapMax=0`, `ulimit -n 512`): `0` wrong results, `0` OOMs, `0` `EMFILE`/`ENOENT`/fatal signatures, `0` leaked spill/tmp files, and `MemoryTracking - AdaptiveSlabPoolBytes == 0` when idle.
- **Bidirectional Layer-1 MergeTree Interop:** ClickHouse 27.1 ↔ BloodHouse `ATTACH PART`, `CHECK TABLE = 1`, and exact `SELECT` parity in both directions across Compact, Wide, sparse Wide, multi-codec (`0x91`–`0x95`), `PARTITION BY`, 5-component mutated part names, and all supported scalar, composite (`Array`/`Tuple`/`Map`), and `LowCardinality` types.
- **100M ClickBench Gate:** `43/43` exact pass on ClickHouse 27.1's exact 27 `ZSTD+T64+Sparse` parts in both In-Memory (**`5.85 s`** 3-run median, **`0.682×`** vs CH `8.58 s`, **`0.440×`** geo, **`42/43`** wins, **`6.40 GiB`** Peak RSS vs CH `6.30 GiB`) and 3 GiB Spill (**`6.98 s`** 3-run median, **`2.70 GiB`** max Peak RSS, **`0.695×`** total / **`0.489×`** geo / **`42/43`** wins vs CH 3 GiB Spill `10.05 s` / `2.89 GiB`, **`0.814×`** total / **`0.479×`** geo / **`39/43`** wins vs uncapped CH In-Mem, `0` leftover spill files) modes, plus **`5.51 s`** (**`0.961×`** vs CH `5.74 s`, **`0.597×`** geo, **`29/43`** wins, **`6.44 GiB`** Peak RSS) on ClickHouse's exact 1-part `LZ4` dataset, `CHECK TABLE hits = 1` on both datasets, and `158.72 s` fresh 100M ingest/merge (`12/12` parts).

---

## Quick Start

Requires **[Blood `0.0.30`](https://github.com/anomalyco/blood)** and **Clang 16+** (**Clang 18+** / **Apple Clang 17+** on non-Windows arm64).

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

## One Hundred Tiny Ducks

Why a swarm of small workers beats one giant frontier model — rendered in pure Blood with [Bloodshot](https://github.com/anomalyco/bloodshot) ([`tools/media/bloodshot/bloodhouse_ducks/`](tools/media/bloodshot/bloodhouse_ducks/)):

<div align="center">

[![1 Horse-Sized Duck vs. 100 Tiny Ducks](docs/assets/hundred_tiny_ducks.gif)](docs/assets/hundred_tiny_ducks.mp4)

<sub>Click the preview for the <a href="docs/assets/hundred_tiny_ducks.mp4">720p MP4 with synthesized cathedral drums &amp; duck quacks</a>.</sub>

</div>

---

## Disclaimer

ClickHouse® is a registered trademark of ClickHouse, Inc. BloodHouse is an independent project and is not affiliated with, endorsed by, or sponsored by ClickHouse, Inc. All product names, trademarks, and registered trademarks are the property of their respective owners.
