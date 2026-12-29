# BloodHouse ClickBench EC2 `c6a.4xlarge` Performance & Parity Report

- **Date:** 2026-12-29
- **Benchmark host:** AWS EC2 `c6a.4xlarge` (`16` vCPU x86-64 AMD EPYC, `30 GiB` RAM + `16 GiB` swap, `500 GB gp2` EBS `ext4`, Ubuntu 24.04)
- **Methodology:** Persistent `bloodhouse-server` over HTTP `:18123` with **default flags** (`--host 127.0.0.1 --port 18123 --path <data_dir> --user-files-path <parquet_cache>`), **default `ulimit -n = 1024`**, and **unmodified `create.sql`**, built with standard `--release --opt 3 --lto thin` (no `--pgo`). Exact ClickBench methodology (`~/ClickBench/lib/benchmark-common.sh`):
  - **Cold:** Per-query `stop → sync + drop_caches → start → check → curl` across all 43 queries.
  - **Hot:** Persistent server, 3 tries per query across all 43 queries (`min`, `median`, `run3` sums).
  - **Concurrent:** 10 parallel connections firing deterministic SHA-256 query permutations with a 5 s `./check` (`SELECT 1`) watchdog.
  - **Low-RAM (`t3a.small` simulation):** `systemd-run --scope -p MemoryMax=2G -p MemorySwapMax=0 -p CPUQuota=200%` running `Q33` and `Q34`.
- **ClickHouse reference:** ClickBench `c6a.4xlarge` `2026-12-29` persistent `clickhouse-server` (`~/ClickBench/clickhouse/results/20261229/c6a.4xlarge.json`).

---

## Headline Progression (`c6a.4xlarge`, 100M `hits`)

| Metric | PR #4570 (`15e3cc99`) | Baseline `eb1d214` (9p LZ4) | Phase 2 (`a5f234c`, LZ4) | Phase 3 (`361b4ec`, LZ4) | Phase 4 (`4c3ba96`, ZSTD+Sparse) | Round 1 (`d8c24e2`+, ZSTD+Sparse) | **Round 2 (`380a605`, ZSTD+Sparse)** | ClickHouse `2026-12-29` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **On-disk size (settled)** | `15.25 GB` | `15.25 GB` (9 parts) | `15.25 GB` (9 parts) | `15.25 GB` (9 parts) | `9.53 GB` (8 parts) | `9.53 GB` (`-37.5%`, 8 parts) | **`9.57 GB`** (2 parts, 100% ZSTD+Sparse) | `9.04 GB` |
| **On-disk size (unsettled L0)** | — | — | — | — | — | — | **`9.74 GB`** (110 parts, `68/78` large L0 ZSTD) | — |
| **`CHECK TABLE hits`** | — | — | — | — | `1` (`66.4s`) | `1` (`49.7s`) | **`1` (`15.2 s`, `3.26×` faster)** | — |
| **Cold 43q sum (exact)** | `141.38 s` | `100.774 s` | `96.866 s` | — | `61.629 s` | `58.657 s` (`0.66×` CH, `41/43` wins) | **`57.082 s`** (**`0.64×` CH, `1.56×` faster, `41/43` wins**) | `89.297 s` |
| **Hot 43q sum (min)** | `56.17 s` | `16.149 s` | `13.909 s` | `13.050 s` | `15.971 s` | `14.268 s` (`1.57×` CH) | **`12.731 s`** (**`1.40×` CH, `12/43` wins**; `12.470 s` on 11p) | `9.087 s` |
| **Hot 43q sum (med / run3)** | `~64.0 s` | `16.461 / 16.225 s` | `14.121 / 13.963 s` | `13.192 / 13.134 s` | `16.255 / 16.035 s` | `14.427 / 14.352 s` | **`12.930 / 12.842 s`** | `9.686 / 9.178 s` |
| **Hot `write_bytes` (3 runs)** | `~10+ GB` (`fsync`) | `19.25 GB` | `24 KiB` (0 spill) | `24 KiB` (0 spill) | `24 KiB` (0 spill) | `24 KiB` (0 spill, `0 B` disk read) | — | — |
| **Warm `Q00` syscalls (`strace`)** | `~34,000+` (154p) | `22,487` (9p) | **`175`** (`-99.2%`) | `175` | `175` | `175` (`Q00 = 1 ms`) | — | `Q00 = 1 ms` |
| **Concurrent 60s QPS (10c)** | `0.818` (600s) | `1.700` | `1.567` | `1.650` | `2.000` | `3.017 QPS` (`181 ok / 0 err`) | — | `4.012` (600s) |
| **Concurrent 120s / 300s QPS** | — | — | — | — | — | `2.975` (120s) / `3.027` (300s, `908 ok`) | **`3.443` (300s, `1,033 ok / 0 err`, `85.8%` CH)** | `4.012` (600s) |
| **Concurrent error ratio / restarts** | `0.998` / 12–20 | `0.9858` / 2 | `0.0000` / 0 | `0.0000` / 0 | `0.0000` / 0 | `0.0000` / `0` restarts | **`0.0000` / `0` restarts** (`333/1024` peak FDs, `0` spill leaks) | `0.0000` / 0 |
| **Concurrent tail latency (300s)** | timeout / kill | timeout / kill | — | — | `max 88.4 s` | `max 17.8 s` | **`p50 1.77 / p95 10.14 / p99 14.46 / max 20.69 s`** | — |
| **`cgroup2g` `Q33 / Q34` (`2G`, no swap)** | `225 s / 261 s` | — | OOM (`rc=52`) | `19.77 / 19.29 s` | `22.28 / 22.71 s` | `23.95 / 20.53 s` (`0` OOM, `0` spill leak) | **`21.95 / 21.15 s`** (`0` OOM, `0` spill leaks) | — |
| **100M Parquet Ingest** | `141 s` (154p) | `146.3 s` (147p) | — | — | `226.4 s` (`30.2 GiB`) | `164.4 s` (`17.5 GiB` peak RSS) | **`152.1 s`** (`17.1 GiB` peak RSS; **beats CH `155 s`**) | `155 s` |
| **`SIGTERM` graceful shutdown** | `~88 s` | `~88 s` | `<1 s` | `<1 s` | `1.57 s` busy / `0.11 s` idle | `1.57 s` busy / `0.11 s` idle | — | `1.43 s` |

### Key Round 2 Hot Query Wins vs. ClickHouse (`12/43` wins: `Q00, Q05, Q07, Q10, Q21, Q22, Q23, Q24, Q25, Q32, Q38, Q42`)

| Query | BloodHouse (`380a605`, hot min) | ClickHouse `2026-12-29` | Speedup |
| --- | ---: | ---: | ---: |
| `Q05` | **`0.113 s`** | `0.167 s` | `1.48×` |
| `Q10` | **`0.053 s`** | `0.058 s` | `1.09×` |
| `Q21` | **`0.056 s`** | `0.062 s` | `1.11×` |
| `Q22` | **`0.327 s`** | `0.367 s` | `1.12×` |
| `Q23` | **`0.008 s`** | `0.028 s` | `3.50×` |
| `Q24` | **`0.003 s`** | `0.009 s` | `3.00×` |
| `Q25` | **`0.003 s`** | `0.005 s` | `1.67×` |
| `Q32` | **`0.814 s`** | `0.931 s` | `1.14×` |

---

## Key Engineering Milestones Shipped

1. **Metadata & Syscall Elimination + HTTP Concurrency + RAM Auto-Sizing (`a5f234c`)**
   - Skipped `TableStore.list_parts` in `bh_plan` when `partition_by` is `.None`, switched `join_opt` to `count_rows`, cached immutable per-part `bytes_on_disk` and `part_rows` outside `TableLocks`, replaced 105-column `minmax_*.idx` probes with a single `fs_list`, and raised `MAX_CACHED_FDS` `256 → 4096`. Warm `Q00` dropped from `22,487` syscalls (`12 ms`) to `175` syscalls (`1 ms`).
   - Made all `bh_agg` spill wave prefixes globally unique via `next_unique_id()`, added `defer` spill cleanup in `ban_finalize_core`, added startup spill-directory sweep, and wired cooperative `SIGTERM` merge cancellation before atomic `fs_rename` commit (`88 s → <1.6 s`).
   - Raised default HTTP worker pool (`32–64`) with buffered `StreamJob` channels and JSON-escaped `err.msg` logging, eliminating `./check` watchdog starvation (`0.9858 → 0.0000` error ratio).
   - Auto-sized `max_server_memory_usage` (`80%` RAM) and `max_bytes_before_external_group_by` (`45%` RAM), made `agg_spill_policy` worker-aware, and added cooperative server-pressure spilling.

2. **x86-64 Hot CPU, Aggregation & Cgroup v2 Hierarchy (`361b4ec`)**
   - Fixed `/proc/self/cgroup` v2/v1 ancestor-hierarchy parsing so `MemoryMax=2G` cgroups auto-detect `2048 MiB` (`cgroup2g` `Q33`/`Q34` pass cleanly in `~20–24 s` with zero OOMs).
   - Added rare-byte 64B-unrolled `LikeShortNeedle` SIMD and zero-copy L2-hot fused wide `String` predicate scanning (`Q20`: `0.832 s → 0.352 s` on LZ4, `-57.6%`).
   - Added chunk-level ASCII fast path, compiled anchored delimiter-capture regex plan, and 8B SWAR scan in `rx_find_byte_simd` (`Q28`: `1.960 s → 1.782 s`).
   - Specialized in-place `(Count, SumI, AvgI)` `FixedRow` drain (`Q32`: `1.041 s → 0.831 s`, beating ClickHouse `0.931 s`), packed `MinMaxS` into a 24B AoS entry, and fixed an `O(N^2)` linear-probing snowball clustering bug in all 8 `slot_*_count_merge_from` helpers + `IntStrCountMap.merge_from_owned` (`223M → 2M` probes on `Q15`).
   - Added work-proportional worker sizing (`> 8` threads), dynamic spilled Stage-2 worker cap, scaled HH parallel merge, and zero-fill-free `read_wide_string_marks` offsets.

3. **`ColumnSparse` Wide Writer, Compaction-Tier `ZSTD` & Cold I/O (`4c3ba96`)**
   - Implemented ClickHouse `27.1` byte-compatible `ColumnSparse` Wide part writing (`>= 15/16` default ratio, `1 << 62` end-of-granule varuint, `-0.0` preservation, 0-byte all-default `.bin`, exact `num_defaults` / `exact_num_defaults: true` in `serialization.json`) and vertical merge preservation — verified live via ClickHouse `27.1.1.1793` `ATTACH PART` + `CHECK TABLE = 1` + exact `SELECT` parity.
   - Added compaction-tier `ZSTD` default codec on merged Wide parts (`level >= 1`, `>= 262,144` rows), preserving L0 `LZ4` ingest and explicit table/column `CODEC(...)`, plus 32-way merge batching and 8-slot per-stream `WorkerReadCtx.io_bufs` LRU (`1 MiB` sustained read-ahead).
   - Disk footprint dropped `15.25 GB → 9.53 GB` (`-37.5%`, `33–38 / 105` columns sparse), and exact ClickBench cold dropped `100.77 s → 58.66 s` (`1.52×` faster than ClickHouse `89.30 s`, winning `41/43` queries).

4. **64-Shard Uncompressed Block Cache, MemoryTracker Batching, Block-Skip `LIKE`, `exact_num_defaults` & Heavy-Query Admission Gate (`b32d3dc`, `d8c24e2`+)**
   - Added a 64-shard zero-copy `ShardedUncompressedBlockCache` (`2`-bit CLOCK eviction, `256 KiB` max block cap, surgical invalidation, RSS pressure shedding, auto-sized `min(15% RAM, 4 GiB)` and disabled `<= 3 GiB`), cutting ZSTD hot sum `15.97 s → 14.27 s` (`0 B` disk reads, `-53.8%` `syscr`).
   - Added per-block skipping + in-place scan in `filter_wide_string_marks_selected`, `exact_num_defaults` metadata `COUNT(*)` (`Q01`: `7 ms → 1 ms` hot, `95 ms → 31 ms` cold), and sparse-native TopK with `SharedTopKBound` string prefix pruning (`Q25`: `325 ms → 169 ms`).
   - Added `4 MiB` hysteresis batching on child `MemoryTracker` and a re-entrant `max_heavy_slots` Heavy-Query Admission Gate (`1` on `2G`, `4` on `30G`, `16` on `384G`), boosting sustained concurrent throughput from `1.108 QPS` (120s) to **`2.975 QPS` (120s) / `3.027 QPS` (300s, `75.4%` of ClickHouse)** while cutting max tail latency `125.6 s → 17.8 s` (`-85.7%`).

5. **`QueryConditionCache`, Direct L0 `ZSTD` + `1 MiB` Blocks, `no-XXH64`, `RLIMIT_NOFILE` FD Cap & Parallel Stage-2 Scaling (`380a605`)**
   - Added a general-purpose 32-shard per-part `QueryConditionCache` (1-bit/granule, conjunct + combined + tie-preserving TopK with TOCTOU-safe `part_set_epoch` invalidation across all `MergeTreeLayer*` DDL/DML ops), deterministic-only uncorrelated `ScalarSubquery` caching, and pre-scan constant-folding PK pruning.
   - Upgraded large Wide L0 `INSERT` parts (`>= 262,144` rows) directly to `CODEC(ZSTD)` (`68/78` large L0 parts written directly with `ZSTD`; immediate `9.74 GB` / `110` parts, settled `9.57 GB` / `2` parts), capped Wide compressed blocks at `1 MiB` (verified via ClickHouse `27.1` `ATTACH PART` + `CHECK TABLE = 1`), and stripped redundant inner ZSTD `XXH64` checksum while keeping outer `CityHash128` (`verify_checksum = true`). Parquet ingest improved to **`152.1 s`** (`17.1 GiB` peak RSS, beating ClickHouse `155 s`), and `CHECK TABLE hits` accelerated `3.26×` (`49.7 s → 15.2 s`).
   - Parsed `/proc/self/limits` to dynamically cap `ShardedFdCache` and per-worker `WorkerReadCtx.fd_handles` under default `ulimit -n = 1024` (eliminating `EMFILE`; concurrent 300s peak **`333 / 1024` open FDs**).
   - Added lightweight `TraceLevel.OperatorsOnly`, fixed `opt_bc` `ShardedUncompressedBlockCache` bypasses in nullable/native/sparse wide readers, pooled `WorkerReadCtx` scratch vectors, and eliminated `list_parts` via `ScanChunkRef.part_total_marks`.
   - Added flat 256-bucket hash-partitioned parallel `StrGidMap` + `KeyedU64Flat` Stage-2 merge with per-bucket Top-K pushdown, worker-local Stage-1 slab pooling + `StrCountMap`/`IntStrCountMap.reset_reuse`, `>64`-core Stage-2 sub-job splitting (`adaptive_spilled_worker_cap 64 -> 256`), and Round 1 hygiene (`Semaphore`-backed `MemoryTracker.acquire_sync`, `is_exact = false` default, and `LoadedPart.serialization` reuse in vertical merge).
   - Exact cold 43q improved to **`57.082 s`** (**`0.64×` CH**, **`1.56×` faster than `89.297 s`**, **`41/43` wins**), hot 43q improved to **`12.731 s` min / `12.930 s` med / `12.842 s` run3** (**`1.40×` CH**, **`12/43` wins**; `12.470 s` on 11-part `data_r2_zstd`), concurrent 300s climbed to **`3.443 QPS`** (`1,033 ok / 0 err`, **`85.8%` of ClickHouse**), and `cgroup2g` `Q33 / Q34` ran in **`21.95 / 21.15 s`** (`0` OOM, `0` spill leaks).

---

## Parity & Verification Summary

- `blood check && blood lint packages apps`: **PASS** (`0` errors, `0` warnings)
- `blood test --all-reaching --format=compact`: **PASS** (`1,950/1,950`)
- ClickBench 1M Parquet parity: **PASS** (`43/43`)
- ClickBench 100M EC2 output parity: **PASS** (`43/43` exact/tie-equivalent)
- `CHECK TABLE hits`: **`1`** in **`15.2 s`** (`3.26×` faster than `49.7 s`; plus live ClickHouse `27.1.1.1793` `ATTACH PART` + `CHECK TABLE = 1` on `ColumnSparse`, `1 MiB` max block & `no-XXH64` parts)
- `oracle/http/test_http_phase11.py`: **PASS** (`16/16`)
- `oracle/clickbench/fuzz_clickbench_mutants.py --count 200`: **PASS** (`200/200`)
- `oracle/fuzz_diff.py --seeds 1000`: **PASS** (`0` regressions)
- ClickHouse `0_stateless` v1 (`165/173`) & v2 (`170/181`): **0 regressions** vs `oracle/compat_score.json`
- Local M5 Max 3 GiB Spill: improved to **`6.92 s` / `2.57 GiB` RSS** (`42/43` wins vs ClickHouse spill `10.05 s / 2.89 GiB`)

## Remaining Headroom for Next Campaign

1. **Hot ZSTD decompression CPU on giant string columns (`Q20`/`Q21`/`Q22`/`Q28`/`Q33`/`Q34`):** Pure-Blood `std.compress.zstd` runs at `~1.0–1.25 GB/s/core` on `URL`/`Title`/`Referer` (`55.1 cpu-s`, `47%` of top-11 query CPU). Optimizing pure-Blood ZSTD decoding (or adding 4-stream Huffman / 8B wild-copy in stdlib) is the single biggest lever to push hot 43q from `12.73 s` (`12/43` wins) below ClickHouse's `9.09 s` while keeping `57.08 s` cold and `9.57 GB` settled disk.
2. **Remaining hot aggregation CPU (`Q28`, `Q33`/`Q34`, `Q13`):** Building on Round 2's Stage-1 slab pooling and 256-bucket parallel `StrGidMap`/`KeyedU64Flat` Stage-2 merge to close the remaining gap on high-cardinality string and `COUNT(DISTINCT)` aggregations.
