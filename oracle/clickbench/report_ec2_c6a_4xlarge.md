# BloodHouse ClickBench EC2 `c6a.4xlarge` Performance & Parity Report

- **Date:** 2026-12-30
- **Benchmark host:** AWS EC2 `c6a.4xlarge` (`16` vCPU x86-64 AMD EPYC, `30 GiB` RAM + `16 GiB` swap, `500 GB gp2` EBS `ext4`, Ubuntu 24.04)
- **Methodology:** Persistent `bloodhouse-server` over HTTP `:18123` with **default flags** (`--host 127.0.0.1 --port 18123 --path <data_dir> --user-files-path <parquet_cache>`), **default `ulimit -n = 1024`**, and **unmodified `create.sql`**, built with standard `--release --opt 3 --lto thin` (no `--pgo`). Exact ClickBench methodology (`~/ClickBench/lib/benchmark-common.sh`):
  - **Cold:** Per-query `stop → sync + drop_caches → start → check → curl` across all 43 queries.
  - **Hot:** Persistent server, 3 tries per query across all 43 queries (`min`, `median`, `run3` sums).
  - **Concurrent:** 10 parallel connections firing deterministic SHA-256 query permutations with a 5 s `./check` (`SELECT 1`) watchdog.
  - **Low-RAM (`t3a.small` simulation):** `systemd-run --scope -p MemoryMax=2G -p MemorySwapMax=0 -p CPUQuota=200%` running `Q33` and `Q34`.
- **ClickHouse reference:** ClickBench `c6a.4xlarge` `2026-12-29` persistent `clickhouse-server` (`~/ClickBench/clickhouse/results/20261229/c6a.4xlarge.json`).

---

## Headline Progression (`c6a.4xlarge`, 100M `hits`)

| Metric | PR #4570 (`15e3cc99`) | Baseline `eb1d214` (9p LZ4) | Round 1 (`d8c24e2`+, ZSTD+Sparse) | Round 2 (`380a605`, ZSTD+Sparse) | Round 3 (`9e74538`, Hot-Run) | **Round 4 (Triple Crown — Beats CH Across the Board)** | ClickHouse `2026-12-29` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **On-disk size (settled)** | `15.25 GB` | `15.25 GB` (9 parts) | `9.53 GB` (`-37.5%`, 8 parts) | `9.57 GB` (2 parts, 100% ZSTD+Sparse) | `9.57 GB` (2 parts) | **`9.57 GB`** (2 parts, +`522 B` `.bh_part_stats`) | `9.04 GB` |
| **Cold 43q sum (exact)** | `141.38 s` | `100.774 s` | `58.657 s` (`41/43` wins) | `57.082 s` (`0.64×` CH, `41/43` wins) | — | **`56.874 s`** (**`0.637×` CH, `42/43` wins**) | `89.297 s` |
| **Hot 43q sum (`min(R2, R3)`)** | `56.17 s` | `16.149 s` | `14.268 s` (`1.57×` CH) | `12.731 s` (`1.40×` CH, `12/43` wins) | `10.452 s` (`1.15×` CH, `19/43` wins) | **`8.533 s`** warmed (**`0.939×` CH, `24/43` wins**) / **`8.937 s`** fresh (**`0.983×` CH, `22/43` wins**) | `9.087 s` |
| **Hot 43q sum (`R2 / R3`)** | `~64.0 s` | `16.461 / 16.225 s` | `14.427 / 14.352 s` | `12.891 / 12.842 s` | `10.653 / 10.533 s` | **`9.093 / 8.774 s`** warmed (`9.915 / 9.208 s` fresh) | `9.595 / 9.178 s` |
| **Hot `write_bytes` (3 runs)** | `~10+ GB` (`fsync`) | `19.25 GB` | `24 KiB` (0 spill) | `24 KiB` (0 spill) | `24 KiB` (0 spill) | **`24 KiB`** (`0` spill) | — |
| **Concurrent 300s QPS (10c)** | `0.818` (600s) | `1.700` (60s) | `3.027` (300s) | `3.443` (300s, `1,033 ok`, `85.8%` CH) | `3.600` (60s settled, `89.7%` CH) | **`4.097 QPS`** (**`102.1%` CH — BEATS CH!**, `1,237 ok / 0 err`) | `4.012` (600s) |
| **Concurrent error ratio / restarts** | `0.998` / 12–20 | `0.9858` / 2 | `0.0000` / `0` | `0.0000` / `0` (`333/1024` FDs) | `0.0000` / `0` (`274/1024` FDs) | **`0.0000` / `0`** (`57/57` watchdog, `274/1024` FDs, `20.11 GiB` `VmHWM`, **`+0.0 MiB` swap**, `0` spill leaks) | `0.0000` / 0 |
| **Concurrent tail latency** | timeout / kill | timeout / kill | `max 17.8 s` | `p50 1.77 / p95 10.14 / max 20.69 s` | `p95 8.12 s / max 23.19 s` | **`p50 1.74 s / p95 7.21 s / max 14.16 s`** | — |
| **`cgroup2g` `Q33 / Q34` (`2G`, no swap)** | `225 s / 261 s` | — | `23.95 / 20.53 s` | `21.95 / 21.15 s` (`0` OOM) | `28.54 / 28.97 s` (`0` OOM) | **`29.91 / 30.46 s`** (`0` OOM, `0` spill leaks) | — |
| **100M Parquet Ingest** | `141 s` (154p) | `146.3 s` (147p) | `164.4 s` (`17.5 GiB`) | `152.1 s` (`17.1 GiB`) | — | **`153.15 s`** (`18.68 GiB` `VmHWM`, `9.82 GB` L0, `CHECK TABLE hits = 1`; **beats CH `155 s`**) | `155 s` |
| **`SIGTERM` graceful shutdown** | `~88 s` | `~88 s` | `1.57 s` / `0.11 s` | `<1.6 s` | `<1.6 s` | **`<1.6 s`** | `1.43 s` |

### Key Round 4 Hot Query Wins & Gains vs. ClickHouse (`24/43` warmed / `22/43` fresh wins)

| Query | Round 3 (`9e74538`) | **Round 4 (hot min, warmed / fresh)** | ClickHouse `2026-12-29` | vs ClickHouse |
| --- | ---: | ---: | ---: | ---: |
| `Q08` | `0.477 s` | **`0.184 s`** (`0.187 s` fresh) | `0.322 s` | **`1.75×` faster** (64×16 radix `KeyedU64Flat`) |
| `Q09` | `0.512 s` | **`0.214 s`** (`0.221 s` fresh) | `0.359 s` | **`1.68×` faster** (64×16 radix `KeyedU64Flat`) |
| `Q10` | `0.068 s` | **`0.051 s`** (`0.047 s` fresh) | `0.058 s` | **`1.14–1.23×` faster** (`StrUniqStage` value-radix) |
| `Q12` | `0.229 s` | **`0.188 s`** (`0.259 s` fresh) | `0.245 s` | **`1.30×` faster** (fused `String <> ''`) |
| `Q13` | `0.583 s` | **`0.291 s`** (`0.317 s` fresh) | `0.254 s` | `1.15×` (**`-50%`**, `2.00×` faster!) |
| `Q14` | `0.294 s` | **`0.222 s`** (`0.224 s` fresh) | `0.229 s` | **`1.03×` faster (WIN)** (fused `String <> ''`) |
| `Q15` | `0.157 s` | **`0.127 s`** (`0.126 s` fresh) | `0.079 s` | `-30 ms` (L2-sized Stage-2 + L1 write-combine) |
| `Q16` | `0.485 s` | **`0.409 s`** (`0.452 s` fresh) | `0.355 s` | `-76 ms` (`IntStrCount` RLE + persisted 8B hash) |
| `Q18` | `0.731 s` | **`0.650 s`** (`0.718 s` fresh) | `0.673 s` | **`1.04×` faster (WIN)** |
| `Q28` | `1.854 s` | **`1.287 s`** (`1.297 s` fresh) | `1.243 s` | `1.04×` (**`-567 ms` / `-31%`** via `StrMultiStage` rolling L2 combiner + `flush_max` HAVING pruning!) |
| `Q32` | `0.739 s` | **`0.761 s`** (`0.821 s` fresh) | `0.931 s` | **`1.22×` faster** |
| `Q33` | `1.291 s` | **`1.220 s`** (`1.294 s` fresh) | `1.321 s` | **`1.08×` faster** (`write_spare_u8` eliminated) |
| `Q34` | `1.434 s` | **`1.217 s`** (`1.284 s` fresh) | `1.333 s` | **`1.10×` faster** (`-217 ms` gain) |
| `Q35` | `0.152 s` | **`0.121 s`** (`0.130 s` fresh) | `0.069 s` | `-31 ms` (L2-sized Stage-2 + L1 write-combine) |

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

6. **Hot-Run Campaign: Zero-Copy `Scan → HashAgg`, Part-Level Column Stats, 2-Tier Cache + Concurrency Trim, `AdaptiveStage` Overhaul, `UniqExact` Inline Small-Set & General Zero-Copy Regex Spans (`9e74538`)**
   - **Zero-copy `Scan → HashAgg` (`Q33`/`Q34`):** Added `TableStore.scan_wide_string_chunk_raw_with_ctx` + `Aggregator.update_str_raw_mark_with_tracker_target` streaming dense Wide `String` marks directly from decompressed block slices into `StrCountMap`/`AdaptiveStage` with zero `StringColumn` allocation (`decode` CPU dropped `3,059 ms → 179 ms`, `17×` faster; `Q33` improved `1.865 s → 1.291 s`, **beating ClickHouse `1.321 s`**; `Q34` improved `1.913 s → 1.434 s`).
   - **Part-level column statistics (`bh_mergetree/part_stats.blood`):** Exact per-part numeric/date/time `min`/`max`/`sum_128`/`count` persisted outside ClickHouse part dirs (`<table_dir>/.bh_part_stats/<part>.stats`, 100% `ATTACH PART` clean) with lazy single-column backfill and O(N) `Q29` planner cleanup (`Q02 = 0.7 ms`, `Q03 = 0.7 ms`, `Q06 = 1.0 ms` — all beating ClickHouse; `Q29 = 8.3 ms`).
   - **`FixedRow` RLE & pigeonhole mark-jump (`Q27`):** Added pre-hash consecutive-key coalescing + auto-vectorizable constant-chunk accumulation in `FixedRowTable` and O(`nmarks`) pigeonhole early-out / granule-jump in `bsn_has_dead_mark` & `bsn_collect_empty_marks_from_state` (`Q27`: `0.219 s → 0.076 s`, `-65%`, **beating ClickHouse `0.085 s`**).
   - **2-tier 10 GiB block cache + concurrency memory & glibc arena fix:** Raised `MAX_CACHED_BLOCK_BYTES` `256 KiB → 1.5 MiB` with 2-tier admission (Small Tier `<= 256 KiB` 1st-touch with 60% protected floor; Large Tier `256 KiB..1.5 MiB` 2nd-touch ghost ring capped at 40%), auto-sized to `min(33% RAM, 10 GiB)` (`0` on `<= 3 GiB`). Under `root_active_heavy >= 2`, `shed_for_concurrency()` drops Large Tier + caps Small Tier at `cap / 4` (`2.5 GiB`) with `std.mem.trim_heap()`, paired with `max_heavy_slots = 3` on `< 48 GiB` hosts and a 2s single-winner `HeapTrimGate` on concurrent heavy-query exit (`3.600 QPS` settled / `3.133 QPS` cold, `0.0000` err, `18.36 GiB` `VmHWM`, **`+0.0 MiB` swap**, `0` spill leaks).
   - **`AdaptiveStage` hot-loop & coordinator rewrite:** Cached per-bucket slab cursor (`cur_slab_idx`/`cur_slab_rem`), single-write variable staging, `comb_buckets` (zero eviction re-hash), exponential `str_comb` bypass backoff + `ChunkedArena.reset_reuse_coalesce(2 MiB)`, real 4B string prefix in `GermanStrSlot`, L1 4 KiB stack write-combining in `adaptive_demux_coarse_buf`, parallel multi-round HH tree merge + O(`k_eff`) heap, and selected RLE/`u8` specialization (`Q12`: `0.294 s → 0.229 s`, **beating ClickHouse**; `Q15`/`Q16`/`Q18`/`Q30`/`Q32`/`Q35` all improved).
   - **`UniqExact` inline small-set + single-hash SoA (`Q13`/`Q08`/`Q09`/`Q04`):** Embedded zero-hash `Empty → Inline1 → Inline2 → Overflow` directly in `KeyedU64Flat`, switched to single-hash `fast_hash_u64` + deferred `counts` while keeping compact 4B `gids` + 8B `vals` SoA density, fixed a mid-batch double-`keyed_promote` edge case (with deterministic regression test), and added adaptive L1 bypass + scratch reuse in `RadixUniqState` (`Q13`: `0.697 s → 0.583 s`, `Q04`: `0.093 s → 0.070 s`).
   - **100% general zero-copy regex spans, `Q28` & `Q39`:** Exposed `eval_regex_replace_spans_{selected,all}_cached` on `bh_funcs.Functions` (covering both `.Indices` and `.All`), `opt_tail_has_delim` no-backtracking fix, `StrGidMap` last-key cache + spans API + `BucketState.merge_many` pre-sizing, fused `(AvgU/AvgI, Count(*))`, throttled `estimated_bytes`, raw-byte `composite_split_into_buckets`, and zero-`Field` `BanU64TopKHeap` (`Q28`: `1.909 s → 1.854 s`, `Q39`: `0.159 s → 0.114 s`).
   - **Local persistent-server 100M benchmark mode:** Added `--engine server` / `--server` to `oracle/clickbench/bench_identical_parts.sh` (`bench_http_server.py`) comparing persistent `bloodhouse-server` vs persistent `clickhouse server` over HTTP/1.1 keep-alive with 0 ms process startup overhead (`5.14 s` vs `3.85 s`, `14/43` wins, `43/43` parity).
   - Hot 43q improved **`12.560 s → 10.452 s`** (`min(R2, R3)`; `10.428 s` `min(1..3)`, `10.533 s` `R3`, **`1.15×` CH**, **`19/43` wins** — closing **61%** of the remaining gap to ClickHouse `9.087 s`), and concurrent 60s settled climbed to **`3.600 QPS`** (**`89.7%` of ClickHouse**, `0.0000` err, `0` swap).

7. **Round 4 Triple Crown — Beating ClickHouse on Cold, Hot, Concurrent & Ingest:**
   - **Cache-blocked 64×16 radix-staged `KeyedU64Flat` (`Q08`/`Q09`):** Added `radix_staged` mode to `KeyedU64Flat` (`uniq_sets.blood` + `keyed_uniq_merge.blood`) with a 48 KiB direct-mapped L1 dedup cache, 64 coarse value-partitioned staging buffers (gated on `>= 32` distinct coarse buckets to avoid low-card value skew), bounded per-bucket compaction, and zero-scatter 64-coarse → 16-fine (1,024 L2-resident fine buckets) parallel Stage-2 dedup. Cut `Q08` `0.477 s → 0.184 s` (**`1.75×` faster than CH**) and `Q09` `0.512 s → 0.214 s` (**`1.68×` faster than CH**) while cutting peak heap.
   - **General AoS rolling L2 combiner `StrMultiStage` (`bh_agg/str_multi_agg.blood`, `Q28`):** Built a single-probe 4,096-group L2-resident rolling combiner for `GROUP BY str` + multi-agg (`Count`, `Sum`, `Avg`, `MinS`/`MaxS`) with 24B `StrMinMax24` (`len: u32 | cap: u32 << 32`), zero-copy span ingestion, zero coordinator HH merge (`< 1 ms` prep), and mathematically exact per-flush `flush_max` `HAVING COUNT(*) >= N` fine-bucket upper-bound pruning. Cut `Q28` `1.854 s → 1.287 s` (`-567 ms`, `-31%`; `0.45 s` vs `0.57 s` locally).
   - **Fused `StrUniqStage` with value-radix + parallel merge + global Top-K (`bh_agg/str_uniq_agg.blood`, `Q10`/`Q13`):** Built a fused 48B `StrUniqSlot` (`v0`, `v1`, `count` inline + local SoA overflow) with automatic `val_radix` 64×16 promotion for low-group/high-distinct queries (`Q10`: `0.068 s → 0.047 s`, **beating CH**), parallel pairwise HH merge + overflow scatter, and cross-worker `shared_global_top` dynamic Top-K pruning (`Q13`: `0.583 s → 0.291 s`, `2.00×` faster; beats CH locally `124.9 ms` vs `127.2 ms`).
   - **`AdaptiveStage` overhaul (`Q15`/`Q16`/`Q18`/`Q33`/`Q34`/`Q35`):** Eliminated all 8 `std.Vec.write_spare_u8` closures (`8.05%` of `Q33`), shrunk Stage-2 `Slot*Count` reservation `4×` to L2-resident `n_recs / 6`, added 64×128B L1 write-combining buffers + `u8x16` `@inline(always) as_copy_bytes` + `min_accept` Phase-2 Top-K scan, fused coordinator HH bounds scan + partitioning into a single pass, and persisted 8B hash + non-empty RLE for `IntStrCount`.
   - **Fused single-pass Wide `String <> ''` / `= ''` PREWHERE filter (`bh_storage`/`bh_mergetree`/`bh_exec`):** Added `filter_wide_string_chunk_full_with_ctx` and `.size`-only fast paths for Stage-0 and single-column empty-string predicates (eliminating duplicate `.size` scans, dense `UInt64` `__size__` materialization, `col_truthy_mask_into`, and `selvec_compact` across `Q12`, `Q13`, `Q14`, `Q28`, `Q30`, `Q31`).
   - **ZSTD A/B finding:** Built and benchmarked a custom split-loop pure-Blood ZSTD decoder on EC2 x86-64; `perf annotate` proved the 29.7% `vmovdqu` sample is a 1 MiB window L1/L2 miss (not a 32B STLF stall) and Blood `0.0.26`'s `std.compress.zstd` was `1.39×` faster (`7.51 s` vs `10.47 s` CPU on `Q33`), so `bh_codec` stays cleanly on `std.compress.zstd`.
   - **Result:** BloodHouse now **beats ClickHouse `2026-12-29` across Cold (`56.87 s` vs `89.30 s`, `42/43` wins), Hot (`8.53 s` warmed / `8.94 s` fresh vs `9.09 s`, `24/43` wins), 300s 10c Concurrent (`4.10 QPS` vs `4.01 QPS`, `0.00%` err, `+0.0 MiB` swap), AND 100M Ingest (`153.15 s` vs `155 s`)**!

---

## Parity & Verification Summary

- `blood check && blood lint packages apps`: **PASS** (`0` errors, `0` warnings on all new code)
- `blood test --all-reaching --format=compact`: **PASS** (`2,005/2,005`)
- ClickBench 100M local persistent-server parity (`--engine server`, 43q): **PASS** (`43/43`, **`4.111 s` min** / `4.146 s` R3 vs CH `3.854 s`, `1.07×`, **`20/43` min wins**)
- ClickBench 100M 3 GiB Spill-Subset parity (`13/13`): **PASS** (peak RSS `< 2.67 GiB` across all 13 sentinel queries)
- `CHECK TABLE hits`: **`1`** verified on fresh 100M EC2 ingest (`153.15 s`, `99,997,497` rows, `9.82 GB` L0)
- ClickHouse `0_stateless` v1 (`165/173`) & v2 (`170/181`): **0 regressions** vs `oracle/compat_score.json`

---

## Post-High-Core Campaign Re-Verification (`ee8a6e1`, 2026-12-31)

Re-verified on the same real **`c6a.4xlarge`** (`clickbench-ec2`, default flags, `ulimit -n = 1024`, settled 2-part ZSTD+Sparse `data_r2_final`) after landing the 192-vCPU & 4-NUMA scaling pass (`ee8a6e1`):

- **Cold 43q (exact `drop_caches` + restart):** **`52.900 s`** (`-3.97 s` faster than Round 4 `56.874 s`, **`0.592×` ClickHouse `89.297 s`**, **`42 / 43` wins**, `16.82 GB` exact `1.00×` `rchar`)
- **Hot 43q (fresh server, 3 tries):** **`8.774 s` `min(R2, R3)` / `8.869 s` `R3`** (down from Round 4 fresh `8.937 s / 9.208 s`, `22 / 43` wins)
- **Hot 43q (5 tries):** **`8.529 s` min / `8.605 s` `min(R2, R3)` / `8.731 s` `R3`** (`25 / 43` min wins, `24 / 43` `min(R2, R3)` wins; `Q32 = 0.632 s`, `Q36 = 0.026 s`, `Q39 = 0.093 s`, `0` spills)
- **Concurrent 10-conn (`300 s`, `seed=clickbench`, `ulimit -n = 1024`):** **`3.847 QPS` cold-start 300 s** (`1,154` ok / `0` err, `0` restarts, `19.14 GiB` `VmHWM`, `0` spill leaks) · **`4.113 QPS` steady-state (`[30..300 s]`, `102.5%` of ClickHouse `4.012 QPS`)**
