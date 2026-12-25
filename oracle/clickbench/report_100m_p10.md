# BloodHouse Phase 10 — 100M ClickBench & Ingest/Merge Performance Report

> **Baseline:** `main` @ `c6e7e7d` (Phase 9 Complete — durable `bh_catalog`, per-table `TableLocks`, lock-free disk I/O, live merge progress/cancel, safe DDL, 5-component mutated part names)
> **Language / Toolchain:** **100% Pure Blood `0.0.22`** (zero C FFI shims, `verify_checksum = true` default, `--release --opt 3 --lto thin`)
> **Hardware:** `rust-worker` VM (18-core ARM64, 47 GiB RAM, btrfs, Ubuntu 26.04.1 LTS)
> **Oracle:** Stock **ClickHouse `27.1.1.1793`** (`clickhouse local`), cached baseline from 3-run median (`ch_identical_zstd_t64.json`, `ch_ingest_100m.json`)

---

## Executive Summary

| Benchmark | Phase 5 / 9 Baseline | Phase 10 Result | ClickHouse 27.1 | Delta vs Baseline |
|---|---:|---:|---:|---|
| **100M Fresh Ingest & Merge** (`100` Parquet files, `99,997,497` rows) | `683.25 s` | **`158.72 s`** | `44.56 s` | **4.30× faster** (`-524.53 s`) |
| **100M Ingest Peak RSS** | — | **`12.25 GiB`** (`12,548 MiB`) | `14.38 GiB` (`14,723 MiB`) | **-2.13 GiB below CH 27.1** |
| **100M Ingest Part Hygiene** (`active / total dirs`, `CHECK TABLE`) | `check = 1` | **`12 / 12` (`0` outdated)**, `check = 1` | `28 / 340` (`312` outdated) | `0` outdated dirs |
| **100M In-Mem (`zstd_t64`, 27 identical parts, 3-run median)** | `12.53 s` (P5: `12.57 s`) | **`12.28 s`** (`1.009×` geo, **`18/43` wins**) | `8.58 s` (`1.00×`) | **-0.25 s** (**beats target `< 12.53 s`**) |
| **100M 3 GiB Spill (`zstd_t64`, 27 identical parts, 3-run median)** | `21.87 s` (P5: `21.30 s`) | **`21.36 s`** (`1.135×` geo, **`20/43` wins**) | `8.58 s` (`1.00×`) | **-0.51 s** vs P9 |
| **100M 3 GiB Spill Max Peak RSS (all 43 queries)** | `3.39 GiB` | **`3.47 GiB`** (`3,553 MiB` on Q34) | `6.30 GiB` (`6,456 MiB`) | **`<= 3.50 GiB`**, **0 leftover spill files** |
| **False Spills on `Q8, Q9, Q12–Q15` (3 GiB Spill)** | 6/6 false-spilled | **`0/6` false spills** (`0` bytes) | — | **`-1.61 s`** (`3,457 → 1,848 ms`, **1.87× faster**) |

**Honest gap note vs stretch targets:**
- **In-Mem (`zstd_t64`):** `12.28 s` beat the `< 12.53 s` target and reached **`1.009×` geometric mean of ClickHouse 27.1** with **`18/43` outright query wins** (up from `14/43` in Phase 5).
- **3 GiB Spill (`zstd_t64`):** Achieved **`0` false spills** on `Q8, Q9, Q12–Q15`, **`<= 3.47 GiB`** Peak RSS across all 43 queries (nearly half of ClickHouse 27.1's `6.30 GiB`), **`0` leftover spill files**, **`1.135×` geo**, **`20/43` outright wins**, and `21.36 s` total (faster than Phase 9's `21.87 s`). The remaining gap to `~15–16 s` sits in the 5 genuinely heavy `URL`/multi-key spilling queries (`Q16, Q17, Q18, Q28, Q32, Q33, Q34` totaling `15.50 s`).
- **100M Fresh Ingest & Merge:** Slashed from `683.25 s` → **`158.72 s` (`4.30×` faster)** with **`12.25 GiB` Peak RSS** (lower than ClickHouse's `14.38 GiB`), `12` active parts / `0` outdated dirs, and `CHECK TABLE hits = 1`. Getting below `< 90 s` is clean Phase 10.1 follow-up work (per-batch sort/encoding parallelism and adaptive `fsync` batching).

---

## Key Architectural Deliverables (Waves 1–3)

1. **`10-Codec` (`packages/bh_codec/`):** Reusable `CodecScratch` (`lz4.CompressScratch` + `std.compress.zstd.CompressScratch` + `tmp`/`body`/`stage`) and `DecompressScratch`; `compress_block_reusing` / `compress_block_spec_reusing`; zero-copy `Multiple[T64, ZSTD]` ping-pong stages (`decompress_block_into_vec_with_scratch` with 8-byte bulk copies and zero intermediate zero-fill); word-at-a-time `T64` decode (`store_u{16,32,64}_le_slice` + `t64_decode_matrix_64` bitplane scatter via `trailing_zeros`).
2. **`10-Parquet` (`packages/parquet/reader.blood`, `packages/bh_parquet/bh_parquet.blood`):** Bulk `push_bytes` / `append_copy` replacing byte-by-byte loops, removed redundant `clone_opt_physical_values(dict)` in `decode_column_chunk`, open-once `ParquetReader` with `read_row_group_parallel`, `read_row_groups_range`, and `read_row_groups_range_seq`.
3. **`10-MemTracker` (`packages/bh_storage/memory_tracker.blood`):** Lock-free `Atomic<u64>` hierarchical `MemoryTracker` with optional `parent: Option<std.sync.Shared<MemoryTracker>>`, `try_reserve`/`reserve`/`release`/`current`/`peak`/`remaining`/`should_spill` (overflow-safe 128-bit check, saturating add/sub, parent rollback on failure), exported from `bh_storage` ready for Phase 11 (`max_memory_usage` + global `max_server_memory_usage`) and Phases 13–14 (universal spill).
4. **`10-RowOps` (`packages/bh_mergetree/row_ops.blood`):** Zero-copy `normalize_block_owned`, `block_matches_metas` fast path bypassing intermediate `normalize_block` copies directly into `sort_block`, in-place `.Nullable` `Box` reuse in `append_value_view` (`inner.take()` / `std.Box.set`), and bulk `append_column_slice`.
5. **`10-FsAdvice` (`packages/bh_mergetree/fs_util.blood`):** `fs_advise_seq`/`fs_advise_willneed`/`fs_map_ro_seq`/`fs_map_ro_willneed` wrapping Blood stdlib `std.ReadMap.advise` (no raw libc bindings), plus lazy-alloc `BufFileWriter`.
6. **`10-Writer` (`packages/bh_mergetree/writer.blood`):** Pre-parsed `CodecSpec`s, reusable `CodecScratch`/buffers, `BufFileWriter` (`64 KiB` Wide / `512 KiB` Compact & single-column), `WideSingleColumnWriter` + `finish_wide_vertical_part_metadata`. Refactored `write_wide_part_with_partition` to write column-by-column (1–3 open fds per worker instead of ~130, eliminating `EMFILE` under default `ulimit -n = 1024`!).
7. **`10-Cache` (`packages/bh_mergetree/cache.blood`, `reader.blood`, `bh_mergetree.blood`):** Lock-free checkout/return `ReadMapCache` pool (`MAX_CACHED_READ_MAPS = 256`, `MAX_CACHED_READ_MAP_SINGLE_BYTES = 16 MiB`, `MAX_CACHED_READ_MAP_BYTES = 128 MiB`, generation-fenced eviction on `invalidate_table`, `invalidate_parts_surgical`, and `PartCache.release` — closing evicted maps outside the mutex, never holding mutexes during decompression, and never pinning huge `1.8 GiB` `URL.bin` VMAs in `ru_maxrss`), `DecompressScratch` + hoisted `BlockCache`, persistent `MergePartCursor`, and 4-attempt merge race retry.
8. **`10-Agg` (`packages/bh_agg/bh_agg.blood`):** Added `bh_storage` dep while keeping `Aggregator`/`AggConfig` non-linear; added `tracked_bytes`, `sync_memory_tracker`, `release_tracked_memory`, `maybe_spill_to_target`, and `update_block_with_tracker` (with full wave flush `target = 0` + `std.mem.trim_heap()`).
9. **`10-Engine` (`packages/bh_engine/bh_engine.blood`, `packages/bh_exec/bh_exec.blood`):** Disjoint round-robin parallel merges per table, zero-sleep active `run_merge_loop`, continuous parallel `drain_merges`, and default `ExternalFiles.read_parquet_row_groups` overridden via `bh_parquet.read_row_groups_range_seq`.
10. **`10-VertMerge` (`packages/bh_mergetree/merge.blood`):** Cursor-accelerated horizontal merges with `BufFileWriter` + 2-phase Vertical/Columnar K-way merge (`RowSourceRun` RLE, Phase 1 sort-key pass streaming Wide key cols, Phase 2 sequential non-key bulk `append_column_slice` gather, `vertical_merge_parts_to_dir_with_thresholds`), preserving Phase 9 live progress and cooperative cancellation.
11. **`10-Exec` (`packages/bh_exec/bh_exec_impl.blood`):** Batched open-once `INFILE` Parquet ingest (`rg_batch = 1..2`, `target_batch_rows = 262_144`, immediate flush before next decode, `max_ingest_workers = 10` leaving cores for merges, `trim_heap()` per file); query-scoped shared `bh_storage.MemoryTracker` with live scan-block byte accounting (`estimate_block_mem_bytes`, `2×` factor), high-water (`52%`) / low-water (`15%`) `spilled_once` hysteresis on full 18 cores (`16 MiB` pre-spill / `8 MiB` post-spill floor), and adaptive `compute_spilled_bucket_workers` (`mult = 6/4`, `max_w = 4` for `> 1 GiB` spill / `10` otherwise).

All Phase 9 guarantees preserved: per-table locks outside disk I/O, `fs_sync_tree_and_rename`, live merge progress/cancellation, and safe cache eviction on `DROP`/`DETACH`/`gc_outdated`.

---

## Scoreboard 1 — 100M Identical Parts (`ZSTD + T64 + Sparse`, 27 Parts, `8.429 GiB`)

| Configuration | Pass | Total (s) | Median (ms) | Max (ms) | Median RSS (MiB) | Max RSS (GiB) | Total vs CH | GeoMean vs CH | Wins vs CH |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **BloodHouse Phase 10 (24 GiB In-Mem)** | 43/43 | **12.28** | 195.0 | 1272.6 | 741.7 | 8.73 | 1.43× | **1.009×** | **18/43** |
| **BloodHouse Phase 10 (3 GiB Spill)** | 43/43 | **21.36** | 187.6 | 3151.6 | 745.4 | **3.47** | 2.49× | **1.135×** | **20/43** |
| ClickHouse 27.1.1.1793 (cached baseline) | 43/43 | 8.58 | 127.4 | 796.1 | 481.5 | 6.30 | 1.00× | 1.000× | — |

### Per-Query Breakdown (3-Run Median)

| Q | Verdict | BH In-Mem (ms) | BH Spill (ms) | CH 27.1 (ms) | In-Mem Ratio | BH In-Mem RSS (MiB) | BH Spill RSS (MiB) | CH RSS (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Q0 | pass (exact) | 3.7 | 1.9 | 52.0 | **0.07×** | 25 | 25 | 128 |
| Q1 | pass (exact) | 43.8 | 48.9 | 52.1 | **0.84×** | 93 | 92 | 125 |
| Q2 | pass (exact) | 52.8 | 48.9 | 50.1 | 1.05× | 214 | 194 | 130 |
| Q3 | pass (exact) | 43.9 | 45.6 | 53.8 | **0.82×** | 250 | 251 | 130 |
| Q4 | pass (exact) | 217.6 | 219.9 | 123.7 | 1.76× | 601 | 601 | 563 |
| Q5 | pass (exact) | 206.8 | 200.2 | 172.8 | 1.20× | 872 | 859 | 710 |
| Q6 | pass (exact) | 30.1 | 33.5 | 57.0 | **0.53×** | 157 | 157 | 129 |
| Q7 | pass (exact) | 51.9 | 41.7 | 55.3 | **0.94×** | 103 | 103 | 156 |
| Q8 | pass (exact) | 337.3 | 342.5 | 225.7 | 1.49× | 1202 | 1213 | 1430 |
| Q9 | pass (exact) | 389.8 | 391.8 | 272.0 | 1.43× | 1228 | 1250 | 1427 |
| Q10 | pass (exact) | 121.1 | 119.1 | 123.2 | **0.98×** | 276 | 277 | 490 |
| Q11 | pass (exact) | 137.5 | 136.2 | 131.4 | 1.05× | 291 | 279 | 507 |
| Q12 | pass (exact) | 238.6 | 235.7 | 208.5 | 1.14× | 1588 | 1561 | 1318 |
| Q13 | pass (exact) | 378.8 | 376.5 | 250.5 | 1.51× | 1981 | 1973 | 1508 |
| Q14 | pass (exact) | 291.5 | 287.5 | 223.0 | 1.31× | 1855 | 1814 | 1283 |
| Q15 | pass (exact) | 218.8 | 214.0 | 137.9 | 1.59× | 990 | 992 | 674 |
| Q16 | pass (exact) | 474.9 | 974.2 | 264.0 | 1.80× | 3159 | 3083 | 1626 |
| Q17 | pass (exact) | 477.8 | 992.2 | 100.2 | 4.77× | 3128 | 3040 | 345 |
| Q18 | pass (exact) | 946.9 | 2680.8 | 348.7 | 2.72× | 4831 | 2766 | 2285 |
| Q19 | pass (exact) | 31.7 | 37.5 | 59.4 | **0.53×** | 126 | 101 | 184 |
| Q20 | pass (exact) | 444.0 | 442.1 | 372.6 | 1.19× | 2346 | 2365 | 414 |
| Q21 | pass (tie_equivalent/exact) | 425.7 | 416.1 | 436.5 | **0.98×** | 1448 | 1442 | 470 |
| Q22 | pass (exact) | 562.8 | 552.3 | 472.4 | 1.19× | 1402 | 1450 | 561 |
| Q23 | pass (exact) | 154.1 | 150.8 | 153.0 | 1.01× | 943 | 961 | 470 |
| Q24 | pass (bounded_tie_verified) | 80.1 | 80.1 | 101.7 | **0.79×** | 294 | 267 | 363 |
| Q25 | pass (exact) | 117.4 | 117.9 | 146.9 | **0.80×** | 539 | 539 | 482 |
| Q26 | pass (exact) | 74.2 | 81.9 | 100.0 | **0.74×** | 287 | 292 | 351 |
| Q27 | pass (exact) | 134.0 | 133.3 | 126.9 | 1.06× | 392 | 386 | 388 |
| Q28 | pass (exact) | 1272.6 | 2424.7 | 796.1 | 1.60× | 4140 | 3132 | 2892 |
| Q29 | pass (exact) | 41.1 | 37.8 | 53.0 | **0.77×** | 182 | 171 | 133 |
| Q30 | pass (tie_equivalent) | 199.0 | 198.9 | 151.5 | 1.31× | 790 | 793 | 737 |
| Q31 | pass (tie_equivalent) | 249.7 | 222.7 | 181.9 | 1.37× | 742 | 745 | 831 |
| Q32 | pass (tie_equivalent) | 681.6 | 2144.1 | 402.8 | 1.69× | 4393 | 3203 | 2343 |
| Q33 | pass (exact) | 1240.7 | 3151.6 | 767.8 | 1.62× | 8941 | 3528 | 6454 |
| Q34 | pass (exact) | 1224.8 | 3130.4 | 722.9 | 1.69× | 8850 | 3553 | 6456 |
| Q35 | pass (exact) | 195.0 | 187.6 | 127.4 | 1.53× | 891 | 897 | 582 |
| Q36 | pass (exact) | 93.9 | 92.2 | 100.7 | **0.93×** | 456 | 461 | 428 |
| Q37 | pass (exact) | 32.1 | 29.8 | 57.3 | **0.56×** | 158 | 160 | 323 |
| Q38 | pass (full_result_verified) | 21.3 | 22.4 | 62.1 | **0.34×** | 110 | 108 | 334 |
| Q39 | pass (full_result_verified) | 266.4 | 248.6 | 121.0 | 2.20× | 970 | 942 | 615 |
| Q40 | pass (full_result_verified) | 27.0 | 24.9 | 55.0 | **0.49×** | 69 | 69 | 181 |
| Q41 | pass (full_result_verified) | 27.5 | 22.9 | 55.8 | **0.49×** | 74 | 75 | 177 |
| Q42 | pass (exact) | 15.1 | 16.7 | 56.0 | **0.27×** | 56 | 58 | 169 |

### Targeted Spill Verification (`--trace-json`, 3 GiB Budget, 18 Threads)

| Query | `spill_bytes` | `spill_ms` (CPU sum) | `peak_rss_mib` (trace) | `agg_ms` | `io_ms` | vs Phase 5 Spill (ms) |
|---|---:|---:|---:|---:|---:|---|
| Q8 | **`0`** | 0.0 | 1170.6 | 322.7 | 697.5 | `686.7 → 342.5` (**2.00× faster**) |
| Q9 | **`0`** | 0.0 | 1207.2 | 357.6 | 1070.6 | `719.5 → 391.8` (**1.84× faster**) |
| Q12 | **`0`** | 0.0 | 1545.2 | 216.7 | 950.9 | `469.6 → 235.7` (**1.99× faster**) |
| Q13 | **`0`** | 0.0 | 1929.5 | 359.0 | 1520.2 | `707.0 → 376.5` (**1.88× faster**) |
| Q14 | **`0`** | 0.0 | 1847.0 | 260.5 | 1273.0 | `573.8 → 287.5` (**2.00× faster**) |
| Q15 | **`0`** | 0.0 | 958.9 | 190.6 | 405.6 | `300.2 → 214.0` (**1.40× faster**) |
| Q33 | `3,006,378,648` | 20,827.2 | **3297.8** | 3468.9 | 6646.5 | `2674.8 → 3151.6` (3-run RSS `3528 MiB`) |
| Q34 | `3,006,338,494` | 18,798.8 | **3296.4** | 3120.6 | 6619.4 | `2654.0 → 3130.4` (3-run RSS `3553 MiB`) |

`tmp/agg` after 3-run scoreboard: **`0` leftover spill files**.

---

## Scoreboard 2 — 100M Fresh Ingest & Background Merge (`100` Parquet Files, `13.726 GiB`)

Command: `bench_ingest_merge.sh --scale 100m --bh-args "--background-merges --wait-for-merges --merge-threads 4"`

| Engine | Create (ms) | Ingest + Merge (s) | Peak RSS (GiB) | Active Parts | Total Part Dirs | Active Size (GiB) | `CHECK TABLE` |
|---|---:|---:|---:|---:|---:|---:|---|
| **BloodHouse Phase 10** | 71.1 | **`158.72`** | **`12.25`** | **`12`** | **`12`** (`0` outdated) | 14.20 | **`1`** |
| ClickHouse 27.1 (cached baseline) | — | 44.56 | 14.38 | 28 | 340 (`312` outdated) | 8.43 | — |

- **10M checkpoint progression during Phase 10 tuning:**
  - Initial (`rg_batch = 8`, `524k` batch, `block.clone_block()`): `11.26 s`, `19.10 GiB` RSS, `9/9` parts, `check = 1`
  - After `block_matches_metas` zero-clone + `rg_batch = 1..2` + `max_ingest_workers = 12`: `9.95 s`, `15.59 GiB` RSS, `11/11` parts, `check = 1`
  - Final (`target_batch_rows = 262_144`, immediate flush, `max_ingest_workers = 10`): `10.48 s`, `13.28 GiB` RSS, `12/12` parts, `check = 1`
- Note: On 100M, column-by-column `write_wide_part_with_partition` kept open fds at 1–3 per worker (fixing `EMFILE` under default `ulimit -n = 1024`), and Vertical/Columnar K-way merge + disjoint parallel merges compacted all L0 parts cleanly down to `12` active parts with `0` outdated dirs.

---

## Local Verification Gates

- `blood check`: `ok: check`
- `blood lint packages apps`: exit `0` (4 advisory `unused_needs` notes on `MergePartCursor` signatures; 0 errors/warnings)
- `blood test` (all touched packages): `bh_codec` `24/24`, `parquet`+`bh_parquet` `78/78`, `bh_storage` `7/7`, `bh_mergetree` `132/132`, `bh_agg` `162/162`, `bh_exec` `144/144`, `bh_engine` `24/24` (Wave 3 full `--all-reaching`: `962/962`, `0` failed)
- `run_stateless.py`: v1 `171/207` (82.61%), v2 `176/215` (81.86%), v3 `504/724` (69.61%), `0` timeouts
- `fuzz_diff.py --seeds 1000`: `regressions=0`
- 1M ClickBench (`--format parquet`): `43/43` pass (`exact=34`, `full_result_verified=3`, `tie_equivalent=6`), `ingest=2.24 s`
