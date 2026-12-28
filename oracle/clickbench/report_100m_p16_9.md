# BloodHouse Phase 16.9 — High-Cardinality Aggregation, `ChunkedArena`, `uniqExact` & Spill Engine Performance Report

> **Charter:** [docs/phase16_9_agg_hash_uniq_spill_perf_plan.md](../../docs/phase16_9_agg_hash_uniq_spill_perf_plan.md)
> **Language / Toolchain:** **100% Pure Blood `0.0.25`** (`--release --opt 3 --lto thin`, zero PGO, `verify_checksum = true` default)
> **Hardware:** `rust-worker` (18-core ARM64, 47 GiB RAM, Ubuntu 26.04)
> **Oracle:** Stock **ClickHouse `27.1.1.1793`** (`clickhouse local`), cached 3-run median (`ch_identical_zstd_t64.json` = `8.58 s` In-Mem, `ch_spill_combined.json` = `10.05 s` 3 GiB Spill @ `2.89 GiB` RSS, `ch_identical_lz4.json` = `5.74 s` In-Mem)

---

## Executive Summary & Outcome Gate Scorecard

Every Phase 16.9 outcome gate passed with standard `--release --opt 3 --lto thin` (zero PGO):

| Gate | Phase 16.8 Baseline | **Phase 16.9** | Target | ClickHouse `27.1` | Status |
|---|---:|---:|---:|---:|---|
| **100M `zstd_t64` In-Mem** (27 parts, 3-run median) | `10.52 s` (`25/43` wins) | **`8.86 s`** (`0.784×` geo, **`29/43`** wins; `8.26 s` cold) | `≤ 9.0 s`, `22+/43` | `8.58 s` (`6.30 GiB`) | **PASS** |
| **100M `lz4` In-Mem** (1 part, 3-run median) | `9.03 s` (`18/43` wins) | **`6.86 s`** (**`-24.1%`**, `0.885×` geo, **`24/43`** wins) | `≤ 7.0 s` | `5.74 s` (`6.05 GiB`) | **PASS** |
| **100M `zstd_t64` 3 GiB Spill** (43/43, 3-run median) | `19.69 s` charter (`12.56 s` 13q) | **`11.31 s`** (`0.856×` geo, **`27/43`** wins vs CH Spill) | `≤ 13.0 s` | `10.05 s` (`2.89 GiB` capped) / `8.58 s` uncapped | **PASS** |
| **3 GiB Spill Max Peak RSS** (43/43) | `3.04 GiB` | **`2.95 GiB`** (`3,018 MiB`) | `≤ 3.2 GiB` | `2.89 GiB` (3 GiB cap) / `6.30 GiB` (uncapped) | **PASS** |
| **False Spills / Leaked Spill Files** | `0` / `0` | **`0` / `0`** | `0` / `0` | — | **PASS** |

> **ClickHouse `27.1` 3 GiB Spill Baseline (`oracle/clickbench/identical_parts_zstd_t64/ch_spill_combined.json`):** Measured over 3 hot runs (`10.11 s`, `10.17 s`, `10.04 s` → **`10.05 s`** median / `10.11 s` mean, `2.89 GiB` max RSS) on the exact same 27 `ZSTD+T64+Sparse` parts with ClickHouse's documented 3 GiB cap (`--max_memory_usage=3221225472 --max_bytes_before_external_group_by=1610612736 --max_bytes_before_external_sort=1610612736`). Key spilling queries: `Q16` `248.7 ms`, `Q18` `633.8 ms`, `Q28` `1,015.7 ms` (BH `980.6 ms`, `0.97×`), `Q32` `761.4 ms` (BH `892.3 ms`, `1.17×`), `Q33` `1,268.1 ms` (BH `1,660.3 ms`, `1.31×`), `Q34` `1,263.9 ms` (BH `1,490.9 ms`, `1.18×`).

---

## Architectural Changes Delivered

### 1. High-Cardinality Hash Core, Bucketing, AoS & Composite Keys (`bh_hash`, `bh_agg`, `bh_funcs`, `bh_exec`)
- **Single-wide-multiply integer hashing (`packages/bh_hash/bh_hash.blood`):** Simplified `fast_hash_u64` from 2 dependent wide-muls to a single folded `std.u64.mul_wide` (`w.lo ^ w.hi`), cut `fast_hash_u64_pair` to 2 parallel wide-muls, added 3-mul `fast_hash_u64_quad` (replacing 8-mul `key_hash_fixed256`), and added exact bit-identical zero-alloc `fast_hash_packed8/16/24` (eliminating `[u8; 16]` byte-unpacking on short-string rehashes and merges).
- **50% linear-probed load factors & wrapping hot loops (`packages/bh_agg/{tables,aos_tables,string_tables,uniq_sets,radix_scatter}.blood`):** Lowered all linear-probed hash tables across all capacities from `70%–75%` to `50%` (keeping 16-way SIMD SwissTable at `75%`) and applied `@overflow(wrap)` across hot hash, probe, bucket, merge, and scatter loops.
- **Compact `u16` bucketing, fused single-pass two-level paths & 256-bucket seeding (`packages/bh_agg/{tables,bh_agg,aos_tables,string_tables,radix_scatter}.blood`):** Replaced `Vec<Vec<u64>>` row-index lists with flat-packed `u16` `BucketScratch` (`65,536`-row slices), fused string hashing + bucket counting into one pass, added fused single-pass two-level AoS (`SlotI64Count`/`SlotU64Count`/`IntStrCountMap`) and scatter (`FixedRow`/`IntStrCount`) loops with inlined linear-probe fast paths (using L2-adaptive 2-pass `BucketScratch` for `>131k`-group `StrCountMap` tables), and seeded initial 256-bucket capacities from single-level cardinality without re-hashing cached hashes.
- **`IntStrCountMap`, scatter merges & direct AoS finalization (`packages/bh_agg/{string_tables,aos_tables,radix_scatter,bh_agg}.blood`):** Fixed `IntStrCountMap.reserve_merge` (`reserve_merge_exact`) and `merge_from` pre-sizing, added compact 16 B `m0_9` (`val = (hi << 56) | count` for `hi <= 255`, cutting Q18 empty-string slot footprint in half), preserved string scatter hashes + right-sized mode-aware scatter merge estimates, switched AoS `BucketState.merge_many` to largest-worker-first, and rewrote `aos_finalize` to emit output `Block`s directly without `aos_to_bucket` round-trips, dummy `seen` vectors, or key re-hashing.
- **Hoisted composite-key codec, compact metadata & parallel promotion (`packages/bh_agg/{tables,columns,bh_agg}.blood`, `packages/bh_exec/bh_exec_agg_node.blood`):** Hoisted column-type dispatch outside composite encode/decode loops (eliminating per-row `ColumnData` value moves and Tier-1 `tmp: Vec<u8>` heap allocs), eliminated non-nullable null-flag bytes, compacted `KeyTable.Composite` to 16 B `CompEntry` + `dir32`/`dir64`, eliminated double-encoding in two-level mode via pre-encoded `BucketScratch` buffers, parallelized `convert_to_two_level()`, and promoted high-cardinality single-level multi-worker merges (`>= 131,072` worker groups) to 256-bucket parallel merge (`Q39`: `274.1 → 80.9 ms` zstd, `262.0 → 67.1 ms` lz4).
- **Zero-alloc scalar registry lookup & 65k computed-key chunking (`packages/bh_funcs/{registry,bh_funcs_impl}.blood`, `packages/bh_exec/bh_exec_agg_node.blood`):** Eliminated per-chunk `registry_entries()` 270-entry `Vec`/string rebuilds on scalar dispatch (`@budget(max_heap_allocs: 0)` verified) and stopped slicing 65,536-row scan chunks into `16 × 4,096` `Block.slice_rows` copies for computed `GROUP BY` expressions (`Q18` allocs `-90%`, heap `-58%`).

### 2. `ChunkedArena`, `StringHashMap` & `StrGidMap` (`packages/bh_agg/{arena,string_tables,tables,states}.blood`)
- **`ChunkedArena` (`packages/bh_agg/arena.blood`):** Zero-realloc paged slab arena (`4 KiB → 1 MiB` geometric slabs, packed `(slab_idx << 32) | offset` handles, O(1) `estimated_bytes()`, `overwrite_in_place`, `alloc_aligned_zeroed`, suffix-first `std.simd.u8x16` `eq_slice`/`eq_slice_long`/`eq_slice_long_same_len`/`eq_handles_long_same_len`, and O(slabs) zero-copy `ChunkedArena.adopt`).
- **Full arena migration:** Replaced all contiguous `Vec<u8>` string/composite/state arenas across `StrCountMap`, `StrGidMap`, `IntStrCountMap`, `IntStrGidMap`, `CompositeGidMap`, `MinMaxStringArena`, `KeyTable.{IntString,Composite}`, and `AggState.{MinMaxS,AnyS}` with `ChunkedArena`.
- **5-submap `StringHashMap` & `StrGidMap`:** Added 17–24 B inline `m3` (`SlotStr24`, 32 B), replaced non-discriminating head-4B (`"http"`) prefixes with 32-bit hash discriminator `h32 = (h >> 16)`, switched long-key equality to suffix-first SIMD, added inlined `ms` merge paths + zero-copy `StrCountMap.merge_from_owned` (`ChunkedArena.adopt`), and wired `StrGidMap` to back general `KeyTable.String` (accelerating `Q10, Q13, Q21, Q22, Q28`).

### 3. `uniqExact` Scalability & Phase 20 `(KeyMap, StateBuffer)` Foundation (`packages/bh_agg/{uniq_sets,keyed_uniq_merge,states,state_buffer,state_buffer_uniq}.blood`)
- **Direct per-group counting & bounded worker pools:** Replaced post-dedup `gids.sort()` in `run_heavy_uniq_job` with direct per-group counting + worker-reusable dense accumulators (`run_heavy_uniq_job_into_dense`), and replaced 256-task `for_n_bounded` storms with `(bucket_workers, bucket_workers)` atomic work-stealing loops (`Q04/Q08/Q09` threads `274 → 36`).
- **Hoisted signed-integer selected updates & pair-hash `KeyedU64Flat`:** Added `KeyedU64Flat.insert_{i8..i64,u8..u64}_selected` and signed `update_uniq_i_from_i{8,16,32,64}_selected` paths, inlined `KeyedU64Flat`/`U64UniqSet` hit probes, added pre-reserved `KeyedU64Flat.merge_from_remapped`, repartitioned `KeyedU64Flat` by pair hash `bucket_of_hash(fast_hash_u64_pair(gid, val))` (`Q08` skew `11.89× → 1.89×`), and dropped `heads`/`SlotGidVal.pad` linked-list maintenance (adding single-pass `split_into_key_buckets`).
- **Phase 20 decoupled `(KeyMap, StateBuffer)` + `ChunkedArena`:** Implemented `AggFuncId` registry, 8 B-aligned `StateLayout`, paged zero-realloc `StateBuffer`, self-contained 24 B `UniqExactRowState` (`Inline -> ArenaFlat -> HeavyPool`), `reset_single_row` streaming merge support, decoupled `KeyMap`/`RowStateEngine`, and ClickHouse `27.1.1.1793` binary `serialize_state_binary` / `deserialize_and_merge_binary` hooks (verified byte-for-byte on 21 live ClickHouse `27.1` golden hex vectors in `state_buffer_tests.blood`).

### 4. External Spill Engine Overhaul (`packages/bh_storage/memory_tracker.blood`, `packages/bh_agg/{spill,bh_agg}.blood`, `packages/bh_exec/{bh_exec_spill,bh_exec_impl,bh_exec_lanes,bh_exec_agg_node}.blood`)
- **Single-thread rate-limited `HeapTrimGate`:** Attached lock-free CAS `HeapTrimGate` (`100 ms` / `96 MiB`) to `MemoryTracker.maybe_trim_heap`, removing duplicate wave trims and multi-thread `malloc_trim(0)` (`madvise`) arena-lock storms.
- **Steady-state partial-bucket spilling:** Replaced one-way `52% → 15%` (`target = 0`) full-flush hysteresis with steady-state partial-bucket spilling (`53%` high-water / `31%` target / `22 MiB` min-worker, preferring already-spilled buckets so unspilled buckets stay hot in memory for full in-worker deduplication).
- **Raw-by-default framing, scratch reuse, direct `StrCountMap` streaming & `WaveFilePool`:** Defaulted temporary spill frames to raw uncompressed (adaptive LZ4 only `>= 512 KiB` with `<= 55%` sample ratio), added direct-append `encode_spill_frame_into` + per-worker high-water-mark `SpillDecodeScratch`, streamed `StrCountMap` directly reusing `ms_hashes` with 1-pass submap pre-sizing, pre-reserved spilled `IntStrCountMap` (`m0_9`/`m0_16`/`dir`) decodes, and kept wave FDs open across 256-bucket merges via `WaveFilePool` (concurrent `pread` into worker scratch).
- **Right-sized merge concurrency & buffered `SpillBlockWriter`/`Reader`:** Fixed `compute_spilled_bucket_workers_for_mode` to true `/ 256` working-set sizing (`fuse_active` up to `16` threads, full output up to `10–14`), released tracked bytes on `extract_bucket_with_bytes`, scheduled spilled buckets largest-first, and upgraded generic `SpillBlockWriter`/`SpillBlockReader` to buffered open FDs (64-FD cap in `SpillPartitionRouter`, zero `probe_buf` raw copy, zero-`.to_vec()` Native decode) for Phase 16.10 Grace Hash Join.

---

## Verified `EXPLAIN ANALYZE` Highlights (`zstd_t64` In-Mem, P16.8 → P16.9)

| Query | P16.8 → P16.9 `zstd` (ms) | P16.8 → P16.9 `lz4` (ms) | P16.8 → P16.9 3 GiB Spill (ms) | Verified `EXPLAIN ANALYZE` Telemetry Delta |
|---|---:|---:|---:|---|
| **Q08** | `326.8 → 242.8` | `311.7 → 214.1` | `330.9 → 250.6` | Skew `11.89× → 1.89×`, threads `274 → 36`, agg CPU `4.32 → 3.12 s` (`-28%`) |
| **Q13** | `449.5 → 377.8` | `407.3 → 328.5` | `453.9 → 388.7` | Agg allocs `1.02M → 281K` (`-72%`), agg CPU `5.15 → 3.70 s` (`-28%`), `0` false spills |
| **Q15** | `208.6 → 204.6` | `197.2 → 181.1` | `219.0 → 200.0` | Agg allocs `111K → 47K` (`-57%`), solo wall `181.8 ms` |
| **Q16** | `440.6 → 356.3` | `401.9 → 311.7` | `931.8 → 560.3` | Spill `-371.5 ms` (`-40%`), agg allocs `-44%`, agg CPU `5.43 → 4.48 s` |
| **Q18** | `856.5 → 563.3` | `833.9 → 463.6` | `1,749.4 → 1,022.6` | Agg allocs `2.36M → 230K` (`-90%`), agg heap `16.69 → 7.05 GiB` (`-58%`), agg CPU `-38%` |
| **Q32** | `612.5 → 451.3` | `516.3 → 351.1` | `1,652.3 → 892.3` | Spill `-760.0 ms` (`-46%`), agg CPU `8.24 → 4.98 s` (`-40%`), cold `zstd` `375–396 ms` |
| **Q33** | `1,267.3 → 1,021.3` | `1,019.6 → 727.2` | `2,428.8 → 1,660.3` | Peak RSS `7.39 → 6.16 GiB`, agg heap `14.00 → 8.35 GiB` (`-40%`), spill `-769 ms` |
| **Q34** | `1,106.0 → 877.8` | `975.9 → 717.9` | `2,526.8 → 1,490.9` | Peak RSS `7.37 → 6.09 GiB`, agg CPU `14.81 → 10.03 s` (`-32%`), spill `-1,036 ms` (`-41%`) |
| **Q35** | `181.1 → 148.4` | `166.3 → 127.4` | — | Agg allocs `113K → 44K` (`-61%`) |
| **Q39** | `274.1 → 80.9` | `262.0 → 67.1` | — | Parallelism `1.71× → 9.61×`, allocs `-82%`, heap `2.05 GiB → 524 MiB`, beats CH (`121 / 73 ms`) |

---

## Full 43-Query Breakdown (100M Identical Parts, 3-Run Median)

| Q | BH `zstd` In-Mem (ms) | BH `zstd` Spill (ms) | CH `zstd` (ms) | `zstd` Ratio | BH In-Mem RSS (MiB) | BH Spill RSS (MiB) | CH RSS (MiB) | BH `lz4` (ms) | CH `lz4` (ms) | `lz4` Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Q0 | 12.2 | 12.1 | 52.0 | **0.23×** | 25 | 29 | 128 | 2.5 | 25.1 | **0.10×** |
| Q1 | 23.0 | 23.5 | 52.1 | **0.44×** | 66 | 64 | 125 | 13.8 | 23.6 | **0.59×** |
| Q2 | 33.4 | 33.2 | 50.1 | **0.67×** | 97 | 94 | 130 | 19.1 | 25.0 | **0.77×** |
| Q3 | 38.5 | 39.0 | 53.8 | **0.72×** | 96 | 95 | 130 | 18.0 | 22.8 | **0.79×** |
| Q4 | 150.3 | 149.0 | 123.7 | 1.21× | 1111 | 1105 | 563 | 131.5 | 86.9 | 1.51× |
| Q5 | 166.6 | 171.9 | 172.8 | **0.96×** | 644 | 631 | 710 | 133.6 | 122.1 | 1.09× |
| Q6 | 28.6 | 29.0 | 57.0 | **0.50×** | 57 | 59 | 129 | 14.9 | 28.3 | **0.53×** |
| Q7 | 25.9 | 25.4 | 55.3 | **0.47×** | 67 | 67 | 156 | 12.8 | 33.9 | **0.38×** |
| Q8 | 242.8 | 250.6 | 225.7 | 1.08× | 1662 | 1607 | 1430 | 214.1 | 167.4 | 1.28× |
| Q9 | 269.7 | 285.1 | 272.0 | **0.99×** | 1649 | 1692 | 1427 | 245.7 | 194.7 | 1.26× |
| Q10 | 87.5 | 86.9 | 123.2 | **0.71×** | 230 | 236 | 490 | 58.6 | 68.9 | **0.85×** |
| Q11 | 96.8 | 107.8 | 131.4 | **0.74×** | 241 | 250 | 507 | 66.9 | 73.6 | **0.91×** |
| Q12 | 201.9 | 193.9 | 208.5 | **0.97×** | 1230 | 1201 | 1318 | 154.9 | 148.0 | 1.05× |
| Q13 | 377.8 | 388.7 | 250.5 | 1.51× | 2025 | 2282 | 1508 | 328.5 | 172.7 | 1.90× |
| Q14 | 284.3 | 280.8 | 223.0 | 1.28× | 1414 | 1455 | 1283 | 226.9 | 157.1 | 1.44× |
| Q15 | 204.6 | 200.0 | 137.9 | 1.48× | 1450 | 1433 | 674 | 181.1 | 85.4 | 2.12× |
| Q16 | 356.3 | 560.3 | 264.0 | 1.35× | 2639 | 2580 | 1626 | 311.7 | 193.7 | 1.61× |
| Q17 | 53.1 | 50.2 | 100.2 | **0.53×** | 112 | 105 | 345 | 30.1 | 42.9 | **0.70×** |
| Q18 | 563.3 | 1022.6 | 348.7 | 1.62× | 4233 | 2842 | 2285 | 463.6 | 270.5 | 1.71× |
| Q19 | 28.0 | 29.7 | 59.4 | **0.47×** | 83 | 84 | 184 | 13.6 | 37.0 | **0.37×** |
| Q20 | 318.6 | 300.1 | 372.6 | **0.85×** | 675 | 693 | 414 | 200.8 | 192.8 | 1.04× |
| Q21 | 344.5 | 337.7 | 436.5 | **0.79×** | 422 | 411 | 470 | 215.5 | 242.0 | **0.89×** |
| Q22 | 412.7 | 406.3 | 472.4 | **0.87×** | 431 | 431 | 561 | 272.8 | 281.9 | **0.97×** |
| Q23 | 127.5 | 127.0 | 153.0 | **0.83×** | 238 | 234 | 470 | 151.3 | 97.3 | 1.56× |
| Q24 | 74.3 | 76.4 | 101.7 | **0.73×** | 118 | 114 | 363 | 45.4 | 53.1 | **0.86×** |
| Q25 | 118.1 | 116.7 | 146.9 | **0.80×** | 205 | 217 | 482 | 79.5 | 87.0 | **0.91×** |
| Q26 | 79.2 | 81.4 | 100.0 | **0.79×** | 121 | 117 | 351 | 47.1 | 50.4 | **0.94×** |
| Q27 | 123.7 | 123.8 | 126.9 | **0.98×** | 147 | 145 | 388 | 93.3 | 73.2 | 1.28× |
| Q28 | 869.8 | 980.6 | 796.1 | 1.09× | 2490 | 2647 | 2892 | 744.2 | 600.0 | 1.24× |
| Q29 | 36.9 | 36.9 | 53.0 | **0.70×** | 92 | 93 | 133 | 20.3 | 28.4 | **0.71×** |
| Q30 | 162.8 | 159.4 | 151.5 | 1.08× | 645 | 641 | 737 | 113.6 | 94.2 | 1.21× |
| Q31 | 195.7 | 186.9 | 181.9 | 1.08× | 653 | 628 | 831 | 108.8 | 130.3 | **0.83×** |
| Q32 | 451.3 | 892.3 | 402.8 | 1.12× | 3700 | 2896 | 2343 | 351.1 | 329.4 | 1.07× |
| Q33 | 1021.3 | 1660.3 | 767.8 | 1.33× | 6382 | 3018 | 6454 | 727.2 | 586.9 | 1.24× |
| Q34 | 877.8 | 1490.9 | 722.9 | 1.21× | 6236 | 2986 | 6456 | 717.9 | 523.9 | 1.37× |
| Q35 | 148.4 | 146.5 | 127.4 | 1.17× | 776 | 849 | 582 | 127.4 | 74.3 | 1.72× |
| Q36 | 39.9 | 43.1 | 100.7 | **0.40×** | 207 | 220 | 428 | 31.5 | 53.3 | **0.59×** |
| Q37 | 29.0 | 29.3 | 57.3 | **0.51×** | 118 | 116 | 323 | 20.3 | 41.9 | **0.48×** |
| Q38 | 29.7 | 28.5 | 62.1 | **0.48×** | 88 | 88 | 334 | 21.6 | 41.4 | **0.52×** |
| Q39 | 80.9 | 73.3 | 121.0 | **0.67×** | 526 | 538 | 615 | 67.1 | 72.9 | **0.92×** |
| Q40 | 27.3 | 27.7 | 55.0 | **0.50×** | 73 | 72 | 181 | 20.8 | 34.6 | **0.60×** |
| Q41 | 26.2 | 25.5 | 55.8 | **0.47×** | 67 | 69 | 177 | 18.9 | 33.9 | **0.56×** |
| Q42 | 22.6 | 23.0 | 56.0 | **0.40×** | 67 | 66 | 169 | 17.0 | 33.6 | **0.51×** |
| **TOTAL** | **8,862.7** | **11,313.2** | **8,582.6** | **0.784× geo** | **6,382 max** | **3,018 max** | **6,456 max** | **6,855.2** | **5,736.3** | **0.885× geo** |

---

## Verification Gates

| Check | Result |
|---|---|
| `blood check && blood lint packages apps` | **Pass** (`0` new lint findings across all modified/added files) |
| `blood test --all-reaching --format=compact` | **`1,713 / 1,713` passed** (`0` failed, `0` skipped, `0` refused) |
| Release builds (`--release --opt 3 --lto thin`) | `dist/bloodhouse-local` & `dist/bloodhouse-server` built cleanly |
| 1M ClickBench Parquet differential parity | **`43 / 43` passed** |
| ClickHouse `0_stateless` parity (`v1` / `v2` / `v4`) | `165/173` (`v1`), `170/181` (`v2`), **`625/713`** (`v4`, `0` regressions) |
| `oracle/fuzz_diff.py --seeds 1000` | **`1,000 / 1,000` seeds, `0` regressions** |
| `oracle/clickbench/fuzz_clickbench_mutants.py --count 200` | **`200 / 200` passed** |
| 100M `CHECK TABLE hits` (`zstd_t64` & `lz4`) | **`1`** on both datasets |
| Leaked spill files after full 43-query 3 GiB spill | **`0`** |
