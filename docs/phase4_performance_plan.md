# BloodHouse Phase 4 Performance Plan — Beating Stock ClickHouse 27.1 with 100% Pure-Blood Systems Engineering

> **Handoff Document for Autonomous Agent / Swarm Execution**
> **Repository:** `/home/al/bloodhouse` (base commit: `main` @ `1aa8493`)
> **Language / Toolchain:** **Blood `0.0.22`** (`#8172ba85`, store vintage `#97d9c993`) — already installed on BOTH local (`clickhouse-blood`) and remote (`rust-worker`). **100% Pure Blood (no C FFI shims).**
> **Objective:**
> - **24 GiB In-Memory (100M ClickBench, 18 cores):** Cut **`15.20 s` → `7.5–9.5 s`** (**decisively beating Stock ClickHouse 27.1's `10.78 s`** total and winning **30–35 / 43** queries — accelerating BOTH slower queries AND queries where BloodHouse already beats ClickHouse!).
> - **3 GiB External Spill (100M ClickBench, 18 cores):** Cut **`16.78 s` → `9.5–11.5 s`** AND fix the Peak RSS overshoot from **`6.37 GiB` → `≤ 3.5 GiB`**, with **`0` leftover spill files**.
> - **Strict Zero-Cheating & Parity Contract:** Zero query-specific shortcuts, `verify_checksum = true` preserved by default, 100% pass on all 10 release gates (`blood check`, `blood test`, `blood lint`, 1M ClickBench, `200/200` anti-cheating mutants, `0_stateless` v1/v2, `fuzz_diff` 1,000 seeds, bidirectional ClickHouse 27.1 Layer 1 interop, and remote 100M In-Mem & 3 GiB Spill).

---

## 1. Environment, Toolchain & Empirical Baseline

### Hosts (Both Updated to Blood `0.0.22`)
| Host | Specs | Toolchain | Role |
|---|---|---|---|
| Local (`clickhouse-blood`) | Linux aarch64, glibc 2.39, 14 cores, Clang 18 | **Blood `0.0.22`** (`~/.blood/bin/blood`) | Primary repo (`/home/al/bloodhouse`), `oc-worker` worktrees, local `blood check`/`test`/`lint`/`profile`, 1M ClickBench, mutants, `0_stateless`, `fuzz_diff`, local `dist/` builds |
| Remote (`ssh rust-worker`) | 18-core Apple M5 Max Linux VM, **47 GiB RAM**, 1.2 TB btrfs, glibc 2.43, Clang/LLD 21 | **Blood `0.0.22`** (`~/.blood/bin/blood`) | 100M ClickBench PGO benchmarks & profiling. **Never copy `rust-worker` binaries to local** (glibc 2.43 vs 2.39). |

### Preloaded 100M State on `rust-worker` (Do NOT Mutate Official Benchmark DBs)
- **BloodHouse DB:** `~/data/clickbench/bh_100m_db` — **14.23 GiB**, **909 active L0 parts** (median 131,072 rows, all `0x82` LZ4), `99,997,497` rows × 105 cols, `ORDER BY (CounterID, EventDate, UserID, EventTime, WatchID)`, `CHECK TABLE hits = 1`.
- **ClickHouse 27.1 Oracle DB:** `~/data/clickbench/ch_100m_db` — **8.45 GiB active** (**39 merged parts**, median 1.93M rows, ZSTD `0x90` + multi-codec `0x91`/`0x93`), cached references in `~/data/clickbench/oracle_100m_ref/`.
- **Keep the exact 909-part `bh_100m_db` as the primary official scoreboard** (zero moving of goalposts). Only in Wave 4D, optionally run a *secondary* compacted-parts study on a temporary copy for apples-to-apples transparency.

### Phase 3 Final Scoreboard (Base: `main` @ `1aa8493`, Blood `0.0.19` + PGO)
| Configuration | Pass | Total (s) | Median (ms) | Max (ms) | Peak RSS (GiB) | vs CH 27.1 | Wins vs CH |
|---|---:|---:|---:|---:|---:|---:|---:|
| Phase 3 Final (3 GiB Spill + PGO) | 43/43 | **16.78** | 262.1 | 1,613.6 | **6.37** *(overshoot!)* | 1.56× | 12/43 |
| Phase 3 Final (24 GiB In-Mem + PGO) | 43/43 | **15.20** | 263.5 | 1,176.6 | **8.26** | 1.41× | 14/43 |
| Stock ClickHouse 27.1 (18 cores) | 43/43 | **10.78** | 179.6 | 789.0 | — | 1.00× | — |

---

## 2. Verified Empirical Diagnosis (Live `SIGPROF` 1000 Hz CPU Profiles + `blood profile --static`/`--prove`)

Every bottleneck below was measured directly on `rust-worker` via per-thread 1,000 Hz `SIGPROF` sampling (0 dropped samples), `getrusage`, `--trace` waterfalls across 31 queries, and local `blood profile --static`/`--prove` disassembly.

### 2.1 Query Bucket Gap Breakdown (`+5.09 s` on 29 slower queries, `-0.67 s` on 14 faster queries = `+4.42 s` net)

| # | Bottleneck | Queries | P3 In-Mem | CH 27.1 | Gap | Hard Profiling Proof & Code Locations |
|---:|---|---|---:|---:|---:|---|
| **1** | **SoA Multi-Array Indirection + 18× Duplicate HT Build/Merge on High-Card `GROUP BY`** | `Q32, Q18, Q17, Q33, Q34, Q16` | `5.38 s` | `2.84 s` | **+2.54 s** | `tables.blood:4-63`: pure SoA (`PairI64` = 4 arrays + 3 state arrays = **6–7 DRAM misses/row**; `IntString` = **7–8 arrays** even when `SearchPhrase == ''` on 87% of rows; `String` = 6 arrays). `SIGPROF`: **`Q32`** (`1117 ms`, **11.27 cores**): `39.6%` pair probe/insert/rebuild + `15.2%` `memcpy` + `8.3%` `merge_source` (inserts 100M unique rows **twice**!). **`Q17/Q18`** (`541/953 ms`): **`51–54%` in `swiss_probe_int_string` + insert**. **`Q33/Q34`** (`1139/1059 ms`): `27.4%` `memcpy` + `26.1%` `swiss_probe_string` + `8.4%` `cityhash64` + `8.4%` `bytes.eq`. |
| **2** | **`Q35` 4-Col `Int64` Key (`KeyFixed256`) w/ Redundant Derived Keys** | `Q35` (+ any `GROUP BY x, f(x)`) | `0.48 s` | `0.16 s` | **+0.32 s** | `Q35` (`GROUP BY ClientIP, ClientIP-1, ClientIP-2, ClientIP-3`): `SIGPROF` shows **`51.3%` in `fixed256`** + `8.0%` `fill_i64_from_int`. ClickHouse also types `Int32 - UInt8` as `Int64`, so keep exact `Int64` output types — fix via (a) **General Functional-Dependency `GROUP BY` Pruning** (`GROUP BY x, f(x)` → group by `x`, compute `f(x)` post-agg!) AND (b) AoS inline `COUNT(*)` tables. |
| **3** | **Monolithic Match Dispatchers: Massive Register Spills & Bounds Traps** | All queries (esp. `bh_agg`, `bh_mergetree`, `bh_funcs`) | *(cross-cutting)* | — | **~1.0–1.5 s** | `blood profile --static`: `read_wide_column_decoded` = `23.1 KiB`, `3,760 B` frame, **`1,182` spills**, 54 traps; `agg_state_merge` = `15.3 KiB`, `4,192 B` frame, **`529` spills**, **99 traps**; `key_table_insert_selected_hashed_into` = `13.1 KiB`, `2,048 B` frame, **`577` spills**, **110 traps**; `agg_state_update_without_key` = `2,464 B` frame, **`305` spills**, **66 traps**, `vec=1B` (blocks NEON auto-vec!). `bh_agg` has **857** prod loop-checked traps; `bh_funcs` has **473**. |
| **4** | **`COUNT(DISTINCT)`: `qfnthunk` Closure + `46k` Futexes + `453k` Allocs + Double-Probe** | `Q4, Q5, Q8, Q9, Q13` | `2.08 s` | `1.32 s` | **+0.76 s** | `SIGPROF` **`Q9`** (`513 ms`, **11.61 cores**): **`24.0%` LR / `9.6%` self in `qfnthunk`** (`visit_i64_inner` closure-per-row in `states.blood:1200-1445`), **`46,699` `nvcsw`** (`1.89%` `futex`), **`453,225` heap allocs** (9,040 groups × 18 workers contending on glibc malloc). `uniq_sets.blood:350-385`: `U64UniqSet.insert` double-hashes & double-probes on every new `Flat` insert! `prepare_keyed_uniq_merge` (`keyed_uniq_merge.blood:322-619`) is single-threaded. `Q5` (`340 ms`) stores full strings in arena instead of 128-bit hashes. |
| **5** | **LZ4 Decode + `buf_copy_val_aligned` `memcpy` + `cityhash128` + Uncached `mmap/munmap`** | All 42 table queries (esp. `Q20–23, Q28, Q33–34`, + faster queries!) | *(cross-cutting)* | — | **~1.5–2.2 s** | **`Q22`** reads 18.1 GB uncompressed: **`43.1%` LZ4 + `26.1%` `memcpy` + `10.0%` `cityhash128`** = 79.2% CPU! **`Q23`** reads 105/105 cols: **`35.2%` `memcpy` (`buf_copy_val_aligned` 26.0% LR!) + `32.5%` LZ4 + `11.2%` `fast_lit_find` + `5.1%` `cityhash128`**. `reader.blood:1456-1461` calls `fs_map_ro` + `ReadMap.close` + `BlockCache.new()` on **every chunk × stream** (~10k+ mmap/munmap syscalls/query). `cache.blood` uses 2 global mutexes and clones `Vec<Mark>` every chunk. |
| **6** | **262k-Row Chunks Blowing L1d/L2 + Eager `take_block` + No Dynamic TopK Pushdown** | `Q22–28, Q30–31, Q12–15, Q39` | *(Q23: 441ms, Q25: 128ms)* | — | **~0.8–1.2 s** | `bh_mergetree.blood:5-16` uses `CHUNK_MARKS = 32` (262,144 rows → `2+ MiB` scratch buffers blow M5 Max's 128 KiB L1d & L2!). `scan_chunk_filtered` (`bh_exec_impl.blood:4373-4660`) calls `take_block` after every PREWHERE stage instead of passing a Selection Vector. `late_mat_process_chunk` (`8494-8538`) keeps `bound` thread-local & post-filter (no shared atomic bound pushed before `URL LIKE '%google%'` on `Q23`!). **`Q25`** (already beats CH!) still does **`851,858` allocs & `838,060` copies**! |
| **7** | **Coarse Small-Granule Parallelism (`Q39` = 1.53 Cores!) + Boxed `multiIf` + Non-SwissTable `KeyComposite`** | `Q39` (`261 ms`) + `Q36–Q42` | `Q39: 0.26 s` | `0.18 s` | **+0.08 s** (+ gains on `Q36–42`!) | `Q39` (92 granules across 13 parts): runs on **1.53 / 18 cores**, **`1,104,681` allocs**, **`2.34 GB` heap**, **`446,535` copies**, `32.2%` `memcpy`, `12.8%` `decode/write_key_plain` (linear-probe `KeyComposite`), `14.4 ms` TopK. `Q36–Q42` all scan 92 granules across 13 parts — fine-grained 1–2 mark morsel splitting accelerates all 7 queries! |
| **8** | **3 GiB Spill Peak RSS Overshoot (`4.54 → 6.37 GiB`) & `16.5%` Spill LZ4 CPU** | Spill mode (`Q33: 6.48 GiB`, `Q34: 6.28 GiB`, `Q32: 4.88 GiB`) | `16.78 s` | — | **RSS >2× cap** | 4 compounding bugs from `f382b3b`: (a) `merge_bucket_states` (`bh_exec_impl.blood:7702-7726`) loads all 18 workers' spills simultaneously; (b) `load_spills` (`bh_agg.blood:930-1018`) decodes all waves before merging any; (c) `bucket_workers = 18` (`8276`) holds up to 324 decoded worker-buckets live; (d) `spill_wave_buckets` (`720-776`) pre-allocates `wave` to uncompressed `est_total` + `estimated_bytes()` omits scratch/wave/block memory. Also `Q33 (3G)` spends **`16.5%` CPU in `lz4.compress_block_fast_leaf`** writing 1.91 GiB served back from page cache (`inblk=160`). |

---

## 3. Blood `0.0.22` Pure-Blood Capabilities & Strict Engineering Laws

### 3.1 Verified Blood `0.0.22` Primitives (100% Pure Blood — No C FFI)
- **Inline Contiguous AoS Structs:** `Vec<Slot>` stores `@repr(C)` / `@align(N)` structs **inline & contiguous in memory** (zero per-element heap boxing!). `std.mem.size_of<T>()`, `std.mem.align_of<T>()`.
- **SIMD (`std.simd`):** `u8x{16,32,64}`, `i8x{16,32}`, `i16x{8,16}`, `u16x16`, `i32x{4,8}`, `u32x{4,8}`, `f32x{2,4,8}`, `f64x{2,4}`, `boolx{2..64}`.
  - **`std.simd.u8x16.swizzle`** (`@intrinsic("simd_swizzle")` → ARM64 NEON `tbl`! Enables ClickHouse's branchless 16B-shuffle LZ4 decoder!).
  - **`std.simd.u8x{16,32,64}.compress`** (`@intrinsic("simd_compress")`! Enables branchless SIMD filter compaction!).
  - **`std.simd.u8x16.udot`** (`@intrinsic("simd_udot")` → ARM64 `UDOT`).
  - **NEON pitfall:** Always check `.any()` BEFORE `.bitmask()` on `boolx16` — `.bitmask()` scalarizes on ARM64 NEON! Prefer `u8x16` over `u8x32`/`u8x64` when doing mask extraction.
- **Fast Scalar/Hash/Memory Intrinsics:**
  - **`std.u64.mul_wide`** (`umulh` + `mul` → native 2–3 cycle `foldhash`/`wymix` via `std.hash.wymix` / `WyHash`!).
  - **`std.u64.clmul`** (`@intrinsic("clmul_u64")` → ARM64 `pmull`).
  - **`std.bytes.load_{u32,u64}_le`**, **`store_u{16,32,64}_le`**, **`Bytes.write_spare`**, **`SpareWriter.copy_within`**, **`find_byte{,2,3}`**, **`find_stop_nibble`**, **`validate_utf8`**.
  - **`std.mem.trim_heap() -> bool`**: returns freed glibc arena pages to the OS after spill drops/bucket merges!
  - **`std.ReadMap`** & **`std.SharedReadMap`** + **`std.sync.Shared<T>`**, **`Atomic<T>`**, **`CachePadded<T>`** (`@align(128)`), **`std.arena.SlabArena`**.
- **NOT in Pure Blood `0.0.22` (Do NOT design around these):**
  - No `std` software `prefetch` intrinsic, no hardware `crc32c` (`__crc32cd`), no `u64x2`/`i64x2` SIMD, no `load_u128_le`/`u128` primitive, no closures in structs/locals, no `-mcpu` flag.
- **Blood `0.0.22` Breaking Changes (Handled in Wave 4.0):**
  - `blood pkg update` required (`package.lock` ref pins move `v0.0.19` → `v0.0.22`).
  - Cross-package `priv` struct field reads now fail with `sealed_field_read` (use public accessors, e.g., `regex.Matcher.{is_anchored, has_fast_wide_class, prefilter}`).
  - `pkg/regex` `PatternInfo` adds 5 required public fields (`mixed_anchor`, `has_lazy`, `has_choice`, `has_multiline`, `captures`).
  - `std.sys.Stat` adds `nlink: u64 = 0`.
  - Cache format bumped `33 → 34` (auto-invalidates old caches cleanly).

### 3.2 Non-Negotiable Engineering Laws
1. **Zero Cheating / Strict Generality:**
   - Never hardcode query text, table names (`hits`), column names (`URL`, `Referer`, `SearchPhrase`, `ClientIP`, `UserID`, `WatchID`, `EventTime`), regex patterns, or ClickBench-tuned constants.
   - Every optimization must be a genuine relational/storage/execution technique (inspired by ClickHouse 27.1, DuckDB 1.4, DataFusion, Polars 2.x) that accelerates `fuzz_clickbench_mutants.py --count 200` equally.
   - Keep **`verify_checksum = true` by default** on ClickHouse block reads (never skip checksums to game numbers; optimize `cityhash128` itself instead).
   - Keep **100% pure Blood** (no C FFI shims).
2. **Exact Semantic Parity:**
   - Preserve exact ClickHouse types (including `Int32 - UInt8 -> Int64` on `Q35`!), `Nullable` semantics, `NaN` sort ordering, LIKE escape rules, invalid UTF-8 regex parity, deterministic key-ordered `Q17` output (`exact` verdict), and bidirectional ClickHouse 27.1 Layer 1 interop (`ATTACH PART` + `CHECK TABLE = 1` on Compact, Wide, and sparse Wide parts).
   - For `COUNT(DISTINCT String)` (`UniqS`), 128-bit hash deduplication (`wyhash128` / `cityhash128` / `siphash128` stored as `{ h0: u64, h1: u64 }`) is explicitly approved — matching ClickHouse 27.1's exact `uniqExact(String)` implementation (`AggregateFunctionUniq.h:168`, collision prob `< 10^-23`).
3. **Blood `0.0.22` Performance Hygiene:**
   - **NEVER put `@budget(...)` on production functions** (it disables inlining!). Put `@budget(max_heap_allocs: 0)` ONLY on private test wrappers in `*_tests.blood`.
   - Split monolithic `match` dispatchers into tiny `@inline(never)` monomorphic leaf helpers with upfront slice length proofs so `blood profile --static` / `--prove` confirms minimal stack frames, minimal spills, and zero inner-loop bounds traps.
   - Use `@overflow(wrap)` on hash/wrapping integer loops; keep default `@overflow(trap)` where overflow semantics matter.
4. **Parallel Swarm Execution Hygiene (`oc-worker`):**
   - Dispatch parallel workers via `oc-worker` in isolated `-w <name>` worktrees with **strictly disjoint file ownership per wave**.
   - Every worker must run `blood test <touched_pkg>` + `blood check` + `blood lint` and **commit** its verified changes on its worktree branch.
   - Orchestrator reviews every diff (`git show` / `git diff`), merges clean branches into `main`, runs `blood profile --static`/`--prove` on touched hot paths, and passes the wave checkpoint gate before launching the next wave.
   - Always use isolated remote build directories on `rust-worker` (e.g., `~/builds/bloodhouse/p4_w40/`, `p4_w4a/`, `p4_w4b/`, `p4_w4c/`, `p4_final/`).

---

## 4. Wave-by-Wave Implementation Blueprint

### Wave 4.0 — Blood `0.0.22` Workspace Upgrade & Clean Baseline Checkpoint
**Goal:** Migrate `/home/al/bloodhouse` cleanly to Blood `0.0.22`, verify 0 regressions, and record the exact `0.0.22` 100M PGO baseline before Wave 4A.

Single sequential worker (`w40-blood-022-upgrade`, or direct orchestrator pass):
1. Commit/preserve untracked `docs/` files (`docs/phase3_performance_plan.md`, `docs/phase4_performance_plan.md`) cleanly if desired (or keep `docs/` committed on `main`).
2. Run `blood pkg update` to update `package.lock` ref pins (`v0.0.19` → `v0.0.22`).
3. Run `blood check` and fix any `0.0.22` breaking diagnostics (`sealed_field_read` across packages, `regex.PatternInfo` 5 new fields, `std.sys.Stat.nlink`, etc.).
4. Run full local gates: `blood check`, `blood test --all-reaching --format=compact`, `blood lint packages apps` (`0` findings), local release builds, 1M ClickBench (`43/43`), `200/200` mutants, `0_stateless` v1/v2.
5. Run 100M PGO baseline on `rust-worker` (`~/builds/bloodhouse/p4_w40/`) to capture the clean Blood `0.0.22` starting scoreboard (both 24 GiB In-Mem and 3 GiB Spill).

---

### Wave 4A — Codegen Outlining, Branchless NEON `tbl` LZ4, Lock-Free Storage/Cache, & 3 GiB Spill RSS Fix
**Target:** `15.20 s → ~11.8–12.5 s` In-Mem | `16.78 s → ~12.5–13.5 s` 3 GiB Spill (**Peak RSS `6.37 GiB → ≤ 3.5 GiB`**!)
*Accelerates EVERY single query (both slower and already-faster queries) and eliminates the Wave 3C non-PGO code-bloat penalty.*

Launch **4 parallel `oc-worker` worktrees** (strictly disjoint file ownership):

#### Worktree 1: `w4a-lz4-neon-hash`
- **Owned files:** `packages/bh_codec/*`, `packages/bh_hash/*`
- **Tasks:**
  1. **Branchless ARM64 NEON `swizzle` (`tbl`) LZ4 Decoder (`bh_codec.blood` + new `lz4_fast.blood`):**
     - Port ClickHouse 27.1's `LZ4_decompress_faster.cpp` algorithm into pure Blood `0.0.22` using `std.simd.u8x16.swizzle` (`tbl`):
       - Precomputed 17-row `REPEAT_MASKS` + `REPEAT_STEP` for branchless `offset < 16` match expansion (eliminates unpredictable match-overlap branches!).
       - Fixed 16-byte chunk copies for literals and matches (avoids store-to-load forwarding stalls), plus vector-register repeat for long matches with `offset < 32`.
       - Keep safe bounds-checked tail fallback (`out_pos + 32 <= out_len` fast loop, scalar tail) + `@overflow(wrap)`.
     - Verify bit-exact equivalence across random, repetitive, `offset=1..32`, and real ClickHouse Wide/Compact blocks; add `@budget(max_heap_allocs: 0)` test wrapper.
  2. **Optimize `bh_hash.cityhash128` (keep `verify_checksum = true` fast!) & Expose Native `wymix` Internal Hash (`bh_hash.blood`):**
     - Unroll/outline `cityhash128_with_seed_at` with upfront slice bounds proofs so `blood profile --prove` reports 0 loop bounds traps on `load_u64_le` (attacks the `5–10%` CPU spent in `cityhash128` on `Q22/Q23`).
     - Add fast internal-only hash helpers (`fast_hash_u64`, `fast_hash_u64_pair`, `fast_hash_bytes`) backed by `std.u64.mul_wide` (`wymix` / `foldhash` folded `umulh ^ mul` — 2–3 cycles on M5 Max, 8-byte word-folded `load_u64_le` for strings). Keep `cityhash64`/`cityhash128`/`siphash128` untouched for ClickHouse on-disk compatibility.

#### Worktree 2: `w4a-mergetree-cache-morsels`
- **Owned files:** `packages/bh_mergetree/*`
- **Tasks:**
  1. **Eliminate Per-Chunk `mmap/munmap` & `buf_copy_val_aligned` in `reader.blood`:**
     - Cache open `std.SharedReadMap` (or `Shared<ReadMap>`) per `(part_dir, stream_name)` inside `PartCache` (invalidated on part drop/detach/truncate/optimize) instead of calling `fs_map_ro` + `ReadMap.close` on every chunk (~10k+ syscalls/query eliminated!).
     - Reuse a worker-local `BlockCache` across chunks of the same stream; audit and eliminate redundant intermediate `buf_copy_val_aligned` copies when appending Wide string/numeric granules (decode directly into pre-reserved output buffers where feasible).
     - Outline `read_wide_column_decoded` (currently `23.1 KiB`, `1,182` register spills, 54 traps!) into small per-type `@inline(never)` leaf helpers with upfront bounds proofs.
  2. **Lock-Free Snapshot `PartCache` & Deduplicated Cold 909-Part Plan (`cache.blood`, `bh_mergetree.blood`):**
     - Store immutable `Shared<PartMeta>` and `Shared<Vec<Mark>>` in `PartCache` so chunk reads take a single fast read-handle share with **ZERO `Vec<Mark>` or `LoadedPart` cloning per chunk**!
     - Deduplicate `cached_plan_marks` and `load_and_cache_part_entry` so cold 909-part planning reads `columns.txt`/`columns_substreams.txt`/`serialization.json` **once** instead of twice, and batch `plan_scan_pooled_impl` into `threads` worker slices (18 tasks instead of 909 tasks contending on `cache.data`!).
  3. **Fine-Grained Small-Granule Morsels + Tail Task Shrinking (`bh_mergetree.blood`):**
     - When `total_selected_marks < threads * 8` (e.g., `Q36–Q42`'s 92 granules across 13 parts — fixing `Q39`'s **1.53-core** stall!), split chunks down to **1–2 marks per task** so all 18 cores execute in parallel!
     - On large scans (`>= 512` marks), implement ClickHouse's **tail task shrinking**: keep 32-mark chunks for the bulk of the scan, then shrink the final `threads * 32` marks to `8` marks so no straggler core lags at the end.

#### Worktree 3: `w4a-spill-rss-fix`
- **Owned files:** `packages/bh_agg/spill.blood`, `packages/bh_agg/bh_agg.blood` (spill/memory-accounting functions only), `packages/bh_exec/bh_exec_impl.blood` (only `merge_bucket_states` & spilled `bucket_workers` in `finalize_aggs_core`)
- **Tasks:**
  1. **Eliminate the 4 Compounding 3 GiB Spill RSS Bugs (Target: `6.37 GiB → ≤ 3.5 GiB`):**
     - In `BucketState.load_spills` (`bh_agg.blood:930-1018`): decode and merge `.SpillSlice` layers **incrementally one slice at a time**, dropping each decoded `Bucket` immediately before decoding the next (never buffering all waves in `decoded: Vec<Bucket>`!).
     - In `merge_bucket_states` (`bh_exec_impl.blood:7702-7726`): merge each worker's `BucketState` incrementally into the accumulator and drop the source immediately (never buffering all 18 loaded worker states in `loaded: Vec<BucketState>` simultaneously!).
     - In `finalize_aggs_core` (`bh_exec_impl.blood:8276`): dynamically budget `spilled_bucket_workers = clamp(budget_bytes / max(est_bucket_bytes * 2, 1), 2, 8)` when any worker spilled (instead of unconditional 18 concurrent full-bucket merges!), and call `std.mem.trim_heap()` periodically after spilling/dropping large buckets to return freed pages to the OS!
     - In `spill_wave_buckets` (`bh_agg.blood:720-776`): stop pre-allocating `wave` to uncompressed `est_total`; size to compressed output (`est_total / 3` capped) and reuse a single scratch buffer.
     - In `estimated_bytes()` (`bh_agg.blood:2052-2077`): accurately include `scratch_hashes`, `scratch_bucket_rows`, `scratch_gids`, `wave` buffers, and `slots`/`ctrl` overhead so spilling triggers cleanly within budget.
  2. **Adaptive Raw-vs-LZ4 Spill Frames (`spill.blood`):**
     - On each spill wave (or first block per bucket), check LZ4 compression ratio: if compressed size `> 75%` of raw size (incompressible random hashes/WatchIDs/already-dense integers), emit raw uncompressed spill frames (`METHOD_NONE`) directly to page cache, eliminating `Q33/Q32`'s `5.6–16.5%` `lz4.compress` CPU waste!
  3. Add unit & stress tests verifying spill roundtrip (both LZ4 and raw frames), incremental merge parity, and bounded memory under tight `max_bytes_before_external_group_by`.

#### Worktree 4: `w4a-codegen-outline`
- **Owned files:** `packages/bh_agg/states.blood`, `packages/bh_funcs/bh_funcs_kernels.blood`
- **Tasks:**
  1. **Outline Monolithic Match Dispatchers (`states.blood`, `bh_funcs_kernels.blood`):**
     - Split `agg_state_merge` (`15.3 KiB`, `4,192 B` frame, `529` spills, `99` traps) and `agg_state_update_without_key` (`2,464 B` frame, `305` spills, `66` traps, `vec=1B`) into small `@inline(never)` monomorphic leaf functions per `(AggStateVariant × InputType)` taking borrowed `[T]` slices with upfront length proofs (`if n > a.len() || n > b.len() { return }`).
     - Split hot dispatchers in `bh_funcs_kernels.blood` (`if_same_into`, `cmp_col_const`, `apply_const_f64`) similarly so `blood profile --static` confirms `< 512 B` stack frames, `> 70%` fewer spills & loop traps, and NEON vectorization on `WithoutKey` `SUM`/`MIN`/`MAX`/`AVG`!
  2. **Eliminate Closure-per-Row `visit_*` in `states.blood` (`qfnthunk` = `24%` LR CPU in `Q9`!):**
     - Replace `visit_u64_col` / `visit_i64_inner` / `visit_u64_selected` / `visit_bytes_selected` closure callbacks in `states.blood` with direct monomorphic typed loops for all state updates (including `UniqU64`/`UniqS`).
  3. **SIMD `u8x16.compress` & Wider Typed Kernels (`bh_funcs_kernels.blood`):**
     - Add typed NEON loops for `i8x16`/`i16x8`/`f32x4` comparisons & arithmetic, and add a `u8x16.compress`-accelerated mask compaction helper for Wave 4C's Selection Vector pipeline.
  4. Verify via `blood profile bh_agg --prove` and `blood profile bloodhouse_local.main --static` that spills & traps drop dramatically.

#### Wave 4A Checkpoint Gate
- Merge all 4 worktrees into `main`, wire `bh_mergetree` + `bh_agg` to `w4a-lz4-neon-hash` (`lz4_fast` + `wymix`).
- Local gates: `blood check`, `blood test --all-reaching`, `blood lint` (`0` findings), 1M ClickBench (`43/43`), `200/200` mutants, `0_stateless` v1/v2, Layer 1 interop.
- Remote 100M PGO checkpoint (`~/builds/bloodhouse/p4_w4a/`): confirm **`≤ 12.8 s` In-Mem**, **`≤ 13.8 s` 3 GiB Spill**, and **Spill Peak RSS `≤ 3.6 GiB`**!

---

### Wave 4B — Next-Gen Pure-Blood AoS Hash Aggregation, String/PackedString Maps, Perfect Hash, & `COUNT(DISTINCT)` Overhaul
**Target:** `~12.0 s → ~8.8–9.8 s` In-Mem | `~13.0 s → ~10.0–11.5 s` Spill
*Attacks 80% of the remaining gap to ClickHouse 27.1 by collapsing 4–8 DRAM misses/row down to 1–2 in 100% pure Blood.*

Launch **3 parallel `oc-worker` worktrees** (strictly disjoint file ownership; lock the small `bh_agg` internal trait/struct signatures up front):

#### Worktree 1: `w4b-agg-aos-fixed`
- **Owned files:** `packages/bh_agg/tables.blood`, `packages/bh_agg/aos_tables.blood` (new), `packages/bh_agg/bh_agg.blood`, `packages/bh_agg/key_tables_tests.blood`
- **Tasks:**
  1. **Direct-Mapped / Perfect Hash Aggregation (`FixedHashMap`, ClickHouse + DuckDB):**
     - When `key_types.len() == 1` and key type is `UInt8`/`Int8` (256 slots) or `UInt16`/`Int16`/`Date` (65,536 slots, or dynamic dense range `max - min <= 65_535` detected on first chunk): use a flat dense array indexed directly by `(key - min)` with **zero hashing, zero probing, zero collisions**, `[min_seen, max_seen]` active bounds, implicit-zero cell (`count == 0` = empty for `COUNT(*)`), and **zero-rehash linear 18-thread combine**!
     - Accelerates `Q7, Q8, Q9, Q10, Q27, Q37–Q42` (both slower AND already-faster queries!).
  2. **Inline `COUNT(*)` AoS Hash Tables (ClickHouse `is_simple_count`):**
     - Dedicated pure-Blood `@repr(C)` inline AoS slot tables when the aggregate list is solely `[COUNT(*)]` (covers `Q12, Q14–18, Q33–35, Q36–42`):
       - `SlotU64Count { key: u64, count: u64 }` (16 B — **4 slots per cache line, 1 DRAM miss/probe!**, `count == 0` = empty, zero `ctrl`, zero `slots`, zero `gid`!)
       - `SlotPairCount { k0: u64, k1: u64, count: u64 }` (24 B — **1 DRAM miss/probe!**)
       - `SlotFixed256Count { k0: u64, k1: u64, k2: u64, k3: u64, count: u64 }` (40 B — **1 DRAM miss/probe!**)
     - Use `wymix` (`mul_wide`) hashing, power-of-two linear probing, and **90%-load adaptive Robin Hood upgrade** when a bucket exceeds `65,536` entries (halving L3/DRAM footprint!).
  3. **DuckDB Single-Word `(salt16 | gid32)` Directory + Row-Interleaved AoS Fixed-State Payload (`Q30, Q31, Q32`):**
     - For multi-aggregate fixed-state queries (`Count`, `SumI`/`SumU`/`SumF`, `Min`/`Max`, `Avg` — no variable-length states):
       - Directory: single `Vec<u64>` storing `(salt16 << 32) | (gid + 1)` (`0` = empty) → **1 cache miss** to check empty AND reject 99.9985% of collisions (**512× fewer false positives** than 7-bit H2!).
       - Row payload: single AoS `Vec<FixedAggRow>` storing `[keys..., state_words...]` contiguously in **1 cache line (≤ 64 B)**! Collapses `Q32`'s **6–7 DRAM misses/row down to 2 DRAM misses/row**!
  4. **Outline `key_table_insert_selected_hashed_into` & Add SwissTable/Inline `I64`/`U64`:**
     - Split `key_table_insert_selected_hashed_into` (`13.1 KiB`, `577` spills, `110` traps!) into tiny monomorphic `@inline(never)` leaves with upfront bounds proofs, hoisting `swiss_slots_ready` & `.view_of()` out of every inner loop.
     - Eliminate re-hashing during `convert_to_two_level` for all key modes (not just `PairI64`), and parallelize non-`LIMIT` two-level bucket merges (`bh_exec_impl.blood:8360-8395`).

#### Worktree 2: `w4b-agg-string-packed`
- **Owned files:** `packages/bh_agg/string_tables.blood` (new), `packages/bh_agg/bh_agg_tests.blood` (and tiny enum/dispatch hook wired at Wave 4B merge)
- **Tasks:**
  1. **5-Submap Length-Stratified `StringHashMap` (ClickHouse 27.1 + German Strings, `Q12, Q13, Q28, Q33, Q34`):**
     - `m0`: single inline cell for `""` (zero hashing).
     - `m1` (`1..8 B`): inline AoS `SlotStr8 { w0: u64, len_or_gid: u64 }` (zero arena allocation, 1-instruction equality!).
     - `m2` (`9..16 B`): inline AoS `SlotStr16 { w0: u64, w1: u64, len_or_gid: u64 }` (zero arena allocation!).
     - `ms` (`> 16 B`): single-word `(salt16 | gid32)` directory + AoS `GermanStrSlot { len: u32, prefix: u32, arena_off: u64, count_or_state: u64 }` — **1-instruction `u64` `(len, prefix)` check rejects >99.9% of mismatches without ever touching `arena`!** Eliminates `lens: Vec<u64>` (saves 8B/group) and cuts `Q33/Q34`'s `26%` probe + `8.4%` `bytes.eq` + `27%` `memcpy` dramatically!
  2. **`KeysAndPackedString` (`m0` Empty-String Subtable + Packed Key + German String, ClickHouse 27.1, `Q11, Q14, Q16, Q17, Q18`):**
     - Split into **`m0` (empty string)** → compact pure-integer AoS table (`SlotU64Count` / `SlotPairCount` — **zero string fields, zero hashing of `""`, zero arena!** Handles ~87% of rows on `Q16/Q17/Q18` at 1 DRAM miss/row!) and **`m1` (non-empty string)** → AoS `{ int_lo: u64, [int_hi: u64], len: u32, prefix_or_inline: u32/u64, arena_off: u64, count_or_gid: u64 }`!
  3. **Fast AoS/SwissTable `KeyComposite` (`Q39`):**
     - Replace linear-probe 70%-load `KeyComposite` with `(salt16 | gid32)` + German-string inline prefix (or hybrid primitive + string key layout so 2-string + 3-int keys like `Q39` don't encode/decode varuint plain buffers on every row!).
  4. **Inline 8B-Prefix `MinMaxS` (`Q21, Q22, Q28`):**
     - Store `prefix_be: u64` (big-endian first 8 bytes of current min/max string, zero-padded) alongside `(off, len)` per group in `MinMaxS`: compare `new_prefix_be` vs `cur_prefix_be` in **1 unsigned `u64` register compare** — only touch `arena` on an 8-byte prefix tie or genuine new extremum! Eliminates `std.bytes.cmp` + `common_prefix_len_long` (`~6%` CPU on `Q28`)!

#### Worktree 3: `w4b-uniq-overhaul`
- **Owned files:** `packages/bh_agg/uniq_sets.blood`, `packages/bh_agg/keyed_uniq_merge.blood`, `packages/bh_agg/states.blood` (`Uniq*` sections)
- **Tasks:**
  1. **Fix `U64UniqSet` Double-Probe & Adopt ClickHouse 3-Tier `UniqExactSet` (`Q4, Q8, Q9, Q13`):**
     - **Tier 1 (`Inline8`):** `[u64; 8]` inline fixed array + packed `u32` occupied/count — **zero heap allocation for groups with `≤ 8` distincts!**
     - **Tier 2 (`FlatAoS`):** Single-array open-addressed `Vec<u64>` (`0` = empty + `has_zero: bool`, `wymix` hash, 50% load, **single probe for lookup+insert** — eliminates the double-hash/double-probe bug in `uniq_sets.blood:350-385`!).
     - **Tier 3 (`TwoLevel256`):** Promoted at `> 65,536` distincts; reuse stored/masked bucket without re-hashing on merge where possible.
  2. **Kill `453k` Allocs & `46,699` Futexes on Keyed `COUNT(DISTINCT)` (`Q8, Q9`):**
     - Add a **flat worker-local `(gid, val)` / slab-backed keyed distinct buffer** (or pre-sized inline-8 + per-worker `SlabArena` / flat bucketed `(gid: u32, val: u64)` AoS set when `groups <= 65_536`) so 9,040 groups × 18 workers perform **~18 allocations total instead of 453,225 glibc `malloc` calls** — eliminating futex contention completely and scaling `Q8`/`Q9` from `11.6 cores → ~17 cores`!
  3. **Parallelize `prepare_keyed_uniq_merge` + Scattered Small-Set Merge (`keyed_uniq_merge.blood`):**
     - Parallelize group-set extraction, two-level promotion, and 256-bucket merging across all 18 workers via ClickHouse's **scattered parallel merge** (scatter small single-level sets into flat 256-bucket buffers instead of promoting every small set into a 256-bucket table!).
  4. **Fast 128-Bit `StringUniqSet` (ClickHouse 27.1 Parity, `Q5`):**
     - Hash each string slice directly to **`U128Hash { h0: u64, h1: u64 }`** via fast `wymix128` / `cityhash128` (zero string arena, zero string copies, zero `bytes.eq`!) and deduplicate in a 3-tier `U128UniqSet` (inline-4 → flat AoS `Vec<U128Hash>` → 256-bucket two-level). Matches ClickHouse 27.1's exact `uniqExact(String)` algorithm (`AggregateFunctionUniq.h:168`, collision prob `< 10^-23`).

#### Wave 4B Checkpoint Gate
- Merge all 3 worktrees into `main` and wire `bh_agg` dispatch to `aos_tables` + `string_tables` + `uniq_sets`.
- Local gates: `blood check`, `blood test --all-reaching`, `blood lint` (`0` findings), 1M ClickBench (`43/43`), `200/200` mutants, `0_stateless` v1/v2, `fuzz_diff --seeds 1000`.
- Remote 100M PGO checkpoint (`~/builds/bloodhouse/p4_w4b/`): confirm **`≤ 9.8 s` In-Mem** (already beating ClickHouse 27.1's `10.78 s`!) and **`≤ 11.5 s` 3 GiB Spill** (`Peak RSS ≤ 3.5 GiB`)!

---

### Wave 4C — Adaptive Radix Scatter-Then-Aggregate, L1d 4K Micro-Batches + Selection Vectors, Dynamic TopK Pushdown, Functional-Dependency Pruning, `AggregatingInOrder`, & Volnitsky `LIKE`
**Target:** `~9.2 s → ~7.5–8.8 s` In-Mem | `~10.8 s → ~9.2–10.8 s` 3 GiB Spill
*Delivers the cross-engine breakthroughs from DuckDB, DataFusion, and Polars that push BloodHouse decisively BELOW ClickHouse 27.1 across both slower and already-faster queries.*

Launch **3 parallel `oc-worker` worktrees** (disjoint modules + clear integration seam in `bh_exec`):

#### Worktree 1: `w4c-adaptive-radix-agg`
- **Owned files:** `packages/bh_agg/radix_scatter.blood` (new), `packages/bh_agg/bh_agg_tests.blood` (plus driver hook in `bh_exec` at merge)
- **Tasks:**
  1. **Adaptive Partial-Aggregation Bypass → Direct Radix Scatter-Then-Aggregate (DataFusion + Polars):**
     - Each worker begins in normal thread-local AoS pre-aggregation. After probing `65,536` rows:
       - If `distinct_groups / probed_rows > 0.70` (ultra-high cardinality: `Q32` 100%, `Q18` 56–75%, `Q33/Q34` high-card, `Q31` 100%): flush the tiny 64K pre-agg table into the 256 radix partitions and switch into **Direct Scatter Mode**!
       - **L1-Resident Write-Combine Staging:** Hash each 4K micro-batch with `wymix` and append `(hash_or_key, agg_args)` into tiny per-bucket L1 staging buffers (`32` entries × `256` buckets); flush full staging blocks into contiguous partition buffers (spillable to disk cleanly under 3 GiB budget!).
       - **Zero-Merge Final Phase:** All 18 workers claim disjoint partitions `[0..255]` via atomic `fetch_add(1)` and aggregate each partition **ONCE, lock-free, into a cache-smaller AoS table** (then feed TopK / emit immediately and drop the partition!).
     - Eliminates the second 100M-row hash-table insert/merge on `Q32`, cuts peak RSS ~40–50% on `Q32/Q18/Q33/Q34`, and pushes `Q32` core utilization from `11.27 → ~16+` cores!

#### Worktree 2: `w4c-microbatch-selvec-fd`
- **Owned files:** `packages/bh_exec/bh_exec_planner.blood` (new planner helper module), `packages/bh_exec/bh_exec_selvec.blood` (new selection-vector PREWHERE/expr helper), `packages/bh_types/bh_types.blood` (slice/view micro-batch helpers)
- **Tasks:**
  1. **4,096-Row L1d Micro-Batch Slicing + Zero-Copy `SelectionVector` (`[u16]`) (DuckDB):**
     - Keep 32-mark I/O chunk reads for sequential scan throughput, then slice decoded chunks into **4,096-row L1d-hot micro-batches** (`32 KiB` per `u64` column — fits inside M5 Max's 128 KiB L1d!) through `PREWHERE → eval_expr → hash → agg`.
     - Replace per-stage `take_block` materialization in `scan_chunk_filtered` with a borrowed `sel: [u16]` selection vector (`8 KiB`!). Only materialize/compact columns when selectivity drops `< 10%` before a wide string kernel or final output.
     - Unbox `multiIf` (`>= 4` args) and `CASE WHEN (a AND b)` into zero-alloc typed loops (`Q39`).
  2. **General Functional-Dependency `GROUP BY` Pruning (`bh_exec_planner.blood`, Standard Relational Algebra):**
     - During `build_stream_agg_plan`, analyze `GROUP BY` key expressions: if a key `e_j` is a **pure, deterministic** expression whose referenced columns are a subset of other `GROUP BY` key columns that appear bare (e.g., `GROUP BY a, a - 1, a - 2` or `GROUP BY dt, toYear(dt)`), and `e_j` preserves exact grouping equivalence (provably determined by the base key columns; watch `NaN` / `Nullable` edge cases carefully!):
       - Remove `e_j` from `Aggregator`'s hash keys; evaluate `e_j` **once per distinct output group** during finalization!
     - 100% general relational optimization, preserves exact ClickHouse output types (`Int64` on `Q35`), and turns `Q35` from a 32-byte 4-key table into a 4-byte `Int32` key table (`477 ms → ~80 ms`, beating CH's `160 ms` by **2×**!).
  3. **`AggregatingInOrder` Prefix-Run Streaming Aggregation (ClickHouse + DataFusion `GroupClusteringMode::Partial`):**
     - When `GROUP BY` keys start with a prefix of the table's `ORDER BY` primary key (e.g., `CounterID`, `(CounterID, EventDate)`), and parts/granules are scanned in primary-key order (or per-part sorted runs when non-overlapping), flush/finalize completed prefix runs immediately with tiny cache-resident tables! Accelerates `Q27`, `Q42`, and any primary-key-aligned `GROUP BY`.

#### Worktree 3: `w4c-topk-volnitsky-regex`
- **Owned files:** `packages/bh_exec/bh_exec_topk.blood` (new or TopK section wired at merge), `packages/bh_funcs/bh_funcs_kernels.blood` (`like_plan_into`), `packages/bh_funcs/bh_funcs_regex_fast.blood`
- **Tasks:**
  1. **Shared Atomic Dynamic TopK Filter Pushdown + Granule Reordering (DuckDB + DataFusion — Huge on `Q23–Q26`!):**
     - For `SELECT ... ORDER BY k [ASC|DESC] LIMIT N [OFFSET M]` (non-aggregate TopK):
       - Maintain a shared `CachePadded<Atomic<i64>>` (for numeric/Date/DateTime `k`) and mutex-versioned `StringPrefixBound` (`u64` big-endian 8B prefix + full bound) updated whenever any worker's TopK heap reaches size `N + M` and tightens its worst accepted value.
       - **Sort scan chunks** by granule/part min (for `ASC`) or max (for `DESC`) of `k` so the TopK heap reaches a tight bound in the first few milliseconds!
       - **Push `k <= bound` (or `>=`) into `scan_chunk_filtered`:**
         1. Skip entire granules whose min/max (`primary.cidx` or part stats) cannot beat `bound` (zero decompression, zero I/O!).
         2. **Evaluate `k <= bound` BEFORE expensive `LIKE`/regex predicates** (e.g., on `Q23`, check `EventTime <= bound` before touching `URL.bin` / `URL LIKE '%google%'`!).
     - Store **8–12B inline prefix** in `TopKHeap` for string sort keys (`Q25, Q26`): reject strictly worse strings via 1 `u64` compare without cloning/allocating `str` — eliminates `Q25`'s **851,858 allocs & 838,060 copies**!
  2. **ClickHouse 64 KiB Bigram Volnitsky `LIKE '%needle%'` (`bh_funcs_kernels.blood`):**
     - For whole-column contiguous `LIKE '%needle%'` when `needle.len >= 4 && needle.len < 255 && sc.bytes.len() >= 20_480`:
       - Build a stack/reusable 64 KiB bigram hash table (`[u8; 65536]`, L2-resident!) mapping each 2-byte window in `needle` to `offset + 1`.
       - Scan `sc.bytes` in steps of `needle.len - 1` (skipping `6–10×` faster than byte-by-byte / single-byte `memchr` on long needles!) and advance row index `r` only on candidate hits (`Q20, Q21, Q22, Q23`).
  3. **`Q28` Regex Hoisting (`bh_funcs_regex_fast.blood`):**
     - Hoist `if prog.byte_utf8_safe && is_one` completely outside the row loop into a tight monomorphic leaf with upfront bounds proofs, eliminating per-row branch dispatch & unnecessary capture validation.

#### Wave 4C Checkpoint Gate
- Merge all 3 worktrees into `main` and wire the `bh_exec_impl.blood` hooks cleanly.
- Local gates: `blood check`, `blood test --all-reaching`, `blood lint` (`0` findings), 1M ClickBench (`43/43`), `200/200` mutants, `0_stateless` v1/v2, `fuzz_diff --seeds 1000`, Layer 1 interop.
- Remote 100M PGO checkpoint (`~/builds/bloodhouse/p4_w4c/`): confirm **`≤ 9.0 s` In-Mem** and **`≤ 11.0 s` 3 GiB Spill** (`Peak RSS ≤ 3.5 GiB`)!

---

### Wave 4D — PGO Retraining, Anti-Cheating Audit, Compacted-Parts Study & Final Release Gates

1. **Retrain General Analytical PGO ([scripts/build_pgo.sh](file:///home/al/bloodhouse/scripts/build_pgo.sh)):**
   - Ensure the purely synthetic general analytical training workload exercises the new paths (NEON LZ4, AoS inline `COUNT(*)`, `(salt16|gid32)` multi-agg, 5-submap `StringHashMap`, `KeysAndPackedString`, Perfect Hash, adaptive radix scatter, Volnitsky `LIKE`, Dynamic TopK pushdown, and `U128UniqSet`) with **zero ClickBench table/column names or queries**.
2. **Run ALL 10 Mandatory Release Gates on Final `HEAD`:**

| # | Gate | Command / Criteria |
|---:|---|---|
| 1 | Workspace type & ownership check | `blood check` → exit 0 (on Blood `0.0.22`) |
| 2 | Full unit & `@budget` suite | `blood test --all-reaching --format=compact` → 100% pass (`0` failed/skipped/refused) |
| 3 | Workspace lint | `blood lint packages apps` → `0` findings |
| 4 | Local release binaries | `blood build --release --opt 3 --lto thin` (`dist/bloodhouse-local`, `dist/bloodhouse-server`) built & smoke-tested |
| 5 | Local 1M ClickBench | `oracle/clickbench/run_clickbench.py --scale 1m --format parquet --trace` → **43/43 pass** |
| 6 | Anti-cheating mutants | `oracle/clickbench/fuzz_clickbench_mutants.py --count 200` → **200/200 pass** + verify mutant speedup tracks ClickBench speedup |
| 7 | ClickHouse `0_stateless` | `in_scope_v1.txt` ≥ 171/207, `in_scope_v2.txt` ≥ 176/215, `0` timeouts, `0` regressions |
| 8 | Differential SQL fuzzer | `oracle/fuzz_diff.py --seeds 1000` → `0` regressions |
| 9 | Layer 1 ClickHouse 27.1 interop | Bidirectional Compact, Wide, and sparse Wide `ATTACH PART` + `CHECK TABLE = 1` + exact parity |
| 10 | Remote 100M ClickBench (Both Modes) | `rust-worker`, 18 cores, 909-part `bh_100m_db`: **43/43 pass** (`exact` parity preserved!), **In-Mem `< 9.5 s`** (beating CH 27.1's `10.78 s`), **3 GiB Spill `< 12.0 s`** with **Peak RSS `≤ 3.5 GiB`**, `CHECK TABLE hits = 1`, `0` leftover spill files |

3. **Secondary Apples-to-Apples Compacted-Parts Reference Study (Optional/Non-Destructive):**
   - Copy `bh_100m_db` to a scratch dir on `rust-worker`, run `OPTIMIZE TABLE hits` to merge 909 L0 parts down to ~30–40 parts (matching CH's 39 parts), benchmark, and publish BOTH the official 909-part numbers and the compacted-parts reference in `oracle/clickbench/report_100m_p4.md` (then delete the temporary DB copy).

---

## 5. Projected Phase 4 Scoreboard Trajectory (100M ClickBench, 18 Cores, 909 Parts)

| Query Bucket | P3 Final (0.0.19) | After W4A | After W4B | After W4C+PGO | Stock CH 27.1 | P4 vs CH |
|---|---:|---:|---:|---:|---:|---:|
| High-Card `GROUP BY` (`Q16–18, Q32–35`) | `5.86 s` | `5.10 s` | `3.15 s` | **`2.20–2.60 s`** | `3.00 s` | **0.73–0.87× (WIN)** |
| Med-Card `GROUP BY` (`Q12–15, Q30–31`) | `2.11 s` | `1.80 s` | `1.30 s` | **`1.05–1.20 s`** | `1.47 s` | **0.71–0.82× (WIN)** |
| `COUNT(DISTINCT)` (`Q4, Q5, Q8, Q9`) | `1.58 s` | `1.40 s` | `0.85 s` | **`0.75–0.90 s`** | `0.99 s` | **0.76–0.91× (WIN)** |
| `Q28` (`REGEXP_REPLACE`) | `1.18 s` | `0.95 s` | `0.78 s` | **`0.65–0.75 s`** | `0.79 s` | **0.82–0.95× (WIN)** |
| String Scans & TopK (`Q20–27, Q39`) | `2.86 s` | `1.95 s` | `1.70 s` | **`1.20–1.45 s`** | `2.60 s` | **0.46–0.56× (BIG WIN)** |
| Already-Faster 16 (`Q0–3, Q6–7, Q10–11, Q19, Q29, Q36–42`) | `1.61 s` | `1.20 s` | `1.10 s` | **`0.95–1.10 s`** | `1.93 s` | **0.49–0.57× (BIG WIN)** |
| **Total (24 GiB In-Memory)** | **`15.20 s`** | **`~12.4 s`** | **`~8.9 s`** | **`~7.5–9.5 s`** | **`10.78 s`** | **Beats CH by ~12–30%!** |
| **Total (3 GiB External Spill)** | **`16.78 s`** *(6.37 GiB)* | **`~13.0 s`** *(≤3.5 GiB)* | **`~10.5 s`** *(≤3.5 GiB)* | **`~9.5–11.5 s`** *(**≤ 3.5 GiB**)* | — | **Near CH In-Mem!** |
