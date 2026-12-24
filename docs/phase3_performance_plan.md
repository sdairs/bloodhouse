# BloodHouse Phase 3 Performance Plan — Closing the 100M-Row ClickBench Gap to ClickHouse 27.1

> **Handoff Document for Autonomous Agent / Swarm Execution**
> **Repository:** `/home/al/bloodhouse` (base commit: `main` @ `b041834`)
> **Language / Toolchain:** Blood `0.0.19` (`--release --opt 3 --lto thin` + PGO in Wave 3C)
> **Objective:** Cut 100M-row ClickBench (`99,997,497` rows × 105 cols, 18 cores) from **51.04 s → < 14 s** (stretch target **8.5–11.5 s**, matching or beating ClickHouse 27.1's **10.78 s** total) in 24 GiB In-Memory mode, and **79.80 s → < 25 s** in 3 GiB External Spill mode — with **zero query-specific shortcuts** and **100% pass** on every correctness, interop, mutant, and fuzzer gate.

---

## 1. Environment, Baseline & Preloaded Benchmark State

### Hosts
| Host | Specs | Role |
|---|---|---|
| Local (`clickhouse-blood`) | Linux aarch64, glibc 2.39, 14 cores, Blood `0.0.19`, Clang 18 | Primary repo (`/home/al/bloodhouse`), `oc-worker` worktrees, local `blood check`/`test`/`lint`, 1M ClickBench, mutants, `0_stateless`, `fuzz_diff`, local release binaries (`dist/`) |
| Remote (`ssh rust-worker`) | 18-core Apple M5 Max Linux VM, **47 GiB RAM**, 1.2 TB disk, Ubuntu 26.04 / glibc 2.43, `~/.blood/bin/blood` (`0.0.19`), Clang 21 | 100M ClickBench benchmarks & profiling. **Do not copy `rust-worker` binaries to local** (glibc 2.43 vs 2.39). |

### Preloaded 100M State on `rust-worker`
- BloodHouse DB: `~/data/clickbench/bh_100m_db` (15 GiB Wide MergeTree, **910 active parts**, `99,997,497` rows, `CHECK TABLE hits = 1`)
- ClickHouse 27.1 DB & cached reference outputs: `~/data/clickbench/ch_100m_db` (22 GiB), `~/data/clickbench/oracle_100m_ref/`
- Repeatable benchmark runner: `oracle/clickbench/bench_100m_remote.sh`
- Wave 4E baseline report & JSON traces: `oracle/clickbench/report_100m.md` and `rust-worker:~/builds/bloodhouse/bench100m/report_100m.json`

### Wave 4E Baseline Scoreboard (100M ClickBench, 43/43 Pass, 18 Cores)
| Configuration | Total (s) | Median (ms) | Max (ms) | Peak RSS (GiB) | vs CH 27.1 Total | vs CH 27.1 Median |
|---|---:|---:|---:|---:|---:|---:|
| BloodHouse Wave 4E (24 GiB In-Mem) | **51.04** | **672.4** | **9,785.3** | **15.66** | 4.74× | 3.74× |
| BloodHouse Wave 4E (3 GiB Spill) | **79.80** | **675.0** | **13,621.7** | **4.54** | 7.40× | 3.76× |
| Stock ClickHouse 27.1 (18 cores) | **10.78** | **179.6** | **789.0** | — | 1.00× | 1.00× |

Already beating ClickHouse 27.1 on 7 queries: **Q0** (`17.5` vs `98.9 ms`), **Q19** (`118.2` vs `135.0 ms`), **Q37** (`117.5` vs `134.0 ms`), **Q38** (`106.7` vs `138.8 ms`), **Q40** (`106.0` vs `136.8 ms`), **Q41** (`103.5` vs `106.3 ms`), **Q42** (`86.3` vs `125.9 ms`).

---

## 2. Verified Root-Cause Diagnosis (Where the 40.26 s Gap Lives)

Every bottleneck below was verified directly from source inspection and `rust-worker:~/builds/bloodhouse/bench100m/report_100m.json`. Note that in `bh_trace`, `io_read_ns` and `prewhere_ns` are summed across all 18 worker threads, whereas `aggregate_ns` is wall time of the parallel aggregation phase; `trace_tot - agg` exposes serial `plan_scan` startup time.

| # | Bottleneck | Affected Queries | W4E In-Mem | CH 27.1 | Gap | Verified Code Locations & Trace Proof |
|---|---|---|---:|---:|---:|---|
| **1** | **Per-row `str` + `PikeWork` + `Captures` allocs in `REGEXP_REPLACE`** | Q28 | `9.79 s` | `0.79 s` | `9.00 s` (22.3%) | `packages/bh_funcs/bh_funcs_regex_fast.blood:170-234`: `regex_replace_into` calls `std.text.from_utf8_lossy(hay)` (new `str` per row!) + `m.captures(hs)` (allocates `PikeWork` + `Captures` per row). **51.59M allocs / 16.61 GB heap**. `pinfo.pre` is computed on line 384 and never called. `column_of_field` also materializes 65,536 copies of pattern & template per chunk (~3.2 GB). |
| **2** | **`@budget` disabling inlining + closure-per-row arithmetic + 90× block cloning** | Q29 (+ all arith/cmp) | `7.32 s` | `0.10 s` | `7.22 s` (17.9%) | `packages/bh_funcs/bh_funcs_kernels.blood:46-78`: `@budget(max_heap_allocs: 0)` is placed on hot production kernels (`arith_i64_apply`, `cmp_*_into`, etc.). Per `blood guide perf`, **`@budget` stops inlining**, turning `fa`/`fb`/`apply`/`push` closures into ~27B indirect calls. `is_const_i64` scans 65k rows per expr. `bh_exec_impl.blood:4884-4923` (`eval_chunk_expr`) calls `block.clone_block()` 90×/chunk; `column_of_field` (`L618`) pushes 65k `Field`s 89×/chunk (**23.02 GB heap**). `bh_agg/states.blood:801-820` copies each column via `extract_i64_values` + allocates `gids` zeros instead of register accumulation. |
| **3** | **Boxed `eval_comparison` bypassing Wave 4E's `try_compare`** | Q1, Q7, Q10–Q14, Q22, Q24–Q28, Q30–Q31, Q36–Q42 | *(spread across 20 queries)* | — | `~4–5 s` | `packages/bh_exec/bh_exec_impl.blood:1766-1770` calls boxed `eval_comparison` (`L574-605`), NOT `bh_funcs.eval_scalar`! Every `<> ''`, `=`, `<`, `>=` calls `get_field(r)` + `compare_typed_values` + `push_field` per row (allocating 100M `str`s on `URL <> ''` in Q27: `16.37 s` Prewh CPU, 9.09M allocs; `Referer <> ''` in Q28: `7.08 s` Prewh CPU; `SearchPhrase <> ''`: `3.5–5.7 s` Prewh CPU each!). |
| **4** | **`ColumnData.take_indices` cloning whole column + boxed `AND`/`IF` cloning blocks** | Q1, Q7, Q10–Q14, Q19–Q28, Q30–Q31, Q39 | *(Q22: `1.80 s`, Q39: `0.48 s`)* | — | `~2–3 s` | `packages/bh_types/bh_types.blood:716-785`: `take_indices` starts with `let owned = cd.clone()` (clones entire 10+ MB string columns before indexing!) and pushes into unreserved `Vec`s. `bh_exec_impl.blood:1621-1685` (`eval_short_circuit_logical`) and `L1450-1515` (`eval_if_expr`) call `subset_ctx` → `take_block(ctx.block.clone_block())` + box every row (Q22: `15.04 GB` heap, `30.16 s` Prewh CPU; Q39: `443,802` buffer copies). |
| **5** | **Serial 910-part `plan_scan` + 1,527× (and 12,214×) `.cmrk2` re-parsing** | All 42 table queries (esp. Q1–3, Q6–7, Q19–27, Q36–42) | `~2.4 s` startup + `~3–5 s` scan | — | `~6–7 s` | (a) `bh_100m_db` has 910 parts; `bh_mergetree.blood:186-240` loads all 910 parts × 6 files serially on 1 thread (**52.5–61.7 ms on EVERY query** = `~2.4 s` total!). (b) `bh_mergetree.blood:251-295` (`read_chunk_impl`) + `reader.blood:977-1025` re-read `.table_spec`, parse 105-col `columns.txt`, and **re-read + decompress + parse entire `.cmrk2` files on every 8-granule chunk** (1,527×/query — and **12,214×** in Q23 because `LateMat` Stage 1 splits into 1-mark chunks at `bh_exec_impl.blood:6510-6523`!). |
| **6** | **Uncached 2-`pread` block reader + `bh_codec` temp alloc/copy + byte-wise `cityhash`** | All 42 table queries (esp. string scans: Q20–23, Q27, Q33–34) | *(25 GB comp / 130 GB uncomp)* | — | `~3–4 s` | `reader.blood:304-335` (`ensure_decoded_block_raw`) does 2 `pread`s + 5 heap allocs + 3 copies per 64 KiB block instead of cached `std.ReadMap` (`mmap_ro_fd`). `bh_codec.blood:116-152` allocates a fresh `tmp: Vec<u8>` + extra copy per block instead of `lz4.decompress_block_slice`. `bh_hash.blood:53-73` (`fetch64`) does 8 byte-indexed loads + shifts instead of `std.bytes.load_u64_le`. `bh_types.read_column_data_native` uses unreserved `Vec`s; `append_wide_granule` re-copies every granule. |
| **7** | **High-card `GROUP BY`: no constant-key strip, `KeyComposite` double-storage, double-hashing, 8-thread merge cap, boxed TopK** | Q16–Q18, Q32–Q35, Q12–Q15, Q30–Q31 | `17.43 s` *(spill: `39.7 s`)* | `3.84 s` | `13.59 s` (33.8%) | (a) Q34 (`3.78 s`, **16.0 GiB RSS**) does not strip constant `GROUP BY 1` → `KeyComposite` (double storage `arena` + `out_cols`, **2× RSS** vs Q33's 8.0 GiB). (b) Q35 (`1.34 s`, 4× `Int32` = 16B) & Q16–Q18 (`4.98 s`, `(Int64, [UInt8,] String)`) fall into `KeyComposite`. (c) `bh_agg.blood:250-305` (`update_two_level`) hashes every row twice, allocates 256 `Vec`s/chunk, and gathers arg columns via `col_take_indices`. (d) `bh_exec_impl.blood:5672-5676` caps bucket merge at **8 threads** (4 spilled) on 18 cores. (e) `bh_exec_impl.blood:5535-5555` allocates a `Vec<Field>` for **every group** (100M groups in Q32!) before `heap.accepts`. |
| **8** | **`COUNT(DISTINCT)` regression (`U64FlatSet` 2-cache-miss + serial 18-way merge; `UniqS` string clones)** | Q4, Q5, Q8, Q9, Q10, Q11 | `5.65 s` | `1.34 s` | `4.31 s` (10.7%) | (a) `states.blood:79-162`: `U64FlatSet` stores separate `slots` + `keys` (2 cache misses/probe, 70% load, regressed Q4 `1003 → 1625 ms` vs Wave 4D's SwissTable `Set<i64>`) AND `finalize_aggs_core:5603` merges all 18 workers **serially on 1 thread**. (b) `states.blood:1118-1135`: `.UniqS` calls `extract_str_values` + `.clone()` per row into `Set<str>` (**8.66M allocs** on Q5). |
| **9** | **No multi-step ordered PREWHERE & no size-stream subcolumn pushdown** | Q22, Q27, Q21, Q23 | `Q22: 1.80 s`, `Q27: 1.16 s` | `Q22: 0.53 s`, `Q27: 0.18 s` | `~2.2 s` | Q22 reads all 22 GB of `Title`+`URL`+`SearchPhrase` in Stage 1 instead of filtering `SearchPhrase <> ''` (87.6% selective) → `Title LIKE` on 12.4% rows → `URL NOT LIKE` only on surviving granules. Q27 reads 10.2 GB of `URL.bin` bytes when `URL <> ''` and `AVG(length(URL))` only require `URL.size.bin` (800 MB). |
| **10** | **Boxed `TopKHeap` on non-aggregate `ORDER BY ... LIMIT`** | Q23–Q26 | `2.57 s` | `0.78 s` | `~1.4 s` | `bh_exec_impl.blood:7235-7285` (`eval_order_keys_nonagg`) & `L6190-6205` box every filtered row into `Vec<Field>`, transpose with `.clone_field()`, and allocate per-row keys for `heap.accepts` (Q24–Q26: **700k–785k buffer copies**, 4.4M–7.9M allocs each). |
| **11** | **No `ReadInOrder` early termination & no PGO build** | Q23–Q26, Q42, all queries | — | — | `~1–2 s` | No `ReadInOrder` prefix early-stop; release build uses `--opt 3 --lto thin` without `--pgo generate`/`use`. |

---

## 3. Non-Negotiable Engineering Laws & Swarm Hygiene

1. **Zero Cheating / Strict Generality:**
   - Never hardcode query text, table names, column names (`hits`, `URL`, `Referer`, `ResolutionWidth`, `UserID`), regex patterns, or magic ClickBench thresholds.
   - Every optimization must be a general relational/storage/execution technique (identical in spirit to ClickHouse 27.1) and must accelerate **mutated queries** in `fuzz_clickbench_mutants.py --count 200` equally.
   - Do **not** skip ClickHouse block checksum verification by default during reads; keep `bh_codec` checksum integrity intact (fast `load_u64_le` `cityhash128` makes verification cheap).
2. **Exact Semantic Parity:**
   - **Q17 (`GROUP BY ... LIMIT 10` without `ORDER BY`):** `oracle_100m_ref/q17.tsv` has deterministic key-ordered rows. Keep deterministic key-order emission when `ORDER BY` is absent so `exact` verdict is preserved across all tests and `0_stateless`.
   - **UTF-8 & Regex:** Byte-level fast paths must match RE2/ClickHouse semantics on both valid ASCII/UTF-8 and invalid UTF-8 inputs (use ClickHouse's `saw_non_ascii` + UTF-8 fallback strategy).
   - **Nullable & Overflow:** Preserve ClickHouse `Nullable` propagation, `NaN` sort ordering (`NULL`/`NaN` grouped), signed/unsigned arithmetic wrapping/widening, and LIKE escape rules (`\%`, `\_`, `\\`; unknown `\x` literal; trailing `\` rejected).
   - **Layer 1 Interop:** Preserve 100% bidirectional ClickHouse 27.1 Compact & Wide part compatibility (`ATTACH PART`, `CHECK TABLE = 1`, sparse Wide streams).
3. **Blood `0.0.19` Performance Rules:**
   - **NEVER put `@budget(...)` on production functions** — `@budget` disables inlining! Put `@budget(max_heap_allocs: 0)` ONLY on private test wrapper functions in `*_tests.blood`.
   - Use `@overflow(wrap)` on hash/wrapping integer loops; keep default `@overflow(trap)` where overflow checks are semantically required.
   - Prefer `std.sys.Fs.mmap_ro_fd` (`std.ReadMap.view_of()`), `lz4.decompress_block_slice`, `std.bytes.load_u64_le`, `std.simd.*` (`u8x16`, `i32x4`, `i64x2`, `boolx16.bitmask()`), `Vec.with_capacity`, and `std.mem.replace`/`take` over cloning.
   - Follow `blood` skill syntax (`let x = ...` mutable without `mut`, `pub`/`priv`, no `/* */` comments, one statement/line, `f(mut x)` / `f(move x)`).
4. **Parallel Swarm Execution Rules (`oc-worker`):**
   - Dispatch implementation work via parallel `oc-worker` worktrees (`-w <name>`) with **strictly disjoint file ownership** per wave.
   - Every worker must run `blood test <touched_pkg>` + `blood check` + `blood lint` and **commit** its verified changes on its worktree branch.
   - Orchestrator reviews each worker commit via `git show` / `git diff`, merges clean branches into `main`, resolves any cross-wave integration glue, and runs the wave checkpoint gate before starting the next wave.
   - Remote benchmarks on `rust-worker` must use an isolated build dir (e.g. `~/builds/bloodhouse/p3_w3a/`).

---

## 4. Wave-by-Wave Implementation Plan

### Wave 3A — Storage, Codec, Hashing, Zero-Copy `bh_types` & Kernel Inlining
**Target:** `51.04 s → ~32–35 s` In-Mem | `79.80 s → ~54–58 s` 3 GiB Spill | Median `672 ms → ~320 ms`

Launch **4 parallel `oc-worker` worktrees** (zero file overlap):

#### Worktree 1: `w3a-hash-codec`
- **Owned files:** `packages/bh_hash/bh_hash.blood`, `packages/bh_hash/*_tests.blood`, `packages/bh_codec/bh_codec.blood`, `packages/bh_codec/*_tests.blood`
- **Tasks:**
  1. In `bh_hash/bh_hash.blood`: replace manual byte-shift `fetch64` / `fetch32` (`L53-73`) with `std.bytes.load_u64_le(data, off)` and `std.bytes.load_u32_le(data, off)`. Keep `@inline` and `@overflow(wrap)`. Verify bit-exact equivalence on all existing `CityHash64`, `CityHash128`, `HashingBuf`, and `SipHash128` test vectors.
  2. In `bh_codec/bh_codec.blood`:
     - Add `pub fn decompress_block_into_vec(src: [u8], verify_checksum: bool, mut out: Vec<u8>) -> u64 fails { Error }`: parses 25-byte header, optionally verifies `cityhash128`, resizes `out` (`out.clear(); out.resize_u8(uncompressed_size, 0u8)` or `write_spare` if supported) and calls `lz4.decompress_block_slice(payload, mut out.slice_mut(0u64, uncompressed_size))` directly — **zero temp `Vec<u8>` allocation and zero extra `memcpy`**. Support `METHOD_NONE` (direct copy) and `METHOD_ZSTD` (`zstd.decompress_into` directly into `out`).
     - Update `decompress_payload` to also avoid the temp `Vec` when feasible, and add `pub fn compress_block_with_scratch(src: [u8], codec: Codec, mut scratch: lz4.CompressScratch, mut out: std.bytes.Bytes) -> () fails { Error }`.
  3. Add `@budget(max_heap_allocs: 0)` test wrapper verifying warm-buffer `decompress_block_into_vec` performs 0 heap allocations on LZ4 blocks.

#### Worktree 2: `w3a-types-zerocopy`
- **Owned files:** `packages/bh_types/bh_types.blood`, `packages/bh_types/*_tests.blood`
- **Tasks:**
  1. Fix `ColumnData.take_indices(cd: ColumnData, idxs: [u64]) -> ColumnData` (`L716-785`):
     - **Remove `let owned = cd.clone()`.** Pattern-match `cd` by borrow directly.
     - Pre-allocate `Vec.with_capacity(idxs.len())` for every fixed-width type and `Nullable` null map.
     - For `.String(sc)`: pass 1 sums `sc.offsets[idx + 1] - sc.offsets[idx]` across `idxs`; allocate `offsets = Vec.with_capacity(idxs.len() + 1)` and `bytes = Vec.with_capacity(total_bytes)` once, then copy spans.
  2. Fix `concat_column_data` (`L809+`): remove `a.clone()` / `b.clone()` whole-column copies; add `pub fn ColumnData.append_from(mut dst: ColumnData, src: ColumnData)` that reserves once and bulk-extends `dst` (for `StringColumn`, single `bytes.push_bytes(src.bytes.view_of())` + shifted offset loop).
  3. Fix `read_column_data_native` (`L1459-1650`) and `read_string_with_sizes` (`L1660-1682`):
     - Pre-reserve exact `Vec.with_capacity(rows)` for every numeric/date/null type and `offsets = Vec.with_capacity(rows + 1)`.
     - Add `pub fn append_column_data_native(src: [u8], pos: u64, dt: DataType, rows: u64, mut dst: ColumnData) -> u64 fails { Error }` so callers can decode granules directly into a pre-reserved output column without creating per-granule temporary `ColumnData`.
  4. Add fast typed builders:
     - `pub fn StringColumn.with_capacity(rows: u64, byte_cap: u64) -> StringColumn`
     - `pub fn ColumnData.with_capacity(dt: DataType, rows: u64) -> ColumnData`
     - `pub fn ColumnData.fill_from_field(dt: DataType, f: Field, rows: u64) -> ColumnData` (uses `Vec.filled(rows, typed_val)` / single-alloc repeated string bytes — zero per-row `Field` boxing or cloning).
  5. Add unit & allocation-budget tests in `bh_types_tests.blood`.

#### Worktree 3: `w3a-mergetree-reader`
- **Owned files:** `packages/bh_storage/bh_storage.blood`, `packages/bh_part_format/bh_part_format.blood`, `packages/bh_mergetree/*.blood`
- **Tasks:**
  1. **Part, Mark & `mmap` Cache in `MergeTreeLayer` (`bh_mergetree.blood`):**
     - Add a thread-safe cache (`Shared<Mutex<PartCache>>`) storing:
       - `TableSpec` per `"db/table"`
       - `LoadedPart` metadata (`columns`, `col_dtypes`, `substreams`, `rows`, `primary`, `is_wide`, `with_size_stream`) per part dir
       - Parsed `Vec<bh_part_format.Mark>` per `(part_dir, stream_name)`
       - Open `std.ReadMap` (`std.sys.Fs.mmap_ro_fd` + `advise(MmapAdvice.Sequential)`) per `.bin` path — wait: check `std.ReadMap` ownership/sharing in Blood (`ReadMap` is `linear`, so either wrap each `ReadMap` in `Shared<ReadMap>` or `Shared<Mutex<...>>` or keep a `ReadMap` cache per worker / shared read-only map; verify `std.ReadMap` + `Shared` with `blood show std.ReadMap`! If `ReadMap` cannot be shared lock-free, fallback cleanly to caching a raw `fd: i32` + single `pread` into reusable worker `Bytes`, OR `Shared<ReadMap>` if `Shared.new` accepts linear types with `view`!).
     - Invalidate affected table entries on `create_table`, `drop_table`, `insert`, `optimize`, `optimize_deduplicate`, `truncate_table`, `attach_part`, `detach_part`.
  2. **Parallel `plan_scan` (`bh_mergetree.blood:186-240`):**
     - When `names.len() >= 4`, load uncached part metadata & run `select_granules_with_in` in parallel via `std.tasks.for_n_bounded` (using available tasks/threads), preserving deterministic part ordering in the output `chunks` list.
     - Skip reading/parsing `primary.cidx` when `bounds.len() == 0 && in_sets.len() == 0`.
     - Dynamic `CHUNK_MARKS`: use `CHUNK_MARKS = 32` when total selected marks across the table `>= 512`, `16` when `>= 128`, else `8` (reduces per-chunk overhead 4× on 100M scans while preserving fine granularity on small/selective queries).
  3. **Zero-Copy Wide & Compact Block Decoding (`reader.blood`):**
     - Eliminate per-chunk `.table_spec`, `columns.txt`, `columns_substreams.txt`, and `.cmrk2` reloads by reading from the cache.
     - Eliminate 2-`pread` + 5-alloc `ensure_decoded_block_raw`: read compressed block slice directly from `ReadMap` (or single `pread` into reusable `frame_buf`), and decompress directly into a reusable `BlockCache.data: Vec<u8>` (keep compatibility with `bh_codec.Codecs`; after Wave 3A merge, wire `bh_codec.decompress_block_into_vec` directly!).
     - Pre-compute total rows across `[mark_start, mark_end)`, pre-reserve output `ColumnData`, and decode granules directly into `out_data` (eliminating `append_wide_granule` temporary `ColumnData` allocation + extra copy!).
     - Keep `bh_part_format.parse_cmrk2` fast (pre-reserve `Vec.with_capacity(n_marks)`).
  4. **Size-Stream Subcolumn Support (`__size__:<col>`):**
     - Define convention `pub const SIZE_SUBCOL_PREFIX: str = "__size__:"` in `bh_storage`.
     - In `read_wide_part_range` / `read_wide_column_range` (and Compact/Memory fallback): when a projected column name starts with `"__size__:"`, resolve the base `String` column `<col>`:
       - On Wide parts (non-sparse): open/read **ONLY** `<col>.size.bin` + `<col>.size.cmrk2` and return `.UInt64` lengths directly — **never opening or decompressing `<col>.bin`**!
       - On sparse Wide parts / Compact / Memory parts: read base column and return its `UInt64` lengths (`offsets[i+1] - offsets[i]`).
  5. Add tests for cache invalidation (insert/drop/truncate/detach/attach), parallel `plan_scan`, and `__size__:<col>` parity on Wide, sparse Wide, Compact, and Memory parts.

#### Worktree 4: `w3a-kernels-fix`
- **Owned files:** `packages/bh_funcs/bh_funcs_kernels.blood`, `packages/bh_funcs/bh_funcs_impl.blood`, `packages/bh_funcs/bh_funcs_tests.blood`
- **Tasks:**
  1. **Remove `@budget(max_heap_allocs: 0)` from EVERY production function** in `bh_funcs_kernels.blood` (keep `@budget` strictly inside private test wrappers in `bh_funcs_tests.blood`).
  2. **Replace closure-based per-row loops** (`arith_i64_apply`, `arith_u64_apply`, `arith_f64_apply`, `cmp_*_into`) with **direct typed slice loops** (zero indirect calls!). Add `@inline` + `@overflow(wrap)` fast paths for common combinations (`col_slice op scalar` and `col_slice op col_slice` across `i8/i16/i32/i64/u8/u16/u32/u64/f32/f64/Date/DateTime`), using `std.simd` (`i32x4`, `i64x2`, `u8x16`) for hot 32/64-bit arithmetic and 8/16/32/64-bit comparisons.
  3. **Fast O(1) constant detection:** Check first, mid, last elements first, and add `const_hint` / fast loop without closure dispatch.
  4. **Contiguous-Buffer SIMD `LIKE '%needle%'` (`like_plan_into` `.Contains`):**
     - When `rows >= 256` and `m > 0` and `sc.bytes.len() >= m`: run `regex.fast_lit_find_from` over the **entire contiguous `sc.bytes` buffer** in one streaming pass! Track the current row pointer `r` monotonically against `sc.offsets`: when a hit lands at byte `hit`, advance `r` until `sc.offsets[r + 1] > hit`; if `hit + m <= sc.offsets[r + 1]`, mark `out[r] = 1` (or `0` if inverted) and jump search cursor directly to `sc.offsets[r + 1]`! (Handles boundary-straddling false hits cleanly by advancing `from = sc.offsets[r + 1]` when `hit + m > sc.offsets[r + 1]`.)
     - Add exhaustive unit tests covering hits at string start, string end, multiple hits per row, hits straddling row boundaries, empty strings, and `NOT LIKE`.
  5. **Unboxed `if`, `and`, `or`, `not`, `minus` (including unsigned underflow):**
     - Ensure `try_eval_unboxed` supports unboxed `if(UInt8, T, T)` for all scalar & `String` columns (no `Field` boxing), `u8x16` SIMD `and`/`or`/`not`, and unboxed `minus`.

#### Wave 3A Integration & Checkpoint Gate
1. Merge all 4 worktrees into `main`. Wire `reader.blood` to call `bh_codec.decompress_block_into_vec` and `bh_types.append_column_data_native`.
2. Run local gates: `blood check`, `blood test`, `blood lint` (`0` workspace findings), 1M ClickBench (`43/43`), `fuzz_clickbench_mutants.py --count 200` (`200/200`), `0_stateless` v1/v2, Layer 1 interop.
3. Run 100M checkpoint on `rust-worker` (`~/builds/bloodhouse/p3_w3a/`): confirm `total ≤ 36 s` In-Mem, `plan_scan < 5 ms`, and 0 regressions.

---

### Wave 3B — Zero-Alloc Regex Engine (`Q28`), Next-Gen Aggregation (`Q4–5, Q8–9, Q16–18, Q32–35`), & Execution Pipeline (`Q20–27, Q29, Q39`)
**Target:** `~33 s → ~11–14 s` In-Mem | `~55 s → ~22–28 s` 3 GiB Spill | Median `~320 ms → ~150–190 ms`

Launch **3 parallel `oc-worker` worktrees** (zero file overlap; agree on the exact `bh_agg` public API additions listed below before dispatch so `w3b-agg-engine` and `w3b-exec-pipeline` compile cleanly together):

#### Cross-Worktree API Contract (`bh_agg` ↔ `bh_exec`)
- `bh_agg.Aggregator.has_parallel_uniq_merge(agg: Aggregator) -> bool`
- `bh_agg.Aggregator.merge_uniq_parallel(mut aggs: Vec<Aggregator>, bucket: u64) -> bh_agg.UniqBucketShard` (or `Aggregator.extract_uniq_bucket(mut agg, bucket: u64)` + `UniqBucketShard.merge_from` + `Aggregator.finish_uniq_buckets(mut dst, shards)`) so `bh_exec` drives 18-thread parallel `COUNT(DISTINCT)` bucket merging via `std.tasks.for_n_bounded` (keeping `bh_agg` free of `std.tasks.Tasks` dependency, matching existing 256-bucket architecture!).
- `bh_agg.Aggregator.update_block_spillable(...)` signature stays unchanged.

#### Worktree 1: `w3b-regex-engine`
- **Owned files:** `packages/bh_funcs/bh_funcs_regex_fast.blood`, `packages/bh_funcs/bh_funcs_tests.blood`
- **Tasks:**
  1. **General Zero-Alloc Linear-Capture Bytecode Engine** (pure-Blood equivalent of ClickHouse `RegexpJIT`):
     - Compile constant patterns in the linear-capture subset into a flat `Vec<RxOp>`:
       - `AnchorStart` (`^`), `AnchorEnd` (`$`)
       - `Lit { off, len }` (literal byte run in a pattern byte buffer)
       - `OptByte(u8)` (`x?`), `OptLit { off, len }` (`(?:lit)?`)
       - `ByteClass { bits: [u64; 4], min: u64, max: u64 }` (`[...]` / `[^...]` / `.` / `\d` / `\w` / `\s` with `*`, `+`, `?`, `{m,n}`)
       - `NotBytePlus(u8)` / `NotByteStar(u8)` (specialized for single-excluded-byte classes like `[^/]+` — **uses `std.simd.u8x16` SIMD 16-byte scan** to find the delimiter byte!)
       - `DotStarToEnd` (`.*$` when anchored to end — O(1) jump `pos = hay.len`!)
       - `CapStart(u8)`, `CapEnd(u8)` (writes into fixed stack array `[u64; 20]` — up to 10 capture groups!)
       - Simple `Alt` / deterministic backtracking for bounded optional/greedy sequences when followed by a literal or end anchor.
     - Execute **directly on `[u8]`** with **ZERO heap allocations per row** and **ZERO `from_utf8_lossy` copies**!
     - Track `saw_non_ascii: bool` during wildcard / negated-class matching; ONLY if `saw_non_ascii && !std.bytes.validate_utf8(hay)` (rare invalid UTF-8 input), fall back to `pkg/regex` code-point `Pike` for that single row — guaranteeing 100% RE2/ClickHouse parity!
     - Pre-reserve output `StringColumn` (`offsets`: `rows + 1`, `bytes`: `sc.bytes.len()`), and emit replacement pieces directly via `out.bytes.push_bytes(...)`.
  2. **Zero-Copy Fallback for Arbitrary Patterns:**
     - For patterns outside the linear-capture subset:
       - Call `regex_pre_ok(pinfo.pre, hay)` BEFORE running the matcher (fixes the unused `pinfo.pre` bug on L384!).
       - Use `regex.PcreMatcher.captures_at_scratch(hay, pos, mut sc)` (or `Pike` + reusable `PikeWork`) directly on `[u8]` — **eliminating `from_utf8_lossy(hay)`**!
  3. Add differential & `@budget(max_heap_allocs: 0)` tests in `bh_funcs_tests.blood` covering `replaceRegexpAll`, `replaceRegexpOne`, `extract`, `match`, non-ASCII UTF-8, invalid UTF-8, zero-length matches, optional groups, multiple capture groups, and non-matching rows.
  - **Expected impact:** Q28 `9.79 s → ~0.45–0.70 s` (51.6M allocs → < 50k).

#### Worktree 2: `w3b-agg-engine`
- **Owned files:** `packages/bh_agg/*.blood`
- **Tasks:**
  1. **Replace `U64FlatSet` with Inline-Probing Two-Level `U64UniqSet` (`states.blood`):**
     - Single-array open-addressed hash table (`slots: Vec<u64>` with `0` as empty sentinel + `has_zero: bool`, 50% max load factor → 1 cache miss/probe; inline `[u64; 8]` small-set optimization for groups with ≤ 8 distinct values!).
     - Above 4,096 distinct keys, promote to **256-bucket two-level `U64UniqSet`** (bucket by `(mix64(x) >> 56) & 255`).
     - Expose bucket extraction/merge API (`extract_uniq_bucket` / `merge_uniq_bucket_shards`) so `bh_exec` merges all 18 workers' `COUNT(DISTINCT)` sets across 18 threads in parallel!
  2. **Zero-Alloc Two-Level Arena `StringUniqSet` (`states.blood`):**
     - Replace `Set<str>` + `extract_str_values` + per-row `.clone()` in `.UniqS` with an **arena-backed `StringHashSet`** (`arena: Vec<u8>`, `offsets/lens/hashes/slots`, 50% max load, promoting to 256-bucket two-level above 4,096 distinct strings, with parallel 256-bucket merge!).
     - Reads `sc.get_view(r)` directly without allocating `str`, hashes with fast `bh_hash.cityhash64`, 100% mathematically exact (zero hash-collision risk!).
  3. **New Specialized Key Tables (`tables.blood`, `bh_agg.blood`, `spill.blood`):**
     - **`KeyFixed128`:** Selected whenever `key_types.len() >= 2` and all keys are non-nullable fixed-width scalars totaling `<= 16` bytes (packs directly into `(u64, u64)` via bit shifts — covers 2/3/4-column int keys like Q35 `4× Int32`, Q32 `(Int64, Int32)`, Q30/31, Q40/41 with zero arena and zero tag-byte encoding!).
     - **`KeyIntString`:** Selected whenever there are 1–2 non-nullable fixed-width scalars (total `<= 8` bytes, packed into one `u64`) plus 1 non-nullable `String` key (in any column order — remember original positions for `finalize`!). Covers Q11, Q14, Q16, Q17, Q18 with zero `KeyComposite` encoding and zero duplicate storage!
     - **Remove `out_cols` duplicate storage from `KeyComposite`:** Decode key columns directly from `arena` only during `finalize_parts` (**halves RSS** for arbitrary composite keys!).
  4. **Single-Pass Two-Level Hash & Insert (`bh_agg.blood`, `tables.blood`, `states.blood`):**
     - In `update_two_level`, precompute row hashes ONCE into a reusable scratch `Vec<u64>`, partition `(row_idx, hash)` into reusable 256 bucket buffers (stored on `Aggregator`, cleared per block — **0 Vec allocs/chunk**), and pass precomputed hashes into `key_table_insert_selected_hashed` (eliminates 2× hashing!).
     - Eliminate `col_take_indices` for arg columns in `update_two_level`: add `agg_state_update_selected(state, args, is_if, idxs, gids, new_groups)` that reads `xs[idxs[r]]` directly!
     - **Pre-sized Bucket Merging (`merge_buckets`):** When merging multiple worker buckets for bucket `b`, sum source group counts first and pre-reserve `slots`, `keys`, and `arena` capacity once before merging.
  5. **Zero-Copy Direct State Updates & `WithoutKey` Register Fast Path (`states.blood`):**
     - Eliminate `extract_i64_values` / `extract_u64_values` / `extract_f64_values` / `extract_str_values` full-column allocations in `agg_state_update_batch`; match `args[0]` column type once outside the row loop and read directly from `xs[r]`!
     - Add dedicated **`WithoutKey` register accumulator path** (no `gids` array; tight `while r < rows { acc += xs[r].to_i64(); r += 1 }` loop that LLVM auto-vectorizes to NEON!).
     - Fix `MinMaxS` / `AnyS`: compare `sc.get_view(r)` `[u8]` slices directly; allocate/copy ONLY when a new extremum is found!
  6. **Fast Spill Serialization (`spill.blood`):**
     - Reuse `lz4.CompressScratch` + `lz4.compress_block_into` / `lz4.decompress_block_slice` with pre-reserved `Bytes`; serialize `KeyFixed128` and `KeyIntString` directly from raw arrays.
  7. Add comprehensive unit tests + `@budget` tests for `U64UniqSet`, `StringUniqSet`, `KeyFixed128`, `KeyIntString`, `KeyComposite` arena decode, parallel uniq merge, and spill roundtrips.

#### Worktree 3: `w3b-exec-pipeline`
- **Owned files:** `packages/bh_exec/bh_exec_impl.blood`, `packages/bh_exec/bh_exec_tests.blood`
- **Tasks:**
  1. **Unbox Expression Evaluation & Eliminate Cloning:**
     - Route `BinaryOp.Eq | Ne | Lt | Le | Gt | Ge` in `eval_expr` (`L1766`) through `eval_scalar_call(binary_op_name(op), [lc, rc], ...)` (`bh_funcs` unboxed `try_compare`) instead of boxed `eval_comparison`!
     - Fix `eval_subtract` (`L1365`): eliminate `clone_column(lc)` / `clone_column(rc)` and boxed underflow loop; route through unboxed `bh_funcs`.
     - Replace boxed `eval_short_circuit_logical` (`L1621`) and `eval_if_expr` (`L1450`):
       - When RHS/branches are pure/non-throwing (no division/modulo/regex/subquery), evaluate directly via unboxed `bh_funcs` `and`/`or`/`if` (zero `subset_ctx`, zero `Field` boxing!).
       - When short-circuiting IS needed, project **ONLY** the columns referenced by the RHS/branch into the subset block (never `ctx.block.clone_block()`!).
     - Remove `block.clone_block()` inside `eval_chunk_expr` (`L4884`) and `eval_where_cond` (`L2916`); pass `block` by borrow.
     - Replace `column_of_field` (`L618`) `push_field` loop with `bh_types.ColumnData.fill_from_field`.
  2. **General Planner Optimizations in `build_stream_agg_plan`:**
     - **Constant `GROUP BY` Key Stripping:** Identify any `GROUP BY` expression referencing 0 table columns (constant/literal expression like `GROUP BY 1, URL`). Remove it from `Aggregator`'s `key_exprs`/`key_types`, record its constant value/expr, and re-materialize it as a constant column during finalization (preserves exact column order & output schema; turns Q34 into `KeyString`!).
     - **Per-Chunk Expression CSE:** Deduplicate identical expressions across `key_exprs` and `defs[*].arg_exprs` in `stream_agg_eval_cols` so shared columns/subexpressions are evaluated once per chunk.
     - **General Linear Aggregate Decomposition (`SUM(expr ± const)`):** When an aggregate is `SUM(a + c)` / `SUM(c + a)` / `SUM(a - c)` where `c` is an integer constant and `a` is a narrower integer expression whose `a ± c` provably cannot overflow its wider result type (e.g., `Int16 + UInt8 -> Int32`, `Int32 + Int8 -> Int64`, `UInt16 + UInt8 -> UInt32`, etc.), rewrite to `SUM(a) ± c * COUNT(*)` (or `COUNT(a)` if nullable) evaluated once per group at finalization! *(Combined with Wave 3A's unboxed SIMD `plus`, BOTH `SUM(x + c)` and mutated `SUM(x * k + c)` are fast!)*
  3. **Multi-Step Ordered PREWHERE + Size-Subcolumn Pushdown (`scan_chunk_filtered`):**
     - Flatten top-level `AND` conjuncts of `WHERE`. Group conjuncts by their referenced columns and order stages by ascending cost:
       1. Fixed-width numeric/Date/DateTime predicates (narrowest first)
       2. String emptiness predicates (`col <> ''`, `col = ''`, `empty(col)`, `notEmpty(col)`)
       3. Other string predicates (`LIKE`, `NOT LIKE`, `match`, regex)
     - Execute stages sequentially: read stage columns → evaluate conjuncts on **only surviving row indices** from prior stages → if 0 rows survive, skip ALL remaining stages (and skip deferred columns)!
     - **Size-Subcolumn Pushdown:** Analyze the entire query AST (`WHERE`, `SELECT`, `GROUP BY`, `HAVING`, `ORDER BY`). If a `String` column `C` is referenced **exclusively** inside `length(C)`, `empty(C)`, `notEmpty(C)`, `C = ''`, or `C <> ''`, replace `C` in the scan projection list with `"__size__:C"` and rewrite those expressions to operate directly on the `UInt64` size column (`length(C) -> __size__:C`, `C <> '' -> __size__:C != 0`, `C = '' -> __size__:C == 0`, `empty(C) -> __size__:C == 0`, `notEmpty(C) -> __size__:C != 0`)!
  4. **Full-Thread Parallel Bucket Merge, Parallel `UniqExact` Merge, Typed `TopKHeap`, & Fixed `LateMat`:**
     - Raise `bucket_workers` in `finalize_aggs_core` (`L5672`) to `min(threads, 256)` in-memory (all 18 cores) and `min(threads, 12)` when spilled.
     - Wire 18-thread parallel 256-bucket `UniqExact` merge in `finalize_aggs_core` whenever `aggs[0].has_parallel_uniq_merge()` is true.
     - Add **Typed Primitive TopK Threshold Filter** in `bucket_block_into_topk`, `stream_topk_process_chunk`, and `late_mat_process_chunk`: once `heap.len() == cap`, cache the heap root's primary sort-key scalar (`u64`/`i64`/`f64`/`[u8]`) and reject strictly worse rows directly from the typed column slice WITHOUT calling `get_field`, `Vec<Field>`, or `Block.slice`!
     - Fix `LateMat` Stage 1 (`exec_select_table:6510-6525`): stop splitting Stage 1 into 1-mark chunks! Scan Stage 1 in normal multi-mark chunks, map winning chunk-local row offsets back to `(part_name, mark_idx, row_in_mark)` (using `part.marks` granule row counts), and read single-mark granules ONLY in Stage 2!
  5. Add unit & differential tests for constant `GROUP BY` stripping, linear `SUM` decomposition (including overflow-boundary safety & `Nullable`), multi-step PREWHERE, size-subcolumn pushdown, typed TopK threshold (ties, NULLs, NaN, DESC/ASC), and `LateMat` multi-mark Stage 1.

#### Wave 3B Integration & Checkpoint Gate
1. Merge all 3 worktrees into `main`. Verify `bh_agg` ↔ `bh_exec` parallel uniq merge hook compiles cleanly.
2. Run full local gates: `blood check`, `blood test`, `blood lint` (`0` findings), 1M ClickBench (`43/43`), `fuzz_clickbench_mutants.py --count 200` (`200/200`), `0_stateless` v1/v2, `fuzz_diff.py --seeds 1000`, Layer 1 interop.
3. Run 100M benchmark on `rust-worker` (`~/builds/bloodhouse/p3_w3b/`) in both **24 GiB In-Mem** and **3 GiB Spill** modes.
   - Expected checkpoint: **~11–14 s** In-Mem, **~22–28 s** 3 GiB Spill!

---

### Wave 3C — Profiling-Driven Micro-Tuning, SwissTable Fingerprints, `ReadInOrder` & PGO
**Target:** `~11–14 s → ~8.5–11.5 s` In-Mem | `~22–28 s → ~16–22 s` 3 GiB Spill

Before dispatching Wave 3C, inspect the Wave 3B 100M `report_100m.json` waterfall and run `blood profile --static` / `--prove` / `--asm` on the hottest functions in `bh_agg`, `bh_mergetree`, `bh_funcs`, and `bh_exec` (and `blood profile --sample` via `libprof.so` or `perf` if installed on `rust-worker`).

Launch **3 disjoint `oc-worker` worktrees**:

#### Worktree 1: `w3c-agg-swisstable`
- **Owned files:** `packages/bh_agg/tables.blood`, `packages/bh_agg/states.blood`, `packages/bh_agg/bh_agg_tests.blood`
- **Tasks:**
  1. Add **SwissTable-style 1-byte H2 fingerprint array (`ctrl: Vec<u8>`) + `std.simd.u8x16` 16-way probing** (`boolx16.bitmask()`) to `KeyString`, `KeyIntString`, `KeyPairI64`, `KeyFixed128`, and `U64UniqSet`.
     - `0x00` = empty, `0x80 | ((h >> 48) & 0x7f)` = occupied H2 tag; group 16 slots per probe step (`std.simd.u8x16.load_slice` + compare `splat(tag)` and `splat(0)`).
     - Eliminates >95% of random cache misses into `keys`/`hashes`/`arena` on 18M–100M group tables (Q4, Q16–Q18, Q32–Q35).
  2. Eliminate any remaining bounds/overflow traps flagged by `blood profile --prove` in hot probe & state-update loops.
  3. Verify with `blood test bh_agg` + `@budget` + microbenchmarks.

#### Worktree 2: `w3c-read-in-order`
- **Owned files:** `packages/bh_mergetree/key_cond.blood`, `packages/bh_exec/bh_exec_impl.blood`, `packages/bh_exec/bh_exec_tests.blood`
- **Tasks:**
  1. Implement general **`ReadInOrder` early termination**:
     - Detect when a non-aggregate `SELECT ... ORDER BY k1 [ASC|DESC], ... LIMIT N [OFFSET M]` matches a prefix of `spec.order_by` (after accounting for equality-constrained leading primary key columns in `WHERE`, and monotonic transforms like `DATE_TRUNC`/`toStartOf*` on the final ordered key column).
     - When parts are non-overlapping or via k-way part granule cursor merge (reading granules in ascending or descending key order), stop scanning as soon as `N + M` globally minimal/maximal rows are confirmed!
  2. Add thorough tests covering ASC, DESC, `OFFSET`, equality prefix (`WHERE CounterID = X ORDER BY EventDate LIMIT 10`), overlapping multi-part merge, and non-prefix fallback (e.g., `ORDER BY EventTime` without leading key equality must NOT trigger invalid early stop).

#### Worktree 3: `w3c-pgo-build`
- **Owned files:** `oracle/clickbench/bench_100m_remote.sh` (plus optional `scripts/build_pgo.sh`)
- **Tasks:**
  1. Add opt-in 2-stage **PGO build pipeline** (`--pgo generate` → train on a **general** 1M / synthetic mixed analytical workload covering scans, filters, LIKE, regex, high-card GROUP BY, DISTINCT, TopK → `llvm-profdata merge` → `--pgo use=merged.profdata`).
  2. Benchmark `--lto thin` vs `--lto full` with and without PGO on `rust-worker`; verify binary size remains compact (`~3.5–4.5 MiB`) and document measured PGO gain.

---

### Wave 3D — Full 100M Verification, Anti-Cheating Audit & Final Report

Run all mandatory release gates on merged `main`:

| # | Gate | Command / Criteria |
|---|---|---|
| 1 | Type & Ownership Check | `blood check` → exit 0 |
| 2 | Full Unit & `@budget` Suite | `blood test` → 100% pass (all 277+ existing + new Phase 3 tests, 0 failed/skipped/refused) |
| 3 | Linter | `blood lint` → exit 0, `0` workspace findings |
| 4 | Release Binaries | Local `--release --opt 3 --lto thin` `dist/bloodhouse-local` & `dist/bloodhouse-server` built & smoke-tested |
| 5 | Local ClickBench 1M | `python3 oracle/clickbench/run_clickbench.py --scale 1m --format parquet --trace` → **43/43 pass** |
| 6 | Anti-Cheating Mutants | `python3 oracle/clickbench/fuzz_clickbench_mutants.py --count 200` → **200/200 pass** + verify mutant total speedup tracks ClickBench speedup |
| 7 | Stateless Suite v1 & v2 | `in_scope_v1.txt` ≥ 171/207, `in_scope_v2.txt` ≥ 176/215, 0 timeouts, 0 regressions |
| 8 | Differential SQL Fuzzer | `fuzz_diff.py --seeds 1000` → `0` regressions |
| 9 | Layer 1 ClickHouse 27.1 Interop | Compact + Wide + sparse Wide bidirectional `ATTACH PART` & `CHECK TABLE = 1` pass |
| 10 | Remote 100M ClickBench (Both Modes) | `oracle/clickbench/bench_100m_remote.sh` on `rust-worker` (`--threads 18`): **43/43 pass** in 24 GiB In-Mem (`< 14 s`, stretch `< 11.5 s`) AND 3 GiB Spill (`< 25 s`, `0` leftover spill files under `tmp/agg`) |

Publish final report to `oracle/clickbench/report_100m_p3.md` comparing Wave 4D → Wave 4E → Wave 3A → Wave 3B → Wave 3C vs Stock ClickHouse 27.1 across all 43 queries (latency, median, max, RSS, spill bytes, allocations, and queries beating ClickHouse 27.1).

---

## 5. Projected 100M Scoreboard Trajectory

| Query Group | W4E In-Mem | After W3A | After W3B | After W3C (Target) | CH 27.1 |
|---|---:|---:|---:|---:|---:|
| Q28 (`REGEXP_REPLACE`) | `9.79 s` | `8.50 s` | `0.70 s` | `0.55 s` | `0.79 s` |
| Q29 (`90× SUM`) | `7.32 s` | `1.50 s` | `0.15 s` | `0.10 s` | `0.10 s` |
| Q4/Q5/Q8/Q9 (`COUNT DISTINCT`) | `4.87 s` | `4.20 s` | `0.95 s` | `0.75 s` | `0.99 s` |
| Q16–Q18, Q32–Q35 (High-Card `GROUP BY`) | `14.44 s` | `11.50 s` | `4.20 s` | `3.10 s` | `3.01 s` |
| Q12–Q15, Q30–Q31 (Med-Card `GROUP BY`) | `4.42 s` | `3.10 s` | `1.55 s` | `1.20 s` | `1.47 s` |
| Q20–Q23, Q27 (`LIKE` & String Scan) | `5.55 s` | `3.40 s` | `1.75 s` | `1.35 s` | `1.93 s` |
| Q24–Q26 (Filtered `ORDER BY LIMIT`) | `1.69 s` | `1.00 s` | `0.45 s` | `0.38 s` | `0.49 s` |
| Remaining 17 queries (Q0–3, Q6–7, Q10–11, Q19, Q36–42) | `2.96 s` | `1.45 s` | `1.05 s` | `0.85 s` | `2.00 s` |
| **Total (24 GiB In-Memory)** | **`51.04 s`** | **`~34.7 s`** | **`~10.8 s`** | **`~8.3–11.5 s`** | **`10.78 s`** |
| **Total (3 GiB External Spill)** | **`79.80 s`** | **`~55.0 s`** | **`~24.0 s`** | **`~16–22 s`** | — |
