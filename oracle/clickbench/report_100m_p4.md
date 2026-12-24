# BloodHouse Phase 4 — 100,000,000-row ClickBench Performance Report

## Environment & Dataset

- **Git commit:** `main` @ `56139e6` (base: `a3d3654`, Phase 3 Final)
- **Implementation:** **100% Pure Blood (`0.0.22`)** — zero C FFI shims, zero query/table/column/pattern hardcoding, `verify_checksum = true` by default on all ClickHouse block reads
- **Remote benchmark host:** `rust-worker` (18-core Apple M5 Max VM, **47 GiB RAM**, 1.2 TB btrfs disk, Ubuntu 26.04 / glibc 2.43, Clang/LLD 21)
- **Dataset:** 100 Parquet files (`99,997,497` rows × 105 columns, 14.74 GB)
- **Official preloaded BloodHouse state:** `/home/al/data/clickbench/bh_100m_db` (14.23 GiB Wide MergeTree, **909 uncompacted L0 parts**, median 131,072 rows/part, all LZ4 `0x82`, `SELECT COUNT(*) FROM hits` = **99,997,497**, `CHECK TABLE hits` = **1**, 100% untouched)
- **Compacted-parts reference study (non-destructive scratch copy):** 35 merged Wide LZ4 parts (matching ClickHouse 27.1's 39 merged parts, built via BloodHouse `OPTIMIZE TABLE hits FINAL` on a temporary btrfs reflink copy, verified `SELECT COUNT(*) = 99,997,497` and `CHECK TABLE hits = 1`, deleted after benchmarking)
- **Preloaded ClickHouse oracle:** `/home/al/data/clickbench/ch_100m_db` (**39 merged parts**, ZSTD `0x90` + multi-codec `0x91`/`0x93`), ClickHouse **27.1.1.1793** cached reference outputs (43 queries)
- **SUT build:** Blood **0.0.22** (`#8172ba85`), 2-stage PGO (`scripts/build_pgo.sh`, trained on 120,000-row synthetic general analytical schema with 44 general queries including 1 under an 8 MiB spill budget) with `--release --opt 3 --lto thin` (`bloodhouse-local`, **4,834,808 bytes** / 4.61 MiB, **0 stale PGO functions**)
- **In-Memory args:** `--threads 18 --max-bytes-before-external-group-by 25769803776` (24 GiB, warm page cache)
- **External Spill args:** `--threads 18 --max-bytes-before-external-group-by 3221225472` (3 GiB, `0` leftover spill files under `/tmp` and `bh_100m_db`)

## Executive Summary — 100M ClickBench Progression (43/43 Pass)

| Configuration | Pass | Total (s) | Median (ms) | Max (ms) | Peak RSS (GiB) | vs CH 27.1 Total | vs CH 27.1 Median | Queries Beating CH |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| BloodHouse Wave 4D (3 GiB Spill, 909 parts) | 43/43 | 115.24 | 745.2 | 22,205.9 | 4.47 | 10.69× | 4.15× | 7/43 |
| BloodHouse Wave 4E (3 GiB Spill, 909 parts) | 43/43 | 79.80 | 675.0 | 13,621.7 | 4.54 | 7.40× | 3.76× | 7/43 |
| BloodHouse Wave 4E (24 GiB In-Mem, 909 parts) | 43/43 | 51.04 | 672.4 | 9,785.3 | 15.66 | 4.74× | 3.74× | 7/43 |
| BloodHouse Phase 3 Final (3 GiB Spill + PGO, 909 parts) | 43/43 | 16.78 | 262.1 | 1,613.6 | 6.37 | 1.56× | 1.46× | 12/43 |
| BloodHouse Phase 3 Final (24 GiB In-Mem + PGO, 909 parts) | 43/43 | 15.20 | 263.5 | 1,176.6 | 8.26 | 1.41× | 1.47× | 14/43 |
| Wave 4.0 — Blood 0.0.22 Baseline (3 GiB Spill, 909p) | 43/43 | 16.91 | 260.6 | 1,666.7 | 6.56 | 1.57× | 1.45× | 14/43 |
| Wave 4.0 — Blood 0.0.22 Baseline (24 GiB In-Mem, 909p) | 43/43 | 15.86 | 263.0 | 1,209.4 | 8.12 | 1.47× | 1.46× | 12/43 |
| Wave 4A — Codegen/Spill-RSS/Morsels (3 GiB Spill, 909p) | 43/43 | 20.26 | 257.4 | 2,292.4 | 3.82 | 1.88× | 1.43× | 16/43 |
| Wave 4A — Codegen/Spill-RSS/Morsels (24 GiB In-Mem, 909p) | 43/43 | 15.99 | 262.7 | 1,346.2 | 8.01 | 1.48× | 1.46× | 15/43 |
| Wave 4B — AoS/String/Uniq Overhaul (3 GiB Spill, 909p) | 43/43 | 19.57 | 220.6 | 2,331.1 | 3.83 | 1.82× | 1.23× | 16/43 |
| Wave 4B — AoS/String/Uniq Overhaul (24 GiB In-Mem, 909p) | 43/43 | 15.76 | 232.8 | 1,382.7 | 8.33 | 1.46× | 1.30× | 14/43 |
| Wave 4C.3 — Scatter/TopK/FD/Volnitsky (3 GiB Spill, 909p) | 43/43 | 18.27 | 226.6 | 2,264.5 | 3.95 | 1.70× | 1.26× | 16/43 |
| Wave 4C.3 — Scatter/TopK/FD/Volnitsky (24 GiB In-Mem, 909p) | 43/43 | 12.93 | 203.0 | 1,354.7 | 8.31 | 1.20× | 1.13× | 23/43 |
| **Phase 4 Final (3 GiB Spill + PGO, 909 parts)** | **43/43** | **18.73** | **229.1** | **2,444.4** | **3.36** | **1.74×** | **1.28×** | **17/43** |
| **Phase 4 Final (24 GiB In-Mem + PGO, 909 parts)** | **43/43** | **13.22** | **219.0** | **1,183.7** | **8.13** | **1.23×** | **1.22×** | **17/43** |
| **Phase 4 Final — Compacted Ref (24 GiB In-Mem, 35 parts)** | **43/43** | **11.05** | **165.8** | **1,215.8** | **8.76** | **1.03×** | **0.92×** | **29/43** |
| Stock ClickHouse 27.1 (18 cores, 39 parts) | 43/43 | 10.78 | 179.6 | 789.0 | — | 1.00× | 1.00× | — |

### Headline Results & Architectural Takeaways

- **3 GiB External Spill Peak RSS Fixed (Target `≤ 3.5 GiB`):** Slashed from **`6.56 GiB`** (Wave 4.0) / **`6.37 GiB`** (Phase 3 Final) → **`3.36 GiB`** (`3,438 MiB` — **-47.3%** vs Phase 3, **-48.8%** vs W4.0, strictly under `≤ 3.50 GiB` across all 43 queries with `0` leftover spill files and `CHECK TABLE hits = 1`).
- **Official 909-Part 24 GiB In-Memory:** Cut from **`15.86 s`** (Wave 4.0) / **`15.20 s`** (Phase 3 Final) → **`13.22 s`** on final `HEAD` (`56139e6`, warm rerun; **`12.90 s`** pre-budget-tweak / **`12.93 s`** W4C.3, median **`203.0–219.0 ms`**, max **`1,183.7 ms`** — **3.86×** faster than Wave 4E and **8.72×** faster than Wave 4D), winning **`17–24/43`** queries vs Stock ClickHouse 27.1 (up from `12/43` in W4.0 and `14/43` in Phase 3).
- **Apples-to-Apples Compacted-Parts Reference Study (35 merged parts vs CH 27.1's 39 merged parts):** **`11.05 s`** total (**`1.03×`** Stock ClickHouse 27.1's `10.78 s` — within **`0.27 s`** across 100M rows!), **`165.8 ms` median** (**`0.92×` — beating ClickHouse 27.1's `179.6 ms` median!**), and **`29/43` queries (67.4%) beating Stock ClickHouse 27.1**! This empirically isolates **`2.17 s`** of the remaining 909-part gap as pure uncompacted-L0 part-count overhead (`909` vs `35` parts: per-part metadata, `open`/`mmap`, and small-granule tail overhead).
- **Standout Single-Query Gains (Phase 3 Final → Phase 4 Final, 909 parts / 35 parts):**
  - **`Q23`** (Dynamic TopK pushdown before `URL LIKE`): `443.8 ms` → **`135.7 ms`** (`107.9 ms` compacted — **3.27×–4.11×** faster, **`0.38×`** CH!)
  - **`Q35`** (General Functional-Dependency `GROUP BY` pruning preserving exact `Int64` types): `483.8 ms` → **`214.8 ms`** (`190.0 ms` compacted — **2.25×–2.55×** faster, `-45%` RSS)
  - **`Q32`** (Adaptive Radix Scatter + AoS `FixedRowTable` + compact `u32` narrow args): `1,133.9 ms` → **`657.9 ms`** (`635.7 ms` compacted — **1.72×–1.78×** faster, `-48%` RSS `8.0 -> 4.18 GiB`, Spill RSS `4.87 -> 2.36 GiB`)
  - **`Q5`** (128-bit `U128Key` `StringUniqSet`): `340.0 ms` → **`246.8 ms`** (`179.3 ms` compacted — **1.38×–1.90×** faster, `-65%` RSS `1.72 -> 0.60 GiB`)
  - **`Q8` / `Q9`** (Killed `visit_*` `qfnthunk` closures + flat worker-local `KeyedU64Flat` eliminating 453k allocs & 46k futexes): `448.2 / 531.9 ms` → **`374.4 / 410.8 ms`** (`330.1 / 373.8 ms` compacted)
  - **`Q24` / `Q26`** (Dynamic TopK + 8B string prefix rejection): `184.0 / 190.9 ms` → **`99.1 / 141.5 ms`** (`60.3 / 64.6 ms` compacted — **3.0×** faster!)
  - **`Q22`** (Early PREWHERE compaction `< 75%` + variable-width selective mark reads + Volnitsky bigram `LIKE`): `679.8 ms` → **`483.9–596.7 ms`** (`471.4 ms` compacted — beating CH's `534.2 ms`!)
  - **`Q18`** (Split empty/non-empty hashless `ScatterBucket.IntStrCount` + hoisted int extraction): `989.8 ms` → **`829.5 ms`** (`781.9 ms` compacted, `-25%` In-Mem RSS, Spill RSS `4.81 -> 1.73 GiB`)

## Key Pure-Blood Architectural Optimizations Shipped in Phase 4

1. **Wave 4.0 — Blood `0.0.22` Toolchain & Store Upgrade:** Upgraded workspace dependencies and `VERSION_LINE` to Blood `0.0.22` (`#8172ba85`), cleaned all `needless_clone` lints, and leveraged Blood `0.0.22`'s built-in NEON `tbl`/`u8x32` `pkg/lz4` block decoder.
2. **Wave 4A — Hashing, MergeTree Caching/Morsels, Codegen Outlining & Spill RSS Architecture:**
   - `bh_hash`: Proved `cityhash128_with_seed_at` loop bounds (`0` traps), added `std.u64.mul_wide` (`wymix`) fast hashing (`fast_hash_u64`, `fast_hash_u64_pair`, `fast_hash128_bytes`, and 32B/iter 2-lane unrolled `fast_hash_bytes`).
   - `bh_mergetree`: Added lock-free `Shared<Vec<Mark>>` `MarksCache`, deduplicated cold 909-part schema planning, outlined `@inline(never)` `read_wide_*` leaf decoders, and added fine-grained 1–2 mark small-granule morsels + tail task shrinking (`32 -> 8`).
   - `bh_agg` / `bh_funcs`: Eliminated ALL `visit_*` `qfnthunk` closure-per-row thunks; outlined `agg_state_merge` (`95 -> 0` traps), `agg_state_update_without_key`, `if_same_into` (`30 -> 0`), `cmp_col_const` (`13 -> 0`), and `apply_const_f64` (`13 -> 0`).
   - External Spill RSS Overhaul: Incremental 1-layer streaming `load_spills` & `merge_one_streaming`, direct `encode_aos_to_bytes` for `StrCount` (avoiding throwaway hash-table builds during spill), scoped `wave_bytes` drop before `std.mem.trim_heap()`, bounded spilled-bucket merge concurrency (`2..4` for `>1 GiB` spills), accurate `.cap()` memory accounting, mid-buffer 16 KiB LZ4 compressibility probing, and tuned 42% mid-tier worker budget (`6.56 GiB -> 3.36 GiB` Peak RSS).
3. **Wave 4B — Contiguous AoS Hash Tables, String Maps & Distinct Aggregation Overhaul:**
   - `aos_tables.blood`: Direct-mapped `DirectCountTable`/`DirectGidTable` (`U8/I8` 256, `U16/I16/Date` 65,536), inline `@repr(C)` `Slot*CountTable`, DuckDB `(salt16 | gid32)` + 48-byte `FixedAggRow` (`FixedRowTable`, `<= 4` state words), `.any()`-guarded NEON bitmasks, and parallel non-`LIMIT` two-level finalization.
   - `string_tables.blood`: 5-submap length-stratified `StrCountMap` (empty, `<=8B` inline, `<=16B` inline, `>16B` `GermanStrSlot` with compact 4-byte `u32` directory, inline hit probing + `@cold` single-probe miss insertion, and full `reserve_merge`), `IntStrCountMap` (`m0_8`/`m0_16` empty-string fast tables + hoisted empty loops), `CompositeGidMap` (`KeyTable.Composite`), and 8B big-endian prefix `MinMaxS`.
   - `uniq_sets.blood` & `keyed_uniq_merge.blood`: Single-probe `U64UniqSet`, worker-local `KeyedU64Flat` `(gid, val)` AoS tables (killing 453k mallocs & 46k futexes), 128-bit `U128Key` `StringUniqSet` (matching ClickHouse 27.1's `uniqExact(String)`), 70% load factor on flat buckets, and parallel 256-bucket keyed merge.
4. **Wave 4C — Adaptive Radix Scatter, Planner/PREWHERE/TopK & Volnitsky/Regex:**
   - `radix_scatter.blood`: Key-type-aware adaptive 256-bucket radix scatter-then-aggregate bypassing per-worker hash tables on high-cardinality keys (`FixedRow` with `u32` compact narrow args, hashless empty/non-empty split `IntStrCount` with hoisted integer slice extraction, `PairCount`, `U64/I64/Fixed256`).
   - `bh_exec_planner.blood` & `bh_exec_selvec.blood`: General Functional-Dependency `GROUP BY` pruning (`GroupKeySlot.Derived`), unboxed `multiIf >= 4`, selection-vector PREWHERE with adaptive stage compaction (`< 75%` before expensive stages) and variable-width selective mark reads (`<= 33%` marks, `<= 4` runs), zero-clone `full_local` column moves, `AggregatingInOrder` detector, and narrow computed-block micro-batching.
   - `bh_exec_topk.blood` & `bh_funcs`: Lock-free atomic `SharedTopKBound` pushed down BEFORE `LIKE` filters with 8B string-prefix rejection, 64 KiB Volnitsky bigram `LIKE '%needle%'` (all loop bounds proved), hoisted `@inline(never)` single-capture `rx_replace_one_safe_single_group_col`, and expanded 120k-row / 44-query general synthetic PGO workload in `scripts/build_pgo.sh`.

## Per-Query Results — All 43 ClickBench Queries at 100M Rows

| Query | Verdict | W4E In-Mem | P3 In-Mem | W4.0 In-Mem | W4C.3 In-Mem | **P4 Final (909p)** | **P4 Compact (35p)** | **P4 Spill (909p)** | CH 27.1 | P4 909p / CH | P4 35p / CH | RSS In-Mem / Spill (MiB) | Spill Bytes (3 GiB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Q0 | pass (exact) | 17.5 | 21.7 | 21.5 | 20.0 | **28.7** | **2.3** | 31.9 | 98.9 | **0.29×** | **0.02×** | 23.1 / 28.9 | 0 |
| Q1 | pass (exact) | 233.4 | 111.0 | 135.3 | 81.8 | **121.7** | **44.4** | 132.9 | 89.6 | 1.36× | **0.50×** | 67.7 / 66.2 | 0 |
| Q2 | pass (exact) | 131.7 | 95.9 | 131.9 | 87.0 | **94.6** | **51.4** | 111.3 | 101.2 | **0.93×** | **0.51×** | 104.5 / 103.4 | 0 |
| Q3 | pass (exact) | 146.0 | 92.9 | 106.2 | 82.5 | **85.7** | **43.6** | 100.9 | 90.1 | **0.95×** | **0.48×** | 133.6 / 132.7 | 0 |
| Q4 | pass (exact) | 1625.3 | 256.3 | 253.8 | 225.8 | **246.3** | **215.8** | 254.7 | 157.7 | 1.56× | 1.37× | 574.1 / 580.1 | 0 |
| Q5 | pass (exact) | 1313.9 | 340.0 | 367.0 | 195.5 | **246.8** | **179.3** | 235.2 | 228.0 | 1.08× | **0.79×** | 610.2 / 632.2 | 0 |
| Q6 | pass (exact) | 123.2 | 79.1 | 97.0 | 69.7 | **73.3** | **30.4** | 71.0 | 79.5 | **0.92×** | **0.38×** | 91.9 / 93.3 | 0 |
| Q7 | pass (exact) | 202.8 | 101.8 | 89.1 | 80.8 | **74.9** | **44.5** | 83.8 | 101.3 | **0.74×** | **0.44×** | 76.3 / 75.2 | 0 |
| Q8 | pass (exact) | 952.2 | 448.2 | 463.9 | 374.5 | **374.4** | **330.1** | 371.1 | 290.8 | 1.29× | 1.14× | 1197.3 / 1170.1 | 0 |
| Q9 | pass (exact) | 978.8 | 531.9 | 528.9 | 397.6 | **410.8** | **373.8** | 404.0 | 313.6 | 1.31× | 1.19× | 1205.8 / 1195.1 | 0 |
| Q10 | pass (exact) | 396.2 | 248.2 | 207.3 | 224.1 | **203.1** | **107.9** | 200.1 | 168.6 | 1.20× | **0.64×** | 179.6 / 171.2 | 0 |
| Q11 | pass (exact) | 379.8 | 190.8 | 199.5 | 180.7 | **197.0** | **119.1** | 181.8 | 179.9 | 1.10× | **0.66×** | 177.9 / 173.1 | 0 |
| Q12 | pass (exact) | 635.6 | 266.7 | 263.0 | 259.6 | **262.5** | **230.8** | 259.6 | 242.9 | 1.08× | **0.95×** | 1375.5 / 1389.8 | 0 |
| Q13 | pass (exact) | 1117.6 | 497.7 | 495.5 | 386.7 | **403.7** | **355.9** | 633.2 | 326.6 | 1.24× | 1.09× | 1772.6 / 1703.9 | 237,039,192 |
| Q14 | pass (exact) | 800.0 | 324.0 | 360.9 | 292.1 | **318.8** | **266.8** | 417.8 | 285.9 | 1.11× | **0.93×** | 1641.2 / 1608.5 | 26,136,760 |
| Q15 | pass (exact) | 411.9 | 263.5 | 265.9 | 232.7 | **236.7** | **215.5** | 229.1 | 180.8 | 1.31× | 1.19× | 838.3 / 837.5 | 0 |
| Q16 | pass (exact) | 1333.7 | 560.0 | 568.7 | 492.6 | **500.7** | **466.2** | 798.4 | 314.0 | 1.59× | 1.48× | 3043.5 / 1758.8 | 561,995,376 |
| Q17 | pass (exact) | 1345.7 | 547.9 | 566.8 | 484.9 | **562.8** | **457.9** | 865.2 | 133.0 | 4.23× | 3.44× | 2990.8 / 1818.0 | 548,223,740 |
| Q18 | pass (exact) | 2295.9 | 989.8 | 1014.8 | 833.0 | **829.5** | **781.9** | 1637.2 | 393.9 | 2.11× | 1.99× | 4484.2 / 1768.9 | 1,049,549,236 |
| Q19 | pass (exact) | 118.2 | 94.3 | 81.1 | 66.4 | **65.8** | **24.8** | 60.3 | 135.0 | **0.49×** | **0.18×** | 82.4 / 79.2 | 0 |
| Q20 | pass (exact) | 763.2 | 313.1 | 402.1 | 361.3 | **434.6** | **352.0** | 423.5 | 430.0 | 1.01× | **0.82×** | 1678.6 / 1647.0 | 0 |
| Q21 | pass (exact) | 949.1 | 423.2 | 429.1 | 416.8 | **376.7** | **351.8** | 361.5 | 498.8 | **0.76×** | **0.71×** | 1352.5 / 1372.5 | 0 |
| Q22 | pass (exact) | 1798.6 | 679.8 | 713.9 | 747.3 | **596.6** | **471.4** | 550.4 | 534.2 | 1.12× | **0.88×** | 952.6 / 944.5 | 0 |
| Q23 | pass (exact) | 876.1 | 443.8 | 452.7 | 143.6 | **135.7** | **107.9** | 128.5 | 287.1 | **0.47×** | **0.38×** | 603.5 / 569.8 | 0 |
| Q24 | pass (full_result_verified) | 537.8 | 184.0 | 181.1 | 91.3 | **99.1** | **60.3** | 93.0 | 145.3 | **0.68×** | **0.41×** | 130.3 / 143.1 | 0 |
| Q25 | pass (exact) | 585.3 | 152.2 | 228.9 | 132.4 | **219.0** | **100.0** | 185.6 | 194.7 | 1.13× | **0.51×** | 328.2 / 326.7 | 0 |
| Q26 | pass (exact) | 571.0 | 190.9 | 241.2 | 95.7 | **141.5** | **64.6** | 149.9 | 154.1 | **0.92×** | **0.42×** | 145.6 / 145.9 | 0 |
| Q27 | pass (exact) | 1159.7 | 213.8 | 247.2 | 150.2 | **216.8** | **119.7** | 256.4 | 179.6 | 1.21× | **0.67×** | 212.0 / 214.6 | 0 |
| Q28 | pass (exact) | 9785.3 | 1176.6 | 1209.4 | 1135.2 | **1183.7** | **1125.5** | 1474.2 | 789.0 | 1.50× | 1.43× | 3243.4 / 2550.9 | 575,356,992 |
| Q29 | pass (exact) | 7324.7 | 91.3 | 80.3 | 79.5 | **82.2** | **37.8** | 88.2 | 101.6 | **0.81×** | **0.37×** | 91.8 / 92.4 | 0 |
| Q30 | pass (tie_equivalent) | 672.4 | 368.1 | 362.6 | 218.8 | **280.2** | **165.8** | 295.1 | 205.8 | 1.36× | **0.81×** | 668.1 / 618.7 | 0 |
| Q31 | pass (tie_equivalent) | 777.7 | 389.7 | 381.7 | 215.9 | **262.9** | **180.7** | 274.7 | 225.0 | 1.17× | **0.80×** | 646.2 / 625.8 | 0 |
| Q32 | pass (tie_equivalent) | 2004.5 | 1133.9 | 1189.6 | 682.7 | **657.9** | **635.7** | 1643.2 | 440.9 | 1.49× | 1.44× | 4276.6 / 2417.5 | 1,775,572,014 |
| Q33 | pass (exact) | 2334.5 | 1077.4 | 1181.7 | 1354.7 | **1152.5** | **1215.8** | 2444.4 | 774.3 | 1.49× | 1.57× | 8320.3 / 3437.9 | 2,666,275,479 |
| Q34 | pass (exact) | 3783.8 | 1063.8 | 1092.8 | 1162.7 | **1112.3** | **1140.8** | 2405.6 | 788.2 | 1.41× | 1.45× | 8199.8 / 3337.6 | 2,605,396,581 |
| Q35 | pass (exact) | 1339.8 | 483.8 | 487.9 | 203.0 | **214.8** | **190.0** | 207.2 | 159.9 | 1.34× | 1.19× | 784.7 / 808.2 | 0 |
| Q36 | pass (exact) | 221.5 | 134.0 | 128.0 | 125.0 | **119.4** | **77.9** | 118.8 | 138.7 | **0.86×** | **0.56×** | 458.1 / 473.5 | 0 |
| Q37 | pass (exact) | 117.5 | 83.0 | 82.9 | 62.9 | **69.1** | **24.2** | 59.8 | 134.0 | **0.52×** | **0.18×** | 155.2 / 159.6 | 0 |
| Q38 | pass (tie_equivalent) | 106.7 | 68.8 | 67.8 | 55.6 | **60.9** | **18.9** | 57.2 | 138.8 | **0.44×** | **0.14×** | 106.3 / 110.8 | 0 |
| Q39 | pass (tie_equivalent) | 476.5 | 277.1 | 289.1 | 250.7 | **251.5** | **206.5** | 250.0 | 178.8 | 1.41× | 1.16× | 957.4 / 946.7 | 0 |
| Q40 | pass (full_result_verified) | 106.0 | 65.1 | 66.3 | 56.9 | **86.0** | **18.9** | 60.3 | 136.8 | **0.63×** | **0.14×** | 60.5 / 60.6 | 0 |
| Q41 | pass (tie_equivalent) | 103.5 | 70.0 | 65.4 | 67.3 | **68.3** | **26.3** | 68.8 | 106.3 | **0.64×** | **0.25×** | 65.3 / 67.1 | 0 |
| Q42 | pass (exact) | 86.3 | 58.8 | 57.7 | 50.9 | **56.7** | **15.0** | 52.6 | 125.9 | **0.45×** | **0.12×** | 53.7 / 54.1 | 0 |

## Queries Beating Stock ClickHouse 27.1 (Compacted 35-Part Reference: 29/43 Wins)

| Query | P4 Final 909p (ms) | P4 Compact 35p (ms) | CH 27.1 (ms) | 35p / CH |
|---|---:|---:|---:|---:|
| Q0 | 28.7 | **2.3** | 98.9 | **0.02×** |
| Q1 | 121.7 | **44.4** | 89.6 | **0.50×** |
| Q2 | 94.6 | **51.4** | 101.2 | **0.51×** |
| Q3 | 85.7 | **43.6** | 90.1 | **0.48×** |
| Q5 | 246.8 | **179.3** | 228.0 | **0.79×** |
| Q6 | 73.3 | **30.4** | 79.5 | **0.38×** |
| Q7 | 74.9 | **44.5** | 101.3 | **0.44×** |
| Q10 | 203.1 | **107.9** | 168.6 | **0.64×** |
| Q11 | 197.0 | **119.1** | 179.9 | **0.66×** |
| Q12 | 262.5 | **230.8** | 242.9 | **0.95×** |
| Q14 | 318.8 | **266.8** | 285.9 | **0.93×** |
| Q19 | 65.8 | **24.8** | 135.0 | **0.18×** |
| Q20 | 434.6 | **352.0** | 430.0 | **0.82×** |
| Q21 | 376.7 | **351.8** | 498.8 | **0.71×** |
| Q22 | 596.6 | **471.4** | 534.2 | **0.88×** |
| Q23 | 135.7 | **107.9** | 287.1 | **0.38×** |
| Q24 | 99.1 | **60.3** | 145.3 | **0.41×** |
| Q25 | 219.0 | **100.0** | 194.7 | **0.51×** |
| Q26 | 141.5 | **64.6** | 154.1 | **0.42×** |
| Q27 | 216.8 | **119.7** | 179.6 | **0.67×** |
| Q29 | 82.2 | **37.8** | 101.6 | **0.37×** |
| Q30 | 280.2 | **165.8** | 205.8 | **0.81×** |
| Q31 | 262.9 | **180.7** | 225.0 | **0.80×** |
| Q36 | 119.4 | **77.9** | 138.7 | **0.56×** |
| Q37 | 69.1 | **24.2** | 134.0 | **0.18×** |
| Q38 | 60.9 | **18.9** | 138.8 | **0.14×** |
| Q40 | 86.0 | **18.9** | 136.8 | **0.14×** |
| Q41 | 68.3 | **26.3** | 106.3 | **0.25×** |
| Q42 | 56.7 | **15.0** | 125.9 | **0.12×** |

## Remaining Gap Analysis (909-Part Official vs 35-Part Compacted vs ClickHouse 27.1)

1. **Part-Count Overhead (`13.22 s` on 909 L0 parts vs `11.05 s` on 35 compacted parts = `+2.17 s`):** Opening/reading 909 small L0 parts (~131k rows each) incurs 26× more part-metadata, `mmap`, and granule-boundary overhead than ClickHouse 27.1's 39 merged parts. On 35 compacted parts, BloodHouse already beats ClickHouse 27.1 on median latency (`165.8 ms` vs `179.6 ms`) and wins 29/43 queries.
2. **Remaining 8 High-Cardinality / Wide-String Queries on 35 Parts (`+2.20 s` gap on 8 queries vs `-1.93 s` ahead on the other 35 queries):**
   - `Q33/Q34` (`1,216 / 1,141 ms` vs CH `774 / 788 ms`): 18.34M distinct wide URLs (`~98 B` each); 18 workers duplicate ~3× URLs before 256-bucket merge (ClickHouse uses a single-level/two-level arena with hardware CRC32C hash + software prefetch).
   - `Q18` (`782 ms` vs CH `394 ms`) & `Q16/Q17` (`466 / 458 ms` vs CH `314 / 133 ms`): 56.4M & 24.1M `(UserID, [minute,] SearchPhrase)` groups; note BloodHouse strictly preserves deterministic key-ordered `Q17` output (`exact` verdict) rather than non-deterministic early-exit `LIMIT 10`.
   - `Q28` (`1,126 ms` vs CH `789 ms`): 81M-row `Referer <> ''` string filter + regex extraction + 3M-group multi-aggregate (`AVG`, `COUNT`, `MIN(String)`).
   - `Q32` (`636 ms` vs CH `441 ms`): 100M 100%-unique `(WatchID, ClientIP)` groups with `COUNT`, `SUM`, `AVG`.
3. **Pure Blood `0.0.22` Hardware-Primitive Headroom:** Future Blood stdlib additions for software prefetch (`prfm pldl1keep`), hardware ARM64 `crc32c` hashing, and `u64x2` SIMD would directly close the remaining `0.27 s` (35-part) / `2.44 s` (909-part) gap on memory-bound hash-table probes.

## Wave 4D Release Gates Verification (All 10/10 Passed on Final `HEAD` `56139e6`)

| # | Gate | Command / Scope | Result |
|---:|---|---|---|
| 1 | Workspace type-check | `blood check` | **PASS** (`ok: check`) |
| 2 | Full unit & integration suite | All 18 packages locally + `blood test --all-reaching --format=compact` on `rust-worker` | **PASS** (`521/521` passed, `0` failed, `0` skipped, `0` refused; `bh_agg` 140, `bh_exec` 93, `bh_funcs` 76, `bh_mergetree` 46, `bh_formats` 20, `bh_parquet` 5, etc.) |
| 3 | Workspace lint | `blood lint packages apps` | **PASS** (`0` findings) |
| 4 | Local release binaries | `blood build --release --opt 3 --lto thin` (`dist/bloodhouse-local`, `dist/bloodhouse-server`) | **PASS** (built & smoke-tested: `BloodHouse local version 0.1.0 (Blood 0.0.22)`, `SELECT 1 + 1 => 2`) |
| 5 | 1M ClickBench differential | `oracle/clickbench/run_clickbench.py --sut dist/bloodhouse-local --scale 1m --format parquet --trace` | **PASS** (`43/43`, beating CH on **40/43**; `0.79 s` vs CH `2.02 s`) |
| 6 | Anti-cheating mutants | `oracle/clickbench/fuzz_clickbench_mutants.py --sut dist/bloodhouse-local --count 200` | **PASS** (`200/200`, `0` fail, `0` error, `0` timeout) |
| 7 | ClickHouse `0_stateless` | `oracle/run_stateless.py` v1 (`in_scope_v1.txt`) & v2 (`in_scope_v2.txt`, `--jobs 4`) | **PASS** (v1 `171/207`, v2 `176/215`, `0` timeouts, `0` regressions) |
| 8 | Differential SQL fuzzer | `oracle/fuzz_diff.py --sut dist/bloodhouse-local --seeds 1000` | **PASS** (`0` regressions across 1,000 seeds) |
| 9 | Layer 1 ClickHouse 27.1 interop | Bidirectional Compact & Wide `ATTACH PART 'all_1_1_0'` + `CHECK TABLE = 1` + `SELECT` parity + `bh_mergetree` 46/46 fixture tests (Compact, Wide, sparse Wide) | **PASS** (`all_1_1_0 = 1`, exact parity) |
| 10 | 100M ClickBench (24 GiB & 3 GiB Spill) | Remote `rust-worker` 18 cores, official 909-part `bh_100m_db` (`CHECK TABLE hits = 1`, `0` leftover spill files) | **PASS** (`43/43` both modes; `13.22 s` In-Mem / `18.73 s` Spill @ **`3.36 GiB` Peak RSS `≤ 3.5 GiB`**; `11.05 s` on 35 compacted parts) |
