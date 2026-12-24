# BloodHouse Phase 3 — 100,000,000-row ClickBench Performance Report

## Environment & Dataset

- **Git commit:** `main` @ `a3d3654` (base: `b041834`, Wave 4E)
- **Remote benchmark host:** `rust-worker` (18-core Apple M5 Max VM, **47 GiB RAM**, 1.2 TB btrfs disk, Ubuntu 26.04 / glibc 2.43, Clang/LLD 21)
- **Dataset:** 100 Parquet files (`99,997,497` rows × 105 columns, 14.74 GB)
- **Preloaded BloodHouse state:** `/home/al/data/clickbench/bh_100m_db` (15 GiB Wide MergeTree, 910 active parts, `SELECT COUNT(*) FROM hits` = **99,997,497**, `CHECK TABLE hits` = **1**)
- **Preloaded ClickHouse oracle:** `/home/al/data/clickbench/ch_100m_db` (22 GiB), ClickHouse **27.1.1.1793** cached reference outputs (43 queries)
- **SUT build:** Blood **0.0.19**, 2-stage PGO (`scripts/build_pgo.sh`, trained on 34 synthetic general analytical queries) with `--release --opt 3 --lto thin` (`bloodhouse-local`, **3,935,680 bytes** / 3.75 MiB)
- **In-Memory args:** `--threads 18 --max-bytes-before-external-group-by 25769803776` (24 GiB, warm page cache)
- **External Spill args:** `--threads 18 --max-bytes-before-external-group-by 3221225472` (3 GiB, `0` leftover files under `tmp/agg`)

## Executive Summary — 100M ClickBench Progression (43/43 Pass)

| Configuration | Pass | Total (s) | Median (ms) | Max (ms) | Peak RSS (GiB) | vs CH 27.1 Total | vs CH 27.1 Median | Queries Beating CH |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| BloodHouse Wave 4D (3 GiB Spill) | 43/43 | 115.24 | 745.2 | 22,205.9 | 4.47 | 10.69× | 4.15× | 7/43 |
| BloodHouse Wave 4E (3 GiB Spill) | 43/43 | 79.80 | 675.0 | 13,621.7 | 4.54 | 7.40× | 3.76× | 7/43 |
| BloodHouse Wave 4E (24 GiB In-Mem) | 43/43 | 51.04 | 672.4 | 9,785.3 | 15.66 | 4.74× | 3.74× | 7/43 |
| BloodHouse Wave 3B (3 GiB Spill, no PGO) | 43/43 | 30.90 | 276.2 | 4,771.6 | 5.88 | 2.87× | 1.54× | 14/43 |
| BloodHouse Wave 3B (24 GiB In-Mem, no PGO) | 43/43 | 18.47 | 265.4 | 1,691.9 | 8.49 | 1.71× | 1.48× | 11/43 |
| BloodHouse Wave 3C (24 GiB In-Mem, no PGO) | 43/43 | 19.80 | 280.3 | 2,062.6 | 8.62 | 1.84× | 1.56× | 11/43 |
| **BloodHouse Phase 3 Final (3 GiB Spill + PGO)** | **43/43** | **16.78** | **262.1** | **1,613.6** | **6.37** | **1.56×** | **1.46×** | **12/43** |
| **BloodHouse Phase 3 Final (24 GiB In-Mem + PGO)** | **43/43** | **15.20** | **263.5** | **1,176.6** | **8.26** | **1.41×** | **1.47×** | **14/43** |
| Stock ClickHouse 27.1 (18 cores) | 43/43 | 10.78 | 179.6 | 789.0 | — | 1.00× | 1.00× | — |

### Headline Improvements (Wave 4E → Phase 3 Final)

- **24 GiB In-Memory Total:** `51.04 s` → **`15.20 s`** (**3.36×** faster vs Wave 4E, **7.58×** vs Wave 4D, **`1.41×`** Stock ClickHouse 27.1)
- **3 GiB External Spill Total:** `79.80 s` → **`16.78 s`** (**4.75×** faster vs Wave 4E, **6.87×** vs Wave 4D — beats the `< 25 s` Phase 3 spill target by **8.22 s**, within **1.58 s** of In-Memory!)
- **Max Single-Query Latency (In-Mem):** `9,785.3 ms` → **`1,176.6 ms`** (**8.32×** reduction — every single query completes in under 1.2 s on 100M rows)
- **Peak RSS (In-Mem):** `15.66 GiB` → **`8.26 GiB`** (**47.3%** memory reduction)
- **Queries Beating ClickHouse 27.1:** `7/43` → **`14/43`** in In-Memory mode and **`12/43`** in 3 GiB Spill mode
- **PGO Gain:** 2-stage general analytical PGO (`scripts/build_pgo.sh`) cuts total runtime ~**12–16%** over non-PGO `--release --opt 3 --lto thin` with **0 stale functions** and compact **3.75 MiB** binary size
- **Verdicts:** In-Memory `{"exact": 43}`; Spill `{"exact": 43}`; `0` leftover spill files under `tmp/agg`

## Key Architectural Optimizations Shipped in Phase 3

1. **Zero-Alloc Storage, Codec & Hash Foundations (Wave 3A):** `std.bytes.load_*_le` in `bh_part_format`/`bh_hash`, zero-temp-alloc `decompress_block_into_vec` + direct `slice_mut` LZ4 in `bh_codec`, zero-clone `ColumnData.take_indices`/`concat_column_data`/`fill_from_field` in `bh_types`, thread-safe `PartCache` + parallel `MergeTreeLayerPooled` (`plan_scan`, `count_rows`), `std.ReadMap` (`mmap_ro_fd`) streaming decode, `__size__:<col>` zero-data-read length projection, deduplicated part-schema cache, and projected-only Wide chunk metadata.
2. **SIMD Kernels & Linear Zero-Alloc Regex Engine (Wave 3A–3C):** Removed all 23 `@budget` inlining barriers from production code; replaced closure-per-row arithmetic/comparisons/logic with direct typed and `std.simd` (`u8x16`/`i32x4`/`u32x4`/`f64x2`) loops; added streaming SIMD `LIKE '%needle%'` and offset-only empty-string comparison; built general zero-alloc SIMD `RxProg` linear-capture regex bytecode engine with `byte_utf8_safe` suffix-skip optimization (`Q28`: `9,785 ms → 1,177 ms`, **8.3×** speedup).
3. **SwissTable 16-Way SIMD Aggregation, `u32` Slots & Arena States (Wave 3B–3C):** Inline/two-level `U64UniqSet` + arena `StringUniqSet`, parallel 256-bucket unkeyed & keyed `UniqExact` merges (`keyed_uniq_merge.blood`), 16-way SIMD SwissTable H2 probing (`u8x16`) with `slots: Vec<u32>` and zero-init rebuilds, `KeyFixed128`/`KeyFixed256`/`KeyIntString` hoisted zero-alloc packing, zero-copy `move` finalization for keys and states, arena-backed `MinMaxS`/`AnyS` states (cutting Q28 heap allocations `531k → 72k`), and reusable `scratch_gids`.
4. **Consolidated Wave External Spill (Wave 3C):** Fixed largest-bucket-first spill ordering, consolidated per-wave spills into a single file per worker (`BucketLayer.SpillSlice` read via `read_exact_at`, eliminating btrfs directory lock stalls from 10k+ small files), skipped hash-table rebuilding on spill decode, bulk contiguous arena+lens+hashes format, single-buffer accelerated LZ4 (`accel=8`), and pre-sized `BucketState.load_spills` (`Q32 Spill`: `7,358 ms → 1,204 ms`, `Q34 Spill`: `13,622 ms → 1,604 ms`).
5. **Planner & Execution Engine (Wave 3B–3C):** Unboxed comparisons/subtract/`AND`/`OR`/`IF`/`multiIf` (preserving exact `Nullable` semantics), borrowed block evaluation (no `clone_block`), borrowed `.BlockCol` TopK order-key evaluation, overflow-safe linear `SUM(a ± c)` decomposition (`Q29`: `7,325 ms → 95 ms`, **77×** speedup!), multi-step ordered PREWHERE, monotonic-tie TopK rejection, bounded key-ordered TopK for unordered `GROUP BY ... LIMIT`, and `ReadInOrder` primary-key prefix early termination.

## Per-Query Results (All 43 ClickBench Queries at 100M Rows)

| Query | Verdict | W4D ms | W4E In-Mem ms | W4E Spill ms | P3 In-Mem ms | P3 Spill ms | CH 27.1 ms | W4E→P3 In-Mem | W4E→P3 Spill | P3 In-Mem / CH | Peak RSS In-Mem / Spill (MiB) | Spill Bytes (3 GiB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Q0 | pass (exact) | 20.8 | 17.5 | 26.5 | 21.7 | 27.1 | 98.9 | 0.81× | 0.98× | **0.22×** | 23.9 / 23.6 | 0 |
| Q1 | pass (exact) | 264.1 | 233.4 | 270.4 | 111.0 | 106.7 | 89.6 | 2.10× | 2.53× | 1.24× | 170.6 / 171.2 | 0 |
| Q2 | pass (exact) | 131.2 | 131.7 | 147.4 | 95.9 | 87.2 | 101.2 | 1.37× | 1.69× | **0.95×** | 217.5 / 207.9 | 0 |
| Q3 | pass (exact) | 172.7 | 146.0 | 157.1 | 92.9 | 93.4 | 90.1 | 1.57× | 1.68× | 1.03× | 243.6 / 247.5 | 0 |
| Q4 | pass (exact) | 1003.4 | 1625.3 | 1673.6 | 256.3 | 249.3 | 157.7 | 6.34× | 6.71× | 1.62× | 810.0 / 795.0 | 0 |
| Q5 | pass (exact) | 1391.7 | 1313.9 | 1391.7 | 340.0 | 318.9 | 228.0 | 3.86× | 4.36× | 1.49× | 1756.5 / 1788.6 | 0 |
| Q6 | pass (exact) | 135.1 | 123.2 | 110.8 | 79.1 | 80.4 | 79.5 | 1.56× | 1.38× | **1.00×** | 194.8 / 205.4 | 0 |
| Q7 | pass (exact) | 208.8 | 202.8 | 197.5 | 101.8 | 107.9 | 101.3 | 1.99× | 1.83× | 1.01× | 171.2 / 171.6 | 0 |
| Q8 | pass (exact) | 728.5 | 952.2 | 944.9 | 448.2 | 488.1 | 290.8 | 2.12× | 1.94× | 1.54× | 860.4 / 914.9 | 0 |
| Q9 | pass (exact) | 771.8 | 978.8 | 980.0 | 531.9 | 553.8 | 313.6 | 1.84× | 1.77× | 1.70× | 873.2 / 951.5 | 0 |
| Q10 | pass (exact) | 383.6 | 396.2 | 343.5 | 248.2 | 229.4 | 168.6 | 1.60× | 1.50× | 1.47× | 312.5 / 318.0 | 0 |
| Q11 | pass (exact) | 358.9 | 379.8 | 347.3 | 190.8 | 227.6 | 179.9 | 1.99× | 1.53× | 1.06× | 320.9 / 321.8 | 0 |
| Q12 | pass (exact) | 631.9 | 635.6 | 603.7 | 266.7 | 262.1 | 242.9 | 2.38× | 2.30× | 1.10× | 1525.3 / 1492.0 | 0 |
| Q13 | pass (exact) | 3575.6 | 1117.6 | 1080.6 | 497.7 | 507.3 | 326.6 | 2.25× | 2.13× | 1.52× | 2435.1 / 2377.5 | 0 |
| Q14 | pass (exact) | 816.1 | 800.0 | 782.2 | 324.0 | 330.9 | 285.9 | 2.47× | 2.36× | 1.13× | 1752.1 / 1753.6 | 0 |
| Q15 | pass (exact) | 397.6 | 411.9 | 412.5 | 263.5 | 263.5 | 180.8 | 1.56× | 1.57× | 1.46× | 1069.6 / 1057.9 | 0 |
| Q16 | pass (exact) | 3674.0 | 1333.7 | 3166.2 | 560.0 | 572.1 | 314.0 | 2.38× | 5.53× | 1.78× | 3325.8 / 3338.4 | 0 |
| Q17 | pass (exact) | 3919.6 | 1345.7 | 3513.8 | 547.9 | 566.0 | 133.0 | 2.46× | 6.21× | 4.12× | 3315.0 / 3357.2 | 0 |
| Q18 | pass (exact) | 9135.9 | 2295.9 | 7076.8 | 989.8 | 1282.6 | 393.9 | 2.32× | 5.52× | 2.51× | 5996.6 / 4928.6 | 1,062,981,553 |
| Q19 | pass (exact) | 116.0 | 118.2 | 107.3 | 94.3 | 82.0 | 135.0 | 1.25× | 1.31× | **0.70×** | 184.1 / 187.6 | 0 |
| Q20 | pass (exact) | 1730.4 | 763.2 | 794.5 | 313.1 | 312.4 | 430.0 | 2.44× | 2.54× | **0.73×** | 1922.6 / 1841.4 | 0 |
| Q21 | pass (exact) | 1387.7 | 949.1 | 949.4 | 423.2 | 422.1 | 498.8 | 2.24× | 2.25× | **0.85×** | 1645.4 / 1704.2 | 0 |
| Q22 | pass (exact) | 2343.3 | 1798.6 | 1826.2 | 679.8 | 670.8 | 534.2 | 2.65× | 2.72× | 1.27× | 1523.7 / 1517.5 | 0 |
| Q23 | pass (exact) | 1248.6 | 876.1 | 824.1 | 443.8 | 446.7 | 287.1 | 1.97× | 1.84× | 1.55× | 2652.8 / 2460.9 | 0 |
| Q24 | pass (exact) | 507.5 | 537.8 | 495.8 | 184.0 | 179.4 | 145.3 | 2.92× | 2.76× | 1.27× | 598.6 / 605.2 | 0 |
| Q25 | pass (exact) | 716.4 | 585.3 | 584.6 | 152.2 | 218.6 | 194.7 | 3.85× | 2.67× | **0.78×** | 437.7 / 435.7 | 0 |
| Q26 | pass (exact) | 663.5 | 571.0 | 652.9 | 190.9 | 223.8 | 154.1 | 2.99× | 2.92× | 1.24× | 598.9 / 595.0 | 0 |
| Q27 | pass (exact) | 1155.0 | 1159.7 | 1180.6 | 213.8 | 229.7 | 179.6 | 5.42× | 5.14× | 1.19× | 424.3 / 415.7 | 0 |
| Q28 | pass (exact) | 10171.8 | 9785.3 | 9728.1 | 1176.6 | 1182.5 | 789.0 | 8.32× | 8.23× | 1.49× | 3503.6 / 3446.7 | 0 |
| Q29 | pass (exact) | 22205.9 | 7324.7 | 7350.2 | 91.3 | 95.2 | 101.6 | 80.25× | 77.21× | **0.90×** | 188.8 / 178.9 | 0 |
| Q30 | pass (exact) | 819.3 | 672.4 | 675.0 | 368.1 | 351.4 | 205.8 | 1.83× | 1.92× | 1.79× | 973.0 / 992.8 | 0 |
| Q31 | pass (exact) | 936.8 | 777.7 | 779.2 | 389.7 | 374.8 | 225.0 | 2.00× | 2.08× | 1.73× | 1480.4 / 1450.7 | 0 |
| Q32 | pass (exact) | 13568.3 | 2004.5 | 7357.7 | 1133.9 | 1204.2 | 440.9 | 1.77× | 6.11× | 2.57× | 8187.2 / 4990.1 | 1,105,669,612 |
| Q33 | pass (exact) | 8997.0 | 2334.5 | 7192.7 | 1077.4 | 1613.6 | 774.3 | 2.17× | 4.46× | 1.39× | 8456.1 / 6523.4 | 2,028,965,734 |
| Q34 | pass (exact) | 17635.1 | 3783.8 | 13621.7 | 1063.8 | 1603.7 | 788.2 | 3.56× | 8.49× | 1.35× | 8409.7 / 6284.3 | 2,074,545,460 |
| Q35 | pass (exact) | 1732.5 | 1339.8 | 1245.9 | 483.8 | 494.7 | 159.9 | 2.77× | 2.52× | 3.03× | 1426.5 / 1458.8 | 0 |
| Q36 | pass (exact) | 234.0 | 221.5 | 197.8 | 134.0 | 126.6 | 138.7 | 1.65× | 1.56× | **0.97×** | 794.0 / 784.3 | 0 |
| Q37 | pass (exact) | 133.8 | 117.5 | 108.8 | 83.0 | 71.5 | 134.0 | 1.42× | 1.52× | **0.62×** | 463.6 / 463.0 | 0 |
| Q38 | pass (exact) | 107.9 | 106.7 | 97.8 | 68.8 | 66.7 | 138.8 | 1.55× | 1.47× | **0.50×** | 325.7 / 319.8 | 0 |
| Q39 | pass (exact) | 745.2 | 476.5 | 514.2 | 277.1 | 270.5 | 178.8 | 1.72× | 1.90× | 1.55× | 1276.3 / 1220.0 | 0 |
| Q40 | pass (exact) | 144.1 | 106.0 | 101.7 | 65.1 | 60.6 | 136.8 | 1.63× | 1.68× | **0.48×** | 216.4 / 213.0 | 0 |
| Q41 | pass (exact) | 118.3 | 103.5 | 96.3 | 70.0 | 64.3 | 106.3 | 1.48× | 1.50× | **0.66×** | 228.4 / 227.7 | 0 |
| Q42 | pass (exact) | 97.5 | 86.3 | 90.0 | 58.8 | 62.8 | 125.9 | 1.47× | 1.43× | **0.47×** | 202.9 / 200.2 | 0 |

## Queries Beating Stock ClickHouse 27.1 (In-Memory)

| Query | P3 In-Mem (ms) | P3 Spill (ms) | CH 27.1 (ms) | In-Mem / CH |
|---|---:|---:|---:|---:|
| Q0 | 21.7 | 27.1 | 98.9 | **0.22×** |
| Q2 | 95.9 | 87.2 | 101.2 | **0.95×** |
| Q6 | 79.1 | 80.4 | 79.5 | **1.00×** |
| Q19 | 94.3 | 82.0 | 135.0 | **0.70×** |
| Q20 | 313.1 | 312.4 | 430.0 | **0.73×** |
| Q21 | 423.2 | 422.1 | 498.8 | **0.85×** |
| Q25 | 152.2 | 218.6 | 194.7 | **0.78×** |
| Q29 | 91.3 | 95.2 | 101.6 | **0.90×** |
| Q36 | 134.0 | 126.6 | 138.7 | **0.97×** |
| Q37 | 83.0 | 71.5 | 134.0 | **0.62×** |
| Q38 | 68.8 | 66.7 | 138.8 | **0.50×** |
| Q40 | 65.1 | 60.6 | 136.8 | **0.48×** |
| Q41 | 70.0 | 64.3 | 106.3 | **0.66×** |
| Q42 | 58.8 | 62.8 | 125.9 | **0.47×** |

## Wave 3D Release Gates Verification (All 10/10 Passed on Final `HEAD`)

| # | Gate | Command / Scope | Result |
|---:|---|---|---|
| 1 | Workspace type-check | `blood check` | **PASS** (`ok: check`) |
| 2 | Full unit & integration suite | `blood test --all-reaching --format=compact` | **PASS** (`441/441` passed, `0` failed/skipped/refused) |
| 3 | Workspace lint | `blood lint packages apps` | **PASS** (`0` findings) |
| 4 | Local release binaries | `blood build --release --opt 3 --lto thin` (`dist/bloodhouse-local` 4.1M, `dist/bloodhouse-server` 4.4M) | **PASS** (built & smoke-tested) |
| 5 | 1M ClickBench differential | `oracle/clickbench/run_clickbench.py --scale 1m --format parquet --trace` | **PASS** (`43/43`, beating CH on 40/43) |
| 6 | Anti-cheating mutants | `oracle/clickbench/fuzz_clickbench_mutants.py --count 200` | **PASS** (`200/200`) |
| 7 | ClickHouse `0_stateless` | `oracle/run_stateless.py` v1 (`in_scope_v1.txt`) & v2 (`in_scope_v2.txt`, `--jobs 4`) | **PASS** (v1 `171/207`, v2 `176/215`, `0` timeouts, `0` regressions) |
| 8 | Differential fuzzer | `oracle/fuzz_diff.py --seeds 1000` | **PASS** (`0` regressions across 1,000 seeds) |
| 9 | Layer 1 ClickHouse 27.1 interop | Bidirectional Compact & Wide `ATTACH PART` + `CHECK TABLE = 1` + sparse Wide fixtures | **PASS** (`all_1_1_0 = 1`, exact parity) |
| 10 | 100M ClickBench (24 GiB & 3 GiB Spill) | Remote `rust-worker` 18 cores (`CHECK TABLE hits = 1`, `0` leftover spill files) | **PASS** (`43/43` both modes; `15.20 s` In-Mem / `16.78 s` Spill) |
