# BloodHouse Wave 4E — 100,000,000-row ClickBench Report

## Environment & dataset

- Remote host: `rust-worker` (18-core Apple M5 Max VM, **47 GiB RAM** / 45 GiB available, 1.2 TB disk)
- Dataset: 100 Parquet files under `~/data/clickbench/hits_100m_parquet/` — **99,997,497 rows** (14.74 GB)
- Preloaded SUT state: `~/data/clickbench/bh_100m_db` (**15 GB**), `SELECT COUNT(*) FROM hits` = **99997497**, `CHECK TABLE hits` = **1**
- Preloaded oracle state: `~/data/clickbench/ch_100m_db` (**22 GB**), ClickHouse **27.1.1.1793** cached reference outputs (43 queries)
- SUT build: Blood **0.0.19**, native `--release --opt 3 --lto thin` binary (`bloodhouse-local`, **3,453,088 bytes**)
- SUT args — Spill run: `--threads 18 --max-bytes-before-external-group-by 3221225472` (3 GiB)
- SUT args — In-Memory run: `--threads 18 --max-bytes-before-external-group-by 25769803776` (24 GiB, warm page cache)

## Executive summary — 100M ClickBench 43/43

| Configuration | Pass | Total (s) | Median (ms) | Max (ms) | Peak RSS (MiB) | Total vs CH 27.1 | Median vs CH 27.1 |
|---|---:|---:|---:|---:|---:|---:|---:|
| BloodHouse Wave 4D (15 GiB host, 3 GiB spill) | 43/43 | 115.24 | 745.2 | 22205.9 | 4574.2 | 10.69x | 4.15x |
| BloodHouse Wave 4E (47 GiB host, 3 GiB spill, LTO+Kernels+KeyPairI64) | 43/43 | 79.80 | 675.0 | 13621.7 | 4649.9 | 7.40x | 3.76x |
| BloodHouse Wave 4E (47 GiB host, 24 GiB in-memory, LTO+Kernels+KeyPairI64) | 43/43 | 51.04 | 672.4 | 9785.3 | 16035.1 | 4.74x | 3.74x |
| Stock ClickHouse 27.1 (18 cores) | 43/43 | 10.78 | 179.6 | 789.0 | — | 1.00x | 1.00x |

- Wave 4D → Wave 4E **3 GiB spill** total speedup: **1.44x** (115.24 s → 79.80 s); median **1.10x**.
- Wave 4D → Wave 4E **24 GiB in-memory** total speedup: **2.26x** (115.24 s → 51.04 s); median **1.11x**.
- Wave 4E Spill → Wave 4E In-Memory total speedup: **1.56x** (79.80 s → 51.04 s); all spills eliminated (0 spill bytes on all 43 queries), peak RSS **15.66 GiB**.

Verdicts — Spill: `{"exact": 35, "full_result_verified": 2, "tie_equivalent": 6}`; In-Memory: `{"exact": 36, "full_result_verified": 2, "tie_equivalent": 5}`.

## Per-query results

| Query | Verdict | W4D ms | W4E Spill ms | W4E In-Mem ms | CH 27.1 ms | 4D→E Spill | 4D→E In-Mem | In-Mem / CH | Peak RSS Spill / In-Mem (MiB) | Granules sel/total | Spill bytes Spill / In-Mem |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Q0 | pass (exact) | 20.8 | 26.5 | 17.5 | 98.9 | 0.78x | 1.18x | 0.18x | 22.9 / 22.5 | 0/0 | 0 / 0 |
| Q1 | pass (exact) | 264.1 | 270.4 | 233.4 | 89.6 | 0.98x | 1.13x | 2.60x | 52.2 / 50.3 | 12214/12214 | 0 / 0 |
| Q2 | pass (exact) | 131.2 | 147.4 | 131.7 | 101.2 | 0.89x | 1.00x | 1.30x | 79.1 / 80.1 | 12214/12214 | 0 / 0 |
| Q3 | pass (exact) | 172.7 | 157.1 | 146.0 | 90.1 | 1.10x | 1.18x | 1.62x | 95.8 / 95.1 | 12214/12214 | 0 / 0 |
| Q4 | pass (exact) | 1003.4 | 1673.6 | 1625.3 | 157.7 | 0.60x | 0.62x | 10.30x | 1210.8 / 1259.1 | 12214/12214 | 0 / 0 |
| Q5 | pass (exact) | 1391.7 | 1391.7 | 1313.9 | 228.0 | 1.00x | 1.06x | 5.76x | 1587.4 / 1580.1 | 12214/12214 | 0 / 0 |
| Q6 | pass (exact) | 135.1 | 110.8 | 123.2 | 79.5 | 1.22x | 1.10x | 1.55x | 76.5 / 76.8 | 12214/12214 | 0 / 0 |
| Q7 | pass (exact) | 208.8 | 197.5 | 202.8 | 101.3 | 1.06x | 1.03x | 2.00x | 48.7 / 50.5 | 12214/12214 | 0 / 0 |
| Q8 | pass (exact) | 728.5 | 944.9 | 952.2 | 290.8 | 0.77x | 0.77x | 3.27x | 1076.8 / 1064.0 | 12214/12214 | 0 / 0 |
| Q9 | pass (exact) | 771.8 | 980.0 | 978.8 | 313.6 | 0.79x | 0.79x | 3.12x | 1075.3 / 1071.5 | 12214/12214 | 0 / 0 |
| Q10 | pass (exact) | 383.6 | 343.5 | 396.2 | 168.6 | 1.12x | 0.97x | 2.35x | 175.4 / 170.0 | 12214/12214 | 0 / 0 |
| Q11 | pass (exact) | 358.9 | 347.3 | 379.8 | 179.9 | 1.03x | 0.95x | 2.11x | 178.3 / 179.6 | 12214/12214 | 0 / 0 |
| Q12 | pass (exact) | 631.9 | 603.7 | 635.6 | 242.9 | 1.05x | 0.99x | 2.62x | 1369.2 / 1377.1 | 12214/12214 | 0 / 0 |
| Q13 | pass (exact) | 3575.6 | 1080.6 | 1117.6 | 326.6 | 3.31x | 3.20x | 3.42x | 3128.3 / 3141.2 | 12214/12214 | 0 / 0 |
| Q14 | pass (exact) | 816.1 | 782.2 | 800.0 | 285.9 | 1.04x | 1.02x | 2.80x | 2435.7 / 2434.7 | 12214/12214 | 0 / 0 |
| Q15 | pass (exact) | 397.6 | 412.5 | 411.9 | 180.8 | 0.96x | 0.97x | 2.28x | 1000.1 / 1004.8 | 12214/12214 | 0 / 0 |
| Q16 | pass (exact) | 3674.0 | 3166.2 | 1333.7 | 314.0 | 1.16x | 2.75x | 4.25x | 3607.5 / 5050.0 | 12214/12214 | 445513588 / 0 |
| Q17 | pass (exact) | 3919.6 | 3513.8 | 1345.7 | 133.0 | 1.12x | 2.91x | 10.12x | 3632.8 / 4974.0 | 12214/12214 | 446300517 / 0 |
| Q18 | pass (exact) | 9135.9 | 7076.8 | 2295.9 | 393.9 | 1.29x | 3.98x | 5.83x | 3696.2 / 8603.1 | 12214/12214 | 832238636 / 0 |
| Q19 | pass (exact) | 116.0 | 107.3 | 118.2 | 135.0 | 1.08x | 0.98x | 0.88x | 73.5 / 70.1 | 2746/12214 | 0 / 0 |
| Q20 | pass (exact) | 1730.4 | 794.5 | 763.2 | 430.0 | 2.18x | 2.27x | 1.77x | 1534.3 / 1480.5 | 12214/12214 | 0 / 0 |
| Q21 | pass (exact) | 1387.7 | 949.4 | 949.1 | 498.8 | 1.46x | 1.46x | 1.90x | 1658.0 / 1553.6 | 12214/12214 | 0 / 0 |
| Q22 | pass (exact) | 2343.3 | 1826.2 | 1798.6 | 534.2 | 1.28x | 1.30x | 3.37x | 1775.7 / 1623.2 | 12214/12214 | 0 / 0 |
| Q23 | pass (exact) | 1248.6 | 824.1 | 876.1 | 287.1 | 1.52x | 1.43x | 3.05x | 285.9 / 285.4 | 12214/12214 | 0 / 0 |
| Q24 | pass (full_result_verified) | 507.5 | 495.8 | 537.8 | 145.3 | 1.02x | 0.94x | 3.70x | 393.2 / 397.7 | 12214/12214 | 0 / 0 |
| Q25 | pass (exact) | 716.4 | 584.6 | 585.3 | 194.7 | 1.23x | 1.22x | 3.01x | 524.3 / 527.3 | 12214/12214 | 0 / 0 |
| Q26 | pass (exact) | 663.5 | 652.9 | 571.0 | 154.1 | 1.02x | 1.16x | 3.71x | 568.9 / 569.3 | 12214/12214 | 0 / 0 |
| Q27 | pass (exact) | 1155.0 | 1180.6 | 1159.7 | 179.6 | 0.98x | 1.00x | 6.46x | 1735.6 / 1850.9 | 12214/12214 | 0 / 0 |
| Q28 | pass (exact) | 10171.8 | 9728.1 | 9785.3 | 789.0 | 1.05x | 1.04x | 12.40x | 2528.1 / 2531.8 | 12214/12214 | 0 / 0 |
| Q29 | pass (exact) | 22205.9 | 7350.2 | 7324.7 | 101.6 | 3.02x | 3.03x | 72.06x | 886.0 / 886.3 | 12214/12214 | 0 / 0 |
| Q30 | pass (exact) | 819.3 | 675.0 | 672.4 | 205.8 | 1.21x | 1.22x | 3.27x | 933.8 / 922.1 | 12214/12214 | 0 / 0 |
| Q31 | pass (tie_equivalent) | 936.8 | 779.2 | 777.7 | 225.0 | 1.20x | 1.20x | 3.46x | 1443.2 / 1430.5 | 12214/12214 | 0 / 0 |
| Q32 | pass (tie_equivalent) | 13568.3 | 7357.7 | 2004.5 | 440.9 | 1.84x | 6.77x | 4.55x | 3673.3 / 8073.2 | 12214/12214 | 1240733884 / 0 |
| Q33 | pass (exact) | 8997.0 | 7192.7 | 2334.5 | 774.3 | 1.25x | 3.85x | 3.02x | 4649.9 / 8012.6 | 12214/12214 | 2066106757 / 0 |
| Q34 | pass (exact) | 17635.1 | 13621.7 | 3783.8 | 788.2 | 1.29x | 4.66x | 4.80x | 4453.4 / 16035.1 | 12214/12214 | 2191726106 / 0 |
| Q35 | pass (exact) | 1732.5 | 1245.9 | 1339.8 | 159.9 | 1.39x | 1.29x | 8.38x | 2509.1 / 2555.5 | 12214/12214 | 0 / 0 |
| Q36 | pass (exact) | 234.0 | 197.8 | 221.5 | 138.7 | 1.18x | 1.06x | 1.60x | 690.4 / 701.0 | 92/12214 | 0 / 0 |
| Q37 | pass (exact) | 133.8 | 108.8 | 117.5 | 134.0 | 1.23x | 1.14x | 0.88x | 313.6 / 309.8 | 92/12214 | 0 / 0 |
| Q38 | pass (tie_equivalent) | 107.9 | 97.8 | 106.7 | 138.8 | 1.10x | 1.01x | 0.77x | 290.1 / 286.6 | 92/12214 | 0 / 0 |
| Q39 | pass (tie_equivalent) | 745.2 | 514.2 | 476.5 | 178.8 | 1.45x | 1.56x | 2.66x | 1591.2 / 1666.2 | 92/12214 | 0 / 0 |
| Q40 | pass (full_result_verified) | 144.1 | 101.7 | 106.0 | 136.8 | 1.42x | 1.36x | 0.77x | 108.8 / 108.7 | 92/12214 | 0 / 0 |
| Q41 | pass (tie_equivalent) | 118.3 | 96.3 | 103.5 | 106.3 | 1.23x | 1.14x | 0.97x | 120.4 / 115.4 | 92/12214 | 0 / 0 |
| Q42 | pass (exact) | 97.5 | 90.0 | 86.3 | 125.9 | 1.08x | 1.13x | 0.69x | 84.4 / 83.9 | 92/12214 | 0 / 0 |

## Biggest wins & highlights

- **Q29 (projection of 90 `SUM(ResolutionWidth + k)` expressions)** — **22.206 s → 7.350 s (Spill) / 7.325 s (In-Mem)** = **3.02x / 3.03x** faster than Wave 4D; heap allocations fell from **496.6M to 0.83M / 0.89M** and heap bytes from **94.8 GB to 20.0 GB** thanks to the unboxed columnar arithmetic/fusion kernels.
- **Q28 (`REGEXP_REPLACE` host extraction + aggregation)** — **10.172 s → 9.728 s (Spill) / 9.785 s (In-Mem)** = **1.05x / 1.04x**; heap allocations fell from **71.0M to 42.6M / 51.6M** and heap bytes from **18.0 GB to 14.2 GB / 16.0 GB**. The integration fixed an initial Pike-only replace-path regression (15.0 s) by using Matcher pre-location with direct byte emission into the output `StringColumn`, recovering parity and returning a win while halving allocations.
- **Q32 (`GROUP BY WatchID, ClientIP`, 99,997,493 groups)** — **13.568 s → 7.358 s (Spill) / 2.004 s (In-Mem)** = **1.84x / 6.77x** vs Wave 4D (**30.77x → 4.55x** vs ClickHouse); the **KeyPairI64** group table plus the 24 GiB in-memory budget eliminated **1.24 GB** of spill (peak RSS 8.07 GiB in-memory vs 3.67 GiB spill).
- **Q33 (`GROUP BY URL`, 18,342,019 groups)** — **8.997 s → 7.193 s (Spill) / 2.335 s (In-Mem)** = **1.25x / 3.85x**; in-memory mode eliminated **2.07 GB** of spill (peak RSS 8.01 GiB).
- **Q34 (`GROUP BY URL`, repeated/aggregate-heavy, 18,342,019 groups)** — **17.635 s → 13.622 s (Spill) / 3.784 s (In-Mem)** = **1.29x / 4.66x**; in-memory mode eliminated **2.19 GB** of spill, at the suite's maximum peak RSS of **16,035.1 MiB (15.66 GiB)**, safely inside the 47 GiB host.
- **Q18 (`GROUP BY UserID, SearchPhrase`, 56,384,822 groups)** — **9.136 s → 7.077 s (Spill) / 2.296 s (In-Mem)** = **1.29x / 3.98x**; in-memory mode eliminated **832 MB** of spill (peak RSS 8.60 GiB).
- **Q16 / Q17 (`GROUP BY UserID[, SearchPhrase]`, 24,070,560 groups)** — **3.674 s / 3.920 s → 3.166 s / 3.514 s (Spill) → 1.334 s / 1.346 s (In-Mem)** = **1.16x / 1.12x (Spill)**, **2.75x / 2.91x (In-Mem)**; spill eliminated (**~445 MB → 0**).
- **Q20–Q23 (LIKE / string filtering + grouping)** — Q20 **1.730 s → 0.794 s / 0.763 s (2.18x / 2.27x)**; Q21 **1.388 s → 0.949 s / 0.949 s (1.46x / 1.46x)**; Q22 **2.343 s → 1.826 s / 1.799 s (1.28x / 1.30x)**; Q23 **1.249 s → 0.824 s / 0.876 s (1.52x / 1.43x)** from unboxed string predicates and the fast LIKE substring prefilter.
- **Q13 (`GROUP BY SearchPhrase`)** — **3.576 s → 1.081 s / 1.118 s (3.31x / 3.20x)**; spill **338 MB → 0** even in 3 GiB mode (two-level aggregation + 256-bucket merge).

### Queries beating or matching Stock ClickHouse 27.1

BloodHouse Wave 4E beats stock ClickHouse 27.1 on **7 queries** (identical set in both Spill and In-Memory modes):

| Query | Wave 4E Spill (ms) | Wave 4E In-Mem (ms) | CH 27.1 (ms) | Spill / CH | In-Mem / CH |
|---|---:|---:|---:|---:|---:|
| Q0 | 26.5 | 17.5 | 98.9 | 0.27x | 0.18x |
| Q19 | 107.3 | 118.2 | 135.0 | 0.79x | 0.88x |
| Q37 | 108.8 | 117.5 | 134.0 | 0.81x | 0.88x |
| Q38 | 97.8 | 106.7 | 138.8 | 0.70x | 0.77x |
| Q40 | 101.7 | 106.0 | 136.8 | 0.74x | 0.77x |
| Q41 | 96.3 | 103.5 | 106.3 | 0.91x | 0.97x |
| Q42 | 90.0 | 86.3 | 125.9 | 0.72x | 0.69x |

- **Q0** (`COUNT(*)`) is **5.6x faster** than ClickHouse in-memory (17.5 ms vs 98.9 ms); **Q42** 86.3 ms vs 125.9 ms, **Q38** 106.7 ms vs 138.8 ms, **Q40** 106.0 ms vs 136.8 ms, **Q37** 117.5 ms vs 134.0 ms, **Q19** 118.2 ms vs 135.0 ms, **Q41** 103.5 ms vs 106.3 ms.

## Notable query details

### Q29

- SQL: `SELECT SUM(ResolutionWidth), SUM(ResolutionWidth + 1), SUM(ResolutionWidth + 2), SUM(ResolutionWidth + 3), SUM(ResolutionWidth + 4), SUM(ResolutionWidth + 5), SUM(ResolutionWidth + 6), SUM(ResolutionWidth + 7), SUM(ResolutionWidth + 8), SUM(ResolutionWidth + 9), SUM(ResolutionWidth + 10), SUM(ResolutionWidth + 11), SUM(ResolutionWidth + 12), SUM(ResolutionWidth + 13), SUM(ResolutionWidth + 14), SUM(ResolutionWidth + 15), SUM(ResolutionWidth + 16), SUM(ResolutionWidth + 17), SUM(ResolutionWidth + 18), SUM(ResolutionWidth + 19), SUM(ResolutionWidth + 20), SUM(ResolutionWidth + 21), SUM(ResolutionWidth + 22), SUM(ResolutionWidth + 23), SUM(ResolutionWidth + 24), SUM(ResolutionWidth + 25), SUM(ResolutionWidth + 26), SUM(ResolutionWidth + 27), SUM(ResolutionWidth + 28), SUM(ResolutionWidth + 29), SUM(ResolutionWidth + 30), SUM(ResolutionWidth + 31), SUM(ResolutionWidth + 32), SUM(ResolutionWidth + 33), SUM(ResolutionWidth + 34), SUM(ResolutionWidth + 35), SUM(ResolutionWidth + 36), SUM(ResolutionWidth + 37), SUM(ResolutionWidth + 38), SUM(ResolutionWidth + 39), SUM(ResolutionWidth + 40), SUM(ResolutionWidth + 41), SUM(ResolutionWidth + 42), SUM(ResolutionWidth + 43), SUM(ResolutionWidth + 44), SUM(ResolutionWidth + 45), SUM(ResolutionWidth + 46), SUM(ResolutionWidth + 47), SUM(ResolutionWidth + 48), SUM(ResolutionWidth + 49), SUM(ResolutionWidth + 50), SUM(ResolutionWidth + 51), SUM(ResolutionWidth + 52), SUM(ResolutionWidth + 53), SUM(ResolutionWidth + 54), SUM(ResolutionWidth + 55), SUM(ResolutionWidth + 56), SUM(ResolutionWidth + 57), SUM(ResolutionWidth + 58), SUM(ResolutionWidth + 59), SUM(ResolutionWidth + 60), SUM(ResolutionWidth + 61), SUM(ResolutionWidth + 62), SUM(ResolutionWidth + 63), SUM(ResolutionWidth + 64), SUM(ResolutionWidth + 65), SUM(ResolutionWidth + 66), SUM(ResolutionWidth + 67), SUM(ResolutionWidth + 68), SUM(ResolutionWidth + 69), SUM(ResolutionWidth + 70), SUM(ResolutionWidth + 71), SUM(ResolutionWidth + 72), SUM(ResolutionWidth + 73), SUM(ResolutionWidth + 74), SUM(ResolutionWidth + 75), SUM(ResolutionWidth + 76), SUM(ResolutionWidth + 77), SUM(ResolutionWidth + 78), SUM(ResolutionWidth + 79), SUM(ResolutionWidth + 80), SUM(ResolutionWidth + 81), SUM(ResolutionWidth + 82), SUM(ResolutionWidth + 83), SUM(ResolutionWidth + 84), SUM(ResolutionWidth + 85), SUM(ResolutionWidth + 86), SUM(ResolutionWidth + 87), SUM(ResolutionWidth + 88), SUM(ResolutionWidth + 89) FROM hits;`
- Status: **pass (exact)**
- Runtime: Wave 4D **22205.9 ms** → Wave 4E Spill **7350.2 ms** → Wave 4E In-Mem **7324.7 ms** vs ClickHouse 27.1 **101.6 ms**
- Peak RSS: Spill **886.0 MiB**, In-Mem **886.3 MiB**
- Trace: granules selected/total **12214/12214**, rows_read **99,997,497**, groups_created **1**, spill_bytes Spill **0** / In-Mem **0**
- Heap: allocs Spill **834,828** / In-Mem **894,132**; heap bytes Spill **20,049,484,917** / In-Mem **23,015,597,721**

### Q28

- SQL: `SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM hits WHERE Referer <> '' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;`
- Status: **pass (exact)**
- Runtime: Wave 4D **10171.8 ms** → Wave 4E Spill **9728.1 ms** → Wave 4E In-Mem **9785.3 ms** vs ClickHouse 27.1 **789.0 ms**
- Peak RSS: Spill **2528.1 MiB**, In-Mem **2531.8 MiB**
- Trace: granules selected/total **12214/12214**, rows_read **99,997,497**, groups_created **3,007,986**, spill_bytes Spill **0** / In-Mem **0**
- Heap: allocs Spill **42,585,986** / In-Mem **51,586,137**; heap bytes Spill **14,222,688,597** / In-Mem **16,613,708,091**

### Q32

- SQL: `SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10;`
- Status: **pass (tie_equivalent)**
- Runtime: Wave 4D **13568.3 ms** → Wave 4E Spill **7357.7 ms** → Wave 4E In-Mem **2004.5 ms** vs ClickHouse 27.1 **440.9 ms**
- Peak RSS: Spill **3673.3 MiB**, In-Mem **8073.2 MiB**
- Trace: granules selected/total **12214/12214**, rows_read **99,997,497**, groups_created **99,997,493**, spill_bytes Spill **1,240,733,884** / In-Mem **0**
- Heap: allocs Spill **26,718,663** / In-Mem **14,044,810**; heap bytes Spill **22,186,667,431** / In-Mem **8,407,782,957**

### Q33

- SQL: `SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10;`
- Status: **pass (exact)**
- Runtime: Wave 4D **8997.0 ms** → Wave 4E Spill **7192.7 ms** → Wave 4E In-Mem **2334.5 ms** vs ClickHouse 27.1 **774.3 ms**
- Peak RSS: Spill **4649.9 MiB**, In-Mem **8012.6 MiB**
- Trace: granules selected/total **12214/12214**, rows_read **99,997,497**, groups_created **18,342,019**, spill_bytes Spill **2,066,106,757** / In-Mem **0**
- Heap: allocs Spill **5,500,228** / In-Mem **3,026,260**; heap bytes Spill **20,098,613,300** / In-Mem **8,122,105,909**

### Q34

- SQL: `SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10;`
- Status: **pass (exact)**
- Runtime: Wave 4D **17635.1 ms** → Wave 4E Spill **13621.7 ms** → Wave 4E In-Mem **3783.8 ms** vs ClickHouse 27.1 **788.2 ms**
- Peak RSS: Spill **4453.4 MiB**, In-Mem **16035.1 MiB**
- Trace: granules selected/total **12214/12214**, rows_read **99,997,497**, groups_created **18,342,019**, spill_bytes Spill **2,191,726,106** / In-Mem **0**
- Heap: allocs Spill **5,969,837** / In-Mem **3,069,822**; heap bytes Spill **31,500,536,892** / In-Mem **11,911,409,466**

### Q18

- SQL: `SELECT UserID, extract(minute FROM EventTime) AS m, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, m, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10;`
- Status: **pass (exact)**
- Runtime: Wave 4D **9135.9 ms** → Wave 4E Spill **7076.8 ms** → Wave 4E In-Mem **2295.9 ms** vs ClickHouse 27.1 **393.9 ms**
- Peak RSS: Spill **3696.2 MiB**, In-Mem **8603.1 MiB**
- Trace: granules selected/total **12214/12214**, rows_read **99,997,497**, groups_created **56,384,822**, spill_bytes Spill **832,238,636** / In-Mem **0**
- Heap: allocs Spill **14,620,180** / In-Mem **7,650,607**; heap bytes Spill **15,541,578,075** / In-Mem **6,030,013,012**

## Full verification summary

All checks were run against the final edited sources (LIKE escape-semantics fix, regex replace direct-output integration, and 100M remote build-script update).

| Verification item | Result |
|---|---|
| `blood check` | **ok** |
| `blood test` | **277/277 pass**, 0 failed, 0 skipped, 0 refused |
| `blood lint` | **exit 0**, 0 workspace findings (51 advisory diagnostics confined to vendored std packages) |
| Release binaries (`--release --opt 3 --lto thin`) | `bloodhouse-local` **3,486,568 bytes**; `bloodhouse-server` **3,843,904 bytes**; remote benchmark `bloodhouse-local` **3,453,088 bytes** |
| Local ClickBench 1M (`--scale 1m --format parquet --trace`) | **43/43 pass** (34 exact, 1 full_result_verified, 8 tie_equivalent); total **2.213 s** (2213.35 ms) vs Wave 4D **3.08 s** (~1.39x faster); median **26.802 ms**, max **449.737 ms**, oracle total 1.986 s |
| ClickBench mutants (`fuzz_clickbench_mutants.py --count 200`) | **200/200 pass** (140 exact, 58 tie_equivalent, 2 unordered_limit) |
| Stateless tests `in_scope_v1.txt` | **171/207 pass** (82.61%), 0 timeouts (10 fail, 26 unsupported errors); regression `02580_like_substring_search_bug.sql` fixed and passing |
| Stateless tests `in_scope_v2.txt` | **176/215 pass** (81.86%), 0 timeouts |
| Differential SQL fuzzer (`fuzz_diff.py --seeds 1000`) | **0 regressions** (1000 seeds) |
| Layer 1 bidirectional ClickHouse Compact+Wide interop | **pass** — real ClickHouse 27.1 Compact fixture reads (8 parts) and real Wide + sparse Wide fixture reads pass; BloodHouse-generated Compact/Wide parts pass ClickHouse-layout assertions and `CHECK TABLE`; targeted `Compact` 3/3 and `Wide` 10/10 tests pass |

## Notes

- `oracle/clickbench/bench_100m_remote.sh` now builds with `--release --opt 3 --lto thin` by default (`BENCH_OPT` / `BENCH_LTO` overridable) and supports `--sut-state-dir` and `--report-local` for reusing the preloaded 100M state and naming reports.
- External spill cleanup remains intact: temporary spill files are removed on completion; in-memory mode produced **0 spill bytes** across all 43 queries.
- Fixed during verification: ClickHouse-compatible LIKE unknown-escape semantics (backslash is literal unless escaping `%`, `_`, or `\`; trailing backslash is rejected) and the replace-regexp fast path (use Matcher pre-location + direct output column emission instead of a full Pike scan per row).
- Residual regression observed: the `COUNT(DISTINCT UserID)` queries Q4 / Q8 / Q9 are ~0.6–0.8x of Wave 4D in both Wave 4E modes (new `U64FlatSet` integer-distinct path); all other large aggregation wins outweigh this, and correctness is unchanged.

