# BloodHouse Wave 4D — 100,000,000-row ClickBench Report

## Environment & dataset

- Remote host: `rust-worker` (18-core Apple M5 Max via Linux VM, 15 GiB RAM, 1.2 TB disk)
- Dataset: 100 Parquet files under `~/data/clickbench/hits_100m_parquet/` — 99,997,497 rows
- SUT: `bloodhouse-local` built natively with Blood 0.0.19
- SUT args: `['--threads', '18', '--max-bytes-before-external-group-by', '3221225472']`
- Oracle: ClickHouse 27.1.1.1793 (cached 100M reference outputs)

## 100M ingest

- Rows loaded: **99,997,497** (expected 99,997,497)
- Total ingest time: **205.39 s** (205,388.16 ms), ingest peak RSS **5458.3 MiB**
- `SELECT COUNT(*) FROM hits`: **99997497**
- `CHECK TABLE hits`: **1**
- BloodHouse 100M query budget: 3 GiB external group-by budget split across 18 workers (`--threads 18 --max-bytes-before-external-group-by 3221225472`)
- Disk footprint (`du -sh ~/data/clickbench/bh_100m_db`): **15G**

## 100M ClickBench 43/43 scoreboard

- Result: **43/43 pass**, 0 fail, 0 error, 0 timeout
- Verdicts: `{"exact": 35, "full_result_verified": 2, "tie_equivalent": 6}`
- BloodHouse total: **115.24 s** (115237.1 ms); ClickHouse 27.1 total: **10.78 s** (10779.0 ms); ratio **10.69x**
- BloodHouse median: **745.2 ms** (ClickHouse 179.6 ms, ratio 4.15x)
- Fastest: **Q0** 20.8 ms (ClickHouse 98.9 ms)
- Slowest: **Q29** 22205.9 ms (ClickHouse 101.6 ms)
- Max BloodHouse peak RSS: **4574.2 MiB**

## Per-query results

| Query | Status | Verdict | BH 100M (ms) | CH 27.1 100M (ms) | Ratio (BH/CH) | BH peak RSS (MiB) | Granules sel/total | Bytes read (compr. / uncomp.) | Spill bytes | Groups |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q0 | pass | exact | 20.8 | 98.9 | 0.21x | 23.1 | 0/0 | 0 / 0 | 0 | 0 |
| Q1 | pass | exact | 264.1 | 89.6 | 2.95x | 51.8 | 12214/12214 | 2885223 / 199994994 | 0 | 1 |
| Q2 | pass | exact | 131.2 | 101.2 | 1.30x | 70.4 | 12214/12214 | 52969534 / 399989988 | 0 | 1 |
| Q3 | pass | exact | 172.7 | 90.1 | 1.92x | 84.7 | 12214/12214 | 203770343 / 799979976 | 0 | 1 |
| Q4 | pass | exact | 1003.4 | 157.7 | 6.36x | 1151.6 | 12214/12214 | 203770343 / 799979976 | 0 | 1 |
| Q5 | pass | exact | 1391.7 | 228.0 | 6.10x | 1533.3 | 12214/12214 | 382724753 / 1539616318 | 0 | 1 |
| Q6 | pass | exact | 135.1 | 79.5 | 1.70x | 65.5 | 12214/12214 | 1331138 / 199994994 | 0 | 1 |
| Q7 | pass | exact | 208.8 | 101.3 | 2.06x | 52.1 | 12214/12214 | 2885223 / 199994994 | 0 | 18 |
| Q8 | pass | exact | 728.5 | 290.8 | 2.50x | 1141.3 | 12214/12214 | 278307940 / 1199969964 | 0 | 9040 |
| Q9 | pass | exact | 771.8 | 313.6 | 2.46x | 1145.1 | 12214/12214 | 331277474 / 1599959952 | 0 | 9040 |
| Q10 | pass | exact | 383.6 | 168.6 | 2.27x | 164.6 | 12214/12214 | 218556215 / 1623240468 | 0 | 165 |
| Q11 | pass | exact | 358.9 | 179.9 | 2.00x | 176.1 | 12214/12214 | 229746675 / 1823235462 | 0 | 302 |
| Q12 | pass | exact | 631.9 | 242.9 | 2.60x | 1407.1 | 12214/12214 | 382724753 / 1539616318 | 0 | 6019102 |
| Q13 | pass | exact | 3575.6 | 326.6 | 10.95x | 4493.5 | 12214/12214 | 586109919 / 2338482182 | 338129970 | 6019102 |
| Q14 | pass | exact | 816.1 | 285.9 | 2.85x | 2306.2 | 12214/12214 | 414487576 / 1739332784 | 0 | 6474212 |
| Q15 | pass | exact | 397.6 | 180.8 | 2.20x | 1004.3 | 12214/12214 | 203770343 / 799979976 | 0 | 17630976 |
| Q16 | pass | exact | 3674.0 | 314.0 | 11.70x | 3435.0 | 12214/12214 | 586495096 / 2339596294 | 445242815 | 24070560 |
| Q17 | pass | exact | 3919.6 | 133.0 | 29.46x | 3589.7 | 12214/12214 | 586495096 / 2339596294 | 449289404 | 24070560 |
| Q18 | pass | exact | 9135.9 | 393.9 | 23.20x | 3741.8 | 12214/12214 | 967948479 / 2739586282 | 826942832 | 56384822 |
| Q19 | pass | exact | 116.0 | 135.0 | 0.86x | 72.6 | 2746/12214 | 58163437 / 180024656 | 0 | 0 |
| Q20 | pass | exact | 1730.4 | 430.0 | 4.02x | 1761.8 | 12214/12214 | 2658960474 / 9838817983 | 0 | 1 |
| Q21 | pass | tie_equivalent | 1387.7 | 498.8 | 2.78x | 1859.0 | 12214/12214 | 3041685227 / 11378434301 | 0 | 677 |
| Q22 | pass | exact | 2343.3 | 534.2 | 4.39x | 1577.8 | 12214/12214 | 5490598012 / 22083252890 | 0 | 3673 |
| Q23 | pass | exact | 1248.6 | 287.1 | 4.35x | 280.3 | 12214/12214 | 2762212309 / 9978007213 | 0 | 0 |
| Q24 | pass | full_result_verified | 507.5 | 145.3 | 3.49x | 391.9 | 12214/12214 | 763620849 / 1939049250 | 0 | 0 |
| Q25 | pass | exact | 716.4 | 194.7 | 3.68x | 522.7 | 12214/12214 | 382724753 / 1539616318 | 0 | 0 |
| Q26 | pass | exact | 663.5 | 154.1 | 4.31x | 576.8 | 12214/12214 | 763620849 / 1939049250 | 0 | 0 |
| Q27 | pass | exact | 1155.0 | 179.6 | 6.43x | 1744.5 | 12214/12214 | 2661030393 / 10238807971 | 0 | 6486 |
| Q28 | pass | exact | 10171.8 | 789.0 | 12.89x | 2444.8 | 12214/12214 | 2265304385 / 7462438402 | 0 | 3007986 |
| Q29 | pass | exact | 22205.9 | 101.6 | 218.46x | 952.2 | 12214/12214 | 50084311 / 199994994 | 0 | 1 |
| Q30 | pass | exact | 819.3 | 205.8 | 3.98x | 1106.8 | 12214/12214 | 621587018 / 2538198648 | 0 | 5730331 |
| Q31 | pass | tie_equivalent | 936.8 | 225.0 | 4.16x | 2140.6 | 12214/12214 | 1392140033 / 3137348046 | 0 | 13172392 |
| Q32 | pass | tie_equivalent | 13568.3 | 440.9 | 30.77x | 3343.9 | 12214/12214 | 1010935598 / 1599959952 | 1363639656 | 99997493 |
| Q33 | pass | exact | 8997.0 | 774.3 | 11.62x | 4574.2 | 12214/12214 | 2658960474 / 9838817983 | 2171197889 | 18342019 |
| Q34 | pass | exact | 17635.1 | 788.2 | 22.37x | 4410.3 | 12214/12214 | 2658960474 / 9838817983 | 2211162750 | 18342019 |
| Q35 | pass | exact | 1732.5 | 159.9 | 10.84x | 2296.2 | 12214/12214 | 140483162 / 399989988 | 0 | 9762046 |
| Q36 | pass | exact | 234.0 | 138.7 | 1.69x | 703.5 | 92/12214 | 23655750 / 84072833 | 0 | 298787 |
| Q37 | pass | exact | 133.8 | 134.0 | 1.00x | 309.6 | 92/12214 | 6309699 / 55857566 | 0 | 42155 |
| Q38 | pass | tie_equivalent | 107.9 | 138.8 | 0.78x | 288.5 | 92/12214 | 23667173 / 85575709 | 0 | 13299 |
| Q39 | pass | tie_equivalent | 745.2 | 178.8 | 4.17x | 1496.2 | 92/12214 | 46075855 / 155597668 | 0 | 426328 |
| Q40 | pass | full_result_verified | 144.1 | 136.8 | 1.05x | 112.5 | 92/12214 | 7852427 / 19537388 | 0 | 41194 |
| Q41 | pass | tie_equivalent | 118.3 | 106.3 | 1.11x | 117.0 | 92/12214 | 4851457 / 16531636 | 0 | 10948 |
| Q42 | pass | exact | 97.5 | 125.9 | 0.77x | 85.9 | 92/12214 | 3260508 / 10520132 | 0 | 1440 |

## Notable queries (Q23, Q32, Q33)

### Q23

- SQL: `SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10;`
- Status: **pass** (exact)
- Runtime: BloodHouse **1248.6 ms** vs ClickHouse 27.1 **287.1 ms** (ratio 4.35x)
- BloodHouse peak RSS: **280.3 MiB**
- Granules selected/total: 12214/12214, bytes read compressed/uncompressed: 2762212309/9978007213
- Groups created: 0, spill bytes: **0**, spill time: 0 ns, aggregate time: 0 ns

### Q32

- SQL: `SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10;`
- Status: **pass** (tie_equivalent)
- Runtime: BloodHouse **13568.3 ms** vs ClickHouse 27.1 **440.9 ms** (ratio 30.77x)
- BloodHouse peak RSS: **3343.9 MiB**
- Granules selected/total: 12214/12214, bytes read compressed/uncompressed: 1010935598/1599959952
- Groups created: 99997493, spill bytes: **1363639656**, spill time: 116165675576 ns, aggregate time: 13471995668 ns

### Q33

- SQL: `SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10;`
- Status: **pass** (exact)
- Runtime: BloodHouse **8997.0 ms** vs ClickHouse 27.1 **774.3 ms** (ratio 11.62x)
- BloodHouse peak RSS: **4574.2 MiB**
- Granules selected/total: 12214/12214, bytes read compressed/uncompressed: 2658960474/9838817983
- Groups created: 18342019, spill bytes: **2171197889**, spill time: 78948697152 ns, aggregate time: 8901552031 ns

## Notes

- Parallel aggregation now supports all 9 aggregate kinds (including `Avg` and `UniqExact`) through per-worker `bh_agg.Aggregator.new_with_config` + `merge_from` and 256-bucket streaming finalization.
- Spill budget is divided per worker (`max(64 MiB, budget/W)`, or `max(64 KiB, budget/W)` for tiny test budgets), ensuring 18 concurrent workers stay inside the 3 GiB external group-by budget.
- Two-level/spilled queries stream 256 buckets with per-bucket `HAVING` + bounded `TopKHeap` finalization; spill files are cleaned up on completion/error so `<data_dir>/tmp/agg` stays empty.
- Harness: tie-equivalent LIMIT results allow arbitrary rows inside the boundary tie group while requiring all strictly better ordering-key rows to match exactly; full-result verification streams outputs to temp files and compares externally sorted files to avoid multi-GB Python memory and keep RSS measurements accurate.

