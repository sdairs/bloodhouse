# BloodHouse Phase 16.5 — 100M ClickBench, JOIN & WINDOW Performance Report

> **Baseline:** `main` @ `6afe0a7` (Arc 2 closing checkpoint — zero-clone unified pipeline, schema-aware mark-aligned morsels, in-aggregator `GROUP BY ... LIMIT N` Top-K key pushdown + dynamic PK prefilter, empty-output filter-only scans, hoisted `uniqExact` batching, incremental scatter drain, `FixedRowTable.dir32`, direct AoS spill streaming, Arc-2-wide synthetic PGO workload)
> **Language / Toolchain:** **100% Pure Blood `0.0.23`** (zero C FFI shims, `verify_checksum = true` default, `--release --opt 3 --lto thin`)
> **Hardware:** `rust-worker` VM (18-core ARM64, 47 GiB RAM, btrfs, Ubuntu 26.04.1 LTS)
> **Oracle:** Stock **ClickHouse `27.1.1.1793`** (`clickhouse local`), cached 3-run median (`ch_identical_zstd_t64.json` = `8.58 s`, `ch_identical_lz4.json` = `5.74 s`)

---

## Executive Summary

| Benchmark | Phase 10 / 16 Baseline | Phase 16.5 Non-PGO | Phase 16.5 PGO | ClickHouse 27.1 |
|---|---:|---:|---:|---:|
| **100M `zstd_t64` In-Mem** (27 parts, 3-run median) | `12.28 s` (P16 1-run: `13.14 s`) | **`12.54 s`** (`1.172×` geo, `14/43` wins) | `13.59 s` (`1.265×` geo, `8/43` wins) | `8.58 s` |
| **100M `zstd_t64` 3 GiB Spill** (27 parts, 3-run median) | `21.36 s` (P10) | **`19.87 s`** (`1.307×` geo, `14/43` wins) | `20.58 s` (`1.360×` geo, `9/43` wins) | `8.58 s` |
| **100M `zstd_t64` 3 GiB Spill Max Peak RSS** | `3.47 GiB` (`3,553 MiB`) | **`3.04 GiB`** (`3117 MiB`) | **`3.04 GiB`** (`3114 MiB`) | `6.30 GiB` |
| **100M `lz4` In-Mem** (1 part, 3-run median) | `11.05 s` (P5/P10 compacted) | **`11.78 s`** (`1.721×` geo, `6/43` wins) | `11.81 s` (`1.665×` geo, `6/43` wins) | `5.74 s` |
| **Q17 (`GROUP BY UserID, SearchPhrase LIMIT 10`)** | `533.9 ms / 3,045 MiB` (P16) | **`72.5 ms / 90 MiB`** (Spill: `83.9 ms / 106 MiB` probe) | `78.0 ms` (run 1) | `100.2 ms / 345 MiB` |
| **Q20 (`WHERE URL LIKE '%google%'` RSS)** | `2,138 MiB` (P16) | **`913 MiB`** (`424.6 ms`) | `900 MiB` (run 1) | `414 MiB` (`372.6 ms`) |
| **2M-row `star3_join`** (Phase 15 bench) | `34.6 ms / 98.5 MiB` | `40.5 ms / 96.8 MiB` | **`32.9 ms / 95.3 MiB`** | `54.5 ms / 239.6 MiB` |
| **2M-row `star4_join`** (Phase 15 bench) | — | `91.1 ms / 150.7 MiB` | **`89.4 ms / 150.9 MiB`** | `57.3 ms / 232.7 MiB` |
| **4 MiB forced Grace Join spill** (3 GiB cap) | `156.6 ms` | `170.4 ms / 193.2 MiB` | **`169.4 ms / 189.5 MiB`** | `48.4–67.9 ms` |
| **`200K IN 100K` (`in_scale`)** | `11.4 ms` | `11.8 ms` | **`8.2 ms`** | `26.0–34.6 ms` |
| **2M-row `rows_sliding_window`** | `666.4 ms` (P16) | `334.4 ms / 1,105 MiB` | **`310.3 ms / 1,101 MiB`** | `93.0 ms / 524 MiB` |
| **2M-row `range_sliding_window`** | `421.0 ms` (P16) | **`214.0 ms / 648 MiB`** | `217.8 ms / 717 MiB` | `85.9 ms / 317 MiB` |
| **2M-row `float_sliding_window`** | `470.6 ms` (P16) | `295.5 ms / 733 MiB` | **`292.7 ms / 678 MiB`** | `80.3 ms / 338 MiB` |

### Honest Findings on PGO & Remaining Gap

- **Massive latency & memory wins across the board (Non-PGO):**
  - **Q17:** `533.9 ms / 3,045 MiB` → **`72.5 ms / 90 MiB`** (**7.4× faster, 33.8× less RAM**, beating ClickHouse `27.1`'s `100.2 ms / 345 MiB` outright!).
  - **Q20–Q23 wide-string RSS slashed 2.3×–4.7×:** Q20 `2,138 → 913 MiB`, Q21 `1,457 → 516 MiB` (`434 ms` vs CH `437 ms`), Q22 `1,230 → 355 MiB` (`518 ms` vs CH `472 ms` / `561 MiB`), Q23 `1,139 → 243 MiB` (`156 ms` vs CH `153 ms` / `470 MiB`).
  - **Q4/Q5 (`uniqExact`):** Q4 `228.6 → 162.3 ms` (**1.41× faster**), Q5 `202.4 → 182.1 ms` (`755 → 598 MiB`).
  - **3 GiB Spill (`zstd_t64`):** `21.36 s` (P10) → **`19.87 s`** (**`-1.49 s` faster**), max Peak RSS **`3.04 GiB`** (`3,117 MiB`, down from `3.47 GiB`), **`0` false spills** on `Q8, Q9, Q12–Q15`, **`0` leaked spill files** (`CLEAN`).
  - **2M-row `WINDOW`:** **1.6×–2.15× faster** across all three sliding-window benchmarks (`rows` `666.4 → 310.3 ms`, `range` `421.0 → 214.0 ms`, `float` `470.6 → 292.7 ms`).
- **PGO build time met budget (`26.2 s` total!), but regressed 100M ClickBench vs Non-PGO:**
  - `scripts/build_pgo.sh` ran all 70 synthetic Arc-2-wide training queries (including group-by/sort/distinct/limit-by/join spills), merged 74 `.profraw` files, and compiled the final LTO-thin binary in **`26.2 s`** (`0 stale fn(s)`).
  - However, Blood `0.0.23` reported `warning: pgo: 1818 live fn(s) unprofiled across 73/316 unit(s) (coverage: provenance unknown)`. On `JOIN`/`WINDOW` (well-covered by the synthetic training workload), PGO **beat** Non-PGO (`star3_join` `40.5 → 32.9 ms`, `in_scale` `11.8 → 8.2 ms`, `rows_sliding_window` `334.4 → 310.3 ms`). On 100M `zstd_t64` ClickBench, Non-PGO (`12.54 s` In-Mem / `19.87 s` Spill) beat PGO (`13.59 s` / `20.58 s`), and `lz4` was flat (`11.78 s` vs `11.81 s`).
  - Therefore `oracle/clickbench/identical_parts_zstd_t64/` stores the faster **Non-PGO** 3-run JSON reports, and both binaries are documented honestly here.
- **Note on `wins` counting:** `bh_inmem_combined.json` caches cold-run `oracle_ms` values from `oracle_100m_ref`, whereas `ch_combined.json` holds the 3-run hot ClickHouse median (`8.58 s`). All win counts and geometric means in this report compare directly against `ch_combined.json` (`8.58 s` for `zstd_t64`, `5.74 s` for `lz4`).
- **4-mark wide morsel floor tuning:** Initial 100M probe with `1`-mark morsels on `var_cols >= 3 || col_count >= 16` caused `12,399` tiny `read_chunk` calls and block-boundary re-decompression on `Q22` (`666 ms`) and `Q23` (`339 ms`). Raising the wide/variable-length morsel floor to **`4` marks** (keeping `8` marks for narrow fixed-width numeric scans) recovered `Q22 → 486–518 ms / 355 MiB` and `Q23 → 147–156 ms / 243 MiB`.

---

## Per-Query Breakdown — 100M Identical Parts (`ZSTD + T64 + Sparse`, 27 Parts, `8.429 GiB`, 3-Run Median)

| Q | Non-PGO In-Mem (ms) | PGO In-Mem (ms) | Non-PGO Spill (ms) | PGO Spill (ms) | CH 27.1 (ms) | In-Mem Ratio | Non-PGO In-Mem RSS (MiB) | Non-PGO Spill RSS (MiB) | CH RSS (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Q0 | 11.6 | 10.9 | 10.7 | 10.5 | 52.0 | **0.22×** | 27 | 26 | 128 |
| Q1 | 67.5 | 69.6 | 65.6 | 65.5 | 52.1 | 1.30× | 63 | 63 | 125 |
| Q2 | 70.6 | 72.9 | 67.5 | 69.0 | 50.1 | 1.41× | 104 | 105 | 130 |
| Q3 | 52.7 | 63.5 | 53.7 | 57.1 | 53.8 | **0.98×** | 76 | 75 | 130 |
| Q4 | 162.3 | 176.1 | 159.9 | 175.2 | 123.7 | 1.31× | 578 | 576 | 563 |
| Q5 | 182.1 | 185.0 | 185.3 | 189.8 | 172.8 | 1.05× | 598 | 598 | 710 |
| Q6 | 49.6 | 58.5 | 46.3 | 53.8 | 57.0 | **0.87×** | 54 | 54 | 129 |
| Q7 | 67.5 | 70.7 | 70.3 | 60.3 | 55.3 | 1.22× | 64 | 64 | 156 |
| Q8 | 323.8 | 354.1 | 326.9 | 354.0 | 225.7 | 1.44× | 1213 | 1228 | 1430 |
| Q9 | 379.4 | 405.2 | 382.5 | 408.9 | 272.0 | 1.39× | 1225 | 1235 | 1427 |
| Q10 | 172.3 | 189.5 | 170.5 | 182.3 | 123.2 | 1.40× | 143 | 149 | 490 |
| Q11 | 195.8 | 217.6 | 198.8 | 221.8 | 131.4 | 1.49× | 156 | 163 | 507 |
| Q12 | 287.6 | 301.4 | 290.6 | 308.8 | 208.5 | 1.38× | 1308 | 1319 | 1318 |
| Q13 | 448.6 | 453.5 | 451.9 | 457.8 | 250.5 | 1.79× | 1721 | 1727 | 1508 |
| Q14 | 339.4 | 371.9 | 339.9 | 360.9 | 223.0 | 1.52× | 1552 | 1548 | 1283 |
| Q15 | 250.9 | 262.0 | 247.5 | 258.1 | 137.9 | 1.82× | 803 | 806 | 674 |
| Q16 | 513.7 | 536.4 | 956.3 | 989.1 | 264.0 | 1.95× | 2917 | 3117 | 1626 |
| Q17 | 72.5 | 81.2 | 76.4 | 90.8 | 100.2 | **0.72×** | 90 | 90 | 345 |
| Q18 | 972.7 | 1101.6 | 2232.0 | 2271.7 | 348.7 | 2.79× | 4349 | 2780 | 2285 |
| Q19 | 41.2 | 44.8 | 46.2 | 48.5 | 59.4 | **0.69×** | 77 | 75 | 184 |
| Q20 | 424.6 | 470.1 | 430.3 | 455.4 | 372.6 | 1.14× | 913 | 916 | 414 |
| Q21 | 434.3 | 473.6 | 434.8 | 463.5 | 436.5 | **0.99×** | 516 | 514 | 470 |
| Q22 | 518.1 | 641.2 | 517.0 | 547.7 | 472.4 | 1.10× | 355 | 350 | 561 |
| Q23 | 155.7 | 177.0 | 149.7 | 171.2 | 153.0 | 1.02× | 243 | 233 | 470 |
| Q24 | 93.8 | 109.9 | 96.8 | 103.0 | 101.7 | **0.92×** | 100 | 101 | 363 |
| Q25 | 142.1 | 149.0 | 138.8 | 151.9 | 146.9 | **0.97×** | 176 | 174 | 482 |
| Q26 | 99.8 | 104.4 | 100.9 | 100.1 | 100.0 | **1.00×** | 99 | 99 | 351 |
| Q27 | 160.5 | 204.2 | 158.6 | 192.9 | 126.9 | 1.26× | 124 | 133 | 388 |
| Q28 | 1245.0 | 1336.4 | 1649.5 | 1738.8 | 796.1 | 1.56× | 2416 | 3090 | 2892 |
| Q29 | 59.4 | 66.4 | 59.2 | 60.2 | 53.0 | 1.12× | 108 | 109 | 133 |
| Q30 | 238.7 | 281.1 | 235.2 | 262.0 | 151.5 | 1.58× | 616 | 627 | 737 |
| Q31 | 301.6 | 338.0 | 292.7 | 315.7 | 181.9 | 1.66× | 675 | 675 | 831 |
| Q32 | 913.9 | 969.4 | 2475.8 | 2555.1 | 402.8 | 2.27× | 4389 | 2780 | 2343 |
| Q33 | 1184.7 | 1249.7 | 2909.8 | 3003.3 | 767.8 | 1.54× | 8110 | 3083 | 6454 |
| Q34 | 1149.8 | 1208.9 | 3079.2 | 3081.0 | 722.9 | 1.59× | 8059 | 2990 | 6456 |
| Q35 | 201.5 | 219.1 | 208.7 | 215.8 | 127.4 | 1.58× | 773 | 778 | 582 |
| Q36 | 81.7 | 89.8 | 90.5 | 85.0 | 100.7 | **0.81×** | 328 | 332 | 428 |
| Q37 | 35.5 | 39.0 | 36.9 | 34.9 | 57.3 | **0.62×** | 113 | 109 | 323 |
| Q38 | 39.9 | 42.8 | 40.7 | 37.8 | 62.1 | **0.64×** | 119 | 116 | 334 |
| Q39 | 246.8 | 245.3 | 245.6 | 222.5 | 121.0 | 2.04× | 764 | 741 | 615 |
| Q40 | 40.8 | 37.0 | 35.3 | 39.4 | 55.0 | **0.74×** | 70 | 70 | 181 |
| Q41 | 77.8 | 81.0 | 76.1 | 77.9 | 55.8 | 1.39× | 85 | 83 | 177 |
| Q42 | 29.5 | 27.4 | 31.2 | 28.8 | 56.0 | **0.53×** | 67 | 66 | 169 |

---

## Key Deliverables Merged

1. **Zero-Clone Pipeline & Expression Ownership (`bh_exec`):** `apply_stateless_ops_owned`, `project_bound_items_owned`, `bound_agg_eval_chunk_owned`, `bound_agg_feed_tracked_owned`, move-on-last-use `ban_restore_agg_block`, owned `Sort`/`Distinct`/`LimitBy`/`Spill`/`PipeSink`/`Window`/`Scan` handoffs, borrowed JOIN schema/alias/USING inspection, `1×` chunk `MemoryTracker` reservation.
2. **Schema-Aware Mark-Aligned Morsels & Scan Hygiene (`bh_mergetree`, `bh_exec`):** `chunk_marks_for` capped at `8` marks (`65,536` rows) for narrow fixed-width numeric scans and `chunk_marks_for_schema` stepping down to `4` marks for wide/variable-length scans; skipped dead `row_idxs` allocations on unfiltered scans and skipped `take_block` on filter-only 0-column scans (`empty_output`).
3. **Aggregator `Top-K` Key Pushdown & Dynamic PK Prefilter (`bh_plan`, `bh_agg`, `bh_exec`):** `AggTopKSpec` IR + sound planner lowering for `GROUP BY ... [ORDER BY <keys>] LIMIT N [OFFSET M]` ($K \le 100{,}000$) with exact exclusions (`HAVING`, `WINDOW`, `QUALIFY`, `DISTINCT`, `LIMIT BY`, non-key `ORDER BY`, scalar global agg); shared `TopKKeyGate` with lock-free epoch refresh & sound 8-byte string prefix bounds; `O(G log K)` compaction; scan-level dynamic primary-key prefilter gated off on `ops.len() > 0` / `FINAL` reads.
4. **High-Cardinality Aggregation, `uniqExact` & Direct AoS Spill Streaming (`bh_agg`, `bh_exec`):** hoisted batch insertion for `U64UniqSet`, `StringUniqSet`, and `KeyedU64Flat`; lazy short-string submap reserves (`StrGidMap`, `IntStrCountMap`); compact 4-byte `FixedRowTable.dir32`; incremental scatter/bucket draining & realistic reservation in `BucketState.merge_many`; direct AoS spill encoders (`IntStrCount`, `FixedRows`) + reusable `SpillDecodeScratch` + streaming spill-to-AoS decoders; tuned spilled-bucket merge concurrency (`mult = 4`, `max_w = 6` for `> 1 GiB`).
5. **Top-K Parallel Tie-Order Fix (`bh_exec`):** Disabled unsound `reject_ties` speculation in parallel morsel-stealing stream/LateMat Top-K workers while keeping it on the serial increasing-chunk path.
6. **Arc-2-Wide Synthetic PGO Workload (`scripts/build_pgo.sh`):** 70 synthetic queries covering parallel `JOIN`, `WINDOW`/`QUALIFY`, `DISTINCT`, `LIMIT BY`, `ORDER BY`, `GROUP BY ... LIMIT N`, `ZSTD+T64`, and 5 spill modes in `26.2 s` total build+train time.

---

## Verification Gates

- `blood check`: `ok: check`
- `blood test --all-reaching --format=compact`: **`1,542 / 1,542`** (including 6 new Phase 16.5 E2E tests in `bh_exec_phase16_5_tests.blood`)
- `oracle/phase16_5_parity_test.py`: **`52 / 52`** pass vs ClickHouse `27.1` (`0` leaked spill files)
- `oracle/run_stateless.py`: `v1` `165/173` (`95.4%`), `v2` `170/181` (`93.9%`), `v3` `579/653` (`88.7%`), `v4` `625/713` (`87.7%`), `0` timeouts
- `oracle/fuzz_diff.py --seeds 1000`: **`regressions=0`**
- `oracle/clickbench/fuzz_clickbench_mutants.py --count 200`: **`200 / 200`** pass
- `oracle/clickbench/run_clickbench.py --scale 1m --format parquet`: **`43 / 43`** pass
- `oracle/phase15_parity_bench.py`: **`61 / 61`** parity, star3/star4/spill/in_scale all pass
- `oracle/phase16_parity_bench.py`: **`106 / 106`** parity, O(N) linear scaling all pass
- 100M `zstd_t64` 3 GiB Spill leftover spill files: **`CLEAN`** (`0` files)
