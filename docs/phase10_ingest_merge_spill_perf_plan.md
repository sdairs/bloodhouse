# BloodHouse Phase 10 Plan — Ingest, Vertical Merge, `MemoryTracker` & Spill Performance

> **Phase Scope & Swarm-Ready Plan**
> **Depends On:** Phase 9 Complete (`main` @ `c6e7e7d` — durable `bh_catalog`, per-table `TableLocks`, lock-free disk I/O, live merge cancellation/progress, safe DDL, 5-component mutated part names)
> **Unblocks:**
> - **Phase 11** (wires shared `Atomic<u64>` `MemoryTracker` with optional parent into HTTP `QueryContext`, `max_memory_usage`, and global `max_server_memory_usage`)
> - **Phases 13 & 14** (universal spill for `ORDER BY`, `DISTINCT`, `LIMIT BY`, and grace hash `JOIN` built on `MemoryTracker`)
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates (~2 min) + targeted 100M spill probes (`--queries 8,9,12,13,14,15,33,34 --runs 1 --reuse-db`) + **10m** `bench_ingest_merge.sh` during iteration → **1× 100M `bench_ingest_merge.sh --scale 100m`** + **3-run 100M `bench_identical_parts.sh --codec zstd_t64 --mode both --runs 3`** at phase end.
> **Frontier Note:** ClickHouse 26.12 Adaptive Codec Selection and hardware intrinsics (`prfm` / `crc32c` / `u64x2` SIMD) are **intentionally deferred out of Phase 10** so this swarm stays laser-focused on ingest/merge and spill/read-path performance in Pure Blood.

---

## 1. Phase Goal & Tight Scope

Phase 10 attacks the **two largest real-world performance gaps** verified in our post-Phase 8 audit using Pure-Blood engineering (no compiler/intrinsic dependencies required):

1. **100M Fresh Ingest & Merge:** `683.25 s` → target **`< 90 s`** (8×–15× faster vs ClickHouse 27.1's `44.56 s`)
2. **100M 3 GiB External Spill (`zstd_t64`):** `21.87 s` → target **`~15–16 s`** at `≤ 3.5 GiB` Peak RSS (**0 false spills** on `Q8, Q9, Q12–Q15`) + **In-Mem Read Path:** strictly faster than `12.53 s`

**Out of scope:** HTTP server concurrency (Phase 11), adaptive codec selection on merge, hardware intrinsics, and `JOIN`/`ORDER BY`/`WINDOW` rewrites (Phases 13–14).

---

## 2. Grounded Bottlenecks & Exact Post-Phase 9 Contracts

All line numbers and symbols below are verified against `main` @ `c6e7e7d`:

### A. Ingest Hot Paths
- **Zero-copy `normalize_block` (`packages/bh_mergetree/row_ops.blood:32-57`):** Currently calls `data.push_field(src.data.get_field(r))` for every cell (**10.5B** box/unbox ops on `100M × 105` cols) even when column names, order, and dtypes already match `metas` 1:1. Return/pass columns directly on schema match (validating `src.data.len() == block.rows`); add bulk typed column moves/reorders for column-order mismatches and fallback only on dtype coercion.
- **Reused codec scratch & buffered writes (`packages/bh_codec/bh_codec.blood:39-41`, `packages/bh_mergetree/writer.blood:516-610`):** `compress_block` allocates a fresh `lz4.CompressScratch.new()` per granule/substream (~1.5M+ hash-table allocations). Expose/thread reusable `CompressScratch` through `StreamPartWriter` / `WideStreamPartWriter`, and batch small writes into a buffered `Vec<u8>` writer (flushing in e.g. 256 KiB–1 MiB chunks) to eliminate ~1.5M unbuffered `write()` syscalls.
- **Open-once Parquet reader with parallel column decode (`packages/bh_parquet/bh_parquet.blood:140-214`, `packages/parquet/reader.blood:235, 487`):** `read_row_group` currently calls `open_read(path)` and `read_meta_from_fd(fd, size)` on every single row group (909×!) and decodes column chunks sequentially. Introduce a reusable `ParquetReader` (keeping `fd`, `size`, `meta`, `schema` across row groups), replace byte-by-byte copy loops in `parquet/reader.blood` with bulk slice appends, and decode projected columns concurrently (bounded worker count when `proj.len() >= 2`).
- **All-core lock-free `INFILE` ingest (`packages/bh_exec/bh_exec_impl.blood:15360-15425`, `15062`):** Remove the `min_u64(4u64, ...)` worker cap at `line 15362` so parallel Parquet ingest scales to `min(threads, files.len())`, rely on Phase 9's per-table lock-free `write_wide_part`, and tune `insert_block_for_spec_chunked` L0 flush batch sizing beyond tiny ~131k-row chunks (909 L0 parts → fewer, larger L0 parts within memory budget).

### B. Merge Hot Paths
- **Persistent `ReadMap` + cached marks in merge (`packages/bh_mergetree/reader.blood:3031-3068`, `packages/bh_mergetree/merge.blood:288-297, 439-448`):** Currently `read_part_next_granule` → `read_part_mark_block` opens/mmaps `data.bin` (compact) or calls `read_wide_part_range` (wide) and creates a fresh `BlockCache.new()` on **every single granule** (~5M cycles on 100M ClickBench!). Add a `MergePartCursor` holding open `ReadMap`(s), cached mark arrays, and a reusable `BlockCache` for the entire lifetime of the merge.
- **Vertical / Columnar K-way Merge (`packages/bh_mergetree/merge.blood:259-558`, `packages/bh_mergetree/row_ops.blood:485-496, 569-578`):**
  - Replace row-wise `append_row_from_block` (which also heap-`Box`es every `.Nullable` cell via `std.Box.new(new_inner)` at `row_ops.blood:485-496`!) with **Vertical Merge** matching ClickHouse defaults:
    - Activation thresholds: `rows >= 131_072` **and** `non_key_columns >= 11` (horizontal fast-path otherwise).
    - **Phase 1 (Sort-Key Pass):** Merge only `order_by` key columns across input parts (handling `dedup` if enabled), streaming primary key output and recording a compact `row_sources` vector (packed `(part_idx, local_row)` per surviving row, or compact run lengths for sequential runs from the same part).
    - **Phase 2 (Non-Key Column Pass):** For each non-key column sequentially (keeping peak RAM proportional to 1 column, not 105), gather values directly from the input parts' open `MergePartCursor`s following `row_sources` in tight columnar runs and write straight to the wide part's `.bin`/`.cmrk2`.
  - Also fix `.Nullable` in `append_value_view` (`row_ops.blood:485-496`) so horizontal merges stop allocating a `Box` per cell.
- **Disjoint parallel merges per table (`packages/bh_engine/bh_engine.blood:118-182`):** `list_merge_jobs()` currently returns at most 1 `MergeJob` per `(db, table)`, serializing single-table workloads like ClickBench `hits` onto 1 thread even with `--merge-threads 4`. Allow `dispatch_merge_round` to plan and dispatch multiple **disjoint part-range** merge jobs per table concurrently up to `merge_threads` (using Phase 9's per-table lock only for range reservation and commit).

### C. Shared `MemoryTracker` & Spill Concurrency
- **Shared `Atomic<u64>` `MemoryTracker` contract (new `packages/bh_storage/memory_tracker.blood` or inside `packages/bh_agg/`):**
  - Keep acyclic deps clean so **both** `bh_agg`, `bh_exec`, and future Phase 11 (`bh_http` / `bloodhouse-server`) and Phases 13–14 (`ORDER BY`, `DISTINCT`, `JOIN` spill) can use it without circular imports.
  - Core struct & API:
    - Fields: `used: Atomic<u64>`, `peak: Atomic<u64>`, `limit: u64` (`0` = unlimited), `parent: Option<Shared<MemoryTracker>>` (optional parent for Phase 11's global server limit!).
    - Methods: `new(limit: u64) -> MemoryTracker`, `new_child(limit: u64, parent: Shared<MemoryTracker>) -> MemoryTracker`, `try_reserve(bytes: u64) -> bool`, `reserve(bytes: u64)` (unconditional tracking + peak update, forwarding to parent), `release(bytes: u64)`, `current() -> u64`, `peak() -> u64`, `remaining() -> u64` (`u64.MAX` if unlimited), `should_spill(soft_ratio_pct: u64) -> bool`.
- **Eliminate false spills in `bh_agg` (`packages/bh_exec/bh_exec_impl.blood:9940-9980`):** Replace the isolated per-worker `total_budget * 20 / 100 / 18 = 34.1 MiB` formula (`line 9957`) with a query-scoped shared `MemoryTracker` so workers only spill when aggregate query memory actually approaches the budget. Eliminates false spills on `Q8, Q9, Q12–Q15` (real Peak RSS `0.94–1.95 GiB`, currently `+1.63 s` pure waste).
- **Adaptive spilled-bucket concurrency (`packages/bh_exec/bh_exec_impl.blood:11654-11695` and `11784-11820`):** Update **both** spilled-bucket merge sites to compute worker concurrency dynamically from `MemoryTracker.remaining()` headroom divided by estimated per-bucket RAM instead of hard-capping at `max_spilled_workers = 4` (for `> 1 GiB`) / `8`.

### D. Read-Path Codec & `mmap` Caching
- **Cache `SharedReadMap` in `PartCache` & reuse `BlockCache` (`packages/bh_mergetree/cache.blood:183-215`, `packages/bh_mergetree/reader.blood`):** Add a bounded `ReadMap` cache inside `PartCache` (evicted on `invalidate_table` / part retirement so Phase 9's safe `DROP`/`DETACH` never holds stale handles longer than needed) and reuse worker `BlockCache` across granules/parts to eliminate ~10k+ `mmap`/`munmap` syscalls per query.
- **Zero-copy `Multiple[T64, ZSTD]` (`packages/bh_codec/multiple_codec.blood:127-215`):**
  - `METHOD_ZSTD` (`lines 127-139`) currently allocates a fresh `tmp: Vec<u8>`, calls `std.compress.zstd.decompress_into`, and copies byte-by-byte into `dst`. Decode directly into destination slice/buffer (or a single reused scratch `Vec<u8>`) without the per-block allocation + copy loop.
  - `decode_multiple_body` (`lines 171-215`) copies `rest` into a fresh `current: Vec<u8>` and allocates `next: Vec<u8> = Vec.filled(usize_size, 0u8)` for every intermediate stage. Reuse caller-supplied scratch buffer(s) across blocks and avoid `resize_u8` zero-fill before LZ4 decode where possible.
- **Vectorized / word-at-a-time `T64` decode (`packages/bh_codec/t64_codec.blood:193, 462`):** Load each T64 bitplane word once per 64 elements and emit via `store_u{16,32,64}_le` instead of bit-by-bit loops.
- **Kernel readahead hints (`packages/bh_mergetree/fs_util.blood`):** Use Blood stdlib's existing **`std.ReadMap.advise(m, std.MmapAdvice.Sequential)`** / **`std.MmapAdvice.WillNeed`** (`/home/al/blood/std/mem/mmap_table.blood:128-154`) on mapped sequential part reads — **do not** invent raw `libc.madvise` bindings.

---

## 3. Swarm Execution Plan (One Single Job Per Subagent)

Follow `.agents/skills/bloodhouse-dev/SKILL.md`: scope each subagent to **20–35 turns (~4–8 min)** on **disjoint files**. Never run `ssh rust-worker` from inside subagents; the orchestrator runs remote checkpoints.

### Wave 1 — Parallel Foundation (All Disjoint Files, Run Together)
| Job | Owner Files (Disjoint) | Single Clear Deliverable |
|---|---|---|
| **10-Codec** | `packages/bh_codec/bh_codec.blood`, `multiple_codec.blood`, `t64_codec.blood` | Reusable `CompressScratch` API; zero-copy `Multiple[T64, ZSTD]` (eliminate `tmp` copy & intermediate `Vec.filled` allocs); word-at-a-time `T64` decode with `store_u{16,32,64}_le`. |
| **10-Parquet** | `packages/parquet/reader.blood`, `packages/bh_parquet/bh_parquet.blood` | Open-once `ParquetReader` (keep `fd`, `meta`, `schema` across row groups); bulk slice appends; bounded parallel column chunk decode. |
| **10-MemTracker** | `packages/bh_storage/memory_tracker.blood` (new), `packages/bh_storage/package.blood` (export), `packages/bh_storage/memory_tracker_tests.blood` | Lock-free `Atomic<u64>` `MemoryTracker` with optional `parent`, `try_reserve`/`reserve`/`release`/`peak`/`remaining`/`should_spill` + unit/concurrency tests. |
| **10-RowOps** | `packages/bh_mergetree/row_ops.blood` | Zero-copy `normalize_block` fast path on matching schema + bulk typed column copy/reorder + fix `.Nullable` per-cell `Box.new` churn in `append_value_view`. |
| **10-FsAdvice** | `packages/bh_mergetree/fs_util.blood` | Expose `fs_map_ro_seq` / `fs_advise_willneed` helpers wrapping `std.ReadMap.advise(m, .Sequential / .WillNeed)` + reusable buffered file writer (`BufFileWriter`) for `writer.blood`. |

### Wave 2 — Core Engine & Storage Integration (Parallel Across Disjoint Files)
*Starts once Wave 1 merges.*
| Job | Owner Files (Disjoint) | Depends On | Single Clear Deliverable |
|---|---|---|---|
| **10-Writer** | `packages/bh_mergetree/writer.blood` | `10-Codec`, `10-FsAdvice` | Thread reusable `lz4.CompressScratch` and `BufFileWriter` through `StreamPartWriter` and `WideStreamPartWriter` (preserve Phase 9 `fs_sync_tree_and_rename`). |
| **10-Cache** | `packages/bh_mergetree/cache.blood`, `packages/bh_mergetree/reader.blood` | `10-FsAdvice` | Bounded `ReadMap` cache inside `PartCache` (evicted on `invalidate_table`); reusable `MergePartCursor` (open `ReadMap`s + cached marks + `BlockCache`); sequential `madvise` on range scans. |
| **10-Agg** | `packages/bh_agg/bh_agg.blood`, `packages/bh_agg/package.blood` | `10-MemTracker` | Wire optional shared `MemoryTracker` into `AggConfig` / aggregation state accounting so workers coordinate spill decisions globally. |
| **10-Engine** | `packages/bh_engine/bh_engine.blood` | *(Phase 9)* | Disjoint parallel merge dispatch per table (up to `merge_threads` concurrent non-overlapping merges on a single table like `hits`). |

### Wave 3 — Vertical Merge & `bh_exec` Wiring (Parallel Across Disjoint Files)
*Starts once Wave 2 merges.*
| Job | Owner Files (Disjoint) | Depends On | Single Clear Deliverable |
|---|---|---|---|
| **10-VertMerge** | `packages/bh_mergetree/merge.blood` | `10-RowOps`, `10-Cache`, `10-Writer` | Vertical / columnar K-way merge (`rows >= 131_072 && non_key_cols >= 11`, compact `row_sources`, Phase 1 key pass → Phase 2 per-column gather via `MergePartCursor`), preserving Phase 9 live progress & cancellation. |
| **10-Exec** | `packages/bh_exec/bh_exec_impl.blood` | `10-Parquet`, `10-Agg`, `10-MemTracker` | (a) Remove `min_u64(4u64, ...)` cap on `INFILE` Parquet ingest (`line 15362`) + use `ParquetReader` + tune L0 flush batch sizing; (b) replace `total_budget * 20 / 100 / 18` (`line 9957`) with query-scoped `MemoryTracker`; (c) dynamic `MemoryTracker.remaining()` worker scaling at both spilled-bucket sites (`11654`, `11784`). |

### Wave 4 — Verification, Tuning & 100M Scoreboard (Orchestrator)
1. **Local full gates (~2 min):** `blood check && blood lint packages apps && blood test --all-reaching --format=compact && run_stateless.py` (v1/v2/v3) + `fuzz_diff.py` + 1M ClickBench (`43/43`).
2. **Fast iteration checkpoints (before 100M full ingest):**
   - `bench_ingest_merge.sh --scale 10m` (~1 min) verifying L0 batching, vertical merge, `CHECK TABLE = 1`, `0` outdated dirs.
   - Targeted 100M spill probe: `bench_identical_parts.sh --codec zstd_t64 --mode spill --queries 8,9,12,13,14,15,33,34 --runs 1 --reuse-db` (~10 s) verifying `0` false spills and RSS ≤ 3.5 GiB.
3. **Final Phase 10 Gate:**
   - **1× 100M Fresh Ingest & Merge:** `bench_ingest_merge.sh --scale 100m --bh-args "--background-merges --wait-for-merges --merge-threads 4"` (~2 min target vs `683.25 s` baseline).
   - **3-run 100M Identical-Parts Scoreboard:** `bench_identical_parts.sh --codec zstd_t64 --mode both --runs 3` (cached CH 27.1 baseline).
   - Write `oracle/clickbench/report_100m_p10.md` and update `docs/ROADMAP.md` marking Phase 10 complete.

---

## 4. Acceptance Criteria & Proof Gate

- **100M Fresh Ingest & Merge (`bench_ingest_merge.sh --scale 100m`):** Wall time drops from `683.25 s` to **`< 90 s`** with `CHECK TABLE hits = 1`, `0` outdated dirs, and Peak RSS well below ClickHouse's `14.38 GiB`.
- **100M 3 GiB External Spill (`zstd_t64`):** **`0` false spills** on `Q8, Q9, Q12–Q15`; total runtime drops from `21.87 s` toward **`~15–16 s`** at `≤ 3.5 GiB` Peak RSS and `0` leftover spill files.
- **100M In-Mem (`zstd_t64`):** Strictly faster than `12.53 s` with `43/43` exact parity and `0` regressions on `0_stateless` / fuzzers.
- **Contract Readiness:** `MemoryTracker` supports optional `parent: Option<Shared<MemoryTracker>>` and is cleanly exported from `bh_storage` so Phase 11 wires `max_memory_usage` and global server limits directly with zero refactor.
