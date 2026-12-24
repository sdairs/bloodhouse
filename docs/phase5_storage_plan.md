# BloodHouse Phase 5 Plan — Storage Lifecycle, Multi-Codec Interop, Background Merges & Partitions

> **Handoff Document for Autonomous Agent / Swarm Execution**
> **Repository:** `/home/al/bloodhouse` (base commit: `main` @ `f06c151`, Phase 4 Final)
> **Language / Toolchain:** **Blood `0.0.22`** (`100%` Pure Blood, zero C FFI shims)
> **Scope (Roadmap Item 1 of 3):**
> - **Wave 5A:** Multi-codec interop (`0x91` Multiple, `0x92` Delta, `0x93` T64, `0x94` DoubleDelta, `0x95` Gorilla) + write-side `ZSTD`/`CODEC(...)` + **Identical-Bits 100M Query Benchmark** (attaching `ch_100m_db`'s exact 39 merged ClickHouse 27.1 parts directly into BloodHouse!) + separated **Ingest & Compaction** benchmark.
> - **Wave 5B:** Real **Background Merge Engine & Reader-Safe Part Lifecycle** (`SimpleMergeSelector`, min-heap K-way merge, parallel disjoint merges, refcounted `Active → Outdated` snapshots, per-table `merging_parts` lock set, startup crash recovery, `too_many_parts` guard, background pool in `bloodhouse-server` + async compaction during bulk `bloodhouse-local` loads, `system.merges` / enriched `system.parts`).
> - **Wave 5C:** **`PARTITION BY` & Partition Operations** (`CREATE TABLE ... PARTITION BY <expr>`, ClickHouse-compatible `partition_id` + `partition.dat` + `minmax_<col>.idx`, partitioned inserts, per-partition merges, partition pruning, `DROP / DETACH / ATTACH PARTITION`, `OPTIMIZE TABLE ... PARTITION`).
> - **Wave 5D:** Full release verification + **Phase 5 100M Benchmark Report** (`oracle/clickbench/report_100m_p5.md`) with clean separated **Query (Identical 39 Parts)** and **Ingest + Merge** scoreboards.
>
> **Explicitly Out of Scope for Phase 5** (deferred to Phase 6 / Backlog — see [ROADMAP.md](ROADMAP.md)):
> - `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`, `FINAL`
> - `ALTER TABLE ADD / DROP / MODIFY COLUMN` schema evolution
> - `ALTER TABLE DELETE / UPDATE` mutations or lightweight deletes
> - New SQL types (`LowCardinality`, `DateTime64`, `Array`, etc.), `JOIN`, CTEs, window functions (Phase 6)
> - Arrow / ADBC / Vortex / ClickHouse `Native` wire formats (Phase 7)

---

## 1. Empirical Ground Truth & Why Phase 5 Matters

### What We Verified Directly on `rust-worker` (`~/data/clickbench/ch_100m_db`)
Inspecting ClickHouse 27.1.1.1793's preloaded 100M `hits` table on `rust-worker`:
- **Disk layout:** `339` total part dirs on disk (`39` **active** merged parts via `ActiveDataPartSet` coverage, e.g. `all_109_144_2`, `all_145_150_1`, ...), `8.45 GiB` active.
- **Part format:** Wide parts with `.cmrk2` marks, `serialization.json` (including `"Sparse"` columns like `AdvEngineID` and `CLID`), `columns.txt`, `checksums.txt` v4, `primary.cidx`.
- **Compression method bytes observed across active `.bin` / `.cmrk2` / `.cidx` files:**
  - `0x02` (`NONE`) — already supported in `bh_codec`
  - `0x82` (`LZ4`) — already supported in `bh_codec`
  - `0x90` (`ZSTD`) — already supported in `bh_codec`
  - `0x93` (`T64`) — **missing** (108 `.bin` streams across sampled active parts)
  - `0x91` (`Multiple`, chain `[0x93, 0x90]` = `T64` + `ZSTD`) — **missing** (113 `.bin` streams across sampled active parts)
- **Exact ClickHouse `CompressionMethodByte` reference** (`/home/al/ClickHouse/src/Compression/CompressionInfo.h`):
  - `Multiple = 0x91`, `Delta = 0x92`, `T64 = 0x93`, `DoubleDelta = 0x94`, `Gorilla = 0x95`.

**Key takeaway:** BloodHouse *already* parses ClickHouse 27.1 Wide parts, `.cmrk2` marks, `serialization.json`, and sparse columns (`reader.blood` already has `read_wide_sparse_marks`). Adding `0x91`–`0x95` in `bh_codec` is the **only** missing layer preventing BloodHouse from running `ATTACH PART` on `ch_100m_db`'s exact 39 parts and benchmarking both engines against **byte-for-byte identical files on disk**.

### Current MergeTree Lifecycle Limitations in `/home/al/bloodhouse`
1. **Manual monolithic merges only (`packages/bh_mergetree/bh_mergetree.blood:949-989`):** `optimize_impl` ignores `_is_final`, merges *all* active parts in a single pass, and uses an `O(K)` linear scan per row in `merge.blood:197-221`.
2. **Unsafe concurrent part deletion:** `optimize_impl` immediately calls `fs_remove_tree(old_path)` right after `fs_rename(tmp_path, target)`. Concurrent readers holding a `ScanPlan` or cached part metadata can hit `ENOENT` or read deleted files.
3. **No background merge loop:** Neither `bloodhouse-server` (`bh_http.serve` tick loop / task pool) nor bulk `INSERT` in `bloodhouse-local` triggers compaction.
4. **Hardcoded single partition:** `partition_id` is hardcoded to `"all"` in `bh_mergetree.blood` (`insert_impl`, `optimize_impl`, `optimize_deduplicate_impl`), with no `PARTITION BY` AST/catalog support, no `partition.dat`, and no `minmax_<col>.idx`.

---

## 2. Engineering & Compatibility Invariants

1. **100% Pure Blood (`0.0.22`), zero C FFI shims.**
2. **ClickHouse 27.1.1.1793 Binary Compatibility:**
   - Every codec (`0x91`–`0x95`), `partition_id`, `partition.dat`, and `minmax_<col>.idx` MUST be verified bidirectionally against `oracle/bin/clickhouse` (`clickhouse local` 27.1.1.1793): ClickHouse writes → BloodHouse attaches & reads (`CHECK TABLE = 1`), AND BloodHouse writes → ClickHouse attaches & reads (`CHECK TABLE = 1`).
   - Keep `verify_checksum = true` by default on all block reads.
   - Reference C++ implementations are available locally under `/home/al/ClickHouse/src/` (`Compression/`, `Storages/MergeTree/`) for exact wire-format verification.
3. **Zero Regressions on Existing Gates:**
   - Existing `v1` `.table_spec` directories (unpartitioned tables) MUST continue loading seamlessly without migration.
   - All 10 Phase 4 release gates (`blood check`, `blood test`, `blood lint`, local release builds, 1M ClickBench `43/43`, `200/200` mutants, `0_stateless` v1/v2, `fuzz_diff` 1,000 seeds, Layer 1 interop, 100M ClickBench) MUST pass.
4. **Swarm Hygiene (`oc-worker`):**
   - Dispatch parallel worktrees with **strictly disjoint file ownership** per wave.
   - Every worker runs `blood test <touched_pkg>` + `blood check` + `blood lint` and commits on its worktree branch before handoff.
   - Use isolated remote build directories on `rust-worker` (e.g., `~/builds/bloodhouse/p5_w5a/`, `p5_w5b/`, `p5_w5c/`, `p5_final/`). Never mutate `~/data/clickbench/ch_100m_db` or `~/data/clickbench/bh_100m_db` (always use `cp --reflink=auto` scratch copies on btrfs).

---

## 3. Wave-by-Wave Implementation Blueprint

### Wave 5A — Multi-Codec Interop (`0x91`–`0x95`) & Identical-Bits Benchmark Harness
**Goal:** BloodHouse attaches & queries `ch_100m_db`'s exact 39 merged ClickHouse 27.1 parts (`43/43` exact pass, `CHECK TABLE hits = 1`), and we split 100M benchmarking cleanly into **Query (Identical Bits)** vs **Ingest & Merge**.

Launch **2 parallel `oc-worker` worktrees** (disjoint ownership):

#### Worktree 1: `w5a-multi-codecs`
- **Owned files:** `packages/bh_codec/*`, `oracle/gen_fixtures.sh` (codec fixture generation only), `oracle/fixtures/codecs/*` (new)
- **Tasks:**
  1. **Exact ClickHouse Wire-Format Codecs in Pure Blood:**
     - Inspect `/home/al/ClickHouse/src/Compression/CompressionCodec{Multiple,Delta,T64,DoubleDelta,Gorilla}.cpp` for exact payload headers and bit layouts.
     - Implement decode + encode in `packages/bh_codec/`:
       - **`0x91` `Multiple`:** `[1B num_codecs][N×1B method_bytes][nested payloads]` — recursive/iterative reverse-order decode into scratch buffers with strict `MAX_DECOMPRESSED_SIZE` bounds checks.
       - **`0x93` `T64`:** 2-byte header (`variant`, `type_bytes`) + 64-element bit-transposed blocks (`bit_matrix_transpose` + fixed/full/zero blocks, exact `Int8/16/32/64` & `UInt8/16/32/64` signedness/zigzag rules matching ClickHouse `CompressionCodecT64.cpp`).
       - **`0x92` `Delta`:** 1-byte `delta_bytes_size` (`1, 2, 4, 8`) + first element + wrapping `@overflow(wrap)` prefix sum (`1/2/4/8`-byte LE).
       - **`0x94` `DoubleDelta`:** 1-byte `data_bytes_size` + ClickHouse's delta-of-delta bit-packed stream (matching `CompressionCodecDoubleDelta.cpp`).
       - **`0x95` `Gorilla`:** 1-byte `data_bytes_size` (`4` or `8`) + XOR leading/trailing-zero float bit stream (matching `CompressionCodecGorilla.cpp`).
     - Extend `bh_codec.Codec` / `CodecSpec` so `bh_codec` supports structured codec chains (e.g., `Multiple([Delta(4), Zstd])`, `Multiple([T64, Lz4])`, `Zstd`, `Lz4`, `None`) while preserving existing `Codec.{None, Lz4, Zstd}` API compatibility.
     - Wire `decompress_payload` and `decompress_block_into_vec` to handle `0x91`–`0x95` cleanly with zero heap leaks and upfront slice bounds checks.
  2. **Golden Interop Fixtures & Unit Tests:**
     - Generate real ClickHouse 27.1 compressed blocks for `T64`, `Delta`, `DoubleDelta`, `Gorilla`, `Multiple(T64, ZSTD)`, `Multiple(Delta, LZ4)`, `Multiple(DoubleDelta, ZSTD)`, `Multiple(Gorilla, LZ4)` across edge cases (0 rows, 1 row, 63/64/65 rows, negative signed ints, min/max int64, NaN/Inf floats, all-zeros, high-entropy).
     - Verify byte-exact decode of ClickHouse blocks AND verify ClickHouse decodes BloodHouse-encoded blocks.

#### Worktree 2: `w5a-writer-codecs-and-bench-harness`
- **Owned files:** `packages/bh_mergetree/spec_io.blood`, `packages/bh_mergetree/writer.blood`, `packages/bh_catalog/bh_catalog.blood` (column `CODEC(...)` validation), `oracle/clickbench/bench_100m_remote.sh`, `oracle/clickbench/bench_identical_parts.sh` (new), `oracle/clickbench/bench_ingest_merge.sh` (new)
- **Tasks:**
  1. **Per-Column & Table Write-Side Codec Plumbing:**
     - Parse and honor `CODEC(ZSTD)`, `CODEC(LZ4)`, `CODEC(NONE)`, `CODEC(Delta, ZSTD)`, `CODEC(T64, ZSTD)`, `CODEC(DoubleDelta, LZ4)`, `CODEC(Gorilla, ZSTD)` in `spec_io.blood` / `writer.blood` (falling back to table `default_codec` when column `codec` is empty).
     - Ensure `bh_mergetree` reader handles any codec chain transparently during Wide & Compact scans and `CHECK TABLE` validation.
  2. **Identical-Bits Query Benchmark Script (`oracle/clickbench/bench_identical_parts.sh`):**
     - Non-destructively constructs a btrfs reflink BloodHouse DB on `rust-worker` containing the **exact 39 active parts** from `~/data/clickbench/ch_100m_db/data/default/hits/` (creating `hits/.table_spec` matching `oracle/clickbench/create.sql`, reflink-copying only the 39 active part directories — zero data duplication, `ch_100m_db` 100% untouched!).
     - Verifies `SELECT COUNT(*) FROM hits = 99997497` and `CHECK TABLE hits = 1` before timing.
     - Runs both **ClickHouse 27.1** and **BloodHouse** (24 GiB In-Mem & 3 GiB Spill) against the **exact same 39 part directories** (and supports an optional `--codec lz4` mode that creates a single ClickHouse-merged LZ4 39-part set and attaches it to both engines so we can compare ZSTD+T64 vs LZ4 apples-to-apples!).
  3. **Ingest & Compaction Benchmark Script (`oracle/clickbench/bench_ingest_merge.sh`):**
     - Dedicated benchmark measuring fresh ingestion of Parquet files (`10m` or `100m`) into ClickHouse 27.1 vs BloodHouse: total ingest wall time, post-ingest active part count, on-disk size (GiB), write amplification, and time-to-quiesce background merges.

#### Wave 5A Checkpoint Gate
- `blood check`, `blood test`, `blood lint` pass.
- **Live 100M Identical-Bits Proof on `rust-worker`:** BloodHouse attaches all **39 active parts** from `ch_100m_db`, passes `CHECK TABLE hits = 1`, and passes **43/43 ClickBench queries** with exact parity! Record the Wave 5A identical-bits baseline (both ZSTD+T64 39-part and LZ4 39-part).

---

### Wave 5B — Background Merge Engine & Reader-Safe Part Lifecycle
**Goal:** Replace manual stop-the-world merges with ClickHouse's real MergeTree compaction lifecycle: tiered `SimpleMergeSelector`, min-heap K-way merge, reader-safe `Active → Outdated` refcounted snapshots, background merge pool in `bloodhouse-server` + concurrent compaction during bulk `INSERT` in `bloodhouse-local`, crash recovery, and `system.merges`.

Launch **3 parallel `oc-worker` worktrees** (strictly disjoint file ownership, merging cleanly into `bh_mergetree` / `bh_exec` / `apps`):

#### Worktree 1: `w5b-merge-selector-and-heap`
- **Owned files:** `packages/bh_mergetree/merge_selector.blood` (new), `packages/bh_mergetree/merge_selector_tests.blood` (new), `packages/bh_mergetree/merge.blood`, `packages/bh_mergetree/merge_heap_tests.blood` (new)
- **Tasks:**
  1. **Tiered LSM `SimpleMergeSelector` (`merge_selector.blood`):**
     - Port ClickHouse's `SimpleMergeSelector` algorithm (reference: `/home/al/ClickHouse/src/Storages/MergeTree/SimpleMergeSelector.cpp`):
       - Inputs: per-partition list of active `PartCandidate { name, partition_id, min_block, max_block, level, bytes_on_disk, rows, age_secs, is_merging }`.
       - Settings struct `MergeSelectorSettings`:
         - `base: f64 = 5.0` (minimum ratio of sum-of-parts to max-part size, scaled gently down with part age / count)
         - `min_parts_to_merge: u64 = 2`
         - `max_parts_to_merge_at_once: u64 = 10` (configurable, e.g., up to 100 for `OPTIMIZE`)
         - `max_total_bytes_to_merge: u64 = 150_000_000_000` (150 GiB cap; smaller default during `bloodhouse-local` bulk loads if configured)
         - `size_fixed_cost_to_add: u64 = 5_242_880` (5 MiB bias so tiny L0 parts merge eagerly)
       - Guarantees:
         - Only selects **contiguous** ranges in block-number order within a **single `partition_id`**.
         - Never includes any part with `is_merging == true` (blocks range across any currently merging part so block ranges stay strictly disjoint).
         - Scores candidate ranges `[begin..end]` (`sum_size + fixed_cost <= max_size * base`, minimizing score `(sum_size + fixed_cost * len) / (len - 1)`), returning the best `Option<MergeSelection>`.
       - Thorough deterministic unit tests: 909 simulated 16 MiB ClickBench L0 parts compact smoothly down to ~25–45 parts with bounded write amplification (~3–4×) and zero overlapping ranges.
  2. **Min-Heap K-Way Merge (`merge.blood`):**
     - Replace the `O(K)` linear scan in both `stream_merge_parts_to_dir` (Compact) and `stream_merge_parts_to_dir_wide` (Wide) with an inline binary min-heap (`O(log K)` per row, zero per-row heap allocations).
     - Add optional cancellation check callback / `Atomic<bool>` flag so an in-flight background merge aborts cleanly on `DROP TABLE`, `TRUNCATE TABLE`, or graceful server shutdown without leaving half-written parts (cleans up `tmp_merge_*`).
     - Support merging an explicit subset `names: Vec<str>` (not just all active parts!) into `<partition_id>_<min>_<max>_<max_level + 1>`.

#### Worktree 2: `w5b-part-registry-and-lifecycle`
- **Owned files:** `packages/bh_mergetree/part_registry.blood` (new), `packages/bh_mergetree/part_registry_tests.blood` (new), `packages/bh_mergetree/cache.blood`, `packages/bh_mergetree/bh_mergetree.blood`
- **Tasks:**
  1. **Reader-Safe `PartRegistry` (`Active → Outdated → GC`):**
     - Introduce a per-table `PartRegistry` inside `MergeTreeLayer` / `MergeTreeLayerPooled`:
       - Tracks each known part's state: `Active`, `Outdated { retired_at_ms }`, and `refcount: u64`, plus `merging_parts: Set<str>` and `active_merges: Vec<MergeProgress>`.
       - **Snapshot Pinning:** `acquire_snapshot(db, table)` increments `refcount` on all current `Active` parts and returns a RAII/explicitly-released `PartSnapshot` (or `ScanPlan` carries a `snapshot_id` released when scan finishes / fails). Even if a background merge commits while a `SELECT` is reading chunks, the old parts remain untouched on disk until every reader referencing them completes!
       - **Atomic Merge Commit:**
         1. Reserve `source_names` in `merging_parts` under the registry lock (fails/skips cleanly if any part is already merging or no longer active).
         2. Execute `stream_merge_parts_to_dir` completely lock-free into `tmp_merge_<part_name>`.
         3. Atomically `fs_rename(tmp_path, target)`.
         4. Under registry lock: insert `new_name` as `Active`, transition covered `source_names` to `Outdated`, release `merging_parts` reservation, and surgically evict *only* outdated part cache entries (preserving hot `MarksCache` / schema cache entries for untouched parts!).
       - **Delayed GC (`gc_outdated_parts`):** Deletes `Outdated` part directories from disk only when `refcount == 0` (and optional grace period elapsed).
  2. **Startup Crash Recovery & `too_many_parts` Guard:**
     - On first table open / startup recovery:
       - Remove orphaned `tmp_insert_*`, `tmp_merge_*`, `tmp_dedup_*` directories cleanly.
       - Scan part dirs via `ActiveDataPartSet`: mark non-active covered parts as `Outdated` and clean them up safely.
     - Add configurable `parts_to_delay_insert` / `parts_to_throw_insert` (default e.g. `300` / `3000`, matching ClickHouse ergonomics, overridable via table settings or config so tests & bulk loads never deadlock).
  3. **`OPTIMIZE TABLE` Semantics Fix:**
     - `OPTIMIZE TABLE t` (without `FINAL`): runs one `SimpleMergeSelector` merge round (or falls back cleanly if nothing needs merging).
     - `OPTIMIZE TABLE t FINAL`: repeatedly merges until 1 part per partition remains (using bounded batches of `max_parts_to_merge_at_once` instead of trying to open 909 parts × 105 streams = 95,000 FDs at once!).
     - Expose `TableStore` methods (or metadata helpers) for `list_merges()`, `trigger_background_merge_step()`, and `wait_for_merges(db, table)`.

#### Worktree 3: `w5b-scheduler-and-system-tables`
- **Owned files:** `packages/bh_storage/bh_storage.blood` (add `MergeInfo` + optional `list_merges` / `PartInfo` fields `partition_id`, `min_block`, `max_block`, `level`), `packages/bh_exec/bh_exec_impl.blood` (`system.merges` & enriched `system.parts` + snapshot release around scans), `packages/bh_engine/bh_engine.blood`, `apps/bloodhouse_server/bloodhouse_server.blood`, `apps/bloodhouse_local/bloodhouse_local.blood`
- **Tasks:**
  1. **Background Merge Scheduler:**
     - **`bloodhouse-server`:** Spawn a dedicated background merge coordinator (configurable `--merge-threads`, default `min(4, cores/2)`) that wakes on `INSERT` notifications and periodic ticks (e.g. every 250 ms), polls tables via `SimpleMergeSelector`, runs disjoint merges concurrently up to `--merge-threads`, runs `gc_outdated_parts`, and drains cleanly on SIGINT/SIGTERM shutdown.
     - **`bloodhouse-local`:** Support `--background-merges` (enabled by default during multi-file bulk `INSERT INTO ... SELECT FROM file(...)` when writing >1 part, with `--wait-for-merges` / `--no-background-merges` flags for deterministic benchmarking & tests). As Parquet row groups stream in and flush L0 parts, background merge workers compact earlier L0 parts concurrently — replicating ClickHouse's real ingestion pipeline!
  2. **System Introspection (`system.merges`, `system.parts`):**
     - Add `system.merges` table (`database`, `table`, `elapsed`, `progress`, `num_parts`, `source_part_names`, `result_part_name`, `partition_id`, `total_size_bytes_compressed`, `rows_read`, `rows_written`).
     - Enrich `system.parts` with `partition_id`, `min_block_number`, `max_block_number`, `level`, and `active` (`1` for active, `0` for outdated pending GC), preserving existing column compatibility for `0_stateless` tests.

#### Wave 5B Checkpoint Gate
- Concurrency stress test: 8 concurrent reader tasks + 4 concurrent `INSERT` tasks + 2 background merge tasks on a live MergeTree table for 5 seconds → **0 errors, 0 `ENOENT`, exact row count match, `CHECK TABLE = 1`, 0 leftover `tmp_*` dirs**.
- `bloodhouse-local` bulk load of 1M ClickBench Parquet files with background merges enabled naturally compacts parts without manual `OPTIMIZE FINAL` and passes 43/43 queries + `CHECK TABLE = 1`.
- All existing tests (`blood check`, `blood test`, `blood lint`, `0_stateless`) pass with 0 regressions.

---

### Wave 5C — `PARTITION BY` & Partition Operations
**Goal:** First-class ClickHouse-compatible `PARTITION BY <expr>` with partitioned inserts, per-partition merges, partition pruning via `minmax_<col>.idx`, and `DROP / DETACH / ATTACH PARTITION` + `OPTIMIZE TABLE ... PARTITION`.

Launch **3 parallel `oc-worker` worktrees** (strictly disjoint file ownership):

#### Worktree 1: `w5c-ast-catalog-partition-id`
- **Owned files:** `packages/bh_ast/bh_ast.blood`, `packages/bh_ast/bh_ast_tests.blood`, `packages/bh_catalog/bh_catalog.blood`, `packages/bh_part_format/bh_part_format.blood`, `packages/bh_part_format/bh_part_format_tests.blood`, `packages/bh_storage/bh_storage.blood` (partition fields on `TableSpec` & `TableStore` partition ops)
- **Tasks:**
  1. **SQL AST & Parser (`bh_ast.blood`):**
     - Parse `PARTITION BY <expr>` in `CREATE TABLE` (single column, function call like `toYYYYMM(EventDate)`, or tuple `(a, b)`).
     - Parse `ALTER TABLE [db.]table DROP PARTITION <expr|ID 'str'>`, `DETACH PARTITION <expr|ID 'str'>`, `ATTACH PARTITION <expr|ID 'str'>`.
     - Extend `OPTIMIZE TABLE [db.]table [PARTITION <expr|ID 'str'>] [FINAL] [DEDUPLICATE]`.
  2. **Catalog & Spec Persistence (`bh_catalog.blood`, `bh_storage.blood`):**
     - Add `partition_by: Option<str>` (raw SQL expression string, e.g. `"toYYYYMM(EventDate)"`, `None` for unpartitioned) to `TableSpec`.
     - Preserve full backwards compatibility when reading existing `v1` `.table_spec` files (default `partition_by = .None`).
  3. **ClickHouse-Compatible `partition_id` & `partition.dat` / `minmax_<col>.idx` (`bh_part_format.blood`):**
     - Match ClickHouse 27.1's `MergeTreePartition::getID()` rules (verify against `oracle/bin/clickhouse` fixtures!):
       - Unpartitioned → `"all"`
       - Integer / Date / DateTime / single numeric expression (e.g. `toYYYYMM(EventDate)` → `"201307"`, `CounterID` → `"42"`, negative int → `"-5"`)
       - String / Tuple → ClickHouse's exact `partition_id` formatting (`tuple()` / safe alphanumeric or SipHash128 hex string matching ClickHouse `MergeTreePartition.cpp`).
     - Update `parse_part_name` / `ActiveDataPartSet` to support arbitrary `<partition_id>_<min_block>_<max_block>_<level>` (including partition IDs containing underscores or hyphens — parse from the right for `_<min>_<max>_<level>`!).
     - Encode/decode `partition.dat` (raw binary tuple value) and `minmax_<col>.idx` (binary min + max values for each column referenced in `PARTITION BY`) and include them in `checksums.txt` v4 exactly as ClickHouse 27.1 does.

#### Worktree 2: `w5c-mergetree-partitioned-io-pruning`
- **Owned files:** `packages/bh_mergetree/spec_io.blood`, `packages/bh_mergetree/writer.blood`, `packages/bh_mergetree/reader.blood`, `packages/bh_mergetree/key_cond.blood`, `packages/bh_mergetree/bh_mergetree.blood`, `packages/bh_mergetree/partition_tests.blood` (new)
- **Tasks:**
  1. **Partitioned `INSERT`:**
     - When `spec.partition_by` is `.Some(expr)`, evaluate `expr` over the incoming block (via `bh_funcs` / injected evaluator), group row indices by `partition_id`, slice into per-partition blocks, and write one L0 part per distinct partition (`<partition_id>_<block_no>_<block_no>_0`) including `partition.dat` and `minmax_<col>.idx` in both Compact and Wide formats.
     - Enforce a `max_partitions_per_insert_block` guard (default `100`, matching ClickHouse) to prevent accidental high-cardinality partition explosion.
  2. **Per-Partition Merges & `OPTIMIZE TABLE ... PARTITION`:**
     - Ensure `SimpleMergeSelector` and `optimize_impl` group active parts strictly by `partition_id` so parts from different partitions NEVER merge together.
     - Preserve `partition.dat` and merge `minmax_<col>.idx` (`min = min(a.min, b.min)`, `max = max(a.max, b.max)`) during merges!
     - Support `optimize_partition(db, table, partition_id, is_final)`.
  3. **Partition Pruning in `plan_scan`:**
     - Load/cache per-part `minmax_<col>.idx` (tiny, ~16–64 bytes per part) in `PartCache`.
     - Before reading any marks or primary index for a part, evaluate `WHERE` range/`IN` bounds against the part's `minmax_<col>.idx` (and `partition_id` equality if applicable). Skip the entire part (0 mark reads, 0 `primary.cidx` reads!) when disjoint.
  4. **Partition Management Ops:**
     - Implement `drop_partition(db, table, partition_id)` (marks all active parts of that partition `Outdated` for reader-safe GC via `PartRegistry`!), `detach_partition(db, table, partition_id)` (moves parts to `detached/`), and `attach_partition(db, table, partition_id)` (validates checksums & moves matching `detached/<pid>_*` parts back to active).

#### Worktree 3: `w5c-exec-partition-wiring`
- **Owned files:** `packages/bh_exec/bh_exec_impl.blood`, `packages/bh_exec/bh_exec_partition_tests.blood` (new)
- **Tasks:**
  1. Wire `CREATE TABLE ... PARTITION BY`, `ALTER TABLE ... DROP / DETACH / ATTACH PARTITION`, and `OPTIMIZE TABLE ... PARTITION` through `bh_exec`.
  2. Evaluate `PARTITION BY <expr>` during `INSERT` using the existing vectorized expression evaluator (`bh_funcs`), and pass partition-column filter bounds (`WHERE EventDate >= ...`) into `ScanRequest` so `bh_mergetree.plan_scan` prunes entire partitions even when the partition column is *not* the leading `ORDER BY` key!
  3. Verify `EXPLAIN indexes = 1` displays partition pruning counts (`Parts: X/Y`) alongside granule pruning (`Granules: A/B`).
  4. Bidirectional ClickHouse 27.1 interop tests: create a `PARTITION BY toYYYYMM(EventDate)` table in ClickHouse → attach its parts in BloodHouse (`CHECK TABLE = 1` + queries); create the same table in BloodHouse → attach its parts in ClickHouse (`CHECK TABLE = 1` + queries).

#### Wave 5C Checkpoint Gate
- Bidirectional ClickHouse 27.1 `ATTACH PART` + `CHECK TABLE = 1` passes on partitioned Compact and Wide tables (`PARTITION BY toYYYYMM(EventDate)` and integer/tuple partitions).
- Partition pruning proof test: querying 1 month out of 12 partitions reads `parts_read == 1` (`marks_read` skips the other 11 parts completely).
- `DROP PARTITION` while a concurrent `SELECT` is scanning that partition completes cleanly without `ENOENT`.

---

### Wave 5D — Full Release Verification & Phase 5 100M Benchmark Report
**Goal:** Run all verification gates and publish `oracle/clickbench/report_100m_p5.md` establishing the new, apples-to-apples benchmark standard going forward.

#### Release Gates (All Must Pass on Final `HEAD`)
| # | Gate | Scope / Command | Target |
|---:|---|---|---|
| 1 | Workspace type-check | `blood check` | `ok: check` |
| 2 | Full unit & integration suite | `blood test --all-reaching --format=compact` | 100% pass, `0` failed/skipped |
| 3 | Workspace lint | `blood lint packages apps` | `0` findings |
| 4 | Local release binaries | `blood build --release --opt 3 --lto thin` | Both `bloodhouse-local` & `bloodhouse-server` |
| 5 | 1M ClickBench differential | `run_clickbench.py --scale 1m --format parquet` | `43/43` pass |
| 6 | Anti-cheating mutants | `fuzz_clickbench_mutants.py --count 200` | `200/200` pass |
| 7 | ClickHouse `0_stateless` | `run_stateless.py` v1 & v2 | Zero regressions (and gains on partition/codec tests) |
| 8 | Differential SQL fuzzer | `fuzz_diff.py --seeds 1000` | `0` regressions |
| 9 | Bidirectional Layer 1 Interop | ClickHouse 27.1 ↔ BloodHouse on Compact, Wide, sparse Wide, Multi-codec (`0x91`/`0x93`/`0x92`/`0x94`/`0x95`), and `PARTITION BY` parts | `CHECK TABLE = 1` + exact `SELECT` parity both directions |
| 10 | Concurrent Merge Stress Test | Concurrent readers + writers + background merges + `DROP PARTITION` | `0` errors, `0` `ENOENT`, `0` leaked `tmp_*` dirs, `CHECK TABLE = 1` |
| 11 | **100M Query Benchmark (Identical 39 Parts)** | `bench_identical_parts.sh` on `rust-worker` (exact `ch_100m_db` 39 parts attached to BOTH CH 27.1 and BloodHouse; 24 GiB In-Mem & 3 GiB Spill + LZ4 39-part comparison) | `43/43` pass, `≤ 3.5 GiB` Spill Peak RSS, `0` leftover spill files, published in `report_100m_p5.md` |
| 12 | **100M Ingest & Background Merge Benchmark** | `bench_ingest_merge.sh` on `rust-worker` (100 Parquet files → BloodHouse auto-compacted parts vs ClickHouse 27.1) | Clean compaction to ~30–50 parts, `CHECK TABLE hits = 1`, `SELECT COUNT(*) = 99,997,497`, published in `report_100m_p5.md` |

---

## 4. Suggested Execution Rhythm

1. **Wave 5A first** (2 parallel `oc-worker` worktrees) → immediate payoff: within one wave we see BloodHouse run all 43 100M ClickBench queries on **ClickHouse 27.1's exact 39 parts**!
2. **Wave 5B second** (3 parallel `oc-worker` worktrees) → real MergeTree background compaction & concurrent reader safety.
3. **Wave 5C third** (3 parallel `oc-worker` worktrees) → `PARTITION BY`, `minmax` pruning, and partition DDL.
4. **Wave 5D final** → full 12-gate verification + `oracle/clickbench/report_100m_p5.md`, then clean handoff to **Phase 6 (`6B` Types → `6A` SQL → `6C` Functions)**.
