# BloodHouse Phase 9 Plan — Storage Durability, Concurrency & Atomic Catalog

> **Phase Scope & Swarm-Ready Plan**
> **Depends On:** Phase 8 Complete (`main` @ `06f241d`)
> **Unblocks:**
> - **Phase 10** (all-core lock-free parallel ingest, vertical merge, shared `MemoryTracker` & spill perf)
> - **Phase 11** (concurrent streaming HTTP `:8123` server safe under parallel queries, inserts, merges, and DDL)
> - **Phase 15–19** (catalog-backed schema evolution, specialized MergeTree engines, `MATERIALIZED VIEW`, 5-component mutated parts, lightweight deletes/updates, skip indices)
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local full gates (~2 min) + new multi-DB concurrency, durability, and crash-recovery torture suite + bidirectional ClickHouse 27.1 5-component mutated part `ATTACH PART` + `CHECK TABLE = 1` + **1× remote `bench_identical_parts.sh --codec zstd_t64 --runs 1 --reuse-db`** smoke check (confirming zero read regression).

---

## 1. Phase Goal & Why This Comes First

Before accelerating ingest/merge (Phase 10) or enabling concurrent HTTP execution (Phase 11), the storage floor must be **durable, race-free, and backed by one atomic catalog**. Our post-Phase 8 audit uncovered concrete foundational defects that violate basic database correctness:

1. **Non-atomic, split-brain metadata & zero `fsync`:** `packages/bh_catalog/bh_catalog.blood` (atomic `.sql` persistence) is dead code at runtime. Real persistence uses an ad-hoc hex file (`.table_spec` in `spec_io.blood`) written non-atomically with `fs_write_text`, and there is **zero `fsync`/`sync_dir`** anywhere in `bh_mergetree`. Meanwhile `bh_exec` carries a duplicate `spec_from_create` (`bh_exec_impl.blood:15174-15215`) that hardcodes `"LZ4"` and ignores `SETTINGS default_codec` and codec validation.
2. **Global `sync_lock` serializing the entire server:** One `Mutex<u8>` across all databases and tables is held during full `write_wide_part` compression/disk I/O, `CHECK TABLE`, and `detach_partition` recursive file copies.
3. **Cross-table cache corruption bug:** `invalidate_table` (`packages/bh_mergetree/cache.blood:1100-1110`) calls `d.schemas.clear()` and `d.schema_key_to_id.clear()` **globally**, invalidating `schema_id` indices still held by unrelated tables (`"part metadata entry vanished"`).
4. **Unsafe DDL, reader & merge races:** `count_rows_pooled_impl` reads active parts without pinning a reader snapshot; `drop_table_impl` / `truncate_table_impl` / `detach_part_impl` delete or move parts without waiting for active readers or running merges; `cancel_table_merges` never propagates into in-flight merges; `system.merges` always reports `progress = 0.0`; `wait_for_merges_impl` silently returns `()` after 60 s timeout; `CREATE OR REPLACE TABLE` drops before creating/validating.
5. **Multi-DB & part-name blind spots:** `bh_engine.list_merge_jobs()` and `system.parts` hardcode `"default"` (ignoring all user databases); block numbers reset after drop/detach/truncate + restart; `parts_to_delay_insert` is unused and `parts_to_throw_insert` counts table-wide instead of per-partition; `bh_part_format.parse_part_name` rejects ClickHouse's 5-component mutated part names (`<pid>_<min>_<max>_<level>_<mutation>`).

---

## 2. Engineering Bar & No-Legacy Refactor Policy

- **No backwards compatibility required for `.table_spec`:** Delete `packages/bh_mergetree/spec_io.blood` and all `.table_spec` read/write paths and references completely. Do **not** maintain a `.table_spec` fallback reader or dual-write shim.
- **Delete duplicate logic:** Delete the private `spec_from_create` in `packages/bh_exec/bh_exec_impl.blood:15174-15215` and call `bh_catalog.spec_from_create` exclusively.
- **Delete the global `sync_lock` pattern:** Do **not** wrap the new `TableLocks` behind a legacy global lock shim.
- **Subagent Discipline:** Every subagent in the swarm gets **one single, tightly-scoped job** (one wave/slice below). Do not bundle multiple unrelated jobs into a single subagent; let each finish cleanly and spawn fresh subagents for the next slice or review.
- **Use Blood stdlib durability primitives directly:** `std.sys.Fs.write_durable(path, bytes, std.os.SyncMode.Ordered)`, `std.sys.Fs.sync(fd, mode)`, and `std.sys.Fs.sync_dir` already exist in `/home/al/blood/std/sys/fs.blood` — do not reinvent raw libc bindings.

---

## 3. Acceptance Criteria

Phase 9 is complete when **all** of the following hold:
1. All database/table metadata persists durably through `bh_catalog` as `metadata/<db>/<table>.sql` (and database markers) using `write_durable(..., SyncMode.Ordered)` + directory sync; `spec_io.blood` and `.table_spec` are completely removed from the repo.
2. `bh_exec` uses `bh_catalog.spec_from_create` exclusively; `CODEC(...)` validation and `SETTINGS default_codec` / `index_granularity` round-trip through `CREATE TABLE` → restart → `SHOW CREATE TABLE`.
3. Part commits (`tmp_insert_*` / `tmp_merge_*` / `tmp_dedup_*` → final part dir) `fsync` written files and directories before/after atomic rename.
4. No global mutex spans disk I/O, compression, `CHECK TABLE`, or `detached/` copies. Concurrent inserts on Table A and Table B (or different partitions) do not block each other's sort/encode/write phase.
5. `invalidate_table(A)` never corrupts cached metadata or `schema_id` lookups for Table B; `cached_part_minmax` performs zero `minmax_*.idx` `stat` calls on unpartitioned tables.
6. In-flight merges observe live `Atomic<bool>` cancellation promptly and publish live `rows_read` / `rows_written` / `total_source_rows` so `system.merges` reports accurate `progress` in `[0.0, 1.0]`; `wait_for_merges` fails explicitly on timeout instead of returning `()`.
7. `count_rows_pooled_impl` pins a `PartRegistry` reader snapshot; `DROP TABLE`, `TRUNCATE TABLE`, and `DETACH PART` never unlink/move directories out from under active readers or running merges; `CREATE OR REPLACE TABLE` is atomic (old table survives if new DDL is invalid).
8. Monotonic block numbers persist durably in `.block_seq` (surviving drop/detach/truncate + restart without collisions); `parts_to_delay_insert` applies progressive backoff and `parts_to_throw_insert` is enforced per partition.
9. `bh_engine.list_merge_jobs()` and `system.parts` cover **all** user databases (not just `"default"`); eager startup recovery sweeps all DBs/tables cleaning `tmp_*` dirs and orphaned `metadata/<db>/*.tmp` files.
10. `bh_part_format.PartName` supports both 4-component (`<pid>_<min>_<max>_<level>`) and ClickHouse 5-component (`<pid>_<min>_<max>_<level>_<mutation>`) part names, passing bidirectional `ATTACH PART` + `CHECK TABLE = 1` with ClickHouse 27.1.
11. All local gates, the new concurrency/durability/crash-recovery torture suite, and 1× remote `bench_identical_parts.sh --codec zstd_t64 --runs 1 --reuse-db` pass with zero regressions.

---

## 4. Swarm Wave Decomposition (One Job Per Subagent)

### Wave 9A — Atomic Durable Catalog (`bh_catalog`) & `fsync` Helpers
Split cleanly into **2 independent subagents** (or sequential `9A-1 → 9A-2` since `9A-2` consumes `9A-1`'s helpers):

- **Job 9A-1 — Durable `bh_catalog` & `fs_util` Sync Primitives:**
  - Files: `packages/bh_catalog/bh_catalog.blood`, `packages/bh_mergetree/fs_util.blood`.
  - Upgrade `bh_catalog` to persist `metadata/<db>/<table>.sql` and DB markers via `std.sys.Fs.write_durable(..., std.os.SyncMode.Ordered)` + `sync_dir`. Ensure full lossless `TableSpec` round-trip (`columns` with `CODEC`, `order_by`, `partition_by`, `engine`, `index_granularity`, `default_codec`, `min_bytes_for_wide_part`).
  - Support `replace_table` metadata swap atomically (write durable `.sql` temp, validate, rename over target, sync dir).
  - Add `fs_write_durable`, `fs_sync_file`, `fs_sync_dir`, and `fs_sync_tree_and_rename` in `packages/bh_mergetree/fs_util.blood` (using `std.sys.Fs.sync` / `std.sys.Fs.sync_dir` / `std.sys.Fs.write_durable`).
  - Unit tests in `bh_catalog` verifying round-trip fidelity (incl. all Phase 6 types, `CODEC(...)`, `PARTITION BY`, `min_bytes_for_wide_part`, `default_codec`, DB create/drop/list, invalid codec rejection, `.tmp` ignore on load).

- **Job 9A-2 — Cut Over `bh_mergetree` & `bh_exec` to `bh_catalog` (Delete `spec_io.blood`):**
  - Files: `packages/bh_mergetree/package.blood`, `packages/bh_mergetree/bh_mergetree.blood`, `packages/bh_mergetree/cache.blood`, `packages/bh_mergetree/writer.blood`, `packages/bh_exec/package.blood`, `packages/bh_exec/bh_exec_impl.blood`, delete `packages/bh_mergetree/spec_io.blood`.
  - Verify acyclic deps: `bh_catalog` depends only on `bh_types`, `bh_ast`, `bh_storage`. Add `Dep { name: "bh_catalog", caps: [.Fs] }` to `bh_mergetree/package.blood` and `bh_exec/package.blood`.
  - Route `create_table_impl`, `drop_table_impl`, `table_spec_impl`, `list_tables_impl`, `cached_table_spec`, and database create/drop/list exclusively through `bh_catalog`.
  - Delete `packages/bh_mergetree/spec_io.blood` and update `part_registry_tests.blood`, `partition_tests.blood`, and `mergetree_lean_meta_tests.blood` to remove `.table_spec` references.
  - Delete duplicate `spec_from_create` in `bh_exec_impl.blood:15174-15215` and delegate to `bh_catalog.spec_from_create`.
  - Call `fs_sync_tree_and_rename` on part directory commits (`tmp_insert_*` / `tmp_merge_*` / `tmp_dedup_*` → final part dir).

### Wave 9B — Per-Table Locking, Lock-Free Disk I/O, `.block_seq` & Per-Partition Backpressure
- **Job 9B-1 — `TableLocks` & Lock-Free Disk I/O:**
  - Files: `packages/bh_mergetree/table_locks.blood` (new), `packages/bh_mergetree/bh_mergetree.blood`, `packages/bh_mergetree/writer.blood`.
  - Implement `TableLocks` mapping `"$db/$table"` → `Shared<Mutex<u8>>` (outer map mutex held only for lookup/insert/remove, never across disk I/O).
  - Replace all global `sync_lock` threading across `bh_mergetree.blood` with per-table lock lookups.
  - Refactor `insert_impl`, `insert_partitioned_impl`, `check_table_impl`, and `detach_partition_impl`: run sorting, encoding, compression, `tmp_*` file writes, `CHECK TABLE` verification, and `detached/` file copies **outside** the per-table lock. Acquire the per-table lock only for the brief reserve/commit/registry/cache transition.

- **Job 9B-2 — Durable `.block_seq` & Per-Partition Backpressure:**
  - Files: `packages/bh_mergetree/bh_mergetree.blood`.
  - Persist monotonic per-table block numbers in `<table_dir>/.block_seq` via `fs_write_durable`. On table recovery/open, initialize from `max(persisted_seq, max_active_block, max_detached_block)`.
  - Wire `Config.parts_to_delay_insert` (`300`) with progressive backoff when active parts in the target partition exceed threshold.
  - Enforce `Config.parts_to_throw_insert` (`3000`) **per partition** instead of across the entire table.

### Wave 9C — Cache Fix, Live Merge Cancellation/Progress, Safe DDL & Atomic `CREATE OR REPLACE`
- **Job 9C-1 — Fix `cache.blood` Corruption & Unpartitioned `minmax` Stat Storm:**
  - Files: `packages/bh_mergetree/cache.blood`.
  - Fix `invalidate_table` (`cache.blood:1100-1110`): **never** clear `d.schemas` / `d.schema_key_to_id` globally. Keep the interned schema table append-only/deduplicated (or per-table scoped) so invalidating Table A never invalidates `schema_id` indices referenced by Table B.
  - Short-circuit `cached_part_minmax` (`cache.blood:1066-1089`) immediately when `spec.partition_by` is `.None` (eliminating 105 wasted `stat` syscalls per unpartitioned part).
  - Add targeted regression test: populate cache for Table A and Table B, invalidate Table A, confirm Table B reads cleanly without error.

- **Job 9C-2 — Live Merge Cancellation, Real Progress & Explicit `wait_for_merges` Timeout:**
  - Files: `packages/bh_mergetree/part_registry.blood`, `packages/bh_mergetree/merge.blood`, `packages/bh_mergetree/bh_mergetree.blood`.
  - Add `total_source_rows: u64`, shared `Atomic<bool>` cancel flag, and `Atomic<u64>` `rows_read` / `rows_written` to `ActiveMergeRecord`.
  - Pass those shared atomics directly into `stream_merge_parts_to_dir_tracked` (updating counters & polling cancel per granule — not only after the merge completes).
  - Make `cancel_table_merges` flip the `Atomic<bool>` immediately; make `list_merges_impl` read live atomics and compute `progress = rows_read / total_source_rows` clamped to `[0.0, 1.0]`.
  - Make `wait_for_merges_impl` return an explicit `bh_storage.Error` on timeout instead of silently returning `()`.

- **Job 9C-3 — Reader/DDL Safety & Atomic `CREATE OR REPLACE TABLE`:**
  - Files: `packages/bh_storage/bh_storage.blood`, `packages/bh_mergetree/bh_mergetree.blood`, `packages/bh_exec/bh_exec_impl.blood`.
  - Acquire & release a `PartRegistry` reader snapshot in `count_rows_pooled_impl` (`bh_mergetree.blood:1495`).
  - Make `drop_table_impl` and `truncate_table_impl` mark the table dropping/truncating under the per-table lock, cancel merges, call `wait_for_merges`, and wait for active reader snapshots (`refcount == 0`, bounded timeout) before removing part directories.
  - Make `detach_part_impl` safe against active readers (do not rename a part dir out from under `refcount > 0` — copy-then-retire or retire to `Outdated` while leaving readers intact).
  - Add `TableStore.replace_table(spec: TableSpec)` and wire `CREATE OR REPLACE TABLE` (`bh_exec_impl.blood:16812`) so validation and metadata staging complete **before** removing the existing table (zero data loss on invalid DDL).

### Wave 9D — Multi-DB Merges & `system.parts`, Eager Startup Recovery & 5-Component Part Names
- **Job 9D-1 — Multi-DB Merge Loop, `system.parts` & Eager Startup Recovery:**
  - Files: `packages/bh_engine/bh_engine.blood`, `packages/bh_exec/bh_exec_impl.blood`, `packages/bh_mergetree/bh_mergetree.blood`.
  - Fix `bh_engine.list_merge_jobs()` (`bh_engine.blood:113-133`) to iterate `TableStore.list_databases()` (excluding `"system"`).
  - Fix `system.parts` (`bh_exec_impl.blood:7251`) to iterate all user databases via `TableStore.list_databases()`.
  - Add eager startup recovery sweep across all databases/tables cleaning `tmp_insert_*`, `tmp_merge_*`, `tmp_dedup_*`, `tmp_fetch_*`, and orphaned `metadata/<db>/*.tmp`, reconciling active/superseded parts and `.block_seq`.

- **Job 9D-2 — ClickHouse 5-Component Mutated Part Names:**
  - Files: `packages/bh_part_format/bh_part_format.blood`, `packages/bh_mergetree/bh_mergetree.blood` (only if callers construct `PartName`).
  - Extend `PartName` with `mutation: u64 = 0u64`.
  - Update `parse_part_name`, `format_part_name`, and `ActiveDataPartSet` covering/ordering rules to accept both 4-component (`<pid>_<min>_<max>_<level>`) and 5-component (`<pid>_<min>_<max>_<level>_<mutation>`) ClickHouse part names cleanly (preserving canonical 4-component formatting when `mutation == 0`).

### Wave 9E — Torture Suite & Final Verification Gate
- **Job 9E-1 — Concurrency, Durability & Crash-Recovery Torture Tests:**
  - Multi-DB concurrent reader/writer/merge/DDL tests (`DROP TABLE`, `TRUNCATE`, `DROP PARTITION`, `DETACH PART`, `CREATE OR REPLACE`) asserting `0` `ENOENT`, `0` cache panics, `0` leaked `tmp_*` dirs, and `CHECK TABLE = 1`.
  - Cross-table `invalidate_table` regression test.
  - Live merge cancellation + `system.merges` progress monotonicity test.
  - Simulated crash recovery (orphaned `tmp_*`, orphaned `metadata/<db>/*.tmp`, superseded parts) + `.block_seq` persistence across drop/detach/restart.
  - Bidirectional ClickHouse 27.1 5-component mutated part `ATTACH PART` + `CHECK TABLE = 1` test.

- **Job 9E-2 — Full Release Verification Gate:**
  - Local gates: `blood check`, `blood test --all-reaching --format=compact`, `blood lint packages apps`, `oracle/run_stateless.py` (`v1`, `v2`, `v3`), `oracle/fuzz_diff.py --seeds 1000`, `oracle/clickbench/run_clickbench.py --scale 1m --format parquet`.
  - Remote smoke gate on `rust-worker`: 1× `bench_identical_parts.sh --codec zstd_t64 --mode both --runs 1 --reuse-db` confirming zero read/spill regression vs Phase 6/8 baseline (`12.53 s` In-Mem / `3.39 GiB` Spill RSS).
  - Note: **Skip** `--pgo`, **skip** `lz4` rewrite, and **skip** 100M fresh ingest (those are benchmarked in Phase 10).

---

## 5. Out of Scope (Keep Phase 9 Tight)
- **Do not** start vertical/columnar merge, `normalize_block` optimization, Parquet reader pooling, `SharedReadMap` caching, or `MemoryTracker` — all belong in **Phase 10**.
- **Do not** modify HTTP server concurrency, compression, `KILL QUERY`, or `system.{columns,settings,query_log}` — all belong in **Phase 11**.
- **Do not** add `ALTER TABLE ADD/DROP/MODIFY COLUMN`, `DEFAULT`/`MATERIALIZED`/`ALIAS`, or lightweight `DELETE`/`UPDATE` execution — Phases 15 & 18.
