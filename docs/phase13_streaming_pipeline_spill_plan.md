# BloodHouse Phase 13 Plan — Chunk-Streaming Pipeline & Universal Spill

> **Phase Scope & High-Level Charter** *(expand to wave-level briefs when kicking off the Phase 13 swarm)*
> **Depends On:** Phase 10 (`MemoryTracker`), Phase 11 (streaming HTTP `:8123` sink), Phase 12 (`bh_plan` Logical/Physical IR)
> **Unblocks:**
> - **Phase 14** (plugs streaming probe & grace-spill hash `JOIN` directly into this pipeline)
> - **Phase 16** (streaming `FINAL` k-way merge operator)
> - **Phase 20** (interactive client receives streamed chunks immediately)
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates + new large-table `ORDER BY` / `DISTINCT` / `LIMIT BY` / `WINDOW` / `INSERT ... SELECT` benchmarks (In-Mem & 3 GiB `MemoryTracker` cap) + 1× remote 100M `zstd_t64` regression check.
> **Frontier Note:** ClickHouse 26.12 extended spilling all the way to **`LIMIT BY`**. Every blocking operator in our pipeline must respect the shared `MemoryTracker` and spill cleanly instead of OOMing.

---

## 1. Phase Goal & Tight Scope

Replace the dual-engine cliff's full-materialization fallback with a **single pull/push chunk-streaming execution pipeline** (`Scan → Filter → Project → HashAgg / Sort / Distinct / LimitBy / Window / Union → StreamingSink`) so **every** relational query streams chunks, reuses `bh_agg`, uses binary/typed hash tables instead of `std.OrderedMap<str, ...>`, and spills cleanly under memory pressure.

**Out of scope:** Hash `JOIN` & subquery `IN`/`EXISTS` rewrite (Phase 14), specialized MergeTree engines (Phases 16–17).

---

## 2. Grounded Codebase Touchpoints & Key Design

- **Pipeline Executor (`packages/bh_exec/`):**
  - Refactor execution around chunk-producing/consuming physical operators driven by `bh_plan`'s Physical Plan IR.
  - Wire **`StreamingSink`** directly into Phase 11 HTTP chunked output (`Native`, `ArrowStream`, `TSV`, `CSV`, `JSONEachRow`) and **`INSERT INTO ... SELECT`** (eliminating full-block buffering at `bh_exec_impl.blood:15419` and monolithic `QueryOutput.body`).
- **Route ALL `GROUP BY` onto Parallel Spillable `bh_agg`:**
  - Delete the slow single-threaded `exec_aggregate` fallback (`bh_exec_impl.blood:14421`, which did `OrderedMap<str, u64>` + `O(G · N)` `take_block(filtered.clone_block(), ...)`!). Every `GROUP BY` over CTEs, subqueries, `UNION`s, `JOIN`s, `ARRAY JOIN`, or `system.*` flows through `bh_agg`.
- **Parallel Vectorized `ORDER BY` + External Merge-Sort Spill:**
  - Replace single-threaded heapsort over boxed `Vec<Vec<Field>>` (`bh_exec_impl.blood:4553`) with columnar parallel run-sort + bounded-memory K-way external merge-sort spilling under `MemoryTracker` (retaining `TopKHeap` / `ReadInOrder` fast paths when `LIMIT` is present).
- **Hash-Based Spillable `DISTINCT` & `LIMIT BY` (CH 26.12 Parity):**
  - Replace `OrderedMap<str, u8>` (`post_process_block`, `dedup_block_rows`, `bh_exec_window.blood:1447`) with typed binary hash sets/maps that spill partitioned runs to disk via `MemoryTracker`.
  - Include `UNION ALL` (pure streaming concat) and `UNION DISTINCT` (streaming hash-dedup + spill).
- **`O(N)` Sliding-Window `WINDOW` Operator (`packages/bh_exec/bh_exec_window.blood`):**
  - Replace stringified `OrderedMap<str, u64>` partitioning and `O(N²)` `RANGE` frame rescans (`range_find_start`/`end`) with typed hash partitioning, parallel per-partition execution, two-pointer `O(N)` sliding bounds, and incremental frame states for associative aggregates.
- **Dictionary-Native `LowCardinality` Hot Paths:**
  - Keep `LowCardinality` dictionary-encoded across predicates, `GROUP BY`, `ORDER BY`, and comparisons instead of eagerly materializing to dense strings (`bh_funcs_impl.blood:2509, 2933`, `bh_agg/states.blood:15760`).

---

## 3. Recommended Single-Job Subagent Waves

1. **Wave 13A — Core Chunk Pipeline & `StreamingSink`:** Operator trait/interface, streaming `Scan`/`Filter`/`Project`/`UnionAll`, wired to HTTP chunked output & streaming `INSERT ... SELECT`.
2. **Wave 13B — Unified `bh_agg` Routing:** Delete legacy `exec_aggregate`; route all relational `GROUP BY` sources through parallel spillable `bh_agg`.
3. **Wave 13C — Parallel External Merge-Sort `ORDER BY`:** Columnar run sorting + K-way spill under `MemoryTracker`.
4. **Wave 13D — Spillable `DISTINCT`, `UNION DISTINCT` & `LIMIT BY`:** Typed hash sets/tables with partitioned disk spill (CH 26.12 parity).
5. **Wave 13E — `O(N)` `WINDOW` & Dictionary-Native `LowCardinality`:** Typed window partitioning, two-pointer sliding frames, incremental aggs, and `LowCardinality` fast paths.
6. **Wave 13F — Multi-Million-Row Spill Benchmarks & Verification Gate.**

---

## 4. Acceptance Criteria & Proof Gate

- Zero legacy `exec_aggregate` / `OrderedMap<str>` fallbacks remain in `ORDER BY`, `DISTINCT`, `LIMIT BY`, `UNION DISTINCT`, or `WINDOW`.
- Multi-million-row `ORDER BY` (no `LIMIT`), `DISTINCT`, `LIMIT BY`, `WINDOW`, and `INSERT ... SELECT` complete cleanly under a **3 GiB `MemoryTracker` cap** with `0` OOM, `0` leaked spill files, and **10×–50×** speedups over Phase 8 baselines.
- ClickBench 100M (`zstd_t64`) maintains `43/43` parity with zero regression.
