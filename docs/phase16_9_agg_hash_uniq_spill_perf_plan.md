# BloodHouse Phase 16.9 — High-Cardinality Aggregation, `ChunkedArena`, `uniqExact` & Spill Engine Overhaul

> **Outcome Charter** *(Pre-Phase-17 foundational pass #4; defines **what** Phase 16.9 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 16.6 (`EXPLAIN ANALYZE`), Phase 16.7 (fast scans), Phase 16.8 (zero-`Field` Top-K & planner key stripping)
> **Sets Up:** ClickHouse-class high-cardinality aggregation, `COUNT(DISTINCT)`, and low-overhead external spill before **Phase 16.10** (`JOIN`/`WINDOW`), plus a decoupled `(KeyMap, StateBuffer)` + `ChunkedArena` architecture that makes **Phase 20** (`AggregateFunction` `-State`/`-Merge`) cleaner and faster.

---

## 1. Goal

Close the remaining In-Memory and 3 GiB Spill aggregation gap to ClickHouse `27.1` across integer, string, composite, and `uniqExact` workloads — rebuilding the hash-table, string-arena, composite-key, `uniqExact`, and spill foundations together so in-memory layouts and spill codecs stay unified and Phase 20-ready.

---

## 2. Focus & What We Want to Achieve

- **High-Cardinality Hash Table Core & `ChunkedArena` (`bh_agg`, `bh_hash`):**
  - Lower linear-probed load factors (`75% → 50%`), adopt faster single-wide-multiply internal integer hashing, use compact `u16` or fused single-pass two-level bucketing, seed initial 256-bucket capacities from single-level cardinality, and apply wrapping arithmetic across all hot probe/merge loops.
  - Replace contiguous `Vec<u8>` string key arenas with paged slab **`ChunkedArena`s** (eliminating multi-GB `realloc`/`memcpy`/`munmap` storms); expand `StringHashMap` with a 17–24B inline submap, discriminating tail/hash prefixes, suffix-first/SIMD byte equality, inlined merge fast paths, and `StrGidMap` on general string keys.
  - Fix multi-key (`IntStrCountMap`) merge pre-sizing, preserve scatter hashes and right-size scatter merges, finalize AoS tables directly into output `Block`s without intermediate bucket/state round-trips or key re-hashing, and hoist column-type dispatch outside composite-key encode/decode loops (eliminating per-row `ColumnData` value moves and non-nullable null-flag bytes) with compact composite slot metadata.
- **`uniqExact` Scalability & Phase 20 Row-State Alignment (`bh_agg`):**
  - Replace post-dedup sorting in heavy `uniqExact` merges with direct per-group counting; add signed-integer hoisted batch paths for selected updates; partition `KeyedU64Flat` by value/pair hash instead of group ID to eliminate Zipfian skew, and drop unnecessary per-group linked-list maintenance.
  - Begin decoupling `KeyMap` (key → slot/group ID) from a contiguous row-oriented `StateBuffer` + `ChunkedArena` (including self-contained per-group `uniqExact` state representation) so Phase 20's extensible `AggregateFunction` (`-State`/`-Merge`) registry plugs cleanly into one row-state layout.
- **External Spill Engine Overhaul (`bh_agg`, `bh_exec`):**
  - Eliminate multi-thread `malloc_trim` (`madvise`) arena-lock storms via single-thread rate-limited heap trimming; replace aggressive full-flush spill hysteresis (`52% → 15%`, `target = 0`) with steady-state partial-bucket spilling that preserves in-worker deduplication and cuts spill volume `3×–5×`.
  - Default temporary spill frames to raw uncompressed (or fast adaptive compression only on large compressible blocks) with reusable non-zero-filled scratch buffers and direct `StrCountMap` streaming without key re-hashing.
  - Keep wave files open/`mmap`'d across 256-bucket merges (eliminating 100k+ per-slice open/close syscalls), keep buffered open FDs in generic `SpillBlockWriter`/`Reader`, pre-reserve spilled `IntStrCountMap` decodes, and right-size spilled-bucket merge concurrency.

---

## 3. What This Sets Up for Phase 16.10 & Later Phases

- **Phase 16.10 (`JOIN` & `WINDOW`):** Generic `SpillBlockWriter`/`Reader` improvements immediately slash Grace Hash Join spill overhead, and fast hash tables accelerate post-join and post-window aggregations.
- **Phase 20 (`AggregateFunction`, `-State`/`-Merge`, `AggregatingMergeTree`):** Drops cleanly onto the decoupled `(KeyMap, StateBuffer)` + `ChunkedArena` foundation without multiplying hardcoded AoS table variants.

---

## 4. Out of Scope

- Morsel-parallel `JOIN`, Perfect Hash Join, Runtime Join Filters, and `WINDOW` engine optimizations (**Phase 16.10**).
- Full `-State`/`-Merge` combinators and `AggregatingMergeTree` (**Phase 20**); PGO remains parked.

---

## 5. Done Looks Like (Outcome Gate)

- 3-run 100M ClickBench identical-parts `zstd_t64` In-Mem reaches **`≤ 9.0 s`** (competitive with ClickHouse `27.1`'s `8.58 s`, standard `--release --opt 3 --lto thin`, zero PGO) with **`22+/43`** query wins; 1-part `lz4` reaches **`≤ 7.0 s`** (vs. CH `5.74 s`).
- 3-run 100M `zstd_t64` 3 GiB Spill drops from `19.69 s` to **`≤ 13.0 s`** with max Peak RSS **`≤ 3.2 GiB`**, `0` false spills, and `0` leaked spill files.
- High-cardinality & `uniqExact` benchmarks (`Q08, Q13, Q15, Q16, Q18, Q32–Q35, Q39`) each show clear, verified speedups via `EXPLAIN ANALYZE` with exact ClickHouse `27.1` parity and zero regressions across all local and 100M gates.
