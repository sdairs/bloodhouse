# BloodHouse Phase 16.6 — Runtime Observability & `EXPLAIN ANALYZE`

> **Outcome Charter** *(Pre-Phase-17 foundational pass #1; defines **what** Phase 16.6 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 16.5 complete (unified parallel pipeline, Blood `0.0.25`)
> **Sets Up:** Truthful, zero-overhead-when-disabled per-operator and per-stage profiling (`EXPLAIN ANALYZE`, `--trace`, `system.processors_profile_log`) so **Phases 16.7–16.10** and all of **Arc 3–4** are guided by live internal telemetry rather than guesswork.

---

## 1. Goal

Make BloodHouse self-diagnosing with zero-cost-when-disabled runtime profiling: fix all dead/miswired stage timers and counter bugs in `bh_trace`, separate wall-clock from multi-thread worker CPU time (with skew and per-worker memory/copy accounting), add DuckDB/ClickHouse-grade `EXPLAIN ANALYZE [json = 1]` and `system.processors_profile_log`, and surface truthful byte/row metrics over HTTP and `system.query_log`.

---

## 2. Focus & What We Want to Achieve

- **Truthful, Zero-Overhead `bh_trace` Plumbing (`bh_trace`, `bh_mergetree`, `bh_exec`):**
  - Propagate explicit tracing enablement/level through `EngineConfig` and `ExecOptions` so hot paths incur zero timer syscalls and zero atomic contention when tracing is disabled.
  - Wire every execution stage with exclusive, non-overlapping spans (`parse`, `plan`, `key_prune`, `io_read` vs. `decompress` vs. `decode`, `prewhere`, `filter`, `project`, `aggregate`, `topk_sort`, `spill`, `format`) — separating real I/O/mmap from codec decompression and column decoding, and stopping `prewhere` from double-counting I/O or absorbing non-PREWHERE filters.
  - Separate coordinator **Wall Time** from summed **Worker CPU Time** (plus slowest-worker skew and effective parallelism); track **distinct `parts_read`** separately from `chunks_read`; aggregate per-worker `std.perf.{heap_allocs, heap_bytes, buffer_copies}` once on worker exit so worker-thread allocations and buffer copies are never lost; fix unit formatting in `--trace` waterfall output and populate `peak_rss_bytes` consistently across local and server entrypoints.
- **Dense `ProfileEvent` Counters & Per-Operator Tree (`bh_trace`, `bh_plan`, `bh_exec`):**
  - Activate the `QueryTracer` service (defaulting to a zero-cost no-op layer) backed by stack-local per-worker counter arrays merged once per worker, including storage cache hit/miss counters (marks, read-maps, decompressed blocks).
  - Attach runtime `OperatorProfile` records to `PhysicalPlan` nodes capturing wall/worker/max-worker time, threads, rows in/out, selectivity, compressed/uncompressed bytes, heap allocations/bytes, buffer copies, and spill bytes.
- **`EXPLAIN ANALYZE`, `system.processors_profile_log` & HTTP Telemetry (`bh_ast`, `bh_plan`, `bh_exec`, `bh_http`):**
  - Support `EXPLAIN ANALYZE [json = 1] <SELECT ...>` rendering aligned operator trees (or full structured JSON profiles).
  - Expose per-operator profiles in `system.processors_profile_log`, enrich `system.query_log` with `peak_rss_bytes`, `written_rows`/`written_bytes`, and profile metadata, and fix `X-ClickHouse-Summary` to report truthful `read_bytes` and `written_bytes`.

---

## 3. What This Sets Up for Phase 16.7 & Later Phases

- **Phases 16.7–16.10:** Every subsequent optimization orchestrator gets instant per-operator `EXPLAIN ANALYZE` visibility into decompression vs. decode, `PREWHERE` selectivity, hash-table feed vs. merge, spill cost, and worker skew.
- **Phase 17 (CLI/REPL) & Arc 3–4:** Interactive users can inspect query plans and bottlenecks natively via `EXPLAIN ANALYZE` and `system.processors_profile_log`.

---

## 4. Out of Scope

- Algorithmic or kernel optimizations in storage, codecs, expressions, aggregation, joins, windows, or spill (**Phases 16.7–16.10**).
- Interactive CLI/REPL (**Phase 17**) and Arc 3–4 SQL/storage features (**Phases 18–28**).

---

## 5. Done Looks Like (Outcome Gate)

- `--trace` and `--trace-json` report truthful non-zero spans across all active stages, accurate units, distinct `parts_read`, worker-inclusive `heap_allocs`/`heap_bytes`/`buffer_copies`, and explicit Wall vs. Worker-CPU breakdown.
- `EXPLAIN ANALYZE` and `EXPLAIN ANALYZE json = 1` work end-to-end across scan, filter/PREWHERE, aggregate, sort/TopK, join, and window plans; `system.processors_profile_log` and `X-ClickHouse-Summary` report accurate non-zero byte/row/operator metrics.
- Tracing disabled shows **zero measurable regression** on 100M `zstd_t64` ClickBench (`--mode gate --runs 1`), and all fast local gates (`blood check`, `blood lint`, `blood test --all-reaching`, `0_stateless`, HTTP tests, 1M ClickBench `43/43`) pass with zero regressions.
