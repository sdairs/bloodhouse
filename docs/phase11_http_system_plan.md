# BloodHouse Phase 11 Plan — Concurrent Streaming HTTP `:8123`, `KILL QUERY` & Driver `system.*`

> **Phase Scope & Swarm-Ready Plan**
> **Depends On:** Phase 9 Complete (`c6e7e7d` — durable `bh_catalog`, per-table `TableLocks`, safe DDL, multi-DB merge loop & `system.parts`) & Phase 10 Complete (`4704419` + Blood `0.0.23` @ `b6d90e0` — hierarchical `Atomic<u64>` `bh_storage.MemoryTracker`, `12.28 s` In-Mem / `21.36 s` 3 GiB Spill / `3.47 GiB` peak RSS on 100M `zstd_t64`)
> **Unblocks:** Phase 13 (streaming pipeline wired directly to HTTP chunked output), Phase 20 (`bloodhouse-client` HTTP `Native` transport + `Ctrl-C` `KILL QUERY`), real-world BI & Python (`clickhouse-connect`, `requests`, `curl --compressed`) drivers; optional future [deferred_flightsql_plan.md](deferred_flightsql_plan.md)
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — local gates (~2 min) + live multi-client HTTP concurrency/streaming/compression/cancel suite (`oracle/http/test_http_phase11.py` + Python `clickhouse-connect` in local `.venv` + `curl --compressed`) + **1× remote 100M `zstd_t64` smoke regression check** (`--runs 1 --reuse-db`) at phase end verifying cooperative per-block cancellation adds zero latency/RSS regression vs Phase 10 (`12.28 s` In-Mem / `21.36 s` Spill / `≤ 3.50 GiB` RSS).

---

## 1. Phase Goal & What We Are Achieving

`bloodhouse-server :8123` is currently a minimal single-threaded prototype on `pkg/http` Rung 1 (`http.App` + `http.serve_on`): it drops `?database=`, blocks the entire server (including `/ping`) during any long query, buffers whole query results in RAM before writing byte 0, caps POST bodies at `pkg/http`'s `1 MiB` default, lacks HTTP `gzip`/`zstd` and native LZ4 compression, has no query cancellation (`KILL QUERY`), exposes only 6 `system.*` tables, freezes `now()`/`today()` at `1970-01-01`, silently disables external spill, and leaves host file reads open over unauthenticated HTTP.

**Phase 11 transforms `bloodhouse-server :8123` into a production-grade, concurrent, streaming ClickHouse 27.1-compatible HTTP interface with driver introspection and server hardening:**
1. **Fix Server-Only Bugs & Security Exposure:** Live per-query wall clock (`now()`/`today()` accurate, never frozen at boot or `1970-01-01`), real `spill_dir`, `--threads`, hierarchical server-wide + per-query `bh_storage.MemoryTracker` (`max_memory_usage` / `--max-server-memory-usage`, `Code: 241`), `max_execution_time` (`Code: 159`), and `ServerExternalFiles` locked down by default (refusing all host reads/globs/Parquet reads/writes over HTTP unless explicitly enabled via `--user-files-path DIR` strict canonical sandbox).
2. **Shared Execution Lifecycle (`QueryContext` + `QueryRegistry` + `KILL QUERY`):** First-class database routing (`currentDatabase()`), query IDs, live progress tracking (`system.processes`), bounded `system.query_log` ring buffer, cooperative per-block cancellation (never inside per-row loops), and `KILL QUERY WHERE <expr> [SYNC | ASYNC | TEST]`.
3. **Concurrent, Compressed, Streaming HTTP `:8123` (Blood `0.0.23` `pkg/http` Rung 2):** Migrate `bh_http` to `http.BoundServer` + `http.Exchange` + `http.WorkerPool` + `http.WorkerHandler` + `http.WorkerLane.FromPool` + `BoundServer.run_on_signals` (`SIGINT`/`SIGTERM`), inline `< 1 ms` `/ping`, raised `--max-http-body-bytes` (default `256 MiB`), hybrid `Outcome.Reply` (fast/error/buffered keep-alive) + `Outcome.Pull` + `ServerHandle.wake()` (chunked streaming + `Exchange.on_close` disconnect cancel), both HTTP `gzip`/`zstd` (`enable_http_compression=1`, `Accept-Encoding`, `Content-Encoding`) AND ClickHouse native LZ4 block framing (`?compress=1`/`?decompress=1` via `bh_codec`), full `X-ClickHouse-*` headers, and structured request/error/slow-query logging.
4. **Driver `system.*` Surface + `version()` / `timezone()` / `uptime()` / `currentDatabase()`:** The exact introspection tables and functions SQL drivers (`clickhouse-connect`, BI tools, CLI) query on connect.

---

## 2. Locked Design Decisions (Grounded in Blood `0.0.23` & CH `27.1.1.1793`)

All line numbers, APIs, and schemas below are verified against `main` @ `b6d90e0`, Blood `0.0.23` `pkg/http` / `std.compress` / `std.sys.Signals`, and `./oracle/bin/clickhouse` (`27.1.1.1793`).

### A. Verified Ground Truth & Bugs to Fix
- **`apps/bloodhouse_server/bloodhouse_server.blood:176-184`:** Uses `bh_exec.ExecRunner` (`now_unix_secs = 0`, `spill_dir = .None`, `threads = 0`, no server `MemoryTracker`). **Critical subtlety:** do NOT pass a single boot-time `now_unix_secs` into `ExecOptions` (that would freeze `now()` at server start); provide a live `ExecRuntime` layer in `bh_engine` that samples `std.sys.Clock.now()` per call so `bh_exec` keeps deterministic clock injection in unit tests while `bloodhouse-server` always reads real wall-clock time.
- **`packages/bh_engine/bh_engine.blood:400-476`:** `ServerExternalFiles` blocks `write_outfile` but still allows `expand_glob`, `parquet_schema`, `parquet_row_group_count`, `read_parquet_row_group`, **`read_parquet_row_groups`** (added in Phase 10), and `read_file_bytes`.
  - **Locked policy:** Refuse **all** external file reads and writes over HTTP by default (`Code: 48`). When `--user-files-path DIR` is explicitly configured, allow read-only access strictly inside the canonicalized `DIR` prefix (rejecting `..`, absolute paths escaping `DIR`, and glob matches resolving outside `DIR`); `write_outfile` remains unconditionally disabled over HTTP.
- **`packages/bh_http/bh_http.blood:123, 295-366`:** Drops `params.database`, runs `QueryRunner.execute(...)` inline on single-threaded `http.serve_on` with default `http.ServeOptions {}` (`Config.max_body = 1 MiB`) and `http.Body.Bytes(full.body)`.
- **`packages/bh_exec/bh_exec.blood:31-33`:** `pub service QueryRunner` is currently **not `shareable`**. Because `http.WorkerHandler` is `pub shareable service`, both `bh_exec.QueryRunner` and the new `bh_exec.QueryRegistry` **must** be `pub shareable service`. (All underlying services — `TableStore`, `Functions`, `Formats`, `ExternalFiles`, `ExecRuntime` — are already `shareable`.)
- **`packages/bh_exec/bh_exec_impl.blood:7123-7365`:** Only 6 `system.*` tables (`one`, `numbers`, `databases`, `tables`, `parts`, `merges`). Multi-DB `system.parts` is already implemented; `system.tables` only exposes `(database, name, engine)`. `currentDatabase()`, `timezone()`, `version()`, and `uptime()` do not exist yet.
- **`packages/bh_storage/memory_tracker.blood` (Phase 10):** Lock-free `Atomic<u64>` `MemoryTracker` with `new_shared`, `new_child_shared(limit, parent)`, `try_reserve`, `reserve`, `release`, `current`, `peak`, `remaining`, `should_spill`, `release_shared`. Already wired at `bh_exec_impl.blood:13494` and `13561` as a standalone per-query root; Phase 11 attaches it as a child of the server-wide root `MemoryTracker` and enforces `Code: 241` (`MEMORY_LIMIT_EXCEEDED`).

### B. Blood `0.0.23` `pkg/http` Rung 2 Architecture
- **Server lifecycle (`BoundServer` + `std.sys.Signals`):**
  - **CRITICAL Linux signal invariant:** Call `std.sys.Signals.open([std.sys.Signal.Int, std.sys.Signal.Term])` **before** spawning `PoolTasks` / `run_merge_loop` / `WorkerPool.run` so every worker thread inherits the blocked `sigprocmask` and `signalfd` handles graceful shutdown cleanly.
  - Use `http.BoundServer.bind(http.ServerConfig { addr, port, config: http.Config { max_body: cfg.max_http_body_bytes, ... }, max_conns, drain_ms })` → `(server, handle)` and `server.run_on_signals(signals)` inside a structured `scope` alongside `WorkerPool.run(pool)` and the merge loop. On exit, close `pool` + set merge `stop` flag + join all tasks cleanly.
- **Route dispatch (`Exchange` + `WorkerPool` + `WorkerHandler`):**
  - `GET /ping` and `GET /replicas_status`: registered with `BodyPlan.Discard` and answered **inline** in `Exchange.handle` on the reactor thread → `< 1 ms` latency even when all SQL workers are saturated.
  - `GET /` and `POST /`: registered with `RouterBuilder.add_with_plan(..., http.BodyPlan.Worker { max_bytes: .Some(cfg.max_http_body_bytes) })` (note: `CompletedBody.Spooled` is not yet constructed in Blood `0.0.23`, so large `>10 MiB` POSTs rely on raised `Config.max_body` + `BodyPlan.Worker { max_bytes }`, default `256 MiB`).
  - Raise `WorkerConfig.max_response_bytes` to match `cfg.max_http_body_bytes` (streaming `Outcome.Pull` bypasses `max_response_bytes`).
- **Hybrid Buffered / Chunked Streaming (`Outcome.Reply` vs `Outcome.Pull`):**
  - `Outcome.Pull` intentionally sets `Connection: close` on HTTP/1.1, while `Outcome.Reply` preserves HTTP/1.1 keep-alive (important for `clickhouse-connect` connection pooling).
  - **Hybrid rule:**
    1. When `wait_end_of_query=1` (or for small/fast queries whose entire formatted output fits inside `http_response_buffer_size`, default `1 MiB`, and completes before flushing), return `Outcome.Reply` — keeping HTTP/1.1 keep-alive alive, exact `X-ClickHouse-Summary`, and exact HTTP `400`/`404`/`500` on errors.
    2. When `wait_end_of_query=0` and a multi-block streaming `SELECT` exceeds the initial buffer (or flushes its first block while more blocks remain), the worker spawns/hands off the remaining block producer into a bounded `std.sync.Channel<StreamChunk>` (cap 8 chunks for backpressure), calls `ServerHandle.wake()` on every pushed chunk, and returns `Outcome.Pull { head, flight }`.
    3. On the reactor thread, `Exchange.pull(meta, flight, mut out)` performs non-blocking `try_recv()` → returns `PullStep.More`, `PullStep.Wait` (woken by `ServerHandle.wake()`), `PullStep.Done`, or `PullStep.Abort`.
    4. When the peer closes mid-stream, `Exchange.on_close(meta, StreamCloseReason.PeerClosed)` fires immediately on the reactor thread and flips the flight's `cancel: Shared<Atomic<bool>>` to `true`, aborting the background query cleanly. *(Note: in Blood `0.0.23`, `pkg/http` pauses socket reads during `BodyPlan.Worker` before an `Outcome` is returned; pre-first-byte cancellation is handled by `KILL QUERY` and `max_execution_time`, while post-first-byte streaming disconnect is handled immediately by `Exchange.on_close`.)*
- **Compression (Both Directions, Both Protocols):**
  1. **Standard HTTP (`Content-Encoding` / `Accept-Encoding` + `enable_http_compression=1`):**
     - Request decompression: `Content-Encoding: gzip` via `std.compress.gzip.decompress` (bounded by `max_http_body_bytes` to block zip bombs) and `Content-Encoding: zstd` via `std.compress.zstd.decompress` (also bounded).
     - Response compression (when `enable_http_compression=1` and `Accept-Encoding` includes `zstd` or `gzip`):
       - `zstd`: streaming `std.compress.zstd.Encoder` (`new` / `push` / `flush` / `finish`) across chunks.
       - `gzip`: `std.compress.gzip.compress_into` per chunk producing RFC 1952 concatenated gzip members (valid and natively decoded by `curl --compressed`, Python `gzip`/`urllib3`/`clickhouse-connect`, and browsers).
       - Emit matching `Content-Encoding: zstd` or `Content-Encoding: gzip` and `Vary: Accept-Encoding`.
  2. **ClickHouse Native LZ4 Block Framing (`?compress=1` / `?decompress=1`):**
     - Reuse `bh_codec.Codecs` (`METHOD_LZ4 = 0x82` + 16-byte `CityHash128` 25-byte header, split into `≤ 1 MiB` raw chunks on compress; multi-block loop on decompress).
     - Add `Dep { name: "bh_codec" }` and `Dep { name: "bh_storage" }` to `packages/bh_http/package.blood`.

### C. Streaming Block Formatting Contract (`bh_formats`)
- Add `StreamFormatWriter` in `packages/bh_formats/` (and `list_formats()` metadata helper for `system.formats`):
  - `TabSeparated` / `CSV` / `JSONEachRow` / `RowBinary` / `Native`: stateless per-block emission (valid multi-block `Native` stream concatenates blocks directly).
  - `TabSeparatedWithNames`: emit column-name header once on block 0 (`include_header = true`), then rows-only on subsequent blocks.
  - `ArrowStream`: wrap `bh_arrow.ArrowStreamWriter` (`new` emits Schema once, `write_block` + `take_bytes` emits RecordBatch IPC messages per block, `finish` emits EOS marker).
  - `Parquet` / `Arrow` (footer-required formats): accumulate blocks and emit on `finish()`.

### D. `version()`, `timezone()`, `uptime()`, `currentDatabase()` & Driver Params
- **`version()`:** returns `"27.1.1.1793"` (`String`) — exact `major.minor.patch.build` format expected by `clickhouse-connect`, JDBC, and BI drivers. BloodHouse identity is exposed clearly via `X-ClickHouse-Server-Display-Name: bloodhouse` and `system.build_options` (`ENGINE_NAME = BloodHouse`, `BLOOD_VERSION = 0.0.23`, `CLICKHOUSE_COMPAT_VERSION = 27.1.1.1793`).
- **`timezone()`:** returns `"UTC"` (`String`, matching `X-ClickHouse-Timezone: UTC`).
- **`uptime()`:** returns `UInt32` seconds since server start (`0u32` in `bloodhouse-local`).
- **`currentDatabase()`:** returns `String` active `current_db` (respecting `?database=`, `X-ClickHouse-Database`, and `USE db`).
- **HTTP URL Parameter Validation Policy (Honest + Driver-Friendly):**
  - Strictly reject unknown settings with ClickHouse `Code: 115` (`UNKNOWN_SETTING`) / HTTP `400`.
  - Explicitly accept and wire:
    - Transport / routing / auth params: `query`, `database`, `default_format`, `query_id`, `user`, `password` (accepted/logged on `QueryContext`; no RBAC enforcement in Phase 11), `enable_http_compression`, `compress`, `decompress`, `wait_end_of_query`, `send_progress_in_http_headers`, `http_response_buffer_size`.
    - Execution & driver handshake settings: `max_execution_time` (seconds, float/int → `ms`), `max_memory_usage` (bytes), `max_threads`, `join_use_nulls`, `max_bytes_before_external_group_by`, `union_default_mode`, `max_block_size` (wired as streaming chunk size), `readonly` (`0` = full, `1` = reject DDL/DML with `Code: 164 READONLY`, `2` = read-only + settings allowed).
  - Request headers supported: `X-ClickHouse-Database`, `X-ClickHouse-Format`, `X-ClickHouse-Query-Id`, `X-ClickHouse-User`, `X-ClickHouse-Key`, `Content-Encoding`, `Accept-Encoding`.
  - Response headers always emitted on queries: `X-ClickHouse-Query-Id`, `X-ClickHouse-Format`, `X-ClickHouse-Summary`, `X-ClickHouse-Timezone: UTC`, `X-ClickHouse-Server-Display-Name: bloodhouse`; and on **every** error: `X-ClickHouse-Exception-Code: <code>` (plus `X-ClickHouse-Query-Id`).
  - HTTP Error Status Mapping:
    - `60` (`UNKNOWN_TABLE`), `81` (`UNKNOWN_DATABASE`) → `404`
    - `62` (`SYNTAX_ERROR`), `73` (`UNKNOWN_FORMAT`), `115` (`UNKNOWN_SETTING`), `47`/`46`/`43`/`42`/`36`/`27`/`48`/`504` → `400`
    - `164` (`READONLY`) → `403`
    - `394` (`QUERY_WAS_CANCELLED`), `159` (`TIMEOUT_EXCEEDED`), `241` (`MEMORY_LIMIT_EXCEEDED`), other internal → `500` (with exact `X-ClickHouse-Exception-Code`).

### E. `KILL QUERY` & `system.*` Schemas (CH 27.1 Verified)
- **`KILL QUERY WHERE <expr> [SYNC | ASYNC | TEST]`:**
  - Default mode when omitted is `ASYNC` (verified via `./oracle/bin/clickhouse local -q "EXPLAIN AST KILL QUERY WHERE query_id = 'abc'"`).
  - Evaluates `<expr>` against active `system.processes` rows (`query_id`, `user`, `query`, `elapsed`, `current_database`, etc.) and returns ClickHouse's 4 columns: `(kill_status String, query_id String, user String, query String)`:
    - `ASYNC`: flips `cancel` atomic flag immediately and returns `kill_status = "waiting"` (or `"finished"` if already exited).
    - `SYNC`: flips `cancel` flag and waits (bounded poll up to e.g. 10s) until the target leaves `QueryRegistry`, returning `"finished"`.
    - `TEST`: evaluates predicate without cancelling, returning `"waiting"` for matches.
- **`system.*` Tables (in dedicated `packages/bh_exec/bh_exec_system.blood`):**
  - `system.columns`: `database`, `table`, `name`, `type`, `position` (`UInt64`, 1-based), `default_kind`, `default_expression`, `data_compressed_bytes`, `data_uncompressed_bytes`, `marks_bytes`, `comment`, `is_in_partition_key` (`UInt8`), `is_in_sorting_key` (`UInt8`), `is_in_primary_key` (`UInt8`), `is_in_sampling_key` (`UInt8`), `compression_codec`, `is_nullable` (`UInt8`). (Iterates all user DBs + `system` tables!)
  - `system.settings`: `name`, `value`, `changed` (`UInt8`), `description`, `readonly` (`UInt8`), `type`, `default` — **exact columns queried by `clickhouse-connect` (`SELECT name, value, readonly FROM system.settings LIMIT 10000`)**.
  - `system.formats`: `name`, `is_input` (`UInt8`), `is_output` (`UInt8`), `supports_parallel_parsing` (`UInt8`), `supports_parallel_formatting` (`UInt8`), `is_tty_friendly` (`UInt8`), `content_type`.
  - `system.functions`: `name`, `is_aggregate` (`UInt8`), `is_window` (`UInt8`), `case_insensitive` (`UInt8`), `alias_to`, `origin` (`String`: `"System"`).
  - `system.processes`: `query_id`, `user`, `address`, `port` (`UInt16`), `elapsed` (`Float64`), `is_cancelled` (`UInt8`), `read_rows` (`UInt64`), `read_bytes` (`UInt64`), `total_rows_approx` (`UInt64`), `written_rows` (`UInt64`), `written_bytes` (`UInt64`), `memory_usage` (`Int64`), `peak_memory_usage` (`Int64`), `query`, `current_database`, `http_method`.
  - `system.query_log` (bounded ring buffer, e.g. 4,096 entries in `QueryRegistry`): `type` (`QueryFinish` / `ExceptionBeforeStart` / `ExceptionWhileProcessing`), `event_time` (`DateTime`), `query_start_time` (`DateTime`), `query_duration_ms` (`UInt64`), `read_rows` (`UInt64`), `read_bytes` (`UInt64`), `written_rows` (`UInt64`), `written_bytes` (`UInt64`), `result_rows` (`UInt64`), `result_bytes` (`UInt64`), `memory_usage` (`UInt64`), `current_database`, `query`, `query_id`, `user`, `exception_code` (`Int32`), `exception`.
  - `system.build_options`: `name`, `value` (`ENGINE_NAME=BloodHouse`, `BLOOD_VERSION=0.0.23`, `CLICKHOUSE_COMPAT_VERSION=27.1.1.1793`, `BUILD_TYPE=Release`, `PURE_BLOOD=1`).
  - `system.tables` (enriched): `database`, `name`, `engine`, `create_table_query`, `engine_full`, `partition_key`, `sorting_key`, `primary_key`, `total_rows` (`UInt64`), `total_bytes` (`UInt64`), `active_parts` (`UInt64`), `total_marks` (`UInt64`), `comment`.
  - `system.parts`, `system.merges`, `system.databases`, `system.numbers`, `system.one`: moved cleanly into `bh_exec_system.blood` preserving exact existing semantics & multi-DB iteration.

---

## 3. Acceptance Criteria

Phase 11 is complete when **all** of the following are demonstrated and automated:

0. **Server-Only Bugs & Security Exposure Fixed:**
   - `SELECT now()` and `SELECT today()` return accurate live wall-clock time on `bloodhouse-server` (advancing over time; no `1970-01-01` and not frozen at boot).
   - `bloodhouse-server` wires real `spill_dir`, `--threads`, hierarchical `MemoryTracker` (`max_memory_usage` + `--max-server-memory-usage` → `Code: 241`), and `max_execution_time` (`Code: 159`).
   - `ServerExternalFiles` refuses host file reads (`read_file_bytes`, `expand_glob`, `parquet_schema`, `parquet_row_group_count`, `read_parquet_row_group`, `read_parquet_row_groups`, `write_outfile`) by default; with `--user-files-path DIR`, only canonical paths inside `DIR` succeed for reads (escapes like `../` fail with `Code: 48`) and `INTO OUTFILE` always fails.
   - Structured stderr logging emitted for requests, errors, and slow queries (`--slow-query-ms`).
1. **Multi-DB Routing, Settings & Functions Work End-to-End:**
   - `?database=mydb` and `X-ClickHouse-Database: mydb` execute directly against `mydb`; `SELECT currentDatabase()` returns `mydb`.
   - `SELECT version()` returns `"27.1.1.1793"`, `SELECT timezone()` returns `"UTC"`, `SELECT uptime()` returns live `UInt32` uptime seconds.
   - All supported URL/header settings work honestly (`readonly=1` rejects DDL/DML with `Code: 164` / HTTP `403`, `max_execution_time` returns `Code: 159`, `max_memory_usage` returns `Code: 241`); unknown settings fail cleanly with `Code: 115` / HTTP `400`.
2. **True Concurrency & Fast Control Plane:**
   - While 2+ heavy analytical queries run concurrently on `:8123`, `GET /ping`, `SELECT * FROM system.processes`, and fast point queries respond in **`< 50 ms`**.
   - `KILL QUERY WHERE query_id = '...' [SYNC | ASYNC | TEST]` cancels a running query cleanly, releasing memory/workers and returning HTTP `500` + `X-ClickHouse-Exception-Code: 394` (`QUERY_WAS_CANCELLED`) to the cancelled client.
   - Dropping the client TCP connection mid-stream (`Outcome.Pull`) triggers `Exchange.on_close` and cancels the in-flight query cleanly.
   - `SIGINT`/`SIGTERM` cleanly drains in-flight HTTP work, closes `WorkerPool`, stops the merge loop, and exits `0`.
3. **Compression & Streaming Without OOM:**
   - `Content-Encoding: gzip` and `Content-Encoding: zstd` on `POST` decompress cleanly (bounded by `--max-http-body-bytes`); `Accept-Encoding: gzip|zstd` + `?enable_http_compression=1` streams compressed responses with matching `Content-Encoding` (verified via `curl --compressed` and Python).
   - `?compress=1` and `?decompress=1` round-trip ClickHouse native LZ4+CityHash128 framed blocks cleanly via `bh_codec`.
   - Bulk `POST /?query=INSERT+INTO+t+FORMAT+...` payloads `> 10 MiB` ingest cleanly; large multi-block `SELECT` results stream via HTTP/1.1 `Transfer-Encoding: chunked` (`Outcome.Pull`) without buffering the full payload in RAM before emitting chunk 0.
   - Every response includes `X-ClickHouse-Query-Id`, `X-ClickHouse-Format`, `X-ClickHouse-Summary`, `X-ClickHouse-Timezone`, `X-ClickHouse-Server-Display-Name`; every error includes `X-ClickHouse-Exception-Code`.
4. **Driver `system.*` Parity & `clickhouse-connect` Interop:**
   - All `system.*` tables (`columns`, `settings`, `formats`, `functions`, `processes`, `query_log`, `build_options`, enriched `tables`, `parts`, `merges`, `databases`, `numbers`, `one`) return ClickHouse-compatible columns and accurate live data.
   - Python `clickhouse-connect` (installed in a local `.venv`) connects cleanly, executes DDL, `insert`, `query` (`Native` + compression), `command`, and reads `system.*` tables end-to-end.
5. **Zero Performance Regression on 100M ClickBench:**
   - Cooperative cancel/timeout checks execute **once per block/granule**, NEVER inside per-row inner loops — verified by a 1× remote 100M `zstd_t64` regression check (`43/43` exact pass, `≤ 3.50 GiB` spill RSS, no latency regression vs Phase 10's `12.28 s` In-Mem / `21.36 s` Spill).

---

## 4. Explicitly Out of Scope

- ClickHouse legacy TCP native protocol (`:9000`).
- Full RBAC / `CREATE USER` / `GRANT` / `system.users` (accept/record `user`/`password` headers/params on `QueryContext`, no user table).
- HTTP `session_id` persistent temporary tables across separate HTTP calls (interactive session state lives in Phase 20's REPL).
- TLS production certificate management (Blood `pkg/tls` is pre-alpha).
- Go `clickhouse-go` interop (Go toolchain is not installed on this host; HTTP `Native` wire compatibility is verified via Python `clickhouse-connect` + our existing Phase 7 `Native` oracle suite).
- Arrow Flight SQL (`:8815` — parked in [deferred_flightsql_plan.md](deferred_flightsql_plan.md)) and `bloodhouse-client` (Phase 20).

---

## 5. Swarm Execution Plan (Disjoint Worktrees, 20–35 Turns Per Worker)

Per `.agents/skills/bloodhouse-dev/SKILL.md` and `opencode-workers`:
- Open `worker_board(repo="/home/al/bloodhouse")` once per wave.
- Give every parallel `worker_run` a distinct `worktree` (`oc/<job>`).
- Scope every worker to **disjoint files** and **20–35 turns (~4–8 min)**.
- Workers iterate with targeted `blood test packages/<pkg> -k <filter> --format=compact` and run `blood check && blood lint packages/<pkg>` once before committing.
- Never run `ssh rust-worker` from inside workers; the orchestrator runs remote 100M checks at the final gate.

### Wave 11A — Foundation & Contracts (5 Parallel Workers, 100% Disjoint, Zero Cross-Deps)
| Job | Worktree | Owner Files (Disjoint) | Single Clear Deliverable |
|---|---|---|---|
| **11a-ast-kill** | `p11a-ast-kill` | `packages/bh_ast/bh_ast.blood`, `packages/bh_ast/bh_ast_tests.blood` | Add `KillMode` (`Sync`, `Async`, `Test`) and `Statement.KillQuery { where_expr: Expr, mode: KillMode }` parsing `KILL QUERY WHERE <expr> [SYNC \| ASYNC \| TEST]` (default `Async`) + unit tests. |
| **11a-context** | `p11a-context` | `packages/bh_exec/bh_exec_context.blood` (new), `packages/bh_exec/bh_exec.blood`, `packages/bh_exec/bh_exec_context_tests.blood` (new) | Define `QueryContext`, `CancelToken` (`Shared<Atomic<bool>>`), `ProcessSnapshot`, `QueryLogEntry`, `BlockSink` streaming callback/trait, `pub shareable service QueryRegistry` + `LiveQueryRegistry` (mutex-protected active query map + 4,096-entry `query_log` ring buffer + `server_start_unix_secs` + `cancel_where`); make `QueryRunner` `pub shareable service` with `execute_with_context` / `execute_streaming`; extend `ExecOptions` / `ExecRuntime` (`database`, `query_id`, `user`, `client_addr`, `http_method`, `max_execution_time_ms`, `max_memory_usage`, `readonly_mode`, `max_block_size`, `cancel_token`, `parent_memory_tracker`, `monotonic_ns`, `server_start_unix_secs`). |
| **11a-funcs** | `p11a-funcs` | `packages/bh_funcs/bh_funcs.blood`, `packages/bh_funcs/bh_funcs_impl.blood`, `packages/bh_funcs/bh_funcs_tests.blood` | Add `version()` (`"27.1.1.1793"`) and `timezone()` (`"UTC"`) scalar functions + `FunctionMeta` struct & `list_functions() -> Vec<FunctionMeta>` catalog helper (all supported scalar/aggregate/window functions with `is_aggregate`, `is_window`, `case_insensitive`, `alias_to`) + unit tests. |
| **11a-formats-stream** | `p11a-formats-stream` | `packages/bh_formats/bh_formats.blood`, `packages/bh_formats/bh_formats_impl.blood`, `packages/bh_formats/bh_formats_tests.blood` | Add `StreamFormatWriter` (`new(fmt, schema)` / `write_block(block, mut out)` / `finish(mut out)`) supporting incremental multi-block streaming for `TabSeparated`, `TabSeparatedWithNames` (header once on block 0), `CSV`, `JSONEachRow`, `RowBinary`, `Native`, and `ArrowStream` (via `bh_arrow.ArrowStreamWriter`), plus accumulate-and-flush fallback for `Parquet`/`Arrow`; expose `FormatMeta` & `list_formats() -> Vec<FormatMeta>` for `system.formats` + multi-block round-trip tests. |
| **11a-engine-sec** | `p11a-engine-sec` | `packages/bh_engine/bh_engine.blood`, `packages/bh_engine/bh_engine_tests.blood` | Harden `ServerExternalFiles` (reject all reads/globs/Parquet/writes by default with `Code: 48`; add `ServerExternalFilesSandboxed(root: str)` allowing read-only access strictly inside canonical `root` with `..`/escape rejection and `write_outfile` always forbidden) + add `LiveExecRuntime` layer sampling `std.sys.Clock.now()` per call & server-root `MemoryTracker` helper + security unit tests (`/etc/passwd`, `../` traversal, glob escape, `INTO OUTFILE`). |

### Wave 11B — Executor Lifecycle & `system.*` Tables (2 Parallel Workers, 100% Disjoint)
*Starts after Wave 11A merges cleanly.*
| Job | Worktree | Owner Files (Disjoint) | Depends On | Single Clear Deliverable |
|---|---|---|---|---|
| **11b-system-tables** | `p11b-system-tables` | `packages/bh_exec/bh_exec_system.blood` (new), `packages/bh_exec/bh_exec_system_tests.blood` (new) | `11a-context`, `11a-funcs`, `11a-formats-stream` | Implement `system_table_exists_v2` and `resolve_system_table_v2` covering all 13 `system.*` tables (`columns`, `settings`, `formats`, `functions`, `processes`, `query_log`, `build_options`, enriched `tables`, `parts`, `merges`, `databases`, `numbers`, `one`) + unit tests verifying CH 27.1 column names/types (including `SELECT name, value, readonly FROM system.settings LIMIT 10000`). |
| **11b-exec-wiring** | `p11b-exec-wiring` | `packages/bh_exec/bh_exec_impl.blood`, `packages/bh_exec/bh_exec_relational.blood`, `packages/bh_exec/bh_exec_join.blood`, `packages/bh_exec/bh_exec_window.blood`, `packages/bh_exec/bh_exec_tests.blood` | `11a-ast-kill`, `11a-context`, `11a-funcs`, `11a-formats-stream` | Wire: (1) `currentDatabase()` & `uptime()` (`UInt32`) + live `ExecRuntime.now_unix_secs()`; (2) `QueryContext` initial `current_db`, `readonly_mode` guard (`Code: 164`), `QueryRegistry` active registration / progress / `query_log` recording (success & error); (3) `Statement.KillQuery` (`SYNC`/`ASYNC`/`TEST` returning 4 CH columns); (4) `QuerySettings` (`max_execution_time`, `max_memory_usage`, `max_block_size`, `readonly`); (5) child `MemoryTracker` attached to `parent_memory_tracker` enforcing `Code: 241`; (6) **per-block/per-granule** `check_cancelled_or_timeout()` (`Code: 394` / `Code: 159`) in scan, agg, join, sort, and window loops (NEVER per-row!); (7) `execute_streaming` emitting result blocks incrementally to a `BlockSink`. |

*Wave 11B merge step (orchestrator, ~5 lines):* Connect `system_table_exists` / `resolve_system_table` in `bh_exec_impl.blood` to `bh_exec_system.blood` and remove the superseded 6-table inline block.

### Wave 11C — Concurrent Streaming HTTP `:8123` & Server CLI (2 Sequential Workers)
*Starts after Wave 11B merges cleanly.*
| Job | Worktree | Owner Files | Depends On | Single Clear Deliverable |
|---|---|---|---|---|
| **11c-http-codec-params** | `p11c-http-codec-params` | `packages/bh_http/package.blood`, `packages/bh_http/bh_http_params.blood` (new), `packages/bh_http/bh_http_stream.blood` (new), `packages/bh_http/bh_http_params_tests.blood` (new) | Wave 11B | Add `bh_codec` + `bh_storage` deps to `bh_http`; implement URL/header parser (`?database=`, `X-ClickHouse-*`, strict `Code: 115` with locked driver allowlist); HTTP `gzip`/`zstd` request decompression (bounded) & streaming response compression (streaming `zstd.Encoder` + RFC 1952 chunked `gzip`) + ClickHouse native LZ4 framing (`?compress=1`/`?decompress=1` via `bh_codec`); diagnostic header builder (`Query-Id`, `Format`, `Summary`, `Timezone`, `Server-Display-Name`, `Exception-Code`); `PullFlight` bounded `Channel<StreamChunk>` streaming state + unit tests. |
| **11c-http-server** | `p11c-http-server` | `packages/bh_http/bh_http.blood`, `packages/bh_http/bh_http_tests.blood`, `apps/bloodhouse_server/bloodhouse_server.blood`, `apps/bloodhouse_server/bloodhouse_server_tests.blood` | `11c-http-codec-params` | Migrate `bh_http` to Rung 2 `BoundServer` + `Exchange` + `WorkerPool` + `WorkerHandler` + `WorkerLane.FromPool` + `BoundServer.run_on_signals` (opening `SignalWatcher` **before** spawning worker/merge threads); fast inline `/ping` & `/replicas_status`; hybrid `Outcome.Reply` + `Outcome.Pull` + `ServerHandle.wake()` + `Exchange.on_close` cancel; server CLI flags (`--threads`, `--http-workers`, `--max-http-body-bytes`, `--max-server-memory-usage`, `--spill-dir`, `--slow-query-ms`, `--user-files-path`); structured stderr request/error/slow-query logging; clean `SIGINT`/`SIGTERM` drain + unit/integration tests. |

### Wave 11D — Live HTTP Suite, `clickhouse-connect` Interop & Final Release Gates
| Job | Worktree | Owner Files | Single Clear Deliverable |
|---|---|---|---|
| **11d-http-suite** | `p11d-http-suite` | `oracle/http/test_http_phase11.py` (new) | Launch release `bloodhouse-server` and automate all 16 live `:8123` scenarios: multi-DB (`?database=`, `X-ClickHouse-Database`, `currentDatabase()`), live `now()`/`today()`, `version()`/`timezone()`/`uptime()`, `gzip`/`zstd` both directions (`curl --compressed` + Python), `?compress=1`/`?decompress=1` native LZ4, `>10 MiB` POST ingest, chunked streaming first-byte-before-completion, `< 50 ms` `/ping` & `system.processes` under 2+ heavy queries, `KILL QUERY SYNC/ASYNC/TEST` → `Code: 394`, mid-stream TCP disconnect cancel, `max_execution_time` → `Code: 159`, `max_memory_usage` → `Code: 241`, `readonly=1` → `Code: 164`, unknown setting → `Code: 115`, `ServerExternalFiles` default denial + `--user-files-path` sandbox & traversal denial, all 13 `system.*` tables, `SIGTERM` clean drain, and Python `clickhouse-connect` (local `.venv`) full CRUD/`Native`/compression/introspection round-trip. |

**Orchestrator Final Gates (after Wave 11D merges):** Run local full gates (~2 min) + **1× remote 100M `zstd_t64` regression check** (`--runs 1 --reuse-db`) on `rust-worker` + update `docs/ROADMAP.md` marking Phase 11 complete.

---

## 6. Final Phase 11 Release Gates

| # | Gate | Target |
|---:|---|---|
| 1 | `blood check && blood lint packages apps` | `0` errors / `0` warnings |
| 2 | `blood test --all-reaching --format=compact` | 100% pass (`0` failed) |
| 3 | Local release builds (`bloodhouse-local`, `bloodhouse-server`) | Clean `--release --opt 3 --lto thin` |
| 4 | Live HTTP `:8123` Suite (`oracle/http/test_http_phase11.py` + `clickhouse-connect` + `curl --compressed`) | 100% pass across all 16 scenarios above |
| 5 | Existing Parity (`run_stateless.py` v1/v2/v3, `fuzz_diff.py --seeds 1000`, 1M ClickBench) | `0` regressions, `43/43` 1M ClickBench |
| 6 | **1× Remote 100M `zstd_t64` Regression Check** (`bench_identical_parts.sh --codec zstd_t64 --mode both --runs 1 --reuse-db`) | `43/43` exact pass, `≤ 3.50 GiB` spill RSS, no latency regression vs Phase 10 (`12.28 s` In-Mem / `21.36 s` Spill) |
