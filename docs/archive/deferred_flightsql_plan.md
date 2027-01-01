# BloodHouse Deferred Plan — ADBC / Arrow Flight SQL Server (`:8815`)

> [!NOTE]
> **PARKED / DEFERRED (Post-Phase 8 Pivot):** This plan is intentionally parked while BloodHouse executes the core foundational database functionality & performance roadmap (**Phases 9–22**; see [ROADMAP.md](ROADMAP.md)). Once **Phase 11** (HTTP `:8123` streaming/concurrency/`KILL QUERY`) and **Phase 13** (chunk-streaming pipeline) land, Flight SQL can drop cleanly on top if wanted.

> **Phase Scope & High-Level Plan** *(for dedicated deep-dive planning & swarm execution)*
> **Depends On:** Phase 7 (`packages/bh_arrow` with Flight raw FlatBuffer framing helpers), Phase 11 (`QueryRegistry`, `QueryContext`, streaming block output, cooperative cancellation, driver `system.*` metadata), and Phase 13 (chunk-streaming pipeline)
> **Unblocks:** Zero-copy Python (`adbc_driver_flightsql`, `pyarrow.flight`), Polars, DuckDB, Go, Rust (`arrow-flight`), JDBC, and BI connectivity; optional `--flight` mode in Phase 20 `bloodhouse-client`
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — **local gates only** (~2 min) + Pure-Blood gRPC `FlightSqlClient` test suite + live external `pyarrow.flight` / `adbc_driver_flightsql` verification against `bloodhouse-server :8815`. **Skip** remote 100M benchmarks.

---

## 1. Phase Goal & What We Are Achieving

Rather than implementing ClickHouse's 20-year-old legacy TCP binary protocol (`:9000` with 50+ revision gates), BloodHouse makes **Apache Arrow Flight SQL over gRPC/HTTP2 (`:8815`)** its flagship binary analytical protocol. Flight SQL gives the entire modern analytical ecosystem — Python, Polars, DuckDB, Rust, Go, Java/JDBC, and ADBC drivers — **true zero-copy columnar data transfer** without row-oriented serialization overhead.

**Phase 11 builds `packages/bh_flight` in 100% Pure Blood (`0` FFI, `0` unsafe) over Blood's `pkg/grpc`, `pkg/proto`, and `bh_arrow`, and wires it directly into `bloodhouse-server`:**
1. **Wire-Exact Flight & Flight SQL Protobuf Layer:** Complete `arrow.flight.protocol` + `arrow.flight.protocol.sql` message codecs + `google.protobuf.Any` packing/unpacking + raw FlatBuffer `FlightData` framing over `bh_arrow`.
2. **Non-Blocking `FlightService` gRPC Server (`:8815`):** Implements the full ADBC/Flight SQL query, DDL/DML, bulk Arrow ingest, prepared statement, cancellation, and SQL catalog discovery RPCs, sharing `TableStore`, `QueryRegistry`, and background merges with `:8123`.
3. **Live External ADBC / PyArrow Interop Proof:** Verified end-to-end against both a Pure-Blood `FlightSqlClient` and real external Apache Arrow Flight / ADBC clients.

---

## 2. What Good Looks Like (Acceptance Criteria)

Phase 11 is complete when **all** of the following are demonstrated and automated:

1. **Full Core Flight SQL RPC Surface Working Over gRPC/HTTP2 (`h2c`):**
   - `Handshake` (bidi stream): anonymous default or optional basic/bearer token exchange returning `authorization: Bearer <token>` response metadata.
   - `GetFlightInfo` (unary): decodes `google.protobuf.Any` inside `FlightDescriptor.cmd` and returns valid `FlightInfo` (`schema` IPC bytes + `FlightEndpoint` with `ticket`, single-node empty `location = []`):
     - `CommandStatementQuery` (ad-hoc `SELECT` across all Phase 1–6 types)
     - `CommandPreparedStatementQuery` (prepared statement execution)
     - `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables` (including `include_schema` Arrow schema bytes), `CommandGetTableTypes` (`['TABLE', 'SYSTEM TABLE']`), `CommandGetSqlInfo` (server name `"BloodHouse"`, version, SQL capabilities)
   - `GetSchema` (unary): returns `SchemaResult` Arrow IPC schema bytes cleanly.
   - `DoGet` (server stream): streams multi-batch Arrow `FlightData` (Schema header message first, followed by optional DictionaryBatch & RecordBatch messages using raw FlatBuffer `data_header` + `data_body`), respecting HTTP/2 backpressure and cooperative cancellation.
   - `DoPut` (bidi stream):
     - `CommandStatementUpdate`: executes DDL/DML (`CREATE TABLE`, `DROP TABLE`, `INSERT ... VALUES`, etc.) and returns `DoPutUpdateResult { record_count }`.
     - `CommandStatementIngest`: accepts a client stream of Arrow `FlightData` batches and ingests them **zero-copy-friendly** straight into a target MergeTree table, returning `DoPutUpdateResult { record_count }`.
   - `DoAction` (server stream): handles `ActionCreatePreparedStatementRequest`, `ActionClosePreparedStatementRequest`, and `ActionCancelQueryRequest` / `CancelFlightInfo` (wired into Phase 10's `QueryRegistry`!).
2. **Co-Hosted cleanly inside `bloodhouse-server`:**
   - `bloodhouse-server --flight-port 8815` (enabled by default alongside `--port 8123`; `--flight-port 0` disables) serves HTTP `:8123` and Flight SQL `:8815` simultaneously over the exact same `MergeTreeLayerPooled` storage and `QueryRegistry`.
   - A table created & loaded via Flight SQL `DoPut` (`CommandStatementIngest`) is immediately queryable via HTTP `:8123`, and vice versa; an active Flight SQL `DoGet` appears in `system.processes` and can be cancelled via either `ActionCancelQuery` or HTTP `KILL QUERY`.
3. **Real External Client Verification:**
   - Pure-Blood `bh_flight` gRPC client tests run offline inside `blood test`.
   - Live external Python interop test (`oracle/phase11/test_flightsql_adbc.py`, using an isolated scratch venv with `pyarrow` + `adbc-driver-flightsql`) connects to `grpc+tcp://127.0.0.1:8815`, runs `SELECT` across all Phase 1–6 types into a PyArrow `Table`, executes prepared statements, inspects catalogs/schemas/tables via ADBC metadata calls, runs DDL/DML updates, and performs bulk Arrow ingest!
4. **Zero Regression:**
   - All existing workspace checks, `721+` tests, `0_stateless`, `fuzz_diff.py`, and 1M ClickBench (`43/43`) pass cleanly.

---

## 3. Verified Ground Truth & Reusable Assets

- **`/home/al/blood/pkg/grpc` (`source: .Blood`):** Full Pure-Blood gRPC over HTTP/2 (`http.H2Socket`, `h2c` cleartext opt-in + TLS 1.3 ALPN `h2`): unary, server streaming, client streaming, bidi, metadata, status, deadlines, gzip, cancellation, `ServerConnection` & `reactor_server`.
  - *Critical runtime constraint from `pkg/grpc/README.md`:* `ServerConnection` hooks are **synchronous on the connection's poll turn and must not block**, and default `ServerSink` / runtime caps are 64 queued actions & 8 MiB queued payload (4 MiB default envelope cap — raise `EnvelopeLimits` for large Arrow batches and offload query execution to `std.tasks.PoolTasks`, draining ready batches incrementally on each poll turn!).
- **`/home/al/blood/pkg/proto` + `/home/al/blood/apps/bproto`:** Deterministic `.proto` -> `.pb.blood` + `.grpc.blood` generator! We can feed official `Flight.proto` + `FlightSql.proto` directly into `bproto generate --grpc` (or vendor generated `.pb.blood`/`.grpc.blood` in `packages/bh_flight/gen/`).
- **`packages/bh_arrow` (from Phase 7):** Provides `Block <-> arrow.RecordBatch` conversion and Flight raw FlatBuffer `(data_header, data_body)` framing (no 8-byte `0xFFFFFFFF` IPC continuation prefix!).
- **`bh_exec.QueryRegistry` (from Phase 10):** Provides shared query tracking, streaming block execution, and cooperative cancellation.

---

## 4. Locked Scope Boundaries

### In Scope
- New Pure-Blood package `packages/bh_flight` (`deps: bh_arrow, bh_exec, bh_formats, bh_types, grpc [Blood], proto [Blood], http [Blood]`).
- `arrow.flight.protocol.FlightService` RPCs: `Handshake`, `GetFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, `DoAction`.
- Flight SQL commands: `CommandStatementQuery`, `TicketStatementQuery`, `CommandStatementUpdate`, `CommandStatementIngest`, `CommandPreparedStatementQuery`, `ActionCreatePreparedStatementRequest/Result`, `ActionClosePreparedStatementRequest`, `ActionCancelQueryRequest/Result`, `CancelFlightInfoRequest/Result`, `CommandGetCatalogs`, `CommandGetDbSchemas`, `CommandGetTables`, `CommandGetTableTypes`, `CommandGetSqlInfo`.
- Configurable gRPC envelope limit (e.g. 64 MiB max message) + chunked Arrow batch sizing (e.g. <= 2–4 MiB per `FlightData` frame so standard 4 MiB default gRPC clients never hit `RESOURCE_EXHAUSTED`!).
- `bloodhouse-server --flight-port 8815` wiring + Pure-Blood `FlightSqlClient` (also reused by Phase 12 `bloodhouse-client --flight`).

### Explicitly Out of Scope
- Flight SQL transactions (`ActionBeginTransaction` / `EndTransaction`) — MergeTree is non-transactional; return `UNIMPLEMENTED` cleanly.
- Distributed multi-node `FlightEndpoint.location` routing or parallel partitioned `DoGet` across cluster nodes.
- Flight SQL `CommandGetPrimaryKeys`, `CommandGetImportedKeys`, `CommandGetExportedKeys`, `CommandGetCrossReference` (foreign-key OLTP metadata — return empty Arrow tables with canonical schemas if an ADBC tool probes them, or `UNIMPLEMENTED`).
- Parameterized prepared statement bind values beyond basic schema/query handle execution (decide exact bind scope in Phase 11 deep dive — e.g. support simple `?` positional parameter binding if ADBC tests expect it!).
- Production TLS 1.3 cert automation (cleartext `h2c` default).

---

## 5. Deep-Dive Areas for the Phase 11 Detailed Planning Session

When kicking off the Phase 11 deep-dive planning session, inspect and lock down:
1. **`bproto` Codegen on `Flight.proto` & `FlightSql.proto`:** Test running `bproto generate --grpc` on the exact Arrow `Flight.proto` + `FlightSql.proto` schemas (handling `google.protobuf.Any` and `google.protobuf.DescriptorProto` / custom options cleanly) vs hand-authored minimal proto files with exact wire field numbers and `type.googleapis.com/arrow.flight.protocol.sql.*` `type_url` strings!
2. **Async Streaming Driver Over `pkg/grpc.ServerConnection`:** Design the exact non-blocking bridge between `std.tasks.PoolTasks` query workers and `ServerConnection.poll`: how `DoGet` leaves the call pending (`.None` / unfinished), pulls batches from a bounded channel on poll turns, respects HTTP/2 flow control & the 64-action / 8 MiB runtime queue cap, slices huge Arrow batches to `<= 2 MiB` frames (safe for default 4 MiB clients!), and cleanly cancels the worker on `rpc_do_get_close(Cancelled)`.
3. **Exact Arrow Schema Conventions for Flight SQL Metadata RPCs:** Lock down the exact required Arrow column names, types, and nullability mandated by the Flight SQL spec for `GetCatalogs` (`catalog_name: utf8`), `GetDbSchemas` (`catalog_name`, `db_schema_name`), `GetTables` (`catalog_name`, `db_schema_name`, `table_name`, `table_type`, optional `table_schema: binary`), `GetTableTypes` (`table_type: utf8`), and `GetSqlInfo` (`info_name: uint32`, `value: dense_union` — natively supported by Phase 7 Wave 7A's full-spec `packages/arrow`!).
4. **`FlightInfo.schema` & `SchemaResult.schema` Framing:** Verify empirically with `pyarrow.flight` & `adbc_driver_flightsql` whether `FlightInfo.schema` expects raw FlatBuffer `Message(Schema)` or IPC-framed `Schema` bytes (Arrow Flight spec uses IPC encapsulated `Schema` message in `FlightInfo.schema`, vs raw FlatBuffer in `FlightData.data_header`!).

---

## 6. Suggested Wave Structure & Final Release Gates

- **Wave 11A:** Flight & Flight SQL Protobuf layer (`packages/bh_flight/proto/`, `google.protobuf.Any`, Flight IPC framing over `bh_arrow` & `arrow.DenseUnion`) + wire codec unit tests.
- **Wave 11B:** Non-blocking `FlightService` gRPC server (`Handshake`, `GetFlightInfo`, `GetSchema`, `DoGet`, `DoPut`, `DoAction`, catalog metadata, prepared statements, cancel) + Pure-Blood `FlightSqlClient` + in-process gRPC integration tests.
- **Wave 11C:** `bloodhouse-server --flight-port 8815` wiring + cross-protocol HTTP/Flight tests + external `pyarrow.flight` / `adbc_driver_flightsql` verification suite (`oracle/phase11/test_flightsql_adbc.py`).

### Final Phase 11 Release Gates
| # | Gate | Target |
|---:|---|---|
| 1 | `blood check` & `blood lint packages apps` | `0` errors / `0` warnings |
| 2 | `blood test --all-reaching --format=compact` | 100% pass (including full Pure-Blood gRPC `FlightSqlClient` suite) |
| 3 | Local release builds (`bloodhouse-local`, `bloodhouse-server`) | Clean `--release --opt 3 --lto thin` |
| 4 | Live External ADBC / PyArrow Flight SQL Verification | 100% pass against `bloodhouse-server :8815`: `SELECT` all Phase 1–6 types, multi-batch `DoGet`, `DoPut` DDL/DML + bulk Arrow `CommandStatementIngest`, prepared statements, cancel, catalog discovery |
| 5 | Co-Hosted HTTP + Flight SQL Consistency | Data written via Flight `DoPut` visible immediately via HTTP `:8123` and vice versa; active Flight queries visible in `system.processes` and cancellable |
| 6 | Regression Guard (`0_stateless` v1/v2/v3, `fuzz_diff.py`, 1M ClickBench) | `0` regressions, `43/43` 1M ClickBench |
