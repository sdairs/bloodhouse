# Milestone — Schema Lifecycle, Row Mutations & Interactive UX

> High-level scope stub for a planning swarm. Defines **what gaps we are closing** and **what belongs in this area** — intentionally omits ordering, phasing, and implementation design.

---

## Focus

Close the core operational, table-lifecycle, and developer-ergonomics gaps so users can evolve table schemas without rewriting data, delete/update rows safely on a single node, and interact with BloodHouse comfortably from the terminal — while establishing sound cache and fast-path invalidation guarantees for mutable storage.

---

## Gaps We Are Closing

- **Schema Evolution (`ALTER TABLE`) & Column Expressions**
  - Metadata-instant `ALTER TABLE` column operations (`ADD COLUMN`, `DROP COLUMN`, `MODIFY COLUMN`, `RENAME COLUMN`, `CLEAR COLUMN [IN PARTITION ...]`, `COMMENT COLUMN`) with atomic catalog persistence and key-column safety checks.
  - Lazy read-time reconciliation across mixed old/new parts (filling missing columns and coercing modified types without rewriting existing parts) and natural schema normalization during background merges.
  - Full column expression semantics: `DEFAULT`, `MATERIALIZED`, `ALIAS`, and `EPHEMERAL`, surfaced accurately in `SHOW CREATE TABLE`, `DESCRIBE TABLE`, and `system.columns`.
  - Separate `PRIMARY KEY` from `ORDER BY` (prefix-validated shorter primary index) and persisted table engine arguments in catalog metadata.

- **Single-Node Row Mutations (`DELETE` & `UPDATE`)**
  - Crash-safe lightweight `DELETE FROM ... WHERE ...` (delete masks without full-part rewrites) and patch-part lightweight `UPDATE ... SET ... WHERE ...` overlaid lazily at read time and compacted on merge.
  - Virtual system columns (`_part`, `_block_number`, `_block_offset`, `_row_exists`) with zero overhead on unmodified parts.
  - `system.mutations` observability and concurrency safety across concurrent reads, inserts, mutations, and merges.

- **Storage Cache & Fast-Path Invalidation Contract**
  - Sound invalidation and eligibility rules across all caches and metadata shortcuts (part cache, uncompressed block cache, query condition cache, per-part stats sidecars, sparse default counters, Top-K scan gates, and bounded live-FD pools) whenever schemas evolve or parts are mutated.

- **Interactive CLI / REPL & Terminal UX**
  - Human-friendly output formatting (`PrettyCompact` and related readable table formats) with proper UTF-8 width handling and terminal clamping.
  - Interactive REPL in `bloodhouse-local` (raw-mode line editing, persistent history + search, multi-line `;` continuation, tab completion, meta-commands, non-destructive `Ctrl-C` live query cancellation) without affecting scripted/piped CLI usage.
  - Dedicated `bloodhouse-client` connecting to `bloodhouse-server` over HTTP `:8123` (`FORMAT Native`) with local TTY formatting, streaming stdin inserts, and live query cancellation.

---

## Boundaries / Out of Scope

- ClickHouse-specific specialized MergeTree engines (`ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`), trigger-on-insert `MATERIALIZED VIEW`s, automated `TTL` retention, and secondary data-skipping indices (archived in `docs/archive/` for later consideration).
- Distributed / `Replicated*` / Keeper / `ON CLUSTER` clusters, legacy TCP `:9000` protocol, and full-screen TUI dashboards.
