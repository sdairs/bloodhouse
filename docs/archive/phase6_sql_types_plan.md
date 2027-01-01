# BloodHouse Phase 6 Plan — Core Data Types, Analytical SQL & Functions Parity

> **Scoping & High-Level Implementation Plan**
> **Repository:** `/home/al/bloodhouse` (base: `main` @ `1b3d1e8`, Phase 5 Complete — 100% Pure Blood `0.0.22`, 43/43 100M ClickBench on ClickHouse 27.1's exact 27 `ZSTD+T64+Sparse` parts, `12.57 s` In-Mem / `1.05×` GeoMean vs CH 27.1, `3.31 GiB` 3 GiB Spill Peak RSS)
> **Build Order:** **6B (Essential Data Types) → 6A (Core Analytical SQL) → 6C (Functions, Combinators & Parity Gate)**
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — fast local gates (~2 min) per wave + targeted bidirectional ClickHouse 27.1 tests; **1×** remote 100M `zstd_t64` regression check at phase end (skip `--pgo`, skip `lz4` rewrite, skip 100M fresh ingest).

---

## 1. Phase 6 North Star & Success Criteria

Phase 6 transforms BloodHouse from a **single-table ClickBench engine** into a **general-purpose, single-node ClickHouse-compatible analytical SQL engine** without sacrificing either of its core differentiators:

1. **Complete Everyday Type System + Full Bidirectional ClickHouse 27.1 Binary Interop:** All newly added scalar, composite (`Array`, `Tuple`, `Map`), and dictionary-encoded (`LowCardinality`) types round-trip bidirectionally on disk with stock ClickHouse 27.1 (`ATTACH PART` + `CHECK TABLE = 1` + exact `SELECT` parity in both directions).
2. **Real Multi-Table & Analytical SQL:** Parallel hash `JOIN`s, `WITH` (CTEs + scalar aliases), `UNION`, window functions (`OVER`), `LIMIT BY`, `ARRAY JOIN`, multi-database support (`CREATE DATABASE` / `USE`), and minimal honest query-level `SETTINGS`.
3. **Major ClickHouse `0_stateless` Parity Jump:** Grow the in-scope `0_stateless` parity gate (`in_scope_v3.txt`) from **215** tests (`v2`) to **500–1,000+** passing tests (`~800+` projected from empirical corpus analysis).
4. **Zero Performance / Spill Regression on 100M ClickBench:** Adding 14+ new types to `bh_types` must not regress existing specialized ClickBench hot paths in `bh_agg`/`bh_exec` (`43/43` exact pass, `≤ 3.5 GiB` 3 GiB spill Peak RSS).

---

## 2. Locked Scope Boundaries (In Scope vs. Explicitly Deferred)

### 2.1 Section 6B — Essential Data Types (Build First)

| Tier | In Scope | ClickHouse 27.1 Interop & Key Semantic Contracts |
|---|---|---|
| **Tier 1: Fixed-Width & Single-Stream Scalars** | `Bool`, `Date32`, `DateTime64(P, tz)`, `Decimal(P, S)` / `Decimal32(S)` / `Decimal64(S)` / `Decimal128(S)`, `Int128`, `UInt128`, `UUID`, `IPv4`, `IPv6`, `Enum8(...)`, `Enum16(...)`, `FixedString(N)` | Single `.bin` stream per column. Match exact ClickHouse wire formats: `Bool` = `UInt8` on disk (`true`/`false` text); `Date32` = `Int32` days since epoch (`1900-01-01..2299-12-31`); `DateTime64` = scaled `Int64` + IANA timezone handling (reuse Blood `pkg/time` + `/usr/share/zoneinfo`); `UUID` = two little-endian `u64` words (ClickHouse's exact word-swapped layout, not RFC 4122 BE); `IPv4` = `u32` host-order numeric, `IPv6` = 16-byte network-order; `Decimal*` = scaled `i32`/`i64`/`i128` (leverage Blood `pkg/uint` / `pkg/decimal` since Blood `0.0.22` has no native `i128`/`u128`); `Enum8`/`Enum16` = `i8`/`i16` + name-to-id map; `FixedString(N)` = fixed `N`-byte zero-padded stride. |
| **Tier 2: Multi-Stream Composites** | `Array(T)`, `Tuple(T1, ...)` (positional & named), `Map(K, V)` — including nested combinations (`Array(Nullable(T))`, `Array(Array(T))`, `Tuple(..., Array(T))`, `Map(String, Array(T))`) | Multi-stream Wide & Compact MergeTree serialization matching ClickHouse 27.1 `ISerialization` substreams: `.size0.bin` (`UInt64` cumulative offsets) for `Array`, per-element substreams for `Tuple`, and ClickHouse BASIC `Array(Tuple(K, V))` substreams (`.size0.bin`, `.keys.bin`, `.values.bin`) for `Map`. Support SQL literals (`[1, 2]`, `(1, 'a')`, `{'k': 1}`), indexing (`arr[1]`, `t.1`, `t.name`, `m['k']`), and text/CSV/JSONEachRow/RowBinary formatting. |
| **Tier 3: Dictionary Wrapper** | `LowCardinality(T)` (wrapping `String`, `FixedString(N)`, numeric/date scalars, and `Nullable(T)`) | Full ClickHouse 27.1 `SerializationLowCardinality` on-disk compatibility (`KeysSerializationVersion = SharedDictionariesWithAdditionalKeys`, `.dict.bin` + `.idx.bin` / Compact interleaved blocks, dynamic `UInt8`/`UInt16`/`UInt32` index widths, sentinel index `0` for `NULL`/default). Preserve dictionary encoding through scans and high-value ops (`GROUP BY`, `WHERE` equality/`IN`), with clean materialization fallback for generic expressions. |

### 2.2 Section 6A — Core Analytical SQL (Build Second)

| Feature | In Scope | Key Semantic Contracts |
|---|---|---|
| **`JOIN`** | `INNER`, `LEFT [OUTER]`, `RIGHT [OUTER]`, `FULL [OUTER]`, `CROSS` (incl. comma-join), `LEFT/RIGHT SEMI`, `LEFT/RIGHT ANTI`; `ALL` (default) & `ANY` strictness; `ON` equi-join keys (+ residual non-equi filter predicates) and `USING (col, ...)`; multi-way joins; subquery/CTE inputs; parallel in-memory partitioned hash join. | Match ClickHouse's default `join_use_nulls = 0` (unmatched outer columns receive type defaults like `0`/`''`, unless already `Nullable`) AND support `join_use_nulls = 1` (wrapping non-nullable unmatched outputs in `Nullable`). `USING` coalesces join keys into a single output column. |
| **`WITH` (CTEs & Scalar Aliases)** | Standard named subquery CTEs (`WITH cte AS (SELECT ...)`) AND ClickHouse scalar expression aliases (`WITH expr AS alias SELECT ...`), including multiple comma-separated bindings and CTE chaining. | ClickHouse scalar `WITH` binds aliases across `SELECT`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY` (lexical/DAG expansion). Non-recursive only. |
| **`UNION`** | `UNION ALL` and `UNION DISTINCT` across 2+ `SELECT` branches with ClickHouse supertype coercion across branch schemas. | Match ClickHouse column-position alignment and supertype resolution (`Int32` + `Int64` → `Int64`, `T` + `Nullable(T)` → `Nullable(T)`, etc.). |
| **Window Functions** | `OVER ([PARTITION BY ...] [ORDER BY ...] [ROWS \| RANGE frame])`, named `WINDOW w AS (...)`; ranking (`row_number`, `rank`, `dense_rank`, `ntile`), navigation (`lagInFrame`, `leadInFrame`, plus `lag`/`lead` aliases, `first_value`, `last_value`, `nth_value`), and frame aggregates (`count`, `sum`, `avg`, `min`, `max`). | Respect SQL/ClickHouse default framing: with `ORDER BY`, default frame is `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` (peer-group aware); without `ORDER BY`, default is entire partition (`ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`). |
| **`LIMIT BY`** | `LIMIT n [OFFSET m] BY expr1, expr2, ...` | Applied after `ORDER BY` and before final `LIMIT`/`OFFSET`, matching ClickHouse's exact evaluation order. |
| **`ARRAY JOIN`** | `[INNER] ARRAY JOIN` and `LEFT ARRAY JOIN` on one or more parallel `Array` (or `Map`) columns with optional aliases. | Parallel arrays of matching row lengths expand in lockstep; `LEFT ARRAY JOIN` emits one default/`NULL` row for empty arrays. |
| **Multi-Database** | `CREATE DATABASE [IF NOT EXISTS] db`, `DROP DATABASE [IF EXISTS] db`, `SHOW DATABASES`, `USE db`, `system.databases`, `currentDatabase()`. | Builds directly on `bh_catalog`'s existing `metadata/<db>/<table>.sql` layout and `data/<db>/<table>/` paths. |
| **Minimal Honest `SETTINGS`** | Trailing query-level `SETTINGS k1 = v1, k2 = v2` for settings BloodHouse actually implements: `join_use_nulls`, `max_threads`, `max_bytes_before_external_group_by`, `union_default_mode`. | **Honesty invariant:** Reject unknown/unimplemented settings cleanly rather than silently ignoring them, so parity tests never pass under false assumptions. |

### 2.3 Section 6C — Everyday Functions, Combinators & Parity Gate (Build Third)

| Category | In Scope |
|---|---|
| **Aggregates & Combinators** | General `-If` combinator across all aggregates (`countIf`, `sumIf`, `avgIf`, `minIf`, `maxIf`, `uniqExactIf`, `anyIf`, `anyLastIf`, `argMinIf`, `argMaxIf`, `groupArrayIf`), `argMin`/`argMax`, `quantile`/`quantiles`/`quantileExact` (`quantileExactInclusive`/`Exclusive`), `groupArray`/`groupUniqArray`. |
| **Time & Intervals** | `INTERVAL n SECOND\|MINUTE\|HOUR\|DAY\|WEEK\|MONTH\|QUARTER\|YEAR` + `toInterval*`, `dateAdd`/`dateSub`/`dateDiff`, `addDays`/`addHours`/`addMinutes`/`addSeconds`/`addWeeks`/`addMonths`/`addYears` (+ `subtract*`), `now()`, `today()`, `toTimeZone`. |
| **JSON Extraction** | `JSONExtract`, `JSONExtractInt`, `JSONExtractUInt`, `JSONExtractFloat`, `JSONExtractBool`, `JSONExtractString`, `JSONExtractRaw`, `JSONExtractKeysAndValues`, `JSONHas`, `JSONLength`, `JSONType` (built on Blood's `std.json.Cursor`). |
| **Composite Functions (Non-Lambda)** | **Array:** `arrayElement` (`[i]`), `has`, `hasAll`, `hasAny`, `indexOf`, `arrayConcat`, `arraySlice`, `arrayPushBack`/`Front`, `arrayPopBack`/`Front`, `arrayReverse`, `arraySort`, `arrayDistinct`, `arrayFlatten`, `arrayUniq`, `arrayResize`, `arrayZip`, `arrayStringConcat`, `arrayEnumerate`, `range`, `emptyArray*`.<br>**Tuple:** `tuple`, `tupleElement` (`.N` / `.name`), `untuple`.<br>**Map:** `map`, `mapKeys`, `mapValues`, `mapContains`, `mapFromArrays`. |
| **High-Leverage Utilities & Type Constructors** | `toTypeName`, `materialize`, `hex`/`unhex`, `round`/`floor`/`ceil`, `currentDatabase`, plus type constructors/casts (`toBool`, `toDate32`, `toDateTime64`, `toDecimal32/64/128`, `toInt128`/`toUInt128`, `toUUID`, `toIPv4`/`toIPv6`, `toFixedString`, `toLowCardinality`, `CAST(x AS T)` for all Phase 6 types). |
| **Parity Gate** | Expanded `oracle/classify_stateless.py --v3` → `oracle/in_scope_v3.txt` targeting **500–1,000+** passing ClickHouse `0_stateless` tests, expanded `oracle/fuzz_diff.py` covering new types/joins/windows/functions, and full bidirectional `ATTACH PART` + `CHECK TABLE = 1` test suite. |

### 2.4 Explicitly Out of Scope for Phase 6 (Recorded in `ROADMAP.md` Deferred Backlog)
- Higher-order array lambdas (`->`, `arrayMap`, `arrayFilter`, `arrayExists`, `arrayAll`, `arrayReduce`, etc.)
- `QUALIFY`, `CREATE TABLE ... AS SELECT`, `INTERSECT` / `EXCEPT`, `WITH ROLLUP` / `CUBE` / `GROUPING SETS`, `WITH TOTALS`, `WITH RECURSIVE`
- `ASOF JOIN`, `PASTE JOIN`, disk-spilling hash join (Phase 8)
- `GROUPS` window frames, `EXCLUDE`, `RESPECT/IGNORE NULLS`
- Broad ClickHouse `SETTINGS` surface beyond the minimal implemented set (`join_use_nulls`, `max_threads`, `max_bytes_before_external_group_by`, `union_default_mode`)
- Ultra-wide / semi-structured types: `Int256`/`UInt256`, `Decimal256`, `Float16`/`BFloat16`, `JSON`, `Variant`, `Dynamic`, `Nested`, `AggregateFunction`/`SimpleAggregateFunction`, `Geo`/`Point`/`Ring`
- `-State`/`-Merge`/`-Array`/`-ForEach` aggregate combinators, `uniq` HLL exact-sketch parity, `topK`, `stddev*`
- Views / Materialized Views, specialized MergeTree engines (`Replacing`/`Summing`/`Aggregating`), `ALTER TABLE` schema evolution & mutations
- New wire formats/transports (Arrow IPC, Parquet write, Vortex, ClickHouse `Native`, ADBC/Flight SQL — Phase 7)

---

## 3. Architectural Guardrails & Design Notes

1. **Protect ClickBench Hot Paths:** `bh_types` has ~220+ match sites across 9 packages (`bh_agg`, `bh_funcs`, `bh_exec`, `bh_mergetree`, `bh_part_format`, `bh_formats`, `bh_parquet`, `bh_catalog`, `bh_types`). Keep existing primitive specialization paths in `bh_agg` and `bh_exec` untouched; route new types through generic column/key/state paths so 100M ClickBench latency and 3 GiB spill RSS do not regress.
2. **100% Pure Blood (`0.0.22`), Zero C FFI:** Reuse Blood's first-party packages (`pkg/uint`, `pkg/decimal`, `pkg/time`, `std.json.Cursor`) where helpful rather than hand-rolling math/TZ/JSON parsers.
3. **ClickHouse 27.1 Source of Truth:** Verify every on-disk binary layout (`SerializationLowCardinality.cpp`, `SerializationArray.cpp`, `SerializationTuple.cpp`, `SerializationMap.cpp`, `SerializationUUID.cpp`, `SerializationDecimal.cpp`, `SerializationDateTime64.cpp`, etc.) against `/home/al/ClickHouse/src/DataTypes/Serializations/` and test bidirectionally against `oracle/bin/clickhouse` (`27.1.1.1793`).
4. **Swarm Sizing (`oc-worker`):** Keep every worker brief scoped to **20–35 turns** with strictly disjoint file ownership. Split large waves cleanly (e.g., types/formats vs MergeTree I/O vs exec/funcs) so workers don't time out on monolithic changes.

---

## 4. High-Level Wave Structure

| Wave | Focus | Primary Packages Touched | Wave Checkpoint Gate (Local ~2 min) |
|---|---|---|---|
| **Wave 6.1** | **Tier-1 Scalar Types (`6B-1`):** `Bool`, `Date32`, `DateTime64` (+ TZ), `Decimal32/64/128`, `Int128`/`UInt128`, `UUID`, `IPv4`/`IPv6`, `Enum8`/`Enum16`, `FixedString(N)` | `bh_types`, `bh_formats`, `bh_part_format`, `bh_mergetree`, `bh_funcs`, `bh_agg`, `bh_exec` | `blood check`, `blood test`, `blood lint`, 1M ClickBench (`43/43`), bidirectional CH 27.1 `ATTACH PART` + `CHECK TABLE = 1` for all Tier-1 types (Compact & Wide). |
| **Wave 6.2** | **Composites & `LowCardinality` (`6B-2`):** `Array(T)`, `Tuple(...)`, `Map(K, V)` multi-stream substreams + `LowCardinality(T)` dictionary storage & execution | `bh_types`, `bh_ast` (literals/indexing), `bh_formats`, `bh_part_format`, `bh_mergetree`, `bh_funcs`, `bh_agg`, `bh_exec` | Local gates + bidirectional CH 27.1 `ATTACH PART` + `CHECK TABLE = 1` for `Array`, nested `Array(Nullable(T))`/`Array(Array(T))`, `Tuple`, `Map`, and `LowCardinality` (Compact & Wide). |
| **Wave 6.3** | **Core Relational SQL (`6A-1`):** Multi-DB (`CREATE/DROP/SHOW DATABASE`, `USE`), `WITH` (CTEs + scalar aliases), `UNION ALL`/`DISTINCT`, minimal `SETTINGS`, Parallel Hash `JOIN` (`INNER`/`LEFT`/`RIGHT`/`FULL`/`CROSS`/`SEMI`/`ANTI`, `ANY`/`ALL`, `ON`/`USING`, `join_use_nulls`) | `bh_ast`, `bh_catalog`, `bh_exec`, `bh_engine` | Local gates + comprehensive differential `JOIN`/`WITH`/`UNION`/multi-DB parity suite vs `oracle/bin/clickhouse`. |
| **Wave 6.4** | **Analytical Operators (`6A-2`):** Window functions (`OVER`, `WINDOW`, `ROWS`/`RANGE` frames, ranking/nav/aggregates), `LIMIT BY`, `[LEFT] ARRAY JOIN` | `bh_ast`, `bh_exec`, `bh_funcs`, `bh_agg` | Local gates + differential window/`LIMIT BY`/`ARRAY JOIN` parity suite vs `oracle/bin/clickhouse`. |
| **Wave 6.5** | **Functions, Combinators & Release Gate (`6C`):** General `-If` combinators, `argMin`/`argMax`, `quantile*`, `groupArray*`, `INTERVAL`/`dateAdd`/`dateDiff`, `JSONExtract*`, non-lambda `Array`/`Tuple`/`Map` & helper functions + `in_scope_v3.txt` & fuzzer | `bh_agg`, `bh_funcs`, `bh_ast`, `bh_exec`, `oracle/` | Full local gates + **`in_scope_v3.txt` (`500–1,000+` passing `0_stateless` tests)** + expanded `fuzz_diff.py` + **1× remote 100M `zstd_t64` regression check** (`bench_identical_parts.sh --codec zstd_t64 --mode both --runs 1` or `3`, cached CH baseline; verify `43/43` exact pass, no latency/RSS regression). |

---

## 5. Final Phase 6 Release Gates

| # | Gate | Target |
|---:|---|---|
| 1 | `blood check` & `blood lint packages apps` | Clean (`0` errors / `0` lint findings) |
| 2 | `blood test --all-reaching --format=compact` | 100% pass |
| 3 | Local release builds (`bloodhouse-local` & `bloodhouse-server`) | Clean build (`--release --opt 3 --lto thin`) |
| 4 | Bidirectional ClickHouse 27.1 Layer-1 Interop | `CHECK TABLE = 1` + exact `SELECT` parity in both directions across all Tier 1, Tier 2 (`Array`/`Tuple`/`Map`), and Tier 3 (`LowCardinality`) types (Compact & Wide) |
| 5 | ClickHouse `0_stateless` (`v1`, `v2`, and new **`v3`**) | Zero regressions on `v1`/`v2`; **500–1,000+** passing on `v3` |
| 6 | Differential SQL fuzzer (`fuzz_diff.py`) + ClickBench mutants (`200/200`) | `0` regressions; expanded fuzz coverage for Phase 6 types/SQL/functions |
| 7 | 1M ClickBench (`43/43`) + **1× Remote 100M `zstd_t64` Regression Check** | `43/43` exact pass, `≤ 3.5 GiB` 3 GiB Spill Peak RSS, no regression vs Phase 5 baseline (`12.57 s` In-Mem / `3.31 GiB` Spill) |
