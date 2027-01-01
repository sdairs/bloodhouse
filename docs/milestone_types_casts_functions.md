# Milestone — Data Types, Casts, Encodings & Analytical Functions

> High-level scope stub for a planning swarm. Defines **what gaps we are closing** and **what belongs in this area** — intentionally omits ordering, phasing, and implementation design.

---

## Focus

Make BloodHouse's type system, casting/coercion rules, column encodings, and everyday scalar/aggregate function surface consistent, bug-free, and complete enough for general analytical SQL across MergeTree, Parquet, Arrow, and wire formats.

---

## Gaps We Are Closing

- **Type-System Correctness, Coercions & I/O Round-Trips**
  - Unify diverging supertype / type-promotion rules so mixed numeric, decimal, boolean, temporal, and string expressions resolve consistently everywhere.
  - Fix existing numeric and precision edge cases (such as high-scale `Decimal128` aggregation, `Decimal128` intermediate overflow, and float-to-decimal coercion).
  - Tighten Parquet and Arrow type round-trip fidelity across temporal, wide-integer, enum, IP, and dictionary types, and clean up `Interval` / `Nothing` I/O boundaries.

- **Missing Data Types & Safe Casting**
  - `DateTime(tz)` timezone metadata (preserving timezones rather than discarding them at parse time), `Time` / `Time64`, `Int256` / `UInt256` / `Decimal256`, and `BFloat16`.
  - Safe casting: SQL `TRY_CAST`, `accurateCast*`, full `to<Type>OrNull` / `to<Type>OrZero` coverage (`Date`, `Date32`, `DateTime`, `UUID`, `IPv4`/`IPv6`, `Bool`), and string-to-composite (`Array`/`Tuple`/`Map`) casting.
  - Modern semi-structured columnar types (`JSON`, `Variant`, `Dynamic`) with subcolumn access and pruning.

- **Column Encodings**
  - First-class `ColumnConst` propagation across execution so scalar constants do not materialize dense per-chunk copies.
  - Dictionary-native `LowCardinality` execution across predicates, scalar functions, `GROUP BY`, `ORDER BY`, and `JOIN` (matching existing encoding safety across all operators and fuzzers).

- **Everyday Statistical & Analytical Aggregates**
  - Statistical aggregates: `stddev_pop`/`stddev_samp`, `var_pop`/`var_samp`, `corr`, `covar_pop`/`covar_samp`.
  - Boolean and bitwise aggregates: `bool_and`/`bool_or`, `bit_and`/`bit_or`/`bit_xor`.
  - Approximate and frequency aggregates: `approx_count_distinct` (`uniq` HLL / `uniqCombined`), `topK`, `mode`.
  - Standard SQL aggregate names and aliases: `STRING_AGG`/`GROUP_CONCAT`, `ARRAY_AGG`, `MEDIAN`, `ANY_VALUE`, `PERCENTILE_CONT`/`PERCENTILE_DISC`.

- **Everyday Scalar Functions & Higher-Order Array Lambdas**
  - String & pattern helpers: literal `replaceAll`/`replaceOne`, `splitByChar`/`splitByString`/`SPLIT_PART`, `ILIKE` in expressions, `LPAD`/`RPAD`, `INITCAP`, `CONCAT_WS`, custom-character `TRIM`, and UTF-8 case/substring helpers.
  - Math, bitwise & encoding: `GREATEST`/`LEAST`, trigonometry, `log2`/`log10`/`sign`/`trunc`/`isNaN`/`isFinite`, bitwise shifts and infix operators, `base64*`, `MD5`/`SHA256`, and `generateUUIDv4`.
  - Date/time formatting & parsing: `formatDateTime`/`TO_CHAR`, `parseDateTimeBestEffort`/`STRPTIME`/`TO_DATE`, `EXTRACT` completeness (`EPOCH`, `ISODOW`, `WEEK`, sub-second), and common calendar helpers.
  - Higher-order lambda syntax (`->`) and vectorized array functions (`arrayMap`, `arrayFilter`, `arrayExists`, `arrayAll`, `arrayFirst`, `arrayCount`, `arrayReduce`, `arraySort`).

---

## Boundaries / Out of Scope

- ClickHouse's long tail of niche geo, ML, and HTML scalar functions.
- Deprecated `Object('json')` and legacy non-analytical wire/file formats.
- ClickHouse-specific `AggregateFunction` `-State`/`-Merge` storage types and MergeTree engines (archived for later).
