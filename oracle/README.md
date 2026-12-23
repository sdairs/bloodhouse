# BloodHouse Oracle Harness

This directory holds the verification harness against stock ClickHouse (`clickhouse local`).

- `fetch_clickhouse.sh`: Downloads the prebuilt static ClickHouse binary into `oracle/bin/clickhouse` (gitignored).
- `gen_fixtures.sh`: Generates real ClickHouse `MergeTree` Compact parts and exact `CityHash64` / `CityHash128` / `CityHash128WithSeed` / `HashingWriteBuffer` / ClickHouse non-reference `SipHash128` golden test vectors under `oracle/fixtures/`.
- `classify_stateless.py` (Wave 1): Classifies `/home/al/ClickHouse/tests/queries/0_stateless` into `in_scope_v1.txt` vs skipped reasons.
- `run_stateless.py` (Wave 1): Runs `in_scope_v1.txt` against `bloodhouse-local` and writes `oracle/compat_score.json`.
- `fuzz_diff.py` (Wave 1): Differential SQL fuzzer + delta shrinker against `clickhouse local`.

## Fixture Ground Truth (ClickHouse 27.1.1.1793)

- Default Compact mark file extension: `.cmrk4` (`write_marks_for_substreams_in_compact_parts = 1`, `compress_marks = 1`). Also generated with `.cmrk3` (`write_marks_for_substreams_in_compact_parts = 0`).
- `checksums.txt` v4: `"checksums format version: 4\n"` followed by a ZSTD-compressed block (method byte `0x90`, 25-byte ClickHouse compressed block header).
- `HashingWriteBuffer` uses `CityHash_v1_0_2::CityHash128WithSeed(chunk, 2048, state)` starting from `(0, 0)`.
- `SipHash128` in ClickHouse is the non-reference 128-bit variant (`is_reference_128 = false`, final `v2 ^= 0xff`).
