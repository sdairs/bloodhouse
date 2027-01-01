# BloodHouse Oracle Harness

This directory holds the verification harness for the active ClickHouse oracle (`clickhouse local`), whether latest upstream master or a pinned local build such as `27.1.1.1793`. Use a `0_stateless` checkout that matches the oracle.

- `fetch_clickhouse.sh`: Downloads the current prebuilt master binary into `oracle/bin/clickhouse` (gitignored) if an executable is not already present.
- `gen_fixtures.sh`: Generates real ClickHouse `MergeTree` Compact parts and exact `CityHash64` / `CityHash128` / `CityHash128WithSeed` / `HashingWriteBuffer` / ClickHouse non-reference `SipHash128` golden test vectors under `oracle/fixtures/`.
- `classify_stateless.py` (Wave 1): Classifies `/home/al/ClickHouse/tests/queries/0_stateless` into `in_scope_v1.txt` vs skipped reasons.
- `run_stateless.py`: Runs a list such as `--subset oracle/in_scope_v1.txt` against `bloodhouse-local` and writes `oracle/compat_score.json`. Pass `--tests-dir ~/ClickHouse/tests/queries/0_stateless` to use the matching suite.
- `fuzz_diff.py` (Wave 1): Differential SQL fuzzer + delta shrinker against `clickhouse local`.

## ClickBench Oracle Caches

Timing baselines record `oracle_version` and are automatically rerun when missing, unversioned, or made by a different ClickHouse version. With `--skip-ch`, stale baselines are warned about and marked in the summary instead. Use `--refresh-ch` to force a refresh if the dataset, parts, or benchmark hardware changed.

Saved answers consist of `qNN.tsv` files and `oracle_<scale>_summary.json`. If `oracle_version` is absent, the harness checks for a version in the legacy `oracle` banner. The CLI reports the cached and current versions and uses live ClickHouse answers if the cache version is missing or mismatched. The HTTP benchmark keeps using the saved answers and flags a stale cache in stderr and JSON; pass `--oracle-bin` to enable the version comparison. To rebuild a complete cache, write it to a new directory and point `--oracle-cache-dir` at it (or replace the old cache after the command succeeds):

```bash
python3 oracle/clickbench/run_clickbench.py --scale 100m --format parquet \
  --data-dir ~/data/clickbench/hits_100m_parquet --oracle-only \
  --write-oracle-cache ~/builds/oracle_100m_ref_new
```

If available, pass `--oracle-state-dir` pointing at an existing scratch ClickHouse DB with the same dataset to avoid re-ingesting.

## Stored Fixture Provenance (ClickHouse 27.1.1.1793)

- Default Compact mark file extension: `.cmrk4` (`write_marks_for_substreams_in_compact_parts = 1`, `compress_marks = 1`). Also generated with `.cmrk3` (`write_marks_for_substreams_in_compact_parts = 0`).
- `checksums.txt` v4: `"checksums format version: 4\n"` followed by a ZSTD-compressed block (method byte `0x90`, 25-byte ClickHouse compressed block header).
- `HashingWriteBuffer` uses `CityHash_v1_0_2::CityHash128WithSeed(chunk, 2048, state)` starting from `(0, 0)`.
- `SipHash128` in ClickHouse is the non-reference 128-bit variant (`is_reference_128 = false`, final `v2 ^= 0xff`).
