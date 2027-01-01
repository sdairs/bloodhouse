# BloodHouse — Agent Instructions

BloodHouse is a pure-Blood ClickHouse-compatible OLAP database engine that checks parity against the active ClickHouse oracle, whether latest upstream master or a pinned local build.

## Environment (`rust-worker` Local + Optional `clickbench-ec2` Remote)

Day-to-day development runs **directly on `rust-worker`** (Ubuntu 26.04 aarch64, 18 cores, 47 GiB RAM, 1.2 TB disk) — all builds, unit tests, oracle parity tests, and quick ARM64 100M checks run locally on this machine.

For **ClickBench-faithful performance validation and x86-64 profiling** (real `gp2` EBS cold/hot runs, persistent `bloodhouse-server` HTTP + 10-connection concurrency, native x86-64 `perf`/`strace`), use the dedicated remote **`c6a.4xlarge` EC2 benchmark host** (`ssh clickbench-ec2`; see personal skill `~/.cursor/skills/clickbench-ec2/SKILL.md` for access, wake-up, and shutdown instructions).

- **Blood toolchain:** `blood` (`0.0.30`) is on `PATH` at `~/.blood/bin/blood`.
- **ClickHouse oracle:** `oracle/bin/clickhouse` for the parity harness and `~/data/clickbench/bin/clickhouse` for benchmark scripts. The active binary may be a pinned build (such as `27.1.1.1793` on `rust-worker`) or latest upstream master.
- **ClickHouse `0_stateless` suite:** Use `~/ClickHouse/tests/queries/0_stateless` or another checkout that matches the active oracle.
- **Shared 100M ClickBench assets (`~/data/clickbench/`):** **Strictly read-only.** Never modify `ch_100m_db/` or `bh_100m_db/`. Scratch DBs go under `~/builds/bloodhouse/<name>` via `cp -a --reflink=auto` (handled automatically by the bench scripts).
- **Skills:** Read `.agents/skills/bloodhouse-dev/SKILL.md` for the full verification/benchmarking playbook, `~/.cursor/skills/clickbench-ec2/SKILL.md` for the EC2 benchmark host, and `~/.cursor/skills/blood/SKILL.md` for Blood `0.0.30` language/stdlib/CLI guidance.

## Git Conventions

- **Author identity:** `BloodHouse Swarm <bloodhouse@local>` (configured in `.git/config` and `~/.gitconfig`). Keep commits under this identity.
- **Commit style:** Conventional commits (`feat(exec): ...`, `fix(types): ...`, `perf(mergetree): ...`, `chore(...): ...`).

## Core Engineering Policies

1. **Honest Regression & Parity Policy:**
   - Zero regressions means zero regressions on tests that genuinely passed on real implemented capability.
   - Never fake passes or silently drop unsupported SQL clauses — return an explicit ClickHouse `Code: 48 (NOT_IMPLEMENTED)` error instead.
   - If an honesty fix exposes previously misclassified tests in `oracle/in_scope_v*.txt`, update `oracle/classify_stateless.py` and re-baseline transparently in the same change.
2. **PGO Policy (Parked):**
   - Always build and benchmark standard `--release --opt 3 --lto thin`. Do **not** use `--pgo` or `scripts/build_pgo.sh` during feature or performance phases.
3. **ClickHouse Oracle Cache Policy:**
   - `oracle/clickbench/bench_identical_parts.sh` and `bench_ingest_merge.sh` auto-detect local execution on `rust-worker` (pass `--local` on other local hosts). Missing, unversioned, or mismatched timing baselines in `~/data/clickbench/baselines/` trigger a live run; `--skip-ch` warns and marks stale baselines instead. Use `--refresh-ch` to force a refresh after dataset, part set, or hardware changes.
   - Saved ClickBench answers also record the ClickHouse version. The CLI falls back to live answers when the cache is stale; HTTP parity flags stale answers in its report. See `oracle/README.md` for rebuilding an answer cache.

## Common Commands

```bash
# Fast inner loop
blood test packages/<pkg> -k <filter> --format=compact

# Full workspace check, lint, and tests
blood check && blood lint packages apps
blood test --all-reaching --format=compact

# Release builds (local + server)
blood build apps/bloodhouse_local --release --opt 3 --lto thin -o dist/bloodhouse-local
blood build apps/bloodhouse_server --release --opt 3 --lto thin -o dist/bloodhouse-server

# 1M ClickBench Parquet parity (43/43)
python3 oracle/clickbench/run_clickbench.py --scale 1m --format parquet --sut dist/bloodhouse-local

# ClickHouse 0_stateless parity (v1 & v2)
python3 oracle/run_stateless.py --sut dist/bloodhouse-local --tests-dir ~/ClickHouse/tests/queries/0_stateless --subset oracle/in_scope_v1.txt
python3 oracle/run_stateless.py --sut dist/bloodhouse-local --tests-dir ~/ClickHouse/tests/queries/0_stateless --subset oracle/in_scope_v2.txt

# HTTP :8123 parity
python3 oracle/http/test_http_phase11.py

# 100M ClickBench zstd_t64 gate (auto-local on rust-worker, ~1.5-2 min)
bash oracle/clickbench/bench_identical_parts.sh \
  --remote-dir ~/builds/bloodhouse/<name> \
  --codec zstd_t64 --mode gate --runs 1 --reuse-db
```
