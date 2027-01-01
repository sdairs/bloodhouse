---
name: bloodhouse-dev
description: >-
  BloodHouse engineering, verification, and benchmarking decision guide. Use when
  working on `~/bloodhouse` on `rust-worker` — planning waves, choosing which
  unit, parity, or 100M tests/benchmarks to run, or evaluating performance and
  parity with the active ClickHouse oracle without wasted work.
---

# BloodHouse Development & Verification Playbook

## Core Principle: Spend Effort Where It Teaches Something New

Scripts handle deterministic mechanics; **you** decide which checks actually buy signal for the change in front of you. Never run an expensive suite purely out of ritual if nothing it tests could have changed — and never skip a check that actually guards the subsystem you touched.

Development runs **directly on `rust-worker`** (18 cores / 47 GiB RAM / 1.2 TB disk) for the fast inner loop (builds, unit tests, parity, quick ARM64 100M checks). For **true ClickBench validation** (persistent `bloodhouse-server` HTTP with default flags, BloodHouse-ingested parts, cold `drop_caches` on `gp2` EBS, 10-connection concurrent QPS, and native x86-64 `perf`/`strace` profiling), use the dedicated **`clickbench-ec2`** host (`~/.cursor/skills/clickbench-ec2/SKILL.md`). Do **not** rely solely on local `bench_identical_parts.sh` (`bloodhouse-local` vs fresh-process `clickhouse local` on local NVMe) to predict remote ClickBench numbers.

## Honest Regression & Parity Policy (Read Before Any Parity Gate)

- **Zero regressions means zero regressions on tests that genuinely passed on real implemented capability.**
- **We never lie about capability or keep fake passes alive.** If tightening parser/analyzer/executor honesty exposes a previously "passing" test that only passed because BloodHouse silently dropped a clause (e.g., `INDEX`, `DEFAULT`, `ALIAS`, `PROJECTION`, `TTL`, `GLOBAL`, `LIMIT AFTER/UNTIL`) or faked a plan, turning that fake pass into an explicit ClickHouse `Code: 48 (NOT_IMPLEMENTED)` error is an **honesty fix, NOT a regression**.
- **Update historical baselines honestly:** Whenever an honesty fix reveals misclassified tests in `oracle/in_scope_v*.txt` (or Permanent Non-Goals like `Form`/`PCAP`/`Npy`/`Log`), update `oracle/classify_stateless.py` and re-baseline the affected `in_scope` files transparently in the same phase so numbers always reflect truthful progress — never add temporary hacks or silent-skip allowlists to protect inflated legacy counts.

---

## 1. Verification Costs on `rust-worker` (Know the Real Numbers)

| Check / Tool | Typical Time | What It Proves |
|---|---:|---|
| `blood test packages/<pkg> -k <filter>` | 3–10 s | Fast inner-loop unit feedback |
| `blood check && blood lint packages apps` | ~10–15 s | Workspace type-safety & lint cleanliness |
| `blood test --all-reaching --format=compact` | ~25–35 s | Full 1,540+ unit/integration suite |
| `blood build --release --opt 3 --lto thin` (local + server) | ~40–55 s | Release binaries (`dist/`) |
| 1M ClickBench (`run_clickbench.py --scale 1m --format parquet`) | ~15–20 s | 43/43 query parity against the active ClickHouse oracle |
| `run_stateless.py` (v1 + v2) | ~10–12 s | ClickHouse `0_stateless` SQL parity |
| `fuzz_diff.py --seeds 1000` + `fuzz_clickbench_mutants.py --count 200` | ~50–60 s | Differential SQL & anti-cheating mutant parity |
| Targeted 100M probe (`--queries 33,34 --runs 1 --skip-build --reuse-db`) | ~5–10 s | Fast 100M latency / RSS spot-check |
| 100M Identical-Parts Gate (`bench_identical_parts.sh --codec zstd_t64`) | ~1.5–2 min | 43/43 100M In-Mem parity + 13-query 3 GiB Spill sentinel/RSS check (default `--mode gate`, matching cached ClickHouse baseline) |
| 100M Fresh Ingest & Merge (`bench_ingest_merge.sh --scale 100m`) | ~11–12 min | 100 Parquet files -> MergeTree compaction & peak RSS |

**All fast gates combined take ~2 minutes.** Run them freely. The expensive checks are multi-codec 100M runs and 100M fresh ingest — be deliberate about *when* those add value.

> **PGO Policy (Parked):** Do **not** develop, maintain, run, or benchmark `--pgo` or `scripts/build_pgo.sh` during feature or performance phases. Small synthetic PGO training regressed 100M ClickBench (`12.54 s → 13.59 s`) due to unprofiled hot paths. Always build and benchmark standard `--release --opt 3 --lto thin`. PGO is deferred to post-Arc-4 release tuning.

---

## 2. Verification Decision Matrix (Pick What Matches Your Change)

| Change Type | Intermediate Wave Gate | Final Phase / Release Gate |
|---|---|---|
| **SQL / Types / Functions / Planner feature** (e.g., `JOIN`, CTEs, window functions, new types, functions) | Fast gates (~2 min): `blood check`, `blood test`, `blood lint`, `0_stateless`, `fuzz_diff`, 1M ClickBench (`43/43`), plus targeted bidirectional ClickHouse tests for the new feature | Fast gates + **1×** 100M `zstd_t64` regression check (`--mode gate --runs 1`, cached CH baseline). **Skip** `--pgo`, **skip** `--mode both`, **skip** `lz4` rewrite, **skip** 100M ingest unless storage/ingest code changed. |
| **Storage / Codec / MergeTree / Partition change** | Fast gates + targeted bidirectional ClickHouse `ATTACH PART` + `CHECK TABLE = 1` + stress test | Fast gates + 100M `zstd_t64` identical-parts (`--mode gate`, `CHECK TABLE = 1`) + `bench_ingest_merge.sh` (**10m** during iteration, **100m** once at phase end if ingest/merge changed). |
| **Query / Spill Performance Optimization** | Fast gates + targeted 100M probe (`--mode spill-subset --runs 1 --reuse-db` or `--queries <affected>`) | Full 100M `zstd_t64` (`--mode both --runs 3`, cached CH baseline, standard `--release --opt 3 --lto thin` — **never `--pgo`**; add `--codec lz4` only if testing codec-vs-engine isolation). |
| **Connectivity / Formats / HTTP / CLI** | Fast gates + protocol/format interop tests against `clickhouse` / Arrow / Parquet clients | Fast gates + smoke 100M query check only if execution paths were touched. |

---

## 3. ClickHouse Oracle Cache Policy

The active ClickHouse oracle can be a pinned local build (such as `27.1.1.1793` on `rust-worker`) or latest upstream master. Use the matching `0_stateless` suite. Timing baselines and saved ClickBench answers are checked against the active oracle version.

- **Shared assets (`~/data/clickbench/`):**
  - `ch_100m_db/` & `bh_100m_db/` — strictly read-only source DBs (always `cp -a --reflink=auto` into scratch dirs).
  - `oracle_100m_ref/` — cached ClickHouse `q00.tsv`..`q42.tsv` reference outputs.
  - `src_parts_lz4/` — pre-built ClickHouse LZ4 100M part set (reused across all phases; never rebuild unless `--rebuild-lz4-parts`).
  - `baselines/` — cached ClickHouse timing baselines:
    - `ch_identical_zstd_t64.json`
    - `ch_identical_lz4.json`
    - `ch_server_identical_<codec>.json`
    - `ch_ingest_<scale>.json`
- **Default behavior:** `bench_identical_parts.sh` and `bench_ingest_merge.sh` automatically detect local execution on `rust-worker` (no SSH/rsync overhead) and reuse matching baselines in `~/data/clickbench/baselines/`. Missing or stale baselines trigger live runs unless `--skip-ch` is set, in which case stale baselines are flagged.
- **When to pass `--refresh-ch`:** Force a refresh if the ClickBench dataset/active part set or benchmark hardware changes.
- **Saved ClickBench answers:** The CLI falls back to live ClickHouse on version mismatch; HTTP parity warns and flags the cache. See `oracle/README.md` for the cache generation command.
- **When to invoke `oracle/bin/clickhouse` directly:** Only to verify **new** behavior (new SQL syntax, new types/functions, new codec wire bytes, new partition layouts, or differential fuzzing) — not to re-time already-baselined queries.

---

## 4. Fast Local 100M Recipes (on `rust-worker`)

Both scripts auto-detect `hostname == rust-worker` and run locally without SSH (you can also pass `--local` explicitly). Use a descriptive `--remote-dir` under `~/builds/bloodhouse/<phase>` for scratch DBs and build output so the git working tree stays clean.

```bash
# 1. Fast spill/RSS verification on all 13 sentinel+spilling queries (~15–20s; or pass --queries 33,34 for ~5–10s)
bash oracle/clickbench/bench_identical_parts.sh \
  --remote-dir ~/builds/bloodhouse/<phase> \
  --codec zstd_t64 --mode spill-subset --runs 1 \
  --skip-build --reuse-db

# 2. Rebuild + routine phase gate: 43/43 In-Mem + 13-query 3 GiB Spill (~1.5–2 min total)
bash oracle/clickbench/bench_identical_parts.sh \
  --remote-dir ~/builds/bloodhouse/<phase> \
  --codec zstd_t64 --mode gate --runs 1 --reuse-db

# 3. Full milestone 3-run scoreboard (43/43 In-Mem + 43/43 Spill, fresh CHECK TABLE + matching cached baseline: ~2.5–3 min)
bash oracle/clickbench/bench_identical_parts.sh \
  --remote-dir ~/builds/bloodhouse/<phase> \
  --codec zstd_t64 --mode both --runs 3

# 4. Ingest & compaction check: use 10m (~1 min) while iterating; 100m (~11 min) once at phase end
bash oracle/clickbench/bench_ingest_merge.sh \
  --remote-dir ~/builds/bloodhouse/<phase> --scale 10m --skip-build \
  --bh-args "--background-merges --wait-for-merges --merge-threads 4"
```

Always check the `=== Stage Timings ===` block printed at the end of `bench_identical_parts.sh` — if any non-query stage suddenly balloons, investigate before looping on it.

---

## 5. Writing Phase Docs (Outcome Charters)

- **Write *what*, not *how*:** Phase docs (`docs/phase*.md`) are short outcome charters (~40–55 lines) covering: **Goal**, **Focus & What We Want to Achieve**, **What This Sets Up for the Next Phase**, **Out of Scope**, and **Done Looks Like (Outcome Gate)**.
- **No premature low-level detail:** Do **not** put line numbers, struct/API shapes, or wave breakdowns into future phase docs — those go stale after earlier phases refactor the codebase. Ground the *how* against the live repo at kickoff.
- **One cohesive system per phase:** Give each real subsystem its own phase so work stays focused rather than split-braining unrelated systems, without over-fragmenting into trivial micro-phases.
- **Phases are ephemeral:** Once a phase lands, its capabilities are simply how BloodHouse works — don't refer to phase numbers in `README.md` or user-facing docs, and keep `docs/ROADMAP.md` a short index of upcoming plans and backlog items.
