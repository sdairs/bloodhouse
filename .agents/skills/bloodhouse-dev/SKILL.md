---
name: bloodhouse-dev
description: >-
  BloodHouse engineering, verification, and benchmarking decision guide. Use when
  working on `/home/al/bloodhouse` — planning waves, dispatching `oc-worker`
  tasks, choosing which local or remote 100M tests/benchmarks to run, or
  evaluating performance and ClickHouse 27.1 parity without wasted work.
---

# BloodHouse Development & Verification Playbook

## Core Principle: Spend Effort Where It Teaches Something New

Scripts handle deterministic mechanics; **you** decide which checks actually buy signal for the change in front of you. Never run an expensive suite purely out of ritual if nothing it tests could have changed — and never skip a check that actually guards the subsystem you touched.

## Honest Regression & Parity Policy (Read Before Any Parity Gate)

- **Zero regressions means zero regressions on tests that genuinely passed on real implemented capability.**
- **We never lie about capability or keep fake passes alive.** If tightening parser/analyzer/executor honesty exposes a previously "passing" test that only passed because BloodHouse silently dropped a clause (e.g., `INDEX`, `DEFAULT`, `ALIAS`, `PROJECTION`, `TTL`, `GLOBAL`, `LIMIT AFTER/UNTIL`) or faked a plan, turning that fake pass into an explicit ClickHouse `Code: 48 (NOT_IMPLEMENTED)` error is an **honesty fix, NOT a regression**.
- **Update historical baselines honestly:** Whenever an honesty fix reveals misclassified tests in `oracle/in_scope_v*.txt` (or Permanent Non-Goals like `Form`/`PCAP`/`Npy`/`Log`), update `oracle/classify_stateless.py` and re-baseline the affected `in_scope` files transparently in the same phase so numbers always reflect truthful progress — never add temporary hacks or silent-skip allowlists to protect inflated legacy counts.

---

## 1. Local vs. Remote Costs (Know the Real Numbers)

| Check / Tool | Where | Typical Time | What It Proves |
|---|---|---:|---|
| `blood test packages/<pkg> -k <filter>` | Local | 3–10 s | Fast inner-loop unit feedback |
| `blood check && blood lint packages apps` | Local | ~10–15 s | Workspace type-safety & lint cleanliness |
| `blood test --all-reaching --format=compact` | Local | ~25–35 s | Full 580+ unit/integration suite |
| `blood build --release --opt 3 --lto thin` (local + server) | Local | ~55 s | Local release binaries (`dist/`) |
| 1M ClickBench (`run_clickbench.py --scale 1m --format parquet`) | Local | ~20 s | 43/43 query parity against ClickHouse 27.1 |
| `run_stateless.py` (v1 + v2) | Local | ~12 s | ClickHouse `0_stateless` SQL parity |
| `fuzz_diff.py --seeds 1000` + `fuzz_clickbench_mutants.py --count 200` | Local | ~60–70 s | Differential SQL & anti-cheating mutant parity |
| Targeted 100M probe (`--queries 33,34 --runs 1 --skip-build --reuse-db`) | `rust-worker` | ~5–10 s | Fast 100M latency / RSS spot-check |
| 100M Identical-Parts Gate (`bench_identical_parts.sh --codec zstd_t64`) | `rust-worker` | ~1.5–2 min | 43/43 100M In-Mem parity + 13-query 3 GiB Spill sentinel/RSS check (default `--mode gate`, cached CH 27.1 baseline) |
| 2-stage PGO build (`--pgo` / `scripts/build_pgo.sh`) | `rust-worker` | +3–4 min | Extra ~5–10% codegen speed for final perf scoreboards only |
| 100M Fresh Ingest & Merge (`bench_ingest_merge.sh --scale 100m`) | `rust-worker` | ~11–12 min | 100 Parquet files -> MergeTree compaction & peak RSS |

**All local gates combined take ~2 minutes.** Run them freely. The expensive checks are remote 100M PGO builds, multi-codec 100M runs, and 100M fresh ingest — be deliberate about *when* those add value.

---

## 2. Verification Decision Matrix (Pick What Matches Your Change)

| Change Type | Intermediate Wave Gate | Final Phase / Release Gate |
|---|---|---|
| **SQL / Types / Functions / Planner feature** (e.g., Phase 6: `JOIN`, CTEs, window functions, new types, functions) | Local only (~2 min): `blood check`, `blood test`, `blood lint`, `0_stateless`, `fuzz_diff`, 1M ClickBench (`43/43`), plus targeted bidirectional ClickHouse tests for the new feature | Local full gates + **1×** 100M `zstd_t64` regression check (`--mode gate --runs 1`, cached CH baseline). **Skip** `--pgo`, **skip** `--mode both`, **skip** `lz4` rewrite, **skip** 100M ingest unless storage/ingest code changed. |
| **Storage / Codec / MergeTree / Partition change** | Local gates + targeted bidirectional ClickHouse 27.1 `ATTACH PART` + `CHECK TABLE = 1` + stress test | Local full gates + 100M `zstd_t64` identical-parts (`--mode gate`, `CHECK TABLE = 1`) + `bench_ingest_merge.sh` (**10m** during iteration, **100m** once at phase end if ingest/merge changed). |
| **Query / Spill Performance Optimization** | Local gates + targeted 100M probe (`--mode spill-subset --runs 1 --reuse-db` or `--queries <affected>`, **no `--pgo`** while iterating!) | Full 100M `zstd_t64` (`--mode both --runs 3`, cached CH baseline; add `--pgo` only when measuring final headline numbers, and `--codec lz4` only if testing codec-vs-engine isolation). |
| **Connectivity / Formats / HTTP / CLI** (e.g., Phase 7) | Local gates + protocol/format interop tests against `clickhouse` / Arrow / Parquet clients | Local full gates + smoke 100M query check only if execution paths were touched. |

---

## 3. ClickHouse 27.1 Baseline Policy (Don't Re-Benchmark a Constant)

Stock **ClickHouse `27.1.1.1793`** on `rust-worker` is a fixed oracle. Its timings on the unchanged 100M datasets do not move when BloodHouse code changes.

- **Shared read-only assets on `rust-worker` (`~/data/clickbench/`):**
  - `ch_100m_db/` & `bh_100m_db/` — strictly read-only source DBs (always `cp -a --reflink=auto` into scratch dirs).
  - `oracle_100m_ref/` — cached ClickHouse `q00.tsv`..`q42.tsv` reference outputs.
  - `src_parts_lz4/` — pre-built ClickHouse LZ4 100M part set (reused across all phases; never rebuild unless `--rebuild-lz4-parts`).
  - `baselines/` — cached ClickHouse 27.1 timing baselines:
    - `ch_identical_zstd_t64.json`
    - `ch_identical_lz4.json`
    - `ch_ingest_100m.json`
- **Default behavior:** `bench_identical_parts.sh` and `bench_ingest_merge.sh` automatically reuse `~/data/clickbench/baselines/` without re-running ClickHouse 27.1.
- **When to pass `--refresh-ch`:** ONLY if we upgrade ClickHouse, change the ClickBench dataset/active part set, or move to different `rust-worker` hardware.
- **When to invoke `oracle/bin/clickhouse` directly:** Only to verify **new** behavior (new SQL syntax, new types/functions, new codec wire bytes, new partition layouts, or differential fuzzing) — not to re-time already-baselined queries.

---

## 4. Fast Remote 100M Recipes (`rust-worker`)

```bash
# 1. Fast spill/RSS verification on all 13 sentinel+spilling queries (~15–20s; or pass --queries 33,34 for ~5–10s)
bash oracle/clickbench/bench_identical_parts.sh \
  --remote-dir ~/builds/bloodhouse/<phase> \
  --codec zstd_t64 --mode spill-subset --runs 1 \
  --skip-build --reuse-db

# 2. Rebuild + routine phase gate: 43/43 In-Mem + 13-query 3 GiB Spill (~1 min total)
bash oracle/clickbench/bench_identical_parts.sh \
  --remote-dir ~/builds/bloodhouse/<phase> \
  --codec zstd_t64 --mode gate --runs 1 --reuse-db

# 3. Full milestone 3-run scoreboard (43/43 In-Mem + 43/43 Spill, fresh CHECK TABLE + cached CH 27.1: ~2.5–3 min)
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

## 5. Keeping `oc-worker` Waves Fast

Historical Phase 4–5 telemetry showed `oc-worker` taking **45–50% of total wall time**, mostly from oversized 60–90-turn monolithic briefs hitting 15–20 min timeouts.

- **Scope briefs for 20–35 turns (~4–8 min):** Split large multi-feature tasks into smaller disjoint worktrees (e.g., 2–3 codecs per worker instead of 5; separate AST/catalog from storage I/O and exec wiring).
- **Remove ambiguity upfront:** Give exact file paths, function signatures, and struct shapes in the brief so DeepSeek Flash doesn't spend 20 turns exploring.
- **Keep worker inner loops tight:** Tell workers to iterate with `blood test packages/<touched_pkg> -k <filter> --format=compact` and run full `blood check && blood lint packages/<touched_pkg>` **once** before committing.
- **Avoid tiny edit thrashing:** For large new modules or sweeping edits, write clean complete files or batched edits instead of 50+ single-line edits.
- **Don't run remote `ssh rust-worker` benchmarks from inside `oc-worker`:** Keep workers focused on local Pure-Blood code + unit/interop tests; the orchestrator runs remote 100M checks only at wave/phase checkpoints where they add signal.

---

## 6. Writing Phase Docs (Outcome Charters)

- **Write *what*, not *how*:** Phase docs (`docs/phase*.md`) are short outcome charters (~40–55 lines) covering: **Goal**, **Focus & What We Want to Achieve**, **What This Sets Up for the Next Phase**, **Out of Scope**, and **Done Looks Like (Outcome Gate)**.
- **No premature low-level detail:** Do **not** put line numbers, struct/API shapes, or wave breakdowns into future phase docs — those go stale after earlier phases refactor the codebase. Let the swarm planner ground the *how* against the live repo at kickoff.
- **One cohesive system per phase:** Give each real subsystem its own phase so a swarm stays focused rather than split-braining unrelated systems, without over-fragmenting into trivial micro-phases.
- **Phases are ephemeral:** Once a phase lands, its capabilities are simply how BloodHouse works — don't refer to phase numbers in `README.md` or user-facing docs, and keep `docs/ROADMAP.md` a short index of upcoming plans and backlog items.
