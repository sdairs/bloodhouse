# BloodHouse Phase 17 — Interactive CLI / REPL, `PrettyCompact` & `bloodhouse-client`

> **Outcome Charter** *(pulled up from old Phase 20 right after Arc 2; defines **what** Phase 17 must accomplish and set up — plan the detailed **how** grounded in the live repo right before kickoff)*
> **Depends On:** Phase 7 (`Native`, `ArrowStream`), Phase 11 (streaming HTTP `:8123`, `?database=`, compression, `KILL QUERY`, `system.*`), Phase 13 (parallel-lane streaming pipeline)
> **Sets Up:** A polished, interactive local and client-server terminal experience for dogfooding, debugging, and demoing every Arc 3 & Arc 4 capability as it lands.

---

## 1. Goal

Turn BloodHouse from a batch-only CLI and HTTP server into a **first-class interactive analytical database experience** with ClickHouse's `PrettyCompact` formatter, a pure-Blood interactive REPL inside `bloodhouse-local`, and a dedicated `bloodhouse-client` binary connecting over HTTP `:8123` (`FORMAT Native`).

---

## 2. Focus & What We Want to Achieve

- **`PrettyCompact` Output Formatter:**
  - ClickHouse-compatible Unicode box-drawing table formatting (`PrettyCompact` + `MonoBlock`/`NoEscapes` aliases), right-aligned numerics, `ᴺᵁᴸᴸ` rendering, 0-byte empty output, UTF-8 display-width awareness, terminal-width clamping/truncation, and clean output-only rejection on `INSERT`.
- **Shared Pure-Blood REPL Core:**
  - Cleanly separated pure editing/history/multi-line/completion state machine and thin raw-mode TTY driver (`pkg/terminal`).
  - Raw-mode line editing, UTF-8 cursor navigation, persistent `~/.bloodhouse_history` with `Ctrl-R` search, multi-line `;` continuation, persistent `USE <db>`, built-in meta-commands (`\q`, `\d`, `\dt`, `\format`, `\timing`, `\help`), and live tab completion backed by `system.*`.
- **Interactive `bloodhouse-local` & Dedicated `bloodhouse-client`:**
  - `bloodhouse-local` automatically opens the REPL when invoked without `-q` on a TTY, while keeping piped/scripted execution 100% unchanged.
  - New `bloodhouse-client` binary connecting to `bloodhouse-server` over HTTP `:8123` using binary `Native` transport (formatting locally with `PrettyCompact` on TTY, `TabSeparated` on pipes, streaming stdin `INSERT`, and ClickHouse-style execution footers).
- **Non-Destructive `Ctrl-C` & Live Query Cancellation:**
  - `Ctrl-C` at prompt clears the buffer; `Ctrl-C` mid-query cancels the active query cleanly (local cancel token or HTTP `KILL QUERY`) and restores control without corrupting terminal state.

---

## 3. What This Sets Up for Later Phases

- Gives developers and users an ergonomic interactive client for exploring schemas, `EXPLAIN`, `FINAL`, materialized views, mutations, `TTL`, skip indices, and `JSON` throughout **Arcs 3–4**, while keeping all scripted test harnesses (`0_stateless`, ClickBench, fuzzers) unaffected.

---

## 4. Out of Scope

- Full-screen TUI dashboards or split panes, legacy TCP `:9000` protocol, XML client configs, and Arrow Flight SQL `--flight` mode (deferred).

---

## 5. Done Looks Like (Outcome Gate)

- `bloodhouse-local` and `bloodhouse-client` release binaries build cleanly with zero lint findings and pass automated PTY end-to-end tests covering line editing, multi-line SQL, history, tab completion, `PrettyCompact` parity vs ClickHouse `27.1`, `Ctrl-C` live query cancel, HTTP `Native` streaming, and clean cooked-mode exit.
- Zero regressions across all existing piped CLI tests, `0_stateless`, fuzzers, and 1M ClickBench (local gates only; remote 100M skipped).
