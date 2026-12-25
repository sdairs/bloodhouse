# BloodHouse Phase 20 Plan — Interactive CLI / REPL & `PrettyCompact` (`bloodhouse-local` & `bloodhouse-client`)

> **Phase Scope & High-Level Plan** *(for dedicated deep-dive planning & swarm execution)*
> **Depends On:** Phase 7 (`Native`, `ArrowStream`), Phase 11 (HTTP `:8123` streaming, `?database=`, compression, `KILL QUERY`, `system.*`), Phase 13 (chunk-streaming pipeline)
> **Unblocks:** Complete, polished developer & analyst terminal experience for both embedded local analysis and remote server connections
> **Verification Policy:** Per `.agents/skills/bloodhouse-dev/SKILL.md` — **local gates only** (~2 min) + pure `bh_repl` unit tests + PTY end-to-end tests for `bloodhouse-local` and `bloodhouse-client`. **Skip** remote 100M benchmarks.

---

## 1. Phase Goal & What We Are Achieving

Right now `bloodhouse-local` is strictly batch-only (either `-q "..."` or reading all of stdin until EOF), and there is no `bloodhouse-client` binary to connect to a running `bloodhouse-server`. Analysts exploring local Parquet/Vortex files or querying a running `bloodhouse-server` have to wrap queries in `curl` or one-shot shell commands.

**Phase 20 delivers a fast, zero-dependency, Pure-Blood interactive terminal experience (including ClickHouse's `PrettyCompact` human table formatter):**
1. **High-Craft `PrettyCompact` Formatter (`bh_formats/pretty.blood`):** Unicode box-drawing terminal table output (`┌─col─┬─...─┐`, `1. │ val │ ... │`, `└───┴───┘`) with right-aligned numerics & matching header alignment, left-aligned strings, `ᴺᵁᴸᴸ` for NULLs, 0-byte empty output (matching ClickHouse 27.1), East-Asian/emoji UTF-8 display widths, terminal-width clamping & `max_rows` truncation options, `PrettyCompactMonoBlock`/`PrettyCompactNoEscapes*` aliases, HTTP `text/plain; charset=UTF-8` content-type, and clean output-only rejection on `INSERT`.
2. **Shared Pure-Blood REPL Engine (`packages/bh_repl`):** Clean separation between a pure, deterministic line-editing/history/completion/session state machine (`caps: []`) and a thin TTY raw-mode driver (`pkg/terminal` / ANSI).
3. **Interactive `bloodhouse-local` Mode:** Automatically drops into the REPL when invoked with no `-q` and stdin is a TTY, while keeping piped/scripted invocations 100% unchanged and backward-compatible.
4. **Dedicated `bloodhouse-client` Binary (`apps/bloodhouse_client`):** Connects to `bloodhouse-server` over HTTP `:8123` (fetching binary **`Native`** by default and rendering locally with **`PrettyCompact`**!), supporting both interactive REPL and scripted `-q` / streaming stdin `INSERT` modes. *(Optional `--flight` mode can be added later if [deferred_flightsql_plan.md](deferred_flightsql_plan.md) is unparked.)*

---

## 2. What Good Looks Like (Acceptance Criteria)

Phase 20 is complete when **all** of the following are demonstrated and automated:

1. **Crisp Interactive REPL UX (Both `bloodhouse-local` and `bloodhouse-client`):**
   - Clean startup banner (`BloodHouse local/client 0.1.0 ...`) and dynamic prompt showing active database (`bloodhouse :) ` or `analytics :) `, continuation prompt `:-] ` for multi-line SQL until unquoted `;`).
   - Full raw-mode line editing: Left/Right/Home/End, Backspace/Delete, `Ctrl-A`/`E`/`K`/`U`/`W`/`L`, bracketed paste, UTF-8 safe cursor movement, persistent command history (`~/.bloodhouse_history` with dedup & Up/Down + `Ctrl-R` incremental reverse search).
   - Tab completion for SQL keywords, functions, `system.*` tables, databases, tables, and columns in the active database (refreshed lazily on `USE <db>` / DDL).
   - `PrettyCompact` output by default on TTY with ClickHouse-style execution footer (`12 rows in set. Elapsed: 0.004 sec. Processed 1.00 million rows, 42.10 MB.`).
   - Built-in meta-commands: `\q` / `exit` / `quit`, `\d [table]` (`SHOW TABLES` / `DESCRIBE`), `\dt`, `\format <fmt>`, `\timing [on|off]`, `\help`.
   - Stateful `USE <db>` persists across subsequent interactive statements.
2. **Non-Destructive `Ctrl-C` & Query Cancellation:**
   - Pressing `Ctrl-C` at the prompt clears the current input buffer and prints a fresh prompt (never kills the REPL).
   - Pressing `Ctrl-C` while a query is executing cancels the active query cleanly (`KILL QUERY` over HTTP / local cancel token in `bloodhouse-local`) and returns control to the prompt cleanly!
   - `Ctrl-D` on an empty prompt exits cleanly with exit code `0`, restoring terminal state (cooked mode) on every exit path.
3. **High-Efficiency `bloodhouse-client` Binary Transport:**
   - Over HTTP `:8123`, `bloodhouse-client` requests `FORMAT Native` (or `--format <fmt>` when explicitly specified) and formats locally with `PrettyCompact` on TTY — zero server-side text-formatting overhead and exact column type awareness.
   - Non-TTY / `-q` mode defaults to `TabSeparated` with zero ANSI escape sequences, supports streaming stdin `INSERT INTO ... FORMAT ...` (with optional `--compression gzip|zstd`), and returns ClickHouse-compatible non-zero exit codes on SQL/connection errors.
4. **100% Script & Regression Safety:**
   - Every existing `bloodhouse-local` test, `0_stateless` runner (`oracle/run_stateless.py`), `fuzz_diff.py`, and ClickBench harness continues to run identically when stdin/stdout are pipes.

---

## 3. Verified Ground Truth & Reusable Assets

- **`/home/al/blood/pkg/terminal` (`source: .Blood`):** Provides `Host.open_options`, `Host.is_tty`, `Host.size`, `Host.read`, `Host.write`, `Host.close`, and `input.blood` streaming keyboard/CSI/bracketed-paste decoder with abnormal-exit terminal restoration (`std/rt/term_exit/`).
- **`apps/bloodhouse_local/bloodhouse_local.blood`:** Already handles `-q`, `--path`, `-f/--format`, `-n`, `--threads`, `--background-merges`, `--trace`, streaming stdin `INSERT`, and ephemeral temp dir cleanup.
- **Phases 7, 11, 13:** Provide `Format.Native`, `Format.ArrowStream`, `bh_http` `?database=` + `X-ClickHouse-Query-Id` + `KILL QUERY` + compression + chunked streaming, and `system.tables`/`system.columns`/`system.databases` for tab completion.

---

## 4. Locked Scope Boundaries

### In Scope
- `Format.PrettyCompact` (plus `PrettyCompactMonoBlock`, `PrettyCompactNoEscapes`, `PrettyCompactNoEscapesMonoBlock` aliases) in `bh_formats/pretty.blood` (wired into `bh_formats`, `bh_http`, `bh_exec`, `bloodhouse-local`, and `bloodhouse-client`; output-only with clean ClickHouse-compatible rejection on input; ClickHouse 27.1 parity check across empty 0-byte, single-row, multi-row, nullable, nested, control-char, and wide-UTF-8 results).
- New Pure-Blood package `packages/bh_repl`:
  - `editor.blood` (pure state machine: cursor, kill ring, UTF-8 grapheme/codepoint stepping, history navigation, `Ctrl-R` search)
  - `multiline.blood` (SQL string/comment-aware `;` statement splitter & continuation detector)
  - `history.blood` (load/append/dedup `~/.bloodhouse_history`, max N entries)
  - `complete.blood` (SQL keyword + metadata catalog tab completer)
  - `session.blood` (abstract `ReplBackend` service: `execute`, `cancel`, `current_db`, `refresh_completions`, `format_footer`, meta-commands)
  - `tty.blood` (thin raw-mode TTY driver over `pkg/terminal` + signal/Ctrl-C handling + non-TTY pipe detection)
- Interactive REPL mode wired into `apps/bloodhouse_local` (triggered only when `query is .None && is_tty(stdin)`).
- New binary `apps/bloodhouse_client` (`--host`, `--port 8123`, `-d/--database`, `-q/--query`, `-f/--format`, `-n/--multiquery`, `--compression`, `--time`, `--version`, `-h/--help`), added to `workspace.blood` and release build scripts (`dist/bloodhouse-client`).
- Pure unit tests for `bh_repl` + automated PTY end-to-end tests (`python3` `pty` module) verifying real terminal interaction for both `bloodhouse-local` and `bloodhouse-client`.

### Explicitly Out of Scope
- Full-screen TUI dashboard / mouse-driven split panes (keep it a fast, classic, scrollback-friendly terminal REPL like `clickhouse-client` / `duckdb` CLI!).
- Syntax highlighting with external tree-sitter grammars (optional lightweight keyword coloring only if clean and zero-flicker; never block Phase 20 on it).
- Arrow Flight SQL `--flight` client transport (deferred with [deferred_flightsql_plan.md](deferred_flightsql_plan.md)).
- Multi-server config files (`~/.clickhouse-client/config.xml`) or SSH tunneling.
- Legacy ClickHouse `:9000` TCP client protocol.

---

## 5. Deep-Dive Areas for the Phase 20 Detailed Planning Session

When kicking off the Phase 20 deep-dive planning session, inspect and lock down:
1. **`pkg/terminal` Capability Grants in `workspace.blood`:** `pkg/terminal/host.blood` uses `HostSys`, `std.os.Libc`, and `std.os.ExitCleanup` — check exact `package.blood` / `workspace.blood` `Grant` requirements for `terminal` (and ensure `bloodhouse-local` and `bloodhouse-client` build cleanly with `--release --opt 3 --lto thin` with zero lint warnings).
2. **`Ctrl-C` During Blocking Query Execution:** In raw TTY mode, `Ctrl-C` arrives as byte `0x03` rather than `SIGINT` (unless `ISIG` is left on). Decide the cleanest non-racy pattern: run query execution on a background `std.tasks` worker while the TTY loop polls for `0x03` (or `std.sys.Signals` `SIGINT`), firing `backend.cancel(query_id)` immediately when pressed!
3. **Terminal Width & `PrettyCompact` Paging/Truncation:** Pass `Host.size().cols` into `PrettyCompact` options so wide tables clamp sensibly to terminal width (or format cleanly without unreadable line wrap storms) and cap automatic display rows or warn cleanly on million-row TTY dumps.
4. **Update Release Packaging & Docs:** Update `README.md`, `docs/ROADMAP.md`, and release build commands to include `dist/bloodhouse-client` alongside `dist/bloodhouse-local` and `dist/bloodhouse-server`.

---

## 6. Suggested Wave Structure & Final Release Gates

- **Wave 20A:** `bh_formats/pretty.blood` (`PrettyCompact` + aliases + width/row-cap options + ClickHouse 27.1 formatting parity tests) + pure `packages/bh_repl` core (`editor.blood`, `multiline.blood`, `history.blood`, `complete.blood`, `session.blood` + comprehensive pure unit tests with zero TTY dependency).
- **Wave 20B:** `bh_repl/tty.blood` (`pkg/terminal` raw-mode driver, TTY detection, async query + `Ctrl-C` cancel loop) + interactive mode wired into `apps/bloodhouse_local`.
- **Wave 20C:** New `apps/bloodhouse_client` (HTTP `Native`/`ArrowStream` backend, streaming stdin `INSERT`, `-q` mode, interactive REPL) + PTY end-to-end test suite (`oracle/phase20/test_repl_pty.py`) + release build & docs update.

### Final Phase 20 Release Gates
| # | Gate | Target |
|---:|---|---|
| 1 | `blood check` & `blood lint packages apps` | `0` errors / `0` warnings across all workspace members including `bh_repl` & `bloodhouse_client` |
| 2 | `blood test --all-reaching --format=compact` | 100% pass (including full `bh_repl` editor/history/completion/multiline tests and `bloodhouse_client` unit tests) |
| 3 | Local release builds (`--release --opt 3 --lto thin`) | Clean binaries in `dist/`: `bloodhouse-local`, `bloodhouse-server`, `bloodhouse-client` |
| 4 | Automated PTY End-to-End Tests (`bloodhouse-local` & `bloodhouse-client`) | Pass 100%: banner/prompt, multi-line `;`, cursor editing, history persistence, tab completion, `USE <db>`, `PrettyCompact` + footer, meta-commands, `Ctrl-C` clear & query cancel, HTTP `Native` mode, non-TTY pipe safety |
| 5 | Regression Guard (`0_stateless` v1/v2/v3, `fuzz_diff.py`, 1M ClickBench) | `0` regressions, `43/43` 1M ClickBench |
