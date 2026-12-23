#!/usr/bin/env python3
"""Run a subset of ClickHouse stateless SQL tests against a SUT binary.

Each test is executed in a fresh temporary ``--path`` directory. The SUT
invocation is auto-detected from its basename:

* ``clickhouse`` -> ``<sut> local --path <tmp> -q <sql>``
* anything else  -> ``<sut> --path <tmp> -q <sql>``

Stdout is compared byte-for-byte with the test's ``.reference`` file, after
normalizing trailing newlines unless ``--strict`` is given. Results are written
to ``compat_score.json`` (or ``--out``).
"""

from __future__ import annotations

import argparse
import difflib
import json
import os
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_SUBSET = os.path.join(SCRIPT_DIR, "in_scope_v1.txt")
DEFAULT_OUT = os.path.join(SCRIPT_DIR, "compat_score.json")
DEFAULT_ORACLE = os.path.join(SCRIPT_DIR, "bin", "clickhouse")
DEFAULT_TESTS_DIR = "/home/al/ClickHouse/tests/queries/0_stateless"


def is_clickhouse_binary(path: str) -> bool:
    return os.path.basename(path).lower() == "clickhouse"


def build_command(binary: str, tmp_dir: str, sql: str, use_queries_file: bool = False) -> list[str]:
    cmd = [binary]
    if is_clickhouse_binary(binary):
        cmd.append("local")
    cmd += ["--path", tmp_dir]
    if use_queries_file:
        cmd += ["--queries-file", sql]
    else:
        cmd += ["-q", sql]
    return cmd


def run_process(
    binary: str,
    sql_path: str,
    tests_dir: str,
    timeout: float,
    query_file_fallback: bool = False,
) -> dict:
    """Run one SQL file through *binary* in an isolated temp path."""
    start = time.perf_counter()
    if not os.path.isfile(sql_path):
        return {
            "status": "error",
            "detail": f"missing SQL file: {sql_path}",
            "duration_ms": 0.0,
        }
    try:
        sql_bytes = open(sql_path, "rb").read()
    except OSError as exc:
        return {
            "status": "error",
            "detail": f"cannot read SQL file: {exc}",
            "duration_ms": 0.0,
        }
    sql_text = sql_bytes.decode("utf-8", "replace")

    with tempfile.TemporaryDirectory(prefix="ch_sut_") as tmp:
        # ClickHouse local's `-q` argument corrupts some non-ASCII SQL text
        # (e.g. U+2212 minus).  For the stock clickhouse binary, fall back to
        # --queries-file in that case.  Other SUTs get the documented `-q` path.
        use_file = query_file_fallback or (
            is_clickhouse_binary(binary)
            and any(b >= 128 for b in sql_bytes)
        )
        qpath = os.path.join(tmp, "query.sql")
        if use_file:
            try:
                with open(qpath, "wb") as fh:
                    fh.write(sql_bytes)
            except OSError as exc:
                return {
                    "status": "error",
                    "detail": f"cannot write query file: {exc}",
                    "duration_ms": round((time.perf_counter() - start) * 1000, 3),
                }
        # A separate temp directory for ClickHouse's own --path state.
        state_dir = os.path.join(tmp, "state")
        os.makedirs(state_dir, exist_ok=True)
        cmd = build_command(binary, state_dir, qpath if use_file else sql_text, use_queries_file=use_file)
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                timeout=timeout,
                cwd=tests_dir,
                stdin=subprocess.DEVNULL,
            )
        except subprocess.TimeoutExpired as exc:
            duration = round((time.perf_counter() - start) * 1000, 3)
            return {
                "status": "timeout",
                "timeout_seconds": timeout,
                "stdlib": None,
                "stdout": (exc.stdout or b"")[:300].decode("utf-8", "replace")
                if isinstance(exc.stdout, (bytes, bytearray))
                else "",
                "stderr": (exc.stderr or b"")[:300].decode("utf-8", "replace")
                if isinstance(exc.stderr, (bytes, bytearray))
                else "",
                "duration_ms": duration,
            }
        except OSError as exc:
            duration = round((time.perf_counter() - start) * 1000, 3)
            # Argument list too long / missing binary etc.
            if not use_file and (getattr(exc, "errno", None) == 7 or "Argument list too long" in str(exc)):
                return run_process(binary, sql_path, tests_dir, timeout, query_file_fallback=True)
            return {
                "status": "error",
                "detail": str(exc),
                "duration_ms": duration,
            }

    return {
        "status": "completed",
        "returncode": proc.returncode,
        "stdout": proc.stdout,
        "stderr": proc.stderr,
        "duration_ms": round((time.perf_counter() - start) * 1000, 3),
    }


def diff_snippet(expected: bytes, actual: bytes, max_lines: int = 30) -> str:
    exp_lines = expected.decode("utf-8", "replace").splitlines(keepends=True)
    act_lines = actual.decode("utf-8", "replace").splitlines(keepends=True)
    diff = list(
        difflib.unified_diff(
            exp_lines,
            act_lines,
            fromfile="reference",
            tofile="sut",
            n=2,
        )
    )
    if not diff:
        # Difference is only whitespace/newline details not visible as lines.
        return (
            f"byte lengths differ or trailing-newline mismatch: "
            f"reference={len(expected)} bytes, sut={len(actual)} bytes\n"
            f"reference tail={expected[-80:]!r}\nsut tail={actual[-80:]!r}"
        )
    return "".join(diff[:max_lines])


def run_one_test(
    test_name: str,
    tests_dir: str,
    sut: str,
    oracle: str,
    timeout: float,
    strict: bool,
) -> dict:
    if os.path.isabs(test_name):
        sql_path = test_name
        display_name = os.path.basename(test_name)
    else:
        sql_path = os.path.join(tests_dir, test_name)
        display_name = test_name
    base = display_name[:-4] if display_name.endswith(".sql") else display_name
    ref_path = os.path.join(os.path.dirname(sql_path), base + ".reference")

    run = run_process(sut, sql_path, tests_dir, timeout)
    result = {
        "test": display_name,
        "status": "error",
        "duration_ms": run.get("duration_ms", 0.0),
    }
    if run["status"] == "timeout":
        result["status"] = "timeout"
        result["timeout_seconds"] = timeout
        if run.get("stderr"):
            result["stderr"] = run["stderr"]
        return result
    if run["status"] == "error":
        result["detail"] = run.get("detail", "failed to execute SUT")
        return result
    if run.get("returncode", 1) != 0:
        result["returncode"] = run.get("returncode")
        result["stderr"] = run.get("stderr", b"")[:500].decode("utf-8", "replace")
        return result

    stdout = run.get("stdout", b"")
    expected: bytes | None = None
    if os.path.isfile(ref_path):
        try:
            expected = open(ref_path, "rb").read()
        except OSError:
            expected = None

    # Fall back to the oracle only when the .reference file is unavailable.
    if expected is None:
        oracle_run = run_process(oracle, sql_path, tests_dir, timeout)
        if oracle_run.get("status") == "completed":
            expected = oracle_run.get("stdout", b"")

    if expected is None:
        result["status"] = "error"
        result["detail"] = f"missing reference file: {ref_path}"
        return result

    same = (
        stdout == expected
        if strict
        else stdout.rstrip(b"\n") == expected.rstrip(b"\n")
    )
    if same:
        result["status"] = "pass"
    else:
        result["status"] = "fail"
        result["diff"] = diff_snippet(expected, stdout)
        result["expected_bytes"] = len(expected)
        result["actual_bytes"] = len(stdout)
    return result


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Run stateless ClickHouse SQL tests against a SUT binary."
    )
    p.add_argument("--subset", default=DEFAULT_SUBSET, help="test list file")
    p.add_argument("--sut", required=True, help="system-under-test binary")
    p.add_argument("--oracle", default=DEFAULT_ORACLE, help="ClickHouse oracle binary")
    p.add_argument(
        "--tests-dir",
        default=DEFAULT_TESTS_DIR,
        help="ClickHouse stateless test directory",
    )
    p.add_argument("--timeout", type=float, default=10.0, help="per-test timeout seconds")
    p.add_argument("--out", default=DEFAULT_OUT, help="output compat_score.json path")
    p.add_argument("--limit", type=int, default=None, help="run only first N tests")
    p.add_argument("--strict", action="store_true", help="require exact byte equality")
    p.add_argument("--jobs", type=int, default=4, help="parallel test workers (default: 4)")
    p.add_argument("--verbose", action="store_true", help="print per-test results")
    return p


def load_subset(path: str) -> list[str]:
    entries = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            entries.append(line)
    return entries


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    tests_dir = os.path.abspath(args.tests_dir)
    # Resolve relative binary paths before tests run with cwd=tests_dir.
    sut = os.path.abspath(args.sut) if os.path.exists(args.sut) else args.sut
    oracle = os.path.abspath(args.oracle) if os.path.exists(args.oracle) else args.oracle
    if not os.path.isfile(args.subset):
        print(f"error: subset file not found: {args.subset}", file=sys.stderr)
        return 2
    if not os.path.isdir(tests_dir):
        print(f"error: tests dir not found: {tests_dir}", file=sys.stderr)
        return 2
    if args.limit is not None and args.limit < 0:
        print("error: --limit must be >= 0", file=sys.stderr)
        return 2

    try:
        entries = load_subset(args.subset)
    except OSError as exc:
        print(f"error: cannot read subset: {exc}", file=sys.stderr)
        return 2
    if args.limit is not None:
        entries = entries[: args.limit]

    results: list[dict | None] = [None] * len(entries)
    if entries:
        workers = max(1, args.jobs)
        with ThreadPoolExecutor(max_workers=workers) as ex:
            futures = {
                ex.submit(
                    run_one_test,
                    name,
                    tests_dir,
                    sut,
                    oracle,
                    args.timeout,
                    args.strict,
                ): idx
                for idx, name in enumerate(entries)
            }
            for fut in as_completed(futures):
                idx = futures[fut]
                try:
                    results[idx] = fut.result()
                except Exception as exc:  # pragma: no cover - defensive
                    results[idx] = {
                        "test": entries[idx],
                        "status": "error",
                        "detail": f"internal error: {exc}",
                        "duration_ms": 0.0,
                    }

    final_results = [r for r in results if r is not None]
    passed = sum(1 for r in final_results if r["status"] == "pass")
    failed = sum(1 for r in final_results if r["status"] == "fail")
    timeout = sum(1 for r in final_results if r["status"] == "timeout")
    error = sum(1 for r in final_results if r["status"] == "error")
    total = len(final_results)
    pass_rate = round(passed / total, 6) if total else 0.0

    report = {
        "sut": sut,
        "oracle": oracle,
        "sut_mode": "clickhouse-local" if is_clickhouse_binary(sut) else "direct",
        "tests_dir": tests_dir,
        "subset": os.path.abspath(args.subset),
        "limit": args.limit,
        "strict": args.strict,
        "timeout_seconds": args.timeout,
        "total": total,
        "passed": passed,
        "failed": failed,
        "timeout": timeout,
        "error": error,
        "pass_rate": pass_rate,
        "results": final_results,
    }
    out_path = os.path.abspath(args.out)
    out_dir = os.path.dirname(out_path)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
        fh.write("\n")

    if args.verbose:
        for r in final_results:
            ms = r.get("duration_ms", 0.0)
            print(f"[{r['status'].upper():7}] {r['test']} ({ms:.1f} ms)")
            if r["status"] == "fail":
                print(r.get("diff", "")[:1000])
            elif r["status"] == "error":
                print(f"  returncode={r.get('returncode')} {r.get('detail', '')}")
                if r.get("stderr"):
                    print("  stderr:", r["stderr"][:500])
            elif r["status"] == "timeout":
                print(f"  timed out after {r.get('timeout_seconds')}s")

    print(
        f"total={total} passed={passed} failed={failed} "
        f"timeout={timeout} error={error} pass_rate={pass_rate:.4f}"
    )
    print(f"wrote {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
