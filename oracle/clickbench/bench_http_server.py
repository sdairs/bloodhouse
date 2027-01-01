#!/usr/bin/env python3
"""Persistent HTTP server benchmark runner for ClickBench (0 ms startup overhead).

Starts either ``bloodhouse-server`` or ``clickhouse server`` against a scratch
database directory, waits for readiness (``GET /ping`` + ``SELECT 1``), runs
selected ClickBench queries over HTTP/1.1 keep-alive (``runs`` consecutive tries
per query matching official ClickBench hot methodology), checks parity against
``oracle_100m_ref/`` (reusing tie-aware comparison helpers from
``run_clickbench.py``), records exact per-query timings (min / median / run3 /
all runs) and peak RSS (``VmHWM`` from ``/proc/<pid>/status``), and cleanly
shuts down the server in ``finally`` and on ``SIGINT``/``SIGTERM``.

Uses only the Python 3 standard library.
"""

from __future__ import annotations

import argparse
import datetime
import http.client
import json
import os
import shlex
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.parse
from collections import Counter
from typing import Any

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import run_clickbench as rc  # noqa: E402


# ---------------------------------------------------------------------------
# System / process helpers
# ---------------------------------------------------------------------------

def pick_free_port(preferred: int = 0) -> int:
    """Return *preferred* if bindable on 127.0.0.1, else an ephemeral free port."""
    if preferred > 0:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(("127.0.0.1", preferred))
                return preferred
            except OSError:
                pass
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def read_proc_rss_mib(pid: int) -> tuple[float | None, float | None]:
    """Return (VmHWM_MiB, VmRSS_MiB) from /proc/<pid>/status, or (None, None)."""
    status_path = f"/proc/{pid}/status"
    vm_hwm_kb: int | None = None
    vm_rss_kb: int | None = None
    try:
        with open(status_path, "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if line.startswith("VmHWM:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        vm_hwm_kb = int(parts[1])
                elif line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        vm_rss_kb = int(parts[1])
    except OSError:
        return None, None
    hwm_mib = round(vm_hwm_kb / 1024.0, 3) if vm_hwm_kb is not None else None
    rss_mib = round(vm_rss_kb / 1024.0, 3) if vm_rss_kb is not None else None
    return hwm_mib, rss_mib


def write_clickhouse_server_config(
    cfg_dir: str,
    ch_db: str,
    http_port: int,
    tcp_port: int,
    interserver_port: int,
) -> str:
    """Write an isolated minimal ClickHouse server config without mutating ch_db metadata."""
    os.makedirs(cfg_dir, exist_ok=True)
    user_files_dir = os.path.join(cfg_dir, "user_files")
    format_schemas_dir = os.path.join(cfg_dir, "format_schemas")
    log_dir = os.path.join(cfg_dir, "logs")
    tmp_dir = os.path.join(ch_db, "tmp")
    os.makedirs(user_files_dir, exist_ok=True)
    os.makedirs(format_schemas_dir, exist_ok=True)
    os.makedirs(log_dir, exist_ok=True)
    os.makedirs(tmp_dir, exist_ok=True)

    # Ensure path ends with a single trailing slash as expected by ClickHouse.
    ch_path = os.path.abspath(ch_db).rstrip("/") + "/"
    tmp_path = os.path.abspath(tmp_dir).rstrip("/") + "/"
    access_path = os.path.join(os.path.abspath(ch_db), "access").rstrip("/") + "/"
    users_xml = os.path.join(cfg_dir, "users.xml")
    config_xml = os.path.join(cfg_dir, "config.xml")
    log_file = os.path.join(log_dir, "clickhouse-server.log")
    err_log_file = os.path.join(log_dir, "clickhouse-server.err.log")

    def xml_escape(val: str) -> str:
        return (
            val.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace('"', "&quot;")
        )

    config_text = f"""<clickhouse>
    <logger>
        <level>warning</level>
        <log>{xml_escape(log_file)}</log>
        <errorlog>{xml_escape(err_log_file)}</errorlog>
        <size>100M</size>
        <count>1</count>
    </logger>
    <listen_host>127.0.0.1</listen_host>
    <http_port>{http_port}</http_port>
    <tcp_port>{tcp_port}</tcp_port>
    <interserver_http_port>{interserver_port}</interserver_http_port>
    <path>{xml_escape(ch_path)}</path>
    <tmp_path>{xml_escape(tmp_path)}</tmp_path>
    <user_files_path>{xml_escape(user_files_dir + "/")}</user_files_path>
    <format_schema_path>{xml_escape(format_schemas_dir + "/")}</format_schema_path>
    <access_control_path>{xml_escape(access_path)}</access_control_path>
    <user_directories>
        <users_xml>
            <path>{xml_escape(users_xml)}</path>
        </users_xml>
        <local_directory>
            <path>{xml_escape(access_path)}</path>
        </local_directory>
    </user_directories>
    <default_profile>default</default_profile>
    <default_database>default</default_database>
    <max_concurrent_queries>100</max_concurrent_queries>
    <mark_cache_size>5368709120</mark_cache_size>
    <uncompressed_cache_size>0</uncompressed_cache_size>
    <mlock_executable>false</mlock_executable>
    <builtin_dictionaries_reload_interval>3600</builtin_dictionaries_reload_interval>
    <asynchronous_metrics_update_period_s>60</asynchronous_metrics_update_period_s>
</clickhouse>
"""
    users_text = """<clickhouse>
    <profiles>
        <default>
            <max_memory_usage>0</max_memory_usage>
        </default>
    </profiles>
    <users>
        <default>
            <password></password>
            <networks>
                <ip>127.0.0.1</ip>
                <ip>::1</ip>
            </networks>
            <profile>default</profile>
            <quota>default</quota>
            <access_management>1</access_management>
        </default>
    </users>
    <quotas>
        <default>
            <interval>
                <duration>3600</duration>
                <queries>0</queries>
                <errors>0</errors>
                <result_rows>0</result_rows>
                <read_rows>0</read_rows>
                <execution_time>0</execution_time>
            </interval>
        </default>
    </quotas>
</clickhouse>
"""
    with open(users_xml, "w", encoding="utf-8") as fh:
        fh.write(users_text)
    with open(config_xml, "w", encoding="utf-8") as fh:
        fh.write(config_text)
    return config_xml


class PersistentHttpClient:
    """HTTP/1.1 keep-alive client against 127.0.0.1:<port>."""

    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self._conn: http.client.HTTPConnection | None = None

    def _ensure_conn(self) -> http.client.HTTPConnection:
        if self._conn is None:
            self._conn = http.client.HTTPConnection(
                self.host, self.port, timeout=self.timeout
            )
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except OSError:
                pass
            self._conn = None

    def ping(self, timeout: float = 2.0) -> bool:
        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        try:
            conn.request("GET", "/ping", headers={"Connection": "close"})
            resp = conn.getresponse()
            _ = resp.read()
            return resp.status == 200
        except (OSError, http.client.HTTPException):
            return False
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def execute(
        self,
        sql: str,
        *,
        default_format: str = "TabSeparated",
        timeout: float | None = None,
        extra_params: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """POST SQL body over keep-alive HTTP and return status/ms/stdout/stderr."""
        req_timeout = self.timeout if timeout is None else timeout
        params = {"default_format": default_format}
        if extra_params:
            params.update(extra_params)
        target = "/?" + urllib.parse.urlencode(params)
        body = sql.encode("utf-8")
        headers = {
            "Content-Type": "text/plain; charset=utf-8",
            "Connection": "keep-alive",
        }

        last_exc: Exception | None = None
        for attempt in range(2):
            conn = self._ensure_conn()
            conn.timeout = req_timeout
            if conn.sock is not None:
                conn.sock.settimeout(req_timeout)
            t0 = time.perf_counter()
            try:
                conn.request("POST", target, body=body, headers=headers)
                resp = conn.getresponse()
                raw = resp.read()
                ms = round((time.perf_counter() - t0) * 1000.0, 3)
                conn_hdr = (resp.getheader("Connection") or "").lower()
                if resp.will_close or conn_hdr == "close":
                    self.close()
                text = raw.decode("utf-8", "replace")
                if resp.status == 200:
                    return {
                        "status": "ok",
                        "http_status": resp.status,
                        "ms": ms,
                        "stdout": text,
                        "stderr": "",
                    }
                return {
                    "status": "error",
                    "http_status": resp.status,
                    "ms": ms,
                    "stdout": "",
                    "stderr": text[:1000],
                }
            except (TimeoutError, socket.timeout) as exc:
                ms = round((time.perf_counter() - t0) * 1000.0, 3)
                self.close()
                return {
                    "status": "timeout",
                    "http_status": None,
                    "ms": ms,
                    "stdout": "",
                    "stderr": str(exc)[:500],
                }
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError) as exc:
                # Reconnect once if the server closed an idle keep-alive socket.
                last_exc = exc
                self.close()
                if attempt == 0:
                    continue
            except (OSError, http.client.HTTPException) as exc:
                ms = round((time.perf_counter() - t0) * 1000.0, 3)
                self.close()
                return {
                    "status": "error",
                    "http_status": None,
                    "ms": ms,
                    "stdout": "",
                    "stderr": str(exc)[:500],
                }
        return {
            "status": "error",
            "http_status": None,
            "ms": 0.0,
            "stdout": "",
            "stderr": str(last_exc)[:500] if last_exc else "connection closed",
        }


def execute_http_to_file(
    client: PersistentHttpClient,
    sql: str,
    out_path: str,
    timeout: float,
) -> dict[str, Any]:
    res = client.execute(sql, timeout=timeout)
    if res["status"] == "ok":
        with open(out_path, "w", encoding="utf-8", newline="") as fh:
            fh.write(res["stdout"])
    return {
        "status": res["status"],
        "ms": res["ms"],
        "stderr": res.get("stderr", "")[:500],
    }


def terminate_process(proc: subprocess.Popen[bytes] | None, label: str) -> None:
    if proc is None:
        return
    if proc.poll() is not None:
        return
    try:
        pgid = os.getpgid(proc.pid)
        os.killpg(pgid, signal.SIGTERM)
    except OSError:
        try:
            proc.terminate()
        except OSError:
            return
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return
        time.sleep(0.05)
    print(f"warning: {label} (pid={proc.pid}) did not exit on SIGTERM; sending SIGKILL", file=sys.stderr)
    try:
        pgid = os.getpgid(proc.pid)
        os.killpg(pgid, signal.SIGKILL)
    except OSError:
        try:
            proc.kill()
        except OSError:
            pass
    try:
        proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        pass


def tail_file(path: str, max_bytes: int = 4000) -> str:
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            if size > max_bytes:
                fh.seek(size - max_bytes)
            else:
                fh.seek(0)
            return fh.read().decode("utf-8", "replace")
    except OSError:
        return ""


def wait_for_ready(
    proc: subprocess.Popen[bytes],
    client: PersistentHttpClient,
    label: str,
    log_path: str,
    timeout_s: float = 60.0,
) -> float:
    """Wait until GET /ping returns 200 and SELECT 1 succeeds over HTTP."""
    t0 = time.perf_counter()
    deadline = time.monotonic() + timeout_s
    last_err = ""
    while time.monotonic() < deadline:
        rc_code = proc.poll()
        if rc_code is not None:
            tail = tail_file(log_path)
            raise RuntimeError(
                f"{label} exited prematurely with code {rc_code} during startup.\n{tail}"
            )
        if client.ping(timeout=1.0):
            res = client.execute("SELECT 1", timeout=5.0)
            if res["status"] == "ok" and res["stdout"].strip() == "1":
                return round((time.perf_counter() - t0) * 1000.0, 3)
            last_err = res.get("stderr") or f"unexpected SELECT 1 response: {res.get('stdout')!r}"
        time.sleep(0.05)
    tail = tail_file(log_path)
    raise RuntimeError(
        f"{label} did not become ready within {timeout_s:.1f}s (last_err={last_err}).\n{tail}"
    )


def verify_bounded_window_http(
    query: str,
    sut_limited_text: str,
    oracle_limited_text: str,
    schema_cols: list[str],
    *,
    client: PersistentHttpClient,
    oracle_bin: str,
    oracle_state: str,
    timeout: float,
    max_window_rows: int = 100_000,
) -> dict[str, Any] | None:
    """Bounded tie-window check querying SUT over HTTP and oracle via clickhouse local."""
    plan = rc.build_bounded_order_window_plan(query, schema_cols)
    if plan is None:
        return None
    boundary_res = rc.execute_query(oracle_bin, oracle_state, plan["boundary_sql"], timeout)
    if boundary_res.get("status") != "ok":
        return None
    boundary_rows = rc.parse_output(boundary_res.get("stdout", ""))
    if len(boundary_rows) != 1 or len(boundary_rows[0]) != 1:
        return None
    k_val = boundary_rows[0][0]
    k_lit = rc.format_order_literal(k_val)
    if k_lit is None:
        return None
    window_sql = rc.build_bounded_window_query(plan, k_lit)
    with tempfile.TemporaryDirectory(prefix="clickbench_http_win_") as win_dir:
        sut_win_path = os.path.join(win_dir, "sut_win.tsv")
        orc_win_path = os.path.join(win_dir, "orc_win.tsv")
        orc_res = rc.execute_query_to_file(
            oracle_bin, oracle_state, window_sql, timeout, orc_win_path
        )
        if orc_res.get("status") != "ok":
            return None
        sut_res = execute_http_to_file(client, window_sql, sut_win_path, timeout)
        if sut_res.get("status") != "ok":
            return None
        orc_win = rc._read_window_rows_file(orc_win_path, max_window_rows)
        sut_win = rc._read_window_rows_file(sut_win_path, max_window_rows)
        if orc_win is None or sut_win is None:
            return None
        verdict = rc.verify_bounded_window_outputs(
            plan,
            sut_limited_text,
            oracle_limited_text,
            k_val,
            "\n".join("\t".join(r) for r in sut_win),
            "\n".join("\t".join(r) for r in orc_win),
        )
    if verdict is None:
        return None
    return {"matched": True, "verdict": verdict, "diff": None}


def build_timing_summary(results: list[dict[str, Any]], prefix: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    med_vals = [
        float(r[f"{prefix}_ms"])
        for r in results
        if isinstance(r.get(f"{prefix}_ms"), (int, float))
        and not isinstance(r.get(f"{prefix}_ms"), bool)
    ]
    min_vals = [
        float(r[f"{prefix}_ms_min"])
        for r in results
        if isinstance(r.get(f"{prefix}_ms_min"), (int, float))
        and not isinstance(r.get(f"{prefix}_ms_min"), bool)
    ]
    run3_vals = [
        float(r[f"{prefix}_ms_run3"])
        for r in results
        if isinstance(r.get(f"{prefix}_ms_run3"), (int, float))
        and not isinstance(r.get(f"{prefix}_ms_run3"), bool)
    ]
    if med_vals:
        out["count"] = len(med_vals)
        out["min_ms"] = round(min(med_vals), 3)
        out["median_ms"] = round(statistics.median(med_vals), 3)
        out["max_ms"] = round(max(med_vals), 3)
        out["total_ms"] = round(sum(med_vals), 3)
    if min_vals:
        out["total_min_ms"] = round(sum(min_vals), 3)
        out["min_of_min_ms"] = round(min(min_vals), 3)
        out["median_of_min_ms"] = round(statistics.median(min_vals), 3)
    if run3_vals:
        out["total_run3_ms"] = round(sum(run3_vals), 3)
        out["min_of_run3_ms"] = round(min(run3_vals), 3)
        out["median_of_run3_ms"] = round(statistics.median(run3_vals), 3)
    return out


# ---------------------------------------------------------------------------
# CLI / main
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Persistent HTTP server ClickBench runner (bloodhouse-server or clickhouse server)."
    )
    p.add_argument(
        "--role",
        choices=["bloodhouse", "clickhouse"],
        required=True,
        help="Server binary type to launch and benchmark",
    )
    p.add_argument("--binary", required=True, help="Path to bloodhouse-server or clickhouse binary")
    p.add_argument("--db-dir", required=True, help="Scratch database directory (never pass source ch_100m_db)")
    p.add_argument("--port", type=int, default=0, help="Preferred HTTP port (0 = ephemeral)")
    p.add_argument("--tcp-port", type=int, default=0, help="Preferred ClickHouse TCP port (0 = ephemeral)")
    p.add_argument(
        "--interserver-port",
        type=int,
        default=0,
        help="Preferred ClickHouse interserver HTTP port (0 = ephemeral)",
    )
    p.add_argument("--server-args", default="", help="Extra CLI args for bloodhouse-server")
    p.add_argument("--queries", default="all", help="Comma-separated query indices or 'all'")
    p.add_argument("--runs", type=int, default=3, help="Consecutive tries per query (default: 3)")
    p.add_argument("--timeout", type=float, default=600.0, help="Per-query HTTP timeout seconds")
    p.add_argument("--startup-timeout", type=float, default=60.0, help="Server readiness timeout seconds")
    p.add_argument("--warmup-queries", default="", help="Optional comma-separated warmup query indices before timing")
    p.add_argument("--codec", default="zstd_t64", help="Codec label recorded in report JSON")
    p.add_argument("--mode", default="inmem", help="Mode label recorded in report JSON")
    p.add_argument("--label", default="", help="Report label")
    p.add_argument("--scale", default="100m", help="Scale label for oracle cache (default: 100m)")
    p.add_argument("--oracle-cache-dir", default=None, help="Precomputed oracle ref dir (oracle_100m_ref)")
    p.add_argument("--oracle-bin", default=None, help="clickhouse binary for tie-window fallback verification")
    p.add_argument("--oracle-state-dir", default=None, help="Scratch ClickHouse DB for tie-window fallback")
    p.add_argument("--create-sql", default=rc.DEFAULT_CREATE_SQL, help="ClickBench create.sql path")
    p.add_argument("--queries-sql", default=rc.DEFAULT_QUERIES_SQL, help="ClickBench queries.sql path")
    p.add_argument("--verify-row-count", type=int, default=0, help="If > 0, assert SELECT COUNT(*) FROM hits equals N")
    p.add_argument("--check-table", action="store_true", help="Run CHECK TABLE hits after startup")
    p.add_argument("--init-sql-file", default=None, help="Execute SQL file via HTTP after startup and exit (init mode)")
    p.add_argument("--log-dir", default=None, help="Directory for server logs and generated CH config")
    p.add_argument("--out", default=None, help="Output JSON report path")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.runs < 1:
        print("error: --runs must be >= 1", file=sys.stderr)
        return 2
    if not os.path.isfile(args.binary) or not os.access(args.binary, os.X_OK):
        print(f"error: server binary not executable: {args.binary}", file=sys.stderr)
        return 2
    if not os.path.isdir(args.db_dir):
        if args.init_sql_file:
            os.makedirs(args.db_dir, exist_ok=True)
        else:
            print(f"error: db dir not found: {args.db_dir}", file=sys.stderr)
            return 2

    # Safety guard: refuse to start ClickHouse server directly against source ch_100m_db.
    real_db = os.path.realpath(args.db_dir)
    if os.path.basename(real_db) == "ch_100m_db" or os.path.basename(real_db) == "bh_100m_db":
        print(f"error: refusing to run server directly against source DB: {real_db}", file=sys.stderr)
        return 2

    create_sql_text = open(args.create_sql, "r", encoding="utf-8").read()
    schema_cols = [name for name, _ in rc.parse_schema_columns(create_sql_text)]
    all_queries = rc.load_queries(args.queries_sql)
    try:
        selected = rc.select_queries(all_queries, args.queries)
        warmup_selected = (
            rc.select_queries(all_queries, args.warmup_queries)
            if args.warmup_queries.strip()
            else []
        )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    oracle_cache: dict[int, dict[str, Any]] = {}
    oracle_cache_summary: str | None = None
    oracle_version = None
    oracle_version_info: dict[str, Any] = {}
    if not args.init_sql_file:
        oracle_binary = args.binary if args.role == "clickhouse" else args.oracle_bin
        if oracle_binary:
            try:
                oracle_version = rc.get_oracle_version(oracle_binary, args.timeout)
            except ValueError as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 2
    if args.oracle_cache_dir and not args.init_sql_file:
        if not os.path.isdir(args.oracle_cache_dir):
            print(f"error: oracle cache dir not found: {args.oracle_cache_dir}", file=sys.stderr)
            return 2
        oracle_cache, oracle_meta, oracle_cache_summary = rc.load_oracle_cache(
            args.oracle_cache_dir, args.scale
        )
        cached_scale = oracle_meta.get("scale")
        if isinstance(cached_scale, str) and cached_scale != args.scale:
            print(
                f"error: oracle cache {args.oracle_cache_dir} is for scale "
                f"{cached_scale!r}, not {args.scale!r}",
                file=sys.stderr,
            )
            return 2
        oracle_version_info = rc.oracle_cache_version_info(
            args.oracle_cache_dir, oracle_meta, oracle_version
        )

    http_port = pick_free_port(args.port)
    tcp_port = pick_free_port(args.tcp_port) if args.role == "clickhouse" else 0
    interserver_port = pick_free_port(args.interserver_port) if args.role == "clickhouse" else 0
    # Guard against accidental collision between CH ports when auto-picking.
    if args.role == "clickhouse":
        while tcp_port == http_port:
            tcp_port = pick_free_port(0)
        while interserver_port in (http_port, tcp_port):
            interserver_port = pick_free_port(0)

    tmp_cfg_dir = None
    if args.log_dir:
        work_dir = os.path.abspath(args.log_dir)
        os.makedirs(work_dir, exist_ok=True)
    else:
        tmp_cfg_dir = tempfile.mkdtemp(prefix=f"bh_http_{args.role}_")
        work_dir = tmp_cfg_dir

    server_log = os.path.join(work_dir, f"{args.role}_server.log")
    if args.role == "bloodhouse":
        extra = shlex.split(args.server_args or "")
        cmd = [
            args.binary,
            "--host", "127.0.0.1",
            "--port", str(http_port),
            "--path", os.path.abspath(args.db_dir),
            "--format", "TabSeparated",
        ] + extra
    else:
        cfg_xml = write_clickhouse_server_config(
            work_dir,
            args.db_dir,
            http_port=http_port,
            tcp_port=tcp_port,
            interserver_port=interserver_port,
        )
        pid_file = os.path.join(work_dir, "clickhouse.pid")
        cmd = [
            args.binary,
            "server",
            f"--config-file={cfg_xml}",
            f"--pid-file={pid_file}",
        ]

    proc: subprocess.Popen[bytes] | None = None
    client = PersistentHttpClient("127.0.0.1", http_port, args.timeout)
    stop_requested = False
    pid_file_path = os.path.join(work_dir, "clickhouse.pid") if args.role == "clickhouse" else None

    def resolve_metric_pid() -> int:
        if pid_file_path and os.path.isfile(pid_file_path):
            try:
                raw = open(pid_file_path, "r", encoding="utf-8").read().strip()
                if raw.isdigit():
                    return int(raw)
            except OSError:
                pass
        assert proc is not None
        return proc.pid

    def _handle_signal(signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True
        terminate_process(proc, f"{args.role} server")
        raise KeyboardInterrupt(f"signal {signum}")

    prev_sigterm = signal.signal(signal.SIGTERM, _handle_signal)
    prev_sigint = signal.signal(signal.SIGINT, _handle_signal)

    metric = "sut_ms" if args.role == "bloodhouse" else "oracle_ms"
    prefix = "sut" if args.role == "bloodhouse" else "oracle"
    label = args.label or f"{args.role}_server_{args.mode}_{args.codec}"
    results: list[dict[str, Any]] = []
    startup_ms: float | None = None
    peak_rss_mib: float | None = None
    exit_code = 0

    try:
        print(
            f"==> Starting {args.role} server on http://127.0.0.1:{http_port} "
            f"(db={args.db_dir})",
            flush=True,
        )
        proc_env = rc.utc_env()
        if args.role == "clickhouse":
            # Disable ClickHouse watchdog fork so proc.pid is the real server worker
            # for exact VmHWM/VmRSS tracking and direct signal cleanup.
            proc_env["CLICKHOUSE_WATCHDOG_ENABLE"] = "0"
        with open(server_log, "wb") as log_fh:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=log_fh,
                stderr=subprocess.STDOUT,
                env=proc_env,
                start_new_session=True,
            )
        startup_ms = wait_for_ready(
            proc,
            client,
            f"{args.role} server",
            server_log,
            timeout_s=args.startup_timeout,
        )
        metric_pid = resolve_metric_pid()
        hwm_start, rss_start = read_proc_rss_mib(metric_pid)
        print(
            f"==> {args.role} server ready in {startup_ms:.1f} ms "
            f"(pid={metric_pid}, port={http_port}, VmHWM={hwm_start} MiB, VmRSS={rss_start} MiB)",
            flush=True,
        )

        if args.init_sql_file:
            sql_text = open(args.init_sql_file, "r", encoding="utf-8").read()
            res = client.execute(sql_text, timeout=args.timeout)
            if res["status"] != "ok":
                print(
                    f"error: init SQL failed ({res.get('http_status')}): {res.get('stderr')}",
                    file=sys.stderr,
                )
                return 1
            print(f"==> Executed init SQL {args.init_sql_file} in {res['ms']:.1f} ms", flush=True)
            return 0

        if args.verify_row_count > 0:
            cnt_sql = "SELECT COUNT(*) FROM hits" if args.role == "bloodhouse" else "SELECT count() FROM hits"
            res = client.execute(cnt_sql, timeout=60.0)
            got = res.get("stdout", "").strip()
            if res["status"] != "ok" or got != str(args.verify_row_count):
                print(
                    f"error: {args.role} row count mismatch: got={got!r} "
                    f"expected={args.verify_row_count} stderr={res.get('stderr')!r}",
                    file=sys.stderr,
                )
                return 1
            print(f"==> {args.role} verified row count: {got}", flush=True)

        if args.check_table:
            res = client.execute("CHECK TABLE hits", timeout=120.0)
            got = res.get("stdout", "").strip()
            if res["status"] != "ok" or got != "1":
                print(
                    f"error: {args.role} CHECK TABLE hits failed: got={got!r} "
                    f"stderr={res.get('stderr')!r}",
                    file=sys.stderr,
                )
                return 1
            print(f"==> {args.role} CHECK TABLE hits = {got}", flush=True)

        if warmup_selected:
            print(
                f"==> Warming up {args.role} server with {len(warmup_selected)} queries",
                flush=True,
            )
            for idx, sql in warmup_selected:
                _ = client.execute(sql, timeout=args.timeout)

        print(
            f"==> Running {len(selected)} queries x {args.runs} tries over HTTP "
            f"({label}, keep-alive)",
            flush=True,
        )
        for idx, sql in selected:
            if stop_requested:
                break
            qid = f"Q{idx}"
            run_ms: list[float] = []
            run_statuses: list[str] = []
            last_res: dict[str, Any] = {}
            q_hwm: float | None = None
            q_rss: float | None = None
            for _r in range(args.runs):
                res = client.execute(sql, timeout=args.timeout)
                last_res = res
                run_statuses.append(res["status"])
                if res["status"] == "ok":
                    run_ms.append(float(res["ms"]))
                hwm_now, rss_now = read_proc_rss_mib(resolve_metric_pid())
                if hwm_now is not None:
                    q_hwm = hwm_now if q_hwm is None else max(q_hwm, hwm_now)
                if rss_now is not None:
                    q_rss = rss_now
                if res["status"] != "ok":
                    break

            all_ok = len(run_statuses) == args.runs and all(s == "ok" for s in run_statuses)
            entry: dict[str, Any] = {
                "id": qid,
                "query_index": idx,
                "sql": sql,
                "status": "fail",
                "verdict": "mismatch",
                "diff": None,
                "runs_ms": [round(v, 3) for v in run_ms],
                f"{prefix}_ms": round(statistics.median(run_ms), 3) if run_ms else None,
                f"{prefix}_ms_min": round(min(run_ms), 3) if run_ms else None,
                f"{prefix}_ms_max": round(max(run_ms), 3) if run_ms else None,
                f"{prefix}_ms_run3": round(run_ms[-1], 3) if run_ms else None,
                f"{prefix}_peak_rss_mib": q_hwm,
                f"{prefix}_rss_mib": q_rss,
            }
            if q_hwm is not None:
                peak_rss_mib = q_hwm if peak_rss_mib is None else max(peak_rss_mib, q_hwm)

            if not all_ok:
                bad_status = next((s for s in run_statuses if s != "ok"), "error")
                if bad_status == "timeout":
                    entry["status"] = "timeout"
                    entry["verdict"] = "timeout"
                else:
                    entry["status"] = "error"
                    entry["verdict"] = f"{prefix}_error"
                entry["diff"] = last_res.get("stderr", "")[:1000]
            elif args.role == "clickhouse" or not oracle_cache:
                entry["status"] = "pass"
                entry["verdict"] = "oracle_only" if args.role == "clickhouse" else "unverified"
                entry["rows"] = len(rc.parse_output(last_res.get("stdout", "")))
            else:
                if idx not in oracle_cache:
                    entry["status"] = "error"
                    entry["verdict"] = "missing_oracle_ref"
                    entry["diff"] = f"query index {idx} missing from {args.oracle_cache_dir}"
                else:
                    oracle_text = oracle_cache[idx]["stdout"]
                    sut_text = last_res.get("stdout", "")
                    cmp_res = rc.compare_outputs(sql, sut_text, oracle_text, schema_cols)
                    if not cmp_res["matched"] and args.oracle_bin and args.oracle_state_dir:
                        bounded = verify_bounded_window_http(
                            sql,
                            sut_text,
                            oracle_text,
                            schema_cols,
                            client=client,
                            oracle_bin=args.oracle_bin,
                            oracle_state=args.oracle_state_dir,
                            timeout=args.timeout,
                        )
                        if bounded is not None:
                            cmp_res = bounded
                    if not cmp_res["matched"] and args.oracle_bin and args.oracle_state_dir:
                        full_sql = rc.strip_limit_offset(sql)
                        if full_sql is not None and full_sql != sql:
                            with tempfile.TemporaryDirectory(prefix="clickbench_http_full_") as full_dir:
                                sut_full_path = os.path.join(full_dir, "sut_full.tsv")
                                orc_full_path = os.path.join(full_dir, "oracle_full.tsv")
                                orc_full = rc.execute_query_to_file(
                                    args.oracle_bin,
                                    args.oracle_state_dir,
                                    full_sql,
                                    args.timeout,
                                    orc_full_path,
                                )
                                sut_full = execute_http_to_file(
                                    client,
                                    full_sql,
                                    sut_full_path,
                                    args.timeout,
                                )
                                if (
                                    orc_full["status"] == "ok"
                                    and sut_full["status"] == "ok"
                                ):
                                    verdict = rc.verify_with_full_results_streamed(
                                        sql,
                                        sut_text,
                                        oracle_text,
                                        sut_full_path,
                                        orc_full_path,
                                        full_dir,
                                        schema_cols,
                                    )
                                    if verdict is not None:
                                        cmp_res = {
                                            "matched": True,
                                            "verdict": verdict,
                                            "diff": None,
                                        }
                    entry["status"] = "pass" if cmp_res["matched"] else "fail"
                    entry["verdict"] = cmp_res["verdict"]
                    entry["diff"] = cmp_res.get("diff")
                    entry["rows"] = len(rc.parse_output(sut_text))
                    if "sut_rows" in cmp_res:
                        entry["sut_rows"] = cmp_res["sut_rows"]
                        entry["oracle_rows"] = cmp_res["oracle_rows"]

            if entry["status"] != "pass":
                exit_code = 1
            results.append(entry)
            runs_str = ",".join(f"{v:.1f}" for v in run_ms)
            rss_str = f" VmHWM={q_hwm:.0f}MiB" if q_hwm is not None else ""
            print(
                f"{qid} {entry['status']} ({entry['verdict']}) "
                f"min={entry[f'{prefix}_ms_min']}ms med={entry[f'{prefix}_ms']}ms "
                f"r3={entry[f'{prefix}_ms_run3']}ms [{runs_str}]{rss_str}",
                flush=True,
            )

        hwm_end, _ = read_proc_rss_mib(resolve_metric_pid())
        if hwm_end is not None:
            peak_rss_mib = hwm_end if peak_rss_mib is None else max(peak_rss_mib, hwm_end)

    finally:
        client.close()
        terminate_process(proc, f"{args.role} server")
        signal.signal(signal.SIGTERM, prev_sigterm)
        signal.signal(signal.SIGINT, prev_sigint)
        if tmp_cfg_dir:
            shutil.rmtree(tmp_cfg_dir, ignore_errors=True)

    verdict_counts = Counter(r["verdict"] for r in results)
    summary = {
        "total": len(results),
        "passed": sum(1 for r in results if r["status"] == "pass"),
        "failed": sum(1 for r in results if r["status"] == "fail"),
        "errors": sum(1 for r in results if r["status"] == "error"),
        "timeouts": sum(1 for r in results if r["status"] == "timeout"),
        "verdicts": dict(sorted(verdict_counts.items())),
    }
    timing_stats = build_timing_summary(results, prefix)
    report: dict[str, Any] = {
        "label": label,
        "engine": "server",
        "role": args.role,
        "codec": args.codec,
        "mode": args.mode,
        "metric": metric,
        "runs": args.runs,
        "binary": args.binary,
        "server_args": shlex.split(args.server_args or "") if args.role == "bloodhouse" else [],
        "http_port": http_port,
        "startup_ms": startup_ms,
        "peak_rss_mib": peak_rss_mib,
        "oracle_cache_dir": args.oracle_cache_dir if args.role == "bloodhouse" else None,
        "oracle_cache_summary": oracle_cache_summary if args.role == "bloodhouse" else None,
        "oracle_version": oracle_version,
        **oracle_version_info,
        "summary": summary,
        "timings": {prefix: timing_stats} if timing_stats else {},
        "results": results,
        "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }
    if args.out:
        rc._write_report(args.out, report)
    print(
        f"[{label}] engine=server queries={summary['total']} "
        f"passed={summary['passed']}/{summary['total']} "
        f"total_min_ms={timing_stats.get('total_min_ms')} "
        f"total_median_ms={timing_stats.get('total_ms')} "
        f"total_run3_ms={timing_stats.get('total_run3_ms')} "
        f"peak_rss_mib={peak_rss_mib}",
        flush=True,
    )
    if summary["total"] == 0 or summary["passed"] != summary["total"]:
        return 1
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
