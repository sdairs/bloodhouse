#!/usr/bin/env python3
"""Phase 11 live `:8123` HTTP end-to-end test suite for `bloodhouse-server`.

Self-contained live HTTP suite exercising the release `bloodhouse-server` binary
across all 16 Phase 11 acceptance scenarios:

  1. Multi-DB routing (`?database=`, `X-ClickHouse-Database`, `currentDatabase()`,
     unknown database -> 404 + Code 81).
  2. Live `now()` / `today()` wall clock (`toUnixTimestamp(now())`, advancing).
  3. `version()`, `timezone()`, advancing `uptime()`.
  4. HTTP compression both directions (gzip/zstd requests & responses, curl --compressed).
  5. ClickHouse native LZ4 25-byte block framing (`compress=1` / `decompress=1`).
  6. > 10 MiB POST bulk TabSeparated ingest.
  7. Chunked streaming (`Outcome.Pull`) first byte before completion; buffered
     `wait_end_of_query=1` keep-alive with `Content-Length` and summary.
  8. True concurrency & fast control plane (`/ping`, `system.processes`,
     `SELECT 1` all < 50 ms while heavy queries run).
  9. `KILL QUERY ... TEST / SYNC / ASYNC` -> cancelled client sees Code 394.
 10. Mid-stream TCP disconnect cancellation (`Exchange.on_close`).
 11. `max_execution_time` timeout -> Code 159.
 12. `max_memory_usage` and `--max-server-memory-usage` -> Code 241.
 13. `readonly=1` -> 403 + Code 164; unknown setting -> 400 + Code 115;
     diagnostic headers checked on responses.
 14. `ServerExternalFiles` default denial & `--user-files-path` sandbox.
 15. All 13 `system.*` tables and structured JSON stderr logging.
 16. `SIGTERM` clean drain and Python `clickhouse-connect` full interop.

Run with the project's Python venv (which has `clickhouse-connect`, `zstandard`,
and `lz4` installed):

  /home/al/bloodhouse/.venv/bin/python oracle/http/test_http_phase11.py \
      --server-bin /home/al/bloodhouse/dist/bloodhouse-server

Exits 0 only when all 16 scenarios pass.
"""

from __future__ import annotations

import argparse
import gzip
import http.client
import json
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

try:
    import clickhouse_connect
    import zstandard
except ImportError as exc:  # pragma: no cover - environment guard
    print(
        "ERROR: missing Python dependency (%s). Run this suite with "
        "/home/al/bloodhouse/.venv/bin/python" % exc,
        file=sys.stderr,
    )
    sys.exit(2)


SCRIPT_REPO_ROOT = os.path.dirname(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
)
EXPECTED_VERSION = "27.1.1.1793"
CURL_BIN = "curl"


def default_server_bin() -> str:
    """Resolve `<repo_root>/dist/bloodhouse-server`.

    From a linked worktree the build output commonly lives in the main checkout;
    fall back to the main worktree (git common dir parent) when the local
    worktree has no `dist/bloodhouse-server`.
    """
    local = os.path.join(SCRIPT_REPO_ROOT, "dist", "bloodhouse-server")
    if os.path.isfile(local):
        return local
    try:
        common = subprocess.check_output(
            ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
            cwd=SCRIPT_REPO_ROOT,
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        main_root = os.path.dirname(common)
        candidate = os.path.join(main_root, "dist", "bloodhouse-server")
        if os.path.isfile(candidate):
            return candidate
    except (OSError, subprocess.SubprocessError):
        pass
    return local


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_for_server(port: int, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    last_error = ""
    while time.monotonic() < deadline:
        try:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1.0)
            try:
                conn.request("GET", "/ping")
                resp = conn.getresponse()
                body = resp.read()
                if resp.status == 200 and body.strip() == b"Ok.":
                    return
                last_error = f"status={resp.status} body={body[:80]!r}"
            finally:
                conn.close()
        except OSError as exc:
            last_error = repr(exc)
        time.sleep(0.05)
    raise RuntimeError(
        f"bloodhouse-server did not become ready on port {port} within {timeout}s ({last_error})"
    )


class ServerProcess:
    """Managed `bloodhouse-server` child process with captured stderr logging."""

    def __init__(
        self,
        server_bin: str,
        data_dir: str,
        stderr_path: str,
        extra_args: list[str] | None = None,
        timeout: float = 10.0,
    ) -> None:
        self.port = find_free_port()
        self.data_dir = data_dir
        self.stderr_path = stderr_path
        os.makedirs(data_dir, exist_ok=True)
        cmd = [
            server_bin,
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--path",
            data_dir,
            "--http-workers",
            "4",
            "--threads",
            "2",
            "--merge-threads",
            "1",
            "--slow-query-ms",
            "50",
        ]
        if extra_args:
            cmd.extend(extra_args)
        self.cmd = cmd
        self._stderr_fh = open(stderr_path, "wb")
        self.proc = subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=self._stderr_fh,
        )
        try:
            wait_for_server(self.port, timeout=timeout)
        except Exception as exc:
            self._stderr_fh.flush()
            text = self.stderr_text()
            self.stop_force()
            raise RuntimeError(
                f"failed to start {' '.join(cmd)}: {exc}\n--- server stderr ---\n{text[-4000:]}"
            ) from exc

    def stderr_text(self) -> str:
        if self._stderr_fh is not None:
            try:
                self._stderr_fh.flush()
            except OSError:
                pass
        try:
            with open(self.stderr_path, "r", encoding="utf-8", errors="replace") as fh:
                return fh.read()
        except OSError:
            return ""

    def stop_clean(self, timeout: float = 5.0) -> tuple[int | None, float]:
        """Send SIGTERM and wait up to `timeout`; returns (returncode, elapsed)."""
        if self.proc.poll() is not None:
            rc = self.proc.returncode
            self._close()
            return rc, 0.0
        start = time.monotonic()
        self.proc.send_signal(signal.SIGTERM)
        try:
            rc = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
            rc = None
        elapsed = time.monotonic() - start
        self._close()
        return rc, elapsed

    def stop_force(self) -> None:
        if self.proc.poll() is None:
            try:
                self.proc.terminate()
                self.proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
            except OSError:
                pass
        self._close()

    def _close(self) -> None:
        if self._stderr_fh is not None:
            try:
                self._stderr_fh.close()
            except OSError:
                pass
            self._stderr_fh = None


def start_server(
    server_bin: str,
    tmp_root: str,
    name: str,
    extra_args: list[str] | None = None,
) -> ServerProcess:
    base = os.path.join(tmp_root, name)
    os.makedirs(base, exist_ok=True)
    return ServerProcess(
        server_bin=server_bin,
        data_dir=os.path.join(base, "data"),
        stderr_path=os.path.join(base, "stderr.log"),
        extra_args=extra_args,
    )


@dataclass
class HttpResult:
    status: int
    headers: dict[str, str]
    body: bytes
    method: str
    path: str


def _short(value: str, limit: int = 280) -> str:
    if len(value) <= limit:
        return value
    return value[:limit] + "…"


def describe_result(res: HttpResult) -> str:
    body_preview = repr(res.body[:600])
    if len(res.body) > 600:
        body_preview += f"… ({len(res.body)} bytes total)"
    return (
        f"request={res.method} {_short(res.path)}; "
        f"status={res.status}; headers={res.headers}; body={body_preview}"
    )


def query_path(sql: str, **params: object) -> str:
    parts = ["query=" + urllib.parse.quote(sql, safe="")]
    for key, value in params.items():
        parts.append(
            f"{urllib.parse.quote(str(key), safe='')}="
            f"{urllib.parse.quote(str(value), safe='')}"
        )
    return "/?" + "&".join(parts)


def http_request(
    port: int,
    method: str,
    path: str,
    body: bytes = b"",
    headers: dict[str, str] | None = None,
    timeout: float = 30.0,
) -> HttpResult:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return HttpResult(
            status=resp.status,
            headers=hdrs,
            body=data,
            method=method,
            path=path,
        )
    except Exception as exc:
        raise RuntimeError(
            f"HTTP request failed: {method} http://127.0.0.1:{port}{_short(path)}: {exc!r}"
        ) from exc
    finally:
        conn.close()


def query_request(
    port: int,
    sql: str,
    *,
    method: str = "GET",
    body: bytes = b"",
    headers: dict[str, str] | None = None,
    timeout: float = 30.0,
    **params: object,
) -> HttpResult:
    return http_request(
        port,
        method,
        query_path(sql, **params),
        body=body,
        headers=headers,
        timeout=timeout,
    )


def check_success_headers(res: HttpResult, expected_format: str | None = None) -> None:
    h = res.headers
    if not h.get("x-clickhouse-query-id"):
        raise AssertionError(
            f"missing/non-empty X-ClickHouse-Query-Id; {describe_result(res)}"
        )
    fmt = h.get("x-clickhouse-format")
    if not fmt:
        raise AssertionError(f"missing X-ClickHouse-Format; {describe_result(res)}")
    if expected_format is not None and fmt != expected_format:
        raise AssertionError(
            f"X-ClickHouse-Format expected {expected_format!r}, got {fmt!r}; {describe_result(res)}"
        )
    summary_raw = h.get("x-clickhouse-summary")
    if not summary_raw:
        raise AssertionError(f"missing X-ClickHouse-Summary; {describe_result(res)}")
    try:
        summary = json.loads(summary_raw)
    except json.JSONDecodeError as exc:
        raise AssertionError(
            f"invalid X-ClickHouse-Summary JSON {summary_raw!r}: {exc}"
        ) from exc
    for key in (
        "read_rows",
        "read_bytes",
        "written_rows",
        "written_bytes",
        "result_rows",
        "result_bytes",
    ):
        if key not in summary:
            raise AssertionError(
                f"X-ClickHouse-Summary missing {key!r}: {summary_raw!r}; {describe_result(res)}"
            )
    if h.get("x-clickhouse-timezone") != "UTC":
        raise AssertionError(
            f"X-ClickHouse-Timezone expected 'UTC', got {h.get('x-clickhouse-timezone')!r}; {describe_result(res)}"
        )
    if h.get("x-clickhouse-server-display-name") != "bloodhouse":
        raise AssertionError(
            "X-ClickHouse-Server-Display-Name expected 'bloodhouse', got "
            f"{h.get('x-clickhouse-server-display-name')!r}; {describe_result(res)}"
        )


def expect_ok(
    res: HttpResult,
    label: str | None = None,
    expected_format: str | None = None,
) -> HttpResult:
    if res.status != 200:
        raise AssertionError(
            f"{label or 'query'}: expected HTTP 200, got {res.status}; {describe_result(res)}"
        )
    check_success_headers(res, expected_format)
    return res


def expect_error(
    res: HttpResult,
    expected_status: int,
    expected_code: int,
    label: str | None = None,
) -> HttpResult:
    prefix = label or "query"
    if res.status != expected_status:
        raise AssertionError(
            f"{prefix}: expected HTTP {expected_status} with Code {expected_code}, "
            f"got HTTP {res.status}; {describe_result(res)}"
        )
    h = res.headers
    code_hdr = h.get("x-clickhouse-exception-code")
    if code_hdr != str(expected_code):
        raise AssertionError(
            f"{prefix}: expected X-ClickHouse-Exception-Code: {expected_code}, "
            f"got {code_hdr!r}; {describe_result(res)}"
        )
    if not h.get("x-clickhouse-query-id"):
        raise AssertionError(
            f"{prefix}: missing X-ClickHouse-Query-Id on error; {describe_result(res)}"
        )
    if h.get("x-clickhouse-timezone") != "UTC":
        raise AssertionError(
            f"{prefix}: X-ClickHouse-Timezone expected 'UTC' on error, got "
            f"{h.get('x-clickhouse-timezone')!r}; {describe_result(res)}"
        )
    if h.get("x-clickhouse-server-display-name") != "bloodhouse":
        raise AssertionError(
            f"{prefix}: X-ClickHouse-Server-Display-Name expected 'bloodhouse' on error, got "
            f"{h.get('x-clickhouse-server-display-name')!r}; {describe_result(res)}"
        )
    text = res.body.decode("utf-8", errors="replace")
    if f"Code: {expected_code}" not in text:
        raise AssertionError(
            f"{prefix}: response body missing 'Code: {expected_code}'; {describe_result(res)}"
        )
    return res


def run_subchecks(checks: list[tuple[str, Callable[[], None]]]) -> None:
    failures: list[str] = []
    for label, fn in checks:
        try:
            fn()
        except Exception as exc:  # noqa: BLE001 - collected per-scenario
            detail = f"{label}: {type(exc).__name__}: {exc}"
            if not isinstance(exc, AssertionError):
                detail += "\n" + traceback.format_exc()
            failures.append(detail)
    if failures:
        raise AssertionError(" || ".join(failures))


@dataclass
class TestContext:
    server_bin: str
    tmp_root: str
    main_server: ServerProcess


# ==============================================================================
# Scenario 1: Multi-DB Routing
# ==============================================================================


def scenario_1(ctx: TestContext) -> None:
    port = ctx.main_server.port
    expect_ok(
        http_request(port, "POST", "/", body=b"CREATE DATABASE mydb"),
        "CREATE DATABASE mydb",
    )
    expect_ok(
        http_request(
            port,
            "POST",
            "/?database=mydb",
            body=b"CREATE TABLE p11_mydb_t (id UInt64, s String) ENGINE = MergeTree ORDER BY id",
        ),
        "CREATE TABLE in mydb",
    )
    expect_ok(
        http_request(
            port,
            "POST",
            "/?database=mydb",
            body=b"INSERT INTO p11_mydb_t VALUES (1, 'a'), (2, 'b')",
        ),
        "INSERT into mydb",
    )

    expected = b"1\ta\n2\tb\n"
    res = query_request(
        port, "SELECT id, s FROM p11_mydb_t ORDER BY id", database="mydb"
    )
    expect_ok(res, "SELECT mydb via ?database=mydb")
    if res.body != expected:
        raise AssertionError(
            f"mydb query body expected {expected!r}, got {res.body!r}; {describe_result(res)}"
        )

    res = query_request(
        port,
        "SELECT id, s FROM p11_mydb_t ORDER BY id",
        headers={"X-ClickHouse-Database": "mydb"},
    )
    expect_ok(res, "SELECT mydb via X-ClickHouse-Database")
    if res.body != expected:
        raise AssertionError(
            f"mydb header-route body expected {expected!r}, got {res.body!r}; {describe_result(res)}"
        )

    res = query_request(port, "SELECT currentDatabase()", database="mydb")
    expect_ok(res, "currentDatabase() via ?database=mydb")
    if res.body != b"mydb\n":
        raise AssertionError(
            f"currentDatabase() with ?database=mydb expected b'mydb\\n', got {res.body!r}; {describe_result(res)}"
        )

    res = query_request(
        port,
        "SELECT currentDatabase()",
        headers={"X-ClickHouse-Database": "mydb"},
    )
    expect_ok(res, "currentDatabase() via header")
    if res.body != b"mydb\n":
        raise AssertionError(
            f"currentDatabase() with X-ClickHouse-Database expected b'mydb\\n', got {res.body!r}; {describe_result(res)}"
        )

    res = query_request(port, "SELECT currentDatabase()")
    expect_ok(res, "currentDatabase() default")
    if res.body != b"default\n":
        raise AssertionError(
            f"currentDatabase() default expected b'default\\n', got {res.body!r}; {describe_result(res)}"
        )

    res = query_request(port, "SELECT 1", database="no_such_db")
    expect_error(res, 404, 81, "unknown ?database=no_such_db")


# ==============================================================================
# Scenario 2: Live now() / today() Wall Clock
# ==============================================================================


def scenario_2(ctx: TestContext) -> None:
    port = ctx.main_server.port
    res = query_request(port, "SELECT toUnixTimestamp(now()), today()")
    expect_ok(res, "SELECT toUnixTimestamp(now()), today()")
    lines = res.body.decode("utf-8", errors="replace").strip().splitlines()
    if len(lines) != 1:
        raise AssertionError(f"expected 1 row, got {lines!r}; {describe_result(res)}")
    parts = lines[0].split("\t")
    if len(parts) != 2:
        raise AssertionError(f"expected 2 columns, got {parts!r}; {describe_result(res)}")
    epoch = int(parts[0])
    today = parts[1]
    now = time.time()
    if abs(epoch - now) >= 10:
        raise AssertionError(
            f"toUnixTimestamp(now())={epoch} is not a live UTC epoch near {now:.0f}; {describe_result(res)}"
        )
    expected_today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    if today != expected_today:
        raise AssertionError(
            f"today()={today!r} != UTC date {expected_today!r}; {describe_result(res)}"
        )

    time.sleep(1.1)
    res2 = query_request(port, "SELECT toUnixTimestamp(now()), today()")
    expect_ok(res2, "SELECT toUnixTimestamp(now()), today() after sleep")
    parts2 = res2.body.decode("utf-8", errors="replace").strip().split("\t")
    epoch2 = int(parts2[0])
    if epoch2 <= epoch:
        raise AssertionError(
            f"now() did not advance after 1.1s: before={epoch} after={epoch2}; {describe_result(res2)}"
        )


# ==============================================================================
# Scenario 3: version(), timezone(), uptime()
# ==============================================================================


def scenario_3(ctx: TestContext) -> None:
    port = ctx.main_server.port
    res = query_request(port, "SELECT version()")
    expect_ok(res, "SELECT version()")
    version = res.body.decode("utf-8", errors="replace").strip()
    if version != EXPECTED_VERSION:
        raise AssertionError(
            f"version() expected {EXPECTED_VERSION!r}, got {version!r}; {describe_result(res)}"
        )

    res = query_request(port, "SELECT timezone()")
    expect_ok(res, "SELECT timezone()")
    tz = res.body.decode("utf-8", errors="replace").strip()
    if tz != "UTC":
        raise AssertionError(
            f"timezone() expected 'UTC', got {tz!r}; {describe_result(res)}"
        )

    res = query_request(port, "SELECT uptime()")
    expect_ok(res, "SELECT uptime()")
    up1 = int(res.body.decode("utf-8", errors="replace").strip())
    if up1 < 0:
        raise AssertionError(f"uptime() returned negative: {up1}; {describe_result(res)}")
    time.sleep(1.1)
    res2 = query_request(port, "SELECT uptime()")
    expect_ok(res2, "SELECT uptime() after sleep")
    up2 = int(res2.body.decode("utf-8", errors="replace").strip())
    if up2 <= up1:
        raise AssertionError(
            f"uptime() did not advance after 1.1s: before={up1} after={up2}; {describe_result(res2)}"
        )


# ==============================================================================
# Scenario 4: HTTP Compression Both Directions
# ==============================================================================


def scenario_4(ctx: TestContext) -> None:
    port = ctx.main_server.port
    expect_ok(
        http_request(
            port,
            "POST",
            "/",
            body=b"CREATE TABLE p11_cz (id UInt64, s String) ENGINE = MergeTree ORDER BY id",
        ),
        "CREATE TABLE p11_cz",
    )

    expected_numbers = "".join(f"{i}\n" for i in range(20)).encode("ascii")

    def check_gzip_sql_body() -> None:
        res = http_request(
            port,
            "POST",
            "/",
            body=gzip.compress(b"SELECT 41 + 1"),
            headers={"Content-Encoding": "gzip"},
        )
        expect_ok(res, "POST gzip Content-Encoding SQL")
        if res.body != b"42\n":
            raise AssertionError(
                f"gzip SQL body expected b'42\\n', got {res.body!r}; {describe_result(res)}"
            )

    def check_zstd_sql_body() -> None:
        res = http_request(
            port,
            "POST",
            "/",
            body=zstandard.ZstdCompressor().compress(b"SELECT 42"),
            headers={"Content-Encoding": "zstd"},
        )
        expect_ok(res, "POST zstd Content-Encoding SQL")
        if res.body != b"42\n":
            raise AssertionError(
                f"zstd SQL body expected b'42\\n', got {res.body!r}; {describe_result(res)}"
            )

    def check_gzip_insert_body() -> None:
        body = b"1\tone\n2\ttwo\n"
        res = http_request(
            port,
            "POST",
            query_path("INSERT INTO p11_cz FORMAT TabSeparated"),
            body=gzip.compress(body),
            headers={"Content-Encoding": "gzip"},
        )
        expect_ok(res, "POST gzip Content-Encoding INSERT body")

    def check_zstd_insert_body() -> None:
        body = b"3\tthree\n4\tfour\n"
        res = http_request(
            port,
            "POST",
            query_path("INSERT INTO p11_cz FORMAT TabSeparated"),
            body=zstandard.ZstdCompressor().compress(body),
            headers={"Content-Encoding": "zstd"},
        )
        expect_ok(res, "POST zstd Content-Encoding INSERT body")

    def check_inserted_rows() -> None:
        res = query_request(port, "SELECT id, s FROM p11_cz ORDER BY id")
        expect_ok(res, "SELECT compressed-inserted rows")
        expected = b"1\tone\n2\ttwo\n3\tthree\n4\tfour\n"
        if res.body != expected:
            raise AssertionError(
                f"compressed INSERT rows expected {expected!r}, got {res.body!r}; {describe_result(res)}"
            )

    def check_gzip_response_get() -> None:
        res = query_request(
            port,
            "SELECT number FROM numbers(20)",
            enable_http_compression=1,
            headers={"Accept-Encoding": "gzip"},
        )
        expect_ok(res, "GET gzip response")
        if res.headers.get("content-encoding") != "gzip":
            raise AssertionError(
                f"expected Content-Encoding: gzip, got {res.headers.get('content-encoding')!r}; {describe_result(res)}"
            )
        if res.headers.get("vary") != "Accept-Encoding":
            raise AssertionError(
                f"expected Vary: Accept-Encoding, got {res.headers.get('vary')!r}; {describe_result(res)}"
            )
        try:
            plain = gzip.decompress(res.body)
        except Exception as exc:  # noqa: BLE001
            raise AssertionError(f"gzip.decompress failed: {exc!r}; body_hex={res.body[:64].hex()}") from exc
        if plain != expected_numbers:
            raise AssertionError(
                f"gzip-decoded body mismatch: expected {len(expected_numbers)} bytes, got {len(plain)} bytes; {plain[:100]!r}"
            )

    def check_gzip_response_post() -> None:
        res = http_request(
            port,
            "POST",
            "/?enable_http_compression=1",
            body=b"SELECT number FROM numbers(20)",
            headers={"Accept-Encoding": "gzip"},
        )
        expect_ok(res, "POST gzip response")
        if res.headers.get("content-encoding") != "gzip":
            raise AssertionError(
                f"expected Content-Encoding: gzip, got {res.headers.get('content-encoding')!r}; {describe_result(res)}"
            )
        if gzip.decompress(res.body) != expected_numbers:
            raise AssertionError("POST gzip-decoded body mismatch")

    def check_zstd_response_get() -> None:
        res = query_request(
            port,
            "SELECT number FROM numbers(20)",
            enable_http_compression=1,
            headers={"Accept-Encoding": "zstd"},
        )
        expect_ok(res, "GET zstd response")
        if res.headers.get("content-encoding") != "zstd":
            raise AssertionError(
                f"expected Content-Encoding: zstd, got {res.headers.get('content-encoding')!r}; {describe_result(res)}"
            )
        if res.headers.get("vary") != "Accept-Encoding":
            raise AssertionError(
                f"expected Vary: Accept-Encoding, got {res.headers.get('vary')!r}; {describe_result(res)}"
            )
        try:
            plain = zstandard.ZstdDecompressor().decompress(res.body)
        except Exception as exc:  # noqa: BLE001
            raise AssertionError(
                f"zstd response could not be decoded via zstandard.ZstdDecompressor().decompress: "
                f"{type(exc).__name__}: {exc}; headers={res.headers}; "
                f"body_len={len(res.body)}; body_hex={res.body[:64].hex()}"
            ) from exc
        if plain != expected_numbers:
            raise AssertionError(
                f"zstd-decoded body mismatch: expected {len(expected_numbers)} bytes, got {len(plain)} bytes; {plain[:100]!r}"
            )

    def check_zstd_response_post() -> None:
        res = http_request(
            port,
            "POST",
            "/?enable_http_compression=1",
            body=b"SELECT number FROM numbers(20)",
            headers={"Accept-Encoding": "zstd"},
        )
        expect_ok(res, "POST zstd response")
        if res.headers.get("content-encoding") != "zstd":
            raise AssertionError(
                f"expected Content-Encoding: zstd, got {res.headers.get('content-encoding')!r}; {describe_result(res)}"
            )
        try:
            plain = zstandard.ZstdDecompressor().decompress(res.body)
        except Exception as exc:  # noqa: BLE001
            raise AssertionError(
                f"POST zstd response could not be decoded via zstandard.ZstdDecompressor().decompress: "
                f"{type(exc).__name__}: {exc}; headers={res.headers}; "
                f"body_len={len(res.body)}; body_hex={res.body[:64].hex()}"
            ) from exc
        if plain != expected_numbers:
            raise AssertionError("POST zstd-decoded body mismatch")

    def check_curl_compressed() -> None:
        url = (
            f"http://127.0.0.1:{port}/?query=SELECT+number+FROM+numbers(1000)"
            "&enable_http_compression=1"
        )
        proc = subprocess.run(
            [CURL_BIN, "-sS", "--compressed", "-D", "-", url],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30.0,
            check=False,
        )
        if proc.returncode != 0:
            raise AssertionError(
                f"curl --compressed failed rc={proc.returncode} stderr={proc.stderr!r}"
            )
        raw = proc.stdout
        if b"\r\n\r\n" in raw:
            header_bytes, body = raw.split(b"\r\n\r\n", 1)
        elif b"\n\n" in raw:
            header_bytes, body = raw.split(b"\n\n", 1)
        else:
            raise AssertionError(f"curl -D - output missing header separator: {raw[:400]!r}")
        header_text = header_bytes.decode("latin1")
        first_line = header_text.splitlines()[0] if header_text.splitlines() else ""
        if "200" not in first_line or not first_line.startswith("HTTP/"):
            raise AssertionError(f"curl response status not HTTP 200: {first_line!r}")
        enc_header = None
        for line in header_text.splitlines()[1:]:
            if line.lower().startswith("content-encoding:"):
                enc_header = line.split(":", 1)[1].strip()
                break
        if not enc_header:
            raise AssertionError(
                f"curl --compressed response missing Content-Encoding header: {header_text!r}"
            )
        expected = "".join(f"{i}\n" for i in range(1000)).encode("ascii")
        if body != expected:
            body_lines = body.splitlines()
            raise AssertionError(
                f"curl --compressed decoded body mismatch: expected 1000 lines/{len(expected)} bytes, "
                f"got {len(body_lines)} lines/{len(body)} bytes (encoding={enc_header!r}); "
                f"head={body[:120]!r} tail={body[-120:]!r}"
            )

    run_subchecks(
        [
            ("gzip SQL body", check_gzip_sql_body),
            ("zstd SQL body", check_zstd_sql_body),
            ("gzip INSERT body", check_gzip_insert_body),
            ("zstd INSERT body", check_zstd_insert_body),
            ("compressed INSERT rows", check_inserted_rows),
            ("gzip GET response", check_gzip_response_get),
            ("gzip POST response", check_gzip_response_post),
            ("zstd GET response", check_zstd_response_get),
            ("zstd POST response", check_zstd_response_post),
            ("curl --compressed", check_curl_compressed),
        ]
    )


# ==============================================================================
# Scenario 5: ClickHouse Native LZ4 Block Framing
# ==============================================================================


def scenario_5(ctx: TestContext) -> None:
    port = ctx.main_server.port
    expect_ok(
        http_request(
            port,
            "POST",
            "/",
            body=b"CREATE TABLE p11_lz4_t (n UInt64) ENGINE = MergeTree ORDER BY n",
        ),
        "CREATE TABLE p11_lz4_t",
    )
    res = query_request(port, "SELECT number FROM numbers(5000)", compress=1)
    expect_ok(res, "SELECT numbers(5000) compress=1", expected_format="TabSeparated")
    if res.headers.get("content-encoding") is not None:
        raise AssertionError(
            f"native ?compress=1 should not set HTTP Content-Encoding, got {res.headers.get('content-encoding')!r}"
        )
    data = res.body
    off = 0
    frames: list[tuple[int, int, int]] = []
    total_usize = 0
    while off < len(data):
        remaining = len(data) - off
        if remaining < 25:
            raise AssertionError(
                f"truncated native LZ4 frame header at offset {off} (remaining={remaining}, total={len(data)})"
            )
        method = data[off + 16]
        compressed_size = struct.unpack_from("<I", data, off + 17)[0]
        uncompressed_size = struct.unpack_from("<I", data, off + 21)[0]
        if method != 0x82:
            raise AssertionError(
                f"native frame at offset {off} method=0x{method:02x}, expected LZ4 0x82"
            )
        if compressed_size < 9:
            raise AssertionError(
                f"native frame at offset {off} compressed_size={compressed_size} < 9"
            )
        block_end = off + 16 + compressed_size
        if block_end > len(data):
            raise AssertionError(
                f"native frame at offset {off} overruns payload: compressed_size={compressed_size}, "
                f"total={len(data)}"
            )
        frames.append((method, compressed_size, uncompressed_size))
        total_usize += uncompressed_size
        off = block_end
    if not frames:
        raise AssertionError("compress=1 response contained no native LZ4 frames")
    if off != len(data):
        raise AssertionError(f"native LZ4 frames ended at {off}, payload length {len(data)}")
    expected_uncompressed = sum(len(str(i)) + 1 for i in range(5000))
    if total_usize != expected_uncompressed:
        raise AssertionError(
            f"native frames uncompressed_size sum {total_usize} != expected {expected_uncompressed}"
        )

    # Round-trip the exact compressed response bytes back as a decompress=1 INSERT body.
    ins_path = (
        query_path("INSERT INTO p11_lz4_t FORMAT TabSeparated") + "&decompress=1"
    )
    ins = http_request(port, "POST", ins_path, body=data, timeout=60.0)
    expect_ok(ins, "POST compressed numbers payload with decompress=1")

    sel = query_request(port, "SELECT n FROM p11_lz4_t ORDER BY n", timeout=60.0)
    expect_ok(sel, "SELECT round-tripped p11_lz4_t rows")
    expected_rows = "".join(f"{i}\n" for i in range(5000)).encode("ascii")
    if sel.body != expected_rows:
        raise AssertionError(
            f"LZ4 round-trip rows mismatch: expected 5000 rows/len {len(expected_rows)}, "
            f"got len {len(sel.body)}; head={sel.body[:100]!r} tail={sel.body[-100:]!r}"
        )


# ==============================================================================
# Scenario 6: Large > 10 MiB POST Bulk Ingest
# ==============================================================================


def scenario_6(ctx: TestContext) -> None:
    port = ctx.main_server.port
    expect_ok(
        http_request(
            port,
            "POST",
            "/",
            body=(
                b"CREATE TABLE big_tbl (id UInt64, payload String) "
                b"ENGINE = MergeTree ORDER BY id"
            ),
        ),
        "CREATE TABLE big_tbl",
    )
    row_count = 200_000
    payload_str = b"x" * 60
    buf = bytearray()
    for i in range(row_count):
        buf.extend(str(i).encode("ascii"))
        buf.append(9)  # tab
        buf.extend(payload_str)
        buf.append(10)  # newline
    body = bytes(buf)
    if len(body) <= 11 * 1024 * 1024:
        raise AssertionError(f"test payload is not > 11 MiB: {len(body)} bytes")

    ins_path = query_path("INSERT INTO big_tbl FORMAT TabSeparated")
    ins = http_request(port, "POST", ins_path, body=body, timeout=180.0)
    expect_ok(ins, f"POST >11MiB bulk INSERT ({len(body)} bytes)")

    sel = query_request(
        port,
        "SELECT count(), sum(id), min(id), max(id) FROM big_tbl",
        timeout=60.0,
    )
    expect_ok(sel, "SELECT big_tbl aggregate")
    expected_sum = (row_count - 1) * row_count // 2
    expected_body = f"{row_count}\t{expected_sum}\t0\t{row_count - 1}\n".encode("ascii")
    if sel.body != expected_body:
        raise AssertionError(
            f"big_tbl aggregate expected {expected_body!r}, got {sel.body!r}; {describe_result(sel)}"
        )


# ==============================================================================
# Scenario 7: Chunked Streaming First-Byte-Before-Completion
# ==============================================================================


def parse_chunked_stream(
    sock: socket.socket, initial: bytes = b""
) -> tuple[list[bytes], float | None]:
    """Parse an HTTP/1.1 chunked body from `sock`, returning chunks + first-data time."""
    buf = bytearray(initial)
    chunks: list[bytes] = []
    first_data_time: float | None = None

    def fill() -> bool:
        data = sock.recv(65536)
        if not data:
            return False
        buf.extend(data)
        return True

    while True:
        while b"\r\n" not in buf:
            if not fill():
                raise EOFError(
                    f"EOF while reading chunk size line after {sum(len(c) for c in chunks)} data bytes"
                )
        idx = buf.index(b"\r\n")
        line = bytes(buf[:idx])
        del buf[: idx + 2]
        try:
            size = int(line.split(b";", 1)[0].strip(), 16)
        except ValueError as exc:
            raise ValueError(f"invalid chunk size line {line!r}") from exc
        if size == 0:
            # Drain optional trailers up to the terminating blank line.
            while True:
                while b"\r\n" not in buf:
                    if not fill():
                        # A zero-size chunk followed by EOF is close enough to complete.
                        return chunks, first_data_time
                t_idx = buf.index(b"\r\n")
                trailer = bytes(buf[:t_idx])
                del buf[: t_idx + 2]
                if trailer == b"":
                    break
            return chunks, first_data_time
        while len(buf) < size + 2:
            if not fill():
                raise EOFError(
                    f"EOF while reading chunk data (need {size + 2}, have {len(buf)})"
                )
        data = bytes(buf[:size])
        del buf[:size]
        if buf[:2] != b"\r\n":
            raise ValueError(f"missing CRLF after {size}-byte chunk: {bytes(buf[:2])!r}")
        del buf[:2]
        if first_data_time is None and len(data) > 0:
            first_data_time = time.monotonic()
        chunks.append(data)


def scenario_7(ctx: TestContext) -> None:
    port = ctx.main_server.port
    sql = "SELECT number, repeat('x', 64) FROM numbers(200000)"
    path = query_path(
        sql,
        wait_end_of_query=0,
        http_response_buffer_size=4096,
        max_block_size=10000,
        query_id="p11_stream_1",
    )
    sock = socket.create_connection(("127.0.0.1", port), timeout=10.0)
    sock.settimeout(20.0)
    try:
        t_start = time.monotonic()
        request_text = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{port}\r\n"
            "Connection: close\r\n\r\n"
        )
        sock.sendall(request_text.encode("ascii"))
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(65536)
            if not chunk:
                break
            buf += chunk
        if b"\r\n\r\n" not in buf:
            raise AssertionError(
                f"streaming query closed before HTTP headers: got {len(buf)} bytes: {buf[:500]!r}"
            )
        header_blob, rest = buf.split(b"\r\n\r\n", 1)
        header_lines = header_blob.split(b"\r\n")
        status_line = header_lines[0].decode("latin1", errors="replace")
        if " 200 " not in status_line:
            raise AssertionError(
                f"streaming query expected HTTP 200, got {status_line!r}; headers={header_blob[:800]!r}"
            )
        headers: dict[str, str] = {}
        for line in header_lines[1:]:
            if b":" in line:
                k, v = line.split(b":", 1)
                headers[k.decode("latin1").lower()] = v.strip().decode("latin1")
        if headers.get("transfer-encoding", "").lower() != "chunked":
            raise AssertionError(
                f"streaming response missing Transfer-Encoding: chunked; headers={headers}"
            )
        if headers.get("x-clickhouse-query-id") != "p11_stream_1":
            raise AssertionError(
                f"streaming response X-ClickHouse-Query-Id expected p11_stream_1, got "
                f"{headers.get('x-clickhouse-query-id')!r}; headers={headers}"
            )
        if headers.get("x-clickhouse-format") != "TabSeparated":
            raise AssertionError(
                f"streaming response X-ClickHouse-Format expected TabSeparated, got "
                f"{headers.get('x-clickhouse-format')!r}"
            )
        if headers.get("x-clickhouse-timezone") != "UTC":
            raise AssertionError(
                f"streaming response X-ClickHouse-Timezone expected UTC, got "
                f"{headers.get('x-clickhouse-timezone')!r}"
            )
        if headers.get("x-clickhouse-server-display-name") != "bloodhouse":
            raise AssertionError(
                "streaming response X-ClickHouse-Server-Display-Name expected bloodhouse, got "
                f"{headers.get('x-clickhouse-server-display-name')!r}"
            )
        try:
            chunks, first_data_time = parse_chunked_stream(sock, rest)
        except (EOFError, ValueError) as exc:
            raise AssertionError(
                f"streaming chunked body failed: {type(exc).__name__}: {exc}; "
                f"status={status_line!r}; headers={headers}; "
                f"bytes_after_headers={len(rest)}; first_bytes={rest[:120]!r}"
            ) from exc
        if not chunks:
            raise AssertionError(
                f"streaming response delivered zero data chunks; headers={headers}; "
                f"bytes_after_headers={len(rest)}"
            )
        body = b"".join(chunks)
        text = body.decode("utf-8", errors="replace")
        lines = text.splitlines()
        if len(lines) != 200000:
            raise AssertionError(
                f"streamed response expected 200000 rows, got {len(lines)} "
                f"(body bytes={len(body)}, chunks={len(chunks)}, "
                f"first_data_after={0.0 if first_data_time is None else first_data_time - t_start:.3f}s); "
                f"head={text[:120]!r} tail={text[-120:]!r}"
            )
        suffix = "\t" + ("x" * 64)
        for i, line in enumerate(lines):
            if line != f"{i}{suffix}":
                raise AssertionError(
                    f"streamed row {i} mismatch: expected {str(i) + suffix!r}, got {line[:120]!r}"
                )
    finally:
        try:
            sock.close()
        except OSError:
            pass

    # Buffered wait_end_of_query=1 path: Content-Length, summary, keep-alive reuse.
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=20.0)
    try:
        conn.request(
            "GET",
            query_path("SELECT number FROM numbers(100)", wait_end_of_query=1),
            headers={"Connection": "keep-alive"},
        )
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        buffered = HttpResult(
            resp.status,
            hdrs,
            data,
            "GET",
            query_path("SELECT number FROM numbers(100)", wait_end_of_query=1),
        )
        expect_ok(buffered, "wait_end_of_query=1 buffered query")
        if "content-length" not in hdrs:
            raise AssertionError(
                f"wait_end_of_query=1 missing Content-Length; headers={hdrs}"
            )
        if "transfer-encoding" in hdrs:
            raise AssertionError(
                f"wait_end_of_query=1 unexpectedly set Transfer-Encoding; headers={hdrs}"
            )
        if int(hdrs["content-length"]) != len(data):
            raise AssertionError(
                f"Content-Length {hdrs['content-length']} != body length {len(data)}"
            )
        summary = json.loads(hdrs["x-clickhouse-summary"])
        if summary.get("result_rows") != "100":
            raise AssertionError(
                f"wait_end_of_query=1 summary result_rows expected '100', got {summary.get('result_rows')!r}"
            )
        expected100 = "".join(f"{i}\n" for i in range(100)).encode("ascii")
        if data != expected100:
            raise AssertionError(
                f"wait_end_of_query=1 body mismatch: len {len(data)} vs {len(expected100)}"
            )
        # Confirm the connection was kept alive and is reusable.
        conn.request("GET", query_path("SELECT 1"))
        resp2 = conn.getresponse()
        data2 = resp2.read()
        if resp2.status != 200 or data2 != b"1\n":
            raise AssertionError(
                f"keep-alive reuse failed: status={resp2.status} body={data2!r}"
            )
    finally:
        conn.close()


# ==============================================================================
# Scenario 8: True Concurrency & Fast Control Plane
# ==============================================================================


def scenario_8(ctx: TestContext) -> None:
    port = ctx.main_server.port
    heavy_sql = "SELECT count(), sum(number * number) FROM numbers(80000000)"
    results: dict[str, object] = {}
    errors: dict[str, BaseException] = {}

    def run_heavy(qid: str) -> None:
        try:
            results[qid] = query_request(
                port, heavy_sql, query_id=qid, timeout=120.0
            )
        except BaseException as exc:  # noqa: BLE001
            errors[qid] = exc

    threads: list[threading.Thread] = []
    for qid in ("p11_heavy_1", "p11_heavy_2"):
        t = threading.Thread(target=run_heavy, args=(qid,), daemon=True)
        t.start()
        threads.append(t)

    try:
        deadline = time.monotonic() + 10.0
        seen_proc = False
        while time.monotonic() < deadline:
            res = query_request(port, "SELECT query_id, query FROM system.processes")
            expect_ok(res, "SELECT system.processes while waiting for heavy queries")
            body = res.body.decode("utf-8", errors="replace")
            if "p11_heavy_1" in body or "p11_heavy_2" in body:
                seen_proc = True
                break
            time.sleep(0.01)
        if not seen_proc:
            raise AssertionError(
                f"heavy queries never appeared in system.processes within 10s; "
                f"results={results!r} errors={errors!r}"
            )

        def timed(fn: Callable[[], HttpResult]) -> tuple[HttpResult, float]:
            t0 = time.perf_counter()
            res = fn()
            return res, (time.perf_counter() - t0) * 1000.0

        ping_res, ping_ms = timed(lambda: http_request(port, "GET", "/ping", timeout=10.0))
        if ping_res.status != 200 or ping_res.body != b"Ok.\n":
            raise AssertionError(
                f"/ping failed while heavy queries active: status={ping_res.status} body={ping_res.body!r}"
            )
        if ping_ms >= 50.0:
            raise AssertionError(
                f"GET /ping took {ping_ms:.2f} ms while heavy queries active (limit 50 ms)"
            )

        proc_res, proc_ms = timed(
            lambda: query_request(port, "SELECT query_id, query FROM system.processes", timeout=10.0)
        )
        expect_ok(proc_res, "SELECT system.processes while heavy queries active")
        if proc_ms >= 50.0:
            raise AssertionError(
                f"system.processes control query took {proc_ms:.2f} ms while heavy queries active (limit 50 ms)"
            )
        proc_body = proc_res.body.decode("utf-8", errors="replace")
        if "p11_heavy_1" not in proc_body and "p11_heavy_2" not in proc_body:
            raise AssertionError(
                f"heavy queries disappeared before control-plane measurement: {proc_body[:300]!r}"
            )

        sel_res, sel_ms = timed(lambda: query_request(port, "SELECT 1", timeout=10.0))
        expect_ok(sel_res, "SELECT 1 while heavy queries active")
        if sel_res.body != b"1\n":
            raise AssertionError(f"SELECT 1 body expected b'1\\n', got {sel_res.body!r}")
        if sel_ms >= 50.0:
            raise AssertionError(
                f"SELECT 1 took {sel_ms:.2f} ms while heavy queries active (limit 50 ms)"
            )
    finally:
        for qid in ("p11_heavy_1", "p11_heavy_2"):
            try:
                query_request(
                    port,
                    f"KILL QUERY WHERE query_id = '{qid}' SYNC",
                    timeout=10.0,
                )
            except Exception:  # noqa: BLE001 - best-effort cleanup
                pass
        for t in threads:
            t.join(timeout=10.0)

    deadline = time.monotonic() + 2.0
    gone = False
    while time.monotonic() < deadline:
        res = query_request(port, "SELECT query_id FROM system.processes")
        expect_ok(res, "verify heavy queries gone after KILL SYNC")
        if b"p11_heavy_1" not in res.body and b"p11_heavy_2" not in res.body:
            gone = True
            break
        time.sleep(0.05)
    if not gone:
        raise AssertionError(
            f"heavy queries still active after KILL SYNC: {res.body[:300]!r}"
        )
    if any(t.is_alive() for t in threads):
        raise AssertionError("heavy query client threads did not finish after KILL SYNC")


# ==============================================================================
# Scenario 9: KILL QUERY ... [TEST | ASYNC | SYNC] -> Code 394
# ==============================================================================


def parse_kill_rows(res: HttpResult) -> list[list[str]]:
    text = res.body.decode("utf-8", errors="replace").strip()
    rows = [line.split("\t") for line in text.splitlines() if line]
    for row in rows:
        if len(row) != 4:
            raise AssertionError(
                f"KILL QUERY row expected 4 columns (kill_status, query_id, user, query), "
                f"got {len(row)}: {row!r}; {describe_result(res)}"
            )
    return rows


def scenario_9(ctx: TestContext) -> None:
    port = ctx.main_server.port
    victim_sql = "SELECT sum(number) FROM numbers(500000000)"
    victims: dict[str, object] = {}
    threads: dict[str, threading.Thread] = {}

    def start_victim(qid: str) -> threading.Thread:
        def run() -> None:
            try:
                victims[qid] = query_request(
                    port, victim_sql, query_id=qid, timeout=120.0
                )
            except BaseException as exc:  # noqa: BLE001
                victims[qid] = exc

        t = threading.Thread(target=run, daemon=True)
        t.start()
        threads[qid] = t
        return t

    def wait_visible(qid: str, timeout: float = 10.0) -> None:
        deadline = time.monotonic() + timeout
        last = ""
        while time.monotonic() < deadline:
            res = query_request(port, "SELECT query_id, query FROM system.processes")
            expect_ok(res, f"poll system.processes for {qid}")
            last = res.body.decode("utf-8", errors="replace")
            if qid in last:
                return
            time.sleep(0.01)
        raise AssertionError(
            f"{qid} never became visible in system.processes within {timeout}s; last={last[:400]!r}"
        )

    try:
        t1 = start_victim("kill_target_1")
        wait_visible("kill_target_1")

        test_res = query_request(
            port, "KILL QUERY WHERE query_id = 'kill_target_1' TEST"
        )
        expect_ok(test_res, "KILL QUERY ... TEST", expected_format="TabSeparated")
        rows = parse_kill_rows(test_res)
        if len(rows) != 1:
            raise AssertionError(
                f"KILL QUERY TEST expected 1 row, got {rows!r}; {describe_result(test_res)}"
            )
        if rows[0][0] != "waiting" or rows[0][1] != "kill_target_1" or rows[0][2] != "default":
            raise AssertionError(
                f"KILL QUERY TEST row mismatch: {rows[0]!r}; {describe_result(test_res)}"
            )
        if "SELECT sum(number)" not in rows[0][3]:
            raise AssertionError(
                f"KILL QUERY TEST query column unexpected: {rows[0][3]!r}"
            )
        still = query_request(port, "SELECT query_id FROM system.processes")
        expect_ok(still, "system.processes after KILL TEST")
        if b"kill_target_1" not in still.body:
            raise AssertionError(
                f"kill_target_1 disappeared after TEST (TEST must not cancel); processes={still.body!r}"
            )

        sync_res = query_request(
            port, "KILL QUERY WHERE query_id = 'kill_target_1' SYNC", timeout=30.0
        )
        expect_ok(sync_res, "KILL QUERY ... SYNC", expected_format="TabSeparated")
        rows = parse_kill_rows(sync_res)
        if len(rows) != 1 or rows[0][0] != "finished" or rows[0][1] != "kill_target_1":
            raise AssertionError(
                f"KILL QUERY SYNC expected finished/kill_target_1, got {rows!r}; {describe_result(sync_res)}"
            )
        t1.join(timeout=10.0)
        if t1.is_alive():
            raise AssertionError("kill_target_1 client thread did not finish after SYNC kill")
        victim_res = victims.get("kill_target_1")
        if not isinstance(victim_res, HttpResult):
            raise AssertionError(
                f"kill_target_1 client did not receive an HTTP response: {victim_res!r}"
            )
        expect_error(victim_res, 500, 394, "kill_target_1 cancelled client")

        t2 = start_victim("kill_target_2")
        wait_visible("kill_target_2")
        async_res = query_request(
            port, "KILL QUERY WHERE query_id = 'kill_target_2' ASYNC"
        )
        expect_ok(async_res, "KILL QUERY ... ASYNC", expected_format="TabSeparated")
        rows = parse_kill_rows(async_res)
        if len(rows) != 1 or rows[0][1] != "kill_target_2":
            raise AssertionError(
                f"KILL QUERY ASYNC unexpected rows: {rows!r}; {describe_result(async_res)}"
            )
        if rows[0][0] not in ("waiting", "finished"):
            raise AssertionError(
                f"KILL QUERY ASYNC kill_status unexpected: {rows[0][0]!r}"
            )
        t2.join(timeout=10.0)
        if t2.is_alive():
            raise AssertionError("kill_target_2 client thread did not finish after ASYNC kill")
        victim2 = victims.get("kill_target_2")
        if not isinstance(victim2, HttpResult):
            raise AssertionError(
                f"kill_target_2 client did not receive an HTTP response: {victim2!r}"
            )
        expect_error(victim2, 500, 394, "kill_target_2 cancelled client")
    finally:
        for qid, t in threads.items():
            if t.is_alive():
                try:
                    query_request(
                        port,
                        f"KILL QUERY WHERE query_id = '{qid}' SYNC",
                        timeout=10.0,
                    )
                except Exception:  # noqa: BLE001
                    pass
            t.join(timeout=10.0)


# ==============================================================================
# Scenario 10: Mid-Stream TCP Disconnect Cancellation
# ==============================================================================


def scenario_10(ctx: TestContext) -> None:
    port = ctx.main_server.port
    qid = "drop_me_1"
    sql = "SELECT number, repeat('a', 128) FROM numbers(5000000)"
    path = query_path(
        sql,
        query_id=qid,
        http_response_buffer_size=4096,
        max_block_size=10000,
    )
    sock: socket.socket | None = socket.create_connection(("127.0.0.1", port), timeout=10.0)
    sock.settimeout(10.0)
    try:
        request_text = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{port}\r\n"
            "Connection: close\r\n\r\n"
        )
        sock.sendall(request_text.encode("ascii"))
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(65536)
            if not chunk:
                break
            buf += chunk
        if b"\r\n\r\n" not in buf:
            raise AssertionError(
                f"drop_me_1 closed before HTTP headers: got {len(buf)} bytes: {buf[:500]!r}"
            )
        header_blob, rest = buf.split(b"\r\n\r\n", 1)
        header_lines = header_blob.split(b"\r\n")
        status_line = header_lines[0].decode("latin1", errors="replace")
        if " 200 " not in status_line:
            raise AssertionError(
                f"drop_me_1 expected HTTP 200, got {status_line!r}; headers={header_blob[:800]!r}"
            )
        headers: dict[str, str] = {}
        for line in header_lines[1:]:
            if b":" in line:
                k, v = line.split(b":", 1)
                headers[k.decode("latin1").lower()] = v.strip().decode("latin1")
        if headers.get("x-clickhouse-query-id") != qid:
            raise AssertionError(
                f"drop_me_1 X-ClickHouse-Query-Id expected {qid!r}, got {headers.get('x-clickhouse-query-id')!r}"
            )

        # Wait for the first complete chunk of data so the query is in Outcome.Pull.
        data = bytearray(rest)
        first_chunk = b""
        deadline = time.monotonic() + 5.0
        while True:
            if b"\r\n" in data:
                line, after = bytes(data).split(b"\r\n", 1)
                try:
                    size = int(line.strip().split(b";")[0], 16)
                except ValueError:
                    size = None
                if size == 0:
                    raise AssertionError(
                        "drop_me_1 response terminated before any streaming chunk; "
                        f"headers={headers}; data={bytes(data[:120])!r}"
                    )
                if size is not None and len(after) >= size:
                    first_chunk = after[:size]
                    break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(
                    "drop_me_1 did not deliver a first chunk within 5s; "
                    f"headers={headers}; bytes_after_headers={len(data)}; data={bytes(data[:120])!r}"
                )
            sock.settimeout(min(remaining, 1.0))
            try:
                more = sock.recv(65536)
            except socket.timeout:
                continue
            if not more:
                raise AssertionError(
                    "drop_me_1 server closed connection before delivering the first data chunk; "
                    f"headers={headers}; bytes_after_headers={len(data)}; data={bytes(data[:120])!r}"
                )
            data.extend(more)
        if len(first_chunk) == 0:
            raise AssertionError("drop_me_1 first chunk was empty")

        # Confirm the query is still registered/active before the abrupt disconnect.
        active = query_request(port, "SELECT query_id FROM system.processes")
        expect_ok(active, "system.processes while drop_me_1 streaming")
        if qid.encode("ascii") not in active.body:
            raise AssertionError(
                f"{qid} was not active in system.processes after first chunk: {active.body[:300]!r}"
            )

        # Abrupt TCP close (RST) to exercise mid-stream Exchange.on_close cancellation.
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        except OSError:
            pass
        sock.close()
        sock = None

        # Must leave system.processes promptly (within 2s).
        deadline = time.monotonic() + 2.0
        gone = False
        while time.monotonic() < deadline:
            res = query_request(port, "SELECT query_id FROM system.processes")
            expect_ok(res, "system.processes after drop_me_1 disconnect")
            if qid.encode("ascii") not in res.body:
                gone = True
                break
            time.sleep(0.05)
        if not gone:
            raise AssertionError(
                f"{qid} remained in system.processes >2s after TCP disconnect; body={res.body[:300]!r}"
            )

        # Also confirm a system.query_log row was recorded for the cancelled query.
        deadline = time.monotonic() + 2.0
        log_body = b""
        while time.monotonic() < deadline:
            res = query_request(
                port,
                f"SELECT type, query_id, exception_code FROM system.query_log "
                f"WHERE query_id = '{qid}'",
            )
            expect_ok(res, "system.query_log after drop_me_1 disconnect")
            log_body = res.body.strip()
            if log_body:
                break
            time.sleep(0.05)
        if not log_body:
            raise AssertionError(
                f"no system.query_log row appeared for {qid} after disconnect cancellation"
            )
        log_text = log_body.decode("utf-8", errors="replace")
        if qid not in log_text or ("Exception" not in log_text):
            raise AssertionError(
                f"query_log row for {qid} unexpected (expected Exception* cancellation): {log_text!r}"
            )
    finally:
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        # Safety cleanup if the scenario failed before the query cancelled by itself.
        try:
            res = query_request(port, "SELECT query_id FROM system.processes")
            if res.status == 200 and qid.encode("ascii") in res.body:
                query_request(
                    port, f"KILL QUERY WHERE query_id = '{qid}' SYNC", timeout=10.0
                )
        except Exception:  # noqa: BLE001
            pass


# ==============================================================================
# Scenario 11: max_execution_time Timeout -> Code 159
# ==============================================================================


def scenario_11(ctx: TestContext) -> None:
    port = ctx.main_server.port
    res = query_request(
        port,
        "SELECT sum(number) FROM numbers(500000000)",
        max_execution_time=0.2,
        timeout=30.0,
    )
    expect_error(res, 500, 159, "max_execution_time=0.2 timeout")


# ==============================================================================
# Scenario 12: max_memory_usage & --max-server-memory-usage -> Code 241
# ==============================================================================


def scenario_12(ctx: TestContext) -> None:
    port = ctx.main_server.port
    mem_sql = "SELECT number, count() FROM numbers(500000) GROUP BY number"

    res = query_request(port, mem_sql, max_memory_usage=65536, timeout=30.0)
    expect_error(res, 500, 241, "per-query max_memory_usage=65536")

    mem_server = start_server(
        ctx.server_bin,
        ctx.tmp_root,
        "server_server_memory_limit",
        extra_args=["--max-server-memory-usage", "1048576"],
    )
    try:
        res = query_request(mem_server.port, mem_sql, timeout=30.0)
        expect_error(
            res,
            500,
            241,
            "server-wide --max-server-memory-usage 1048576",
        )
    finally:
        mem_server.stop_force()


# ==============================================================================
# Scenario 13: readonly=1 (164) & Unknown Setting (115) + Diagnostic Headers
# ==============================================================================


def scenario_13(ctx: TestContext) -> None:
    port = ctx.main_server.port
    expect_ok(
        http_request(
            port,
            "POST",
            "/",
            body=b"CREATE TABLE p11_ro_src (id UInt64) ENGINE = Memory",
        ),
        "CREATE TABLE p11_ro_src",
    )

    res = http_request(
        port,
        "POST",
        "/?readonly=1",
        body=b"CREATE TABLE p11_ro_new (id UInt64) ENGINE = Memory",
    )
    expect_error(res, 403, 164, "readonly=1 CREATE TABLE")

    res = http_request(
        port,
        "POST",
        "/?readonly=1",
        body=b"INSERT INTO p11_ro_src VALUES (1)",
    )
    expect_error(res, 403, 164, "readonly=1 INSERT")

    res = http_request(
        port,
        "POST",
        "/?readonly=1",
        body=b"SELECT 1 SETTINGS max_threads=1",
    )
    expect_error(res, 403, 164, "readonly=1 SELECT SETTINGS")

    res = http_request(port, "GET", "/?query=SELECT+1&readonly=1")
    expect_ok(res, "readonly=1 SELECT 1", expected_format="TabSeparated")
    if res.body != b"1\n":
        raise AssertionError(f"readonly=1 SELECT 1 body expected b'1\\n', got {res.body!r}")
    # Explicit diagnostic header assertions on the successful response.
    for header_name, expected_value in (
        ("x-clickhouse-timezone", "UTC"),
        ("x-clickhouse-server-display-name", "bloodhouse"),
        ("x-clickhouse-format", "TabSeparated"),
    ):
        if res.headers.get(header_name) != expected_value:
            raise AssertionError(
                f"diagnostic header {header_name} expected {expected_value!r}, got "
                f"{res.headers.get(header_name)!r}; {describe_result(res)}"
            )
    if not res.headers.get("x-clickhouse-query-id"):
        raise AssertionError(f"missing X-ClickHouse-Query-Id; {describe_result(res)}")
    if not res.headers.get("x-clickhouse-summary"):
        raise AssertionError(f"missing X-ClickHouse-Summary; {describe_result(res)}")

    res = http_request(
        port, "GET", "/?query=SELECT+1&totally_bogus_setting=42"
    )
    expect_error(res, 400, 115, "unknown setting totally_bogus_setting=42")


# ==============================================================================
# Scenario 14: Security: ServerExternalFiles Default Denial & Sandbox
# ==============================================================================


def scenario_14(ctx: TestContext) -> None:
    port = ctx.main_server.port
    evil_outfile = "/tmp/bh_p11_evil.tsv"
    checks: list[tuple[str, Callable[[], None]]] = []

    def check_default_file_denied() -> None:
        res = query_request(
            port,
            "SELECT * FROM file('/etc/passwd', 'TabSeparated', 'line String')",
        )
        expect_error(res, 400, 48, "default server file('/etc/passwd')")

    def check_default_outfile_denied() -> None:
        if os.path.exists(evil_outfile):
            os.remove(evil_outfile)
        try:
            res = query_request(
                port, f"SELECT 1 INTO OUTFILE '{evil_outfile}'"
            )
            expect_error(res, 400, 48, "default server INTO OUTFILE")
            if os.path.exists(evil_outfile):
                raise AssertionError(
                    f"SECURITY FAILURE: {evil_outfile} was created via HTTP"
                )
        finally:
            if os.path.exists(evil_outfile):
                os.remove(evil_outfile)

    checks.append(("default file('/etc/passwd') denied", check_default_file_denied))
    checks.append(("default INTO OUTFILE denied", check_default_outfile_denied))

    sandbox_root = os.path.join(ctx.tmp_root, "sandbox_root")
    sandbox_dir = os.path.join(sandbox_root, "sandbox")
    os.makedirs(sandbox_dir, exist_ok=True)
    allowed_path = os.path.join(sandbox_dir, "allowed.tsv")
    secret_path = os.path.join(sandbox_root, "secret.tsv")
    symlink_path = os.path.join(sandbox_dir, "link.tsv")
    with open(allowed_path, "wb") as fh:
        fh.write(b"1\talice\n2\tbob\n")
    with open(secret_path, "wb") as fh:
        fh.write(b"9\tsecret\n")
    if os.path.lexists(symlink_path):
        os.unlink(symlink_path)
    os.symlink(secret_path, symlink_path)

    sandbox_server = start_server(
        ctx.server_bin,
        ctx.tmp_root,
        "server_sandbox",
        extra_args=["--user-files-path", sandbox_dir],
    )
    try:
        sb_port = sandbox_server.port

        def check_allowed() -> None:
            res = query_request(
                sb_port,
                "SELECT * FROM file('allowed.tsv', 'TabSeparated', 'id UInt64, name String')",
            )
            expect_ok(res, "sandbox file('allowed.tsv')")
            if res.body != b"1\talice\n2\tbob\n":
                raise AssertionError(
                    f"sandbox allowed.tsv body expected b'1\\talice\\n2\\tbob\\n', got {res.body!r}; {describe_result(res)}"
                )

        def check_dotdot_escape() -> None:
            res = query_request(
                sb_port,
                "SELECT * FROM file('../secret.tsv', 'TabSeparated', 'id UInt64, name String')",
            )
            expect_error(res, 400, 48, "sandbox file('../secret.tsv') escape")

        def check_abs_escape() -> None:
            res = query_request(
                sb_port,
                "SELECT * FROM file('/etc/passwd', 'TabSeparated', 'line String')",
            )
            expect_error(res, 400, 48, "sandbox file('/etc/passwd') escape")

        def check_symlink_escape() -> None:
            res = query_request(
                sb_port,
                "SELECT * FROM file('link.tsv', 'TabSeparated', 'id UInt64, name String')",
            )
            expect_error(res, 400, 48, "sandbox symlink escape")

        def check_sandbox_outfile_inside() -> None:
            inside_out = os.path.join(sandbox_dir, "evil_inside.tsv")
            if os.path.exists(inside_out):
                os.remove(inside_out)
            try:
                res = query_request(
                    sb_port, f"SELECT 1 INTO OUTFILE '{inside_out}'"
                )
                expect_error(res, 400, 48, "sandbox INTO OUTFILE inside")
                if os.path.exists(inside_out):
                    raise AssertionError(
                        f"SECURITY FAILURE: sandbox created {inside_out} via HTTP"
                    )
            finally:
                if os.path.exists(inside_out):
                    os.remove(inside_out)

        def check_sandbox_outfile_outside() -> None:
            outside_out = os.path.join(ctx.tmp_root, "evil_sandbox_outside.tsv")
            if os.path.exists(outside_out):
                os.remove(outside_out)
            try:
                res = query_request(
                    sb_port, f"SELECT 1 INTO OUTFILE '{outside_out}'"
                )
                expect_error(res, 400, 48, "sandbox INTO OUTFILE outside")
                if os.path.exists(outside_out):
                    raise AssertionError(
                        f"SECURITY FAILURE: sandbox created {outside_out} via HTTP"
                    )
            finally:
                if os.path.exists(outside_out):
                    os.remove(outside_out)

        checks.extend(
            [
                ("sandbox allowed file read succeeds", check_allowed),
                ("sandbox ../ escape denied", check_dotdot_escape),
                ("sandbox absolute path denied", check_abs_escape),
                ("sandbox symlink escape denied", check_symlink_escape),
                ("sandbox INTO OUTFILE inside denied", check_sandbox_outfile_inside),
                ("sandbox INTO OUTFILE outside denied", check_sandbox_outfile_outside),
            ]
        )
        run_subchecks(checks)
    finally:
        sandbox_server.stop_force()


# ==============================================================================
# Scenario 15: All 14 system.* Tables, EXPLAIN ANALYZE, Truthful Summary & Logging
# ==============================================================================


def _parse_json_log_entries(stderr_text: str) -> list[tuple[str, dict]]:
    entries: list[tuple[str, dict]] = []
    for line in stderr_text.splitlines():
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise AssertionError(f"malformed JSON stderr log line {line!r}: {exc}") from exc
        entries.append((line, obj))
    return entries


def scenario_15(ctx: TestContext) -> None:
    port = ctx.main_server.port
    expect_ok(
        http_request(
            port,
            "POST",
            "/",
            body=b"CREATE TABLE IF NOT EXISTS p11_sys_seed (id UInt64) ENGINE = MergeTree ORDER BY id",
        ),
        "CREATE TABLE p11_sys_seed",
    )
    expect_ok(
        http_request(
            port,
            "POST",
            "/",
            body=b"INSERT INTO p11_sys_seed VALUES (1)",
        ),
        "INSERT INTO p11_sys_seed",
    )

    checks: list[tuple[str, Callable[[], None]]] = []

    def add_table_check(table: str, sql: str, validator: Callable[[HttpResult], None]) -> None:
        def run() -> None:
            res = query_request(port, sql)
            expect_ok(res, f"system.{table}")
            validator(res)

        checks.append((f"system.{table}", run))

    def check_one(r: HttpResult) -> None:
        if r.body != b"0\n":
            raise AssertionError(f"system.one expected b'0\\n', got {r.body!r}")

    def check_numbers(r: HttpResult) -> None:
        if r.body != b"0\n1\n2\n3\n4\n":
            raise AssertionError(f"system.numbers expected 0..4, got {r.body!r}")

    def check_databases(r: HttpResult) -> None:
        if b"default\n" not in r.body:
            raise AssertionError(f"system.databases missing default: {r.body!r}")

    def check_merges(r: HttpResult) -> None:
        try:
            int(r.body.strip())
        except ValueError as exc:
            raise AssertionError(f"expected integer count, got {r.body!r}") from exc

    add_table_check("one", "SELECT * FROM system.one", check_one)
    add_table_check("numbers", "SELECT number FROM system.numbers LIMIT 5", check_numbers)
    add_table_check("databases", "SELECT name FROM system.databases ORDER BY name", check_databases)

    def check_count_positive(r: HttpResult) -> None:
        try:
            n = int(r.body.strip())
        except ValueError as exc:
            raise AssertionError(f"expected integer count, got {r.body!r}") from exc
        if n <= 0:
            raise AssertionError(f"expected positive row count, got {n}")

    add_table_check("tables", "SELECT count() FROM system.tables", check_count_positive)
    add_table_check("parts", "SELECT count() FROM system.parts", check_count_positive)
    add_table_check("merges", "SELECT count() FROM system.merges", check_merges)
    add_table_check("columns", "SELECT count() FROM system.columns", check_count_positive)

    def check_settings(r: HttpResult) -> None:
        rows = [
            line.split("\t")
            for line in r.body.decode("utf-8", errors="replace").strip().splitlines()
            if line
        ]
        if not rows:
            raise AssertionError("system.settings query returned no rows")
        for row in rows:
            if len(row) != 3:
                raise AssertionError(
                    f"system.settings row expected 3 columns (name, value, readonly), got {row!r}"
                )
        by_name = {row[0]: (row[1], row[2]) for row in rows}
        if "max_execution_time" not in by_name:
            raise AssertionError("system.settings missing max_execution_time")
        if by_name["max_execution_time"] != ("0", "0"):
            raise AssertionError(
                f"system.settings max_execution_time expected ('0','0'), got {by_name['max_execution_time']!r}"
            )

    add_table_check(
        "settings",
        "SELECT name, value, readonly FROM system.settings LIMIT 10000",
        check_settings,
    )

    def check_formats(r: HttpResult) -> None:
        names = set(r.body.decode("utf-8", errors="replace").strip().splitlines())
        for required in ("TabSeparated", "CSV", "JSONEachRow", "Parquet", "Native"):
            if required not in names:
                raise AssertionError(
                    f"system.formats missing {required!r}; got {sorted(names)!r}"
                )

    add_table_check("formats", "SELECT name FROM system.formats", check_formats)
    add_table_check("functions", "SELECT count() FROM system.functions", check_count_positive)

    def check_processes(r: HttpResult) -> None:
        if b"p11_proc_self" not in r.body:
            raise AssertionError(
                f"system.processes did not include current query_id p11_proc_self: {r.body[:300]!r}"
            )

    def run_processes_check() -> None:
        res = query_request(
            port,
            "SELECT query_id, query FROM system.processes",
            query_id="p11_proc_self",
        )
        expect_ok(res, "system.processes")
        check_processes(res)

    checks.append(("system.processes", run_processes_check))

    def check_query_log() -> None:
        err_res = query_request(
            port,
            "SELECT unknown_p11_function()",
            query_id="p11_qlog_err",
        )
        expect_error(err_res, 400, 46, "generate query_log error row")
        ok_res = query_request(
            port, "SELECT 1", query_id="p11_qlog_ok"
        )
        expect_ok(ok_res, "generate query_log finish row")
        res = query_request(
            port,
            "SELECT type, query_id, exception_code, query FROM system.query_log",
        )
        expect_ok(res, "system.query_log")
        rows = [
            line.split("\t")
            for line in res.body.decode("utf-8", errors="replace").strip().splitlines()
            if line
        ]
        if not rows:
            raise AssertionError("system.query_log returned no rows")
        for row in rows:
            if len(row) != 4:
                raise AssertionError(
                    f"system.query_log row expected 4 selected columns, got {row!r}"
                )
        types = {row[0] for row in rows}
        if "QueryFinish" not in types:
            raise AssertionError(f"system.query_log missing QueryFinish rows: types={sorted(types)}")
        if not any(t.startswith("Exception") for t in types):
            raise AssertionError(
                f"system.query_log missing Exception* rows: types={sorted(types)}"
            )
        err_rows = [row for row in rows if row[1] == "p11_qlog_err"]
        if not err_rows or not err_rows[0][0].startswith("Exception"):
            raise AssertionError(
                f"system.query_log missing exception row for p11_qlog_err: {err_rows!r}"
            )
        if err_rows[0][2] != "46":
            raise AssertionError(
                f"system.query_log p11_qlog_err exception_code expected 46, got {err_rows[0][2]!r}"
            )
        ok_rows = [row for row in rows if row[1] == "p11_qlog_ok"]
        if not ok_rows or ok_rows[0][0] != "QueryFinish":
            raise AssertionError(
                f"system.query_log missing QueryFinish row for p11_qlog_ok: {ok_rows!r}"
            )

    checks.append(("system.query_log", check_query_log))

    def check_explain_analyze_and_observability() -> None:
        # 1. Truthful X-ClickHouse-Summary on INSERT (written_rows > 0, written_bytes > 0)
        ins_res = http_request(
            port,
            "POST",
            "/?query_id=p11_obs_ins",
            body=b"INSERT INTO p11_sys_seed VALUES (10), (20), (30)",
        )
        expect_ok(ins_res, "INSERT INTO p11_sys_seed for summary/query_log")
        ins_sum = json.loads(ins_res.headers["x-clickhouse-summary"])
        if int(ins_sum["written_rows"]) != 3:
            raise AssertionError(
                f"INSERT X-ClickHouse-Summary written_rows expected 3, got {ins_sum!r}"
            )
        if int(ins_sum["written_bytes"]) <= 0:
            raise AssertionError(
                f"INSERT X-ClickHouse-Summary written_bytes expected > 0, got {ins_sum!r}"
            )

        # 2. Truthful X-ClickHouse-Summary on SELECT (read_rows > 0, read_bytes > 0)
        sel_res = query_request(
            port,
            "SELECT count(), sum(number) FROM numbers(1000)",
            query_id="p11_obs_sel",
        )
        expect_ok(sel_res, "SELECT numbers(1000) for summary/query_log")
        sel_sum = json.loads(sel_res.headers["x-clickhouse-summary"])
        if int(sel_sum["read_rows"]) != 1000:
            raise AssertionError(
                f"SELECT X-ClickHouse-Summary read_rows expected 1000, got {sel_sum!r}"
            )
        if int(sel_sum["read_bytes"]) <= 0:
            raise AssertionError(
                f"SELECT X-ClickHouse-Summary read_bytes expected > 0, got {sel_sum!r}"
            )

        # 3. EXPLAIN ANALYZE (text) & EXPLAIN ANALYZE json = 1
        ea_txt = query_request(
            port,
            "EXPLAIN ANALYZE SELECT count(), sum(id) FROM p11_sys_seed",
            query_id="p11_obs_ea_txt",
        )
        expect_ok(ea_txt, "EXPLAIN ANALYZE text")
        ea_body = ea_txt.body.decode("utf-8", errors="replace")
        for needle in ("Query Profile Summary:", "Operator Tree:", "ReadFromMergeTree"):
            if needle not in ea_body:
                raise AssertionError(
                    f"EXPLAIN ANALYZE text missing {needle!r}: {ea_body[:400]!r}"
                )

        ea_json = query_request(
            port,
            "EXPLAIN ANALYZE json = 1 SELECT count(), sum(id) FROM p11_sys_seed",
            query_id="p11_obs_ea_json",
        )
        expect_ok(ea_json, "EXPLAIN ANALYZE json = 1")
        parsed_ea = json.loads(ea_json.body.decode("utf-8", errors="replace").strip())
        if "summary" not in parsed_ea or "plan" not in parsed_ea or "stages" not in parsed_ea:
            raise AssertionError(
                f"EXPLAIN ANALYZE json missing expected top-level keys: {list(parsed_ea.keys())!r}"
            )
        if int(parsed_ea["summary"]["wall_ns"]) <= 0:
            raise AssertionError(
                f"EXPLAIN ANALYZE json summary.wall_ns expected > 0: {parsed_ea['summary']!r}"
            )

        # 4. ?log_processors_profiles=0 suppresses operator profile logging
        no_prof = query_request(
            port,
            "SELECT count() FROM p11_sys_seed",
            query_id="p11_obs_no_prof",
            log_processors_profiles=0,
        )
        expect_ok(no_prof, "SELECT with log_processors_profiles=0")

        # 5. system.processors_profile_log has rows for EXPLAIN ANALYZE and default SELECT, but 0 for log_processors_profiles=0
        ppl_ea = query_request(
            port,
            "SELECT count() FROM system.processors_profile_log WHERE query_id = 'p11_obs_ea_json'",
        )
        expect_ok(ppl_ea, "system.processors_profile_log for EXPLAIN ANALYZE")
        if int(ppl_ea.body.strip()) <= 0:
            raise AssertionError(
                f"system.processors_profile_log missing rows for p11_obs_ea_json: {ppl_ea.body!r}"
            )

        ppl_sel = query_request(
            port,
            "SELECT count() FROM system.processors_profile_log WHERE query_id = 'p11_obs_sel'",
        )
        expect_ok(ppl_sel, "system.processors_profile_log for default SELECT")
        if int(ppl_sel.body.strip()) <= 0:
            raise AssertionError(
                f"system.processors_profile_log missing rows for p11_obs_sel: {ppl_sel.body!r}"
            )

        ppl_off = query_request(
            port,
            "SELECT count() FROM system.processors_profile_log WHERE query_id = 'p11_obs_no_prof'",
        )
        expect_ok(ppl_off, "system.processors_profile_log for log_processors_profiles=0")
        if int(ppl_off.body.strip()) != 0:
            raise AssertionError(
                f"system.processors_profile_log should have 0 rows for p11_obs_no_prof, got {ppl_off.body!r}"
            )

        # 6. Enriched system.query_log columns on INSERT and streaming SELECT
        ql_ins = query_request(
            port,
            "SELECT written_rows, written_bytes, peak_rss_bytes, wall_ns, profile_events "
            "FROM system.query_log WHERE query_id = 'p11_obs_ins'",
        )
        expect_ok(ql_ins, "enriched system.query_log for INSERT")
        ql_ins_parts = ql_ins.body.decode("utf-8", errors="replace").strip().split("\t")
        if len(ql_ins_parts) != 5:
            raise AssertionError(f"enriched query_log INSERT expected 5 cols, got {ql_ins_parts!r}")
        if int(ql_ins_parts[0]) != 3 or int(ql_ins_parts[1]) <= 0 or int(ql_ins_parts[2]) <= 0:
            raise AssertionError(f"enriched query_log INSERT metrics unexpected: {ql_ins_parts!r}")
        json.loads(ql_ins_parts[4])

        ql_sel = query_request(
            port,
            "SELECT read_rows, read_bytes, result_rows, result_bytes, peak_rss_bytes, wall_ns, profile_events "
            "FROM system.query_log WHERE query_id = 'p11_obs_sel'",
        )
        expect_ok(ql_sel, "enriched system.query_log for SELECT")
        ql_sel_parts = ql_sel.body.decode("utf-8", errors="replace").strip().split("\t")
        if len(ql_sel_parts) != 7:
            raise AssertionError(f"enriched query_log SELECT expected 7 cols, got {ql_sel_parts!r}")
        if (
            int(ql_sel_parts[0]) != 1000
            or int(ql_sel_parts[1]) <= 0
            or int(ql_sel_parts[2]) != 1
            or int(ql_sel_parts[3]) <= 0
            or int(ql_sel_parts[4]) <= 0
            or int(ql_sel_parts[5]) <= 0
        ):
            raise AssertionError(f"enriched query_log SELECT metrics unexpected: {ql_sel_parts!r}")
        json.loads(ql_sel_parts[6])

    checks.append(("EXPLAIN ANALYZE + processors_profile_log + enriched query_log + truthful summary", check_explain_analyze_and_observability))

    def check_build_options(r: HttpResult) -> None:
        rows = [
            line.split("\t")
            for line in r.body.decode("utf-8", errors="replace").strip().splitlines()
            if line
        ]
        for row in rows:
            if len(row) != 2:
                raise AssertionError(
                    f"system.build_options row expected 2 columns, got {row!r}"
                )
        kv = {row[0]: row[1] for row in rows}
        if kv.get("ENGINE_NAME") != "BloodHouse":
            raise AssertionError(
                f"system.build_options ENGINE_NAME expected 'BloodHouse', got {kv.get('ENGINE_NAME')!r}"
            )
        if kv.get("CLICKHOUSE_COMPAT_VERSION") != EXPECTED_VERSION:
            raise AssertionError(
                f"system.build_options CLICKHOUSE_COMPAT_VERSION expected {EXPECTED_VERSION!r}, "
                f"got {kv.get('CLICKHOUSE_COMPAT_VERSION')!r}"
            )

    add_table_check(
        "build_options",
        "SELECT name, value FROM system.build_options",
        check_build_options,
    )

    def check_stderr_logging() -> None:
        normal_res = query_request(
            port, "SELECT 1", query_id="p11_log_normal"
        )
        expect_ok(normal_res, "stderr normal query")
        error_res = query_request(
            port, "SELECT unknown_p11_stderr_function()", query_id="p11_log_error"
        )
        expect_error(error_res, 400, 46, "stderr error query")
        t0 = time.monotonic()
        slow_res = query_request(
            port,
            "SELECT count() FROM numbers(30000000)",
            query_id="p11_log_slow",
            timeout=60.0,
        )
        slow_elapsed_ms = (time.monotonic() - t0) * 1000.0
        expect_ok(slow_res, "stderr slow query")
        if slow_elapsed_ms < 50.0:
            # Re-run a heavier query to guarantee crossing --slow-query-ms=50.
            t1 = time.monotonic()
            slow_res = query_request(
                port,
                "SELECT count() FROM numbers(80000000)",
                query_id="p11_log_slow",
                timeout=60.0,
            )
            slow_elapsed_ms = (time.monotonic() - t1) * 1000.0
            expect_ok(slow_res, "stderr slow query (heavier retry)")

        deadline = time.monotonic() + 2.0
        text = ""
        while time.monotonic() < deadline:
            text = ctx.main_server.stderr_text()
            if all(
                qid in text
                for qid in ("p11_log_normal", "p11_log_error", "p11_log_slow")
            ):
                break
            time.sleep(0.05)
        entries = _parse_json_log_entries(text)
        if not entries:
            raise AssertionError(
                f"server stderr contains no JSON log entries; stderr tail={text[-1000:]!r}"
            )
        normal_entries = [
            (ln, obj)
            for ln, obj in entries
            if obj.get("query_id") == "p11_log_normal"
        ]
        if not any(
            obj.get("event") == "http_query"
            and obj.get("status") == 200
            and obj.get("slow") is False
            for _, obj in normal_entries
        ):
            raise AssertionError(
                f"stderr missing normal JSON http_query entry for p11_log_normal: {normal_entries!r}"
            )
        error_entries = [
            (ln, obj)
            for ln, obj in entries
            if obj.get("query_id") == "p11_log_error"
        ]
        if not any(
            obj.get("event") == "http_error"
            and obj.get("status") == 400
            and obj.get("code") == 46
            for _, obj in error_entries
        ):
            raise AssertionError(
                f"stderr missing error JSON http_error entry for p11_log_error: {error_entries!r}"
            )
        slow_entries = [
            (ln, obj)
            for ln, obj in entries
            if obj.get("query_id") == "p11_log_slow"
        ]
        matching_slow = [
            (ln, obj)
            for ln, obj in slow_entries
            if obj.get("event") == "http_query" and obj.get("slow") is True
        ]
        if not matching_slow:
            raise AssertionError(
                f"stderr missing slow JSON http_query entry with slow=true for p11_log_slow "
                f"(measured {slow_elapsed_ms:.1f} ms): {slow_entries!r}"
            )
        if not any('"slow":true' in ln for ln, _ in matching_slow):
            raise AssertionError(
                f"slow stderr line does not contain literal '\"slow\":true': {matching_slow!r}"
            )

    checks.append(("structured stderr JSON logging", check_stderr_logging))

    run_subchecks(checks)


# ==============================================================================
# Scenario 16: SIGTERM Clean Drain & clickhouse-connect Full Interop
# ==============================================================================


def scenario_16(ctx: TestContext) -> None:
    failures: list[str] = []

    def record(label: str, exc: BaseException) -> None:
        detail = f"{label}: {type(exc).__name__}: {exc}"
        if not isinstance(exc, AssertionError):
            detail += "\n" + traceback.format_exc()
        failures.append(detail)

    server = start_server(ctx.server_bin, ctx.tmp_root, "server_cc")
    client = None
    try:
        try:
            client = clickhouse_connect.get_client(
                host="127.0.0.1", port=server.port, compress=True
            )
        except Exception as exc:  # noqa: BLE001
            record("clickhouse-connect init", exc)

        if client is not None:
            try:
                client.command(
                    "CREATE TABLE cc_test (id UInt64, name String, score Float64) "
                    "ENGINE = MergeTree ORDER BY id"
                )
            except Exception as exc:  # noqa: BLE001
                record("clickhouse-connect CREATE TABLE", exc)

            def check_insert_select() -> None:
                assert client is not None
                client.insert(
                    "cc_test",
                    [[1, "alice", 9.5], [2, "bob", 8.25], [3, "carol", 10.0]],
                    column_names=["id", "name", "score"],
                )
                res = client.query(
                    "SELECT id, name, score FROM cc_test ORDER BY id"
                )
                expected = [(1, "alice", 9.5), (2, "bob", 8.25), (3, "carol", 10.0)]
                if res.result_rows != expected:
                    raise AssertionError(
                        f"clickhouse-connect SELECT result_rows expected {expected!r}, "
                        f"got {res.result_rows!r}"
                    )

            def check_version_timezone_db() -> None:
                assert client is not None
                res = client.query("SELECT version(), timezone(), currentDatabase()")
                expected = [(EXPECTED_VERSION, "UTC", "default")]
                if res.result_rows != expected:
                    raise AssertionError(
                        f"clickhouse-connect SELECT version/timezone/currentDatabase expected "
                        f"{expected!r}, got {res.result_rows!r}"
                    )

            def check_settings_query() -> None:
                assert client is not None
                res = client.query(
                    "SELECT name, value, readonly FROM system.settings LIMIT 10000"
                )
                if len(res.result_rows) == 0:
                    raise AssertionError("clickhouse-connect system.settings query returned 0 rows")
                by_name = {row[0]: (row[1], row[2]) for row in res.result_rows}
                if "max_execution_time" not in by_name:
                    raise AssertionError(
                        "clickhouse-connect system.settings query missing max_execution_time"
                    )
                val, readonly = by_name["max_execution_time"]
                if not isinstance(val, str) or not isinstance(readonly, int):
                    raise AssertionError(
                        f"system.settings row types unexpected: value={val!r} ({type(val).__name__}), "
                        f"readonly={readonly!r} ({type(readonly).__name__})"
                    )

            def check_system_columns_query() -> None:
                assert client is not None
                res = client.query(
                    "SELECT * FROM system.columns WHERE table = 'cc_test'"
                )
                cols = list(res.column_names)
                if "name" not in cols or "type" not in cols:
                    raise AssertionError(
                        f"system.columns result missing name/type columns: {cols!r}"
                    )
                name_idx = cols.index("name")
                type_idx = cols.index("type")
                pairs = [(row[name_idx], row[type_idx]) for row in res.result_rows]
                expected = [
                    ("id", "UInt64"),
                    ("name", "String"),
                    ("score", "Float64"),
                ]
                if sorted(pairs) != sorted(expected):
                    raise AssertionError(
                        f"system.columns for cc_test expected {expected!r}, got {pairs!r}"
                    )

            for label, fn in (
                ("clickhouse-connect insert + select", check_insert_select),
                ("clickhouse-connect version/timezone/currentDatabase", check_version_timezone_db),
                ("clickhouse-connect system.settings", check_settings_query),
                ("clickhouse-connect system.columns", check_system_columns_query),
            ):
                try:
                    fn()
                except Exception as exc:  # noqa: BLE001
                    record(label, exc)

            try:
                client.close()
            except Exception:  # noqa: BLE001
                pass
            client = None

        # SIGTERM after queries: exit 0 within 5 seconds.
        rc, elapsed = server.stop_clean(timeout=5.0)
        if rc is None:
            failures.append(
                f"SIGTERM after queries: server did not exit within 5s (elapsed={elapsed:.3f}s)"
            )
        elif rc != 0:
            failures.append(
                f"SIGTERM after queries: expected exit code 0, got {rc} (elapsed={elapsed:.3f}s)"
            )
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:  # noqa: BLE001
                pass
        try:
            if server.proc.poll() is None:
                server.stop_force()
            else:
                server._close()
        except Exception:  # noqa: BLE001
            pass

    # SIGTERM while idle on a fresh server instance.
    idle = None
    try:
        idle = start_server(ctx.server_bin, ctx.tmp_root, "server_idle")
        rc, elapsed = idle.stop_clean(timeout=5.0)
        if rc is None:
            failures.append(
                f"SIGTERM while idle: server did not exit within 5s (elapsed={elapsed:.3f}s)"
            )
        elif rc != 0:
            failures.append(
                f"SIGTERM while idle: expected exit code 0, got {rc} (elapsed={elapsed:.3f}s)"
            )
    except Exception as exc:  # noqa: BLE001
        failures.append(f"idle server SIGTERM check: {type(exc).__name__}: {exc}")
    finally:
        if idle is not None:
            try:
                idle.stop_force()
            except Exception:  # noqa: BLE001
                pass

    if failures:
        raise AssertionError(" || ".join(failures))


# ==============================================================================
# Runner
# ==============================================================================

SCENARIOS: list[tuple[int, str, Callable[[TestContext], None]]] = [
    (1, "Multi-DB Routing (?database= / X-ClickHouse-Database / currentDatabase())", scenario_1),
    (2, "Live now() / today() wall clock", scenario_2),
    (3, "version(), timezone(), uptime()", scenario_3),
    (4, "HTTP compression both directions (gzip/zstd + curl --compressed)", scenario_4),
    (5, "ClickHouse native LZ4 block framing (compress=1 / decompress=1)", scenario_5),
    (6, "Large > 10 MiB POST bulk ingest", scenario_6),
    (7, "Chunked streaming first-byte-before-completion + buffered keep-alive", scenario_7),
    (8, "True concurrency & < 50 ms control plane", scenario_8),
    (9, "KILL QUERY WHERE ... TEST / SYNC / ASYNC -> Code 394", scenario_9),
    (10, "Mid-stream TCP disconnect cancellation (Exchange.on_close)", scenario_10),
    (11, "max_execution_time timeout -> Code 159", scenario_11),
    (12, "max_memory_usage & --max-server-memory-usage -> Code 241", scenario_12),
    (13, "readonly=1 -> 164, unknown setting -> 115, diagnostic headers", scenario_13),
    (14, "Security: ServerExternalFiles default denial & --user-files-path sandbox", scenario_14),
    (15, "All 14 system.* tables, EXPLAIN ANALYZE, truthful summary & stderr logging", scenario_15),
    (16, "SIGTERM clean drain & clickhouse-connect full interop", scenario_16),
]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Phase 11 live :8123 HTTP end-to-end test suite"
    )
    parser.add_argument(
        "--server-bin",
        default=None,
        help=(
            "Path to bloodhouse-server release binary "
            "(default: <repo_root>/dist/bloodhouse-server)"
        ),
    )
    args = parser.parse_args(argv)
    server_bin = args.server_bin or default_server_bin()
    if not os.path.isfile(server_bin) or not os.access(server_bin, os.X_OK):
        print(
            f"ERROR: bloodhouse-server binary not found or not executable: {server_bin}",
            file=sys.stderr,
        )
        return 2

    tmp_base = "/tmp/opencode" if os.path.isdir("/tmp/opencode") else None
    tmp_root = tempfile.mkdtemp(prefix="bh_http_phase11_", dir=tmp_base)
    main_server: ServerProcess | None = None
    passed = 0
    failed = 0
    print(f"bloodhouse-server: {server_bin}")
    print(f"temp dir: {tmp_root}")
    try:
        main_server = start_server(server_bin, tmp_root, "server_main")
        ctx = TestContext(server_bin=server_bin, tmp_root=tmp_root, main_server=main_server)
        for number, title, fn in SCENARIOS:
            print(f"\n[{number:02d}/16] {title}")
            try:
                fn(ctx)
                passed += 1
                print("  [PASS]")
            except Exception as exc:  # noqa: BLE001
                failed += 1
                print(f"  [FAIL] {type(exc).__name__}: {exc}")
                if not isinstance(exc, AssertionError):
                    traceback.print_exc()
    finally:
        if main_server is not None:
            main_server.stop_force()
        shutil.rmtree(tmp_root, ignore_errors=True)

    print(f"\nSummary: {passed}/16 scenarios passed, {failed} failed")
    return 0 if passed == 16 and failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
