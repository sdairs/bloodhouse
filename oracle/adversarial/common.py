#!/usr/bin/env python3
"""Shared utilities for BloodHouse adversarial verification harnesses.

Provides:
- Canonical paths (always placing DBs and spill dirs under ``/home/al/data/adversarial``).
- ``PersistentHttpClient``: HTTP/1.1 keep-alive client returning ``(status, headers, body, elapsed_s)``.
- ``BloodHouseServer`` & ``ClickHouseServer`` context managers with optional cgroup v2
  limits (``systemd-run --user --scope`` or ``sudo systemd-run --scope`` for block I/O),
  ``ulimit -n``, ``BLOOD_THREADS``, ``/proc/<pid>`` RSS/FD sampling, cgroup
  ``memory.events``/``memory.peak`` capture, and graceful ``SIGTERM`` shutdown.
- ``compare_results``: strict type-aware TabSeparated parity comparator.

Uses only the Python 3 standard library.
"""

from __future__ import annotations

import grp
import http.client
import math
import os
import pwd
import shlex
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.parse
from collections import Counter, defaultdict
from typing import Any

# ---------------------------------------------------------------------------
# Canonical paths
# ---------------------------------------------------------------------------

REPO_ROOT = "/home/al/bloodhouse"
BH_SERVER = os.path.join(REPO_ROOT, "dist", "bloodhouse-server")
BH_LOCAL = os.path.join(REPO_ROOT, "dist", "bloodhouse-local")
CH_BIN = os.path.join(REPO_ROOT, "oracle", "bin", "clickhouse")
ADV_DATA_ROOT = "/home/al/data/adversarial"


# ---------------------------------------------------------------------------
# Path & system helpers
# ---------------------------------------------------------------------------

def ensure_adv_dir(*parts: str, base: str = ADV_DATA_ROOT) -> str:
    """Create and return a directory under *base*, refusing ``/tmp`` paths."""
    root = os.path.realpath(base)
    if root == "/tmp" or root.startswith("/tmp/"):
        raise ValueError(f"Refusing to place adversarial data or spill under /tmp: {root}")
    path = os.path.join(root, *parts) if parts else root
    real = os.path.realpath(path)
    if real == "/tmp" or real.startswith("/tmp/"):
        raise ValueError(f"Refusing to place adversarial data or spill under /tmp: {real}")
    os.makedirs(path, exist_ok=True)
    return path


def utc_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = os.environ.copy()
    env["TZ"] = "UTC"
    if extra:
        for k, v in extra.items():
            env[str(k)] = str(v)
    return env


def pick_free_port(preferred: int = 0) -> int:
    """Bind an ephemeral localhost TCP port and return its number."""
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


def read_proc_status(pid: int | None) -> dict[str, int | None]:
    """Read ``VmRSS`` and ``VmHWM`` (in KiB) from ``/proc/<pid>/status``."""
    out: dict[str, int | None] = {"vm_rss_kib": None, "vm_hwm_kib": None}
    if not pid or pid <= 0:
        return out
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        out["vm_rss_kib"] = int(parts[1])
                elif line.startswith("VmHWM:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        out["vm_hwm_kib"] = int(parts[1])
    except OSError:
        pass
    return out


def read_proc_rss_mib(pid: int | None) -> tuple[float | None, float | None]:
    """Return ``(VmHWM_MiB, VmRSS_MiB)`` matching ``bench_http_server.py``."""
    st = read_proc_status(pid)
    hwm = round(st["vm_hwm_kib"] / 1024.0, 3) if st["vm_hwm_kib"] is not None else None
    rss = round(st["vm_rss_kib"] / 1024.0, 3) if st["vm_rss_kib"] is not None else None
    return hwm, rss


def read_proc_fd_count(pid: int | None) -> int | None:
    """Return open file descriptor count from ``/proc/<pid>/fd``."""
    if not pid or pid <= 0:
        return None
    try:
        return len(os.listdir(f"/proc/{pid}/fd"))
    except OSError:
        return None


def resolve_cgroup_dir(pid: int | None) -> str | None:
    """Resolve the cgroup v2 directory path for *pid*."""
    if not pid or pid <= 0:
        return None
    try:
        with open(f"/proc/{pid}/cgroup", "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if line.startswith("0::"):
                    rel = line[3:].lstrip("/")
                    full = os.path.join("/sys/fs/cgroup", rel) if rel else "/sys/fs/cgroup"
                    if os.path.isdir(full):
                        return full
    except OSError:
        pass
    return None


def read_cgroup_memory_stats(cgroup_dir: str | None) -> dict[str, int | None]:
    """Read ``memory.events`` (``oom``, ``oom_kill``) and ``memory.peak`` from cgroup v2."""
    stats: dict[str, int | None] = {
        "oom": None,
        "oom_kill": None,
        "memory_peak_bytes": None,
    }
    if not cgroup_dir:
        return stats
    events_path = os.path.join(cgroup_dir, "memory.events")
    try:
        with open(events_path, "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                parts = line.split()
                if len(parts) == 2 and parts[1].isdigit():
                    if parts[0] == "oom":
                        stats["oom"] = int(parts[1])
                    elif parts[0] == "oom_kill":
                        stats["oom_kill"] = int(parts[1])
    except OSError:
        pass
    peak_path = os.path.join(cgroup_dir, "memory.peak")
    try:
        with open(peak_path, "r", encoding="utf-8", errors="replace") as fh:
            raw = fh.read().strip()
            if raw.isdigit():
                stats["memory_peak_bytes"] = int(raw)
    except OSError:
        pass
    return stats


def tail_file(path: str, max_bytes: int = 8000) -> str:
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - max_bytes))
            return fh.read().decode("utf-8", "replace")
    except OSError:
        return ""


def write_clickhouse_server_config(
    cfg_dir: str,
    ch_db: str,
    http_port: int,
    tcp_port: int,
    interserver_port: int,
) -> str:
    """Write an isolated minimal ClickHouse server config."""
    os.makedirs(cfg_dir, exist_ok=True)
    user_files_dir = os.path.join(cfg_dir, "user_files")
    format_schemas_dir = os.path.join(cfg_dir, "format_schemas")
    log_dir = os.path.join(cfg_dir, "logs")
    tmp_dir = os.path.join(ch_db, "tmp")
    for d in (user_files_dir, format_schemas_dir, log_dir, tmp_dir):
        os.makedirs(d, exist_ok=True)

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
    <mark_cache_size>536870912</mark_cache_size>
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


# ---------------------------------------------------------------------------
# HTTP/1.1 keep-alive client
# ---------------------------------------------------------------------------

class PersistentHttpClient:
    """HTTP/1.1 keep-alive client over ``http.client.HTTPConnection``."""

    def __init__(self, host: str = "127.0.0.1", port: int = 8123, timeout: float = 120.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self._conn: http.client.HTTPConnection | None = None

    def __enter__(self) -> "PersistentHttpClient":
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()

    def _ensure_conn(self, timeout: float) -> http.client.HTTPConnection:
        if self._conn is None:
            self._conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        else:
            self._conn.timeout = timeout
            if self._conn.sock is not None:
                try:
                    self._conn.sock.settimeout(timeout)
                except OSError:
                    pass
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

    def ping_timed(self, timeout: float = 5.0) -> tuple[int, dict[str, str], bytes, float]:
        """Issue ``GET /ping`` and return ``(status, headers, body_bytes, elapsed_s)``."""
        return self.query(
            None,
            method="GET",
            path="/ping",
            timeout=timeout,
            retry_on_reset=False,
        )

    def query(
        self,
        sql: str | None = None,
        params: dict[str, Any] | None = None,
        body: bytes | str | None = None,
        timeout: float = 120.0,
        *,
        method: str = "POST",
        path: str = "/",
        headers: dict[str, str] | None = None,
        retry_on_reset: bool = False,
    ) -> tuple[int, dict[str, str], bytes, float]:
        """Send an HTTP/1.1 request and return ``(status, headers, body_bytes, elapsed_s)``.

        Connection reset / broken pipe retries are performed ONLY when
        ``retry_on_reset=True``.
        """
        target = path
        if params:
            qs = urllib.parse.urlencode({k: str(v) for k, v in params.items()})
            target = f"{path}?{qs}" if "?" not in path else f"{path}&{qs}"

        payload: bytes | None
        if body is not None:
            payload = body.encode("utf-8") if isinstance(body, str) else bytes(body)
        elif sql is not None:
            payload = sql.encode("utf-8")
        else:
            payload = None

        req_headers = {"Connection": "keep-alive"}
        if payload is not None:
            req_headers["Content-Type"] = "text/plain; charset=utf-8"
        if headers:
            req_headers.update(headers)

        attempts = 2 if retry_on_reset else 1
        last_exc: Exception | None = None
        for attempt in range(attempts):
            conn = self._ensure_conn(timeout)
            t0 = time.perf_counter()
            try:
                conn.request(method, target, body=payload, headers=req_headers)
                resp = conn.getresponse()
                raw = resp.read()
                elapsed_s = time.perf_counter() - t0
                resp_headers = {k.lower(): v for k, v in resp.getheaders()}
                conn_hdr = resp_headers.get("connection", "").lower()
                if resp.will_close or conn_hdr == "close":
                    self.close()
                return int(resp.status), resp_headers, raw, elapsed_s
            except (http.client.RemoteDisconnected, BrokenPipeError, ConnectionResetError) as exc:
                self.close()
                last_exc = exc
                if attempt + 1 < attempts:
                    continue
                raise
            except (OSError, http.client.HTTPException):
                self.close()
                raise
        assert last_exc is not None
        raise last_exc


# ---------------------------------------------------------------------------
# Managed server context managers
# ---------------------------------------------------------------------------

def _current_user_group() -> tuple[str, str]:
    try:
        user = pwd.getpwuid(os.getuid()).pw_name
    except KeyError:
        user = "al"
    try:
        group = grp.getgrgid(os.getgid()).gr_name
    except KeyError:
        group = "al"
    return user, group


class _ManagedServer:
    """Base context manager for BloodHouse and ClickHouse HTTP servers."""

    label: str = "server"

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        stderr_log: str | None = None,
        stdout_log: str | None = None,
        startup_timeout: float = 60.0,
        memory_max: str | None = None,
        memory_high: str | None = None,
        memory_swap_max: str | None = None,
        cpu_quota: str | None = None,
        io_read_bw: str | None = None,
        io_write_bw: str | None = None,
        io_device: str = "/dev/vdb",
        nofile: int | None = None,
        blood_threads: int | None = None,
        env_extra: dict[str, str] | None = None,
    ) -> None:
        self.host = host
        self.port = pick_free_port(port)
        self.stderr_log = stderr_log
        self.stdout_log = stdout_log
        self.startup_timeout = startup_timeout
        self.memory_max = memory_max
        self.memory_high = memory_high
        self.memory_swap_max = memory_swap_max
        self.cpu_quota = cpu_quota
        self.io_read_bw = io_read_bw
        self.io_write_bw = io_write_bw
        self.io_device = io_device
        self.nofile = nofile
        self.blood_threads = blood_threads
        self.env_extra = dict(env_extra or {})

        self.proc: subprocess.Popen[bytes] | None = None
        self.pid: int | None = None
        self.used_sudo: bool = False
        self.cgroup_dir: str | None = None
        self.exit_code: int | None = None
        self.startup_ms: float | None = None
        self.max_oom: int | None = None
        self.max_oom_kill: int | None = None
        self.peak_memory_bytes: int | None = None
        self.peak_rss_kib: int | None = None
        self.final_cgroup_stats: dict[str, int | None] = {
            "oom": None,
            "oom_kill": None,
            "memory_peak_bytes": None,
        }
        self._meta_dir: str | None = None
        self._pid_file: str | None = None
        self._stdout_fh: Any = None
        self._stderr_fh: Any = None
        self._lock = threading.Lock()
        self._stopped = False

    def _build_server_cmd_and_env(self) -> tuple[list[str], dict[str, str]]:
        raise NotImplementedError

    def _prepare(self) -> None:
        pass

    def _cleanup_meta(self) -> None:
        if self._meta_dir:
            shutil.rmtree(self._meta_dir, ignore_errors=True)
            self._meta_dir = None

    def _wrap_command(
        self,
        cmd: list[str],
        env_overrides: dict[str, str],
        pid_file: str,
    ) -> list[str]:
        # Build shell launcher that records exact server PID (survives sudo/systemd-run/exec)
        # and optionally applies `ulimit -n`.
        parts: list[str] = [f"echo $$ > {shlex.quote(pid_file)}"]
        if self.nofile is not None and self.nofile > 0:
            parts.append(f"ulimit -n {int(self.nofile)}")
        env_pairs = [f"{k}={v}" for k, v in env_overrides.items()]
        exec_prefix = "exec env " + " ".join(shlex.quote(p) for p in env_pairs) + " " if env_pairs else "exec "
        parts.append(exec_prefix + '"$@"')
        inner = ["bash", "-c", " && ".join(parts), "_"] + cmd

        use_io = bool(self.io_read_bw or self.io_write_bw)
        use_cgroup = use_io or any(
            v is not None and str(v) != ""
            for v in (self.memory_max, self.memory_high, self.memory_swap_max, self.cpu_quota)
        )
        if not use_cgroup:
            return inner

        props: list[str] = []
        if self.memory_max is not None:
            props += ["-p", f"MemoryMax={self.memory_max}"]
        if self.memory_high is not None:
            props += ["-p", f"MemoryHigh={self.memory_high}"]
        if self.memory_swap_max is not None:
            props += ["-p", f"MemorySwapMax={self.memory_swap_max}"]
        if self.cpu_quota is not None:
            props += ["-p", f"CPUQuota={self.cpu_quota}"]
        if self.io_read_bw is not None:
            props += ["-p", f"IOReadBandwidthMax={self.io_device} {self.io_read_bw}"]
        if self.io_write_bw is not None:
            props += ["-p", f"IOWriteBandwidthMax={self.io_device} {self.io_write_bw}"]

        if use_io:
            user, group = _current_user_group()
            self.used_sudo = True
            return [
                "sudo",
                "systemd-run",
                "--scope",
                "--quiet",
                "-p", f"User={user}",
                "-p", f"Group={group}",
                *props,
                "--",
                *inner,
            ]
        return [
            "systemd-run",
            "--user",
            "--scope",
            "--quiet",
            *props,
            "--",
            *inner,
        ]

    def _read_server_pid(self) -> int | None:
        if self._pid_file and os.path.isfile(self._pid_file):
            try:
                raw = open(self._pid_file, "r", encoding="utf-8").read().strip()
                if raw.isdigit():
                    return int(raw)
            except OSError:
                pass
        return self.proc.pid if self.proc is not None and not self.used_sudo else None

    def start(self) -> "_ManagedServer":
        self._meta_dir = tempfile.mkdtemp(prefix=f"bh_adv_{self.label}_")
        self._pid_file = os.path.join(self._meta_dir, "server.pid")
        self._prepare()
        cmd, env_overrides = self._build_server_cmd_and_env()
        if self.blood_threads is not None:
            env_overrides["BLOOD_THREADS"] = str(self.blood_threads)
        env_overrides.update(self.env_extra)
        env_overrides.setdefault("TZ", "UTC")

        wrapped = self._wrap_command(cmd, env_overrides, self._pid_file)
        if self.stderr_log is None:
            self.stderr_log = os.path.join(self._meta_dir, f"{self.label}.stderr.log")
        else:
            os.makedirs(os.path.dirname(os.path.abspath(self.stderr_log)), exist_ok=True)
        if self.stdout_log is not None:
            os.makedirs(os.path.dirname(os.path.abspath(self.stdout_log)), exist_ok=True)
            self._stdout_fh = open(self.stdout_log, "wb")
            stdout_target: Any = self._stdout_fh
        else:
            stdout_target = subprocess.DEVNULL
        self._stderr_fh = open(self.stderr_log, "wb")

        proc_env = utc_env(env_overrides)
        self.proc = subprocess.Popen(
            wrapped,
            stdin=subprocess.DEVNULL,
            stdout=stdout_target,
            stderr=self._stderr_fh,
            env=proc_env,
            start_new_session=True,
        )
        self._wait_ready()
        return self

    def _wait_ready(self) -> None:
        assert self.proc is not None
        t0 = time.perf_counter()
        deadline = time.monotonic() + self.startup_timeout
        client = PersistentHttpClient(self.host, self.port, timeout=2.0)
        try:
            while time.monotonic() < deadline:
                rc = self.proc.poll()
                if rc is not None:
                    self.exit_code = rc
                    tail = tail_file(self.stderr_log or "")
                    raise RuntimeError(
                        f"{self.label} exited prematurely with code {rc} during startup.\n{tail}"
                    )
                if self.pid is None:
                    self.pid = self._read_server_pid()
                if self.pid is not None and self.cgroup_dir is None:
                    self.cgroup_dir = resolve_cgroup_dir(self.pid)
                if client.ping(timeout=1.0):
                    self.pid = self._read_server_pid() or self.pid
                    if self.pid is not None and self.cgroup_dir is None:
                        self.cgroup_dir = resolve_cgroup_dir(self.pid)
                    self.startup_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                    self.snapshot_stats()
                    return
                time.sleep(0.05)
        finally:
            client.close()
        tail = tail_file(self.stderr_log or "")
        raise RuntimeError(
            f"{self.label} did not respond 200 to /ping within {self.startup_timeout:.1f}s.\n{tail}"
        )

    def client(self, timeout: float = 120.0) -> PersistentHttpClient:
        return PersistentHttpClient(self.host, self.port, timeout=timeout)

    def is_alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def proc_stats(self) -> dict[str, Any]:
        pid = self._read_server_pid() or self.pid
        st = read_proc_status(pid)
        fd_count = read_proc_fd_count(pid)
        hwm_kib = st["vm_hwm_kib"]
        rss_kib = st["vm_rss_kib"]
        if hwm_kib is not None:
            self.peak_rss_kib = hwm_kib if self.peak_rss_kib is None else max(self.peak_rss_kib, hwm_kib)
        return {
            "pid": pid,
            "vm_rss_kib": rss_kib,
            "vm_hwm_kib": hwm_kib,
            "vm_rss_mib": round(rss_kib / 1024.0, 3) if rss_kib is not None else None,
            "vm_hwm_mib": round(hwm_kib / 1024.0, 3) if hwm_kib is not None else None,
            "fd_count": fd_count,
        }

    def cgroup_stats(self) -> dict[str, Any]:
        # Always re-resolve while alive: systemd-run --scope may move the PID out of
        # the parent cgroup (e.g. init.scope) slightly after the pidfile is written.
        resolved = resolve_cgroup_dir(self._read_server_pid() or self.pid)
        if resolved is not None:
            self.cgroup_dir = resolved
        cg = read_cgroup_memory_stats(self.cgroup_dir)
        if cg["oom"] is not None:
            self.max_oom = cg["oom"] if self.max_oom is None else max(self.max_oom, cg["oom"])
        if cg["oom_kill"] is not None:
            self.max_oom_kill = (
                cg["oom_kill"] if self.max_oom_kill is None else max(self.max_oom_kill, cg["oom_kill"])
            )
        if cg["memory_peak_bytes"] is not None:
            self.peak_memory_bytes = (
                cg["memory_peak_bytes"]
                if self.peak_memory_bytes is None
                else max(self.peak_memory_bytes, cg["memory_peak_bytes"])
            )
        return {
            "cgroup_dir": self.cgroup_dir,
            **cg,
        }

    def snapshot_stats(self) -> dict[str, Any]:
        return {
            "proc": self.proc_stats(),
            "cgroup": self.cgroup_stats(),
        }

    def stop(self, timeout: float = 15.0) -> int | None:
        with self._lock:
            if self._stopped:
                return self.exit_code
            self._stopped = True

        # Capture cgroup & proc stats before terminating (systemd deletes scope cgroup on exit).
        try:
            self.proc_stats()
            cg = self.cgroup_stats()
            self.final_cgroup_stats = {
                "oom": self.max_oom if self.max_oom is not None else cg.get("oom"),
                "oom_kill": self.max_oom_kill if self.max_oom_kill is not None else cg.get("oom_kill"),
                "memory_peak_bytes": (
                    self.peak_memory_bytes
                    if self.peak_memory_bytes is not None
                    else cg.get("memory_peak_bytes")
                ),
            }
        except OSError:
            pass

        if self.proc is not None and self.proc.poll() is None:
            target_pid = self._read_server_pid() or self.pid
            sent = False
            if target_pid is not None and target_pid > 0:
                try:
                    os.kill(target_pid, signal.SIGTERM)
                    sent = True
                except PermissionError:
                    if self.used_sudo:
                        subprocess.run(
                            ["sudo", "kill", "-TERM", str(target_pid)],
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL,
                            check=False,
                        )
                        sent = True
                except OSError:
                    pass
            if not sent:
                try:
                    os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
                except OSError:
                    try:
                        self.proc.terminate()
                    except OSError:
                        pass

            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                rc = self.proc.poll()
                if rc is not None:
                    self.exit_code = rc
                    break
                time.sleep(0.05)

            if self.proc.poll() is None:
                if target_pid is not None and target_pid > 0:
                    try:
                        os.kill(target_pid, signal.SIGKILL)
                    except PermissionError:
                        if self.used_sudo:
                            subprocess.run(
                                ["sudo", "kill", "-KILL", str(target_pid)],
                                stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL,
                                check=False,
                            )
                    except OSError:
                        pass
                try:
                    os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
                except OSError:
                    try:
                        self.proc.kill()
                    except OSError:
                        pass
                try:
                    self.exit_code = self.proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    self.exit_code = None
            else:
                self.exit_code = self.proc.returncode
        elif self.proc is not None:
            self.exit_code = self.proc.returncode

        for fh in (self._stdout_fh, self._stderr_fh):
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass
        self._stdout_fh = None
        self._stderr_fh = None
        self._cleanup_meta()
        return self.exit_code

    def __enter__(self) -> "_ManagedServer":
        return self.start()

    def __exit__(self, *_exc: Any) -> None:
        self.stop()


class BloodHouseServer(_ManagedServer):
    """Context manager launching ``dist/bloodhouse-server``."""

    label = "bloodhouse-server"

    def __init__(
        self,
        db_dir: str,
        *,
        binary: str = BH_SERVER,
        threads: int = 4,
        http_workers: int = 24,
        merge_threads: int | None = 0,
        spill_dir: str | None = None,
        default_format: str = "TabSeparated",
        max_server_memory_usage: int | None = None,
        max_bytes_before_external_group_by: int | None = None,
        max_bytes_before_external_sort: int | None = None,
        max_bytes_before_external_distinct: int | None = None,
        max_bytes_in_join: int | None = None,
        max_bytes_before_external_limit_by: int | None = None,
        uncompressed_cache_size: int | None = None,
        slow_query_ms: int | None = None,
        extra_args: list[str] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.db_dir = os.path.abspath(db_dir)
        self.binary = binary
        self.threads = threads
        self.http_workers = http_workers
        self.merge_threads = merge_threads
        self.spill_dir = os.path.abspath(spill_dir) if spill_dir is not None else None
        self.default_format = default_format
        self.max_server_memory_usage = max_server_memory_usage
        self.max_bytes_before_external_group_by = max_bytes_before_external_group_by
        self.max_bytes_before_external_sort = max_bytes_before_external_sort
        self.max_bytes_before_external_distinct = max_bytes_before_external_distinct
        self.max_bytes_in_join = max_bytes_in_join
        self.max_bytes_before_external_limit_by = max_bytes_before_external_limit_by
        self.uncompressed_cache_size = uncompressed_cache_size
        self.slow_query_ms = slow_query_ms
        self.extra_args = list(extra_args or [])

    def _prepare(self) -> None:
        os.makedirs(self.db_dir, exist_ok=True)
        # Only create spill_dir if it doesn't already exist (preserves chmod 0555 fault injection).
        if self.spill_dir is not None and not os.path.exists(self.spill_dir):
            os.makedirs(self.spill_dir, exist_ok=True)

    def _build_server_cmd_and_env(self) -> tuple[list[str], dict[str, str]]:
        cmd = [
            self.binary,
            "--host", self.host,
            "--port", str(self.port),
            "--path", self.db_dir,
            "--format", self.default_format,
            "--threads", str(self.threads),
            "--http-workers", str(self.http_workers),
        ]
        if self.merge_threads is not None:
            cmd += ["--merge-threads", str(self.merge_threads)]
        if self.spill_dir is not None:
            cmd += ["--spill-dir", self.spill_dir]
        if self.max_server_memory_usage is not None:
            cmd += ["--max-server-memory-usage", str(self.max_server_memory_usage)]
        if self.max_bytes_before_external_group_by is not None:
            cmd += ["--max-bytes-before-external-group-by", str(self.max_bytes_before_external_group_by)]
        if self.max_bytes_before_external_sort is not None:
            cmd += ["--max-bytes-before-external-sort", str(self.max_bytes_before_external_sort)]
        if self.max_bytes_before_external_distinct is not None:
            cmd += ["--max-bytes-before-external-distinct", str(self.max_bytes_before_external_distinct)]
        if self.max_bytes_in_join is not None:
            cmd += ["--max-bytes-in-join", str(self.max_bytes_in_join)]
        if self.max_bytes_before_external_limit_by is not None:
            cmd += ["--max-bytes-before-external-limit-by", str(self.max_bytes_before_external_limit_by)]
        if self.uncompressed_cache_size is not None:
            cmd += ["--uncompressed-cache-size", str(self.uncompressed_cache_size)]
        if self.slow_query_ms is not None:
            cmd += ["--slow-query-ms", str(self.slow_query_ms)]
        cmd += self.extra_args
        return cmd, {}


class ClickHouseServer(_ManagedServer):
    """Context manager launching ``oracle/bin/clickhouse server``."""

    label = "clickhouse-server"

    def __init__(
        self,
        db_dir: str,
        *,
        cfg_dir: str | None = None,
        binary: str = CH_BIN,
        tcp_port: int = 0,
        interserver_port: int = 0,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.db_dir = os.path.abspath(db_dir)
        self._explicit_cfg_dir = os.path.abspath(cfg_dir) if cfg_dir else None
        self.binary = binary
        self.tcp_port = pick_free_port(tcp_port)
        while self.tcp_port == self.port:
            self.tcp_port = pick_free_port(0)
        self.interserver_port = pick_free_port(interserver_port)
        while self.interserver_port in (self.port, self.tcp_port):
            self.interserver_port = pick_free_port(0)
        self._cfg_xml: str | None = None

    def _prepare(self) -> None:
        os.makedirs(self.db_dir, exist_ok=True)
        cfg_dir = self._explicit_cfg_dir or os.path.join(self._meta_dir or self.db_dir, "ch_cfg")
        self._cfg_xml = write_clickhouse_server_config(
            cfg_dir,
            self.db_dir,
            http_port=self.port,
            tcp_port=self.tcp_port,
            interserver_port=self.interserver_port,
        )

    def _build_server_cmd_and_env(self) -> tuple[list[str], dict[str, str]]:
        assert self._cfg_xml is not None
        assert self._pid_file is not None
        cmd = [
            self.binary,
            "server",
            f"--config-file={self._cfg_xml}",
            f"--pid-file={self._pid_file}",
        ]
        env = {"CLICKHOUSE_WATCHDOG_ENABLE": "0"}
        return cmd, env


# ---------------------------------------------------------------------------
# Strict type-aware TabSeparated parity comparator
# ---------------------------------------------------------------------------

def parse_tsv(text: str) -> list[list[str]]:
    """Parse ClickHouse ``TabSeparated`` output into a list of cell lists."""
    if text == "":
        return []
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    rows: list[list[str]] = []
    for line in lines:
        if line.endswith("\r"):
            line = line[:-1]
        rows.append(line.split("\t"))
    return rows


def _float_equal(a: str, b: str, tol: float) -> bool:
    if a == b:
        return True
    try:
        fa = float(a)
        fb = float(b)
    except ValueError:
        return False
    if math.isnan(fa) or math.isnan(fb):
        return math.isnan(fa) and math.isnan(fb)
    if math.isinf(fa) or math.isinf(fb):
        return fa == fb
    return math.isclose(fa, fb, rel_tol=tol, abs_tol=min(tol, 1e-9))


def _cell_equal_typed(
    a: str,
    b: str,
    col_idx: int,
    float_cols: frozenset[int],
    decimal_cols: frozenset[int],
    tol: float,
) -> bool:
    # Decimal and all non-float types strictly require exact string equality.
    if col_idx in decimal_cols or col_idx not in float_cols:
        return a == b
    return _float_equal(a, b, tol)


def _row_equal_typed(
    ra: list[str] | tuple[str, ...],
    rb: list[str] | tuple[str, ...],
    float_cols: frozenset[int],
    decimal_cols: frozenset[int],
    tol: float,
) -> bool:
    if len(ra) != len(rb):
        return False
    for i, (ca, cb) in enumerate(zip(ra, rb)):
        if not _cell_equal_typed(ca, cb, i, float_cols, decimal_cols, tol):
            return False
    return True


def _format_row_diff(
    idx: int,
    ch_row: list[str] | tuple[str, ...],
    bh_row: list[str] | tuple[str, ...],
    float_cols: frozenset[int],
    decimal_cols: frozenset[int],
    tol: float,
) -> str:
    if len(ch_row) != len(bh_row):
        return f"  row[{idx}] width mismatch: ch={len(ch_row)} bh={len(bh_row)} ch={ch_row!r} bh={bh_row!r}"
    bad_cols: list[str] = []
    for c, (ca, cb) in enumerate(zip(ch_row, bh_row)):
        if not _cell_equal_typed(ca, cb, c, float_cols, decimal_cols, tol):
            kind = "decimal" if c in decimal_cols else ("float" if c in float_cols else "strict")
            bad_cols.append(f"col[{c}]({kind}): ch={ca!r} != bh={cb!r}")
    return f"  row[{idx}]: " + "; ".join(bad_cols[:6])


def _normalize_col_set(cols: frozenset[int] | set[int] | tuple[int, ...] | list[int]) -> frozenset[int]:
    return frozenset(c for c in cols if isinstance(c, int))


def compare_results(
    ch_text: str,
    bh_text: str,
    ordered: bool = True,
    float_cols: frozenset[int] = frozenset(),
    decimal_cols: frozenset[int] = frozenset(),
    has_limit: bool = False,
    tol: float = 1e-6,
) -> tuple[bool, str]:
    """Compare ClickHouse and BloodHouse ``TabSeparated`` outputs strictly.

    - Columns NOT in ``float_cols`` (including Decimal, Int, String, Date,
      DateTime64, FixedString, Array, Tuple, Map) require **exact string equality**.
    - Columns in ``decimal_cols`` ALWAYS require exact string equality.
    - Columns in ``float_cols`` (and not in ``decimal_cols``) allow relative
      tolerance ``tol`` with ``nan == nan``, ``inf == inf``, ``-inf == -inf``.
    - When ``ordered=False``, compares rows as an unordered multiset.

    Returns ``(matched, diff_str)``.
    """
    fcols = _normalize_col_set(float_cols) - _normalize_col_set(decimal_cols)
    dcols = _normalize_col_set(decimal_cols)

    ch_rows = parse_tsv(ch_text)
    bh_rows = parse_tsv(bh_text)

    if len(ch_rows) != len(bh_rows):
        ch_sample = ch_rows[:3]
        bh_sample = bh_rows[:3]
        return (
            False,
            f"row_count_mismatch: ch={len(ch_rows)} bh={len(bh_rows)} "
            f"(ordered={ordered}, has_limit={has_limit})\n"
            f"  ch_head={ch_sample!r}\n"
            f"  bh_head={bh_sample!r}",
        )

    if not ch_rows:
        return True, ""

    if ordered:
        diffs: list[str] = []
        mismatch_count = 0
        for i, (ra, rb) in enumerate(zip(ch_rows, bh_rows)):
            if not _row_equal_typed(ra, rb, fcols, dcols, tol):
                mismatch_count += 1
                if len(diffs) < 10:
                    diffs.append(_format_row_diff(i, ra, rb, fcols, dcols, tol))
        if mismatch_count == 0:
            return True, ""
        header = (
            f"ordered_value_mismatch: {mismatch_count}/{len(ch_rows)} rows differ "
            f"(has_limit={has_limit}, float_cols={sorted(fcols)}, decimal_cols={sorted(dcols)}, tol={tol})"
        )
        return False, header + "\n" + "\n".join(diffs)

    # Unordered multiset comparison.
    ch_tuples = [tuple(r) for r in ch_rows]
    bh_tuples = [tuple(r) for r in bh_rows]
    ch_ctr = Counter(ch_tuples)
    bh_ctr = Counter(bh_tuples)
    if ch_ctr == bh_ctr:
        return True, ""

    # If there are float columns, match rows partitioned by exact non-float key.
    if fcols:
        def exact_key(row: tuple[str, ...]) -> tuple[Any, ...]:
            return (len(row),) + tuple(
                "<FLOAT>" if i in fcols else cell for i, cell in enumerate(row)
            )

        ch_buckets: dict[tuple[Any, ...], list[tuple[str, ...]]] = defaultdict(list)
        bh_buckets: dict[tuple[Any, ...], list[tuple[str, ...]]] = defaultdict(list)
        for r in ch_tuples:
            ch_buckets[exact_key(r)].append(r)
        for r in bh_tuples:
            bh_buckets[exact_key(r)].append(r)

        if set(ch_buckets.keys()) == set(bh_buckets.keys()):
            all_matched = True
            for k, c_list in ch_buckets.items():
                b_list = bh_buckets[k]
                if len(c_list) != len(b_list):
                    all_matched = False
                    break
                if len(c_list) == 1:
                    if not _row_equal_typed(c_list[0], b_list[0], fcols, dcols, tol):
                        all_matched = False
                        break
                else:
                    # Fast exact elimination first.
                    rem_c = Counter(c_list)
                    rem_b = Counter(b_list)
                    common = rem_c & rem_b
                    rem_c -= common
                    rem_b -= common
                    flat_c = list(rem_c.elements())
                    flat_b = list(rem_b.elements())
                    if flat_c:
                        used = [False] * len(flat_b)
                        for rc in flat_c:
                            found = -1
                            for j, rb in enumerate(flat_b):
                                if not used[j] and _row_equal_typed(rc, rb, fcols, dcols, tol):
                                    found = j
                                    break
                            if found < 0:
                                all_matched = False
                                break
                            used[found] = True
                        if not all_matched:
                            break
            if all_matched:
                return True, ""

    only_ch = list((ch_ctr - bh_ctr).elements())
    only_bh = list((bh_ctr - ch_ctr).elements())
    lines = [
        f"unordered_multiset_mismatch: rows={len(ch_rows)} "
        f"ch_only={len(only_ch)} bh_only={len(only_bh)} "
        f"(has_limit={has_limit}, float_cols={sorted(fcols)}, decimal_cols={sorted(dcols)}, tol={tol})"
    ]
    for r in only_ch[:10]:
        lines.append(f"  - ch_only: {r!r}")
    for r in only_bh[:10]:
        lines.append(f"  + bh_only: {r!r}")
    return False, "\n".join(lines)
