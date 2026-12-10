from __future__ import annotations

import ast
import asyncio
import os
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Protocol

from aiops_agent.config import AppSettings
from aiops_agent.schemas import LogSandboxResult, LogSandboxStats


class SandboxSecurityError(PermissionError):
    """沙箱脚本触发 AST 白名单拦截（禁止导入/高危调用/双下划线逃逸链）时抛出的安全异常。"""


ALLOWED_SANDBOX_IMPORTS: frozenset[str] = frozenset(
    {"collections", "csv", "datetime", "json", "math", "re", "statistics", "sys"}
)

FORBIDDEN_CALL_NAMES: frozenset[str] = frozenset(
    {
        "__import__",
        "breakpoint",
        "compile",
        "delattr",
        "eval",
        "exec",
        "getattr",
        "globals",
        "input",
        "locals",
        "open",
        "setattr",
        "vars",
    }
)

# 经严格静态审计的全量日志聚合脚本：只从 stdin 读文本，仅依赖 stdlib，输出结构化 JSON
BUILTIN_LOG_STATS_SCRIPT = """
import collections
import json
import math
import re
import sys

raw = sys.stdin.read()
lines = raw.splitlines()
level_re = re.compile(r"\\b(FATAL|CRITICAL|ERROR|WARN|WARNING|INFO|DEBUG)\\b")
ts_re = re.compile(r"(\\d{4}-\\d{2}-\\d{2}[T ]\\d{2}:\\d{2}:\\d{2})")
exc_re = re.compile(r"\\b([A-Za-z0-9_.]+(?:Exception|Error))\\b")
http5xx_re = re.compile(r"(?:HTTP\\s+5\\d\\d|\\b50[0234]\\b)")
dur_re = re.compile(
    r"(?:duration|took|elapsed|time(?:d)?\\s*out\\s*after)\\s*[=:]?\\s*"
    r"(\\d+(?:\\.\\d+)?)\\s*ms",
    re.IGNORECASE,
)
comp_re = re.compile(r"\\bat\\s+[A-Za-z0-9_.]+\\.([A-Z][A-Za-z0-9_]*\\.\\w+)\\(")

levels = collections.Counter()
minutes = collections.Counter()
err_minutes = collections.Counter()
exceptions = collections.Counter()
components = collections.Counter()
durations = []
timestamps = []
http_5xx = 0

for line in lines:
    ts_m = ts_re.search(line)
    if ts_m:
        ts = ts_m.group(1)
        timestamps.append(ts)
        minute_key = ts[:16]
        minutes[minute_key] += 1
    else:
        minute_key = ""

    lvl_m = level_re.search(line)
    if lvl_m:
        lvl = lvl_m.group(1)
        if lvl == "WARNING":
            lvl = "WARN"
        levels[lvl] += 1
        if lvl in ("ERROR", "FATAL", "CRITICAL") and minute_key:
            err_minutes[minute_key] += 1

    for exc_name in exc_re.findall(line):
        exceptions[exc_name] += 1

    if http5xx_re.search(line):
        http_5xx += 1

    for d_m in dur_re.findall(line):
        durations.append(float(d_m))

    for comp_m in comp_re.findall(line):
        components[comp_m] += 1

time_range = f"{timestamps[0]} -> {timestamps[-1]}" if timestamps else ""
peak_min = ""
if err_minutes:
    top_min, top_cnt = err_minutes.most_common(1)[0]
    peak_min = f"{top_min} ({top_cnt} errors)"

durations.sort()
slow_summary = {}
if durations:
    p95_idx = min(len(durations) - 1, math.ceil(len(durations) * 0.95) - 1)
    slow_summary = {
        "count": float(len(durations)),
        "max_ms": round(durations[-1], 2),
        "p95_ms": round(durations[p95_idx], 2),
    }

payload = {
    "total_lines": len(lines),
    "total_chars": len(raw),
    "level_counts": dict(levels),
    "time_range": time_range,
    "peak_error_minute": peak_min,
    "top_exceptions": [f"{name} x{cnt}" for name, cnt in exceptions.most_common(5)],
    "http_5xx_count": http_5xx,
    "slow_duration_ms": slow_summary,
    "top_components": [f"{name} x{cnt}" for name, cnt in components.most_common(5)],
}
print(json.dumps(payload, ensure_ascii=False))
""".strip()


def validate_sandbox_script(script: str) -> None:
    """AST 静态安全门禁：阻止越权模块导入、高危内建函数调用与双下划线对象链逃逸。"""
    if not script.strip():
        raise SandboxSecurityError("Sandbox script must not be empty.")
    try:
        tree = ast.parse(script)
    except SyntaxError as exc:
        raise SandboxSecurityError(f"Sandbox script syntax error: {exc}") from exc

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top_mod = alias.name.split(".", 1)[0]
                if top_mod not in ALLOWED_SANDBOX_IMPORTS:
                    raise SandboxSecurityError(
                        f"Forbidden import '{alias.name}' in sandbox script."
                    )
        elif isinstance(node, ast.ImportFrom):
            top_mod = (node.module or "").split(".", 1)[0]
            if not top_mod or top_mod not in ALLOWED_SANDBOX_IMPORTS:
                raise SandboxSecurityError(
                    f"Forbidden from-import '{node.module}' in sandbox script."
                )
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id in FORBIDDEN_CALL_NAMES:
                raise SandboxSecurityError(
                    f"Forbidden builtin call '{node.func.id}()' in sandbox script."
                )
        elif isinstance(node, ast.Attribute):
            if node.attr.startswith("__"):
                raise SandboxSecurityError(
                    f"Forbidden dunder attribute access '.{node.attr}' in sandbox script."
                )


def _build_scrubbed_env() -> dict[str, str]:
    """环境变量清洗：彻底剥离 LLM_API_KEY、DATABASE_URL、REDIS_URL 等宿主机密钥。"""
    env: dict[str, str] = {
        "PYTHONUTF8": "1",
        "PYTHONIOENCODING": "utf-8",
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    if sys.platform == "win32":
        for key in ("SYSTEMROOT", "WINDIR"):
            val = os.environ.get(key)
            if val:
                env[key] = val
    return env


def _clip_text(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    if max_chars <= 40:
        return text[:max_chars]
    return text[: max_chars - 20] + "... [clipped]"


def format_sandbox_stats_summary(
    stats: LogSandboxStats,
    *,
    backend: str,
    duration_ms: float,
) -> str:
    parts = [
        f"沙箱({backend}, {duration_ms:.0f}ms)全量统计共 {stats.total_lines} 行 / "
        f"{stats.total_chars} 字符"
    ]
    if stats.level_counts:
        lvl_str = ", ".join(f"{k}={v}" for k, v in stats.level_counts.items())
        parts.append(f"级别分布: {lvl_str}")
    if stats.http_5xx_count:
        parts.append(f"5xx 命中: {stats.http_5xx_count}")
    if stats.peak_error_minute:
        parts.append(f"异常峰值分钟: {stats.peak_error_minute}")
    if stats.slow_duration_ms:
        parts.append(
            f"慢耗时统计: max={stats.slow_duration_ms.get('max_ms', 0)}ms, "
            f"p95={stats.slow_duration_ms.get('p95_ms', 0)}ms"
        )
    if stats.top_exceptions:
        parts.append(f"Top 异常: {', '.join(stats.top_exceptions[:3])}")
    return "；".join(parts)


class LogSandbox(Protocol):
    """安全日志分析沙箱接口（等价 Java interface，支持本地隔离进程与 Docker 容器双实现）。"""

    @property
    def backend_name(self) -> str: ...

    @property
    def enabled(self) -> bool: ...

    async def run_script(self, script: str, stdin_text: str) -> tuple[bool, str, str]: ...

    async def analyze_logs(self, raw_logs: str) -> LogSandboxResult: ...


class NullLogSandbox:
    """禁用沙箱时的空实现（LOG_SANDBOX_BACKEND=disabled）。"""

    @property
    def backend_name(self) -> str:
        return "disabled"

    @property
    def enabled(self) -> bool:
        return False

    async def run_script(self, script: str, stdin_text: str) -> tuple[bool, str, str]:
        return False, "", "Log sandbox is disabled (LOG_SANDBOX_BACKEND=disabled)."

    async def analyze_logs(self, raw_logs: str) -> LogSandboxResult:
        return LogSandboxResult(
            enabled=False,
            backend="disabled",
            ok=False,
            summary="日志安全沙箱未启用。",
        )


async def _run_subprocess_sandbox(
    *,
    script: str,
    stdin_text: str,
    cmd_factory: Callable[[], list[str]],
    timeout_seconds: float,
    max_output_chars: int,
    env: dict[str, str] | None,
    on_timeout: Callable[[], None] | None = None,
    not_found_msg: str = "Sandbox runtime executable not found.",
) -> tuple[bool, str, str]:
    validate_sandbox_script(script)
    cmd = cmd_factory()

    def _exec_sync() -> tuple[bool, str, str]:
        with tempfile.TemporaryDirectory(prefix="aiops_sbx_") as tmp_dir:
            try:
                proc = subprocess.run(
                    cmd,
                    input=stdin_text.encode("utf-8"),
                    capture_output=True,
                    timeout=timeout_seconds,
                    cwd=tmp_dir,
                    env=env,
                    check=False,
                )
            except subprocess.TimeoutExpired:
                if on_timeout is not None:
                    on_timeout()
                return (
                    False,
                    "",
                    f"Sandbox script timed out after {timeout_seconds:.1f}s.",
                )
            except FileNotFoundError:
                return False, "", not_found_msg

        stdout = _clip_text(proc.stdout.decode("utf-8", errors="replace").strip(), max_output_chars)
        stderr = _clip_text(proc.stderr.decode("utf-8", errors="replace").strip(), max_output_chars)
        return proc.returncode == 0, stdout, stderr

    return await asyncio.to_thread(_exec_sync)


async def _analyze_with_sandbox(sandbox: LogSandbox, raw_logs: str) -> LogSandboxResult:
    if not raw_logs.strip():
        return LogSandboxResult(
            enabled=True,
            backend=sandbox.backend_name,
            ok=True,
            duration_ms=0.0,
            stats=LogSandboxStats(),
            summary=f"沙箱({sandbox.backend_name})跳过空日志统计。",
        )

    start_ts = time.perf_counter()
    ok, stdout, stderr = await sandbox.run_script(BUILTIN_LOG_STATS_SCRIPT, raw_logs)
    elapsed_ms = round((time.perf_counter() - start_ts) * 1000, 1)

    if not ok:
        return LogSandboxResult(
            enabled=True,
            backend=sandbox.backend_name,
            ok=False,
            duration_ms=elapsed_ms,
            error=stderr or "Sandbox execution failed without stderr output.",
            summary=f"沙箱({sandbox.backend_name})执行失败：{stderr or 'unknown error'}",
        )

    try:
        stats = LogSandboxStats.model_validate_json(stdout)
    except Exception as exc:
        return LogSandboxResult(
            enabled=True,
            backend=sandbox.backend_name,
            ok=False,
            duration_ms=elapsed_ms,
            error=f"Invalid JSON from sandbox: {exc}",
            summary=f"沙箱({sandbox.backend_name})输出 JSON 解析失败。",
        )

    return LogSandboxResult(
        enabled=True,
        backend=sandbox.backend_name,
        ok=True,
        duration_ms=elapsed_ms,
        stats=stats,
        summary=format_sandbox_stats_summary(
            stats,
            backend=sandbox.backend_name,
            duration_ms=elapsed_ms,
        ),
    )


class LocalSubprocessSandbox:
    """本地安全子进程沙箱：AST 白名单 + python -I 隔离模式 + 清洗环境变量 + 临时空 cwd + 超时。"""

    def __init__(
        self,
        *,
        timeout_seconds: float = 5.0,
        max_output_chars: int = 4_000,
    ) -> None:
        self._timeout_seconds = timeout_seconds
        self._max_output_chars = max_output_chars

    @property
    def backend_name(self) -> str:
        return "local"

    @property
    def enabled(self) -> bool:
        return True

    async def run_script(self, script: str, stdin_text: str) -> tuple[bool, str, str]:
        return await _run_subprocess_sandbox(
            script=script,
            stdin_text=stdin_text,
            cmd_factory=lambda: [sys.executable, "-I", "-c", script],
            timeout_seconds=self._timeout_seconds,
            max_output_chars=self._max_output_chars,
            env=_build_scrubbed_env(),
            not_found_msg=f"Python executable not found: {sys.executable}",
        )

    async def analyze_logs(self, raw_logs: str) -> LogSandboxResult:
        return await _analyze_with_sandbox(self, raw_logs)


class DockerLogSandbox:
    """生产级 Docker 沙箱：无网、只读、全丢权限、CPU/内存/PIDs 上限 + 超时强杀。"""

    def __init__(
        self,
        *,
        image: str = "python:3.12-alpine",
        timeout_seconds: float = 5.0,
        max_output_chars: int = 4_000,
        memory_mb: int = 256,
        cpus: float = 0.5,
        pids_limit: int = 64,
    ) -> None:
        self._image = image
        self._timeout_seconds = timeout_seconds
        self._max_output_chars = max_output_chars
        self._memory_mb = memory_mb
        self._cpus = cpus
        self._pids_limit = pids_limit

    @property
    def backend_name(self) -> str:
        return "docker"

    @property
    def enabled(self) -> bool:
        return True

    def build_docker_command(self, container_name: str, script: str) -> list[str]:
        return [
            "docker",
            "run",
            "--rm",
            "-i",
            "--name",
            container_name,
            "--network=none",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            f"--memory={self._memory_mb}m",
            f"--cpus={self._cpus}",
            f"--pids-limit={self._pids_limit}",
            "--tmpfs",
            "/tmp:rw,noexec,nosuid,size=16m",
            self._image,
            "python",
            "-I",
            "-c",
            script,
        ]

    @staticmethod
    def _cleanup_container(container_name: str) -> None:
        try:
            subprocess.run(
                ["docker", "rm", "-f", container_name],
                capture_output=True,
                timeout=3.0,
                check=False,
            )
        except Exception:
            pass

    async def run_script(self, script: str, stdin_text: str) -> tuple[bool, str, str]:
        container_name = f"aiops-sbx-{uuid.uuid4().hex[:12]}"
        return await _run_subprocess_sandbox(
            script=script,
            stdin_text=stdin_text,
            cmd_factory=lambda: self.build_docker_command(container_name, script),
            timeout_seconds=self._timeout_seconds,
            max_output_chars=self._max_output_chars,
            env=None,
            on_timeout=lambda: self._cleanup_container(container_name),
            not_found_msg="Docker executable not found in PATH.",
        )

    async def analyze_logs(self, raw_logs: str) -> LogSandboxResult:
        return await _analyze_with_sandbox(self, raw_logs)


@asynccontextmanager
async def open_log_sandbox(settings: AppSettings) -> AsyncIterator[LogSandbox]:
    """根据配置打开日志分析安全沙箱（disabled | local | docker）。"""
    if settings.log_sandbox_backend == "disabled":
        yield NullLogSandbox()
    elif settings.log_sandbox_backend == "docker":
        yield DockerLogSandbox(
            image=settings.log_sandbox_docker_image,
            timeout_seconds=settings.log_sandbox_timeout_seconds,
            max_output_chars=settings.log_sandbox_max_output_chars,
            memory_mb=settings.log_sandbox_memory_mb,
            cpus=settings.log_sandbox_cpus,
            pids_limit=settings.log_sandbox_pids_limit,
        )
    else:
        yield LocalSubprocessSandbox(
            timeout_seconds=settings.log_sandbox_timeout_seconds,
            max_output_chars=settings.log_sandbox_max_output_chars,
        )
