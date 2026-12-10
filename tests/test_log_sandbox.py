from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any

import httpx
import pytest

from aiops_agent.agents import RuleBasedMockAnalyzer
from aiops_agent.api import create_app
from aiops_agent.config import AppSettings
from aiops_agent.sandbox import (
    DockerLogSandbox,
    LocalSubprocessSandbox,
    SandboxSecurityError,
    validate_sandbox_script,
)


def _make_settings(tmp_path: Path, **overrides: Any) -> AppSettings:
    return AppSettings(
        _env_file=None,  # type: ignore[call-arg]
        USE_MOCK_LLM=True,
        CHECKPOINT_BACKEND="sqlite",
        SESSION_BACKEND="sqlite",
        LOCK_BACKEND="memory",
        STREAM_BACKEND="memory",
        MEMORY_BACKEND="sqlite",
        SQLITE_DB_PATH=tmp_path / "checkpoints.db",
        SESSION_DB_PATH=tmp_path / "sessions.db",
        MEMORY_DB_PATH=tmp_path / "memories.db",
        RAG_ENABLED=True,
        RAG_RUNBOOKS_DIR=Path("samples/runbooks"),
        LOG_SANDBOX_BACKEND="local",
        **overrides,
    )


def _parse_sse_frames(raw_text: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for block in raw_text.strip().split("\n\n"):
        if not block.strip() or block.lstrip().startswith(":"):
            continue
        for line in block.splitlines():
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))
    return events


def test_ast_validator_blocks_dangerous_imports_and_dunder_escapes() -> None:
    # 合法纯 stdlib 脚本放行
    validate_sandbox_script("import json\nimport re\nprint(json.dumps({'ok': True}))")

    bad_scripts = [
        "import os\nprint(os.listdir('.'))",
        "from subprocess import run\nrun(['whoami'])",
        "eval('1+1')",
        "x = open('/etc/passwd').read()",
        "print(().__class__.__bases__[0].__subclasses__())",
    ]
    for script in bad_scripts:
        with pytest.raises(SandboxSecurityError):
            validate_sandbox_script(script)


async def test_local_subprocess_sandbox_analyzes_large_log_and_scrubs_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LLM_API_KEY", "sk-secret-must-never-leak-to-sandbox")
    sandbox = LocalSubprocessSandbox(timeout_seconds=5.0, max_output_chars=4000)

    # 1. 验证 unsafe 脚本被拒绝，且合法脚本内读取的环境变量不含 LLM_API_KEY
    with pytest.raises(SandboxSecurityError):
        await sandbox.run_script("import os\n", "")

    ok, out, err = await sandbox.run_script(
        "import json, sys\nprint(json.dumps({'stdin_len': len(sys.stdin.read())}))",
        "hello",
    )
    assert ok is True, err
    assert json.loads(out) == {"stdin_len": 5}

    # 验证真实启动子进程 env 中确实不含 LLM_API_KEY
    assert "LLM_API_KEY" in os.environ
    from aiops_agent.sandbox import _build_scrubbed_env

    scrubbed = _build_scrubbed_env()
    assert "LLM_API_KEY" not in scrubbed

    # 2. 构造 500 行带多个错误和慢查询耗时的混合大日志，验证精确统计结果
    lines = [
        "2026-12-09 10:00:01 INFO OrderService : ok"
        for _ in range(470)
    ]
    for i in range(20):
        lines.append(
            f"2026-12-09 10:05:1{i % 10} ERROR OrderController : "
            "HikariPool-1 - Connection is not available, timed out after 30000ms -> HTTP 503"
        )
    for ms in [120, 450, 1200, 3500, 9000, 14000, 18500, 22000, 26000, 28450]:
        lines.append(
            f"2026-12-09 10:05:50 WARN OrderSlowSqlMonitor : Slow query duration={ms}ms"
        )

    res = await sandbox.analyze_logs("\n".join(lines))
    assert res.ok is True
    assert res.backend == "local"
    assert res.stats is not None
    assert res.stats.total_lines == 500
    assert res.stats.level_counts["INFO"] == 470
    assert res.stats.level_counts["ERROR"] == 20
    assert res.stats.level_counts["WARN"] == 10
    assert res.stats.http_5xx_count == 20
    assert "2026-12-09 10:05" in res.stats.peak_error_minute
    assert res.stats.slow_duration_ms["max_ms"] == 30000.0


async def test_local_subprocess_sandbox_enforces_timeout_and_output_cap() -> None:
    sandbox = LocalSubprocessSandbox(timeout_seconds=0.5, max_output_chars=120)

    # 1. 超时熔断
    ok_t, _, err_t = await sandbox.run_script("while True:\n    pass", "")
    assert ok_t is False
    assert "timed out" in err_t.lower()

    # 2. 输出截断
    ok_c, out_c, _ = await sandbox.run_script("print('A' * 500)", "")
    assert ok_c is True
    assert len(out_c) <= 120
    assert "[clipped]" in out_c


async def test_docker_sandbox_builds_hardened_cli_flags_and_cleans_up_on_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    docker_sbx = DockerLogSandbox(
        image="python:3.12-alpine",
        timeout_seconds=1.5,
        memory_mb=128,
        cpus=0.25,
        pids_limit=32,
    )
    cmd = docker_sbx.build_docker_command("aiops-sbx-demo", "print(1)")
    assert "--network=none" in cmd
    assert "--read-only" in cmd
    assert "--cap-drop=ALL" in cmd
    assert "--security-opt=no-new-privileges" in cmd
    assert "--memory=128m" in cmd
    assert "--cpus=0.25" in cmd
    assert "--pids-limit=32" in cmd

    recorded_cmds: list[list[str]] = []

    def _fake_run(run_cmd: list[str], **kwargs: Any) -> Any:
        recorded_cmds.append(run_cmd)
        if run_cmd[:2] == ["docker", "run"]:
            raise subprocess.TimeoutExpired(cmd=run_cmd, timeout=1.5)
        return subprocess.CompletedProcess(run_cmd, 0, b"", b"")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    ok, _, err = await docker_sbx.run_script("print(1)", "")
    assert ok is False
    assert "timed out" in err.lower()
    assert len(recorded_cmds) == 2
    assert recorded_cmds[0][:2] == ["docker", "run"]
    assert recorded_cmds[1][:3] == ["docker", "rm", "-f"]
    assert recorded_cmds[1][3].startswith("aiops-sbx-")


async def test_end_to_end_api_log_sandbox_populates_findings_and_report(tmp_path: Path) -> None:
    app = create_app(
        settings=_make_settings(tmp_path),
        analyzer=RuleBasedMockAnalyzer(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            health = (await client.get("/health")).json()
            assert health["log_sandbox_backend"] == "local"

            sid = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "沙箱全链路测试"},
                )
            ).json()["session_id"]

            r_resp = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={
                    "incident_summary": "订单接口 503",
                    "raw_logs": (
                        "2026-12-09 14:00:01 INFO Health : ok\n"
                        "2026-12-09 14:00:05 ERROR SqlExceptionHelper : "
                        "HikariPool-1 - Connection is not available, "
                        "request timed out after 30000ms -> HTTP 503"
                    ),
                },
            )
            assert r_resp.status_code == 200
            frames = _parse_sse_frames(r_resp.text)
            assert any(
                f["type"] == "node_finished"
                and f["node"] == "log_agent_node"
                and "沙箱统计 2 行" in f["summary"]
                for f in frames
            )

            state = (
                await client.get(f"/api/v1/sessions/{sid}", headers={"X-User-Id": "alice"})
            ).json()["state"]
            assert state["log_findings"]["sandbox_stats"]["total_lines"] == 2
            assert state["log_findings"]["sandbox_stats"]["http_5xx_count"] == 1

            ap_resp = await client.post(
                f"/api/v1/sessions/{sid}/approve/stream",
                headers={"X-User-Id": "alice"},
                json={"decision": "approved", "comment": "同意止血"},
            )
            assert ap_resp.status_code == 200
            report = _parse_sse_frames(ap_resp.text)[-1]["final_report"]
            assert "日志全量统计（安全沙箱）" in report
            assert "共 2 行" in report
