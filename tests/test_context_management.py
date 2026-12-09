from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx

from aiops_agent.api import create_app
from aiops_agent.config import AppSettings
from aiops_agent.context import (
    extract_openai_usage,
    format_history_context,
    smart_truncate_logs,
)
from aiops_agent.graph import RuleBasedMockAnalyzer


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
        **overrides,
    )


def _parse_sse_frames(raw_text: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for block in raw_text.strip().split("\n\n"):
        if not block.strip() or block.startswith(":"):
            continue
        for line in block.splitlines():
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))
    return events


def test_smart_truncate_short_log_unchanged() -> None:
    short = "2026-12-07 INFO startup ok\n2026-12-07 INFO ready"
    out, truncated = smart_truncate_logs(short, max_chars=500)
    assert truncated is False
    assert out == short


def test_smart_truncate_preserves_head_errors_and_tail() -> None:
    head = "2026-12-07 10:00:00 INFO ApplicationBoot : starting order-service v2.1"
    noisy_before = [
        f"2026-12-07 10:01:{i:02d} INFO heartbeat ok payload=normal" for i in range(180)
    ]
    mid_context_before = "2026-12-07 10:05:00 INFO OrderDao : running exportDailyOrders batch=42"
    mid_error = (
        "2026-12-07 10:05:01 ERROR OrderSlowSqlMonitor : Slow query detected duration=28450ms"
    )
    mid_context_after = "2026-12-07 10:05:02 INFO OrderDao : connection still held by tx-889"
    noisy_after = [f"2026-12-07 10:06:{i:02d} INFO polling metrics normal" for i in range(220)]
    tail = (
        "2026-12-07 10:09:59 ERROR FinalCrash : java.lang.OutOfMemoryError: Java heap space\n"
        "\tat com.order.service.OrderReportService.export(OrderReportService.java:94)"
    )

    full_log = "\n".join(
        [head, *noisy_before, mid_context_before, mid_error, mid_context_after, *noisy_after, tail]
    )
    assert len(full_log) > 20_000

    out, truncated = smart_truncate_logs(full_log, max_chars=3500, context_lines=1)
    assert truncated is True
    assert len(out) <= 3500
    assert "starting order-service v2.1" in out
    assert "running exportDailyOrders batch=42" in out
    assert "Slow query detected duration=28450ms" in out
    assert "connection still held by tx-889" in out
    assert "OutOfMemoryError: Java heap space" in out


def test_smart_truncate_handles_single_giant_line() -> None:
    giant = "HEAD_MARKER_" + ("x" * 20_000) + "_TAIL_MARKER"
    out, truncated = smart_truncate_logs(giant, max_chars=1200)
    assert truncated is True
    assert len(out) <= 1200
    assert "HEAD_MARKER_" in out
    assert "_TAIL_MARKER" in out


def test_format_history_context_respects_max_rounds() -> None:
    rounds = [
        {
            "round_index": i,
            "incident_summary": f"问题 {i}",
            "severity": "P2",
            "category": "超时",
            "suspected_root_cause": f"根因 {i}",
            "approval_decision": "skipped",
            "execution_result": f"结论 {i}",
        }
        for i in range(1, 6)
    ]

    assert format_history_context(rounds, max_rounds=0) == ""
    text = format_history_context(rounds, max_rounds=2)
    assert "第 4 轮" in text
    assert "第 5 轮" in text
    assert "第 1 轮" not in text
    assert "第 3 轮" not in text


def test_extract_openai_usage_supports_both_cache_fields() -> None:
    assert extract_openai_usage(None) == {
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "cached_tokens": 0,
    }

    openai_style = SimpleNamespace(
        prompt_tokens=1200,
        completion_tokens=180,
        prompt_tokens_details=SimpleNamespace(cached_tokens=900),
    )
    assert extract_openai_usage(openai_style) == {
        "prompt_tokens": 1200,
        "completion_tokens": 180,
        "cached_tokens": 900,
    }

    deepseek_style = SimpleNamespace(
        prompt_tokens=800,
        completion_tokens=100,
        prompt_tokens_details=None,
        prompt_cache_hit_tokens=640,
    )
    assert extract_openai_usage(deepseek_style) == {
        "prompt_tokens": 800,
        "completion_tokens": 100,
        "cached_tokens": 640,
    }


async def test_multi_turn_session_followup_and_stale_approval_reset(tmp_path: Path) -> None:
    app = create_app(
        settings=_make_settings(tmp_path, MAX_HISTORY_ROUNDS=3),
        analyzer=RuleBasedMockAnalyzer(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            sess = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "多轮追问测试"},
                )
            ).json()
            sid = sess["session_id"]

            # 第 1 轮：高危 HikariCP 日志 -> 审批通过
            r1 = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={
                    "incident_summary": "订单接口 503",
                    "raw_logs": "ERROR HikariPool-1 - Connection is not available, timed out",
                },
            )
            assert r1.status_code == 200
            ev1 = _parse_sse_frames(r1.text)
            assert ev1[-1]["status"] == "awaiting_approval"
            assert isinstance(ev1[-1]["usage"], dict)

            ap1 = await client.post(
                f"/api/v1/sessions/{sid}/approve/stream",
                headers={"X-User-Id": "alice"},
                json={"decision": "approved", "comment": "第1轮批准"},
            )
            assert ap1.status_code == 200

            state1 = (
                await client.get(f"/api/v1/sessions/{sid}", headers={"X-User-Id": "alice"})
            ).json()
            assert len(state1["state"]["run_history"]) == 1
            assert state1["state"]["run_history"][0]["approval_decision"] == "approved"

            # 第 2 轮：纯追问（raw_logs 留空），沿用旧日志并注入第 1 轮历史，同时重置旧审批状态
            r2 = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "追问：如果不限流只加索引能彻底解决吗？", "raw_logs": ""},
            )
            assert r2.status_code == 200
            ev2 = _parse_sse_frames(r2.text)
            assert ev2[-1]["status"] == "awaiting_approval"

            # 检查未重新审批前，旧的 approval_decision 已被清零
            state2_mid = (
                await client.get(f"/api/v1/sessions/{sid}", headers={"X-User-Id": "alice"})
            ).json()
            assert state2_mid["state"]["approval_decision"] == ""
            assert "已结合同会话历史排查记录综合分析" in state2_mid["state"]["suspected_root_cause"]

            # 第 2 轮拒绝执行，验证 history 累计到 2 轮
            ap2 = await client.post(
                f"/api/v1/sessions/{sid}/approve/stream",
                headers={"X-User-Id": "alice"},
                json={"decision": "rejected", "comment": "仅评估方案不执行"},
            )
            assert ap2.status_code == 200

            state2_end = (
                await client.get(f"/api/v1/sessions/{sid}", headers={"X-User-Id": "alice"})
            ).json()
            history = state2_end["state"]["run_history"]
            assert len(history) == 2
            assert history[0]["round_index"] == 1
            assert history[1]["round_index"] == 2
            assert history[1]["approval_decision"] == "rejected"


async def test_first_run_empty_logs_returns_400_and_oversized_returns_422(tmp_path: Path) -> None:
    app = create_app(
        settings=_make_settings(tmp_path, MAX_INPUT_LOG_CHARS=1000),
        analyzer=RuleBasedMockAnalyzer(),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            sess = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "入口校验测试"},
                )
            ).json()
            sid = sess["session_id"]

            # 1. 首轮空日志 -> 400
            r_empty = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "空日志", "raw_logs": "   "},
            )
            assert r_empty.status_code == 400

            # 2. 超出配置上限 -> 422
            r_huge = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "超长日志", "raw_logs": "A" * 1200},
            )
            assert r_huge.status_code == 422

            # 3. 验证前面失败请求没有把会话锁死，随后传正常日志可正常执行
            r_ok = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "正常日志", "raw_logs": "INFO cache recovered"},
            )
            assert r_ok.status_code == 200
