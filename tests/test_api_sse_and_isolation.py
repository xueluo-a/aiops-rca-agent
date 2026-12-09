from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx

from aiops_agent.api import create_app
from aiops_agent.config import AppSettings
from aiops_agent.graph import RuleBasedMockAnalyzer


def _make_settings(tmp_path: Path) -> AppSettings:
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
    )


def _parse_sse_frames(raw_text: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for block in raw_text.strip().split("\n\n"):
        if not block.strip():
            continue
        for line in block.splitlines():
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))
    return events


async def test_multi_user_session_isolation(tmp_path: Path) -> None:
    app = create_app(settings=_make_settings(tmp_path), analyzer=RuleBasedMockAnalyzer())
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            res_create = await client.post(
                "/api/v1/sessions",
                headers={"X-User-Id": "alice"},
                json={"title": "Alice 的机密故障"},
            )
            assert res_create.status_code == 201
            session_id = res_create.json()["session_id"]

            # bob 的会话列表里不应看到 alice 的会话
            res_list_bob = await client.get("/api/v1/sessions", headers={"X-User-Id": "bob"})
            assert res_list_bob.status_code == 200
            assert res_list_bob.json() == []

            # bob 越权读取、启动或审批 alice 的会话全部返回 403
            res_get = await client.get(
                f"/api/v1/sessions/{session_id}",
                headers={"X-User-Id": "bob"},
            )
            assert res_get.status_code == 403

            res_run = await client.post(
                f"/api/v1/sessions/{session_id}/runs/stream",
                headers={"X-User-Id": "bob"},
                json={"incident_summary": "x", "raw_logs": "y"},
            )
            assert res_run.status_code == 403

            res_approve = await client.post(
                f"/api/v1/sessions/{session_id}/approve/stream",
                headers={"X-User-Id": "bob"},
                json={"decision": "approved"},
            )
            assert res_approve.status_code == 403


async def test_sse_stream_hitl_and_resume_across_app_restart(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)

    # 1. 第一个 FastAPI 实例：发起高危排查，流式收到 approval_required
    app1 = create_app(settings=settings, analyzer=RuleBasedMockAnalyzer())
    async with app1.router.lifespan_context(app1):
        transport1 = httpx.ASGITransport(app=app1)
        async with httpx.AsyncClient(transport=transport1, base_url="http://test") as client1:
            sess = (
                await client1.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "HikariCP 连接池打满"},
                )
            ).json()
            session_id = sess["session_id"]

            run_resp = await client1.post(
                f"/api/v1/sessions/{session_id}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={
                    "incident_summary": "订单接口报 503",
                    "raw_logs": "HikariPool-1 - Connection is not available, timed out",
                },
            )
            assert run_resp.status_code == 200
            assert "text/event-stream" in run_resp.headers["content-type"]

            events1 = _parse_sse_frames(run_resp.text)
            types1 = [e["type"] for e in events1]
            assert types1[0] == "run_started"
            assert "approval_required" in types1
            assert events1[-1]["type"] == "run_finished"
            assert events1[-1]["status"] == "awaiting_approval"

    # 2. 启动全新 FastAPI 实例 app2，指向同一组 SQLite 文件（模拟服务重启）
    app2 = create_app(settings=settings, analyzer=RuleBasedMockAnalyzer())
    async with app2.router.lifespan_context(app2):
        transport2 = httpx.ASGITransport(app=app2)
        async with httpx.AsyncClient(transport=transport2, base_url="http://test") as client2:
            state_resp = await client2.get(
                f"/api/v1/sessions/{session_id}",
                headers={"X-User-Id": "alice"},
            )
            assert state_resp.status_code == 200
            body = state_resp.json()
            assert body["session"]["status"] == "awaiting_approval"
            assert body["pending_approval"] is not None

            approve_resp = await client2.post(
                f"/api/v1/sessions/{session_id}/approve/stream",
                headers={"X-User-Id": "alice"},
                json={"decision": "approved", "comment": "重启后批准止血"},
            )
            assert approve_resp.status_code == 200
            events2 = _parse_sse_frames(approve_resp.text)
            node_names = [e["node"] for e in events2 if e["type"] == "node_finished"]
            assert node_names == ["approval_node", "report_node"]
            assert events2[-1]["type"] == "run_finished"
            assert events2[-1]["status"] == "completed"
            assert "重启后批准止血" in events2[-1]["final_report"]


async def test_concurrent_same_session_returns_409(tmp_path: Path) -> None:
    # 人为延迟让第 1 个请求持续约 0.5s，确定性测试并发抢锁 409
    slow_analyzer = RuleBasedMockAnalyzer(artificial_delay=0.25)
    app = create_app(settings=_make_settings(tmp_path), analyzer=slow_analyzer)

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            sess = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "并发测试"},
                )
            ).json()
            session_id = sess["session_id"]

            async def _fire() -> int:
                resp = await client.post(
                    f"/api/v1/sessions/{session_id}/runs/stream",
                    headers={"X-User-Id": "alice"},
                    json={"incident_summary": "慢请求", "raw_logs": "INFO normal"},
                )
                return resp.status_code

            t1 = asyncio.create_task(_fire())
            await asyncio.sleep(0.05)
            code2 = await _fire()
            code1 = await t1

            assert code1 == 200
            assert code2 == 409

            # 完成后锁应已释放，同一会话可再次正常运行
            code3 = await _fire()
            assert code3 == 200


async def test_two_sessions_do_not_leak_state(tmp_path: Path) -> None:
    app = create_app(settings=_make_settings(tmp_path), analyzer=RuleBasedMockAnalyzer())
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            s1 = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "高危会话"},
                )
            ).json()["session_id"]
            s2 = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "低危会话"},
                )
            ).json()["session_id"]

            await client.post(
                f"/api/v1/sessions/{s1}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "503", "raw_logs": "HikariPool-1 timed out"},
            )
            await client.post(
                f"/api/v1/sessions/{s2}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "缓存波动", "raw_logs": "INFO cache recovered"},
            )

            st1 = (
                await client.get(f"/api/v1/sessions/{s1}", headers={"X-User-Id": "alice"})
            ).json()
            st2 = (
                await client.get(f"/api/v1/sessions/{s2}", headers={"X-User-Id": "alice"})
            ).json()

            assert st1["session"]["status"] == "awaiting_approval"
            assert st1["pending_approval"] is not None
            assert st2["session"]["status"] == "completed"
            assert st2["pending_approval"] is None
            assert st1["state"]["incident_summary"] != st2["state"]["incident_summary"]
