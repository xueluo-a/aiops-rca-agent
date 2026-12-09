from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx

from aiops_agent.api import create_app
from aiops_agent.config import AppSettings
from aiops_agent.graph import RuleBasedMockAnalyzer
from aiops_agent.locks import InMemoryLockBackend, LockConflictError, LockLease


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
    frames: list[dict[str, Any]] = []
    for block in raw_text.strip().split("\n\n"):
        if not block.strip() or block.lstrip().startswith(":"):
            continue
        frame_id = ""
        event_name = ""
        data_obj: dict[str, Any] | None = None
        for line in block.splitlines():
            if line.startswith("id: "):
                frame_id = line[4:].strip()
            elif line.startswith("event: "):
                event_name = line[7:].strip()
            elif line.startswith("data: "):
                data_obj = json.loads(line[6:])
        if data_obj is not None:
            frames.append({"id": frame_id, "event": event_name, "data": data_obj})
    return frames


async def test_sse_frames_include_id_and_replay_after_seq(tmp_path: Path) -> None:
    app = create_app(settings=_make_settings(tmp_path), analyzer=RuleBasedMockAnalyzer())
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            sess = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "续流测试"},
                )
            ).json()
            sid = sess["session_id"]

            run_resp = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "缓存波动", "raw_logs": "INFO cache recovered"},
            )
            assert run_resp.status_code == 200
            run_id = run_resp.headers["x-run-id"]

            frames = _parse_sse_frames(run_resp.text)
            assert len(frames) >= 4
            assert all(f["id"] for f in frames)
            assert frames[0]["id"] == "1-0"
            assert frames[0]["data"]["type"] == "run_started"
            assert frames[-1]["data"]["type"] == "run_finished"

            # 通过 ?after_seq=1-0 重放后续帧（不含 1-0 本身）
            replay_query = await client.get(
                f"/api/v1/sessions/{sid}/runs/{run_id}/events?after_seq={frames[0]['id']}",
                headers={"X-User-Id": "alice"},
            )
            assert replay_query.status_code == 200
            replayed1 = _parse_sse_frames(replay_query.text)
            assert [f["id"] for f in replayed1] == [f["id"] for f in frames[1:]]

            # 通过标准 SSE Last-Event-ID 请求头重放
            replay_header = await client.get(
                f"/api/v1/sessions/{sid}/runs/{run_id}/events",
                headers={"X-User-Id": "alice", "Last-Event-ID": frames[1]["id"]},
            )
            assert replay_header.status_code == 200
            replayed2 = _parse_sse_frames(replay_header.text)
            assert [f["id"] for f in replayed2] == [f["id"] for f in frames[2:]]


async def test_client_disconnect_does_not_cancel_background_run_and_resumes(
    tmp_path: Path,
) -> None:
    app = create_app(
        settings=_make_settings(tmp_path),
        analyzer=RuleBasedMockAnalyzer(artificial_delay=0.15),
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            sid = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "断线不丢帧测试"},
                )
            ).json()["session_id"]

            first_id = ""
            run_id = ""
            async with client.stream(
                "POST",
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "缓存波动", "raw_logs": "INFO cache recovered"},
            ) as resp:
                assert resp.status_code == 200
                run_id = resp.headers["x-run-id"]
                buf = ""
                async for chunk in resp.aiter_text():
                    buf += chunk
                    if "\n\n" in buf:
                        first_block = buf.split("\n\n", 1)[0]
                        parsed = _parse_sse_frames(first_block + "\n\n")
                        if parsed:
                            first_id = parsed[0]["id"]
                            # 收到第 1 帧 run_started 后立刻模拟客户端断连（F5 刷新）
                            break

            assert first_id == "1-0"
            assert run_id

            # 重新连接续流接口，应当完整补齐剩余节点与最终报告，不会因刚才断连而失败
            resumed = await client.get(
                f"/api/v1/sessions/{sid}/runs/{run_id}/events?after_seq={first_id}",
                headers={"X-User-Id": "alice"},
            )
            assert resumed.status_code == 200
            tail_frames = _parse_sse_frames(resumed.text)
            tail_types = [f["data"]["type"] for f in tail_frames]
            assert "node_finished" in tail_types
            assert tail_types[-1] == "run_finished"
            assert tail_frames[-1]["data"]["status"] == "completed"

            state_resp = await client.get(
                f"/api/v1/sessions/{sid}",
                headers={"X-User-Id": "alice"},
            )
            assert state_resp.status_code == 200
            assert state_resp.json()["session"]["status"] == "completed"
            assert state_resp.json()["session"]["last_run_id"] == run_id


async def test_replay_after_terminal_seq_ends_cleanly(tmp_path: Path) -> None:
    app = create_app(settings=_make_settings(tmp_path), analyzer=RuleBasedMockAnalyzer())
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            sid = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "终结游标测试"},
                )
            ).json()["session_id"]

            run_resp = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "缓存波动", "raw_logs": "INFO cache recovered"},
            )
            run_id = run_resp.headers["x-run-id"]
            last_id = _parse_sse_frames(run_resp.text)[-1]["id"]

            replay = await asyncio.wait_for(
                client.get(
                    f"/api/v1/sessions/{sid}/runs/{run_id}/events?after_seq={last_id}",
                    headers={"X-User-Id": "alice"},
                ),
                timeout=3.0,
            )
            assert replay.status_code == 200
            assert _parse_sse_frames(replay.text) == []


async def test_stream_endpoint_enforces_user_and_session_isolation_and_seq_validation(
    tmp_path: Path,
) -> None:
    app = create_app(settings=_make_settings(tmp_path), analyzer=RuleBasedMockAnalyzer())
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            s1 = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "Alice 会话 1"},
                )
            ).json()["session_id"]
            s2 = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "Alice 会话 2"},
                )
            ).json()["session_id"]

            run_resp = await client.post(
                f"/api/v1/sessions/{s1}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "缓存波动", "raw_logs": "INFO cache recovered"},
            )
            run_id = run_resp.headers["x-run-id"]

            # bob 越权续流返回 403
            forbidden = await client.get(
                f"/api/v1/sessions/{s1}/runs/{run_id}/events",
                headers={"X-User-Id": "bob"},
            )
            assert forbidden.status_code == 403

            # 用 s2 查 s1 的 run_id 返回 404
            wrong_sess = await client.get(
                f"/api/v1/sessions/{s2}/runs/{run_id}/events",
                headers={"X-User-Id": "alice"},
            )
            assert wrong_sess.status_code == 404

            # 不存在的 run_id 返回 404
            missing_run = await client.get(
                f"/api/v1/sessions/{s1}/runs/run_not_exists/events",
                headers={"X-User-Id": "alice"},
            )
            assert missing_run.status_code == 404

            # 非法游标格式返回 400
            bad_seq = await client.get(
                f"/api/v1/sessions/{s1}/runs/{run_id}/events?after_seq=bad-cursor",
                headers={"X-User-Id": "alice"},
            )
            assert bad_seq.status_code == 400


async def test_inmemory_lock_token_ownership_and_cleanup() -> None:
    backend = InMemoryLockBackend()
    await backend.initialize()

    lease = await backend.try_acquire("sess_lock_1")
    assert await backend.is_locked("sess_lock_1") is True

    # 重复抢锁抛 LockConflictError
    try:
        await backend.try_acquire("sess_lock_1")
        raise AssertionError("Expected LockConflictError")
    except LockConflictError:
        pass

    # 伪造 token 无法释放别人的锁
    await backend.release(LockLease(session_id="sess_lock_1", token="wrong-token"))
    assert await backend.is_locked("sess_lock_1") is True

    # 正确 token 释放后应清理字典，不泄漏内存
    await backend.release(lease)
    assert await backend.is_locked("sess_lock_1") is False


async def test_invalid_session_state_transitions_return_409(tmp_path: Path) -> None:
    app = create_app(settings=_make_settings(tmp_path), analyzer=RuleBasedMockAnalyzer())
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            sid = (
                await client.post(
                    "/api/v1/sessions",
                    headers={"X-User-Id": "alice"},
                    json={"title": "状态机护栏测试"},
                )
            ).json()["session_id"]

            # idle 状态不允许直接审批
            bad_approve = await client.post(
                f"/api/v1/sessions/{sid}/approve/stream",
                headers={"X-User-Id": "alice"},
                json={"decision": "approved"},
            )
            assert bad_approve.status_code == 409

            # 触发高危进入 awaiting_approval 后，不允许直接重新 runs/stream
            await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "503", "raw_logs": "HikariPool-1 timed out"},
            )
            bad_rerun = await client.post(
                f"/api/v1/sessions/{sid}/runs/stream",
                headers={"X-User-Id": "alice"},
                json={"incident_summary": "again", "raw_logs": "INFO normal"},
            )
            assert bad_rerun.status_code == 409
