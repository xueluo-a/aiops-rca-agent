from __future__ import annotations

import asyncio
import importlib
import json
import os
import sys
import uuid
from typing import Any

import httpx
import pytest

from aiops_agent.api import create_app
from aiops_agent.config import AppSettings
from aiops_agent.graph import RuleBasedMockAnalyzer
from aiops_agent.locks import LockConflictError, LockLease, RedisLockBackend
from aiops_agent.schemas import RunFinishedEvent, RunStartedEvent
from aiops_agent.sessions import PostgresSessionStore, SessionManager
from aiops_agent.streams import RedisRunStreamStore

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_LIVE_INFRA_TESTS") != "1",
    reason="Set RUN_LIVE_INFRA_TESTS=1 to run live VM PostgreSQL + Redis integration tests.",
)

PG_URL = os.getenv("TEST_DATABASE_URL", "postgresql://aiops:aiops@192.168.60.130:5432/aiops")
REDIS_URL = os.getenv("TEST_REDIS_URL", "redis://192.168.60.130:6379/0")


@pytest.fixture(scope="module")
def event_loop_policy() -> asyncio.AbstractEventLoopPolicy:
    if sys.platform == "win32":
        policy_cls = getattr(asyncio, "WindowsSelectorEventLoopPolicy", None)
        if policy_cls is not None:
            return policy_cls()
    return asyncio.DefaultEventLoopPolicy()


def _live_settings() -> AppSettings:
    return AppSettings(
        USE_MOCK_LLM=True,
        CHECKPOINT_BACKEND="postgres",
        SESSION_BACKEND="postgres",
        LOCK_BACKEND="redis",
        STREAM_BACKEND="redis",
        DATABASE_URL=PG_URL,
        REDIS_URL=REDIS_URL,
    )


def _parse_sse_frames(raw_text: str) -> list[dict[str, Any]]:
    frames: list[dict[str, Any]] = []
    for block in raw_text.strip().split("\n\n"):
        if not block.strip() or block.lstrip().startswith(":"):
            continue
        frame_id = ""
        data_obj: dict[str, Any] | None = None
        for line in block.splitlines():
            if line.startswith("id: "):
                frame_id = line[4:].strip()
            elif line.startswith("data: "):
                data_obj = json.loads(line[6:])
        if data_obj is not None:
            frames.append({"id": frame_id, "data": data_obj})
    return frames


async def _cleanup_pg_and_redis(session_ids: list[str], run_ids: list[str]) -> None:
    if session_ids:
        psycopg = importlib.import_module("psycopg")
        async with await psycopg.AsyncConnection.connect(PG_URL, autocommit=True) as conn:
            await conn.execute("DELETE FROM sessions WHERE session_id = ANY(%s)", (session_ids,))
            for table in ("checkpoint_writes", "checkpoint_blobs", "checkpoints"):
                await conn.execute(
                    f"DELETE FROM {table} WHERE thread_id = ANY(%s)",  # noqa: S608
                    (session_ids,),
                )

    redis_asyncio = importlib.import_module("redis.asyncio")
    client = redis_asyncio.from_url(REDIS_URL, decode_responses=True)
    try:
        keys: list[str] = []
        for sid in session_ids:
            keys.append(f"aiops:lock:session:{sid}")
        for rid in run_ids:
            keys.append(f"aiops:stream:run:{rid}")
            keys.append(f"aiops:meta:run:{rid}")
        if keys:
            await client.delete(*keys)
    finally:
        await client.aclose()


async def test_live_pg_hitl_restart_recovery() -> None:
    settings = _live_settings()
    session_ids: list[str] = []
    run_ids: list[str] = []
    owner = f"live_user_{uuid.uuid4().hex[:6]}"

    try:
        app1 = create_app(settings=settings, analyzer=RuleBasedMockAnalyzer())
        async with app1.router.lifespan_context(app1):
            transport1 = httpx.ASGITransport(app=app1)
            async with httpx.AsyncClient(transport=transport1, base_url="http://test") as client1:
                sess = (
                    await client1.post(
                        "/api/v1/sessions",
                        headers={"X-User-Id": owner},
                        json={"title": "Live PG HITL"},
                    )
                ).json()
                sid = sess["session_id"]
                session_ids.append(sid)

                run_resp = await client1.post(
                    f"/api/v1/sessions/{sid}/runs/stream",
                    headers={"X-User-Id": owner},
                    json={
                        "incident_summary": "订单接口 503",
                        "raw_logs": "HikariPool-1 - Connection is not available",
                    },
                )
                assert run_resp.status_code == 200
                run_ids.append(run_resp.headers["x-run-id"])
                frames1 = _parse_sse_frames(run_resp.text)
                assert frames1[-1]["data"]["status"] == "awaiting_approval"

        # 模拟重启服务：新建全新 FastAPI 实例连同一个 PG + Redis
        app2 = create_app(settings=settings, analyzer=RuleBasedMockAnalyzer())
        async with app2.router.lifespan_context(app2):
            transport2 = httpx.ASGITransport(app=app2)
            async with httpx.AsyncClient(transport=transport2, base_url="http://test") as client2:
                state_resp = await client2.get(
                    f"/api/v1/sessions/{sid}",
                    headers={"X-User-Id": owner},
                )
                assert state_resp.status_code == 200
                assert state_resp.json()["session"]["status"] == "awaiting_approval"
                assert state_resp.json()["pending_approval"] is not None

                approve_resp = await client2.post(
                    f"/api/v1/sessions/{sid}/approve/stream",
                    headers={"X-User-Id": owner},
                    json={"decision": "approved", "comment": "PG 重启后批准"},
                )
                assert approve_resp.status_code == 200
                run_ids.append(approve_resp.headers["x-run-id"])
                frames2 = _parse_sse_frames(approve_resp.text)
                assert frames2[-1]["data"]["status"] == "completed"
                assert "PG 重启后批准" in frames2[-1]["data"]["final_report"]
    finally:
        await _cleanup_pg_and_redis(session_ids, run_ids)


async def test_live_redis_lock_lua_protection_and_watchdog() -> None:
    sid = f"sess_live_lock_{uuid.uuid4().hex[:8]}"
    backend = RedisLockBackend(REDIS_URL, ttl_seconds=2)
    await backend.initialize()
    try:
        lease = await backend.try_acquire(sid)
        assert await backend.is_locked(sid) is True

        # 并发抢锁应被拒绝
        with pytest.raises(LockConflictError):
            await backend.try_acquire(sid)

        # 错误 token 的 Lua 释放必须被忽略
        await backend.release(LockLease(session_id=sid, token="fake-token"))
        assert await backend.is_locked(sid) is True

        # 看门狗应在 2s TTL 期间自动续期，等待 2.4s 锁依然存在
        await asyncio.sleep(2.4)
        assert await backend.is_locked(sid) is True

        # 持有正确 token 释放后应立即清除
        await backend.release(lease)
        assert await backend.is_locked(sid) is False
    finally:
        await _cleanup_pg_and_redis([sid], [])
        await backend.aclose()


async def test_live_redis_stream_replay_after_seq() -> None:
    sid = f"sess_live_stream_{uuid.uuid4().hex[:8]}"
    rid = f"run_live_{uuid.uuid4().hex[:8]}"
    store = RedisRunStreamStore(REDIS_URL, ttl_seconds=120, max_len=200, block_ms=2000)
    await store.initialize()
    try:
        await store.set_meta(rid, session_id=sid, owner_id="alice")
        seq1 = await store.publish(
            rid,
            RunStartedEvent(session_id=sid, run_id=rid, mode="start"),
        )
        seq2 = await store.publish(
            rid,
            RunFinishedEvent(
                session_id=sid,
                status="completed",
                final_report="ok",
                duration_ms=12.5,
            ),
            is_terminal=True,
        )

        replayed = [rec async for rec in store.read_events(rid, after_seq=seq1) if rec is not None]
        assert len(replayed) == 1
        assert replayed[0].seq == seq2
        assert replayed[0].event_type == "run_finished"
    finally:
        await _cleanup_pg_and_redis([sid], [rid])
        await store.aclose()


async def test_live_lock_aware_startup_self_healing() -> None:
    store = PostgresSessionStore(PG_URL)
    locks = RedisLockBackend(REDIS_URL, ttl_seconds=30)
    await locks.initialize()
    mgr = SessionManager(store=store, lock_backend=locks)
    await store.initialize()

    created_ids: list[str] = []
    held_lease: LockLease | None = None
    owner = f"heal_user_{uuid.uuid4().hex[:6]}"
    try:
        s_stale = await store.create_session(owner, "无锁僵尸 running")
        s_alive = await store.create_session(owner, "有锁运行中 running")
        s_wait = await store.create_session(owner, "待审批 awaiting_approval")
        created_ids = [s_stale.session_id, s_alive.session_id, s_wait.session_id]

        await store.update_status(s_stale.session_id, "running")
        await store.update_status(s_alive.session_id, "running")
        await store.update_status(s_wait.session_id, "awaiting_approval")

        # 只有 s_alive 持有 Redis 活锁
        held_lease = await locks.try_acquire(s_alive.session_id)

        healed = await mgr.heal_stale_running_sessions()
        assert s_stale.session_id in healed
        assert s_alive.session_id not in healed
        assert s_wait.session_id not in healed

        assert (await store.get_session(s_stale.session_id)).status == "failed"  # type: ignore[union-attr]
        assert (await store.get_session(s_alive.session_id)).status == "running"  # type: ignore[union-attr]
        assert (await store.get_session(s_wait.session_id)).status == "awaiting_approval"  # type: ignore[union-attr]
    finally:
        if held_lease is not None:
            await locks.release(held_lease)
        await _cleanup_pg_and_redis(created_ids, [])
        await store.close()
        await locks.aclose()
