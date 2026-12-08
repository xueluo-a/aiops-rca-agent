from __future__ import annotations

import asyncio
import importlib
import logging
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from typing import Any, Protocol

from aiops_agent.config import AppSettings

logger = logging.getLogger(__name__)

_RENEW_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('EXPIRE', KEYS[1], ARGV[2])
end
return 0
"""

_RELEASE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


class LockConflictError(RuntimeError):
    """会话锁已被其他请求或实例持有。"""


@dataclass(slots=True)
class LockLease:
    """一次加锁成功的租约句柄（持锁令牌 + 可选看门狗续期任务）。"""

    session_id: str
    token: str
    watchdog_task: asyncio.Task[None] | None = None


class SessionLockBackend(Protocol):
    """会话互斥锁后端协议（单机内存锁与 Redis 分布式锁的统一抽象）。"""

    async def initialize(self) -> None: ...

    async def try_acquire(self, session_id: str) -> LockLease: ...

    async def release(self, lease: LockLease) -> None: ...

    async def is_locked(self, session_id: str) -> bool: ...

    async def aclose(self) -> None: ...


class InMemoryLockBackend:
    """进程内非阻塞令牌锁（用于 SQLite/memory 单机模式及自动化单测）。"""

    def __init__(self) -> None:
        self._holders: dict[str, str] = {}

    async def initialize(self) -> None:
        return None

    async def try_acquire(self, session_id: str) -> LockLease:
        if session_id in self._holders:
            raise LockConflictError(
                f"Session '{session_id}' is already running another request."
            )
        token = uuid.uuid4().hex
        self._holders[session_id] = token
        return LockLease(session_id=session_id, token=token)

    async def release(self, lease: LockLease) -> None:
        if self._holders.get(lease.session_id) == lease.token:
            self._holders.pop(lease.session_id, None)

    async def is_locked(self, session_id: str) -> bool:
        return session_id in self._holders

    async def aclose(self) -> None:
        self._holders.clear()


class RedisLockBackend:
    """基于 Redis `SET NX EX` + 看门狗续期 + Lua 令牌校验释放的分布式锁。"""

    def __init__(self, redis_url: str, *, ttl_seconds: int = 120) -> None:
        self._redis_url = redis_url
        self._ttl_seconds = ttl_seconds
        self._client: Any = None

    @staticmethod
    def _key(session_id: str) -> str:
        return f"aiops:lock:session:{session_id}"

    async def initialize(self) -> None:
        try:
            redis_asyncio = importlib.import_module("redis.asyncio")
        except ImportError as exc:
            raise RuntimeError(
                "当前选择了 redis 锁后端，但尚未安装 Redis 依赖。"
                "请执行 `uv sync --extra infra` 后再启动。"
            ) from exc

        client = redis_asyncio.from_url(self._redis_url, decode_responses=True)
        try:
            await client.ping()
        except Exception:
            await client.aclose()
            raise
        self._client = client

    def _require_client(self) -> Any:
        if self._client is None:
            raise RuntimeError("RedisLockBackend has not been initialized.")
        return self._client

    async def _watchdog_loop(self, key: str, token: str) -> None:
        client = self._require_client()
        interval = max(1.0, self._ttl_seconds / 3.0)
        try:
            while True:
                await asyncio.sleep(interval)
                try:
                    renewed = await client.eval(
                        _RENEW_SCRIPT,
                        1,
                        key,
                        token,
                        str(self._ttl_seconds),
                    )
                    if not renewed:
                        return
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("Redis lock watchdog renewal failed for %s: %s", key, exc)
        except asyncio.CancelledError:
            return

    async def try_acquire(self, session_id: str) -> LockLease:
        client = self._require_client()
        key = self._key(session_id)
        token = uuid.uuid4().hex
        acquired = await client.set(key, token, nx=True, ex=self._ttl_seconds)
        if not acquired:
            raise LockConflictError(
                f"Session '{session_id}' is already running another request."
            )
        watchdog = asyncio.create_task(
            self._watchdog_loop(key, token),
            name=f"lock-watchdog-{session_id}",
        )
        return LockLease(session_id=session_id, token=token, watchdog_task=watchdog)

    async def release(self, lease: LockLease) -> None:
        if lease.watchdog_task is not None:
            lease.watchdog_task.cancel()
            with suppress(asyncio.CancelledError):
                await lease.watchdog_task
            lease.watchdog_task = None

        if self._client is None:
            return
        await self._client.eval(_RELEASE_SCRIPT, 1, self._key(lease.session_id), lease.token)

    async def is_locked(self, session_id: str) -> bool:
        client = self._require_client()
        return bool(await client.exists(self._key(session_id)))

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None


@asynccontextmanager
async def open_lock_backend(settings: AppSettings) -> AsyncIterator[SessionLockBackend]:
    """根据配置打开单机内存锁或 Redis 分布式锁。"""
    backend: SessionLockBackend
    if settings.lock_backend == "memory":
        backend = InMemoryLockBackend()
    else:
        backend = RedisLockBackend(
            settings.redis_url,
            ttl_seconds=settings.lock_ttl_seconds,
        )
    await backend.initialize()
    try:
        yield backend
    finally:
        await backend.aclose()
