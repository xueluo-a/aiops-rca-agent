from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from pathlib import Path

import aiosqlite

from aiops_agent.schemas import SessionInfo, SessionStatus


class SessionNotFoundError(LookupError):
    """会话不存在（对应 HTTP 404）。"""


class SessionForbiddenError(PermissionError):
    """越权访问他人会话（对应 HTTP 403）。"""


class SessionBusyError(RuntimeError):
    """同一会话已有请求正在运行（对应 HTTP 409）。"""


class SessionStateError(RuntimeError):
    """当前会话状态不允许该操作，例如未处于待审批状态却提交审批（对应 HTTP 409）。"""


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


class SessionManager:
    """多用户会话元数据管理 + 单会话并发锁。

    解决第 1 周遗留的两大 Web 并发安全问题：
    1. 越权隔离：所有查询与执行都强制校验 row.owner_id == 当前请求用户。
    2. 并发保护：为每个 session_id 维护一把 asyncio.Lock，防止同一会话同时收到两个请求写乱历史。
       （当前单机版用内存 Lock；多实例部署时升级为 Redis 分布式锁。）
    """

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._db: aiosqlite.Connection | None = None
        self._locks: dict[str, asyncio.Lock] = {}

    async def initialize(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        db = await aiosqlite.connect(self._db_path)
        db.row_factory = aiosqlite.Row
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS sessions (
                session_id TEXT PRIMARY KEY,
                owner_id   TEXT NOT NULL,
                title      TEXT NOT NULL,
                status     TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        await db.execute(
            "CREATE INDEX IF NOT EXISTS idx_sessions_owner ON sessions(owner_id, updated_at DESC)"
        )
        # 启动自愈：如果上次进程在运行中意外崩溃，把残留的僵尸 'running' 修正为 'failed'，
        # 但保留 'awaiting_approval' 不动，确保人工审批任务重启后依然可以继续恢复。
        await db.execute(
            "UPDATE sessions SET status = 'failed', updated_at = ? WHERE status = 'running'",
            (_now_iso(),),
        )
        await db.commit()
        self._db = db

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    def _require_db(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("SessionManager has not been initialized.")
        return self._db

    @staticmethod
    def _row_to_info(row: aiosqlite.Row) -> SessionInfo:
        return SessionInfo(
            session_id=str(row["session_id"]),
            owner_id=str(row["owner_id"]),
            title=str(row["title"]),
            status=row["status"],
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
        )

    async def create_session(self, owner_id: str, title: str = "New Incident") -> SessionInfo:
        db = self._require_db()
        session_id = f"sess_{uuid.uuid4().hex[:12]}"
        now = _now_iso()
        await db.execute(
            """
            INSERT INTO sessions (session_id, owner_id, title, status, created_at, updated_at)
            VALUES (?, ?, ?, 'idle', ?, ?)
            """,
            (session_id, owner_id, title, now, now),
        )
        await db.commit()
        return SessionInfo(
            session_id=session_id,
            owner_id=owner_id,
            title=title,
            status="idle",
            created_at=now,
            updated_at=now,
        )

    async def list_sessions(self, owner_id: str) -> list[SessionInfo]:
        db = self._require_db()
        async with db.execute(
            "SELECT * FROM sessions WHERE owner_id = ? ORDER BY updated_at DESC",
            (owner_id,),
        ) as cursor:
            rows = await cursor.fetchall()
        return [self._row_to_info(row) for row in rows]

    async def get_owned_session(self, session_id: str, owner_id: str) -> SessionInfo:
        db = self._require_db()
        async with db.execute(
            "SELECT * FROM sessions WHERE session_id = ?",
            (session_id,),
        ) as cursor:
            row = await cursor.fetchone()

        if row is None:
            raise SessionNotFoundError(f"Session '{session_id}' not found.")
        if str(row["owner_id"]) != owner_id:
            raise SessionForbiddenError(
                f"User '{owner_id}' is forbidden from accessing session '{session_id}'."
            )
        return self._row_to_info(row)

    async def update_status(self, session_id: str, status: SessionStatus) -> None:
        db = self._require_db()
        await db.execute(
            "UPDATE sessions SET status = ?, updated_at = ? WHERE session_id = ?",
            (status, _now_iso(), session_id),
        )
        await db.commit()

    async def try_acquire_lock(self, session_id: str) -> asyncio.Lock:
        """非阻塞抢锁：同一个 session_id 若正在运行，直接抛 SessionBusyError 返回 409。"""
        lock = self._locks.setdefault(session_id, asyncio.Lock())
        if lock.locked():
            raise SessionBusyError(
                f"Session '{session_id}' is already running another request."
            )
        await lock.acquire()
        return lock

    def release_lock(self, session_id: str) -> None:
        lock = self._locks.get(session_id)
        if lock is not None and lock.locked():
            lock.release()
