from __future__ import annotations

import importlib
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import aiosqlite

from aiops_agent.checkpointer import assert_postgres_compatible_event_loop
from aiops_agent.config import AppSettings
from aiops_agent.locks import LockConflictError, LockLease, SessionLockBackend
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


def _to_iso_str(val: Any) -> str:
    if isinstance(val, datetime):
        utc_dt = val.astimezone(UTC) if val.tzinfo else val.replace(tzinfo=UTC)
        return utc_dt.isoformat()
    return str(val)


class SessionStore(Protocol):
    """会话元数据持久化协议（SQLite 单机版与 PostgreSQL 生产版的统一抽象）。"""

    async def initialize(self) -> None: ...

    async def close(self) -> None: ...

    async def create_session(self, owner_id: str, title: str) -> SessionInfo: ...

    async def list_sessions(self, owner_id: str) -> list[SessionInfo]: ...

    async def get_session(self, session_id: str) -> SessionInfo | None: ...

    async def update_status(
        self,
        session_id: str,
        status: SessionStatus,
        *,
        last_run_id: str | None = None,
    ) -> None: ...

    async def list_running_session_ids(self) -> list[str]: ...

    async def mark_sessions_failed(self, session_ids: list[str]) -> None: ...


class SqliteSessionStore:
    """SQLite 会话元数据存储（零依赖单机模式及离线自动化测试使用）。"""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._db: aiosqlite.Connection | None = None

    async def initialize(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        db = await aiosqlite.connect(self._db_path)
        db.row_factory = aiosqlite.Row
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS sessions (
                session_id  TEXT PRIMARY KEY,
                owner_id    TEXT NOT NULL,
                title       TEXT NOT NULL,
                status      TEXT NOT NULL,
                last_run_id TEXT,
                created_at  TEXT NOT NULL,
                updated_at  TEXT NOT NULL
            )
            """
        )
        # 兼容 Phase 1 旧库：若缺少 last_run_id 列则安全补加
        async with db.execute("PRAGMA table_info(sessions)") as cursor:
            columns = {str(row["name"]) for row in await cursor.fetchall()}
        if "last_run_id" not in columns:
            await db.execute("ALTER TABLE sessions ADD COLUMN last_run_id TEXT")

        await db.execute(
            "CREATE INDEX IF NOT EXISTS idx_sessions_owner ON sessions(owner_id, updated_at DESC)"
        )
        await db.commit()
        self._db = db

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    def _require_db(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("SqliteSessionStore has not been initialized.")
        return self._db

    @staticmethod
    def _row_to_info(row: aiosqlite.Row) -> SessionInfo:
        raw_run_id = row["last_run_id"]
        return SessionInfo(
            session_id=str(row["session_id"]),
            owner_id=str(row["owner_id"]),
            title=str(row["title"]),
            status=row["status"],
            last_run_id=str(raw_run_id) if raw_run_id is not None else None,
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
        )

    async def create_session(self, owner_id: str, title: str) -> SessionInfo:
        db = self._require_db()
        session_id = f"sess_{uuid.uuid4().hex[:12]}"
        now = _now_iso()
        await db.execute(
            """
            INSERT INTO sessions (
                session_id, owner_id, title, status, last_run_id, created_at, updated_at
            )
            VALUES (?, ?, ?, 'idle', NULL, ?, ?)
            """,
            (session_id, owner_id, title, now, now),
        )
        await db.commit()
        return SessionInfo(
            session_id=session_id,
            owner_id=owner_id,
            title=title,
            status="idle",
            last_run_id=None,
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

    async def get_session(self, session_id: str) -> SessionInfo | None:
        db = self._require_db()
        async with db.execute(
            "SELECT * FROM sessions WHERE session_id = ?",
            (session_id,),
        ) as cursor:
            row = await cursor.fetchone()
        return self._row_to_info(row) if row is not None else None

    async def update_status(
        self,
        session_id: str,
        status: SessionStatus,
        *,
        last_run_id: str | None = None,
    ) -> None:
        db = self._require_db()
        now = _now_iso()
        if last_run_id is not None:
            await db.execute(
                """
                UPDATE sessions
                SET status = ?, last_run_id = ?, updated_at = ?
                WHERE session_id = ?
                """,
                (status, last_run_id, now, session_id),
            )
        else:
            await db.execute(
                "UPDATE sessions SET status = ?, updated_at = ? WHERE session_id = ?",
                (status, now, session_id),
            )
        await db.commit()

    async def list_running_session_ids(self) -> list[str]:
        db = self._require_db()
        async with db.execute(
            "SELECT session_id FROM sessions WHERE status = 'running'"
        ) as cursor:
            rows = await cursor.fetchall()
        return [str(row["session_id"]) for row in rows]

    async def mark_sessions_failed(self, session_ids: list[str]) -> None:
        if not session_ids:
            return
        db = self._require_db()
        placeholders = ", ".join("?" for _ in session_ids)
        await db.execute(
            f"""
            UPDATE sessions
            SET status = 'failed', updated_at = ?
            WHERE status = 'running' AND session_id IN ({placeholders})
            """,
            (_now_iso(), *session_ids),
        )
        await db.commit()


class PostgresSessionStore:
    """PostgreSQL 会话元数据存储（基于 psycopg AsyncConnectionPool）。"""

    def __init__(self, database_url: str, *, min_size: int = 1, max_size: int = 10) -> None:
        self._database_url = database_url
        self._min_size = min_size
        self._max_size = max_size
        self._pool: Any = None
        self._dict_row: Any = None

    async def initialize(self) -> None:
        assert_postgres_compatible_event_loop()
        try:
            psycopg_rows = importlib.import_module("psycopg.rows")
            psycopg_pool = importlib.import_module("psycopg_pool")
        except ImportError as exc:
            raise RuntimeError(
                "当前选择了 postgres 会话后端，但尚未安装 PostgreSQL 依赖。"
                "请执行 `uv sync --extra infra` 后再启动。"
            ) from exc

        self._dict_row = psycopg_rows.dict_row
        pool = psycopg_pool.AsyncConnectionPool(
            conninfo=self._database_url,
            min_size=self._min_size,
            max_size=self._max_size,
            open=False,
            kwargs={"autocommit": True, "prepare_threshold": 0},
        )
        await pool.open()
        try:
            async with pool.connection() as conn:
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS sessions (
                        session_id  TEXT PRIMARY KEY,
                        owner_id    TEXT NOT NULL,
                        title       TEXT NOT NULL,
                        status      TEXT NOT NULL,
                        last_run_id TEXT,
                        created_at  TIMESTAMPTZ NOT NULL,
                        updated_at  TIMESTAMPTZ NOT NULL
                    )
                    """
                )
                await conn.execute(
                    "ALTER TABLE sessions ADD COLUMN IF NOT EXISTS last_run_id TEXT"
                )
                await conn.execute(
                    """
                    CREATE INDEX IF NOT EXISTS idx_sessions_owner
                    ON sessions(owner_id, updated_at DESC)
                    """
                )
        except Exception:
            await pool.close()
            raise
        self._pool = pool

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    def _require_pool(self) -> Any:
        if self._pool is None:
            raise RuntimeError("PostgresSessionStore has not been initialized.")
        return self._pool

    @staticmethod
    def _row_to_info(row: dict[str, Any]) -> SessionInfo:
        raw_run_id = row.get("last_run_id")
        return SessionInfo(
            session_id=str(row["session_id"]),
            owner_id=str(row["owner_id"]),
            title=str(row["title"]),
            status=row["status"],
            last_run_id=str(raw_run_id) if raw_run_id is not None else None,
            created_at=_to_iso_str(row["created_at"]),
            updated_at=_to_iso_str(row["updated_at"]),
        )

    async def create_session(self, owner_id: str, title: str) -> SessionInfo:
        pool = self._require_pool()
        session_id = f"sess_{uuid.uuid4().hex[:12]}"
        now_dt = datetime.now(UTC)
        async with pool.connection() as conn:
            await conn.execute(
                """
                INSERT INTO sessions (
                    session_id, owner_id, title, status, last_run_id, created_at, updated_at
                )
                VALUES (%s, %s, %s, 'idle', NULL, %s, %s)
                """,
                (session_id, owner_id, title, now_dt, now_dt),
            )
        now_iso = now_dt.isoformat()
        return SessionInfo(
            session_id=session_id,
            owner_id=owner_id,
            title=title,
            status="idle",
            last_run_id=None,
            created_at=now_iso,
            updated_at=now_iso,
        )

    async def list_sessions(self, owner_id: str) -> list[SessionInfo]:
        pool = self._require_pool()
        async with pool.connection() as conn:
            async with conn.cursor(row_factory=self._dict_row) as cur:
                await cur.execute(
                    "SELECT * FROM sessions WHERE owner_id = %s ORDER BY updated_at DESC",
                    (owner_id,),
                )
                rows = await cur.fetchall()
        return [self._row_to_info(row) for row in rows]

    async def get_session(self, session_id: str) -> SessionInfo | None:
        pool = self._require_pool()
        async with pool.connection() as conn:
            async with conn.cursor(row_factory=self._dict_row) as cur:
                await cur.execute(
                    "SELECT * FROM sessions WHERE session_id = %s",
                    (session_id,),
                )
                row = await cur.fetchone()
        return self._row_to_info(row) if row is not None else None

    async def update_status(
        self,
        session_id: str,
        status: SessionStatus,
        *,
        last_run_id: str | None = None,
    ) -> None:
        pool = self._require_pool()
        now_dt = datetime.now(UTC)
        async with pool.connection() as conn:
            if last_run_id is not None:
                await conn.execute(
                    """
                    UPDATE sessions
                    SET status = %s, last_run_id = %s, updated_at = %s
                    WHERE session_id = %s
                    """,
                    (status, last_run_id, now_dt, session_id),
                )
            else:
                await conn.execute(
                    "UPDATE sessions SET status = %s, updated_at = %s WHERE session_id = %s",
                    (status, now_dt, session_id),
                )

    async def list_running_session_ids(self) -> list[str]:
        pool = self._require_pool()
        async with pool.connection() as conn:
            async with conn.cursor(row_factory=self._dict_row) as cur:
                await cur.execute("SELECT session_id FROM sessions WHERE status = 'running'")
                rows = await cur.fetchall()
        return [str(row["session_id"]) for row in rows]

    async def mark_sessions_failed(self, session_ids: list[str]) -> None:
        if not session_ids:
            return
        pool = self._require_pool()
        async with pool.connection() as conn:
            await conn.execute(
                """
                UPDATE sessions
                SET status = 'failed', updated_at = %s
                WHERE status = 'running' AND session_id = ANY(%s)
                """,
                (datetime.now(UTC), session_ids),
            )


class SessionManager:
    """多用户会话元数据管理 + 锁感知启动自愈 + 单会话互斥锁协调。"""

    def __init__(self, store: SessionStore, lock_backend: SessionLockBackend) -> None:
        self._store = store
        self._locks = lock_backend

    async def initialize(self) -> None:
        await self._store.initialize()
        await self.heal_stale_running_sessions()

    async def heal_stale_running_sessions(self) -> list[str]:
        """锁感知启动自愈：只把无活锁的僵尸 'running' 修正为 'failed'。

        绝不误杀多实例上仍在运行的任务，也不碰 'awaiting_approval'。
        """
        running_ids = await self._store.list_running_session_ids()
        stale_ids: list[str] = []
        for sid in running_ids:
            if not await self._locks.is_locked(sid):
                stale_ids.append(sid)
        if stale_ids:
            await self._store.mark_sessions_failed(stale_ids)
        return stale_ids

    async def close(self) -> None:
        await self._store.close()

    async def create_session(self, owner_id: str, title: str = "New Incident") -> SessionInfo:
        return await self._store.create_session(owner_id, title)

    async def list_sessions(self, owner_id: str) -> list[SessionInfo]:
        return await self._store.list_sessions(owner_id)

    async def get_owned_session(self, session_id: str, owner_id: str) -> SessionInfo:
        info = await self._store.get_session(session_id)
        if info is None:
            raise SessionNotFoundError(f"Session '{session_id}' not found.")
        if info.owner_id != owner_id:
            raise SessionForbiddenError(
                f"User '{owner_id}' is forbidden from accessing session '{session_id}'."
            )
        return info

    async def update_status(
        self,
        session_id: str,
        status: SessionStatus,
        *,
        last_run_id: str | None = None,
    ) -> None:
        await self._store.update_status(session_id, status, last_run_id=last_run_id)

    async def try_acquire_lock(self, session_id: str) -> LockLease:
        try:
            return await self._locks.try_acquire(session_id)
        except LockConflictError as exc:
            raise SessionBusyError(str(exc)) from exc

    async def release_lock(self, lease: LockLease) -> None:
        await self._locks.release(lease)


@asynccontextmanager
async def open_session_manager(
    settings: AppSettings,
    lock_backend: SessionLockBackend,
) -> AsyncIterator[SessionManager]:
    """根据配置打开 SQLite 或 PostgreSQL 会话管理器。"""
    store: SessionStore
    if settings.session_backend == "sqlite":
        store = SqliteSessionStore(settings.session_db_path)
    else:
        store = PostgresSessionStore(
            settings.database_url,
            min_size=settings.pg_pool_min_size,
            max_size=settings.pg_pool_max_size,
        )
    mgr = SessionManager(store=store, lock_backend=lock_backend)
    await mgr.initialize()
    try:
        yield mgr
    finally:
        await mgr.close()
