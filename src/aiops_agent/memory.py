from __future__ import annotations

import hashlib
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
from aiops_agent.rag import (
    HybridDocument,
    LocalHashEmbeddingProvider,
    build_hybrid_doc_for_memory,
    rank_hybrid_candidates,
)
from aiops_agent.schemas import IncidentMemoryRecord, RetrievedChunk


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _to_iso_str(val: Any) -> str:
    if isinstance(val, datetime):
        utc_dt = val.astimezone(UTC) if val.tzinfo else val.replace(tzinfo=UTC)
        return utc_dt.isoformat()
    return str(val)


def build_incident_fingerprint(
    category: str,
    search_targets: list[str],
    incident_summary: str,
) -> str:
    """生成稳定的故障指纹，使同类故障经验回流时能做幂等去重与 hit_count+1 强化。"""
    clean_category = category.strip().lower()
    if clean_category and clean_category != "未知故障":
        basis = clean_category
    else:
        normalized_targets = sorted({t.strip().lower() for t in search_targets if t.strip()})
        basis = (
            "/".join(normalized_targets)
            if normalized_targets
            else incident_summary.strip().lower()[:80]
        )
    return hashlib.sha256(basis.encode("utf-8")).hexdigest()[:16]


def _search_memory_records(
    records: list[IncidentMemoryRecord],
    query: str,
    *,
    top_k: int,
    embedder: LocalHashEmbeddingProvider,
) -> list[RetrievedChunk]:
    if not records or not query.strip():
        return []
    docs: list[HybridDocument] = []
    for rec in records:
        title = f"{rec.severity} {rec.category} (命中{rec.hit_count}次)"
        body = (
            f"摘要：{rec.incident_summary}\n"
            f"历史根因：{rec.root_cause_summary}\n"
            f"已验证方案：{rec.verified_fix}"
        )
        docs.append(
            build_hybrid_doc_for_memory(
                memory_id=rec.memory_id,
                title=title,
                body_text=body,
                embedder=embedder,
            )
        )
    query_emb = embedder.embed_sync(query)
    return rank_hybrid_candidates(docs, query, query_emb, top_k=top_k)


class IncidentMemoryStore(Protocol):
    """长期故障经验记忆存储协议（按 owner_id 严格隔离，支持 SQLite 与 PostgreSQL 双后端）。"""

    async def initialize(self) -> None: ...

    async def close(self) -> None: ...

    async def save_or_update(self, record: IncidentMemoryRecord) -> IncidentMemoryRecord: ...

    async def list_memories(self, owner_id: str, limit: int = 20) -> list[IncidentMemoryRecord]: ...

    async def search_memories(
        self,
        owner_id: str,
        query: str,
        *,
        top_k: int = 2,
    ) -> list[RetrievedChunk]: ...


class SqliteIncidentMemoryStore:
    """SQLite 长期故障记忆存储（零依赖本地开发与离线测试）。"""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._db: aiosqlite.Connection | None = None
        self._embedder = LocalHashEmbeddingProvider()

    async def initialize(self) -> None:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        db = await aiosqlite.connect(self._db_path)
        db.row_factory = aiosqlite.Row
        await db.execute(
            """
            CREATE TABLE IF NOT EXISTS incident_memories (
                memory_id           TEXT PRIMARY KEY,
                owner_id            TEXT NOT NULL,
                fingerprint         TEXT NOT NULL,
                incident_summary    TEXT NOT NULL,
                severity            TEXT NOT NULL,
                category            TEXT NOT NULL,
                root_cause_summary  TEXT NOT NULL,
                verified_fix        TEXT NOT NULL,
                verification_status TEXT NOT NULL,
                hit_count           INTEGER NOT NULL DEFAULT 1,
                updated_at          TEXT NOT NULL,
                UNIQUE(owner_id, fingerprint)
            )
            """
        )
        await db.execute(
            "CREATE INDEX IF NOT EXISTS idx_memories_owner "
            "ON incident_memories(owner_id, updated_at DESC)"
        )
        await db.commit()
        self._db = db

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    def _require_db(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("SqliteIncidentMemoryStore has not been initialized.")
        return self._db

    @staticmethod
    def _row_to_record(row: aiosqlite.Row) -> IncidentMemoryRecord:
        return IncidentMemoryRecord(
            memory_id=str(row["memory_id"]),
            owner_id=str(row["owner_id"]),
            fingerprint=str(row["fingerprint"]),
            incident_summary=str(row["incident_summary"]),
            severity=str(row["severity"]),
            category=str(row["category"]),
            root_cause_summary=str(row["root_cause_summary"]),
            verified_fix=str(row["verified_fix"]),
            verification_status=str(row["verification_status"]),
            hit_count=int(row["hit_count"]),
            updated_at=str(row["updated_at"]),
        )

    async def save_or_update(self, record: IncidentMemoryRecord) -> IncidentMemoryRecord:
        db = self._require_db()
        now = _now_iso()
        async with db.execute(
            """
            SELECT memory_id, hit_count
            FROM incident_memories
            WHERE owner_id = ? AND fingerprint = ?
            """,
            (record.owner_id, record.fingerprint),
        ) as cursor:
            existing = await cursor.fetchone()

        if existing is not None:
            memory_id = str(existing["memory_id"])
            new_hits = int(existing["hit_count"]) + 1
            await db.execute(
                """
                UPDATE incident_memories
                SET incident_summary = ?,
                    severity = ?,
                    category = ?,
                    root_cause_summary = ?,
                    verified_fix = ?,
                    verification_status = ?,
                    hit_count = ?,
                    updated_at = ?
                WHERE memory_id = ?
                """,
                (
                    record.incident_summary,
                    record.severity,
                    record.category,
                    record.root_cause_summary,
                    record.verified_fix,
                    record.verification_status,
                    new_hits,
                    now,
                    memory_id,
                ),
            )
            await db.commit()
            return record.model_copy(
                update={"memory_id": memory_id, "hit_count": new_hits, "updated_at": now}
            )

        memory_id = record.memory_id or f"mem_{uuid.uuid4().hex[:12]}"
        await db.execute(
            """
            INSERT INTO incident_memories (
                memory_id, owner_id, fingerprint, incident_summary, severity, category,
                root_cause_summary, verified_fix, verification_status, hit_count, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                memory_id,
                record.owner_id,
                record.fingerprint,
                record.incident_summary,
                record.severity,
                record.category,
                record.root_cause_summary,
                record.verified_fix,
                record.verification_status,
                1,
                now,
            ),
        )
        await db.commit()
        return record.model_copy(update={"memory_id": memory_id, "hit_count": 1, "updated_at": now})

    async def list_memories(self, owner_id: str, limit: int = 20) -> list[IncidentMemoryRecord]:
        db = self._require_db()
        async with db.execute(
            """
            SELECT memory_id, owner_id, fingerprint, incident_summary, severity, category,
                   root_cause_summary, verified_fix, verification_status, hit_count, updated_at
            FROM incident_memories
            WHERE owner_id = ?
            ORDER BY updated_at DESC
            LIMIT ?
            """,
            (owner_id, limit),
        ) as cursor:
            rows = await cursor.fetchall()
        return [self._row_to_record(row) for row in rows]

    async def search_memories(
        self,
        owner_id: str,
        query: str,
        *,
        top_k: int = 2,
    ) -> list[RetrievedChunk]:
        records = await self.list_memories(owner_id, limit=50)
        return _search_memory_records(records, query, top_k=top_k, embedder=self._embedder)


class PostgresIncidentMemoryStore:
    """PostgreSQL 长期故障记忆存储（生产级 AsyncConnectionPool + 多租户隔离）。"""

    def __init__(self, database_url: str, *, min_size: int = 1, max_size: int = 10) -> None:
        self._database_url = database_url
        self._min_size = min_size
        self._max_size = max_size
        self._pool: Any = None
        self._embedder = LocalHashEmbeddingProvider()

    async def initialize(self) -> None:
        assert_postgres_compatible_event_loop()
        try:
            psycopg_pool = importlib.import_module("psycopg_pool")
            psycopg_rows = importlib.import_module("psycopg.rows")
        except ImportError as exc:
            raise RuntimeError(
                "当前选择了 postgres 长期记忆后端，但尚未安装 PostgreSQL 依赖。"
                "请先执行 `uv sync --extra infra`。"
            ) from exc

        pool = psycopg_pool.AsyncConnectionPool(
            conninfo=self._database_url,
            min_size=self._min_size,
            max_size=self._max_size,
            open=False,
            kwargs={"row_factory": psycopg_rows.dict_row},
        )
        await pool.open()
        async with pool.connection() as conn:
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS incident_memories (
                    memory_id           TEXT PRIMARY KEY,
                    owner_id            TEXT NOT NULL,
                    fingerprint         TEXT NOT NULL,
                    incident_summary    TEXT NOT NULL,
                    severity            TEXT NOT NULL,
                    category            TEXT NOT NULL,
                    root_cause_summary  TEXT NOT NULL,
                    verified_fix        TEXT NOT NULL,
                    verification_status TEXT NOT NULL,
                    hit_count           INTEGER NOT NULL DEFAULT 1,
                    updated_at          TIMESTAMPTZ NOT NULL,
                    UNIQUE(owner_id, fingerprint)
                )
                """
            )
            await conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_memories_owner
                ON incident_memories(owner_id, updated_at DESC)
                """
            )
        self._pool = pool

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    def _require_pool(self) -> Any:
        if self._pool is None:
            raise RuntimeError("PostgresIncidentMemoryStore has not been initialized.")
        return self._pool

    @staticmethod
    def _row_to_record(row: dict[str, Any]) -> IncidentMemoryRecord:
        return IncidentMemoryRecord(
            memory_id=str(row["memory_id"]),
            owner_id=str(row["owner_id"]),
            fingerprint=str(row["fingerprint"]),
            incident_summary=str(row["incident_summary"]),
            severity=str(row["severity"]),
            category=str(row["category"]),
            root_cause_summary=str(row["root_cause_summary"]),
            verified_fix=str(row["verified_fix"]),
            verification_status=str(row["verification_status"]),
            hit_count=int(row["hit_count"]),
            updated_at=_to_iso_str(row["updated_at"]),
        )

    async def save_or_update(self, record: IncidentMemoryRecord) -> IncidentMemoryRecord:
        pool = self._require_pool()
        memory_id = record.memory_id or f"mem_{uuid.uuid4().hex[:12]}"
        now_dt = datetime.now(UTC)
        async with pool.connection() as conn:
            cur = await conn.execute(
                """
                INSERT INTO incident_memories (
                    memory_id, owner_id, fingerprint, incident_summary, severity, category,
                    root_cause_summary, verified_fix, verification_status, hit_count, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 1, %s)
                ON CONFLICT (owner_id, fingerprint) DO UPDATE
                SET incident_summary = EXCLUDED.incident_summary,
                    severity = EXCLUDED.severity,
                    category = EXCLUDED.category,
                    root_cause_summary = EXCLUDED.root_cause_summary,
                    verified_fix = EXCLUDED.verified_fix,
                    verification_status = EXCLUDED.verification_status,
                    hit_count = incident_memories.hit_count + 1,
                    updated_at = EXCLUDED.updated_at
                RETURNING memory_id, hit_count, updated_at
                """,
                (
                    memory_id,
                    record.owner_id,
                    record.fingerprint,
                    record.incident_summary,
                    record.severity,
                    record.category,
                    record.root_cause_summary,
                    record.verified_fix,
                    record.verification_status,
                    now_dt,
                ),
            )
            row = await cur.fetchone()
        return record.model_copy(
            update={
                "memory_id": str(row["memory_id"]),
                "hit_count": int(row["hit_count"]),
                "updated_at": _to_iso_str(row["updated_at"]),
            }
        )

    async def list_memories(self, owner_id: str, limit: int = 20) -> list[IncidentMemoryRecord]:
        pool = self._require_pool()
        async with pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT memory_id, owner_id, fingerprint, incident_summary, severity, category,
                       root_cause_summary, verified_fix, verification_status, hit_count, updated_at
                FROM incident_memories
                WHERE owner_id = %s
                ORDER BY updated_at DESC
                LIMIT %s
                """,
                (owner_id, limit),
            )
            rows = await cur.fetchall()
        return [self._row_to_record(row) for row in rows]

    async def search_memories(
        self,
        owner_id: str,
        query: str,
        *,
        top_k: int = 2,
    ) -> list[RetrievedChunk]:
        records = await self.list_memories(owner_id, limit=50)
        return _search_memory_records(records, query, top_k=top_k, embedder=self._embedder)


@asynccontextmanager
async def open_memory_store(settings: AppSettings) -> AsyncIterator[IncidentMemoryStore]:
    store: IncidentMemoryStore
    if settings.memory_backend == "postgres":
        store = PostgresIncidentMemoryStore(
            settings.database_url,
            min_size=settings.pg_pool_min_size,
            max_size=settings.pg_pool_max_size,
        )
    else:
        store = SqliteIncidentMemoryStore(settings.memory_db_path)

    await store.initialize()
    try:
        yield store
    finally:
        await store.close()
