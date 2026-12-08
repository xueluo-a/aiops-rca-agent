from __future__ import annotations

import asyncio
import importlib
import re
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Protocol

from aiops_agent.config import AppSettings
from aiops_agent.schemas import SSEEvent

_STREAM_SEQ_RE = re.compile(r"^(?:0|\d+-\d+)$")


def validate_stream_seq(raw: str) -> str:
    """校验并规范化流式游标（支持 `0` -> `0-0` 或 Redis Stream ID `<ms>-<seq>`）。"""
    cleaned = raw.strip()
    if not _STREAM_SEQ_RE.match(cleaned):
        raise ValueError(
            f"Invalid stream cursor '{raw}'. Expected '0' or '<digits>-<digits>'."
        )
    return "0-0" if cleaned == "0" else cleaned


def _parse_seq_tuple(seq: str) -> tuple[int, int]:
    normalized = validate_stream_seq(seq)
    major_str, minor_str = normalized.split("-", 1)
    return int(major_str), int(minor_str)


@dataclass(slots=True, frozen=True)
class StreamRecord:
    """流事件存储中的单条持久化事件帧。"""

    seq: str
    event_type: str
    data_json: str
    is_terminal: bool


class RunStreamStore(Protocol):
    """运行事件流存储协议（支撑生产者-消费者解耦与断线续流）。"""

    async def initialize(self) -> None: ...

    async def set_meta(self, run_id: str, *, session_id: str, owner_id: str) -> None: ...

    async def get_meta(self, run_id: str) -> dict[str, str] | None: ...

    async def publish(
        self,
        run_id: str,
        event: SSEEvent,
        *,
        is_terminal: bool = False,
    ) -> str: ...

    def read_events(
        self,
        run_id: str,
        *,
        after_seq: str = "0-0",
    ) -> AsyncIterator[StreamRecord | None]: ...

    async def aclose(self) -> None: ...


@dataclass(slots=True)
class _InMemoryRunBucket:
    session_id: str = ""
    owner_id: str = ""
    done: bool = False
    next_seq: int = 1
    updated_at: float = field(default_factory=time.monotonic)
    records: list[StreamRecord] = field(default_factory=list)
    cond: asyncio.Condition = field(default_factory=asyncio.Condition)


class InMemoryRunStreamStore:
    """内存版有序事件流存储（与 RedisRunStreamStore 行为一致，用于零依赖本地/单测）。"""

    def __init__(
        self,
        *,
        ttl_seconds: int = 3600,
        max_len: int = 1000,
        block_ms: int = 15000,
    ) -> None:
        self._ttl_seconds = ttl_seconds
        self._max_len = max_len
        self._block_ms = block_ms
        self._runs: dict[str, _InMemoryRunBucket] = {}

    async def initialize(self) -> None:
        return None

    def _prune_expired(self) -> None:
        now = time.monotonic()
        expired = [
            rid
            for rid, bucket in self._runs.items()
            if now - bucket.updated_at > self._ttl_seconds
        ]
        for rid in expired:
            self._runs.pop(rid, None)

    def _get_or_create(self, run_id: str) -> _InMemoryRunBucket:
        self._prune_expired()
        bucket = self._runs.get(run_id)
        if bucket is None:
            bucket = _InMemoryRunBucket()
            self._runs[run_id] = bucket
        return bucket

    async def set_meta(self, run_id: str, *, session_id: str, owner_id: str) -> None:
        bucket = self._get_or_create(run_id)
        bucket.session_id = session_id
        bucket.owner_id = owner_id
        bucket.updated_at = time.monotonic()

    async def get_meta(self, run_id: str) -> dict[str, str] | None:
        self._prune_expired()
        bucket = self._runs.get(run_id)
        if bucket is None or not bucket.session_id:
            return None
        return {
            "session_id": bucket.session_id,
            "owner_id": bucket.owner_id,
            "done": "1" if bucket.done else "0",
        }

    async def publish(
        self,
        run_id: str,
        event: SSEEvent,
        *,
        is_terminal: bool = False,
    ) -> str:
        bucket = self._get_or_create(run_id)
        seq = f"{bucket.next_seq}-0"
        bucket.next_seq += 1
        record = StreamRecord(
            seq=seq,
            event_type=event.type,
            data_json=event.model_dump_json(),
            is_terminal=is_terminal,
        )
        async with bucket.cond:
            bucket.records.append(record)
            if len(bucket.records) > self._max_len:
                del bucket.records[: len(bucket.records) - self._max_len]
            if is_terminal:
                bucket.done = True
            bucket.updated_at = time.monotonic()
            bucket.cond.notify_all()
        return seq

    async def read_events(
        self,
        run_id: str,
        *,
        after_seq: str = "0-0",
    ) -> AsyncIterator[StreamRecord | None]:
        cursor_tuple = _parse_seq_tuple(after_seq)
        bucket = self._runs.get(run_id)
        if bucket is None:
            return

        while True:
            pending = [
                rec for rec in bucket.records if _parse_seq_tuple(rec.seq) > cursor_tuple
            ]
            if pending:
                for rec in pending:
                    cursor_tuple = _parse_seq_tuple(rec.seq)
                    yield rec
                    if rec.is_terminal:
                        return
                continue

            if bucket.done:
                return

            try:
                async with bucket.cond:
                    # 再次检查，防止加锁等待前刚好有新事件写入
                    if any(_parse_seq_tuple(r.seq) > cursor_tuple for r in bucket.records):
                        continue
                    if bucket.done:
                        return
                    await asyncio.wait_for(
                        bucket.cond.wait(),
                        timeout=self._block_ms / 1000.0,
                    )
            except TimeoutError:
                if bucket.done and not any(
                    _parse_seq_tuple(r.seq) > cursor_tuple for r in bucket.records
                ):
                    return
                yield None

    async def aclose(self) -> None:
        self._runs.clear()


class RedisRunStreamStore:
    """基于 Redis Streams (`XADD` + `XREAD BLOCK`) 的可断线续流事件存储。"""

    def __init__(
        self,
        redis_url: str,
        *,
        ttl_seconds: int = 3600,
        max_len: int = 1000,
        block_ms: int = 15000,
    ) -> None:
        self._redis_url = redis_url
        self._ttl_seconds = ttl_seconds
        self._max_len = max_len
        self._block_ms = block_ms
        self._client: Any = None

    @staticmethod
    def _stream_key(run_id: str) -> str:
        return f"aiops:stream:run:{run_id}"

    @staticmethod
    def _meta_key(run_id: str) -> str:
        return f"aiops:meta:run:{run_id}"

    async def initialize(self) -> None:
        try:
            redis_asyncio = importlib.import_module("redis.asyncio")
        except ImportError as exc:
            raise RuntimeError(
                "当前选择了 redis 流后端，但尚未安装 Redis 依赖。"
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
            raise RuntimeError("RedisRunStreamStore has not been initialized.")
        return self._client

    async def set_meta(self, run_id: str, *, session_id: str, owner_id: str) -> None:
        client = self._require_client()
        meta_key = self._meta_key(run_id)
        await client.hset(
            meta_key,
            mapping={
                "session_id": session_id,
                "owner_id": owner_id,
                "done": "0",
            },
        )
        await client.expire(meta_key, self._ttl_seconds)

    async def get_meta(self, run_id: str) -> dict[str, str] | None:
        client = self._require_client()
        raw = await client.hgetall(self._meta_key(run_id))
        return dict(raw) if raw else None

    async def publish(
        self,
        run_id: str,
        event: SSEEvent,
        *,
        is_terminal: bool = False,
    ) -> str:
        client = self._require_client()
        stream_key = self._stream_key(run_id)
        meta_key = self._meta_key(run_id)

        # 必须先 XADD 写入事件再标记 done=1，消除消费者先看到 done=1 而漏读尾帧的竞态
        entry_id = await client.xadd(
            stream_key,
            {
                "type": event.type,
                "data": event.model_dump_json(),
                "terminal": "1" if is_terminal else "0",
            },
            maxlen=self._max_len,
            approximate=True,
        )
        await client.expire(stream_key, self._ttl_seconds)
        if is_terminal:
            await client.hset(meta_key, "done", "1")
            await client.expire(meta_key, self._ttl_seconds)
        return str(entry_id)

    @staticmethod
    def _decode_entries(xread_result: Any) -> list[StreamRecord]:
        records: list[StreamRecord] = []
        if not xread_result:
            return records
        for _stream_name, entries in xread_result:
            for entry_id, fields in entries:
                records.append(
                    StreamRecord(
                        seq=str(entry_id),
                        event_type=str(fields.get("type", "")),
                        data_json=str(fields.get("data", "{}")),
                        is_terminal=str(fields.get("terminal", "0")) == "1",
                    )
                )
        return records

    async def read_events(
        self,
        run_id: str,
        *,
        after_seq: str = "0-0",
    ) -> AsyncIterator[StreamRecord | None]:
        client = self._require_client()
        cursor = validate_stream_seq(after_seq)
        stream_key = self._stream_key(run_id)
        meta_key = self._meta_key(run_id)

        # 1. 先非阻塞拉取历史积压事件（断线重连补帧）
        while True:
            backlog = self._decode_entries(await client.xread({stream_key: cursor}, count=100))
            if not backlog:
                break
            for rec in backlog:
                cursor = rec.seq
                yield rec
                if rec.is_terminal:
                    return
            if len(backlog) < 100:
                break

        # 2. 进入阻塞实时监听循环
        while True:
            if await client.hget(meta_key, "done") == "1":
                tail = self._decode_entries(await client.xread({stream_key: cursor}, count=100))
                for rec in tail:
                    cursor = rec.seq
                    yield rec
                    if rec.is_terminal:
                        return
                return

            batch = self._decode_entries(
                await client.xread({stream_key: cursor}, count=100, block=self._block_ms)
            )
            if batch:
                for rec in batch:
                    cursor = rec.seq
                    yield rec
                    if rec.is_terminal:
                        return
                continue

            if await client.hget(meta_key, "done") == "1":
                tail = self._decode_entries(await client.xread({stream_key: cursor}, count=100))
                for rec in tail:
                    cursor = rec.seq
                    yield rec
                    if rec.is_terminal:
                        return
                return
            yield None

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None


@asynccontextmanager
async def open_stream_store(settings: AppSettings) -> AsyncIterator[RunStreamStore]:
    """根据配置打开内存事件流或 Redis Streams 事件流存储。"""
    store: RunStreamStore
    if settings.stream_backend == "memory":
        store = InMemoryRunStreamStore(
            ttl_seconds=settings.stream_ttl_seconds,
            max_len=settings.stream_max_len,
            block_ms=settings.stream_block_ms,
        )
    else:
        store = RedisRunStreamStore(
            settings.redis_url,
            ttl_seconds=settings.stream_ttl_seconds,
            max_len=settings.stream_max_len,
            block_ms=settings.stream_block_ms,
        )
    await store.initialize()
    try:
        yield store
    finally:
        await store.aclose()
