from __future__ import annotations

import asyncio
import importlib
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from aiops_agent.config import AppSettings


def configure_windows_event_loop() -> None:
    """Windows 上 `psycopg` 异步模式要求 SelectorEventLoop，不支持默认 ProactorEventLoop。"""
    if sys.platform != "win32":
        return
    policy_cls = getattr(asyncio, "WindowsSelectorEventLoopPolicy", None)
    if policy_cls is not None and not isinstance(asyncio.get_event_loop_policy(), policy_cls):
        asyncio.set_event_loop_policy(policy_cls())


def make_selector_event_loop() -> asyncio.AbstractEventLoop:
    """供 uvicorn `--loop` 使用的 SelectorEventLoop 工厂（绕过 Win32 ProactorEventLoop）。"""
    return asyncio.SelectorEventLoop()


def assert_postgres_compatible_event_loop() -> None:
    """在打开 psycopg AsyncConnectionPool 前快速校验当前事件循环类型，避免静默卡死 30s。"""
    if sys.platform != "win32":
        return
    proactor_cls = getattr(asyncio, "ProactorEventLoop", None)
    if proactor_cls is not None and isinstance(asyncio.get_running_loop(), proactor_cls):
        raise RuntimeError(
            "Windows 上 PostgreSQL 异步连接池要求 SelectorEventLoop，不支持 ProactorEventLoop。"
            "请使用 `uv run aiops-api` 或 "
            "`uvicorn aiops_agent.api:app "
            "--loop aiops_agent.checkpointer:make_selector_event_loop` 启动。"
        )


@asynccontextmanager
async def open_checkpointer(
    settings: AppSettings,
) -> AsyncIterator[BaseCheckpointSaver[Any]]:
    """根据配置打开 LangGraph Checkpointer（状态存盘器）。

    - `sqlite`：零依赖本地单文件（单机开发/离线单测）；
    - `postgres`：生产级 `AsyncConnectionPool` 连接池 + `AsyncPostgresSaver`。
    """
    if settings.checkpoint_backend == "sqlite":
        settings.sqlite_db_path.parent.mkdir(parents=True, exist_ok=True)
        async with AsyncSqliteSaver.from_conn_string(str(settings.sqlite_db_path)) as saver:
            yield saver
        return

    assert_postgres_compatible_event_loop()

    try:
        pg_module = importlib.import_module("langgraph.checkpoint.postgres.aio")
        psycopg_pool = importlib.import_module("psycopg_pool")
        async_pg_saver_cls = pg_module.AsyncPostgresSaver
        async_pool_cls = psycopg_pool.AsyncConnectionPool
    except ImportError as exc:
        raise RuntimeError(
            "当前选择了 postgres 后端，但尚未安装 PostgreSQL 依赖。"
            "请先执行 `uv sync --extra infra`。"
        ) from exc

    async with async_pool_cls(
        conninfo=settings.database_url,
        min_size=settings.pg_pool_min_size,
        max_size=settings.pg_pool_max_size,
        open=False,
        kwargs={"autocommit": True, "prepare_threshold": 0},
    ) as pool:
        saver = async_pg_saver_cls(pool)
        await saver.setup()
        yield saver
