from __future__ import annotations

import importlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from aiops_agent.config import AppSettings


@asynccontextmanager
async def open_checkpointer(
    settings: AppSettings,
) -> AsyncIterator[BaseCheckpointSaver[Any]]:
    """根据配置打开 LangGraph Checkpointer（状态存盘器）。

    第 1 期默认用本地 SQLite 文件（零安装门槛，服务重启后断点依然在）；
    第 2/3 期装好 Docker 并安装 postgres 可选依赖后，改一行 .env 即可无缝切到 PostgreSQL。
    """
    if settings.checkpoint_backend == "sqlite":
        settings.sqlite_db_path.parent.mkdir(parents=True, exist_ok=True)
        async with AsyncSqliteSaver.from_conn_string(str(settings.sqlite_db_path)) as saver:
            yield saver
        return

    try:
        pg_module = importlib.import_module("langgraph.checkpoint.postgres.aio")
        async_pg_saver_cls = pg_module.AsyncPostgresSaver
    except ImportError as exc:
        raise RuntimeError(
            "当前选择了 postgres 后端，但尚未安装 PostgreSQL 依赖。"
            "请先安装 Docker Desktop 并执行 `docker compose up -d`，"
            "然后运行 `uv sync --extra postgres`。"
        ) from exc

    async with async_pg_saver_cls.from_conn_string(settings.database_url) as saver:
        await saver.setup()
        yield saver
