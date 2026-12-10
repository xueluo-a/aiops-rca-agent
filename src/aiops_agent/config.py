from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppSettings(BaseSettings):
    """强类型应用配置（等价于 Spring Boot 读取 application.yml 的 @ConfigurationProperties）。"""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # 大模型配置
    llm_api_key: SecretStr = Field(default=SecretStr(""), alias="LLM_API_KEY")
    llm_base_url: str = Field(
        default="https://dashscope.aliyuncs.com/compatible-mode/v1",
        alias="LLM_BASE_URL",
    )
    llm_model: str = Field(default="deepseek-v4.1-flash", alias="LLM_MODEL")
    llm_timeout_seconds: float = Field(default=60.0, gt=0.0, alias="LLM_TIMEOUT_SECONDS")
    use_mock_llm: bool = Field(default=False, alias="USE_MOCK_LLM")

    # 持久化与协调后端：第 1 期默认本地 sqlite/memory，第 2 期接 PG + Redis
    checkpoint_backend: Literal["sqlite", "postgres"] = Field(
        default="sqlite",
        alias="CHECKPOINT_BACKEND",
    )
    session_backend: Literal["sqlite", "postgres"] = Field(
        default="sqlite",
        alias="SESSION_BACKEND",
    )
    lock_backend: Literal["memory", "redis"] = Field(
        default="memory",
        alias="LOCK_BACKEND",
    )
    stream_backend: Literal["memory", "redis"] = Field(
        default="memory",
        alias="STREAM_BACKEND",
    )
    sqlite_db_path: Path = Field(default=Path("data/checkpoints.db"), alias="SQLITE_DB_PATH")
    session_db_path: Path = Field(default=Path("data/sessions.db"), alias="SESSION_DB_PATH")
    database_url: str = Field(
        default="postgresql://aiops:aiops@localhost:5432/aiops",
        alias="DATABASE_URL",
    )
    redis_url: str = Field(default="redis://localhost:6379/0", alias="REDIS_URL")
    lock_ttl_seconds: int = Field(default=120, ge=10, le=3600, alias="LOCK_TTL_SECONDS")
    stream_ttl_seconds: int = Field(default=3600, ge=60, le=86400, alias="STREAM_TTL_SECONDS")
    stream_max_len: int = Field(default=1000, ge=50, le=10000, alias="STREAM_MAX_LEN")
    stream_block_ms: int = Field(default=15000, ge=100, le=60000, alias="STREAM_BLOCK_MS")
    pg_pool_min_size: int = Field(default=1, ge=1, le=20, alias="PG_POOL_MIN_SIZE")
    pg_pool_max_size: int = Field(default=10, ge=1, le=50, alias="PG_POOL_MAX_SIZE")

    # 上下文管理与日志预算配置
    max_input_log_chars: int = Field(
        default=30_000, ge=1_000, le=200_000, alias="MAX_INPUT_LOG_CHARS"
    )
    llm_log_budget_chars: int = Field(
        default=8_000, ge=500, le=50_000, alias="LLM_LOG_BUDGET_CHARS"
    )
    log_error_context_lines: int = Field(
        default=2, ge=0, le=10, alias="LOG_ERROR_CONTEXT_LINES"
    )
    max_history_rounds: int = Field(
        default=3, ge=0, le=10, alias="MAX_HISTORY_ROUNDS"
    )

    # Code MCP 代码核验配置（第 2B 期：跨进程挂载 mini-research-agent MCP Server）
    code_mcp_enabled: bool = Field(default=False, alias="CODE_MCP_ENABLED")
    code_mcp_server_dir: Path = Field(
        default=Path("../mini-research-agent"),
        alias="CODE_MCP_SERVER_DIR",
    )
    code_mcp_workspace: Path = Field(
        default=Path("samples/demo_order_repo"),
        alias="CODE_MCP_WORKSPACE",
    )
    code_mcp_timeout_seconds: float = Field(
        default=15.0,
        gt=0.0,
        le=120.0,
        alias="CODE_MCP_TIMEOUT_SECONDS",
    )
    code_mcp_max_calls: int = Field(
        default=4,
        ge=1,
        le=10,
        alias="CODE_MCP_MAX_CALLS",
    )

    # Agentic RAG 与长期故障经验记忆配置（第 3A 期）
    rag_enabled: bool = Field(default=True, alias="RAG_ENABLED")
    rag_runbooks_dir: Path = Field(default=Path("samples/runbooks"), alias="RAG_RUNBOOKS_DIR")
    rag_top_k: int = Field(default=3, ge=1, le=10, alias="RAG_TOP_K")
    rag_rewrite_threshold: float = Field(
        default=0.35,
        ge=0.0,
        le=1.0,
        alias="RAG_REWRITE_THRESHOLD",
    )
    rag_embedding_provider: Literal["local", "openai"] = Field(
        default="local",
        alias="RAG_EMBEDDING_PROVIDER",
    )
    rag_embedding_model: str = Field(
        default="text-embedding-v3",
        alias="RAG_EMBEDDING_MODEL",
    )
    memory_backend: Literal["sqlite", "postgres"] = Field(
        default="sqlite",
        alias="MEMORY_BACKEND",
    )
    memory_db_path: Path = Field(default=Path("data/memories.db"), alias="MEMORY_DB_PATH")

    # 日志分析安全沙箱配置（第 3B 期：对超大日志在受控子进程 / 无网 Docker 中跑 Python 精确统计）
    log_sandbox_backend: Literal["disabled", "local", "docker"] = Field(
        default="local",
        alias="LOG_SANDBOX_BACKEND",
    )
    log_sandbox_timeout_seconds: float = Field(
        default=5.0,
        gt=0.0,
        le=60.0,
        alias="LOG_SANDBOX_TIMEOUT_SECONDS",
    )
    log_sandbox_max_output_chars: int = Field(
        default=4_000,
        ge=500,
        le=20_000,
        alias="LOG_SANDBOX_MAX_OUTPUT_CHARS",
    )
    log_sandbox_docker_image: str = Field(
        default="python:3.12-alpine",
        alias="LOG_SANDBOX_DOCKER_IMAGE",
    )
    log_sandbox_memory_mb: int = Field(
        default=256,
        ge=64,
        le=2048,
        alias="LOG_SANDBOX_MEMORY_MB",
    )
    log_sandbox_cpus: float = Field(
        default=0.5,
        gt=0.0,
        le=4.0,
        alias="LOG_SANDBOX_CPUS",
    )
    log_sandbox_pids_limit: int = Field(
        default=64,
        ge=16,
        le=512,
        alias="LOG_SANDBOX_PIDS_LIMIT",
    )

    # Web 服务配置
    app_host: str = Field(default="127.0.0.1", alias="APP_HOST")
    app_port: int = Field(default=8000, ge=1, le=65535, alias="APP_PORT")
