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

    # 持久化后端：第 1 期默认本地 sqlite，第 2/3 期装好 Docker 后改 postgres
    checkpoint_backend: Literal["sqlite", "postgres"] = Field(
        default="sqlite",
        alias="CHECKPOINT_BACKEND",
    )
    sqlite_db_path: Path = Field(default=Path("data/checkpoints.db"), alias="SQLITE_DB_PATH")
    session_db_path: Path = Field(default=Path("data/sessions.db"), alias="SESSION_DB_PATH")
    database_url: str = Field(
        default="postgresql://aiops:aiops@localhost:5432/aiops",
        alias="DATABASE_URL",
    )

    # Web 服务配置
    app_host: str = Field(default="127.0.0.1", alias="APP_HOST")
    app_port: int = Field(default=8000, ge=1, le=65535, alias="APP_PORT")
