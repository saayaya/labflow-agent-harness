"""集中配置管理与安全边界校验（基于 pydantic-settings）。"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def discover_workspace_dir() -> Path:
    """锚定工程根目录绝对路径，避免外部 MCP 宿主在不同 cwd 启动时相对路径失效。"""
    env_dir = os.environ.get("HARNESS_WORKSPACE_DIR", "").strip()
    if env_dir:
        return Path(env_dir).expanduser().resolve()

    here = Path(__file__).resolve()
    for parent in here.parents:
        if (parent / "pyproject.toml").is_file():
            return parent
    return Path.cwd().resolve()


BLOCKED_METADATA_HOSTS = frozenset(
    {
        "169.254.169.254",
        "169.254.170.2",
        "metadata.google.internal",
        "metadata",
    }
)


def validate_http_url(raw: str, field_name: str) -> str:
    cleaned = raw.strip().rstrip("/")
    if any(ch in cleaned for ch in ("\r", "\n", "\x00")):
        raise ValueError(f"{field_name} 不允许包含换行或控制字符")
    parsed = urlparse(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"{field_name} 必须为合法的 http:// 或 https:// 地址")
    if parsed.username or parsed.password:
        raise ValueError(f"{field_name} 严禁在 URL 中内嵌用户名或密码")
    host = (parsed.hostname or "").lower()
    if host in BLOCKED_METADATA_HOSTS:
        raise ValueError(f"{field_name} 拒绝访问云元数据保留地址")
    return cleaned


_validate_http_url = validate_http_url


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=discover_workspace_dir() / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    workspace_dir: Path = Field(default_factory=discover_workspace_dir)

    # 推理引擎配置
    llm_mode: Literal["demo", "openai"] = "demo"
    llm_base_url: str = "https://api.deepseek.com/v1"
    llm_api_key: SecretStr = SecretStr("")
    llm_model: str = "deepseek-chat"
    llm_timeout_seconds: float = Field(default=30.0, ge=3.0, le=180.0)

    # 作业 1 LabFlow Web 联调配置
    labflow_mode: Literal["sandbox", "live"] = "sandbox"
    labflow_base_url: str = "http://127.0.0.1:3000"
    labflow_email: str = "agent@shu.edu.cn"
    labflow_password: SecretStr = SecretStr("Agent123!")

    # Web 控制台与安全边界
    harness_host: str = "127.0.0.1"
    harness_port: int = Field(default=8000, ge=1, le=65535)
    allowed_origins: str = ""
    harness_api_key: SecretStr = SecretStr("")

    # 方法论硬护栏与运行上限
    max_react_steps: int = Field(default=8, ge=1, le=20)
    max_consecutive_errors: int = Field(default=3, ge=1, le=10)
    hitl_ttl_seconds: int = Field(default=300, ge=30, le=3600)
    max_concurrent_runs: int = Field(default=5, ge=1, le=32)
    run_timeout_seconds: float = Field(default=120.0, ge=10.0, le=600.0)
    observation_compress_chars: int = Field(default=2400, ge=400, le=20000)

    # 数据库路径覆盖（供测试隔离使用）
    db_path: Path | None = None

    @field_validator("llm_base_url")
    @classmethod
    def _check_llm_url(cls, v: str) -> str:
        return _validate_http_url(v, "LLM_BASE_URL")

    @field_validator("labflow_base_url")
    @classmethod
    def _check_labflow_url(cls, v: str) -> str:
        return _validate_http_url(v, "LABFLOW_BASE_URL")

    @property
    def data_dir(self) -> Path:
        return self.workspace_dir / "data"

    @property
    def resolved_db_path(self) -> Path:
        if self.db_path is not None:
            return self.db_path.expanduser().resolve()
        return self.data_dir / "harness.db"

    @property
    def skills_dir(self) -> Path:
        return self.workspace_dir / "skills"

    @property
    def knowledge_dir(self) -> Path:
        return self.workspace_dir / "knowledge_base"

    @property
    def memory_dir(self) -> Path:
        return self.workspace_dir / "memory"

    @property
    def cors_origin_list(self) -> list[str]:
        origins: list[str] = []
        for item in self.allowed_origins.split(","):
            cleaned = item.strip().rstrip("/")
            if cleaned and cleaned != "*":
                parsed = urlparse(cleaned)
                if parsed.scheme in ("http", "https") and parsed.netloc:
                    origins.append(f"{parsed.scheme}://{parsed.netloc}")
        return origins or [
            f"http://127.0.0.1:{self.harness_port}",
            f"http://localhost:{self.harness_port}",
        ]


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
