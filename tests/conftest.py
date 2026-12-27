"""Pytest 共享夹具：隔离临时工作区与 SQLite 数据库，绝不污染仓库源码目录。"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from labflow_agent.config import Settings, discover_workspace_dir


@pytest.fixture()
def isolated_workspace(tmp_path: Path) -> Path:
    repo_root = discover_workspace_dir()
    for folder in ("skills", "knowledge_base", "memory"):
        src = repo_root / folder
        if src.is_dir():
            shutil.copytree(src, tmp_path / folder)
    for fname in ("AGENTS.md",):
        src_file = repo_root / fname
        if src_file.is_file():
            shutil.copy2(src_file, tmp_path / fname)
    return tmp_path


@pytest.fixture()
def test_settings(isolated_workspace: Path) -> Settings:
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        harness_api_key="",
        harness_operator_key="",
        allowed_origins="",
        llm_api_key="",
        llm_base_url="https://api.deepseek.com/v1",
        workspace_dir=isolated_workspace,
        db_path=isolated_workspace / "data" / "test_harness.db",
        llm_mode="demo",
        labflow_mode="sandbox",
        hitl_ttl_seconds=300,
    )
