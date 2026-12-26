"""LLM Wiki 编译、跨源事实冲突检测与 SQLite FTS5 trigram/LIKE 中文混合检索测试。"""

from __future__ import annotations

import pytest

from labflow_agent.clients.sandbox_labflow import SandboxLabFlowClient
from labflow_agent.config import Settings
from labflow_agent.db import HarnessDatabase
from labflow_agent.wiki.store import WikiStore, validate_safe_slug


@pytest.mark.asyncio
async def test_chinese_hybrid_search_short_and_long_terms(test_settings: Settings) -> None:
    db = HarnessDatabase(test_settings.resolved_db_path)
    await db.initialize()
    labflow = SandboxLabFlowClient(db)
    await labflow.ensure_seeded()
    wiki = WikiStore(test_settings.knowledge_dir, db)

    synced = await wiki.sync_corpus(labflow_client=labflow)
    assert synced >= 6

    # 1-2 字中文短词（如“安全”“渲染”）必须经转义 LIKE 召回，避免 trigram 3 字下限漏检
    short_hits = await wiki.search("安全", top_k=5)
    assert any(h.slug in {"prisma-sqlite-wal-tips", "agent-api-v1-contract"} for h in short_hits)

    short_render = await wiki.search("渲染", top_k=5)
    assert any(h.slug == "nextjs-rendering-strategies" for h in short_render)

    # >=3 字中文长词走 FTS5 trigram BM25 命中
    long_hits = await wiki.search("渲染策略", top_k=5)
    assert long_hits
    assert long_hits[0].slug == "nextjs-rendering-strategies"


@pytest.mark.asyncio
async def test_malicious_fts5_syntax_never_crashes(test_settings: Settings) -> None:
    db = HarnessDatabase(test_settings.resolved_db_path)
    await db.initialize()
    labflow = SandboxLabFlowClient(db)
    wiki = WikiStore(test_settings.knowledge_dir, db)
    await wiki.sync_corpus(labflow_client=labflow)

    # 含连字符、未闭合引号、布尔运算符与括号的恶意检索词绝不能触发 sqlite3.OperationalError
    for tricky in ['COMM-01 " OR NOT (', '"""NEAR/3"""', "100%_test\\slash", "MCP AND (NOT"]:
        hits = await wiki.search(tricky, top_k=5)
        assert isinstance(hits, list)


@pytest.mark.asyncio
async def test_compile_wiki_detects_cross_source_conflict_and_rebuilds_index(
    test_settings: Settings,
) -> None:
    db = HarnessDatabase(test_settings.resolved_db_path)
    await db.initialize()
    labflow = SandboxLabFlowClient(db)
    wiki = WikiStore(test_settings.knowledge_dir, db)
    await wiki.sync_corpus(labflow_client=labflow)

    result = await wiki.compile_wiki_page(
        topic_slug="mcp-version-audit",
        title="MCP SDK 版本升级与冲突审查",
        source_doc_slugs=["mcp-2x-migration-note", "legacy-mcp-note"],
        labflow_client=labflow,
    )
    assert result.topic_slug == "mcp-version-audit"
    assert len(result.conflicts) >= 1
    assert any(c.field == "MCP 版本" for c in result.conflicts)

    # 校验磁盘 Wiki 与自动重建的 index.md 均包含互链与冲突标记
    compiled_file = test_settings.knowledge_dir / "wiki" / "mcp-version-audit.md"
    assert compiled_file.is_file()
    content = compiled_file.read_text(encoding="utf-8")
    assert "CONFLICT" in content
    assert "2.3.0" in content and "1.9.4" in content

    index_md = wiki.read_index_markdown()
    assert "[[mcp-version-audit]]" in index_md

    # 重新编译同一 slug 不得在 FTS5 表产生重复行
    await wiki.compile_wiki_page(
        topic_slug="mcp-version-audit",
        title="MCP SDK 版本升级与冲突审查（二版）",
        source_doc_slugs=["mcp-2x-migration-note", "legacy-mcp-note"],
        labflow_client=labflow,
    )
    async with db.connect() as conn, conn.execute(
        "SELECT COUNT(*) AS c FROM wiki_fts WHERE slug = ?;",
        ("mcp-version-audit",),
    ) as cur:
        row = await cur.fetchone()
    assert row is not None and int(row["c"]) == 1


def test_slug_validation_blocks_path_traversal_and_windows_reserved_names() -> None:
    for bad in ("../secret", "a/b", "CON", "nul", "lpt1", "index", "ab", "UPPER_BAD!"):
        with pytest.raises(ValueError):
            validate_safe_slug(bad)
    assert validate_safe_slug("mcp-upgrade-guide") == "mcp-upgrade-guide"
