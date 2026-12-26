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

    # >=3 字中文长词走 FTS5 trigram BM25 命中，且高相关性文档严格排在低相关文档之前
    await wiki._upsert_index_row(
        slug="bm25-high-density",
        title="水合策略深度专题",
        source_type="wiki",
        tags=["wiki"],
        body="水合策略 水合策略 水合策略 渲染水合策略深度剖析",
        has_conflict=False,
        source_refs=[],
        updated_at="2026-12-26T12:00:00+08:00",
    )
    await wiki._upsert_index_row(
        slug="bm25-low-density",
        title="日常会议流水账",
        source_type="wiki",
        tags=["wiki"],
        body="本周常规汇报包含大量其他杂项记录，仅末尾顺带提过一次水合策略。" + ("无关内容" * 40),
        has_conflict=False,
        source_refs=[],
        updated_at="2026-12-26T12:00:00+08:00",
    )
    bm25_hits = await wiki.search("水合策略", top_k=5)
    slugs_ranked = [h.slug for h in bm25_hits]
    assert slugs_ranked.index("bm25-high-density") < slugs_ranked.index("bm25-low-density")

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

    # 未编译的 raw 笔记即便正文出现 CONFLICT 字样也不应误标 has_conflict
    raw_doc = await wiki.get_doc("legacy-mcp-note")
    assert raw_doc is not None and raw_doc.has_conflict is False

    # 编译产物正确标记 has_conflict=True 且重启同步后不丢冲突标记
    compiled_doc = await wiki.get_doc("mcp-version-audit")
    assert compiled_doc is not None and compiled_doc.has_conflict is True
    await wiki.sync_corpus(labflow_client=labflow)
    resynced = await wiki.get_doc("mcp-version-audit")
    assert resynced is not None and resynced.has_conflict is True
    assert len(resynced.source_refs) >= 2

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


@pytest.mark.asyncio
async def test_sandbox_overdue_limit_filters_before_truncation(test_settings: Settings) -> None:
    db = HarnessDatabase(test_settings.resolved_db_path)
    await db.initialize()
    labflow = SandboxLabFlowClient(db)
    await labflow.ensure_seeded()

    # 插入一条更早截止但已 DONE 的任务，验证 overdue=True & limit=1 仍正确返回已逾期未完成任务 #7
    early_done = await labflow.create_task(title="早期已完成任务", due_date="2025-01-01")
    await labflow.update_task_status(task_id=early_done.id, status="DONE")

    overdue_top1 = await labflow.list_tasks(overdue=True, limit=1)
    assert len(overdue_top1) == 1
    assert overdue_top1[0].id == 7
    assert overdue_top1[0].is_overdue is True
