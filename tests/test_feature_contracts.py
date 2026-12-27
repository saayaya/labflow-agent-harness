"""跨页读取、缓存撤权、工具回执与语言模型上下文预算回归。"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from labflow_agent.clients.base import BEIJING_TZ, LabFlowError, TaskItem
from labflow_agent.clients.live_labflow import LiveLabFlowClient
from labflow_agent.clients.sandbox_labflow import SandboxLabFlowClient
from labflow_agent.config import Settings
from labflow_agent.db import HarnessDatabase
from labflow_agent.harness.guardrails import compress_observation
from labflow_agent.harness.llm_client import DemoLLMClient
from labflow_agent.harness.manager import RunManager
from labflow_agent.harness.models import LLMMessage
from labflow_agent.harness.skill_loader import SkillLoader, estimate_tokens
from labflow_agent.tools.registry import (
    CompileWikiPageInput,
    CreateTaskInput,
    DeleteTaskInput,
    ListTasksInput,
    UpdateTaskStatusInput,
)
from labflow_agent.tools.task_summary import summarize_tasks
from labflow_agent.wiki.store import WikiStore


def _client(handler: Any) -> LiveLabFlowClient:
    return LiveLabFlowClient(
        base_url="https://web.invalid",
        email="course@example.invalid",
        password="demo",
        transport=httpx.MockTransport(handler),
    )


async def test_live_paging_version_guard_and_full_standup(test_settings: Settings) -> None:
    rows = [
        {
            "id": i,
            "title": f"主任务 {i}",
            "description": "长描述" * 150,
            "teamId": 2,
            "creatorId": 3,
            "priority": "HIGH",
            "status": "TODO",
            "updatedAt": "2026-12-26T02:21:18.023Z",
        }
        for i in range(1, 116)
    ]
    cursors: list[str | None] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/auth/login"):
            return httpx.Response(200, json={"ok": True, "data": {"token": "in-memory"}})
        if req.url.path.endswith("/docs"):
            return httpx.Response(200, json={"ok": True, "data": []})
        if req.url.path.endswith("/tasks/115"):
            if req.method == "DELETE":
                assert req.headers["X-Expected-Updated-At"] == rows[-1]["updatedAt"]
                return httpx.Response(
                    409, json={"ok": False, "error": {"code": "CONFLICT", "message": "stale"}}
                )
            return httpx.Response(200, json={"ok": True, "data": rows[-1]})
        assert req.url.path.endswith("/tasks")
        cursor = req.url.params.get("cursor")
        cursors.append(cursor)
        assert req.url.params["limit"] == "100"
        assert cursor in (None, "second")
        return httpx.Response(
            200,
            json={
                "ok": True,
                "data": rows[100:] if cursor else rows[:100],
                "meta": {"nextCursor": None if cursor else "second", "total": 115},
            },
        )

    client = _client(handler)
    test_settings.labflow_mode = "live"
    manager = RunManager(test_settings, labflow_override=client)
    await manager.startup()
    try:
        task = await client.get_task(115)
        assert task and task.id == 115 and not cursors
        with pytest.raises(LabFlowError) as error:
            await client.delete_task(task.id, expected_updated_at=task.updated_at)
        assert error.value.status_code == 409
        run = await manager.start_run("生成课题组周报")
        await manager.wait_all()
        detail = await manager.engine.get_run_detail(run.id)
        assert detail and detail.status == "COMPLETED"
        assert detail.final_answer and "115" in detail.final_answer
        assert "live" in detail.final_answer and "sandbox" not in detail.final_answer
        assert cursors == [None, "second"]
    finally:
        await manager.shutdown()


async def test_declared_incomplete_page_fails_closed() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/auth/login"):
            return httpx.Response(200, json={"ok": True, "data": {"token": "in-memory"}})
        return httpx.Response(
            200,
            json={
                "ok": True,
                "data": [],
                "meta": {"total": 1, "hasMore": True},
            },
        )

    client = _client(handler)
    try:
        with pytest.raises(LabFlowError, match="分页响应不完整"):
            await client.list_docs(limit=None)
    finally:
        await client.close()


async def test_sandbox_late_task_and_changed_version(test_settings: Settings) -> None:
    db = HarnessDatabase(test_settings.resolved_db_path)
    await db.initialize()
    client = SandboxLabFlowClient(db)
    await client.ensure_seeded()
    async with db.write_tx() as conn:
        await conn.executemany(
            """INSERT INTO sandbox_tasks
                (title, description, status, priority, due_date, team_id, creator_id, creator_name,
                 created_at, updated_at)
                VALUES (?, '', 'TODO', 'LOW', '2026-01-01T06:00:00Z', 2, 3, 'Demo',
                        '2025-01-01T09:00:00Z', '2025-01-01T09:00:00Z')""",
            [(str(i),) for i in range(105)],
        )
    created = await client.create_task(title="无日期任务")
    assert created.assignee_id is None and created.assignee_name is None
    assert await client.get_task(created.id) == created
    assert created not in await client.list_tasks(limit=100)
    assert created in await client.list_tasks(limit=None)
    before, after = await client.update_task_status(task_id=created.id, status="DONE")
    assert before == created and before.updated_at != after.updated_at
    with pytest.raises(LabFlowError) as conflict:
        await client.delete_task(created.id, expected_updated_at=created.updated_at)
    assert conflict.value.status_code == 409 and await client.get_task(created.id) == after


@pytest.mark.parametrize("event", ["private", "delete", "offline", "principal", "version"])
async def test_wiki_revalidates_remote_and_derived_rows(
    test_settings: Settings, event: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = HarnessDatabase(test_settings.resolved_db_path)
    await db.initialize()
    client = SandboxLabFlowClient(db)
    await client.ensure_seeded()
    async with db.write_tx() as conn:
        # 远程合法标识在 Windows 不能用作文件名。
        await conn.execute(
            "UPDATE sandbox_docs SET slug='con', content_md='撤权防护标记' WHERE id=1"
        )
    store = WikiStore(test_settings.knowledge_dir, db)
    await store.sync_corpus(client)
    args = CompileWikiPageInput(
        topic_slug="restricted-article", title="派生文本", source_doc_slugs=["con"]
    )
    result = await store.compile_wiki_page(**args.model_dump(), labflow_client=client)
    assert result.wiki_path == "sqlite:wiki_docs/restricted-article"
    assert not (test_settings.knowledge_dir / "wiki/restricted-article.md").exists()
    assert len(await store.search("撤权防护标记")) == 2
    assert "restricted-article" in store.read_index_markdown()
    if event == "offline":

        async def offline(*args: Any, **kwargs: Any) -> None:
            raise LabFlowError(503, "offline", "offline")

        monkeypatch.setattr(client, "list_docs", offline)
        monkeypatch.setattr(client, "get_doc", offline)
    elif event == "principal":
        monkeypatch.setattr(client, "authority", lambda: "changed-account")
    else:
        async with db.write_tx() as conn:
            await conn.execute(
                {
                    "private": "UPDATE sandbox_docs SET is_public=0 WHERE id=1",
                    "delete": "DELETE FROM sandbox_docs WHERE id=1",
                    "version": "UPDATE sandbox_docs SET updated_at='2027-01-01T00:00Z' WHERE id=1",
                }[event]
            )
    assert not await store.search("撤权防护标记")
    assert not await store.get_doc("con")
    assert not await store.get_doc("restricted-article")
    await store.list_all_docs()
    assert "restricted-article" not in store.read_index_markdown()
    if event in {"delete", "private", "offline"}:
        with pytest.raises(LabFlowError):
            await store.compile_wiki_page(**args.model_dump(), labflow_client=client)
    if event == "offline":
        monkeypatch.undo()
        assert await store.get_doc("con")
    else:
        async with (
            db.connect() as conn,
            conn.execute("SELECT count(*) FROM wiki_fts WHERE body LIKE '%撤权防护标记%'") as cur,
        ):
            assert (await cur.fetchone())[0] == 0
    if event in {"delete", "private"}:
        await store.sync_corpus(client)
        assert not await store.search("撤权防护标记")


def test_tasks_summary_uses_all_rows_and_beijing_boundaries() -> None:
    now = datetime(2026, 12, 26, 8, tzinfo=BEIJING_TZ)
    dates = [
        "2026-12-25T23:59:59Z",
        "2026-12-26T00:00:00Z",
        (now + timedelta(hours=48)).isoformat(),
        "2026-12-28T00:00:01Z",
        None,
        None,
    ]
    tasks = [
        TaskItem(
            id=i,
            title="任务" * 60,
            status="DONE" if i == 6 else "TODO",
            priority="HIGH",
            team_id=2,
            creator_id=3,
            due_date=date,
        )
        for i, date in enumerate(dates, start=1)
    ]
    summary = summarize_tasks(tasks, now=now)
    assert summary["counts"] == {"overdue": 1, "due_soon": 2, "later": 1, "undated": 1, "done": 1}
    assert "2026-12-26 08:00" in summary["examples"]["due_soon"][0]
    raw = json.dumps(
        {"summary": summary, "count": 6, "total": 6, "mode": "live", "tasks": ["a" * 2700]},
        ensure_ascii=False,
    )
    for budget in (400, 2400):
        packed = json.loads(compress_observation(raw, budget))
        assert packed["summary"]["counts"] == summary["counts"]
        assert packed["truncated"] is True and packed["mode"] == "live"


async def test_demo_writes_need_target_and_valid_receipt() -> None:
    demo = DemoLLMClient()
    for text in ("推进任务为完成", "删除任务", "创建一个任务", "将 #7 和 #8 都标记为完成"):
        result = await demo.chat([LLMMessage(role="user", content=text)], [])
        assert not result.tool_calls
    new = await demo.chat([LLMMessage(role="user", content="新建任务「复验摘要」")], [])
    assert new.tool_calls[0].arguments["due_date"] is None
    for text, tool in [
        ("将任务 #9999 标记为完成", "update_task_status"),
        ("创建任务「课题组会议」", "create_task"),
    ]:
        for receipt in ('{"ok":false,"error":"denied"}', "truncated", "{}"):
            result = await demo.chat(
                [
                    LLMMessage(role="user", content=text),
                    LLMMessage(role="tool", name=tool, content=receipt),
                ],
                [],
            )
            assert "成功" not in result.content and "已更新" not in result.content
            assert "None" not in result.content and not result.tool_calls


def test_strict_task_ids_non_bmp_and_distinct_slug_spaces() -> None:
    for invalid in (True, 1.0, "1", 0, 2**31):
        with pytest.raises(ValidationError):
            UpdateTaskStatusInput(task_id=invalid, status="DONE")
        with pytest.raises(ValidationError):
            DeleteTaskInput(task_id=invalid)
    assert CreateTaskInput(title="😺" * 60).title
    with pytest.raises(ValidationError):
        CreateTaskInput(title="😺" * 61)
    for slug in ("con", "nul", "index"):
        assert CompileWikiPageInput(
            title="合法来源", topic_slug="wiki-compiled", source_doc_slugs=[slug]
        ).source_doc_slugs == [slug]
        with pytest.raises(ValidationError):
            CompileWikiPageInput(title="非法本地", topic_slug=slug)


def test_actual_serialized_skills_baselines(test_settings: Settings) -> None:
    loader = SkillLoader(test_settings.skills_dir)
    prompt, l1, full = loader.format_l1_prompt_block()
    assert l1 == estimate_tokens(prompt)
    lines = ["<available_skills>"]
    for item in loader.list_l1_catalog():
        lines.append(loader.load_skill(item.name).content)
        lines.extend(loader.load_skill(item.name, ref).content for ref in item.references)
    lines.append("</available_skills>")
    assert full == estimate_tokens("\n".join(lines))
    ref = test_settings.skills_dir / "weekly-standup/references/undeclared.md"
    ref.write_text("private", encoding="utf-8")
    with pytest.raises(ValueError, match="未在技能"):
        loader.load_skill("weekly-standup", "undeclared.md")


def test_skill_symlink_rejected_or_report_platform_skip(test_settings: Settings) -> None:
    root = test_settings.skills_dir
    link = root / "weekly-standup/references/template.md"
    link.unlink()
    try:
        link.symlink_to(test_settings.workspace_dir / "AGENTS.md")
    except OSError as exc:
        pytest.skip(f"此主机禁止创建符号链接：{exc}")
    with pytest.raises(ValueError):
        SkillLoader(root).load_skill("weekly-standup", "template.md")


async def test_utf16_contract_across_tools_and_clients(test_settings: Settings) -> None:
    """单个非 BMP 字符占两个 JS 代码单元。超过边界时禁止截断后悄悄查询。"""
    emoji = "😀"
    query = emoji * 50
    tag = emoji * 12
    padded = "\ufeff \t" + emoji + " \u3000"
    description = emoji * 1000
    assert CreateTaskInput(title=padded).title == emoji
    assert CreateTaskInput(title="AB", description=f" {description} ").description == description
    assert ListTasksInput(q=f" {query} ").q == query
    with pytest.raises(ValidationError):
        ListTasksInput(q=query + "A")
    with pytest.raises(ValidationError):
        CreateTaskInput(title=" 林 ")
    with pytest.raises(ValidationError):
        CreateTaskInput(title=emoji, description=description + "A")

    seen = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/auth/login"):
            return httpx.Response(200, json={"ok": True, "data": {"token": "offline"}})
        seen.append(req.url.path)
        if req.method == "POST":
            body = json.loads(req.content)
            assert body["title"] == emoji and body["description"] == description
            return httpx.Response(
                201,
                json={
                    "ok": True,
                    "data": {**body, "id": 99, "teamId": 2, "creatorId": 3},
                },
            )
        assert req.url.params["q"] == query
        if req.url.path.endswith("/docs"):
            assert req.url.params["tag"] == tag
        return httpx.Response(200, json={"ok": True, "data": []})

    db = HarnessDatabase(test_settings.resolved_db_path)
    await db.initialize()
    for client in (_client(handler), SandboxLabFlowClient(db)):
        try:
            task = await client.create_task(title=padded, description=f" {description} ")
            assert task.title == emoji
            await client.list_teams(q=f" {query} ")
            await client.list_tasks(q=f" {query} ")
            await client.list_docs(q=f" {query} ", tag=f"{tag} ")
            with pytest.raises(ValueError):
                await client.create_task(title="x")
            with pytest.raises(ValueError):
                await client.create_task(title=emoji * 61)
            with pytest.raises(ValueError):
                await client.create_task(title=emoji, description=description + emoji)
            with pytest.raises(ValueError):
                await client.list_teams(q=query + "x")
            with pytest.raises(ValueError):
                await client.list_tasks(q=query + emoji)
            with pytest.raises(ValueError):
                await client.list_docs(q=query + "x")
            with pytest.raises(ValueError):
                await client.list_docs(tag=tag + emoji)
        finally:
            await client.close()
    assert len(seen) == 4


@pytest.mark.parametrize(
    "text",
    [
        "任务 #5 现在是进行中，改为待办还是完成？",
        "将任务 1、2 标记为完成",
        "任务 #5 改为待办或已完成",
        "创建任务「A计划」和「B计划」",
        "新建任务「复核」截止 2030-02-30",
        "创建任务「检查」截止 2030-12-31 上午 9 点",
        "新建任务「开会」截止 2030-12-31T09:00:00+08:90",
        "新建任务「开会」截止 2030-12-31T09:00:00-24:00",
        "创建任务「检查」明天下午三点",
        "创建任务「样例」截止 2030-12-31T23:10:00.5Zbad",
        "怎样新建任务「不要执行」？",
        "将任务 #5 标记为完成并删除任务 #7",
    ],
)
async def test_ambiguous_writes_do_not_dispatch(text: str) -> None:
    result = await DemoLLMClient().chat([LLMMessage(role="user", content=text)], [])
    assert not result.tool_calls


@pytest.mark.parametrize("stamp", ["2030-12-31T19:30:56.789Z", "2030-12-31T14:33:44.123+08:00"])
async def test_creation_preserves_timestamp_and_literal_title(stamp: str) -> None:
    result = await DemoLLMClient().chat(
        [LLMMessage(role="user", content=f"新建任务「整理 Wiki」截止 {stamp}")], []
    )
    assert result.tool_calls[0].name == "create_task"
    assert result.tool_calls[0].arguments["title"] == "整理 Wiki"
    assert result.tool_calls[0].arguments["due_date"] == stamp


@pytest.mark.parametrize("operation", ["updated", "created"])
def test_long_write_receipts_preserve_result(operation: str) -> None:
    task = {
        "id": 123,
        "title": "测" * 120,
        "description": "长" * 2000,
        "creator_name": "发" * 40,
        "assignee_name": "责" * 40,
        "team_code": "DEMO",
        "created_at": "2030-12-31T10:30:00Z",
        "priority": "HIGH",
        "status": "DONE",
        "due_date": "2030-12-31T18:30:56.789Z",
    }
    raw = json.dumps(
        {"ok": True, operation: True, "previous_status": "TODO", "task": task}, ensure_ascii=False
    )
    for budget in (400, 2400):
        packed = compress_observation(raw, budget)
        assert len(packed) <= budget
        value = json.loads(packed)
        assert value["ok"] and value[operation] and value["previous_status"] == "TODO"
        assert all(
            task[k] == value["task"][k] for k in ("id", "title", "status", "priority", "due_date")
        )


async def test_wiki_local_document_precedes_remote_name(test_settings: Settings) -> None:
    db = HarnessDatabase(test_settings.resolved_db_path)
    await db.initialize()
    client = SandboxLabFlowClient(db)
    await client.ensure_seeded()
    local = test_settings.knowledge_dir / "wiki" / "nextjs-rendering-strategies.md"
    local.write_text("# 本地同名页\n\nlocal-mark", encoding="utf-8")
    store = WikiStore(test_settings.knowledge_dir, db)
    await store.sync_corpus(labflow_client=client)
    assert "local-mark" in (await store.get_doc(local.stem)).body
    with pytest.raises(ValueError, match="本地 Wiki"):
        await store.compile_wiki_page(
            topic_slug=local.stem,
            title="远程编译",
            source_doc_slugs=["agent-api-v1-contract"],
            labflow_client=client,
        )
    assert "local-mark" in local.read_text(encoding="utf-8")
