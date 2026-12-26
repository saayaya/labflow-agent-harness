"""上下文工程（XML 结构化提示、记忆装载）、Skills L1/L2/L3 渐进披露与 OpenAI 兼容客户端测试。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from labflow_agent.config import Settings
from labflow_agent.harness.context import ContextBuilder
from labflow_agent.harness.guardrails import check_no_symlink_components
from labflow_agent.harness.llm_client import LLMError, OpenAICompatibleLLMClient
from labflow_agent.harness.models import LLMMessage
from labflow_agent.harness.skill_loader import SkillLoader


def test_skills_three_tier_progressive_disclosure_and_token_savings(
    test_settings: Settings,
) -> None:
    loader = SkillLoader(test_settings.skills_dir)
    catalog = loader.list_l1_catalog()
    names = {c.name for c in catalog}
    assert {"weekly-standup", "wiki-compiler", "safe-ops-guard"}.issubset(names)

    block, l1_tokens, full_tokens = loader.format_l1_prompt_block()
    assert "<available_skills>" in block
    assert l1_tokens > 0
    assert full_tokens > l1_tokens * 2  # L1 摘要目录显著节省 Token

    l2 = loader.load_skill("weekly-standup")
    assert l2.level == "L2"
    assert "template.md" in l2.available_references
    assert l2.tokens > 0

    l3 = loader.load_skill("weekly-standup", reference_file="template.md")
    assert l3.level == "L3"
    assert l3.reference_file == "template.md"
    assert "周报" in l3.content


def test_skills_loader_blocks_path_traversal_and_reserved_names(
    test_settings: Settings,
) -> None:
    loader = SkillLoader(test_settings.skills_dir)
    for bad_skill in ("../memory", "con", "nul", "a/b", "nonexistent-skill"):
        with pytest.raises((ValueError, FileNotFoundError)):
            loader.load_skill(bad_skill)

    for bad_ref in (
        "../SKILL.md",
        "../../AGENTS.md",
        "sub/file.md",
        "missing.md",
        "CON.md",
        "nul.md",
        "AUX.md",
        "COM1.md",
    ):
        with pytest.raises((ValueError, FileNotFoundError)):
            loader.load_skill("weekly-standup", reference_file=bad_ref)


def test_context_builder_xml_and_nonce_security_instruction(test_settings: Settings) -> None:
    loader = SkillLoader(test_settings.skills_dir)
    ctx = ContextBuilder(
        workspace_dir=test_settings.workspace_dir,
        memory_dir=test_settings.memory_dir,
        skill_loader=loader,
    )
    prompt, metrics = ctx.build_system_prompt("a1b2c3")
    for tag in (
        "<role>",
        "<scope>",
        "<rules>",
        "<security>",
        "<user_memory>",
        "<available_skills>",
    ):
        assert tag in prompt
    assert "<untrusted_data_a1b2c3" in prompt
    assert metrics["skills_saved_tokens"] > 0

    bar = ctx.build_status_bar(
        step=2,
        max_steps=8,
        consecutive_errors=0,
        max_consecutive_errors=3,
        loaded_skills=["weekly-standup(L2)"],
        pending_todo="汇总逾期任务",
    )
    xml = bar.render_xml()
    assert "step: 2/8" in xml
    assert "remaining_tool_budget: 6" in xml
    assert "weekly-standup(L2)" in xml


@pytest.mark.asyncio
async def test_openai_compatible_client_enforces_single_tool_and_parses_calls() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["auth"] = request.headers.get("Authorization")
        captured["body"] = json.loads(request.content.decode("utf-8"))
        return httpx.Response(
            200,
            json={
                "model": "deepseek-chat",
                "choices": [
                    {
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "content": "先查任务列表",
                            "tool_calls": [
                                {
                                    "id": "call_1",
                                    "type": "function",
                                    "function": {
                                        "name": "list_tasks",
                                        "arguments": '{"limit": 10}',
                                    },
                                },
                                {
                                    "id": "call_2",
                                    "type": "function",
                                    "function": {
                                        "name": "delete_task",
                                        "arguments": '{"task_id": 7}',
                                    },
                                },
                            ],
                        },
                    }
                ],
            },
        )

    client = OpenAICompatibleLLMClient(
        base_url="https://api.example.com/v1",
        api_key="sk-test-secret",
        model="deepseek-chat",
        transport=httpx.MockTransport(handler),
    )
    try:
        res = await client.chat(
            [LLMMessage(role="user", content="列出任务")],
            [{"type": "function", "function": {"name": "list_tasks", "parameters": {}}}],
        )
    finally:
        await client.close()

    assert captured["auth"] == "Bearer sk-test-secret"
    assert captured["body"]["parallel_tool_calls"] is False
    # 即使上游返回 2 个并发调用，客户端也强制只取首个保证检查点强一致
    assert len(res.tool_calls) == 1
    assert res.tool_calls[0].name == "list_tasks"
    assert res.tool_calls[0].arguments == {"limit": 10}


@pytest.mark.asyncio
async def test_openai_client_error_handling_and_symlink_guard(
    test_settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    def error_500(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="internal failure")

    c500 = OpenAICompatibleLLMClient(
        base_url="https://api.example.com/v1",
        api_key="sk-secret",
        model="deepseek-chat",
        transport=httpx.MockTransport(error_500),
    )
    try:
        with pytest.raises(LLMError):
            await c500.chat([LLMMessage(role="user", content="hi")], [])
    finally:
        await c500.close()

    def bad_json_args(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "content": "",
                            "tool_calls": [
                                {
                                    "id": "call_bad",
                                    "type": "function",
                                    "function": {"name": "list_tasks", "arguments": "{bad json"},
                                }
                            ],
                        },
                    }
                ]
            },
        )

    c_bad = OpenAICompatibleLLMClient(
        base_url="https://api.example.com/v1",
        api_key="sk-secret",
        model="deepseek-chat",
        transport=httpx.MockTransport(bad_json_args),
    )
    try:
        with pytest.raises(LLMError):
            await c_bad.chat([LLMMessage(role="user", content="hi")], [])
    finally:
        await c_bad.close()

    # 校验常规路径合法，且验证 Fail-Closed 拦截符号链接与 Windows NTFS 目录联接点（Junction）
    ws = test_settings.workspace_dir
    check_no_symlink_components(ws / "memory" / "USER.md", ws)

    # 通过 monkeypatch 模拟 Windows NTFS Junction，确保在任意平台与权限下均可靠回归验证
    monkeypatch.setattr(Path, "is_junction", lambda self: self.name == "references", raising=False)
    loader = SkillLoader(ws / "skills")
    with pytest.raises(ValueError, match="联接点|符号链接"):
        loader.load_skill("weekly-standup", reference_file="template.md")

    secret_env = ws / ".env"
    secret_env.write_text("LLM_API_KEY=sk-never-leak\n", encoding="utf-8")
    link_path = ws / "memory" / "leak_link.md"
    try:
        link_path.symlink_to(secret_env)
    except OSError:
        return
    with pytest.raises(ValueError, match="符号链接"):
        check_no_symlink_components(link_path, ws)
