"""真实 Windows 子进程 MCP 2.3.0 stdio 协议端到端集成测试（含中文载荷与带外 HITL）。"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

from labflow_agent.config import Settings
from labflow_agent.harness.manager import RunManager


@pytest.mark.asyncio
async def test_mcp_stdio_protocol_and_out_of_band_hitl(isolated_workspace: Path) -> None:
    db_path = isolated_workspace / "data" / "mcp_stdio_test.db"
    env = {
        **os.environ,
        "PYTHONUTF8": "1",
        "HARNESS_WORKSPACE_DIR": str(isolated_workspace),
        "DB_PATH": str(db_path),
        "LABFLOW_MODE": "sandbox",
    }
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "labflow_agent.mcp_server"],
        env=env,
    )

    async with (
        stdio_client(params) as (read_stream, write_stream),
        ClientSession(read_stream, write_stream) as session,
    ):
        init_res = await session.initialize()
        assert init_res.server_info.name == "LabFlow Agent MCP"

        # 1) 验证 7 个工具及 ToolAnnotations 全部就绪
        tools_res = await session.list_tools()
        tool_map = {t.name: t for t in tools_res.tools}
        expected_tools = {
            "list_tasks",
            "create_task",
            "update_task_status",
            "delete_task",
            "search_knowledge",
            "compile_wiki_page",
            "load_skill",
        }
        assert expected_tools == set(tool_map)
        delete_meta = tool_map["delete_task"]
        assert delete_meta.annotations is not None
        assert delete_meta.annotations.destructive_hint is True
        assert delete_meta.annotations.read_only_hint is False

        # 2) 验证 3 个 Resources 及 overdue 48h 逻辑（必须同时含已逾期 #7 与 36h 后到期 #5）
        res_list = await session.list_resources()
        uris = {str(r.uri) for r in res_list.resources}
        assert {"labflow://teams", "labflow://tasks/overdue", "labflow://wiki/index"}.issubset(uris)

        overdue_read = await session.read_resource("labflow://tasks/overdue")
        overdue_payload = json.loads(overdue_read.contents[0].text)  # type: ignore[union-attr]
        assert overdue_payload["overdue_count"] >= 1
        assert overdue_payload["due_within_48h_count"] >= 1
        task_ids = {t["id"] for t in overdue_payload["tasks"]}
        assert 7 in task_ids and 5 in task_ids

        # 3) 验证 2 个 Prompts
        prompts_res = await session.list_prompts()
        prompt_names = {p.name for p in prompts_res.prompts}
        assert {"weekly_standup_prompt", "wiki_compile_prompt"}.issubset(prompt_names)

        assert len(uris) == 3 and len(prompt_names) == 2
        for name in prompt_names:
            assert (await session.get_prompt(name, arguments={})).messages
        directory = await session.read_resource("labflow://teams")
        assert json.loads(directory.contents[0].text)["teams"]
        index = await session.read_resource("labflow://wiki/index")
        assert "mcp-2x-migration-note" in index.contents[0].text

        async def invoke(name, args):
            result = await session.call_tool(name, args)
            assert not result.is_error
            return json.loads(result.content[0].text)

        assert (await invoke("list_tasks", {"limit": 1}))["total"] >= 3
        assert (await invoke("load_skill", {"skill_name": "weekly-standup"}))["level"] == "L2"
        created = await invoke("create_task", {"title": "中文工具回执验证"})
        assert created["created"]
        updated = await invoke(
            "update_task_status", {"task_id": created["task"]["id"], "status": "DONE"}
        )
        assert updated["task"]["status"] == "DONE"
        page = await invoke(
            "compile_wiki_page",
            {
                "topic_slug": "stdio-roundtrip",
                "title": "中文版本冲突测试",
                "source_doc_slugs": ["mcp-2x-migration-note", "legacy-mcp-note"],
            },
        )
        assert page["topic_slug"] == "stdio-roundtrip" and page["conflicts"]

        # 4) 验证中文 UTF-8 载荷检索工具
        search_res = await session.call_tool("search_knowledge", {"query": "渲染策略", "top_k": 3})
        search_payload = json.loads(search_res.content[0].text)  # type: ignore[union-attr]
        assert search_payload["count"] >= 1
        assert search_payload["hits"][0]["slug"] == "nextjs-rendering-strategies"

        # 目标不可见时不发放审批单。
        hidden = await session.call_tool("delete_task", {"task_id": 1})
        unavailable = json.loads(hidden.content[0].text)  # type: ignore[union-attr]
        assert unavailable["code"] == "APPROVAL_TARGET_UNAVAILABLE"
        assert "approval_id" not in unavailable

        # 5) 验证高危 delete_task 两阶段带外 HITL：
        #    Phase 1 绝不回显 confirm_token，只返回 approval_id 与预览
        p1 = await session.call_tool(
            "delete_task",
            {"task_id": 7, "reason": "清理已逾期废弃测试脚本"},
        )
        p1_text = p1.content[0].text  # type: ignore[union-attr]
        p1_payload = json.loads(p1_text)
        assert p1_payload["ok"] is False
        assert p1_payload["status"] == "APPROVAL_REQUIRED"
        assert "confirm_token" not in p1_payload
        assert "lfa_" not in p1_text
        approval_id = p1_payload["approval_id"]

        #    模拟人类操作者带外运行 `labflow-agent approve <approval_id>` 签发一次性令牌
        operator = RunManager(
            Settings(
                _env_file=None,
                workspace_dir=isolated_workspace,
                db_path=db_path,
                labflow_mode="sandbox",
                llm_mode="demo",
            )
        )
        try:
            _rec, token = await operator.hitl.issue_mcp_confirm_token(approval_id)
        finally:
            await operator.shutdown()
        assert token.startswith("lfa_")

        #    验证篡改目标 task_id（用 #7 的令牌去删 #6）被 ARGS_HASH_MISMATCH 硬拦截
        tampered = await session.call_tool(
            "delete_task",
            {"task_id": 6, "reason": "清理已逾期废弃测试脚本", "confirm_token": token},
        )
        tampered_payload = json.loads(tampered.content[0].text)  # type: ignore[union-attr]
        assert tampered_payload["ok"] is False
        assert tampered_payload["code"] == "ARGS_HASH_MISMATCH"

        #    Phase 2 使用原始参数 + 一次性令牌成功执行删除并返回审计回执
        p2 = await session.call_tool(
            "delete_task",
            {"task_id": 7, "reason": "清理已逾期废弃测试脚本", "confirm_token": token},
        )
        p2_payload = json.loads(p2.content[0].text)  # type: ignore[union-attr]
        assert p2_payload["ok"] is True
        assert p2_payload["deleted"] is True
        assert p2_payload["id"] == 7

        #    验证同一令牌二次重放被 TOKEN_ALREADY_USED 硬拦截
        replay = await session.call_tool(
            "delete_task",
            {"task_id": 7, "reason": "清理已逾期废弃测试脚本", "confirm_token": token},
        )
        replay_payload = json.loads(replay.content[0].text)  # type: ignore[union-attr]
        assert replay_payload["ok"] is False
        assert replay_payload["code"] == "TOKEN_ALREADY_USED"
