"""
LabFlow MCP 2.3.0 服务端（薄适配层）：
- 严格采用课程讲义 6.3.2 指定的 `mcp==2.3.0` (`from mcp.server.mcpserver import MCPServer`)；
- 暴露 7 个 Tools（含 ToolAnnotations）、3 个 Resources、2 个 Prompts；
- 强制 Windows UTF-8 stdio 编码且所有日志定向至 stderr，杜绝 JSON-RPC 帧污染；
- 高危工具 `delete_task` 实行带外两阶段人工确认（Phase 1 绝不回显令牌）。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations

from labflow_agent.clients.base import BEIJING_TZ, LabFlowClient, LabFlowError
from labflow_agent.clients.live_labflow import LiveLabFlowClient
from labflow_agent.clients.sandbox_labflow import SandboxLabFlowClient
from labflow_agent.config import Settings, get_settings
from labflow_agent.db import HarnessDatabase
from labflow_agent.harness.guardrails import AuditLogger, GuardrailError, HitlApprovalService
from labflow_agent.harness.skill_loader import SkillLoader
from labflow_agent.tools.registry import ToolRegistry
from labflow_agent.wiki.store import WikiStore

logger = logging.getLogger("labflow_agent.mcp")


def _dump_json(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False, indent=2)


class _McpRuntime:
    """延迟初始化并缓存 MCP Server 共享依赖（支持同构沙盒与实机作业 1 双模式）。"""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.db = HarnessDatabase(settings.resolved_db_path)
        self.labflow: LabFlowClient = (
            LiveLabFlowClient(
                base_url=settings.labflow_base_url,
                email=settings.labflow_email,
                password=settings.labflow_password.get_secret_value(),
            )
            if settings.labflow_mode == "live"
            else SandboxLabFlowClient(self.db)
        )
        self.wiki = WikiStore(settings.knowledge_dir, self.db)
        self.skills = SkillLoader(settings.skills_dir)
        self.registry = ToolRegistry(labflow=self.labflow, wiki=self.wiki, skills=self.skills)
        self.hitl = HitlApprovalService(self.db, default_ttl_seconds=settings.hitl_ttl_seconds)
        self.audit = AuditLogger(self.db)
        self._init_lock = asyncio.Lock()
        self._ready = False

    async def ensure_ready(self) -> None:
        if self._ready:
            return
        async with self._init_lock:
            if self._ready:
                return
            await self.db.initialize()
            if isinstance(self.labflow, SandboxLabFlowClient):
                await self.labflow.ensure_seeded()
            await self.wiki.sync_corpus(labflow_client=self.labflow)
            self._ready = True

    async def close(self) -> None:
        await self.labflow.close()


def build_mcp_server(settings: Settings | None = None) -> MCPServer:
    """构造标准 mcp==2.3.0 MCPServer 实例（可供 stdio 运行或单元测试直接调用）。"""
    cfg = settings or get_settings()
    rt = _McpRuntime(cfg)

    @asynccontextmanager
    async def mcp_lifespan(_server: MCPServer) -> AsyncIterator[None]:
        await rt.ensure_ready()
        try:
            yield
        finally:
            await rt.close()

    mcp = MCPServer(
        name="LabFlow Agent MCP",
        instructions=(
            "上海大学通信学院 LabFlow 课题组协作与知识库 MCP 2.3.0 服务端。"
            "支持任务查询/创建/更新、高危删除带外 HITL 审批、Skills 渐进加载与 LLM Wiki 编译。"
        ),
        lifespan=mcp_lifespan,
    )

    @mcp.tool(
        name="list_tasks",
        title="查询课题组任务列表",
        description="按状态、优先级、逾期、截止时间或关键词查询当前账号可见的 LabFlow 任务。",
        annotations=ToolAnnotations(
            title="查询课题组任务",
            read_only_hint=True,
            destructive_hint=False,
            idempotent_hint=True,
            open_world_hint=False,
        ),
    )
    async def list_tasks(
        status: str | None = None,
        priority: str | None = None,
        overdue: bool = False,
        due_before: str | None = None,
        q: str | None = None,
        limit: int = 20,
    ) -> str:
        await rt.ensure_ready()
        args = {
            "status": status,
            "priority": priority,
            "overdue": overdue,
            "due_before": due_before,
            "q": q,
            "limit": limit,
        }
        try:
            result = await rt.registry.execute("list_tasks", args)
            await rt.audit.log(
                run_id=None,
                tool_name="list_tasks",
                risk_level="READ",
                action="MCP_ALLOWED",
                detail={"count": result.get("count", 0)},
            )
            return _dump_json(result)
        except (ValueError, LabFlowError) as exc:
            return _dump_json({"ok": False, "error": str(exc)})

    @mcp.tool(
        name="create_task",
        title="创建课题组新任务",
        description="在 AI-02 实验组下创建一条新的待办任务（自动补齐 ISO-8601 +08:00 时区）。",
        annotations=ToolAnnotations(
            title="创建任务",
            read_only_hint=False,
            destructive_hint=False,
            idempotent_hint=False,
            open_world_hint=False,
        ),
    )
    async def create_task(
        title: str,
        description: str = "",
        priority: str = "MEDIUM",
        due_date: str | None = None,
    ) -> str:
        await rt.ensure_ready()
        args = {
            "title": title,
            "description": description,
            "priority": priority,
            "due_date": due_date,
        }
        try:
            result = await rt.registry.execute("create_task", args)
            await rt.audit.log(
                run_id=None,
                tool_name="create_task",
                risk_level="WRITE",
                action="MCP_ALLOWED",
                detail={"title": title},
            )
            return _dump_json(result)
        except (ValueError, LabFlowError) as exc:
            return _dump_json({"ok": False, "error": str(exc)})

    @mcp.tool(
        name="update_task_status",
        title="更新任务状态",
        description="将指定任务的状态流转为 TODO / IN_PROGRESS / DONE。",
        annotations=ToolAnnotations(
            title="更新任务状态",
            read_only_hint=False,
            destructive_hint=False,
            idempotent_hint=True,
            open_world_hint=False,
        ),
    )
    async def update_task_status(task_id: int, status: str) -> str:
        await rt.ensure_ready()
        try:
            result = await rt.registry.execute(
                "update_task_status",
                {"task_id": task_id, "status": status},
            )
            await rt.audit.log(
                run_id=None,
                tool_name="update_task_status",
                risk_level="WRITE",
                action="MCP_ALLOWED",
                detail={"task_id": task_id, "status": status},
            )
            return _dump_json(result)
        except (ValueError, LabFlowError) as exc:
            return _dump_json({"ok": False, "error": str(exc)})

    @mcp.tool(
        name="delete_task",
        title="永久删除任务（两阶段带外 HITL 护栏）",
        description=(
            "高危破坏性操作：首次调用（不带 confirm_token）仅生成待审批单与预览，"
            "绝不执行删除且不返回令牌；须由人工带外运行 `labflow-agent approve <id>` "
            "签发一次性 confirm_token 后，携带相同参数再次调用方可原子校验执行。"
        ),
        annotations=ToolAnnotations(
            title="永久删除任务",
            read_only_hint=False,
            destructive_hint=True,
            idempotent_hint=False,
            open_world_hint=False,
        ),
    )
    async def delete_task(
        task_id: int,
        reason: str = "",
        confirm_token: str | None = None,
    ) -> str:
        await rt.ensure_ready()
        clean_reason = reason.strip()
        try:
            rt.registry.validate_args("delete_task", {"task_id": task_id, "reason": clean_reason})
        except ValueError as exc:
            return _dump_json({"ok": False, "error": str(exc)})

        canonical_args = {"task_id": task_id, "reason": clean_reason}

        # Phase 1: 无 confirm_token -> 创建待审批单，绝不向模型暴露任何令牌
        if confirm_token is None or not confirm_token.strip():
            try:
                preview = await rt.registry.build_delete_preview(task_id, clean_reason)
            except LabFlowError as exc:
                preview = {
                    "task_id": task_id,
                    "exists_in_visible_scope": False,
                    "title": f"任务 #{task_id}（上游暂不可达：{exc.code}）",
                    "reason": clean_reason,
                    "warning": f"预查目标失败（{exc.message}），请在执行前确认任务状态。",
                }
            approval = await rt.hitl.create_pending_approval(
                run_id=None,
                source="mcp_stdio",
                tool_name="delete_task",
                args=canonical_args,
                preview=preview,
            )
            await rt.audit.log(
                run_id=None,
                tool_name="delete_task",
                risk_level="DANGEROUS",
                action="MCP_HITL_REQUIRED",
                detail={"approval_id": approval.id, "task_id": task_id},
            )
            return _dump_json(
                {
                    "ok": False,
                    "status": "APPROVAL_REQUIRED",
                    "approval_id": approval.id,
                    "expires_at": approval.expires_at,
                    "preview": preview,
                    "instruction": (
                        f"高危操作已拦截：请由人工操作者在本地终端运行 "
                        f"`uv run labflow-agent approve {approval.id}` "
                        f"或在 Web 控制台安全审计页签发一次性 confirm_token，"
                        f"然后保持 task_id={task_id} 与 reason 不变再次调用。"
                    ),
                }
            )

        # Phase 2: 原子校验并消费一次性令牌（防伪造、防参数篡改、防过期、防重放）
        try:
            consumed = await rt.hitl.consume_mcp_confirm_token(
                tool_name="delete_task",
                args=canonical_args,
                confirm_token=confirm_token,
            )
        except GuardrailError as exc:
            await rt.audit.log(
                run_id=None,
                tool_name="delete_task",
                risk_level="DANGEROUS",
                action="MCP_HITL_BLOCKED",
                detail={"code": exc.code, "task_id": task_id, "message": exc.message},
            )
            return _dump_json({"ok": False, "code": exc.code, "error": exc.message})

        try:
            result = await rt.registry.execute("delete_task", canonical_args)
            await rt.audit.log(
                run_id=None,
                tool_name="delete_task",
                risk_level="DANGEROUS",
                action="MCP_EXECUTED",
                detail={"approval_id": consumed.id, "task_id": task_id},
            )
            return _dump_json({"ok": True, "approval_id": consumed.id, **result})
        except LabFlowError as exc:
            await rt.audit.log(
                run_id=None,
                tool_name="delete_task",
                risk_level="DANGEROUS",
                action="MCP_EXECUTION_ERROR",
                detail={"approval_id": consumed.id, "status": exc.status_code, "code": exc.code},
            )
            return _dump_json({"ok": False, "code": exc.code, "error": exc.message})

    @mcp.tool(
        name="search_knowledge",
        title="混合检索 LLM Wiki 知识库",
        description="基于 SQLite FTS5 trigram + 转义 LIKE 中文混合检索，返回相关文档与片段。",
        annotations=ToolAnnotations(
            title="检索知识库",
            read_only_hint=True,
            destructive_hint=False,
            idempotent_hint=True,
            open_world_hint=False,
        ),
    )
    async def search_knowledge(query: str, top_k: int = 5) -> str:
        await rt.ensure_ready()
        try:
            result = await rt.registry.execute(
                "search_knowledge",
                {"query": query, "top_k": top_k},
            )
            await rt.audit.log(
                run_id=None,
                tool_name="search_knowledge",
                risk_level="READ",
                action="MCP_ALLOWED",
                detail={"query": query[:64], "count": result.get("count", 0)},
            )
            return _dump_json(result)
        except ValueError as exc:
            return _dump_json({"ok": False, "error": str(exc)})

    @mcp.tool(
        name="compile_wiki_page",
        title="编译互链 LLM Wiki 页面",
        description=(
            "从 raw/ 与作业 1 文档正文编译结构化 Wiki 页面、"
            "检测跨来源事实冲突并重建 index.md。"
        ),
        annotations=ToolAnnotations(
            title="编译 Wiki 页面",
            read_only_hint=False,
            destructive_hint=False,
            idempotent_hint=True,
            open_world_hint=False,
        ),
    )
    async def compile_wiki_page(
        topic_slug: str,
        title: str,
        source_doc_slugs: list[str] | None = None,
        notes: str | None = None,
    ) -> str:
        await rt.ensure_ready()
        try:
            result = await rt.registry.execute(
                "compile_wiki_page",
                {
                    "topic_slug": topic_slug,
                    "title": title,
                    "source_doc_slugs": source_doc_slugs or [],
                    "notes": notes,
                },
            )
            await rt.audit.log(
                run_id=None,
                tool_name="compile_wiki_page",
                risk_level="WRITE",
                action="MCP_ALLOWED",
                detail={"topic_slug": topic_slug, "conflicts": len(result.get("conflicts", []))},
            )
            return _dump_json(result)
        except (ValueError, LabFlowError) as exc:
            return _dump_json({"ok": False, "error": str(exc)})

    @mcp.tool(
        name="load_skill",
        title="加载 Skills 渐进式规范（L2/L3）",
        description="按需加载技能 L2 SKILL.md 或 L3 references/*.md 细则，避免一次性塞满上下文。",
        annotations=ToolAnnotations(
            title="加载技能规范",
            read_only_hint=True,
            destructive_hint=False,
            idempotent_hint=True,
            open_world_hint=False,
        ),
    )
    async def load_skill(skill_name: str, reference_file: str | None = None) -> str:
        await rt.ensure_ready()
        try:
            result = await rt.registry.execute(
                "load_skill",
                {"skill_name": skill_name, "reference_file": reference_file},
            )
            await rt.audit.log(
                run_id=None,
                tool_name="load_skill",
                risk_level="READ",
                action="MCP_ALLOWED",
                detail={"skill_name": skill_name, "reference_file": reference_file},
            )
            return _dump_json(result)
        except (ValueError, FileNotFoundError) as exc:
            return _dump_json({"ok": False, "error": str(exc)})

    # ---- 3 MCP Resources ----

    @mcp.resource(
        "labflow://teams",
        name="labflow_teams",
        title="课题组目录",
        description="返回所有科研小组、地点与任务/文档统计信息。",
        mime_type="application/json",
    )
    async def resource_teams() -> str:
        await rt.ensure_ready()
        teams = await rt.labflow.list_teams()
        return _dump_json({"mode": rt.labflow.mode, "teams": [t.model_dump() for t in teams]})

    @mcp.resource(
        "labflow://tasks/overdue",
        name="labflow_overdue_tasks",
        title="已逾期及 48 小时内到期高风险任务",
        description=(
            "严格仅传 due_before=now+48h 获取已逾期与即将到期未完成任务，"
            "避免与 overdue=true 误做 AND。"
        ),
        mime_type="application/json",
    )
    async def resource_overdue_tasks() -> str:
        await rt.ensure_ready()
        cutoff = (datetime.now(BEIJING_TZ) + timedelta(hours=48)).isoformat()
        tasks = await rt.labflow.list_tasks(due_before=cutoff, limit=50)
        return _dump_json(
            {
                "mode": rt.labflow.mode,
                "cutoff_beijing": cutoff,
                "overdue_count": sum(1 for t in tasks if t.is_overdue),
                "due_within_48h_count": sum(1 for t in tasks if not t.is_overdue),
                "tasks": [t.model_dump() for t in tasks],
            }
        )

    @mcp.resource(
        "labflow://wiki/index",
        name="labflow_wiki_index",
        title="LLM Wiki 索引目录",
        description="返回 knowledge_base/wiki/index.md 互链目录。",
        mime_type="text/markdown",
    )
    async def resource_wiki_index() -> str:
        await rt.ensure_ready()
        return rt.wiki.read_index_markdown()

    # ---- 2 MCP Prompts ----

    @mcp.prompt(
        name="weekly_standup_prompt",
        title="课题组周报与风险预警模板",
        description="指导 Agent 结合 weekly-standup 技能、逾期任务与知识库生成结构化周报。",
    )
    def weekly_standup_prompt(team_code: str = "AI-02") -> str:
        return (
            f"请为上海大学通信学院 `{team_code}` 课题组生成本周进展与风险预警周报：\n"
            "1. 先调用 `load_skill(skill_name='weekly-standup')` 掌握流程与 L3 模板；\n"
            "2. 调用 `list_tasks` 与 `search_knowledge` 采集实时任务状态与相关规范；\n"
            "3. 明确区分【已逾期红灯】与【48 小时内黄灯】，禁止编造不存在的任务 ID。"
        )

    @mcp.prompt(
        name="wiki_compile_prompt",
        title="LLM Wiki 知识编译与冲突审查模板",
        description="指导 Agent 按 wiki-compiler 规范整合多源资料并标出跨文档事实冲突。",
    )
    def wiki_compile_prompt(topic: str = "mcp-upgrade-guide") -> str:
        return (
            f"请围绕主题 `{topic}` 编译一篇结构化 LLM Wiki 页面：\n"
            "1. 先调用 `load_skill(skill_name='wiki-compiler')` 加载编译 Schema；\n"
            "2. 使用 `search_knowledge` 定位全部相关 `raw/` 笔记与作业 1 文档；\n"
            "3. 调用 `compile_wiki_page` 写入 `knowledge_base/wiki/`，"
            "若存在版本/端口等冲突须保留 CONFLICT 警告。"
        )

    return mcp


def run_stdio_server(settings: Settings | None = None) -> None:
    """以标准 stdio 模式启动 MCPServer（强制 UTF-8，日志严格写 stderr）。"""
    os.environ["PYTHONUTF8"] = "1"
    if hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8")
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8")
    logging.basicConfig(
        level=logging.WARNING,
        stream=sys.stderr,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        force=True,
    )
    server = build_mcp_server(settings)
    server.run(transport="stdio")


if __name__ == "__main__":
    run_stdio_server()
