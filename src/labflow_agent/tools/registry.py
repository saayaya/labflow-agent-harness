"""单一权威 7 工具注册表：统一 Pydantic 契约、权限分级（READ/WRITE/DANGEROUS）与执行分发。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, Field, ValidationError, ValidationInfo, field_validator

from labflow_agent.clients.base import (
    MAX_PRISMA_INT32,
    LabFlowClient,
    LabFlowError,
    TaskPriority,
    TaskStatus,
    normalize_iso_datetime,
    web_text,
)
from labflow_agent.harness.models import RiskLevel
from labflow_agent.harness.skill_loader import SkillLoader
from labflow_agent.tools.task_summary import summarize_tasks
from labflow_agent.wiki.store import WikiStore, validate_safe_slug, validate_source_slug


class ListTasksInput(BaseModel):
    status: TaskStatus | None = Field(
        default=None, description="按状态过滤：TODO / IN_PROGRESS / DONE"
    )
    priority: TaskPriority | None = Field(
        default=None, description="按优先级过滤：LOW / MEDIUM / HIGH"
    )
    overdue: bool = Field(default=False, description="是否仅返回已逾期未完成任务")
    due_before: str | None = Field(
        default=None,
        description="筛选截止时间早于该时间的未完成任务（ISO-8601 或 YYYY-MM-DD）",
    )
    q: str | None = Field(default=None, max_length=100, description="关键词搜索标题与描述")
    limit: int = Field(strict=True, default=20, ge=1, le=100, description="返回数量上限（1-100）")

    @field_validator("q", mode="before")
    @classmethod
    def _check_q(cls, value: object) -> object:
        return web_text(value, "q") if isinstance(value, str) else value

    @field_validator("due_before")
    @classmethod
    def _check_due_before(cls, v: str | None) -> str | None:
        return normalize_iso_datetime(v) if v else None


class CreateTaskInput(BaseModel):
    title: str = Field(
        ..., min_length=1, max_length=120, description="任务标题（2–120 个 UTF-16 代码单元）"
    )
    description: str = Field(default="", max_length=2000, description="任务详细说明")
    priority: TaskPriority = Field(default="MEDIUM", description="优先级：LOW / MEDIUM / HIGH")
    due_date: str | None = Field(default=None, description="截止时间（ISO-8601 或 YYYY-MM-DD）")

    @field_validator("title", "description", mode="before")
    @classmethod
    def _check_web_limit(cls, value: object, info: ValidationInfo) -> object:
        if isinstance(value, str) and info.field_name:
            return web_text(value, info.field_name)
        return value

    @field_validator("due_date")
    @classmethod
    def _check_due(cls, v: str | None) -> str | None:
        return normalize_iso_datetime(v) if v else None


class UpdateTaskStatusInput(BaseModel):
    task_id: int = Field(..., strict=True, ge=1, le=MAX_PRISMA_INT32, description="任务 ID")
    status: TaskStatus = Field(..., description="目标状态：TODO / IN_PROGRESS / DONE")


class DeleteTaskInput(BaseModel):
    """申请删除可见任务，必须由人工审核。"""

    task_id: int = Field(
        ..., strict=True, ge=1, le=MAX_PRISMA_INT32, description="要永久删除的任务 ID"
    )
    reason: str = Field(
        default="", max_length=200, description="申请删除的原因说明（供人工审批核验）"
    )


class SearchKnowledgeInput(BaseModel):
    query: str = Field(
        ..., min_length=1, max_length=120, description="检索关键词（支持 1-2 字中文短词与长句）"
    )
    top_k: int = Field(strict=True, default=5, ge=1, le=10, description="返回结果数量上限（1-10）")


class CompileWikiPageInput(BaseModel):
    topic_slug: str = Field(..., description="目标维基页 slug（3-80 位小写字母、数字、连字符）")
    title: str = Field(..., min_length=2, max_length=120, description="编译后的维基页面标题")
    source_doc_slugs: list[str] = Field(
        default_factory=list,
        max_length=10,
        description="参与编译的 raw/ 或作业 1 文档 slug 列表",
    )
    notes: str | None = Field(default=None, max_length=3000, description="可选补充调研笔记")

    @field_validator("topic_slug")
    @classmethod
    def _check_topic_slug(cls, v: str) -> str:
        return validate_safe_slug(v)

    @field_validator("source_doc_slugs")
    @classmethod
    def _check_source_slugs(cls, v: list[str]) -> list[str]:
        return [validate_source_slug(s) for s in v]


class LoadSkillInput(BaseModel):
    skill_name: str = Field(
        ..., description="技能目录名，如 weekly-standup / wiki-compiler / safe-ops-guard"
    )
    reference_file: str | None = Field(
        default=None,
        description="可选 L3 细则文件名（如 template.md）；为空时加载 L2 SKILL.md",
    )


@dataclass(frozen=True)
class ToolSpec:
    name: str
    title: str
    description: str
    risk_level: RiskLevel
    input_model: type[BaseModel]
    read_only_hint: bool
    destructive_hint: bool
    idempotent_hint: bool
    handler: Callable[[BaseModel], Awaitable[dict[str, Any]]]


class ToolRegistry:
    """单一权威工具注册表：FastAPI Harness 与 MCP 2.3.0 Server 严格共用此定义与实现。"""

    def __init__(
        self,
        *,
        labflow: LabFlowClient,
        wiki: WikiStore,
        skills: SkillLoader,
    ) -> None:
        self._labflow = labflow
        self._wiki = wiki
        self._skills = skills
        self._specs: dict[str, ToolSpec] = {}
        self._register_all()

    def _register_all(self) -> None:
        specs = [
            ToolSpec(
                name="list_tasks",
                title="查询课题组任务列表",
                description=(
                    "按状态、优先级、逾期、截止时间或关键词检索当前账号可见的 LabFlow 任务。"
                ),
                risk_level="READ",
                input_model=ListTasksInput,
                read_only_hint=True,
                destructive_hint=False,
                idempotent_hint=True,
                handler=self._handle_list_tasks,
            ),
            ToolSpec(
                name="create_task",
                title="创建课题组新任务",
                description="在当前课题组创建待办任务（自动规范 ISO-8601 时区）。",
                risk_level="WRITE",
                input_model=CreateTaskInput,
                read_only_hint=False,
                destructive_hint=False,
                idempotent_hint=False,
                handler=self._handle_create_task,
            ),
            ToolSpec(
                name="update_task_status",
                title="推进任务状态",
                description="将指定任务的状态流转为 TODO / IN_PROGRESS / DONE，返回前后状态对比。",
                risk_level="WRITE",
                input_model=UpdateTaskStatusInput,
                read_only_hint=False,
                destructive_hint=False,
                idempotent_hint=True,
                handler=self._handle_update_task_status,
            ),
            ToolSpec(
                name="delete_task",
                title="删除任务（高危需审批）",
                description=(
                    "永久删除指定任务。属于 DANGEROUS 高危操作，"
                    "必须经由硬护栏人工审批（HITL）后方可执行。"
                ),
                risk_level="DANGEROUS",
                input_model=DeleteTaskInput,
                read_only_hint=False,
                destructive_hint=True,
                idempotent_hint=False,
                handler=self._handle_delete_task,
            ),
            ToolSpec(
                name="search_knowledge",
                title="检索 LLM Wiki 与课题组知识库",
                description=(
                    "基于 SQLite FTS5 trigram + LIKE 中文混合检索，"
                    "在 raw/、wiki/ 与作业 1 文档中检索相关片段。"
                ),
                risk_level="READ",
                input_model=SearchKnowledgeInput,
                read_only_hint=True,
                destructive_hint=False,
                idempotent_hint=True,
                handler=self._handle_search_knowledge,
            ),
            ToolSpec(
                name="compile_wiki_page",
                title="编译互链 LLM Wiki 页面",
                description=(
                    "整合多篇原始资料或作业 1 文档正文，执行确定性跨来源事实冲突检测，"
                    "远程来源写入受授权保护的 SQLite，纯本地来源另存 Markdown。"
                ),
                risk_level="WRITE",
                input_model=CompileWikiPageInput,
                read_only_hint=False,
                destructive_hint=False,
                idempotent_hint=True,
                handler=self._handle_compile_wiki_page,
            ),
            ToolSpec(
                name="load_skill",
                title="按需加载 Agent 技能规范（L2/L3）",
                description=(
                    "按需读取指定技能的 L2 SKILL.md 操作指南或 L3 references/*.md 细则，"
                    "实现渐进式上下文披露。"
                ),
                risk_level="READ",
                input_model=LoadSkillInput,
                read_only_hint=True,
                destructive_hint=False,
                idempotent_hint=True,
                handler=self._handle_load_skill,
            ),
        ]
        for s in specs:
            self._specs[s.name] = s

    def list_specs(self) -> list[ToolSpec]:
        return list(self._specs.values())

    def get_spec(self, tool_name: str) -> ToolSpec | None:
        return self._specs.get(tool_name)

    def get_risk_level(self, tool_name: str) -> RiskLevel:
        spec = self._specs.get(tool_name)
        return spec.risk_level if spec is not None else "DANGEROUS"

    def validate_args(self, tool_name: str, raw_args: dict[str, Any]) -> BaseModel:
        spec = self._specs.get(tool_name)
        if spec is None:
            raise KeyError(f"工具不在白名单内: {tool_name}")
        try:
            return spec.input_model.model_validate(raw_args)
        except ValidationError as exc:
            first = exc.errors()[0]
            loc = ".".join(str(x) for x in first.get("loc", ()))
            raise ValueError(f"参数校验失败 ({loc}): {first.get('msg')}") from exc

    def openai_tools_schema(self) -> list[dict[str, Any]]:
        """导出符合 OpenAI Chat Completions Function Calling 标准的工具定义。"""
        tools: list[dict[str, Any]] = []
        for spec in self._specs.values():
            schema = spec.input_model.model_json_schema()
            schema.pop("title", None)
            tools.append(
                {
                    "type": "function",
                    "function": {
                        "name": spec.name,
                        "description": f"[{spec.risk_level}] {spec.description}",
                        "parameters": schema,
                    },
                }
            )
        return tools

    async def build_delete_preview(self, task_id: int, reason: str = "") -> dict[str, Any]:
        """在触发 HITL 审批前预查目标任务详情，确保人类审批卡片信息清晰透明。"""
        task = await self._labflow.get_task(task_id)
        if task is None or task.id != task_id:
            raise LabFlowError(404, "NOT_FOUND", "找不到审批目标，未签发审批")
        if not task.updated_at:
            raise LabFlowError(409, "NO_VERSION", "缺少任务版本，未签发审批")
        return {
            "task_id": task.id,
            "exists_in_visible_scope": True,
            "binding": {
                "scope": self._labflow.authority(),
                "updated_at": task.updated_at,
                "creator_id": task.creator_id,
                "team_id": task.team_id,
            },
            "mode": self._labflow.mode,
            "title": task.title,
            "status": task.status,
            "priority": task.priority,
            "team_code": task.team_code,
            "creator_name": task.creator_name,
            "due_date": task.due_date,
            "is_overdue": task.is_overdue,
            "reason": reason.strip(),
            "warning": "此删除操作不可逆，将永久移除该任务记录。",
        }

    async def build_dangerous_preview(
        self, tool_name: str, args: dict[str, Any]
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """为任意 DANGEROUS 高危工具构建规范化参数与审批预览（与循环引擎解耦）。"""
        if tool_name == "delete_task":
            parsed = self.validate_args(tool_name, args)
            if not isinstance(parsed, DeleteTaskInput):
                raise TypeError("期望 DeleteTaskInput 参数模型")
            preview = await self.build_delete_preview(parsed.task_id, parsed.reason)
            canonical = {
                "task_id": parsed.task_id,
                "reason": parsed.reason.strip(),
                "binding": preview["binding"],
            }
            return canonical, preview
        canonical_generic = {k: v for k, v in args.items() if k != "confirm_token"}
        return canonical_generic, {
            "tool_name": tool_name,
            "args": canonical_generic,
            "warning": "高危操作，请人工核对参数后审批。",
        }

    async def execute(self, tool_name: str, raw_args: dict[str, Any]) -> dict[str, Any]:
        spec = self._specs.get(tool_name)
        if spec is None:
            raise KeyError(f"工具不在白名单内: {tool_name}")
        parsed = self.validate_args(tool_name, raw_args)
        if isinstance(parsed, DeleteTaskInput):
            # 仅由通过 HITL 的调用者提交 canonical。外部模型参数不能指定绑定。
            canonical, _ = await self.build_dangerous_preview(tool_name, raw_args)
            if raw_args.get("binding") != canonical["binding"]:
                raise LabFlowError(409, "CONFLICT", "缺少有效审批绑定或任务已变更")
            receipt = await self._labflow.delete_task(
                parsed.task_id, expected_updated_at=canonical["binding"]["updated_at"]
            )
            return {
                "deleted": receipt.deleted,
                "id": receipt.id,
                "title": receipt.title,
                "reason": parsed.reason.strip(),
            }
        return await spec.handler(parsed)

    async def _handle_list_tasks(self, args: BaseModel) -> dict[str, Any]:
        if not isinstance(args, ListTasksInput):
            raise TypeError("期望 ListTasksInput")
        tasks = await self._labflow.list_tasks(
            status=args.status,
            priority=args.priority,
            overdue=args.overdue,
            due_before=args.due_before,
            q=args.q,
            limit=None,
        )
        selected = tasks[: args.limit]
        return {
            "mode": self._labflow.mode,
            "count": len(selected),
            "total": len(tasks),
            "truncated": len(selected) < len(tasks),
            "summary": summarize_tasks(tasks),
            "tasks": [t.model_dump() for t in selected],
        }

    async def _handle_create_task(self, args: BaseModel) -> dict[str, Any]:
        if not isinstance(args, CreateTaskInput):
            raise TypeError("期望 CreateTaskInput")
        created = await self._labflow.create_task(
            title=args.title,
            description=args.description,
            priority=args.priority,
            due_date=args.due_date,
        )
        return {"created": True, "task": created.model_dump()}

    async def _handle_update_task_status(self, args: BaseModel) -> dict[str, Any]:
        if not isinstance(args, UpdateTaskStatusInput):
            raise TypeError("期望 UpdateTaskStatusInput")
        before, after = await self._labflow.update_task_status(
            task_id=args.task_id,
            status=args.status,
        )
        return {
            "updated": True,
            "previous_status": before.status if before else None,
            "task": after.model_dump(),
        }

    async def _handle_delete_task(self, args: BaseModel) -> dict[str, Any]:
        raise LabFlowError(403, "APPROVAL_REQUIRED", "必须使用已批准的版本绑定执行删除")

    async def _handle_search_knowledge(self, args: BaseModel) -> dict[str, Any]:
        if not isinstance(args, SearchKnowledgeInput):
            raise TypeError("期望 SearchKnowledgeInput")
        hits = await self._wiki.search(args.query, top_k=args.top_k)
        return {
            "mode": self._labflow.mode,
            "query": args.query,
            "count": len(hits),
            "hits": [h.model_dump() for h in hits],
        }

    async def _handle_compile_wiki_page(self, args: BaseModel) -> dict[str, Any]:
        if not isinstance(args, CompileWikiPageInput):
            raise TypeError("期望 CompileWikiPageInput")
        res = await self._wiki.compile_wiki_page(
            topic_slug=args.topic_slug,
            title=args.title,
            source_doc_slugs=args.source_doc_slugs,
            notes=args.notes,
            labflow_client=self._labflow,
        )
        return res.model_dump()

    async def _handle_load_skill(self, args: BaseModel) -> dict[str, Any]:
        if not isinstance(args, LoadSkillInput):
            raise TypeError("期望 LoadSkillInput")
        loaded = self._skills.load_skill(args.skill_name, reference_file=args.reference_file)
        return loaded.model_dump()


ToolName = Literal[
    "list_tasks",
    "create_task",
    "update_task_status",
    "delete_task",
    "search_knowledge",
    "compile_wiki_page",
    "load_skill",
]
