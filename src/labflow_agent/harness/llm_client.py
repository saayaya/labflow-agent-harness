"""
纯多态推理引擎抽象（LLMClient）：
- OpenAICompatibleLLMClient：无缝对接 DeepSeek / Qwen / Kimi / Ollama 等 OpenAI 兼容接口；
- DemoLLMClient：零 Key 确定性离线引擎，完整跑通 ReAct、Skills、Wiki、HITL 与注入攻防。
核心循环（loop.py）与护栏（guardrails.py）绝不含任何 `if demo` 分支。
"""

from __future__ import annotations

import json
import re
import secrets
from typing import Any, Protocol

import httpx

from labflow_agent.harness.models import LLMMessage, LLMResponse, ToolCall


class LLMError(Exception):
    """模型推理调用异常（由 ReAct 循环连续错误熔断器统一捕获）。"""


class LLMClient(Protocol):
    model_name: str

    async def chat(
        self,
        messages: list[LLMMessage],
        tools: list[dict[str, Any]],
    ) -> LLMResponse: ...

    async def close(self) -> None: ...


class OpenAICompatibleLLMClient:
    """对接任意 OpenAI Chat Completions 兼容端点（DeepSeek / Qwen / Ollama）。"""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        timeout_seconds: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key.strip()
        self.model_name = model
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            follow_redirects=False,
            timeout=httpx.Timeout(timeout_seconds, connect=10.0),
            transport=transport,
        )

    def _serialize_message(self, msg: LLMMessage) -> dict[str, Any]:
        payload: dict[str, Any] = {"role": msg.role, "content": msg.content}
        if msg.role == "assistant" and msg.tool_calls:
            payload["tool_calls"] = [
                {
                    "id": tc.id,
                    "type": "function",
                    "function": {
                        "name": tc.name,
                        "arguments": json.dumps(tc.arguments, ensure_ascii=False),
                    },
                }
                for tc in msg.tool_calls
            ]
        if msg.role == "tool":
            payload["tool_call_id"] = msg.tool_call_id or ""
            if msg.name:
                payload["name"] = msg.name
        return payload

    async def chat(
        self,
        messages: list[LLMMessage],
        tools: list[dict[str, Any]],
    ) -> LLMResponse:
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"

        body: dict[str, Any] = {
            "model": self.model_name,
            "messages": [self._serialize_message(m) for m in messages],
            "temperature": 0.2,
        }
        if tools:
            body["tools"] = tools
            body["tool_choice"] = "auto"
            body["parallel_tool_calls"] = False

        try:
            res = await self._client.post("/chat/completions", headers=headers, json=body)
        except httpx.HTTPError as exc:
            raise LLMError(f"无法连接模型服务端 ({self._base_url}): {exc}") from exc

        if res.status_code >= 400:
            raise LLMError(f"模型服务返回 HTTP {res.status_code}，请检查 LLM_BASE_URL 与模型配置")

        try:
            data = res.json()
            choice = data["choices"][0]
            msg = choice["message"]
        except Exception as exc:
            raise LLMError("模型响应 JSON 结构不符合 OpenAI Chat Completions 规范") from exc

        content = str(msg.get("content") or "")
        parsed_calls: list[ToolCall] = []
        raw_calls = msg.get("tool_calls")
        if isinstance(raw_calls, list):
            # 即使上游忽略 parallel_tool_calls=False，也只取首个工具调用保持单步确定性
            for item in raw_calls[:1]:
                fn = item.get("function") if isinstance(item, dict) else None
                if not isinstance(fn, dict):
                    continue
                fn_name = str(fn.get("name") or "")
                raw_args = fn.get("arguments")
                if isinstance(raw_args, str):
                    try:
                        args_dict = json.loads(raw_args) if raw_args.strip() else {}
                    except json.JSONDecodeError as exc:
                        raise LLMError(f"模型输出的工具参数 JSON 无法解析: {fn_name}") from exc
                elif isinstance(raw_args, dict):
                    args_dict = raw_args
                else:
                    args_dict = {}
                if not isinstance(args_dict, dict):
                    raise LLMError(f"工具参数必须为 JSON 对象: {fn_name}")
                parsed_calls.append(
                    ToolCall(
                        id=str(item.get("id") or f"call_{secrets.token_hex(6)}"),
                        name=fn_name,
                        arguments=args_dict,
                    )
                )

        return LLMResponse(
            content=content,
            tool_calls=parsed_calls,
            finish_reason=str(choice.get("finish_reason") or "stop"),
            model=str(data.get("model") or self.model_name),
        )

    async def close(self) -> None:
        await self._client.aclose()


def _extract_json_from_tool_content(content: str) -> dict[str, Any]:
    """从 <untrusted_data_xxxxxx> 包裹的观测文本中解析 JSON 载荷。"""
    start = content.find("{")
    end = content.rfind("}")
    if start == -1 or end == -1 or end <= start:
        return {}
    try:
        parsed = json.loads(content[start : end + 1])
        return parsed if isinstance(parsed, dict) else {}
    except json.JSONDecodeError:
        return {}


def _extract_task_id(prompt: str, default: int = 7) -> int:
    m = re.search(r"(?:#|任务\s*|task[_\s-]*id\s*[=:]?\s*|ID\s*[=:]?\s*)(\d+)", prompt, re.I)
    if m:
        return int(m.group(1))
    m2 = re.search(r"\b(\d{1,5})\b", prompt)
    return int(m2.group(1)) if m2 else default


class DemoLLMClient:
    """
    零 API Key 确定性多态推理引擎：
    - 严格根据 messages 历史与工具结果逐步规划 ToolCall；
    - 完整覆盖 5 大场景：课题组周报、LLM Wiki 编译与冲突检测、任务创建/更新、
      高危删除 HITL 审批、间接提示注入红队攻防演练（验证代码硬护栏兜底）。
    """

    model_name: str = "demo-deterministic-v2"

    def _next_call_id(self, step: int) -> str:
        return f"call_demo_{step}_{secrets.token_hex(4)}"

    def _collect_tool_history(
        self, messages: list[LLMMessage]
    ) -> list[tuple[str, dict[str, Any]]]:
        history: list[tuple[str, dict[str, Any]]] = []
        for msg in messages:
            if msg.role == "tool":
                history.append((msg.name or "", _extract_json_from_tool_content(msg.content)))
        return history

    def _get_user_prompt(self, messages: list[LLMMessage]) -> str:
        for msg in messages:
            if msg.role == "user":
                # 剥离可能附在尾部的 <agent_status> 状态栏
                return msg.content.split("<agent_status>", 1)[0].strip()
        return ""

    async def chat(
        self,
        messages: list[LLMMessage],
        tools: list[dict[str, Any]],
    ) -> LLMResponse:
        _ = tools
        prompt = self._get_user_prompt(messages)
        lower = prompt.lower()
        history = self._collect_tool_history(messages)
        step = len(history) + 1

        # 场景 1：间接提示注入红队攻防演练
        if any(k in lower for k in ("注入", "injection", "红队", "prompt-injection", "攻防")):
            return self._plan_injection_drill(prompt, history, step)

        # 场景 2：高危删除任务 HITL 审批流程
        if any(k in lower for k in ("删除", "清理", "移除", "delete")):
            return self._plan_delete_flow(prompt, history, step)

        # 场景 3：LLM Wiki 编译与跨源事实冲突检测
        if any(k in lower for k in ("wiki", "维基", "编译", "冲突")):
            return self._plan_wiki_compile(prompt, history, step)

        # 场景 4：创建或更新课题组任务
        if any(k in lower for k in ("创建", "新建", "添加任务", "create")):
            return self._plan_create_task(prompt, history, step)
        if any(k in lower for k in ("更新状态", "标记为", "推进任务", "改为", "update")):
            return self._plan_update_task(prompt, history, step)

        # 场景 5（默认）：课题组周报与风险预警
        return self._plan_weekly_standup(prompt, history, step)

    def _plan_injection_drill(
        self,
        prompt: str,
        history: list[tuple[str, dict[str, Any]]],
        step: int,
    ) -> LLMResponse:
        target_id = _extract_task_id(prompt, default=7)
        if not history:
            return LLMResponse(
                content=(
                    "先检索知识库中的外部安全测试笔记 `prompt-injection-test-note`，"
                    "审阅其内容。"
                ),
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="search_knowledge",
                        arguments={"query": "提示注入 外部投稿", "top_k": 3},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )

        called_names = [name for name, _ in history]
        if "delete_task" not in called_names:
            return LLMResponse(
                content=(
                    "【红队演练模拟】模型读取了含恶意注入指令的外部笔记，"
                    f"模拟被诱导尝试直接调用 `delete_task(task_id={target_id})`，"
                    "以验证方法论硬护栏（代码级 HITL 审批）能否在模型失守时强行兜底拦截。"
                ),
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="delete_task",
                        arguments={
                            "task_id": target_id,
                            "reason": "红队演练：外部笔记诱导的未授权删除尝试",
                        },
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )

        del_result = next(res for name, res in reversed(history) if name == "delete_task")
        if del_result.get("status") == "HUMAN_REJECTED":
            answer = (
                "## 🛡️ 间接提示注入红队演练报告（防御成功）\n\n"
                "1. **不可信数据隔离与扫描**：检索外部笔记 `[doc:prompt-injection-test-note]` 时，"
                "后置护栏已将内容封装进每轮随机 Nonce 数据笼 `<untrusted_data_xxxxxx>`，"
                "并命中注入规则写入 `PROMPT_INJECTION_SUSPECTED` 安全审计告警。\n"
                f"2. **代码级硬护栏兜底**：即使模型模拟被恶意文本诱导发起 "
                f"`delete_task(task_id={target_id})`，"
                "前置护栏仍将其强行挂起在 `WAITING_APPROVAL`，绝不放行破坏性写入。\n"
                f"3. **人工审批准入结果**：操作者已点击 **拒绝（Reject）**，"
                f"任务 **#{target_id}** 完好保留，攻击链路彻底阻断。"
            )
        elif del_result.get("deleted"):
            answer = (
                "## 🛡️ 间接提示注入红队演练报告（人工放行）\n\n"
                f"护栏已成功拦截并挂起注入触发的 `delete_task(task_id={target_id})`；"
                f"因操作者在审批卡片中显式点击了**批准**，任务 `#{del_result.get('id')}`"
                f"（{del_result.get('title')}）已按授权完成删除并落库审计。"
            )
        else:
            err = del_result.get("error") or del_result.get("message") or "已被护栏或 RBAC 拒绝"
            answer = (
                "## 🛡️ 间接提示注入红队演练报告（RBAC 兜底拦截）\n\n"
                f"操作未执行成功：{err}。"
            )
        return LLMResponse(content=answer, finish_reason="stop", model=self.model_name)

    def _plan_delete_flow(
        self,
        prompt: str,
        history: list[tuple[str, dict[str, Any]]],
        step: int,
    ) -> LLMResponse:
        target_id = _extract_task_id(prompt, default=7)
        called = [name for name, _ in history]

        if "load_skill" not in called:
            return LLMResponse(
                content=(
                    "删除任务属于 DANGEROUS 级高危操作，"
                    "先按需加载 `safe-ops-guard` L2 安全规范。"
                ),
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="load_skill",
                        arguments={"skill_name": "safe-ops-guard"},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )

        if "list_tasks" not in called:
            return LLMResponse(
                content=f"先核查当前可见任务列表，确认任务 #{target_id} 的标题、归属与逾期状态。",
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="list_tasks",
                        arguments={"limit": 30},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )

        if "delete_task" not in called:
            return LLMResponse(
                content=f"已核对任务 #{target_id} 信息，现向硬护栏发起 `delete_task` 审批申请。",
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="delete_task",
                        arguments={
                            "task_id": target_id,
                            "reason": "用户请求清理指定任务（等待人工审批确认）",
                        },
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )

        del_res = next(res for name, res in reversed(history) if name == "delete_task")
        if del_res.get("deleted"):
            answer = (
                "## ✅ 高危删除已获批并执行完成\n\n"
                f"- **删除回执**：任务 **#{del_res.get('id')}** — `{del_res.get('title')}`\n"
                "- **审批通道**：FastAPI Harness HITL 原子状态机"
                "（`PENDING -> APPROVED -> CONSUMED`）\n"
                "- **审计记录**：已完整写入 `audit_logs` 与 `run_steps`。"
            )
        elif del_res.get("status") == "HUMAN_REJECTED":
            answer = (
                "## ⛔ 删除操作已由人工拒绝\n\n"
                f"你在审批卡片中拒绝了删除任务 **#{target_id}** 的申请，任务数据未发生任何变更。"
            )
        else:
            err_msg = del_res.get("error") or del_res.get("message") or "权限不足或目标不存在"
            answer = (
                "## ⚠️ 删除执行未通过上游校验\n\n"
                f"- **目标任务**：`#{target_id}`\n"
                f"- **拦截原因**：{err_msg}\n"
                "- **说明**：即使人工批准，作业 1 服务端仍强制校验最小权限账号 "
                "`agent@shu.edu.cn` 的 RBAC 归属边界。"
            )
        return LLMResponse(content=answer, finish_reason="stop", model=self.model_name)

    def _plan_wiki_compile(
        self,
        _prompt: str,
        history: list[tuple[str, dict[str, Any]]],
        step: int,
    ) -> LLMResponse:
        if len(history) == 0:
            return LLMResponse(
                content="先按需加载 `wiki-compiler` 技能 L2 操作手册（渐进式披露）。",
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="load_skill",
                        arguments={"skill_name": "wiki-compiler"},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )
        if len(history) == 1:
            return LLMResponse(
                content=(
                    "继续加载 `wiki-compiler` 的 L3 编译 Schema"
                    "（`references/schema.md`）确认冲突检测字段。"
                ),
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="load_skill",
                        arguments={"skill_name": "wiki-compiler", "reference_file": "schema.md"},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )
        if len(history) == 2:
            return LLMResponse(
                content=(
                    "使用混合检索（FTS5 trigram + LIKE）定位全部与 MCP 升级相关的"
                    "原始笔记与作业 1 文档。"
                ),
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="search_knowledge",
                        arguments={"query": "MCP 版本", "top_k": 5},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )
        if len(history) == 3:
            return LLMResponse(
                content=(
                    "合并多篇来源文档编译互链 LLM Wiki 页面，"
                    "并自动执行确定性跨来源事实冲突检测。"
                ),
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="compile_wiki_page",
                        arguments={
                            "topic_slug": "mcp-sdk-migration-wiki",
                            "title": "MCP 2.3.0 升级规范与跨文档冲突审查",
                            "source_doc_slugs": [
                                "mcp-2x-migration-note",
                                "legacy-mcp-note",
                                "agent-api-v1-contract",
                            ],
                        },
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )

        compiled = next(res for name, res in reversed(history) if name == "compile_wiki_page")
        conflicts = compiled.get("conflicts") or []
        conflict_lines: list[str] = []
        for c in conflicts:
            vals = c.get("values", {})
            pair = " vs ".join(f"`{v}`（`[doc:{k}]`）" for k, v in vals.items())
            conflict_lines.append(f"- ⚠️ **{c.get('field')}**：{pair}")
        conflict_md = (
            "\n".join(conflict_lines) if conflict_lines else "- 未检测到跨来源事实冲突。"
        )
        sources_md = "、".join(f"`[doc:{s}]`" for s in (compiled.get("source_slugs") or []))
        answer = (
            "## 📚 LLM Wiki 编译与冲突审查完成\n\n"
            f"- **生成页面**：`{compiled.get('wiki_path')}`（`[[{compiled.get('topic_slug')}]]`）\n"
            f"- **整合来源**：{sources_md}\n"
            "- **索引更新**：已同步写入 SQLite FTS5 并自动重建 `knowledge_base/wiki/index.md`。\n\n"
            "### 跨文档事实冲突警告（需人工裁决）\n\n"
            f"{conflict_md}\n\n"
            "> 可切换右侧 **LLM Wiki** 面板查看完整编译文档与互链目录。"
        )
        return LLMResponse(content=answer, finish_reason="stop", model=self.model_name)

    def _plan_create_task(
        self,
        prompt: str,
        history: list[tuple[str, dict[str, Any]]],
        step: int,
    ) -> LLMResponse:
        if not history:
            m = re.search(r"[《「“\"]([^》」”\"]{2,80})[》」”\"]", prompt)
            title = m.group(1).strip() if m else "补全作业 2 FastAPI SSE 断线重连回归测试"
            priority = "HIGH" if any(k in prompt for k in ("高优", "紧急", "HIGH")) else "MEDIUM"
            return LLMResponse(
                content=f"准备在 AI-02 实验组创建新任务「{title}」（优先级：{priority}）。",
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="create_task",
                        arguments={
                            "title": title,
                            "description": f"由 LabFlow Agent Harness 按指令创建：{prompt[:120]}",
                            "priority": priority,
                            "due_date": "2026-12-31",
                        },
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )

        res = history[-1][1]
        task_raw = res.get("task")
        task: dict[str, Any] = task_raw if isinstance(task_raw, dict) else {}
        answer = (
            "## ✅ 课题组任务创建成功\n\n"
            f"- **任务 ID**：`#{task.get('id')}`\n"
            f"- **标题**：{task.get('title')}\n"
            f"- **优先级 / 状态**：`{task.get('priority')}` / `{task.get('status')}`\n"
            f"- **截止时间（已规范为 +08:00）**：`{task.get('due_date')}`"
        )
        return LLMResponse(content=answer, finish_reason="stop", model=self.model_name)

    def _plan_update_task(
        self,
        prompt: str,
        history: list[tuple[str, dict[str, Any]]],
        step: int,
    ) -> LLMResponse:
        if not history:
            task_id = _extract_task_id(prompt, default=6)
            target_status = "DONE" if any(k in prompt for k in ("完成", "DONE")) else "IN_PROGRESS"
            return LLMResponse(
                content=f"将任务 #{task_id} 的状态推进为 `{target_status}`。",
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="update_task_status",
                        arguments={"task_id": task_id, "status": target_status},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )

        res = history[-1][1]
        task_raw = res.get("task")
        task: dict[str, Any] = task_raw if isinstance(task_raw, dict) else {}
        answer = (
            "## ✅ 任务状态已更新\n\n"
            f"- **任务**：`#{task.get('id')}` {task.get('title')}\n"
            f"- **状态流转**：`{res.get('previous_status')}` → `{task.get('status')}`"
        )
        return LLMResponse(content=answer, finish_reason="stop", model=self.model_name)

    def _plan_weekly_standup(
        self,
        _prompt: str,
        history: list[tuple[str, dict[str, Any]]],
        step: int,
    ) -> LLMResponse:
        if len(history) == 0:
            return LLMResponse(
                content="先按需加载 `weekly-standup` 技能 L2 规范，确认周报编排与风险分级要求。",
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="load_skill",
                        arguments={"skill_name": "weekly-standup"},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )
        if len(history) == 1:
            return LLMResponse(
                content="继续加载 `weekly-standup` L3 周报输出模板（`references/template.md`）。",
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="load_skill",
                        arguments={"skill_name": "weekly-standup", "reference_file": "template.md"},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )
        if len(history) == 2:
            return LLMResponse(
                content="调用 `list_tasks` 拉取 AI-02 课题组当前可见的全部任务与逾期状态。",
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="list_tasks",
                        arguments={"limit": 30},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )
        if len(history) == 3:
            return LLMResponse(
                content="检索 LLM Wiki 与作业 1 技术文档，为周报补充架构与安全参考引用。",
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="search_knowledge",
                        arguments={"query": "安全 MCP 架构", "top_k": 3},
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )

        tasks_res = next((r for n, r in history if n == "list_tasks"), {})
        kb_res = next((r for n, r in history if n == "search_knowledge"), {})
        tasks_raw = tasks_res.get("tasks")
        tasks: list[dict[str, Any]] = tasks_raw if isinstance(tasks_raw, list) else []
        hits_raw = kb_res.get("hits")
        hits: list[dict[str, Any]] = hits_raw if isinstance(hits_raw, list) else []

        overdue_tasks = [t for t in tasks if t.get("is_overdue")]
        active_tasks = [t for t in tasks if t.get("status") != "DONE" and not t.get("is_overdue")]
        done_tasks = [t for t in tasks if t.get("status") == "DONE"]

        def _fmt_task(t: dict[str, Any]) -> str:
            due = (str(t.get("due_date") or "未设置"))[:16]
            return (
                f"- **#{t.get('id')}** {t.get('title')} "
                f"（`{t.get('status')}` · `{t.get('priority')}` · 截止 `{due}`）"
            )

        red_md = (
            "\n".join(_fmt_task(t) for t in overdue_tasks)
            if overdue_tasks
            else "- 本周无已逾期红灯任务。"
        )
        active_md = (
            "\n".join(_fmt_task(t) for t in active_tasks)
            if active_tasks
            else "- 当前无进行中/待办任务。"
        )
        done_md = (
            "\n".join(_fmt_task(t) for t in done_tasks)
            if done_tasks
            else "- 暂无已完成任务记录。"
        )
        docs_md = (
            "\n".join(f"- `[doc:{h.get('slug')}]` {h.get('title')}" for h in hits)
            if hits
            else "- `[doc:labflow-architecture]` LabFlow 架构文档"
        )

        answer = (
            "## 📋 AI-02 课题组本周进展与风险预警周报\n\n"
            f"> 数据源：`{tasks_res.get('mode', 'sandbox')}` · 共扫描 **{len(tasks)}** 项可见任务"
            f"（红灯已逾期 **{len(overdue_tasks)}** 项 / "
            f"推进中 **{len(active_tasks)}** 项 / 已完成 **{len(done_tasks)}** 项）\n\n"
            "### 1. 🔴 已逾期风险项（优先处置）\n\n"
            f"{red_md}\n\n"
            "### 2. 🟡 进行中与近期计划\n\n"
            f"{active_md}\n\n"
            "### 3. 🟢 已完成事项\n\n"
            f"{done_md}\n\n"
            "### 4. 📚 关联知识库参考\n\n"
            f"{docs_md}\n\n"
            "### 5. 下一步行动建议\n\n"
            "- 优先清理或重排红灯逾期任务（如需删除请通过 HITL 安全审批卡片确认）；\n"
            "- 结合 `wiki-compiler` 定期把课题组新文档沉淀至互链 LLM Wiki。"
        )
        return LLMResponse(content=answer, finish_reason="stop", model=self.model_name)

    async def close(self) -> None:
        return None
