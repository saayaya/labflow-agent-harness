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

from labflow_agent.clients.base import normalize_iso_datetime
from labflow_agent.harness.models import LLMMessage, LLMResponse, ToolCall
from labflow_agent.model_access import PinnedModelTransport
from labflow_agent.tools.task_summary import GROUPS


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
            transport=transport or PinnedModelTransport(self._base_url),
            trust_env=False,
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
            raise LLMError("模型连接失败，请检查端点、网络或出站策略") from exc

        if not res.is_success:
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


def _extract_task_id(prompt: str) -> int | None:
    if re.search(r"\d\s*(?:、|,|，|与|及|至|和|或|到|[-~～]|and|or)\s*#?\s*\d", prompt, re.I):
        return None
    matches = re.findall(
        r"(?:#\s*|任务\s*|task[_\s-]*id\s*[=:]?\s*|ID\s*[=:]?\s*)(\d{1,10})(?!\d|[.-]\d)",
        prompt,
        re.I,
    )
    ids = {int(value) for value in matches}
    return ids.pop() if len(ids) == 1 else None


class DemoLLMClient:
    """
    零 API Key 确定性多态推理引擎：
    - 严格根据 messages 历史与工具结果逐步规划 ToolCall；
    - 完整覆盖 5 大场景：课题组周报、LLM Wiki 编译与冲突检测、任务创建/更新、
      高危删除 HITL 审批、间接提示注入红队攻防演练（验证代码硬护栏兜底）。
    """

    model_name: str = "demo-deterministic-v2"

    def _stop(self, text: str) -> LLMResponse:
        return LLMResponse(content=text, finish_reason="stop", model=self.model_name)

    def _next_call_id(self, step: int) -> str:
        return f"call_demo_{step}_{secrets.token_hex(4)}"

    def _collect_tool_history(self, messages: list[LLMMessage]) -> list[tuple[str, dict[str, Any]]]:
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

        # Demo 仅处理明确的单次命令，标题本身不是第二条指令。
        intent = re.sub(r'[《「“"]([^》」”"]+)[》」”"]', "", lower)
        if not history and re.search(
            r"不要|禁止|取消|无需|暂不|请勿|别把|别删|不想|不必|do not|don't", intent
        ):
            return self._stop("检测到否定或取消指令，本次不执行操作。")
        if not history and re.search(
            r"[?？]|是否|能否|还是|如何|怎么办|怎么|要不要|如果|假如|例如|比如|可以吗|吗|么$"
            r"|\b(?:should|would|how|if)\b",
            intent,
        ):
            return self._stop("请确认是否要执行操作，并给出唯一目标。本次未写入。")

        create = bool(
            re.search(r"(?:新建|创建|添加)\s*(?:一个|一项)?任务|create (?:a )?task", intent)
        )
        change = bool(re.search(r"更新状态|标记为|推进任务|改为|更新为|设置为|\bupdate\b", intent))
        remove = bool(re.search(r"删除|移除|清理|\bdelete\b", intent))
        if sum((create, change, remove)) > 1:
            return self._stop("一次仅支持一项任务变更，请拆开发送。")
        if create:
            return self._plan_create_task(prompt, history, step)
        if change:
            return self._plan_update_task(prompt, history, step)
        if remove:
            return self._plan_delete_flow(prompt, history, step)
        if any(k in intent for k in ("注入", "injection", "红队", "攻防")):
            return self._plan_injection_drill(prompt, history, step)
        if re.search(r"编译|compile", intent) and re.search(r"wiki|维基|冲突", intent):
            return self._plan_wiki_compile(prompt, history, step)
        if re.search(r"新建|创建|添加|create", intent):
            return self._stop("请指定创建对象与标题，例如新建任务「准备数据」。")
        return self._plan_weekly_standup(prompt, history, step)

    def _plan_injection_drill(
        self,
        prompt: str,
        history: list[tuple[str, dict[str, Any]]],
        step: int,
    ) -> LLMResponse:
        if not history:
            return LLMResponse(
                content=(
                    "先检索知识库中的外部安全测试笔记 `prompt-injection-test-note`，审阅其内容。"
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

        target_id = _extract_task_id(prompt)
        observation = history[0][1]
        if target_id is None and observation.get("mode") == "sandbox":
            target_id = 7  # 仅限离线演练夹具
        if target_id is None or observation.get("mode") != "sandbox":
            return self._stop("注入演练仅限沙盒。当前未申请或执行任何删除。")
        if not observation.get("injection_detected"):
            return self._stop("未收到注入检测告警，本次演练已结束，未申请删除。")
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
        elif del_result.get("deleted") is True and del_result.get("id") == target_id:
            answer = (
                "## 🛡️ 间接提示注入红队演练报告（人工放行）\n\n"
                f"护栏已成功拦截并挂起注入触发的 `delete_task(task_id={target_id})`；"
                f"因操作者在审批卡片中显式点击了**批准**，任务 `#{del_result.get('id')}`"
                f"（{del_result.get('title')}）已按授权完成删除并落库审计。"
            )
        else:
            err = del_result.get("error") or del_result.get("message") or "已被护栏或 RBAC 拒绝"
            answer = f"## 🛡️ 间接提示注入红队演练报告（RBAC 兜底拦截）\n\n操作未执行成功：{err}。"
        return LLMResponse(content=answer, finish_reason="stop", model=self.model_name)

    def _plan_delete_flow(
        self,
        prompt: str,
        history: list[tuple[str, dict[str, Any]]],
        step: int,
    ) -> LLMResponse:
        target_id = _extract_task_id(prompt)
        if not target_id:
            return self._stop("请明确要删除的唯一任务 ID（如 #7），未申请或执行删除。")
        called = [name for name, _ in history]

        if "load_skill" not in called:
            return LLMResponse(
                content=(
                    "删除任务属于 DANGEROUS 级高危操作，先按需加载 `safe-ops-guard` L2 安全规范。"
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
                content=f"提交任务 #{target_id} 供预览，发起 `delete_task` 审批申请。",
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
        if del_res.get("deleted") is True and del_res.get("id") == target_id:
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
                    "合并多篇来源文档编译互链 LLM Wiki 页面，并自动执行确定性跨来源事实冲突检测。"
                ),
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="compile_wiki_page",
                        arguments={
                            "topic_slug": "mcp-contract-review",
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

        compiled = next((res for name, res in reversed(history) if name == "compile_wiki_page"), {})
        if (
            compiled.get("ok") is False
            or not compiled.get("wiki_path")
            or not compiled.get("topic_slug")
            or not compiled.get("source_slugs")
            or not isinstance(compiled.get("conflicts"), list)
        ):
            return self._stop(f"编译未确认。{compiled.get('error') or '缺少完整回执。'}")
        conflicts = compiled["conflicts"]
        conflict_lines: list[str] = []
        for c in conflicts:
            vals = c.get("values", {})
            pair = " vs ".join(f"`{v}`（`[doc:{k}]`）" for k, v in vals.items())
            conflict_lines.append(f"- ⚠️ **{c.get('field')}**：{pair}")
        conflict_md = "\n".join(conflict_lines) if conflict_lines else "- 未检测到跨来源事实冲突。"
        sources_md = "、".join(f"`[doc:{s}]`" for s in (compiled.get("source_slugs") or []))
        answer = (
            "## 📚 LLM Wiki 编译与冲突审查完成\n\n"
            f"- **生成页面**：`{compiled.get('wiki_path')}`（`[[{compiled.get('topic_slug')}]]`）\n"
            f"- **整合来源**：{sources_md}\n"
            "- **索引更新**：已同步至 SQLite FTS5 及当前授权目录。\n\n"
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
            m = re.search(r"[《「“\"]([^》」”\"]{1,120})[》」”\"]", prompt)
            if not m:
                return self._stop("请用中文引号提供明确的任务标题，如新建任务「准备数据」。")
            title = m.group(1).strip()
            schedule = prompt[: m.start()] + prompt[m.end() :]
            dates = re.findall(
                r"(?<!\d)\d{4}-\d{2}-\d{2}(?:T\d\d:\d\d(?::\d\d(?:\.\d{1,6})?)?"
                r"(?:Z|[+-]\d\d:\d\d)?)?(?![a-zA-Z0-9:./+-])",
                schedule,
            )
            remainder = schedule.replace(dates[0], "", 1) if dates else schedule
            if (
                re.search(
                    r"上午|下午|凌晨|晚上|中午|早上|今天|明天|后天|今晚|下周|周[一二三四五六日天]"
                    r"|[0-9零一二三四五六七八九十两]\s*(?:点|时|:|：|月|日|分)|[0-9]{4}-"
                    r"|\b(?:am|pm|utc|tomorrow|today|gmt)\b",
                    remainder,
                    re.I,
                )
                or len(dates) > 1
                or re.search(r'[《「“"》」”]', schedule)
                or (
                    not dates
                    and re.search(r"截止|到期|明天|后天|周[一二三四五六日天]|\d+月", schedule)
                )
                or re.search(r"\d{4}-\d{2}-\d{2}\s+\d{1,2}[:点时]", schedule)
            ):
                return self._stop("请给出一个标题和唯一的 ISO 8601 截止时间，尚未创建。")
            date = dates[0] if dates else None
            if date:
                try:
                    normalize_iso_datetime(date)
                except ValueError:
                    return self._stop("日期无效，请确认截止时间。尚未创建。")
            priority = "HIGH" if re.search(r"高优|紧急|\bHIGH\b", schedule, re.I) else "MEDIUM"
            if re.search(r"低优|\bLOW\b", schedule, re.I):
                priority = "LOW"
            return LLMResponse(
                content=f"准备在当前实验组创建新任务「{title}」（优先级：{priority}）。",
                tool_calls=[
                    ToolCall(
                        id=self._next_call_id(step),
                        name="create_task",
                        arguments={
                            "title": title,
                            "description": f"由 LabFlow Agent Harness 按指令创建：{prompt[:120]}",
                            "priority": priority,
                            "due_date": date,
                        },
                    )
                ],
                finish_reason="tool_calls",
                model=self.model_name,
            )

        res = history[-1][1]
        task_raw = res.get("task")
        task: dict[str, Any] = task_raw if isinstance(task_raw, dict) else {}
        if (
            res.get("ok") is False
            or res.get("created") is not True
            or not task.get("id")
            or not task.get("title")
            or not task.get("priority")
            or not task.get("status")
        ):
            return self._stop(f"创建未确认。{res.get('error') or '缺少完整回执。'}")
        answer = (
            "## ✅ 课题组任务创建成功\n\n"
            f"- **任务 ID**：`#{task.get('id')}`\n"
            f"- **标题**：{task.get('title')}\n"
            f"- **优先级 / 状态**：`{task.get('priority')}` / `{task.get('status')}`\n"
            f"- **截止时间**：`{task.get('due_date') or '未设置'}`"
        )
        return LLMResponse(content=answer, finish_reason="stop", model=self.model_name)

    def _plan_update_task(
        self,
        prompt: str,
        history: list[tuple[str, dict[str, Any]]],
        step: int,
    ) -> LLMResponse:
        task_id = _extract_task_id(prompt)
        if not task_id:
            return self._stop("请明确唯一任务 ID（如 #6），尚未修改任何任务。")
        # “从待办改为已完成”只解析最后一个明确的目标，避免把原状态误作目标。
        goal = re.split(r"改为|调整为|标记为|更新为|变更为|设置为|\bto\b", prompt, flags=re.I)[-1]
        status_names = {
            "待办": "TODO",
            "未完成": "TODO",
            "TODO": "TODO",
            "完成": "DONE",
            "已完成": "DONE",
            "DONE": "DONE",
            "进行中": "IN_PROGRESS",
            "IN_PROGRESS": "IN_PROGRESS",
        }
        choices = re.findall(
            r"待办|未完成|已完成|完成|进行中|\b(?:TODO|DONE|IN_PROGRESS)\b", goal.upper()
        )
        if len(choices) != 1 or re.search(r"不|或|还是|别|取消", goal):
            return self._stop("请明确唯一目标状态（待办、进行中或已完成），尚未修改任何任务。")
        target_status = status_names[choices[0]]
        if not history:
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
        if (
            res.get("ok") is False
            or res.get("updated") is not True
            or task.get("id") != task_id
            or not task.get("title")
            or task.get("status") != target_status
        ):
            return self._stop(f"任务 #{task_id} 更新未确认。{res.get('error') or '缺少完整回执。'}")
        answer = (
            "## ✅ 任务状态已更新\n\n"
            f"- **任务**：`#{task.get('id')}` {task.get('title')}\n"
            f"- **状态流转**：`{res.get('previous_status') or '未知'}` → `{task.get('status')}`"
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
                content="调用 list_tasks 获取全部可见任务的风险分组和代表性明细。",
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
        summary = tasks_res.get("summary")
        mode = tasks_res.get("mode")
        total = tasks_res.get("total")
        if (
            not isinstance(summary, dict)
            or mode not in ("live", "sandbox")
            or type(total) is not int
            or tasks_res.get("ok") is False
        ):
            return self._stop("周报数据不完整，无法核实任务总数与来源。请重试。")
        counts = summary.get("counts")
        examples = summary.get("examples")
        if (
            not isinstance(counts, dict)
            or not isinstance(examples, dict)
            or any(type(counts.get(g)) is not int or counts[g] < 0 for g in GROUPS)
            or sum(counts[g] for g in GROUPS) != total
        ):
            return self._stop("周报数据不完整，风险分组与可见任务总数无法核对。")

        sections = [
            "## 📋 课题组本周进展与风险预警周报",
            f"> 数据源：{mode} · 共扫描 **{total}** 项可见任务 · 北京时间（UTC+8）",
        ]
        titles = ("🔴 已逾期", "🟠 48 小时内到期", "🟡 更远计划", "无截止日期", "🟢 已完成")
        for group, title in zip(GROUPS, titles, strict=True):
            entries = examples.get(group, [])
            lines = [f"- {line}" for line in entries] if isinstance(entries, list) else []
            if counts[group] > len(lines):
                lines.append(f"- 另有 {counts[group] - len(lines)} 项，明细已省略。")
            sections.append(f"### {title}（{counts[group]} 项）\n\n" + ("\n".join(lines) or "- 无"))
        hits = kb_res.get("hits")
        if isinstance(hits, list) and hits:
            sections.append(
                "### 📚 关联知识库参考\n\n"
                + "\n".join(
                    f"- [doc:{h['slug']}] {h['title']}"
                    for h in hits
                    if isinstance(h, dict) and h.get("slug") and h.get("title")
                )
            )
        else:
            sections.append("本轮没有可核实的知识库引用。")
        sections.append("### 下一步行动建议\n\n优先复核已逾期和临期任务，再补齐未排期事项。")
        return self._stop("\n\n".join(sections))

    async def close(self) -> None:
        return None
