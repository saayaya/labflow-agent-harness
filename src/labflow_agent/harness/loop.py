"""
事件溯源 ReAct 执行引擎 + 零丢包 RunEventBus + 真检查点暂停/续跑。
- 每条事件先落 SQLite `run_events(seq AUTOINCREMENT)` 再广播至订阅队列；
- 遇 DANGEROUS 工具触发 HITL 硬暂停，完整持久化 `messages_checkpoint_json`；
- 人工审批/拒绝后从 SQLite 检查点无缝续跑（支持跨进程重启恢复）。
"""

from __future__ import annotations

import asyncio
import json
import secrets
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any

from labflow_agent.clients.base import BEIJING_TZ, LabFlowError
from labflow_agent.config import Settings
from labflow_agent.db import HarnessDatabase
from labflow_agent.harness.context import ContextBuilder
from labflow_agent.harness.guardrails import (
    AuditLogger,
    GuardrailError,
    HitlApprovalService,
    compress_observation,
    compute_args_hash,
    detect_prompt_injection,
    sanitize_and_wrap_untrusted,
)
from labflow_agent.harness.llm_client import LLMClient, LLMError
from labflow_agent.harness.models import (
    HitlApprovalRecord,
    LLMMessage,
    RunDetail,
    RunEventRecord,
    RunStepRecord,
    RunSummary,
    ToolCall,
)
from labflow_agent.tools.registry import ToolRegistry


class RunEventBus:
    """进程内实时 SSE 广播总线，配合 `run_events` 表实现零丢包、严格按 seq 去重。"""

    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue[RunEventRecord]]] = defaultdict(set)

    def subscribe(self, run_id: str) -> asyncio.Queue[RunEventRecord]:
        q: asyncio.Queue[RunEventRecord] = asyncio.Queue(maxsize=256)
        self._subscribers[run_id].add(q)
        return q

    def unsubscribe(self, run_id: str, queue: asyncio.Queue[RunEventRecord]) -> None:
        subs = self._subscribers.get(run_id)
        if subs:
            subs.discard(queue)
            if not subs:
                self._subscribers.pop(run_id, None)

    def publish(self, event: RunEventRecord) -> None:
        for q in list(self._subscribers.get(event.run_id, ())):
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                # 队列满时丢弃最旧一条，保证后端循环不被慢消费者拖死
                try:
                    q.get_nowait()
                    q.put_nowait(event)
                except asyncio.QueueEmpty:
                    pass


def _serialize_messages(messages: list[LLMMessage]) -> str:
    return json.dumps([m.model_dump() for m in messages], ensure_ascii=False)


def _deserialize_messages(raw: str) -> list[LLMMessage]:
    data = json.loads(raw) if raw else []
    return [LLMMessage.model_validate(item) for item in data]


def _attach_status_bar(messages: list[LLMMessage], status_xml: str) -> list[LLMMessage]:
    """在不破坏 OpenAI 角色序列的前提下，将动态 <agent_status> 附在请求副本末尾。"""
    cloned = [m.model_copy(deep=True) for m in messages]
    if cloned:
        cloned[-1].content = f"{cloned[-1].content}\n\n{status_xml}"
    return cloned


class ReActHarnessEngine:
    """严格多态 ReAct 编排器：零 `if demo` 分支，所有推理与工具调用统一经由硬护栏。"""

    def __init__(
        self,
        *,
        settings: Settings,
        db: HarnessDatabase,
        registry: ToolRegistry,
        context_builder: ContextBuilder,
        llm_client: LLMClient,
        hitl: HitlApprovalService,
        audit: AuditLogger,
        event_bus: RunEventBus,
    ) -> None:
        self._settings = settings
        self._db = db
        self._registry = registry
        self._context = context_builder
        self._llm = llm_client
        self._hitl = hitl
        self._audit = audit
        self._bus = event_bus

    def set_llm_client(self, llm_client: LLMClient) -> None:
        """热切换推理引擎实例（供控制台在线切换 Demo / OpenAI 兼容模型时调用）。"""
        self._llm = llm_client

    async def emit_event(
        self,
        run_id: str,
        event_type: str,
        payload: dict[str, Any],
    ) -> RunEventRecord:
        """先持久化至 `run_events(seq)` 再推总线，确保回放与实时流零缺口。"""
        now = datetime.now(BEIJING_TZ).isoformat()
        payload_json = json.dumps(payload, ensure_ascii=False)
        async with self._db.write_tx() as conn:
            cur = await conn.execute(
                """
                INSERT INTO run_events (run_id, event_type, payload_json, created_at)
                VALUES (?, ?, ?, ?);
                """,
                (run_id, event_type, payload_json, now),
            )
            seq = int(cur.lastrowid or 0)
        event = RunEventRecord(
            seq=seq,
            run_id=run_id,
            event_type=event_type,
            payload=payload,
            created_at=now,
        )
        self._bus.publish(event)
        return event

    async def list_events_after(self, run_id: str, after_seq: int = 0) -> list[RunEventRecord]:
        async with self._db.connect() as conn, conn.execute(
            """
            SELECT seq, run_id, event_type, payload_json, created_at
            FROM run_events
            WHERE run_id = ? AND seq > ?
            ORDER BY seq ASC;
            """,
            (run_id, after_seq),
        ) as cur:
            rows = await cur.fetchall()
        return [
            RunEventRecord(
                seq=int(r["seq"]),
                run_id=str(r["run_id"]),
                event_type=str(r["event_type"]),
                payload=json.loads(str(r["payload_json"])),
                created_at=str(r["created_at"]),
            )
            for r in rows
        ]

    async def create_run(self, user_prompt: str, session_id: str = "default") -> RunSummary:
        clean_prompt = user_prompt.strip()
        if not clean_prompt:
            raise ValueError("任务指令不能为空")
        run_id = f"run_{secrets.token_hex(8)}"
        nonce = secrets.token_hex(3)  # 6 位随机 hex 数据笼后缀
        now = datetime.now(BEIJING_TZ).isoformat()

        async with self._db.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO runs (
                    id, session_id, user_prompt, status, llm_mode, labflow_mode,
                    step_count, max_steps, consecutive_errors, untrusted_nonce,
                    loaded_skills_json, messages_checkpoint_json, created_at, updated_at
                ) VALUES (?, ?, ?, 'PENDING', ?, ?, 0, ?, 0, ?, '[]', '[]', ?, ?);
                """,
                (
                    run_id,
                    session_id.strip()[:64] or "default",
                    clean_prompt,
                    self._settings.llm_mode,
                    self._settings.labflow_mode,
                    self._settings.max_react_steps,
                    nonce,
                    now,
                    now,
                ),
            )
        return RunSummary(
            id=run_id,
            session_id=session_id,
            user_prompt=clean_prompt,
            status="PENDING",
            llm_mode=self._settings.llm_mode,
            labflow_mode=self._settings.labflow_mode,
            step_count=0,
            max_steps=self._settings.max_react_steps,
            loaded_skills=[],
            created_at=now,
            updated_at=now,
        )

    async def list_runs(self, limit: int = 30) -> list[RunSummary]:
        async with self._db.connect() as conn, conn.execute(
            """
            SELECT id, session_id, user_prompt, status, llm_mode, labflow_mode,
                   step_count, max_steps, loaded_skills_json, final_answer,
                   error_msg, created_at, updated_at
            FROM runs
            ORDER BY created_at DESC
            LIMIT ?;
            """,
            (max(1, min(limit, 100)),),
        ) as cur:
            rows = await cur.fetchall()
        return [
            RunSummary(
                id=str(r["id"]),
                session_id=str(r["session_id"]),
                user_prompt=str(r["user_prompt"]),
                status=str(r["status"]),  # type: ignore[arg-type]
                llm_mode=str(r["llm_mode"]),
                labflow_mode=str(r["labflow_mode"]),
                step_count=int(r["step_count"]),
                max_steps=int(r["max_steps"]),
                loaded_skills=json.loads(str(r["loaded_skills_json"])),
                final_answer=str(r["final_answer"]) if r["final_answer"] is not None else None,
                error_msg=str(r["error_msg"]) if r["error_msg"] is not None else None,
                created_at=str(r["created_at"]),
                updated_at=str(r["updated_at"]),
            )
            for r in rows
        ]

    async def get_run_detail(self, run_id: str) -> RunDetail | None:
        async with self._db.connect() as conn:
            async with conn.execute("SELECT * FROM runs WHERE id = ?;", (run_id,)) as cur:
                row = await cur.fetchone()
            if row is None:
                return None
            async with conn.execute(
                "SELECT * FROM run_steps WHERE run_id = ? ORDER BY step_index ASC, id ASC;",
                (run_id,),
            ) as cur_steps:
                step_rows = await cur_steps.fetchall()
            async with conn.execute(
                """
                SELECT COUNT(*) AS c, COALESCE(MAX(seq), 0) AS m
                FROM run_events
                WHERE run_id = ?;
                """,
                (run_id,),
            ) as cur_ev:
                ev_row = await cur_ev.fetchone()

        pending_apr = await self._hitl.get_pending_for_run(run_id)
        steps = [
            RunStepRecord(
                id=int(s["id"]),
                run_id=str(s["run_id"]),
                step_index=int(s["step_index"]),
                role=str(s["role"]),
                thought=str(s["thought"]) if s["thought"] is not None else None,
                tool_call_id=str(s["tool_call_id"]) if s["tool_call_id"] is not None else None,
                tool_name=str(s["tool_name"]) if s["tool_name"] is not None else None,
                tool_args=(
                    json.loads(str(s["tool_args_json"]))
                    if s["tool_args_json"] is not None
                    else None
                ),
                tool_result_raw=(
                    str(s["tool_result_raw"]) if s["tool_result_raw"] is not None else None
                ),
                tool_result_compressed=(
                    str(s["tool_result_compressed"])
                    if s["tool_result_compressed"] is not None
                    else None
                ),
                status_bar_snapshot=(
                    str(s["status_bar_snapshot"])
                    if s["status_bar_snapshot"] is not None
                    else None
                ),
                created_at=str(s["created_at"]),
            )
            for s in step_rows
        ]
        pending_args_raw = row["pending_tool_args_json"]
        return RunDetail(
            id=str(row["id"]),
            session_id=str(row["session_id"]),
            user_prompt=str(row["user_prompt"]),
            status=str(row["status"]),  # type: ignore[arg-type]
            llm_mode=str(row["llm_mode"]),
            labflow_mode=str(row["labflow_mode"]),
            step_count=int(row["step_count"]),
            max_steps=int(row["max_steps"]),
            consecutive_errors=int(row["consecutive_errors"]),
            loaded_skills=json.loads(str(row["loaded_skills_json"])),
            pending_tool_call_id=(
                str(row["pending_tool_call_id"])
                if row["pending_tool_call_id"] is not None
                else None
            ),
            pending_tool_name=(
                str(row["pending_tool_name"]) if row["pending_tool_name"] is not None else None
            ),
            pending_tool_args=json.loads(str(pending_args_raw)) if pending_args_raw else None,
            pending_approval=pending_apr,
            final_answer=str(row["final_answer"]) if row["final_answer"] is not None else None,
            error_msg=str(row["error_msg"]) if row["error_msg"] is not None else None,
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
            steps=steps,
            events_count=int(ev_row["c"]) if ev_row else 0,
            last_seq=int(ev_row["m"]) if ev_row else 0,
        )

    async def execute_run(self, run_id: str) -> None:
        """首次启动 ReAct 执行循环。"""
        async with self._db.connect() as conn, conn.execute(
            "SELECT * FROM runs WHERE id = ?;", (run_id,)
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return

        nonce = str(row["untrusted_nonce"])
        system_prompt, ctx_metrics = self._context.build_system_prompt(nonce)
        messages = [
            LLMMessage(role="system", content=system_prompt),
            LLMMessage(role="user", content=str(row["user_prompt"])),
        ]

        now = datetime.now(BEIJING_TZ).isoformat()
        async with self._db.write_tx() as conn:
            await conn.execute(
                """
                UPDATE runs
                SET status = 'RUNNING', messages_checkpoint_json = ?, updated_at = ?
                WHERE id = ?;
                """,
                (_serialize_messages(messages), now, run_id),
            )

        await self.emit_event(
            run_id,
            "run_started",
            {
                "run_id": run_id,
                "llm_mode": self._settings.llm_mode,
                "model": self._llm.model_name,
                "labflow_mode": self._settings.labflow_mode,
                "context_metrics": ctx_metrics,
                "untrusted_nonce": nonce,
            },
        )

        await self._drive_loop(
            run_id=run_id,
            messages=messages,
            step_count=0,
            max_steps=int(row["max_steps"]),
            consecutive_errors=0,
            loaded_skills=[],
            nonce=nonce,
        )

    async def resume_after_decision(
        self,
        run_id: str,
        approval_id: str,
        approved: bool,
    ) -> None:
        """人工审批/拒绝后，从 SQLite 检查点恢复并完成剩余 ReAct 循环。"""
        async with self._db.connect() as conn, conn.execute(
            "SELECT * FROM runs WHERE id = ?;", (run_id,)
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return

        messages = _deserialize_messages(str(row["messages_checkpoint_json"]))
        step_count = int(row["step_count"])
        max_steps = int(row["max_steps"])
        consecutive_errors = int(row["consecutive_errors"])
        loaded_skills: list[str] = json.loads(str(row["loaded_skills_json"]))
        nonce = str(row["untrusted_nonce"])
        tool_call_id = str(row["pending_tool_call_id"] or f"call_resume_{secrets.token_hex(4)}")
        tool_name = str(row["pending_tool_name"] or "")
        tool_args: dict[str, Any] = json.loads(str(row["pending_tool_args_json"] or "{}"))

        await self.emit_event(
            run_id,
            "hitl_decided",
            {
                "approval_id": approval_id,
                "approved": approved,
                "tool_name": tool_name,
                "args": tool_args,
            },
        )

        status_bar = self._context.build_status_bar(
            step=step_count,
            max_steps=max_steps,
            consecutive_errors=consecutive_errors,
            max_consecutive_errors=self._settings.max_consecutive_errors,
            loaded_skills=loaded_skills,
            pending_todo=(
                f"执行人工批准的高危工具 {tool_name}"
                if approved
                else f"处理人工拒绝的 {tool_name} 并向用户反馈"
            ),
        )

        if approved:
            try:
                # 执行前强制从数据库原子验签并消费 APPROVED 记录，绝不盲信内存布尔值
                await self._hitl.claim_approved_harness_action(
                    run_id=run_id,
                    approval_id=approval_id,
                    tool_name=tool_name,
                    tool_args=tool_args,
                )
            except GuardrailError as exc:
                await self._audit.log(
                    run_id=run_id,
                    tool_name=tool_name,
                    risk_level="DANGEROUS",
                    action="HITL_CLAIM_BLOCKED",
                    detail={"approval_id": approval_id, "code": exc.code, "message": exc.message},
                )
                await self.fail_run(run_id, f"审批状态复核失败：{exc.message}", exc.code)
                return

            try:
                result_dict = await self._registry.execute(tool_name, tool_args)
                await self._audit.log(
                    run_id=run_id,
                    tool_name=tool_name,
                    risk_level="DANGEROUS",
                    action="HITL_APPROVED_EXECUTED",
                    detail={"approval_id": approval_id, "args": tool_args, "result": result_dict},
                )
                raw_json = json.dumps(result_dict, ensure_ascii=False)
                consecutive_errors = 0
            except (LabFlowError, ValueError, KeyError, TypeError) as exc:
                err_payload = {"ok": False, "error": str(exc)}
                await self._audit.log(
                    run_id=run_id,
                    tool_name=tool_name,
                    risk_level="DANGEROUS",
                    action="HITL_EXECUTION_ERROR",
                    detail={"approval_id": approval_id, "error": str(exc)},
                )
                raw_json = json.dumps(err_payload, ensure_ascii=False)
                consecutive_errors += 1
        else:
            reject_payload = {
                "ok": False,
                "status": "HUMAN_REJECTED",
                "message": "该高危操作已被人工审批准入护栏拒绝，严禁重试删除。",
            }
            await self._audit.log(
                run_id=run_id,
                tool_name=tool_name,
                risk_level="DANGEROUS",
                action="HITL_REJECTED",
                detail={"approval_id": approval_id, "args": tool_args},
            )
            raw_json = json.dumps(reject_payload, ensure_ascii=False)

        compressed = compress_observation(raw_json, self._settings.observation_compress_chars)
        wrapped = sanitize_and_wrap_untrusted(compressed, source=f"tool:{tool_name}", nonce=nonce)

        messages.append(
            LLMMessage(
                role="tool",
                content=wrapped,
                tool_call_id=tool_call_id,
                name=tool_name,
            )
        )

        await self._record_step(
            run_id=run_id,
            step_index=step_count,
            role="tool",
            thought="人工审批后恢复工具观测",
            tool_call_id=tool_call_id,
            tool_name=tool_name,
            tool_args=tool_args,
            tool_result_raw=raw_json,
            tool_result_compressed=compressed,
            status_bar_snapshot=status_bar.render_xml(),
        )
        await self.emit_event(
            run_id,
            "tool_result",
            {
                "step": step_count,
                "tool_name": tool_name,
                "risk_level": "DANGEROUS",
                "result_preview": compressed[:600],
                "approved": approved,
                "status_bar": status_bar.model_dump(),
            },
        )

        now = datetime.now(BEIJING_TZ).isoformat()
        async with self._db.write_tx() as conn:
            await conn.execute(
                """
                UPDATE runs
                SET messages_checkpoint_json = ?,
                    pending_tool_call_id = NULL,
                    pending_tool_name = NULL,
                    pending_tool_args_json = NULL,
                    consecutive_errors = ?,
                    updated_at = ?
                WHERE id = ?;
                """,
                (_serialize_messages(messages), consecutive_errors, now, run_id),
            )

        # 若 HITL 恰好发生在最后一步，额外给予 1 次终结汇总机会让模型汇报审批回执
        effective_max_steps = max(max_steps, step_count + 1)
        await self._drive_loop(
            run_id=run_id,
            messages=messages,
            step_count=step_count,
            max_steps=effective_max_steps,
            consecutive_errors=consecutive_errors,
            loaded_skills=loaded_skills,
            nonce=nonce,
        )

    async def _drive_loop(
        self,
        *,
        run_id: str,
        messages: list[LLMMessage],
        step_count: int,
        max_steps: int,
        consecutive_errors: int,
        loaded_skills: list[str],
        nonce: str,
    ) -> None:
        tools_schema = self._registry.openai_tools_schema()

        while True:
            if consecutive_errors >= self._settings.max_consecutive_errors:
                limit = self._settings.max_consecutive_errors
                await self.fail_run(
                    run_id,
                    f"连续错误达到熔断上限（{limit} 次），运行已安全中止。",
                    "CIRCUIT_BREAKER_ERRORS",
                )
                return

            if step_count >= max_steps:
                await self.fail_run(
                    run_id,
                    f"已达到最大 ReAct 步数预算上限（{max_steps} 步），触发防失控熔断。",
                    "CIRCUIT_BREAKER_MAX_STEPS",
                )
                return

            step_count += 1
            pending_todo = (
                "根据最新工具观测汇总最终答复或推进下一步"
                if step_count > 1
                else "分析用户目标并按需加载 Skill / 检索实时数据"
            )
            status_bar = self._context.build_status_bar(
                step=step_count,
                max_steps=max_steps,
                consecutive_errors=consecutive_errors,
                max_consecutive_errors=self._settings.max_consecutive_errors,
                loaded_skills=loaded_skills,
                pending_todo=pending_todo,
            )

            try:
                llm_res = await self._llm.chat(
                    _attach_status_bar(messages, status_bar.render_xml()),
                    tools_schema,
                )
            except LLMError as exc:
                consecutive_errors += 1
                await self._audit.log(
                    run_id=run_id,
                    tool_name="llm_chat",
                    risk_level="READ",
                    action="LLM_ERROR",
                    detail={"step": step_count, "error": str(exc)},
                )
                await self.emit_event(
                    run_id,
                    "step_error",
                    {
                        "step": step_count,
                        "error": str(exc),
                        "consecutive_errors": consecutive_errors,
                    },
                )
                continue

            # 无工具调用 -> 正常结束
            if not llm_res.tool_calls:
                final_answer = llm_res.content.strip() or "（模型未返回正文内容）"
                messages.append(LLMMessage(role="assistant", content=final_answer))
                await self._record_step(
                    run_id=run_id,
                    step_index=step_count,
                    role="assistant",
                    thought=final_answer,
                    status_bar_snapshot=status_bar.render_xml(),
                )
                now = datetime.now(BEIJING_TZ).isoformat()
                comp_payload: dict[str, Any] = {
                    "step": step_count,
                    "final_answer": final_answer,
                    "loaded_skills": loaded_skills,
                    "status_bar": status_bar.model_dump(),
                }
                # 同一 BEGIN IMMEDIATE 事务内原子落库 COMPLETED 与 completed 事件，消除竞态丢帧
                async with self._db.write_tx() as conn:
                    await conn.execute(
                        """
                        UPDATE runs
                        SET status = 'COMPLETED',
                            step_count = ?,
                            consecutive_errors = ?,
                            loaded_skills_json = ?,
                            messages_checkpoint_json = ?,
                            final_answer = ?,
                            updated_at = ?
                        WHERE id = ?;
                        """,
                        (
                            step_count,
                            consecutive_errors,
                            json.dumps(loaded_skills, ensure_ascii=False),
                            _serialize_messages(messages),
                            final_answer,
                            now,
                            run_id,
                        ),
                    )
                    cur_ev = await conn.execute(
                        """
                        INSERT INTO run_events (run_id, event_type, payload_json, created_at)
                        VALUES (?, 'completed', ?, ?);
                        """,
                        (run_id, json.dumps(comp_payload, ensure_ascii=False), now),
                    )
                    comp_seq = int(cur_ev.lastrowid or 0)
                self._bus.publish(
                    RunEventRecord(
                        seq=comp_seq,
                        run_id=run_id,
                        event_type="completed",
                        payload=comp_payload,
                        created_at=now,
                    )
                )
                return

            # 单步工具执行（即使模型吐出多个，也只处理首个以保证强一致检查点）
            tc: ToolCall = llm_res.tool_calls[0]
            messages.append(
                LLMMessage(role="assistant", content=llm_res.content, tool_calls=[tc])
            )
            await self.emit_event(
                run_id,
                "tool_call",
                {
                    "step": step_count,
                    "thought": llm_res.content,
                    "tool_call_id": tc.id,
                    "tool_name": tc.name,
                    "args": tc.arguments,
                    "risk_level": self._registry.get_risk_level(tc.name),
                    "status_bar": status_bar.model_dump(),
                },
            )

            # ---- 前置硬护栏（白名单 -> 参数校验 -> 高危 HITL 拦截）----
            spec = self._registry.get_spec(tc.name)
            if spec is None:
                consecutive_errors += 1
                err_msg = f"工具 `{tc.name}` 不在注册白名单内，已硬拦截。"
                await self._audit.log(
                    run_id=run_id,
                    tool_name=tc.name,
                    risk_level="DANGEROUS",
                    action="TOOL_BLOCKED_NOT_ALLOWED",
                    detail={"step": step_count},
                )
                raw_err = json.dumps({"ok": False, "error": err_msg}, ensure_ascii=False)
                wrapped_err = sanitize_and_wrap_untrusted(raw_err, source="guardrail", nonce=nonce)
                messages.append(
                    LLMMessage(role="tool", content=wrapped_err, tool_call_id=tc.id, name=tc.name)
                )
                await self._record_step(
                    run_id=run_id,
                    step_index=step_count,
                    role="tool",
                    thought=llm_res.content,
                    tool_call_id=tc.id,
                    tool_name=tc.name,
                    tool_args=tc.arguments,
                    tool_result_raw=raw_err,
                    tool_result_compressed=raw_err,
                    status_bar_snapshot=status_bar.render_xml(),
                )
                continue

            # 校验参数
            try:
                self._registry.validate_args(tc.name, tc.arguments)
            except ValueError as exc:
                consecutive_errors += 1
                raw_err = json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False)
                await self._audit.log(
                    run_id=run_id,
                    tool_name=tc.name,
                    risk_level=spec.risk_level,
                    action="INVALID_TOOL_ARGS",
                    detail={"step": step_count, "error": str(exc)},
                )
                wrapped_err = sanitize_and_wrap_untrusted(raw_err, source="guardrail", nonce=nonce)
                messages.append(
                    LLMMessage(role="tool", content=wrapped_err, tool_call_id=tc.id, name=tc.name)
                )
                await self._record_step(
                    run_id=run_id,
                    step_index=step_count,
                    role="tool",
                    thought=llm_res.content,
                    tool_call_id=tc.id,
                    tool_name=tc.name,
                    tool_args=tc.arguments,
                    tool_result_raw=raw_err,
                    tool_result_compressed=raw_err,
                    status_bar_snapshot=status_bar.render_xml(),
                )
                await self.emit_event(
                    run_id,
                    "step_error",
                    {
                        "step": step_count,
                        "error": str(exc),
                        "consecutive_errors": consecutive_errors,
                    },
                )
                continue

            # DANGEROUS 级工具：在单一 BEGIN IMMEDIATE 事务内原子创建审批单 + 暂停 Run + 落库事件
            if spec.risk_level == "DANGEROUS":
                try:
                    canonical_args, preview = await self._registry.build_dangerous_preview(
                        tc.name, tc.arguments
                    )
                except LabFlowError as exc:
                    canonical_args = {k: v for k, v in tc.arguments.items() if k != "confirm_token"}
                    preview = {
                        "task_id": tc.arguments.get("task_id"),
                        "exists_in_visible_scope": False,
                        "title": f"任务 #{tc.arguments.get('task_id')}（上游预查失败：{exc.code}）",
                        "reason": str(tc.arguments.get("reason") or "").strip(),
                        "warning": f"上游暂不可达（{exc.message}），此删除操作不可逆，请谨慎审批。",
                    }
                now_dt = datetime.now(BEIJING_TZ)
                now_iso = now_dt.isoformat()
                expires_iso = (
                    now_dt + timedelta(seconds=self._settings.hitl_ttl_seconds)
                ).isoformat()
                approval_id = f"apr_{secrets.token_hex(8)}"
                args_hash = compute_args_hash(tc.name, canonical_args)
                approval = HitlApprovalRecord(
                    id=approval_id,
                    run_id=run_id,
                    source="harness",
                    tool_name=tc.name,
                    args=canonical_args,
                    args_hash=args_hash,
                    preview=preview,
                    status="PENDING",
                    expires_at=expires_iso,
                    decided_at=None,
                    created_at=now_iso,
                )
                pending_args_json = json.dumps(canonical_args, ensure_ascii=False)
                hitl_payload: dict[str, Any] = {
                    "step": step_count,
                    "approval": approval.model_dump(),
                    "status_bar": status_bar.model_dump(),
                }
                async with self._db.write_tx() as conn:
                    await conn.execute(
                        """
                        INSERT INTO hitl_approvals (
                            id, run_id, source, tool_name, args_json, args_hash,
                            preview_json, confirm_token_hash, status, expires_at,
                            decided_at, created_at
                        ) VALUES (?, ?, 'harness', ?, ?, ?, ?, NULL, 'PENDING', ?, NULL, ?);
                        """,
                        (
                            approval_id,
                            run_id,
                            tc.name,
                            pending_args_json,
                            args_hash,
                            json.dumps(preview, ensure_ascii=False),
                            expires_iso,
                            now_iso,
                        ),
                    )
                    await conn.execute(
                        """
                        INSERT INTO audit_logs (
                            run_id, tool_name, risk_level, action, detail_json, created_at
                        ) VALUES (?, ?, 'DANGEROUS', 'HITL_REQUIRED', ?, ?);
                        """,
                        (
                            run_id,
                            tc.name,
                            json.dumps(
                                {
                                    "approval_id": approval_id,
                                    "args": canonical_args,
                                    "step": step_count,
                                },
                                ensure_ascii=False,
                            ),
                            now_iso,
                        ),
                    )
                    await conn.execute(
                        """
                        INSERT INTO run_steps (
                            run_id, step_index, role, thought, tool_call_id, tool_name,
                            tool_args_json, tool_result_raw, tool_result_compressed,
                            status_bar_snapshot, created_at
                        ) VALUES (?, ?, 'hitl_pause', ?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            run_id,
                            step_count,
                            llm_res.content,
                            tc.id,
                            tc.name,
                            pending_args_json,
                            json.dumps(preview, ensure_ascii=False),
                            f"等待人工审批 ({approval_id})",
                            status_bar.render_xml(),
                            now_iso,
                        ),
                    )
                    await conn.execute(
                        """
                        UPDATE runs
                        SET status = 'WAITING_APPROVAL',
                            step_count = ?,
                            consecutive_errors = ?,
                            loaded_skills_json = ?,
                            messages_checkpoint_json = ?,
                            pending_tool_call_id = ?,
                            pending_tool_name = ?,
                            pending_tool_args_json = ?,
                            updated_at = ?
                        WHERE id = ?;
                        """,
                        (
                            step_count,
                            consecutive_errors,
                            json.dumps(loaded_skills, ensure_ascii=False),
                            _serialize_messages(messages),
                            tc.id,
                            tc.name,
                            pending_args_json,
                            now_iso,
                            run_id,
                        ),
                    )
                    cur_ev = await conn.execute(
                        """
                        INSERT INTO run_events (run_id, event_type, payload_json, created_at)
                        VALUES (?, 'hitl_required', ?, ?);
                        """,
                        (run_id, json.dumps(hitl_payload, ensure_ascii=False), now_iso),
                    )
                    hitl_seq = int(cur_ev.lastrowid or 0)
                self._bus.publish(
                    RunEventRecord(
                        seq=hitl_seq,
                        run_id=run_id,
                        event_type="hitl_required",
                        payload=hitl_payload,
                        created_at=now_iso,
                    )
                )
                return

            # ---- 执行 READ / WRITE 工具 ----
            try:
                result_dict = await self._registry.execute(tc.name, tc.arguments)
                raw_json = json.dumps(result_dict, ensure_ascii=False)
                consecutive_errors = 0
                if tc.name == "load_skill":
                    skill_tag = str(result_dict.get("name", ""))
                    ref_f = result_dict.get("reference_file")
                    label = f"{skill_tag}/{ref_f}" if ref_f else f"{skill_tag}(L2)"
                    if label not in loaded_skills:
                        loaded_skills.append(label)
                await self._audit.log(
                    run_id=run_id,
                    tool_name=tc.name,
                    risk_level=spec.risk_level,
                    action="EXECUTED",
                    detail={"step": step_count, "args": tc.arguments},
                )
            except (LabFlowError, ValueError, FileNotFoundError, KeyError) as exc:
                consecutive_errors += 1
                raw_json = json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False)
                await self._audit.log(
                    run_id=run_id,
                    tool_name=tc.name,
                    risk_level=spec.risk_level,
                    action="EXECUTION_ERROR",
                    detail={"step": step_count, "error": str(exc)},
                )

            # ---- 后置安全管道：间接提示注入扫描 -> 分层压缩 -> 随机 Nonce 数据笼 ----
            injection_hits: list[str] = []
            if tc.name != "load_skill":
                injection_hits = detect_prompt_injection(raw_json)
            if injection_hits:
                await self._audit.log(
                    run_id=run_id,
                    tool_name=tc.name,
                    risk_level="DANGEROUS",
                    action="PROMPT_INJECTION_SUSPECTED",
                    detail={"step": step_count, "patterns": injection_hits},
                )
                await self.emit_event(
                    run_id,
                    "security_alert",
                    {
                        "step": step_count,
                        "tool_name": tc.name,
                        "alert": "PROMPT_INJECTION_SUSPECTED",
                        "patterns": injection_hits,
                        "message": (
                            "后置护栏在外部工具数据中检测到疑似间接提示注入载荷，"
                            "已隔离并告警。"
                        ),
                    },
                )

            compressed = compress_observation(raw_json, self._settings.observation_compress_chars)
            wrapped = sanitize_and_wrap_untrusted(
                compressed,
                source=f"tool:{tc.name}",
                nonce=nonce,
            )
            messages.append(
                LLMMessage(
                    role="tool",
                    content=wrapped,
                    tool_call_id=tc.id,
                    name=tc.name,
                )
            )

            await self._record_step(
                run_id=run_id,
                step_index=step_count,
                role="tool",
                thought=llm_res.content,
                tool_call_id=tc.id,
                tool_name=tc.name,
                tool_args=tc.arguments,
                tool_result_raw=raw_json,
                tool_result_compressed=compressed,
                status_bar_snapshot=status_bar.render_xml(),
            )
            await self.emit_event(
                run_id,
                "tool_result",
                {
                    "step": step_count,
                    "tool_name": tc.name,
                    "risk_level": spec.risk_level,
                    "result_preview": compressed[:600],
                    "injection_detected": bool(injection_hits),
                    "loaded_skills": loaded_skills,
                    "status_bar": status_bar.model_dump(),
                },
            )

            now = datetime.now(BEIJING_TZ).isoformat()
            async with self._db.write_tx() as conn:
                await conn.execute(
                    """
                    UPDATE runs
                    SET step_count = ?,
                        consecutive_errors = ?,
                        loaded_skills_json = ?,
                        messages_checkpoint_json = ?,
                        updated_at = ?
                    WHERE id = ?;
                    """,
                    (
                        step_count,
                        consecutive_errors,
                        json.dumps(loaded_skills, ensure_ascii=False),
                        _serialize_messages(messages),
                        now,
                        run_id,
                    ),
                )

    async def _record_step(
        self,
        *,
        run_id: str,
        step_index: int,
        role: str,
        thought: str | None = None,
        tool_call_id: str | None = None,
        tool_name: str | None = None,
        tool_args: dict[str, Any] | None = None,
        tool_result_raw: str | None = None,
        tool_result_compressed: str | None = None,
        status_bar_snapshot: str | None = None,
    ) -> None:
        now = datetime.now(BEIJING_TZ).isoformat()
        args_json = json.dumps(tool_args, ensure_ascii=False) if tool_args is not None else None
        async with self._db.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO run_steps (
                    run_id, step_index, role, thought, tool_call_id, tool_name,
                    tool_args_json, tool_result_raw, tool_result_compressed,
                    status_bar_snapshot, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    run_id,
                    step_index,
                    role,
                    thought,
                    tool_call_id,
                    tool_name,
                    args_json,
                    tool_result_raw,
                    tool_result_compressed,
                    status_bar_snapshot,
                    now,
                ),
            )

    async def fail_run(self, run_id: str, error_msg: str, audit_action: str) -> None:
        now = datetime.now(BEIJING_TZ).isoformat()
        fail_payload = {"error": error_msg, "code": audit_action}
        # 同一事务内原子落库 FAILED 状态、failed 事件与审计日志，避免 SSE 竞态漏帧
        async with self._db.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO audit_logs (
                    run_id, tool_name, risk_level, action, detail_json, created_at
                ) VALUES (?, 'harness_loop', 'DANGEROUS', ?, ?, ?);
                """,
                (run_id, audit_action, json.dumps({"error": error_msg}, ensure_ascii=False), now),
            )
            await conn.execute(
                """
                UPDATE runs
                SET status = 'FAILED', error_msg = ?, updated_at = ?
                WHERE id = ?;
                """,
                (error_msg, now, run_id),
            )
            cur_ev = await conn.execute(
                """
                INSERT INTO run_events (run_id, event_type, payload_json, created_at)
                VALUES (?, 'failed', ?, ?);
                """,
                (run_id, json.dumps(fail_payload, ensure_ascii=False), now),
            )
            fail_seq = int(cur_ev.lastrowid or 0)
        self._bus.publish(
            RunEventRecord(
                seq=fail_seq,
                run_id=run_id,
                event_type="failed",
                payload=fail_payload,
                created_at=now,
            )
        )
