"""Runs、持久化 SSE 流（支持 Last-Event-ID / after_seq 回放与去重）及 HITL 审批路由。"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

from fastapi import APIRouter, Header, Query, Request, status
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from labflow_agent.harness.guardrails import GuardrailError
from labflow_agent.harness.manager import RunManager
from labflow_agent.harness.models import RunEventRecord

router = APIRouter(prefix="/api/v1", tags=["Runs & HITL"])

TERMINAL_EVENTS = frozenset({"completed", "failed"})
TERMINAL_STATUSES = frozenset({"COMPLETED", "FAILED"})


class CreateRunRequest(BaseModel):
    prompt: str = Field(..., min_length=1, max_length=2000, description="用户任务指令")
    session_id: str = Field(default="default", max_length=64, description="会话分组标识")


class ApprovalDecisionRequest(BaseModel):
    approval_id: str = Field(..., min_length=4, max_length=64, description="待审批单 ID")


def _get_manager(request: Request) -> RunManager:
    mgr: RunManager = request.app.state.manager
    return mgr


def _format_sse(event: RunEventRecord) -> str:
    data = json.dumps(
        {
            "seq": event.seq,
            "run_id": event.run_id,
            "event_type": event.event_type,
            "payload": event.payload,
            "created_at": event.created_at,
        },
        ensure_ascii=False,
    )
    return f"id: {event.seq}\nevent: {event.event_type}\ndata: {data}\n\n"


@router.post("/runs", status_code=status.HTTP_201_CREATED)
async def create_run(body: CreateRunRequest, request: Request) -> dict[str, Any]:
    mgr = _get_manager(request)
    # 流式请求体到达期间可能发生热切换。在同步捕获模型及准入之前复核。
    settings = mgr.settings
    if (
        not settings.harness_api_key.get_secret_value()
        and (settings.labflow_mode == "live" or settings.llm_mode == "openai")
        and not request.state.operator_verified
    ):
        raise GuardrailError(403, "OPERATOR_REQUIRED", "真实服务需要操作者确认")
    summary = await mgr.start_run(body.prompt, session_id=body.session_id)
    return {"ok": True, "data": summary.model_dump()}


@router.get("/runs")
async def list_runs(
    request: Request,
    limit: int = Query(default=25, ge=1, le=100),
) -> dict[str, Any]:
    mgr = _get_manager(request)
    runs = await mgr.engine.list_runs(limit=limit)
    return {"ok": True, "data": [r.model_dump() for r in runs]}


@router.get("/runs/{run_id}")
async def get_run(run_id: str, request: Request) -> dict[str, Any]:
    mgr = _get_manager(request)
    detail = await mgr.engine.get_run_detail(run_id)
    if detail is None:
        raise GuardrailError(404, "RUN_NOT_FOUND", f"运行记录 {run_id} 不存在")
    return {"ok": True, "data": detail.model_dump()}


@router.get(
    "/runs/{run_id}/stream",
    response_class=StreamingResponse,
    responses={
        200: {
            "description": "按事件编号递增的 SSE 流，断线后可从已处理的编号继续。",
            "content": {
                "text/event-stream": {
                    "schema": {"type": "string"},
                    "example": (
                        'id: 17\nevent: completed\ndata: {"seq":17,"run_id":"run_demo",'
                        '"event_type":"completed","payload":{"final_answer":"已完成"},'
                        '"created_at":"2026-10-01T08:00:00+08:00"}\n\n'
                    ),
                }
            },
        }
    },
)
async def stream_run_events(
    run_id: str,
    request: Request,
    after_seq: int = Query(default=0, ge=0, le=2**63 - 1),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
) -> StreamingResponse:
    """
    持久化 SSE 流式推送：
    1. 先订阅 RunEventBus，再从 SQLite 回放 seq > start_seq 的历史事件；
    2. 严格按 seq 去重，跨 WAITING_APPROVAL 暂停与人工审批续跑保持不断流；
    3. 每 15s 发送 `: keepalive` 保活注释，终态（completed / failed）自然收尾。
    """
    mgr = _get_manager(request)
    initial = await mgr.engine.get_run_detail(run_id)
    if initial is None:
        raise GuardrailError(404, "RUN_NOT_FOUND", f"运行记录 {run_id} 不存在")

    start_seq = after_seq
    if last_event_id:
        cleaned_id = last_event_id.strip()
        if cleaned_id.isascii() and cleaned_id.isdigit():
            if len(cleaned_id) > 19 or int(cleaned_id) >= 2**63:
                raise GuardrailError(400, "INVALID_CURSOR", "事件游标超出范围")
            start_seq = max(start_seq, int(cleaned_id))

    async def event_generator() -> AsyncIterator[str]:
        queue = mgr.event_bus.subscribe(run_id)
        last_sent = start_seq
        try:
            # 广播只负责唤醒。即使慢消费者队列已溢出，也按 SQLite 水位从头补齐。
            while True:
                if await request.is_disconnected():
                    return
                history = await mgr.engine.list_events_after(run_id, after_seq=last_sent)
                for ev in history:
                    if ev.seq <= last_sent:
                        continue
                    yield _format_sse(ev)
                    last_sent = ev.seq
                    if ev.event_type in TERMINAL_EVENTS:
                        return
                if initial.status in TERMINAL_STATUSES:
                    return
                try:
                    while (await asyncio.wait_for(queue.get(), timeout=15.0)).seq <= last_sent:
                        pass
                except TimeoutError:
                    yield ": keepalive\n\n"
                    # 不依赖进程内通知，心跳后重新读取，即使提交后发布前服务被打断。
                    current = await mgr.engine.get_run_detail(run_id)
                    if current is None or (
                        current.status in TERMINAL_STATUSES and current.last_seq <= last_sent
                    ):
                        return
        finally:
            mgr.event_bus.unsubscribe(run_id, queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream; charset=utf-8",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.post("/runs/{run_id}/approve")
async def approve_run_action(
    run_id: str,
    body: ApprovalDecisionRequest,
    request: Request,
) -> dict[str, Any]:
    mgr = _get_manager(request)
    record = await mgr.decide_and_resume(run_id, body.approval_id, approved=True)
    return {"ok": True, "data": record.model_dump()}


@router.post("/runs/{run_id}/reject")
async def reject_run_action(
    run_id: str,
    body: ApprovalDecisionRequest,
    request: Request,
) -> dict[str, Any]:
    mgr = _get_manager(request)
    record = await mgr.decide_and_resume(run_id, body.approval_id, approved=False)
    return {"ok": True, "data": record.model_dump()}


@router.get("/approvals")
async def list_approvals(
    request: Request,
    status_filter: str | None = Query(default=None, alias="status"),
    limit: int = Query(default=30, ge=1, le=100),
) -> dict[str, Any]:
    mgr = _get_manager(request)
    items = await mgr.hitl.list_approvals(status=status_filter, limit=limit)
    return {"ok": True, "data": [a.model_dump() for a in items]}


@router.post("/approvals/{approval_id}/issue-token")
async def issue_mcp_token(approval_id: str, request: Request) -> dict[str, Any]:
    """带外人工签发接口：供操作者在控制台为外部 MCP stdio 待审批单一次性发令。"""
    mgr = _get_manager(request)
    record, raw_token = await mgr.hitl.issue_mcp_confirm_token(approval_id)
    await mgr.audit.log(
        run_id=None,
        tool_name=record.tool_name,
        risk_level="DANGEROUS",
        action="MCP_TOKEN_ISSUED",
        detail={"approval_id": record.id, "channel": "web_console"},
    )
    return {
        "ok": True,
        "data": {
            "approval": record.model_dump(),
            "confirm_token": raw_token,
            "notice": "仅可信宿主可在模型上下文外注入此令牌，不可发送到聊天或日志。",
        },
    }
