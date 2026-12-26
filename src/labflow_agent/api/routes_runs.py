"""Runs、零丢包 SSE 流（支持 Last-Event-ID / after_seq 回放与去重）及 HITL 审批路由。"""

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


@router.get("/runs/{run_id}/stream")
async def stream_run_events(
    run_id: str,
    request: Request,
    after_seq: int = Query(default=0, ge=0),
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
) -> StreamingResponse:
    """
    零丢包 SSE 流式推送：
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
            start_seq = max(start_seq, int(cleaned_id))

    async def event_generator() -> AsyncIterator[str]:
        queue = mgr.event_bus.subscribe(run_id)
        last_sent = start_seq
        try:
            # 1) 回放 SQLite 持久化事件
            history = await mgr.engine.list_events_after(run_id, after_seq=start_seq)
            for ev in history:
                if ev.seq > last_sent:
                    yield _format_sse(ev)
                    last_sent = ev.seq
                    if ev.event_type in TERMINAL_EVENTS:
                        return

            # 若历史已处于终态，务必再次排空 seq > last_sent 避免首尾竞态漏帧
            current = await mgr.engine.get_run_detail(run_id)
            if current is not None and current.status in TERMINAL_STATUSES:
                tail = await mgr.engine.list_events_after(run_id, after_seq=last_sent)
                for t_ev in tail:
                    if t_ev.seq > last_sent:
                        yield _format_sse(t_ev)
                        last_sent = t_ev.seq
                return

            # 2) 实时流推送 + 15s 保活心跳
            while True:
                if await request.is_disconnected():
                    return
                try:
                    ev = await asyncio.wait_for(queue.get(), timeout=15.0)
                except TimeoutError:
                    check = await mgr.engine.get_run_detail(run_id)
                    if check is not None and check.status in TERMINAL_STATUSES:
                        tail = await mgr.engine.list_events_after(run_id, after_seq=last_sent)
                        for t_ev in tail:
                            yield _format_sse(t_ev)
                            last_sent = t_ev.seq
                        return
                    yield ": keepalive\n\n"
                    continue

                if ev.seq <= last_sent:
                    continue
                yield _format_sse(ev)
                last_sent = ev.seq
                if ev.event_type in TERMINAL_EVENTS:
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
    try:
        record = await mgr.hitl.decide_harness_approval(
            run_id=run_id,
            approval_id=body.approval_id,
            approve=True,
        )
    except GuardrailError as exc:
        if exc.emitted_event is not None:
            mgr.event_bus.publish(exc.emitted_event)
        raise
    mgr.schedule_resume(run_id, body.approval_id, approved=True)
    return {"ok": True, "data": record.model_dump()}


@router.post("/runs/{run_id}/reject")
async def reject_run_action(
    run_id: str,
    body: ApprovalDecisionRequest,
    request: Request,
) -> dict[str, Any]:
    mgr = _get_manager(request)
    try:
        record = await mgr.hitl.decide_harness_approval(
            run_id=run_id,
            approval_id=body.approval_id,
            approve=False,
        )
    except GuardrailError as exc:
        if exc.emitted_event is not None:
            mgr.event_bus.publish(exc.emitted_event)
        raise
    mgr.schedule_resume(run_id, body.approval_id, approved=False)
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
            "notice": "该一次性令牌仅展示这一次，请将其提供给外部 MCP 宿主完成 Phase 2 调用。",
        },
    }
