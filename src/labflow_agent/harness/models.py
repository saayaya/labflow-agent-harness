"""Agent Harness 核心领域模型（Pydantic v2 严格校验）。"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

RiskLevel = Literal["READ", "WRITE", "DANGEROUS"]
RunStatus = Literal["PENDING", "RUNNING", "WAITING_APPROVAL", "COMPLETED", "FAILED"]
ApprovalStatus = Literal["PENDING", "APPROVED", "REJECTED", "EXPIRED", "CONSUMED"]
ApprovalSource = Literal["harness", "mcp_stdio"]


class ToolCall(BaseModel):
    id: str
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)


class LLMMessage(BaseModel):
    role: Literal["system", "user", "assistant", "tool"]
    content: str = ""
    tool_calls: list[ToolCall] = Field(default_factory=list)
    tool_call_id: str | None = None
    name: str | None = None


class LLMResponse(BaseModel):
    content: str = ""
    tool_calls: list[ToolCall] = Field(default_factory=list)
    finish_reason: str = "stop"
    model: str = "demo"


class AgentStatusBar(BaseModel):
    step: int
    max_steps: int
    remaining_budget: int
    consecutive_errors: int
    max_consecutive_errors: int
    loaded_skills: list[str] = Field(default_factory=list)
    pending_todo: str
    now_beijing: str

    def render_xml(self) -> str:
        skills_str = ", ".join(self.loaded_skills) if self.loaded_skills else "none"
        return (
            "<agent_status>\n"
            f"step: {self.step}/{self.max_steps} | "
            f"remaining_tool_budget: {self.remaining_budget} | "
            f"consecutive_errors: {self.consecutive_errors}/{self.max_consecutive_errors}\n"
            f"loaded_skills: [{skills_str}]\n"
            f"pending_todo: {self.pending_todo}\n"
            f"current_time_beijing: {self.now_beijing}\n"
            "</agent_status>"
        )


class HitlApprovalRecord(BaseModel):
    id: str
    run_id: str | None = None
    source: ApprovalSource
    tool_name: str
    args: dict[str, Any]
    args_hash: str
    preview: dict[str, Any]
    status: ApprovalStatus
    expires_at: str
    decided_at: str | None = None
    created_at: str


class AuditLogRecord(BaseModel):
    id: int
    run_id: str | None = None
    tool_name: str
    risk_level: RiskLevel
    action: str
    detail: dict[str, Any]
    created_at: str


class RunEventRecord(BaseModel):
    seq: int
    run_id: str
    event_type: str
    payload: dict[str, Any]
    created_at: str


class RunStepRecord(BaseModel):
    id: int
    run_id: str
    step_index: int
    role: str
    thought: str | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    tool_args: dict[str, Any] | None = None
    tool_result_raw: str | None = None
    tool_result_compressed: str | None = None
    status_bar_snapshot: str | None = None
    created_at: str


class RunSummary(BaseModel):
    id: str
    session_id: str
    user_prompt: str
    status: RunStatus
    llm_mode: str
    labflow_mode: str
    step_count: int
    max_steps: int
    loaded_skills: list[str] = Field(default_factory=list)
    final_answer: str | None = None
    error_msg: str | None = None
    created_at: str
    updated_at: str


class RunDetail(RunSummary):
    consecutive_errors: int = 0
    pending_tool_call_id: str | None = None
    pending_tool_name: str | None = None
    pending_tool_args: dict[str, Any] | None = None
    pending_approval: HitlApprovalRecord | None = None
    steps: list[RunStepRecord] = Field(default_factory=list)
    events_count: int = 0
    last_seq: int = 0
