"""LabFlow 客户端统一领域模型、异常与协议接口。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Literal, Protocol

from pydantic import BaseModel, Field

BEIJING_TZ = timezone(timedelta(hours=8))
MAX_PRISMA_INT32 = 2_147_483_647

TaskStatus = Literal["TODO", "IN_PROGRESS", "DONE"]
TaskPriority = Literal["LOW", "MEDIUM", "HIGH"]


class LabFlowError(Exception):
    """与作业 1 RESTful API 错误信封对齐的统一异常。"""

    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


def normalize_iso_datetime(raw: str) -> str:
    """将日期或无时区时间戳规范为带时区 ISO-8601，确保严格通过作业 1 Zod isoDatetimeSchema。"""
    cleaned = raw.strip()
    if not cleaned:
        raise ValueError("时间字符串不能为空")
    if len(cleaned) == 10 and cleaned[4] == "-" and cleaned[7] == "-":
        dt = datetime.strptime(cleaned, "%Y-%m-%d").replace(
            hour=23, minute=59, second=0, tzinfo=BEIJING_TZ
        )
        return dt.isoformat()
    candidate = cleaned.replace("Z", "+00:00")
    dt = datetime.fromisoformat(candidate)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=BEIJING_TZ)
    return dt.isoformat()


class TeamItem(BaseModel):
    id: int
    code: str
    name: str
    location: str
    description: str = ""
    members_count: int = 0
    tasks_count: int = 0
    public_docs_count: int = 0


class TaskItem(BaseModel):
    id: int
    title: str
    description: str = ""
    status: TaskStatus
    priority: TaskPriority
    due_date: str | None = None
    team_id: int
    team_code: str = ""
    creator_id: int
    creator_name: str = ""
    assignee_id: int | None = None
    assignee_name: str | None = None
    updated_at: str = ""
    is_overdue: bool = False


class DocSummaryItem(BaseModel):
    id: int
    slug: str
    title: str
    excerpt: str = ""
    tags: list[str] = Field(default_factory=list)
    is_public: bool = True
    team_id: int
    team_code: str = ""
    author_id: int
    author_name: str = ""
    updated_at: str = ""


class DocDetailItem(DocSummaryItem):
    content_md: str = ""


class DeleteReceipt(BaseModel):
    deleted: bool = True
    id: int
    title: str


class LabFlowClient(Protocol):
    mode: Literal["sandbox", "live"]

    async def check_public_health(self) -> dict[str, object]: ...

    async def list_teams(self, q: str | None = None) -> list[TeamItem]: ...

    async def list_tasks(
        self,
        *,
        status: TaskStatus | None = None,
        priority: TaskPriority | None = None,
        overdue: bool = False,
        due_before: str | None = None,
        q: str | None = None,
        limit: int = 50,
    ) -> list[TaskItem]: ...

    async def get_task(self, task_id: int) -> TaskItem | None: ...

    async def create_task(
        self,
        *,
        title: str,
        description: str = "",
        priority: TaskPriority = "MEDIUM",
        due_date: str | None = None,
    ) -> TaskItem: ...

    async def update_task_status(
        self,
        *,
        task_id: int,
        status: TaskStatus,
    ) -> tuple[TaskItem | None, TaskItem]: ...

    async def delete_task(self, task_id: int) -> DeleteReceipt: ...

    async def list_docs(
        self,
        *,
        q: str | None = None,
        tag: str | None = None,
        limit: int = 50,
    ) -> list[DocSummaryItem]: ...

    async def get_doc(self, slug: str) -> DocDetailItem: ...

    async def close(self) -> None: ...
