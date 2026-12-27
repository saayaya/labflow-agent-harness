"""LabFlow 客户端统一领域模型、异常与协议接口。"""

from __future__ import annotations

import re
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


# ECMAScript String.trim() 的空白集合，包含 BOM，不使用 Python 额外的控制空白。
_JS_TRIM = (
    "\t\n\v\f\r \u00a0\ufeff\u1680\u2000\u2001\u2002\u2003\u2004\u2005"
    "\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
)
_TEXT_LIMITS = {"title": (2, 120), "description": (0, 2000), "q": (0, 100), "tag": (0, 24)}


def web_text(raw: str, field_name: str) -> str:
    """与 Web 的 Zod 和 URL 参数校验统一，先去首尾空白，再按 UTF-16 代码单元计数。"""
    cleaned = raw.strip(_JS_TRIM)
    minimum, maximum = _TEXT_LIMITS[field_name]
    if not minimum <= len(cleaned.encode("utf-16-le")) // 2 <= maximum:
        raise ValueError(f"{field_name} 长度须为 {minimum}–{maximum} 个 UTF-16 代码单元")
    return cleaned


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
    # fromisoformat 会把 +08:90 自动进位，先按与 Web 一致的偏移范围校验。
    if not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]{1,6})?)?"
        r"(Z|[+-](?:[01][0-9]|2[0-3]):?[0-5][0-9])?",
        cleaned,
    ):
        raise ValueError("需要有效的 ISO 8601 日期时间及合法时区偏移")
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

    def authority(self) -> str: ...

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
        limit: int | None = 50,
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

    async def delete_task(
        self, task_id: int, *, expected_updated_at: str | None = None
    ) -> DeleteReceipt: ...

    async def list_docs(
        self,
        *,
        q: str | None = None,
        tag: str | None = None,
        limit: int | None = 50,
    ) -> list[DocSummaryItem]: ...

    async def get_doc(self, slug: str) -> DocDetailItem: ...

    async def close(self) -> None: ...
