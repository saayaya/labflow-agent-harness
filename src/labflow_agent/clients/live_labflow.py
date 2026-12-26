"""对接作业 1 LabFlow Web (/api/v1/*) 的实机 HTTP 适配器。"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any, Literal
from urllib.parse import quote

import httpx

from labflow_agent.clients.base import (
    BEIJING_TZ,
    DeleteReceipt,
    DocDetailItem,
    DocSummaryItem,
    LabFlowError,
    TaskItem,
    TaskPriority,
    TaskStatus,
    TeamItem,
    normalize_iso_datetime,
)


def _compute_overdue(due_date: str | None, status: str) -> bool:
    if not due_date or status == "DONE":
        return False
    try:
        dt = datetime.fromisoformat(due_date.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=BEIJING_TZ)
        return dt < datetime.now(BEIJING_TZ)
    except ValueError:
        return False


def _parse_task(raw: dict[str, Any]) -> TaskItem:
    team_raw = raw.get("team")
    team: dict[str, Any] = team_raw if isinstance(team_raw, dict) else {}
    creator_raw = raw.get("creator")
    creator: dict[str, Any] = creator_raw if isinstance(creator_raw, dict) else {}
    assignee_raw = raw.get("assignee")
    assignee: dict[str, Any] | None = assignee_raw if isinstance(assignee_raw, dict) else None
    due_val = raw.get("dueDate")
    status_val = str(raw.get("status", "TODO"))
    return TaskItem(
        id=int(raw["id"]),
        title=str(raw["title"]),
        description=str(raw.get("description") or ""),
        status=status_val,  # type: ignore[arg-type]
        priority=str(raw.get("priority", "MEDIUM")),  # type: ignore[arg-type]
        due_date=str(due_val) if due_val else None,
        team_id=int(raw["teamId"]),
        team_code=str(team.get("code") or ""),
        creator_id=int(raw["creatorId"]),
        creator_name=str(creator.get("name") or ""),
        assignee_id=int(raw["assigneeId"]) if raw.get("assigneeId") is not None else None,
        assignee_name=str(assignee.get("name")) if assignee and assignee.get("name") else None,
        updated_at=str(raw.get("updatedAt") or ""),
        is_overdue=_compute_overdue(str(due_val) if due_val else None, status_val),
    )


def _parse_doc_summary(raw: dict[str, Any]) -> DocSummaryItem:
    team_raw = raw.get("team")
    team: dict[str, Any] = team_raw if isinstance(team_raw, dict) else {}
    author_raw = raw.get("author")
    author: dict[str, Any] = author_raw if isinstance(author_raw, dict) else {}
    tags_raw = raw.get("tags")
    tags = [str(t) for t in tags_raw] if isinstance(tags_raw, list) else []
    return DocSummaryItem(
        id=int(raw["id"]),
        slug=str(raw["slug"]),
        title=str(raw["title"]),
        excerpt=str(raw.get("excerpt") or ""),
        tags=tags,
        is_public=bool(raw.get("isPublic", True)),
        team_id=int(raw["teamId"]),
        team_code=str(team.get("code") or ""),
        author_id=int(raw["authorId"]),
        author_name=str(author.get("name") or ""),
        updated_at=str(raw.get("updatedAt") or ""),
    )


class LiveLabFlowClient:
    """
    对接作业 1 LabFlow Web RESTful API 的生产级异步客户端：
    - 单飞 asyncio.Lock 获取并缓存 Bearer JWT（includeToken=true），防并发触发 429 限流；
    - 禁用重定向与 Cookie 持久化，杜绝令牌泄漏或双通道混用；
    - 适配作业 1 真实契约（无 GET /tasks/[id]、GET /docs/[slug] 拉全文、camelCase 映射）。
    """

    mode: Literal["sandbox", "live"] = "live"

    def __init__(
        self,
        *,
        base_url: str,
        email: str,
        password: str,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._email = email
        self._password = password
        self._token: str | None = None
        self._login_lock = asyncio.Lock()
        self._transport = transport
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            follow_redirects=False,
            timeout=httpx.Timeout(15.0, connect=5.0),
            transport=transport,
        )

    async def _login(self, *, failed_token: str | None = None) -> str:
        async with self._login_lock:
            # 单飞判定：若已有有效令牌，且（非刷新请求 或 已被其他协程抢先刷新）则直接复用
            if self._token and (failed_token is None or self._token != failed_token):
                return self._token
            # 使用独立一次性短连接登录，避免 Set-Cookie 污染主业务连接池
            async with httpx.AsyncClient(
                base_url=self._base_url,
                follow_redirects=False,
                timeout=httpx.Timeout(15.0, connect=5.0),
                transport=self._transport,
            ) as auth_client:
                try:
                    res = await auth_client.post(
                        "/api/v1/auth/login",
                        json={
                            "email": self._email,
                            "password": self._password,
                            "includeToken": True,
                        },
                    )
                except httpx.HTTPError as exc:
                    raise LabFlowError(
                        503,
                        "UPSTREAM_UNREACHABLE",
                        f"无法连接作业 1 登录接口 ({self._base_url}): {exc}",
                    ) from exc
            payload = self._unwrap(res)
            token = payload.get("token") if isinstance(payload, dict) else None
            if not isinstance(token, str) or not token:
                raise LabFlowError(502, "UPSTREAM_AUTH_ERROR", "作业 1 登录响应缺少 Bearer token")
            self._token = token
            return token

    def _unwrap(self, res: httpx.Response) -> Any:
        try:
            body = res.json()
        except Exception as exc:
            raise LabFlowError(
                res.status_code,
                "UPSTREAM_NON_JSON",
                f"作业 1 返回非 JSON 响应 (HTTP {res.status_code})",
            ) from exc

        if res.status_code == 429:
            retry_after = res.headers.get("retry-after", "稍后")
            err = body.get("error", {}) if isinstance(body, dict) else {}
            msg = str(err.get("message") or f"触发作业 1 限流，请 {retry_after} 秒后再试")
            raise LabFlowError(429, "TOO_MANY_REQUESTS", msg)

        if not isinstance(body, dict) or not body.get("ok"):
            err = body.get("error", {}) if isinstance(body, dict) else {}
            raise LabFlowError(
                res.status_code,
                str(err.get("code") or "UPSTREAM_ERROR"),
                str(err.get("message") or f"作业 1 请求失败 (HTTP {res.status_code})"),
            )
        return body.get("data")

    async def _request(
        self,
        method: str,
        path: str,
        *,
        auth: bool = True,
        params: dict[str, str] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> Any:
        headers: dict[str, str] = {}
        used_token: str | None = None
        if auth:
            used_token = await self._login()
            headers["Authorization"] = f"Bearer {used_token}"

        try:
            res = await self._client.request(
                method,
                path,
                params=params,
                json=json_body,
                headers=headers,
            )
        except httpx.HTTPError as exc:
            raise LabFlowError(
                503,
                "UPSTREAM_UNREACHABLE",
                f"无法连接作业 1 服务 ({self._base_url}): {exc}",
            ) from exc

        if auth and res.status_code == 401:
            try:
                err_body = res.json()
                err_code = str(err_body.get("error", {}).get("code", ""))
            except Exception:
                err_code = ""
            if err_code in ("TOKEN_EXPIRED", "UNAUTHORIZED"):
                new_token = await self._login(failed_token=used_token)
                headers["Authorization"] = f"Bearer {new_token}"
                try:
                    res = await self._client.request(
                        method,
                        path,
                        params=params,
                        json=json_body,
                        headers=headers,
                    )
                except httpx.HTTPError as exc:
                    raise LabFlowError(
                        503,
                        "UPSTREAM_UNREACHABLE",
                        f"作业 1 刷新令牌后重试失败 ({self._base_url}): {exc}",
                    ) from exc

        return self._unwrap(res)

    async def check_public_health(self) -> dict[str, object]:
        """仅访问作业 1 公开健康探针，绝不消耗登录限流额度。"""
        try:
            data = await self._request("GET", "/api/v1/health", auth=False)
            return {"mode": "live", "base_url": self._base_url, "reachable": True, "upstream": data}
        except LabFlowError as exc:
            return {
                "mode": "live",
                "base_url": self._base_url,
                "reachable": False,
                "error": exc.message,
            }

    async def list_teams(self, q: str | None = None) -> list[TeamItem]:
        params = {"q": q.strip()[:100]} if q and q.strip() else None
        data = await self._request("GET", "/api/v1/teams", auth=False, params=params)
        items: list[TeamItem] = []
        for raw in data if isinstance(data, list) else []:
            counts = raw.get("counts") if isinstance(raw.get("counts"), dict) else {}
            items.append(
                TeamItem(
                    id=int(raw["id"]),
                    code=str(raw["code"]),
                    name=str(raw["name"]),
                    location=str(raw.get("location") or ""),
                    description=str(raw.get("description") or ""),
                    members_count=int(counts.get("members") or 0),
                    tasks_count=int(counts.get("tasks") or 0),
                    public_docs_count=int(counts.get("publicDocs") or 0),
                )
            )
        return items

    async def list_tasks(
        self,
        *,
        status: TaskStatus | None = None,
        priority: TaskPriority | None = None,
        overdue: bool = False,
        due_before: str | None = None,
        q: str | None = None,
        limit: int = 50,
    ) -> list[TaskItem]:
        params: dict[str, str] = {"limit": str(max(1, min(limit, 100)))}
        if status:
            params["status"] = status
        if priority:
            params["priority"] = priority
        if overdue:
            params["overdue"] = "true"
        if due_before:
            params["dueBefore"] = normalize_iso_datetime(due_before)
        if q and q.strip():
            params["q"] = q.strip()[:100]

        data = await self._request("GET", "/api/v1/tasks", auth=True, params=params)
        return [_parse_task(r) for r in (data if isinstance(data, list) else [])]

    async def get_task(self, task_id: int) -> TaskItem | None:
        """作业 1 无 GET /api/v1/tasks/[id]，经由可见列表安全定位。"""
        tasks = await self.list_tasks(limit=100)
        for t in tasks:
            if t.id == task_id:
                return t
        return None

    async def create_task(
        self,
        *,
        title: str,
        description: str = "",
        priority: TaskPriority = "MEDIUM",
        due_date: str | None = None,
    ) -> TaskItem:
        body: dict[str, Any] = {
            "title": title.strip(),
            "description": description.strip(),
            "priority": priority,
            "dueDate": normalize_iso_datetime(due_date) if due_date else None,
        }
        data = await self._request("POST", "/api/v1/tasks", auth=True, json_body=body)
        return _parse_task(data)

    async def update_task_status(
        self,
        *,
        task_id: int,
        status: TaskStatus,
    ) -> tuple[TaskItem | None, TaskItem]:
        before = await self.get_task(task_id)
        data = await self._request(
            "PATCH",
            f"/api/v1/tasks/{task_id}",
            auth=True,
            json_body={"status": status},
        )
        return before, _parse_task(data)

    async def delete_task(self, task_id: int) -> DeleteReceipt:
        data = await self._request("DELETE", f"/api/v1/tasks/{task_id}", auth=True)
        return DeleteReceipt(
            deleted=bool(data.get("deleted", True)),
            id=int(data.get("id", task_id)),
            title=str(data.get("title", "")),
        )

    async def list_docs(
        self,
        *,
        q: str | None = None,
        tag: str | None = None,
        limit: int = 50,
    ) -> list[DocSummaryItem]:
        params: dict[str, str] = {"limit": str(max(1, min(limit, 100)))}
        if q and q.strip():
            params["q"] = q.strip()[:100]
        if tag and tag.strip():
            params["tag"] = tag.strip()[:24]
        data = await self._request("GET", "/api/v1/docs", auth=True, params=params)
        return [_parse_doc_summary(r) for r in (data if isinstance(data, list) else [])]

    async def get_doc(self, slug: str) -> DocDetailItem:
        safe_slug = quote(slug.strip(), safe="")
        data = await self._request("GET", f"/api/v1/docs/{safe_slug}", auth=True)
        summary = _parse_doc_summary(data)
        return DocDetailItem(
            **summary.model_dump(),
            content_md=str(data.get("contentMd") or ""),
        )

    async def close(self) -> None:
        await self._client.aclose()
