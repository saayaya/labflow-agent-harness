"""对接作业 1 LabFlow Web (/api/v1/*) 的实机 HTTP 适配器。"""

from __future__ import annotations

import asyncio
import hashlib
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
    web_text,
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
    - 适配作业 1 真实契约（游标分页、按 ID 读取与按版本删除、camelCase 映射）。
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
        self._subject: tuple[object, ...] = ()
        self._token: str | None = None
        self._login_lock = asyncio.Lock()
        self._transport = transport
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            follow_redirects=False,
            timeout=httpx.Timeout(15.0, connect=5.0),
            transport=transport,
        )

    def authority(self) -> str:
        """非秘密指纹。切换后端或登录主体后，原审批与缓存立即失效。"""
        principal = self._email.strip().casefold()
        identity = f"live|{self._base_url}|{principal}|{self._subject}"
        return hashlib.sha256(identity.encode()).hexdigest()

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
            user = payload.get("user")
            if isinstance(user, dict):
                self._subject = (user.get("id"), user.get("teamId"), user.get("role"))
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

        if not res.is_success or not isinstance(body, dict) or body.get("ok") is not True:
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
        expected_updated_at: str | None = None,
        page_meta: dict[str, Any] | None = None,
    ) -> Any:
        headers: dict[str, str] = {}
        if expected_updated_at is not None:
            headers["X-Expected-Updated-At"] = expected_updated_at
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
                original_scope = self.authority()
                new_token = await self._login(failed_token=used_token)
                if original_scope != self.authority():
                    raise LabFlowError(409, "SUBJECT_CHANGED", "登录主体或角色变更，请重新提交")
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

        payload = self._unwrap(res)
        if page_meta is not None:
            meta = res.json().get("meta")
            if isinstance(meta, dict):
                page_meta.update(meta)
        return payload

    async def _pages(
        self, path: str, params: dict[str, str], *, limit: int | None, auth: bool = True
    ) -> list[dict[str, Any]]:
        """limit 为返回上限。None 表示完整汇总，异常或不连续的页禁止作为完整快照。"""
        items: list[dict[str, Any]] = []
        seen: set[str] = set()
        ids: set[int] = set()
        total: int | None = None
        while True:
            params["limit"] = str(100 if limit is None else min(100, max(1, limit - len(items))))
            meta: dict[str, Any] = {}
            batch = await self._request("GET", path, params=params, auth=auth, page_meta=meta)
            if not isinstance(batch, list):
                raise LabFlowError(502, "INVALID_PAGE", "列表响应不是数组")
            if type(meta.get("total")) is int:
                if total is not None and total != meta["total"]:
                    raise LabFlowError(409, "PAGE_CHANGED", "分页期间列表发生变化，请重新读取")
                total = meta["total"]
            for item in batch:
                if not isinstance(item, dict) or type(item.get("id")) is not int:
                    raise LabFlowError(502, "INVALID_PAGE", "列表条目缺少合法 ID")
                if item["id"] in ids:
                    raise LabFlowError(409, "PAGE_CHANGED", "出现重复条目，请重新读取")
                ids.add(item["id"])
                items.append(item)
            if limit is not None and len(items) >= limit:
                return items[:limit]
            cursor = meta.get("nextCursor")
            if cursor is None:
                if limit is None and len(batch) == 100 and "nextCursor" not in meta:
                    raise LabFlowError(502, "INCOMPLETE_PAGE", "缺少完整分页元数据，请更新 Web")
                if meta.get("hasMore") or (total is not None and len(items) != total):
                    raise LabFlowError(502, "INCOMPLETE_PAGE", "分页响应不完整")
                return items
            if not isinstance(cursor, str) or not cursor or cursor in seen or not batch:
                raise LabFlowError(502, "INVALID_PAGE", "无效或重复的分页游标")
            seen.add(cursor)
            params["cursor"] = cursor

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
        query = web_text(q or "", "q")
        params = {"q": query} if query else None
        data = await self._pages("/api/v1/teams", params or {}, limit=None, auth=False)
        items: list[TeamItem] = []
        for raw in data:
            counts = raw["counts"] if isinstance(raw.get("counts"), dict) else {}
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
        limit: int | None = 50,
    ) -> list[TaskItem]:
        params: dict[str, str] = {}
        if status:
            params["status"] = status
        if priority:
            params["priority"] = priority
        if overdue:
            params["overdue"] = "true"
        if due_before:
            params["dueBefore"] = normalize_iso_datetime(due_before)
        if query := web_text(q or "", "q"):
            params["q"] = query

        data = await self._pages("/api/v1/tasks", params, limit=limit)
        return [_parse_task(r) for r in data]

    async def get_task(self, task_id: int) -> TaskItem | None:
        try:
            item = _parse_task(await self._request("GET", f"/api/v1/tasks/{task_id}"))
        except LabFlowError as exc:
            if exc.status_code == 404:
                return None
            raise
        if item.id != task_id:
            raise LabFlowError(502, "INVALID_TASK", "返回任务与请求 ID 不符")
        return item

    async def create_task(
        self,
        *,
        title: str,
        description: str = "",
        priority: TaskPriority = "MEDIUM",
        due_date: str | None = None,
    ) -> TaskItem:
        body: dict[str, Any] = {
            "title": web_text(title, "title"),
            "description": web_text(description, "description"),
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
        after = _parse_task(data)
        if after.id != task_id or after.status != status:
            raise LabFlowError(502, "INVALID_RECEIPT", "任务更新回执与请求不符")
        return before, after

    async def delete_task(
        self, task_id: int, *, expected_updated_at: str | None = None
    ) -> DeleteReceipt:
        data = await self._request(
            "DELETE", f"/api/v1/tasks/{task_id}", expected_updated_at=expected_updated_at
        )
        if (
            not isinstance(data, dict)
            or data.get("deleted") is not True
            or data.get("id") != task_id
        ):
            raise LabFlowError(502, "INVALID_RECEIPT", "删除回执缺失或与目标不符")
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
        limit: int | None = 50,
    ) -> list[DocSummaryItem]:
        params: dict[str, str] = {}
        if query := web_text(q or "", "q"):
            params["q"] = query
        if tag_filter := web_text(tag or "", "tag"):
            params["tag"] = tag_filter
        data = await self._pages("/api/v1/docs", params, limit=limit)
        return [_parse_doc_summary(r) for r in data]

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
