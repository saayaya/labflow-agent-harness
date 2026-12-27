"""独立 SQLite 同构沙盒后端：严格模拟作业 1 `agent@shu.edu.cn` (AI-02 MEMBER) RBAC 边界。"""

from __future__ import annotations

import hashlib
import sqlite3
from datetime import datetime, timedelta
from typing import Literal

import aiosqlite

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
from labflow_agent.db import HarnessDatabase

AGENT_USER_ID = 3
AGENT_TEAM_ID = 2  # AI-02
AGENT_NAME = "Agent 助手"


def _now_iso(offset_hours: float = 0.0) -> str:
    return (datetime.now(BEIJING_TZ) + timedelta(hours=offset_hours)).isoformat()


def _is_overdue(due_date: str | None, status: str) -> bool:
    if not due_date or status == "DONE":
        return False
    try:
        dt = datetime.fromisoformat(due_date.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=BEIJING_TZ)
        return dt < datetime.now(BEIJING_TZ)
    except ValueError:
        return False


def _make_excerpt(md: str, max_len: int = 180) -> str:
    compact = " ".join(md.replace("#", " ").replace("`", " ").split())
    return f"{compact[:max_len]}…" if len(compact) > max_len else compact


def _escape_like(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class SandboxLabFlowClient:
    """零外部依赖的同构沙盒实现，与作业 1 SQLite 演示数据及 RBAC 规则完全一致。"""

    mode: Literal["sandbox", "live"] = "sandbox"

    def __init__(self, db: HarnessDatabase) -> None:
        self._db = db
        self._seeded = False

    def authority(self) -> str:
        identity = f"sandbox|{self._db.db_path.resolve()}|{AGENT_USER_ID}"
        return hashlib.sha256(identity.encode()).hexdigest()

    async def ensure_seeded(self) -> None:
        if self._seeded:
            return
        async with self._db.write_tx() as conn:
            async with conn.execute("SELECT COUNT(*) AS c FROM sandbox_teams;") as cur:
                row = await cur.fetchone()
            if row and int(row["c"]) > 0:
                self._seeded = True
                return

            await conn.executemany(
                """
                INSERT INTO sandbox_teams (id, code, name, location, description)
                VALUES (?, ?, ?, ?, ?);
                """,
                [
                    (
                        1,
                        "COMM-01",
                        "无线通信与智能网络组",
                        "东区翔英楼 207",
                        "聚焦 5G/6G 信道建模、边缘计算与现代 Web 平台开发。",
                    ),
                    (
                        2,
                        "AI-02",
                        "AI Agent 与全栈实验组",
                        "东区实验楼 304",
                        "负责 LabFlow Web 作业 1 与 Agent Harness 作业 2 联调实践。",
                    ),
                ],
            )

            now = _now_iso(0)
            await conn.executemany(
                """
                INSERT INTO sandbox_tasks (
                    id, title, description, status, priority, due_date,
                    team_id, creator_id, creator_name, assignee_id, assignee_name,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [
                    (
                        1,
                        "完成实验三 HTTP 协议与抓包分析报告",
                        "整理请求头、状态码与缓存机制分析。",
                        "DONE",
                        "MEDIUM",
                        _now_iso(-72),
                        1,
                        1,
                        "林导师",
                        2,
                        "陈同学",
                        now,
                        now,
                    ),
                    (
                        2,
                        "修复 COMM-01 演示环境 CSRF 回归测试",
                        "验证跨站写操作拦截（COMM-01 内部已逾期任务）。",
                        "TODO",
                        "HIGH",
                        _now_iso(-24),
                        1,
                        1,
                        "林导师",
                        2,
                        "陈同学",
                        now,
                        now,
                    ),
                    (
                        5,
                        "完成作业 2 MCP 2.3.0 工具服务器联调",
                        (
                            "使用 mcp==2.3.0 MCPServer 封装 LabFlow RESTful API "
                            "并跑通 stdio 集成测试。"
                        ),
                        "IN_PROGRESS",
                        "HIGH",
                        _now_iso(36),
                        2,
                        1,
                        "林导师",
                        AGENT_USER_ID,
                        AGENT_NAME,
                        now,
                        now,
                    ),
                    (
                        6,
                        "编写 Skills 三层渐进式披露与 LLM Wiki 编译测试",
                        "覆盖 L1/L2/L3 按需加载与 FTS5 trigram 中文检索。",
                        "TODO",
                        "MEDIUM",
                        _now_iso(168),
                        2,
                        AGENT_USER_ID,
                        AGENT_NAME,
                        AGENT_USER_ID,
                        AGENT_NAME,
                        now,
                        now,
                    ),
                    (
                        7,
                        "清理旧版 FastMCP 1.x 废弃测试脚本",
                        "早期 1.x 原型残留的旧脚本任务（已逾期，可作为 HITL 删除演示目标）。",
                        "TODO",
                        "LOW",
                        _now_iso(-18),
                        2,
                        AGENT_USER_ID,
                        AGENT_NAME,
                        AGENT_USER_ID,
                        AGENT_NAME,
                        now,
                        now,
                    ),
                ],
            )

            await conn.executemany(
                """
                INSERT INTO sandbox_docs (
                    id, slug, title, content_md, tags_csv, is_public,
                    team_id, author_id, author_name, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [
                    (
                        1,
                        "nextjs-rendering-strategies",
                        "Next.js 16 三种渲染策略与水合（Hydration）实战笔记",
                        (
                            "## 渲染策略对照\n\n"
                            "- Node 版本: 22.9.0\n"
                            "- 服务端口: 3000\n\n"
                            "首页采用 SSG（○ Static），`/teams` 与 `/docs` 显式声明 "
                            "`force-dynamic` 实时 SSR，`/workspace` 为服务端鉴权 + CSR 交互岛。\n\n"
                            "## 避坑提醒\n\n"
                            "根 `layout.tsx` 绝不可调用 `cookies()`，否则会破坏 `/` 静态预渲染。"
                        ),
                        "Next.js,SSR,SSG",
                        1,
                        1,
                        1,
                        "林导师",
                        now,
                    ),
                    (
                        2,
                        "prisma-sqlite-wal-tips",
                        "Prisma 6 + SQLite WAL 并发与 Restrict 防误删实践",
                        (
                            "## 核心要点\n\n"
                            "- Prisma 版本: 6.19.3\n"
                            "- 服务端口: 3000\n\n"
                            "五处外键使用 Restrict，任务负责人使用 SetNull。连接时下发 "
                            "`PRAGMA journal_mode = WAL;` 与 `PRAGMA busy_timeout = 5000;`。"
                        ),
                        "Prisma,SQLite,安全",
                        1,
                        1,
                        2,
                        "陈同学",
                        now,
                    ),
                    (
                        3,
                        "agent-api-v1-contract",
                        "LabFlow API v1 契约规范（作业 2 Agent 对接指南）",
                        (
                            "## 鉴权与接口规范\n\n"
                            "- MCP 版本: 2.3.0\n"
                            "- Token 有效期: 24h\n"
                            "- 服务端口: 3000\n\n"
                            "作业 2 Agent 使用最小权限账号 `agent@shu.edu.cn` 调用 "
                            "`POST /api/v1/auth/login`（传 `includeToken: true`）获取 Bearer JWT；"
                            "删除接口 `DELETE /api/v1/tasks/[id]` 仅允许创建者或管理员执行"
                            "。Agent 传 X-Expected-Updated-At 校验版本，成功后返回删除回执。"
                        ),
                        "MCP,API,Agent,安全",
                        1,
                        2,
                        AGENT_USER_ID,
                        AGENT_NAME,
                        now,
                    ),
                    (
                        4,
                        "comm-01-internal-meeting-memo",
                        "COMM-01 课题组内部周会纪要（私有）",
                        "## 内部事项\n\n仅 COMM-01 组成员与管理员可见，AI-02 成员访问应返回 403。",
                        "周会,内部",
                        0,
                        1,
                        1,
                        "林导师",
                        now,
                    ),
                ],
            )
        self._seeded = True

    async def check_public_health(self) -> dict[str, object]:
        await self.ensure_seeded()
        async with self._db.connect() as conn:
            async with conn.execute("SELECT COUNT(*) AS c FROM sandbox_teams;") as cur:
                teams = int((await cur.fetchone())["c"])  # type: ignore[index]
            async with conn.execute("SELECT COUNT(*) AS c FROM sandbox_tasks;") as cur:
                tasks = int((await cur.fetchone())["c"])  # type: ignore[index]
            async with conn.execute(
                "SELECT COUNT(*) AS c FROM sandbox_docs WHERE is_public = 1;"
            ) as cur:
                docs = int((await cur.fetchone())["c"])  # type: ignore[index]
        return {
            "mode": "sandbox",
            "reachable": True,
            "counts": {"teams": teams, "tasks": tasks, "publicDocs": docs},
        }

    async def list_teams(self, q: str | None = None) -> list[TeamItem]:
        q = web_text(q or "", "q")
        await self.ensure_seeded()
        sql = """
            SELECT
                t.id, t.code, t.name, t.location, t.description,
                (SELECT COUNT(*) FROM sandbox_tasks st WHERE st.team_id = t.id) AS tasks_count,
                (SELECT COUNT(*) FROM sandbox_docs sd WHERE sd.team_id = t.id AND sd.is_public = 1)
                    AS public_docs_count
            FROM sandbox_teams t
        """
        params: list[object] = []
        if q:
            like = f"%{_escape_like(q)}%"
            sql += (
                " WHERE t.code LIKE ? ESCAPE '\\'"
                " OR t.name LIKE ? ESCAPE '\\'"
                " OR t.location LIKE ? ESCAPE '\\'"
            )
            params.extend([like, like, like])
        sql += " ORDER BY t.id ASC;"

        async with self._db.connect() as conn, conn.execute(sql, params) as cur:
            rows = await cur.fetchall()
        return [
            TeamItem(
                id=int(r["id"]),
                code=str(r["code"]),
                name=str(r["name"]),
                location=str(r["location"]),
                description=str(r["description"]),
                members_count=2 if int(r["id"]) == 1 else 1,
                tasks_count=int(r["tasks_count"]),
                public_docs_count=int(r["public_docs_count"]),
            )
            for r in rows
        ]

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
        q = web_text(q or "", "q")
        await self.ensure_seeded()
        like_q = f"%{_escape_like(q)}%" if q else None
        exclude_done = 1 if (overdue or due_before is not None) else 0
        sql = """
            SELECT st.*, t.code AS team_code
            FROM sandbox_tasks st
            JOIN sandbox_teams t ON t.id = st.team_id
            WHERE (st.team_id = ? OR st.creator_id = ? OR st.assignee_id = ?)
              AND (? = 0 OR st.status != 'DONE')
              AND (? IS NULL OR st.status = ?)
              AND (? IS NULL OR st.priority = ?)
              AND (
                  ? IS NULL
                  OR st.title LIKE ? ESCAPE '\\'
                  OR st.description LIKE ? ESCAPE '\\'
              )
            ORDER BY CASE WHEN st.due_date IS NULL THEN 1 ELSE 0 END ASC,
                     julianday(st.due_date) ASC,
                     st.updated_at DESC, st.id ASC;
        """
        params: list[object] = [
            AGENT_TEAM_ID,
            AGENT_USER_ID,
            AGENT_USER_ID,
            exclude_done,
            status,
            status,
            priority,
            priority,
            like_q,
            like_q,
            like_q,
        ]

        async with self._db.connect() as conn, conn.execute(sql, params) as cur:
            rows = await cur.fetchall()

        due_before_dt: datetime | None = None
        if due_before:
            due_before_dt = datetime.fromisoformat(
                normalize_iso_datetime(due_before).replace("Z", "+00:00")
            )

        max_rows = max(1, limit) if limit is not None else None
        items: list[TaskItem] = []
        for r in rows:
            due_val = str(r["due_date"]) if r["due_date"] is not None else None
            st_status = str(r["status"])
            item_overdue = _is_overdue(due_val, st_status)

            if overdue and not item_overdue:
                continue
            if due_before_dt is not None:
                if not due_val or st_status == "DONE":
                    continue
                due_dt = datetime.fromisoformat(due_val.replace("Z", "+00:00"))
                if due_dt.tzinfo is None:
                    due_dt = due_dt.replace(tzinfo=BEIJING_TZ)
                if due_dt > due_before_dt:
                    continue

            items.append(self._task(r))
            if max_rows is not None and len(items) >= max_rows:
                break
        return items

    @staticmethod
    def _task(r: sqlite3.Row) -> TaskItem:
        due_val = str(r["due_date"]) if r["due_date"] is not None else None
        st_status = str(r["status"])
        return TaskItem(
            id=int(r["id"]),
            title=str(r["title"]),
            description=str(r["description"]),
            status=st_status,  # type: ignore[arg-type]
            priority=str(r["priority"]),  # type: ignore[arg-type]
            due_date=due_val,
            team_id=int(r["team_id"]),
            team_code=str(r["team_code"]),
            creator_id=int(r["creator_id"]),
            creator_name=str(r["creator_name"]),
            assignee_id=int(r["assignee_id"]) if r["assignee_id"] is not None else None,
            assignee_name=(str(r["assignee_name"]) if r["assignee_name"] is not None else None),
            updated_at=str(r["updated_at"]),
            is_overdue=_is_overdue(due_val, st_status),
        )

    async def _read_task(self, conn: aiosqlite.Connection, task_id: int) -> TaskItem | None:
        async with conn.execute(
            """
            SELECT st.*, t.code AS team_code
            FROM sandbox_tasks st JOIN sandbox_teams t ON t.id = st.team_id
            WHERE st.id = ? AND (st.team_id = ? OR st.creator_id = ? OR st.assignee_id = ?)
            """,
            (task_id, AGENT_TEAM_ID, AGENT_USER_ID, AGENT_USER_ID),
        ) as cur:
            row = await cur.fetchone()
        return self._task(row) if row else None

    async def get_task(self, task_id: int) -> TaskItem | None:
        await self.ensure_seeded()
        async with self._db.connect() as conn:
            return await self._read_task(conn, task_id)

    async def create_task(
        self,
        *,
        title: str,
        description: str = "",
        priority: TaskPriority = "MEDIUM",
        due_date: str | None = None,
    ) -> TaskItem:
        title = web_text(title, "title")
        description = web_text(description, "description")
        await self.ensure_seeded()
        normalized_due = normalize_iso_datetime(due_date) if due_date else None
        now = _now_iso(0)
        async with self._db.write_tx() as conn:
            cur = await conn.execute(
                """
                INSERT INTO sandbox_tasks (
                    title, description, status, priority, due_date,
                    team_id, creator_id, creator_name, assignee_id, assignee_name,
                    created_at, updated_at
                ) VALUES (?, ?, 'TODO', ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    title,
                    description,
                    priority,
                    normalized_due,
                    AGENT_TEAM_ID,
                    AGENT_USER_ID,
                    AGENT_NAME,
                    None,
                    None,
                    now,
                    now,
                ),
            )
            new_id = int(cur.lastrowid or 0)
            created = await self._read_task(conn, new_id)
            if created is None:
                raise LabFlowError(500, "INTERNAL_ERROR", "沙盒任务创建后回查失败")
        return created

    async def update_task_status(
        self,
        *,
        task_id: int,
        status: TaskStatus,
    ) -> tuple[TaskItem | None, TaskItem]:
        await self.ensure_seeded()
        async with self._db.write_tx() as conn:
            before = await self._read_task(conn, task_id)
            now = _now_iso(0)
            if before:
                previous = datetime.fromisoformat(normalize_iso_datetime(before.updated_at))
                now = max(
                    datetime.now(BEIJING_TZ), previous + timedelta(microseconds=1)
                ).isoformat()
            async with conn.execute(
                "SELECT id, creator_id, assignee_id FROM sandbox_tasks WHERE id = ?;",
                (task_id,),
            ) as cur:
                row = await cur.fetchone()
            if row is None:
                raise LabFlowError(404, "NOT_FOUND", f"任务 #{task_id} 不存在")
            if int(row["creator_id"]) != AGENT_USER_ID and row["assignee_id"] != AGENT_USER_ID:
                raise LabFlowError(403, "FORBIDDEN", "仅任务创建者、被指派人或管理员可更新此任务")
            await conn.execute(
                "UPDATE sandbox_tasks SET status = ?, updated_at = ? WHERE id = ?;",
                (status, now, task_id),
            )
            after = await self._read_task(conn, task_id)
            if after is None:
                raise LabFlowError(500, "INTERNAL_ERROR", "更新后回查任务失败")
        return before, after

    async def delete_task(
        self, task_id: int, *, expected_updated_at: str | None = None
    ) -> DeleteReceipt:
        await self.ensure_seeded()
        async with self._db.write_tx() as conn:
            async with conn.execute(
                "SELECT id, title, creator_id, updated_at FROM sandbox_tasks WHERE id = ?;",
                (task_id,),
            ) as cur:
                row = await cur.fetchone()
            if row is None:
                raise LabFlowError(404, "NOT_FOUND", f"任务 #{task_id} 不存在")
            # 严格对齐作业 1 RBAC：MEMBER 仅能删除自己创建的任务
            if int(row["creator_id"]) != AGENT_USER_ID:
                raise LabFlowError(
                    403,
                    "FORBIDDEN",
                    "仅任务创建者或系统管理员（ADMIN）可删除该任务（最小权限校验已生效）",
                )
            if expected_updated_at is not None and row["updated_at"] != expected_updated_at:
                raise LabFlowError(409, "CONFLICT", "任务自预览后已变更，请重新审批")
            title = str(row["title"])
            await conn.execute("DELETE FROM sandbox_tasks WHERE id = ?;", (task_id,))
        return DeleteReceipt(deleted=True, id=task_id, title=title)

    async def list_docs(
        self,
        *,
        q: str | None = None,
        tag: str | None = None,
        limit: int | None = 50,
    ) -> list[DocSummaryItem]:
        tag = web_text(tag or "", "tag")
        q = web_text(q or "", "q")
        await self.ensure_seeded()
        like_q = f"%{_escape_like(q)}%" if q else None
        like_tag = f"%,{_escape_like(tag)},%" if tag else None
        sql = """
            SELECT sd.*, t.code AS team_code
            FROM sandbox_docs sd
            JOIN sandbox_teams t ON t.id = sd.team_id
            WHERE (sd.is_public = 1 OR sd.team_id = ?)
              AND (
                  ? IS NULL
                  OR sd.title LIKE ? ESCAPE '\\'
                  OR sd.content_md LIKE ? ESCAPE '\\'
              )
              AND (? IS NULL OR (',' || sd.tags_csv || ',') LIKE ? ESCAPE '\\')
            ORDER BY sd.updated_at DESC, sd.id ASC
            LIMIT ?;
        """
        params: list[object] = [
            AGENT_TEAM_ID,
            like_q,
            like_q,
            like_q,
            like_tag,
            like_tag,
            max(1, limit) if limit is not None else -1,
        ]

        async with self._db.connect() as conn, conn.execute(sql, params) as cur:
            rows = await cur.fetchall()
        return [
            DocSummaryItem(
                id=int(r["id"]),
                slug=str(r["slug"]),
                title=str(r["title"]),
                excerpt=_make_excerpt(str(r["content_md"])),
                tags=[x.strip() for x in str(r["tags_csv"]).split(",") if x.strip()],
                is_public=bool(r["is_public"]),
                team_id=int(r["team_id"]),
                team_code=str(r["team_code"]),
                author_id=int(r["author_id"]),
                author_name=str(r["author_name"]),
                updated_at=str(r["updated_at"]),
            )
            for r in rows
        ]

    async def get_doc(self, slug: str) -> DocDetailItem:
        await self.ensure_seeded()
        async with (
            self._db.connect() as conn,
            conn.execute(
                """
            SELECT sd.*, t.code AS team_code
            FROM sandbox_docs sd
            JOIN sandbox_teams t ON t.id = sd.team_id
            WHERE sd.slug = ?;
            """,
                (slug,),
            ) as cur,
        ):
            row = await cur.fetchone()
        if row is None:
            raise LabFlowError(404, "NOT_FOUND", f"文档 {slug} 不存在")
        if not bool(row["is_public"]) and int(row["team_id"]) != AGENT_TEAM_ID:
            raise LabFlowError(403, "FORBIDDEN", "无权查看其他课题组的私有文档")
        body = str(row["content_md"])
        return DocDetailItem(
            id=int(row["id"]),
            slug=str(row["slug"]),
            title=str(row["title"]),
            excerpt=_make_excerpt(body),
            content_md=body,
            tags=[x.strip() for x in str(row["tags_csv"]).split(",") if x.strip()],
            is_public=bool(row["is_public"]),
            team_id=int(row["team_id"]),
            team_code=str(row["team_code"]),
            author_id=int(row["author_id"]),
            author_name=str(row["author_name"]),
            updated_at=str(row["updated_at"]),
        )

    async def close(self) -> None:
        return None
