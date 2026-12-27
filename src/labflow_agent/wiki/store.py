"""LLM Wiki 编译型知识库（raw/ -> wiki/ -> index.md）+ SQLite FTS5 trigram/LIKE 中文混合检索。"""

from __future__ import annotations

import hashlib
import json
import math
import re
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

import aiosqlite
from pydantic import BaseModel, Field

from labflow_agent.clients.base import BEIJING_TZ, DocSummaryItem, LabFlowClient, LabFlowError
from labflow_agent.db import HarnessDatabase
from labflow_agent.harness.guardrails import check_no_symlink_components
from labflow_agent.harness.safe_files import read_markdown, replace_markdown

SAFE_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,78}[a-z0-9]$")
CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]+")
DOC_REF_RE = re.compile(r"\[doc:([a-z0-9-]+)\]")
WINDOWS_RESERVED_NAMES = frozenset(
    {
        "con",
        "prn",
        "aux",
        "nul",
        *(f"com{i}" for i in range(1, 10)),
        *(f"lpt{i}" for i in range(1, 10)),
    }
)

# 确定性跨文档矛盾检测追踪字段（对应 skills/wiki-compiler/references/schema.md）
TRACKED_FACT_KEYS = (
    "MCP 版本",
    "服务端口",
    "Token 有效期",
    "Prisma 版本",
    "Node 版本",
)

FACT_PATTERNS: dict[str, re.Pattern[str]] = {
    key: re.compile(rf"(?:^|\n)\s*[-*]?\s*{re.escape(key)}\s*[:：]\s*([^\n\r`]+)", re.IGNORECASE)
    for key in TRACKED_FACT_KEYS
}

QUERY_SPLIT_RE = re.compile(r"[\s,，。；;、/|()\[\]{}\"'`<>:：!?！？+]+")


def validate_safe_slug(slug: str, *, allow_index: bool = False) -> str:
    cleaned = slug.strip().lower()
    is_forbidden_index = (not allow_index) and cleaned == "index"
    if not SAFE_SLUG_RE.match(cleaned) or cleaned in WINDOWS_RESERVED_NAMES or is_forbidden_index:
        raise ValueError("slug 仅允许 3-80 位小写字母、数字与连字符，且不能为保留名")
    return cleaned


def validate_source_slug(slug: str) -> str:
    """远程文档标识绝不直接作为本地文件名。允许 index、con 等合法 Web 标识。"""
    cleaned = slug.strip()
    if (
        not 3 <= len(cleaned) <= 80
        or not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", cleaned)
        or cleaned in {"new", "edit"}
    ):
        raise ValueError("无效的来源文档标识")
    return cleaned


def _fingerprint(client: LabFlowClient, doc: DocSummaryItem) -> str:
    key = [client.authority(), doc.id, doc.slug, doc.updated_at, doc.is_public, doc.team_id]
    return hashlib.sha256(json.dumps(key, ensure_ascii=False).encode()).hexdigest()


def _escape_like(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _extract_heading_title(md: str, fallback: str) -> str:
    for line in md.splitlines():
        stripped = line.strip()
        if stripped.startswith("# "):
            return stripped[2:].strip()
    return fallback


def _extract_facts(md: str) -> dict[str, str]:
    facts: dict[str, str] = {}
    for key, pat in FACT_PATTERNS.items():
        m = pat.search(md)
        if m:
            val = m.group(1).strip().strip("`* ")
            if val:
                facts[key] = val
    return facts


class WikiSearchHit(BaseModel):
    slug: str
    title: str
    source_type: str
    tags: list[str] = Field(default_factory=list)
    snippet: str
    score: float
    has_conflict: bool = False


class WikiDocRecord(BaseModel):
    slug: str
    title: str
    source_type: str
    tags: list[str] = Field(default_factory=list)
    body: str
    has_conflict: bool = False
    source_refs: list[str] = Field(default_factory=list)
    restricted: bool = Field(default=False, exclude=True)
    updated_at: str


class WikiConflict(BaseModel):
    field: str
    values: dict[str, str]


class WikiCompileResult(BaseModel):
    topic_slug: str
    title: str
    wiki_path: str
    source_slugs: list[str]
    conflicts: list[WikiConflict] = Field(default_factory=list)
    excerpt: str


class WikiStore:
    """管理 knowledge_base/{raw,wiki} 文件资产与 SQLite FTS5 trigram 混合检索索引。"""

    def __init__(self, knowledge_dir: Path, db: HarnessDatabase) -> None:
        self._knowledge_dir_raw = knowledge_dir
        self._knowledge_dir = knowledge_dir.absolute()
        self._raw_dir = self._knowledge_dir_raw / "raw"
        self._wiki_dir = self._knowledge_dir_raw / "wiki"
        self._db = db
        self._client: LabFlowClient | None = None
        self._index = "# LabFlow LLM Wiki 索引目录\n"

    def _safe_child_md(self, parent: Path, slug: str) -> Path:
        safe_slug = validate_safe_slug(slug)
        raw_target = parent / f"{safe_slug}.md"
        check_no_symlink_components(raw_target, self._knowledge_dir_raw)
        target = raw_target.resolve()
        if not target.is_relative_to(self._knowledge_dir):
            raise ValueError("检测到非法路径穿越")
        return target

    async def _upsert_index_row(
        self,
        *,
        slug: str,
        title: str,
        source_type: str,
        tags: list[str],
        body: str,
        has_conflict: bool,
        source_refs: list[str],
        updated_at: str,
        dependencies: dict[str, str] | None = None,
    ) -> None:
        tags_csv = ",".join(tags)
        refs_json = json.dumps(source_refs, ensure_ascii=False)
        async with self._db.write_tx() as conn:
            await self._init_bindings(conn)
            await conn.execute("DELETE FROM wiki_bindings WHERE slug = ?", (slug,))
            if dependencies:
                await conn.executemany(
                    "INSERT INTO wiki_bindings(slug, source, fingerprint) VALUES (?, ?, ?)",
                    [(slug, key, value) for key, value in dependencies.items()],
                )
            await conn.execute(
                """
                INSERT INTO wiki_docs (
                    slug, title, source_type, tags_csv, body,
                    has_conflict, source_refs_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(slug) DO UPDATE SET
                    title = excluded.title,
                    source_type = excluded.source_type,
                    tags_csv = excluded.tags_csv,
                    body = excluded.body,
                    has_conflict = excluded.has_conflict,
                    source_refs_json = excluded.source_refs_json,
                    updated_at = excluded.updated_at;
                """,
                (
                    slug,
                    title,
                    source_type,
                    tags_csv,
                    body,
                    1 if has_conflict else 0,
                    refs_json,
                    updated_at,
                ),
            )
            # 先删后插，彻底杜绝同一 slug 在 FTS5 虚拟表中产生重复索引行
            await conn.execute("DELETE FROM wiki_fts WHERE slug = ?;", (slug,))
            await conn.execute(
                "INSERT INTO wiki_fts (slug, title, tags_csv, body) VALUES (?, ?, ?, ?);",
                (slug, title, tags_csv, body),
            )

    @staticmethod
    async def _init_bindings(conn: aiosqlite.Connection) -> None:
        await conn.execute(
            """CREATE TABLE IF NOT EXISTS wiki_bindings (
                slug TEXT NOT NULL, source TEXT NOT NULL, fingerprint TEXT NOT NULL,
                PRIMARY KEY (slug, source)
            )"""
        )

    @staticmethod
    async def _forget(conn: aiosqlite.Connection, slugs: set[str]) -> None:
        if not slugs:
            return
        keys = [(slug,) for slug in slugs]
        await conn.executemany("DELETE FROM wiki_fts WHERE slug = ?", keys)
        await conn.executemany("DELETE FROM wiki_docs WHERE slug = ?", keys)
        await conn.executemany("DELETE FROM wiki_bindings WHERE slug = ?", keys)

    async def _revoke_source(self, slug: str) -> None:
        async with self._db.write_tx() as conn:
            await self._init_bindings(conn)
            async with conn.execute(
                "SELECT slug FROM wiki_bindings WHERE source = ?", (slug,)
            ) as cursor:
                affected = {str(row["slug"]) for row in await cursor.fetchall()}
            await self._forget(conn, affected)
        self._index = "# LabFlow LLM Wiki 索引目录\n"

    @asynccontextmanager
    async def _authorized(self) -> AsyncIterator[aiosqlite.Connection]:
        """先从上游取得当前完整可见集合，在同一事务内清除失效副本、派生页及 FTS。"""
        allowed: dict[str, str] = {}
        unavailable = False
        if self._client is not None:
            try:
                docs = await self._client.list_docs(limit=None)
                allowed = {doc.slug: _fingerprint(self._client, doc) for doc in docs}
            except (LabFlowError, ValueError) as exc:
                # 明确撤销时清除缓存。网络异常时暂时隐藏副本，待上游恢复后重新授权。
                unavailable = not isinstance(exc, LabFlowError) or exc.status_code not in (
                    401,
                    403,
                    404,
                    410,
                )
        async with self._db.write_tx() as conn:
            await self._init_bindings(conn)
            async with conn.execute("SELECT * FROM wiki_bindings") as cursor:
                bindings = await cursor.fetchall()
            bound = {str(row["slug"]) for row in bindings}
            expired = {
                str(row["slug"])
                for row in bindings
                if allowed.get(str(row["source"])) != row["fingerprint"]
            }
            async with conn.execute(
                "SELECT slug, source_type, source_refs_json FROM wiki_docs"
            ) as cursor:
                rows = await cursor.fetchall()
            local = {str(row["slug"]) for row in rows if row["source_type"] == "raw"}
            # 旧版缺少主体/版本的远程页面和派生物必须重新同步或编译。
            for row in rows:
                name = str(row["slug"])
                if name in bound:
                    continue
                if row["source_type"] == "labflow" or (
                    row["source_type"] == "wiki"
                    and set(json.loads(row["source_refs_json"])) - local - {"inline-notes"}
                ):
                    expired.add(name)
            if unavailable:
                await conn.execute("SAVEPOINT hide_stale")
            if expired:
                await self._forget(conn, expired)
                self._index = "# LabFlow LLM Wiki 索引目录\n"
            yield conn
            if unavailable:
                await conn.execute("ROLLBACK TO hide_stale")
                await conn.execute("RELEASE hide_stale")

    async def sync_corpus(self, labflow_client: LabFlowClient | None = None) -> int:
        """同步本地 raw/、wiki/ 及（可选）LabFlow 可见文档正文到 SQLite FTS5 索引。"""
        self._client = labflow_client
        count = 0
        local_sources: set[str] = set()
        local_pages: set[str] = set()
        for folder, src_type in ((self._raw_dir, "raw"), (self._wiki_dir, "wiki")):
            try:
                check_no_symlink_components(folder, self._knowledge_dir_raw)
            except ValueError:
                continue
            if not folder.is_dir():
                continue
            for path in sorted(folder.glob("*.md")):
                if path.name.lower() == "index.md":
                    continue
                try:
                    check_no_symlink_components(path, self._knowledge_dir_raw)
                except ValueError:
                    continue
                if not path.resolve().is_relative_to(self._knowledge_dir):
                    continue
                slug = path.stem.lower()
                if not SAFE_SLUG_RE.match(slug) or slug in WINDOWS_RESERVED_NAMES:
                    continue
                text = read_markdown(path, self._knowledge_dir_raw)
                title = _extract_heading_title(text, slug)
                mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=BEIJING_TZ).isoformat()
                has_conflict = src_type == "wiki" and "[!WARNING] CONFLICT" in text
                tags = [src_type]
                source_refs: list[str] = []
                if src_type == "wiki":
                    if has_conflict:
                        tags.append("conflict")
                    for ln in text.splitlines()[:8]:
                        if "来源引用" in ln:
                            source_refs = list(dict.fromkeys(DOC_REF_RE.findall(ln)))
                            break
                if src_type == "raw":
                    local_sources.add(slug)
                elif slug in local_sources or set(source_refs) - local_sources - {"inline-notes"}:
                    # 不从旧版生成的 Markdown 重新引入无权限凭据的 Web 摘要。
                    continue
                local_pages.add(slug)
                await self._upsert_index_row(
                    slug=slug,
                    title=title,
                    source_type=src_type,
                    tags=tags,
                    body=text,
                    has_conflict=has_conflict,
                    source_refs=source_refs,
                    updated_at=mtime,
                )
                count += 1

        if labflow_client is not None:
            try:
                summaries = await labflow_client.list_docs(limit=None)
                for summary in summaries:
                    if summary.slug in local_pages:
                        continue
                    try:
                        detail = await labflow_client.get_doc(summary.slug)
                    except LabFlowError as exc:
                        if exc.status_code in (401, 403, 404, 410):
                            await self._revoke_source(summary.slug)
                        continue
                    if (
                        detail.slug != summary.slug
                        or detail.id != summary.id
                        or not detail.updated_at
                    ):
                        await self._revoke_source(summary.slug)
                        continue
                    await self._upsert_index_row(
                        slug=detail.slug,
                        title=detail.title,
                        source_type="labflow",
                        tags=detail.tags,
                        body=detail.content_md,
                        has_conflict=False,
                        source_refs=[f"labflow:{detail.slug}"],
                        dependencies={detail.slug: _fingerprint(labflow_client, detail)},
                        updated_at=detail.updated_at or datetime.now(BEIJING_TZ).isoformat(),
                    )
                    count += 1
            except LabFlowError as exc:
                if exc.status_code in (401, 403, 404, 410):
                    async with self._db.write_tx() as conn:
                        await self._init_bindings(conn)
                        async with conn.execute(
                            "SELECT DISTINCT slug FROM wiki_bindings"
                        ) as cursor:
                            await self._forget(
                                conn, {str(r["slug"]) for r in await cursor.fetchall()}
                            )
        await self.list_all_docs()
        return count

    async def search(self, query: str, top_k: int = 5) -> list[WikiSearchHit]:
        """中文安全混合检索：≥3 字走 FTS5 trigram BM25，1-2 字短词及标签走转义 LIKE 融合去重。"""
        cleaned = CONTROL_CHAR_RE.sub(" ", query).strip()[:120]
        if not cleaned:
            return []
        k = max(1, min(top_k, 20))

        raw_terms = [t.strip() for t in QUERY_SPLIT_RE.split(cleaned) if t.strip()]
        if not raw_terms:
            return []

        scores: dict[str, float] = {}
        rows_by_slug: dict[str, tuple[str, str, str, str, int]] = {}

        async with self._authorized() as conn:
            # 1) FTS5 trigram BM25（仅对 >=3 字符的词项，每词双引号安全转义；rank 越负越相关）
            fts_terms = [t for t in raw_terms if len(t) >= 3][:6]
            if fts_terms:
                safe_expr = " OR ".join('"' + t.replace('"', '""') + '"' for t in fts_terms)
                try:
                    async with conn.execute(
                        """
                        SELECT d.slug, d.title, d.source_type, d.tags_csv, d.body, d.has_conflict,
                               bm25(wiki_fts) AS rank
                        FROM wiki_fts
                        JOIN wiki_docs d ON d.slug = wiki_fts.slug
                        WHERE wiki_fts MATCH ?
                        ORDER BY rank ASC
                        LIMIT ?;
                        """,
                        (safe_expr, k * 2),
                    ) as cur:
                        for row in await cur.fetchall():
                            slug = str(row["slug"])
                            rank_val = float(row["rank"])
                            # SQLite bm25() 越负越相关；用平滑 Logistic 严格单调映射至 (0, 10)
                            clamped = max(-20.0, min(20.0, rank_val))
                            bm_score = 10.0 / (1.0 + math.exp(clamped))
                            scores[slug] = scores.get(slug, 0.0) + bm_score
                            rows_by_slug[slug] = (
                                str(row["title"]),
                                str(row["source_type"]),
                                str(row["tags_csv"]),
                                str(row["body"]),
                                int(row["has_conflict"]),
                            )
                except sqlite3.OperationalError:
                    pass

            # 2) 短词（1-2 字中文如“安全”“渲染”）与标签/标题精确 LIKE 融合召回
            for term in raw_terms[:6]:
                escaped = f"%{_escape_like(term)}%"
                async with conn.execute(
                    """
                    SELECT slug, title, source_type, tags_csv, body, has_conflict
                    FROM wiki_docs
                    WHERE slug LIKE ? ESCAPE '\\'
                       OR title LIKE ? ESCAPE '\\'
                       OR tags_csv LIKE ? ESCAPE '\\'
                       OR body LIKE ? ESCAPE '\\'
                    ORDER BY CASE
                        WHEN title LIKE ? ESCAPE '\\' THEN 0
                        WHEN tags_csv LIKE ? ESCAPE '\\' THEN 1
                        ELSE 2
                    END, updated_at DESC
                    LIMIT ?;
                    """,
                    (escaped, escaped, escaped, escaped, escaped, escaped, k * 2),
                ) as cur:
                    for row in await cur.fetchall():
                        slug = str(row["slug"])
                        title = str(row["title"])
                        tags_csv = str(row["tags_csv"])
                        bonus = 2.5 if term.lower() in title.lower() else 1.0
                        if term.lower() in tags_csv.lower():
                            bonus += 2.0
                        scores[slug] = scores.get(slug, 0.0) + bonus
                        rows_by_slug[slug] = (
                            title,
                            str(row["source_type"]),
                            tags_csv,
                            str(row["body"]),
                            int(row["has_conflict"]),
                        )

        ranked_slugs = sorted(scores.keys(), key=lambda s: (-scores[s], s))[:k]
        hits: list[WikiSearchHit] = []
        for slug in ranked_slugs:
            title, source_type, tags_csv, body, has_conflict = rows_by_slug[slug]
            snippet = self._build_snippet(body, raw_terms)
            hits.append(
                WikiSearchHit(
                    slug=slug,
                    title=title,
                    source_type=source_type,
                    tags=[t for t in tags_csv.split(",") if t],
                    snippet=snippet,
                    score=round(scores[slug], 3),
                    has_conflict=bool(has_conflict),
                )
            )
        return hits

    def _build_snippet(self, body: str, terms: list[str], max_len: int = 240) -> str:
        compact = " ".join(body.split())
        lower = compact.lower()
        pos = -1
        for term in terms:
            idx = lower.find(term.lower())
            if idx != -1:
                pos = idx
                break
        if pos == -1:
            return f"{compact[:max_len]}…" if len(compact) > max_len else compact
        start = max(0, pos - 60)
        end = min(len(compact), start + max_len)
        prefix = "…" if start > 0 else ""
        suffix = "…" if end < len(compact) else ""
        return f"{prefix}{compact[start:end]}{suffix}"

    async def list_all_docs(self) -> list[WikiDocRecord]:
        async with (
            self._authorized() as conn,
            conn.execute(
                """
            SELECT slug, title, source_type, tags_csv, body,
                   has_conflict, source_refs_json, updated_at,
                   EXISTS (SELECT 1 FROM wiki_bindings b WHERE b.slug=wiki_docs.slug) AS restricted
            FROM wiki_docs
            ORDER BY CASE source_type WHEN 'wiki' THEN 0 WHEN 'labflow' THEN 1 ELSE 2 END,
                     updated_at DESC;
            """
            ) as cur,
        ):
            rows = await cur.fetchall()
        records = [
            WikiDocRecord(
                slug=str(r["slug"]),
                title=str(r["title"]),
                source_type=str(r["source_type"]),
                tags=[t for t in str(r["tags_csv"]).split(",") if t],
                body=str(r["body"]),
                has_conflict=bool(r["has_conflict"]),
                source_refs=json.loads(str(r["source_refs_json"])),
                restricted=bool(r["restricted"]),
                updated_at=str(r["updated_at"]),
            )
            for r in rows
        ]
        self._index = self._render_index(records)
        return records

    async def get_doc(self, slug: str) -> WikiDocRecord | None:
        try:
            safe = validate_source_slug(slug)
        except ValueError:
            safe = validate_safe_slug(slug, allow_index=True)
        async with (
            self._authorized() as conn,
            conn.execute(
                """
            SELECT slug, title, source_type, tags_csv, body,
                   has_conflict, source_refs_json, updated_at
            FROM wiki_docs
            WHERE slug = ?;
            """,
                (safe,),
            ) as cur,
        ):
            r = await cur.fetchone()
        if r is None:
            return None
        return WikiDocRecord(
            slug=str(r["slug"]),
            title=str(r["title"]),
            source_type=str(r["source_type"]),
            tags=[t for t in str(r["tags_csv"]).split(",") if t],
            body=str(r["body"]),
            has_conflict=bool(r["has_conflict"]),
            source_refs=json.loads(str(r["source_refs_json"])),
            updated_at=str(r["updated_at"]),
        )

    def read_index_markdown(self) -> str:
        """仅返回当前实例最近一次授权查询的目录，从不直接读取可能过期的文件。"""
        return self._index

    async def compile_wiki_page(
        self,
        *,
        topic_slug: str,
        title: str,
        source_doc_slugs: list[str] | None = None,
        notes: str | None = None,
        labflow_client: LabFlowClient | None = None,
    ) -> WikiCompileResult:
        """从原始素材与作业 1 文档正文编译结构化互链 Wiki 页，并执行确定性事实冲突检测。"""
        safe_topic = validate_safe_slug(topic_slug)
        if self._safe_child_md(self._raw_dir, safe_topic).is_file():
            raise ValueError("目标标识与本地原始材料冲突，请更换页面标识")
        clean_title = title.strip()[:120]
        if len(clean_title) < 2:
            raise ValueError("Wiki 标题至少需要 2 个字符")

        sources: list[tuple[str, str, str]] = []
        dependencies: dict[str, str] = {}
        for raw_slug in dict.fromkeys(source_doc_slugs or []):
            safe_src = validate_source_slug(raw_slug)
            if safe_src == safe_topic:
                raise ValueError("目标页面不能引用自身")
            if safe_src not in WINDOWS_RESERVED_NAMES and safe_src != "index":
                local_raw = self._safe_child_md(self._raw_dir, safe_src)
                if local_raw.is_file():
                    text = read_markdown(local_raw, self._knowledge_dir_raw)
                    sources.append((safe_src, _extract_heading_title(text, safe_src), text))
                    continue
            if labflow_client is None:
                raise ValueError("未提供上游客户端，无法验证该来源")
            self._client = labflow_client
            try:
                detail = await labflow_client.get_doc(safe_src)
            except LabFlowError as exc:
                if exc.status_code in (401, 403, 404, 410):
                    await self._revoke_source(safe_src)
                raise
            if detail.slug != safe_src or not detail.updated_at:
                raise ValueError("上游返回的文档标识与请求不一致")
            dependencies[safe_src] = _fingerprint(labflow_client, detail)
            sources.append((detail.slug, detail.title, detail.content_md))

        if notes and notes.strip():
            if "inline-notes" in dependencies:
                raise ValueError("补充笔记与来源标识冲突，请分开提交")
            sources.append(("inline-notes", "补充笔记", notes.strip()))

        if not sources:
            raise ValueError("至少提供一个有效的来源文档 slug 或补充笔记内容")

        # 确定性跨来源事实冲突检测
        fact_matrix: dict[str, dict[str, str]] = {}
        for src_slug, _src_title, src_body in sources:
            extracted = _extract_facts(src_body)
            for field, val in extracted.items():
                fact_matrix.setdefault(field, {})[src_slug] = val

        conflicts: list[WikiConflict] = []
        for field, per_src in fact_matrix.items():
            unique_vals = {v.lower() for v in per_src.values()}
            if len(unique_vals) > 1:
                conflicts.append(WikiConflict(field=field, values=per_src))

        now_iso = datetime.now(BEIJING_TZ).isoformat()
        source_slugs = [s[0] for s in sources]
        ref_str = "、".join(f"`[doc:{s}]`" for s in source_slugs)

        lines: list[str] = [
            f"# {clean_title}",
            "",
            f"> 编译时间：{now_iso[:19]} · 冲突数：{len(conflicts)} · 来源引用：{ref_str}",
            "",
        ]

        if conflicts:
            lines.append("## 事实冲突警告（需人工裁决）")
            lines.append("")
            for conflict in conflicts:
                diff_str = " vs ".join(
                    f"`{val}`（`[doc:{src}]`）" for src, val in conflict.values.items()
                )
                lines.append("> [!WARNING] CONFLICT（事实冲突待人工裁决）")
                lines.append(f"> - 字段：`{conflict.field}`")
                lines.append(f"> - 来源分歧：{diff_str}")
                lines.append("")

        if fact_matrix:
            lines.append("## 提取的结构化事实")
            lines.append("")
            lines.append("| 事实字段 | 来源取值 |")
            lines.append("| :--- | :--- |")
            for field, per_src in fact_matrix.items():
                vals_desc = "；".join(f"`{v}` (`[doc:{s}]`)" for s, v in per_src.items())
                lines.append(f"| {field} | {vals_desc} |")
            lines.append("")

        lines.append("## 编译要点摘要")
        lines.append("")
        for src_slug, src_title, src_body in sources:
            clean_excerpt = " ".join(
                ln.strip()
                for ln in src_body.splitlines()
                if ln.strip() and not ln.strip().startswith("#")
            )[:280]
            lines.append(f"### 来自 `{src_title}`（`[doc:{src_slug}]`）")
            lines.append("")
            lines.append(clean_excerpt)
            lines.append("")

        lines.append("## 关联维基索引")
        lines.append("")
        lines.append("- 返回总目录：[[labflow-architecture]]")
        lines.append("")

        compiled_md = "\n".join(lines)
        # 含远程正文的派生页只写入可撤销的本地索引，避免把私密资料导出到 Git。
        output = f"sqlite:wiki_docs/{safe_topic}"
        if dependencies and self._safe_child_md(self._wiki_dir, safe_topic).is_file():
            raise ValueError("含远程来源的页面不能覆盖本地 Wiki，请更换标识")
        if not dependencies:
            check_no_symlink_components(self._wiki_dir, self._knowledge_dir_raw)
            self._wiki_dir.mkdir(parents=True, exist_ok=True)
            out_path = self._safe_child_md(self._wiki_dir, safe_topic)
            replace_markdown(out_path, self._knowledge_dir_raw, compiled_md)
            output = f"knowledge_base/wiki/{safe_topic}.md"

        await self._upsert_index_row(
            slug=safe_topic,
            title=clean_title,
            source_type="wiki",
            tags=["wiki", "compiled", *(["conflict"] if conflicts else [])],
            body=compiled_md,
            has_conflict=bool(conflicts),
            source_refs=source_slugs,
            dependencies=dependencies,
            updated_at=now_iso,
        )
        docs = await self.list_all_docs()
        if not any(doc.slug == safe_topic and doc.updated_at == now_iso for doc in docs):
            raise LabFlowError(409, "SOURCE_CHANGED", "编译期间来源权限或版本已变化")
        if not dependencies:
            local = [doc for doc in docs if not doc.restricted]
            replace_markdown(
                self._wiki_dir / "index.md", self._knowledge_dir_raw, self._render_index(local)
            )

        return WikiCompileResult(
            topic_slug=safe_topic,
            title=clean_title,
            wiki_path=output,
            source_slugs=source_slugs,
            conflicts=conflicts,
            excerpt=compiled_md[:320],
        )

    @staticmethod
    def _render_index(docs: list[WikiDocRecord]) -> str:
        wiki_docs = [d for d in docs if d.source_type == "wiki"]
        lines = [
            "# LabFlow LLM Wiki 索引目录",
            "",
            "> 仅列出当前可访问的页面。含 Web 来源的编译页仅保存在受权限控制的 SQLite 索引。",
            "",
        ]
        for d in wiki_docs:
            badge = " ⚠️ 含冲突待裁决" if d.has_conflict else ""
            refs = (
                "（来源：" + "、".join(f"`[doc:{r}]`" for r in d.source_refs) + "）"
                if d.source_refs
                else ""
            )
            lines.append(f"- [[{d.slug}]] — {d.title}{badge}{refs}")
        lines.append("")
        return "\n".join(lines)
