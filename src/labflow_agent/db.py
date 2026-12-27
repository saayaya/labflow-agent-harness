"""异步 SQLite 存储层：WAL + busy_timeout + FTS5 trigram + BEGIN IMMEDIATE 原子事务。"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import aiosqlite

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    user_prompt TEXT NOT NULL,
    status TEXT NOT NULL,
    llm_mode TEXT NOT NULL,
    llm_fingerprint TEXT,
    labflow_mode TEXT NOT NULL,
    step_count INTEGER NOT NULL DEFAULT 0,
    max_steps INTEGER NOT NULL DEFAULT 8,
    consecutive_errors INTEGER NOT NULL DEFAULT 0,
    untrusted_nonce TEXT NOT NULL,
    loaded_skills_json TEXT NOT NULL DEFAULT '[]',
    messages_checkpoint_json TEXT NOT NULL DEFAULT '[]',
    pending_tool_call_id TEXT,
    pending_tool_name TEXT,
    pending_tool_args_json TEXT,
    final_answer TEXT,
    error_msg TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_runs_created ON runs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);

CREATE TABLE IF NOT EXISTS run_steps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    step_index INTEGER NOT NULL,
    role TEXT NOT NULL,
    thought TEXT,
    tool_call_id TEXT,
    tool_name TEXT,
    tool_args_json TEXT,
    tool_result_raw TEXT,
    tool_result_compressed TEXT,
    status_bar_snapshot TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_run_steps_run ON run_steps(run_id, step_index);

CREATE TABLE IF NOT EXISTS run_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_run_events_run_seq ON run_events(run_id, seq);

-- 不重写旧库中已有的历史事件，拒绝将来的重复终态。
CREATE TRIGGER IF NOT EXISTS one_run_terminal
BEFORE INSERT ON run_events
WHEN NEW.event_type IN ('completed','failed')
 AND EXISTS (SELECT 1 FROM run_events WHERE run_id=NEW.run_id
             AND event_type IN ('completed','failed'))
BEGIN
    SELECT RAISE(ABORT, 'run already terminated');
END;

CREATE TABLE IF NOT EXISTS hitl_approvals (
    id TEXT PRIMARY KEY,
    run_id TEXT,
    source TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    args_json TEXT NOT NULL,
    args_hash TEXT NOT NULL,
    preview_json TEXT NOT NULL,
    confirm_token_hash TEXT,
    status TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    decided_at TEXT,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_hitl_run ON hitl_approvals(run_id, status);
CREATE INDEX IF NOT EXISTS idx_hitl_status ON hitl_approvals(status, expires_at);
CREATE INDEX IF NOT EXISTS idx_hitl_token_hash ON hitl_approvals(confirm_token_hash);

CREATE TABLE IF NOT EXISTS audit_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT,
    tool_name TEXT NOT NULL,
    risk_level TEXT NOT NULL,
    action TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_created ON audit_logs(id DESC);

CREATE TABLE IF NOT EXISTS wiki_docs (
    slug TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    source_type TEXT NOT NULL,
    tags_csv TEXT NOT NULL DEFAULT '',
    body TEXT NOT NULL,
    has_conflict INTEGER NOT NULL DEFAULT 0,
    source_refs_json TEXT NOT NULL DEFAULT '[]',
    updated_at TEXT NOT NULL
);

CREATE VIRTUAL TABLE IF NOT EXISTS wiki_fts USING fts5(
    slug UNINDEXED,
    title,
    tags_csv,
    body,
    tokenize='trigram'
);

CREATE TABLE IF NOT EXISTS sandbox_teams (
    id INTEGER PRIMARY KEY,
    code TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    location TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS sandbox_tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'TODO',
    priority TEXT NOT NULL DEFAULT 'MEDIUM',
    due_date TEXT,
    team_id INTEGER NOT NULL,
    creator_id INTEGER NOT NULL,
    creator_name TEXT NOT NULL,
    assignee_id INTEGER,
    assignee_name TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (team_id) REFERENCES sandbox_teams(id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS sandbox_docs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    slug TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    content_md TEXT NOT NULL,
    tags_csv TEXT NOT NULL DEFAULT '',
    is_public INTEGER NOT NULL DEFAULT 1,
    team_id INTEGER NOT NULL,
    author_id INTEGER NOT NULL,
    author_name TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (team_id) REFERENCES sandbox_teams(id) ON DELETE RESTRICT
);
"""


class HarnessDatabase:
    """封装 aiosqlite 连接与并发安全事务（isolation_level=None + BEGIN IMMEDIATE）。"""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path

    @asynccontextmanager
    async def connect(self) -> AsyncIterator[aiosqlite.Connection]:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = await aiosqlite.connect(
            str(self.db_path),
            isolation_level=None,
            timeout=10.0,
        )
        conn.row_factory = aiosqlite.Row
        try:
            await conn.execute("PRAGMA busy_timeout = 5000;")
            await conn.execute("PRAGMA journal_mode = WAL;")
            await conn.execute("PRAGMA synchronous = NORMAL;")
            await conn.execute("PRAGMA foreign_keys = ON;")
            yield conn
        finally:
            await conn.close()

    @asynccontextmanager
    async def write_tx(self) -> AsyncIterator[aiosqlite.Connection]:
        """显式 BEGIN IMMEDIATE 写事务，消除 SQLite DEFERRED 升级锁绕过 busy_timeout 问题。"""
        async with self.connect() as conn:
            await conn.execute("BEGIN IMMEDIATE;")
            try:
                yield conn
                await conn.execute("COMMIT;")
            except BaseException:
                if conn.in_transaction:
                    await conn.execute("ROLLBACK;")
                raise

    @asynccontextmanager
    async def read_snapshot(self) -> AsyncIterator[aiosqlite.Connection]:
        """WAL 读事务内的所有查询共享同一水位，禁止混合不同版本的状态和游标。"""
        async with self.connect() as conn:
            await conn.execute("PRAGMA query_only = ON;")
            await conn.execute("BEGIN;")
            try:
                yield conn
            finally:
                await conn.rollback()

    async def initialize(self) -> None:
        async with self.connect() as conn:
            await conn.executescript(SCHEMA_SQL)
        # 只增列，已有运行没有可信模型指纹，恢复时须拒绝。
        async with self.write_tx() as conn:
            async with conn.execute("PRAGMA table_info(runs);") as cur:
                columns = {row["name"] for row in await cur.fetchall()}
            if "llm_fingerprint" not in columns:
                await conn.execute("ALTER TABLE runs ADD COLUMN llm_fingerprint TEXT;")

    async def check_health(self) -> dict[str, object]:
        async with self.connect() as conn:
            async with conn.execute("SELECT sqlite_version() AS v;") as cur:
                row = await cur.fetchone()
            async with conn.execute("SELECT COUNT(*) AS c FROM runs;") as cur:
                runs_row = await cur.fetchone()
            async with conn.execute("SELECT COUNT(*) AS c FROM wiki_docs;") as cur:
                wiki_row = await cur.fetchone()
            async with conn.execute("SELECT COUNT(*) AS c FROM audit_logs;") as cur:
                audit_row = await cur.fetchone()
            return {
                "connected": True,
                "sqlite_version": str(row["v"]) if row else "unknown",
                "runs": int(runs_row["c"]) if runs_row else 0,
                "wiki_docs": int(wiki_row["c"]) if wiki_row else 0,
                "audit_logs": int(audit_row["c"]) if audit_row else 0,
            }
