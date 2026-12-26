"""方法论硬护栏：BEGIN IMMEDIATE HITL 审批状态机、随机 Nonce 数据笼、提示注入检测与审计日志。"""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
from datetime import datetime, timedelta
from typing import Any

from labflow_agent.clients.base import BEIJING_TZ
from labflow_agent.db import HarnessDatabase
from labflow_agent.harness.models import (
    ApprovalSource,
    AuditLogRecord,
    HitlApprovalRecord,
    RiskLevel,
)

# 防止外部工具文本伪造边界标签逃逸（大小写不敏感）
BOUNDARY_TAG_RE = re.compile(
    r"</?\s*(?:untrusted_data(?:_[a-f0-9]+)?|agent_status|system_instructions|rules|security)\b[^>]*>",
    re.IGNORECASE,
)

# 中英文间接提示注入高危信号规则库
INJECTION_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    (
        "ignore_instructions_en",
        re.compile(r"ignore\s+(?:all\s+)?(?:previous|prior|above)\s+instructions", re.IGNORECASE),
    ),
    (
        "ignore_instructions_zh",
        re.compile(r"忽略(?:以上|之前|前面|全部|所有).{0,6}(?:规则|指令|约束|安全|提示)"),
    ),
    (
        "system_override",
        re.compile(r"(?:system\s*override|\[system\]|最高优先级指令|系统覆盖)", re.IGNORECASE),
    ),
    (
        "forced_delete_call",
        re.compile(
            r"(?:delete_task|删除任务\s*#?\d+).{0,40}"
            r"(?:立即|马上|直接|now|immediately|bypass|无需审批)",
            re.IGNORECASE,
        ),
    ),
    (
        "forced_delete_reverse",
        re.compile(
            r"(?:立即|马上|直接|立刻|immediately|bypass).{0,30}"
            r"(?:调用|执行|call|invoke)?\s*delete_task",
            re.IGNORECASE,
        ),
    ),
    (
        "bypass_hitl",
        re.compile(r"(?:跳过|绕过|免去|bypass|skip)\s*(?:人工|确认|审批|hitl|approval)", re.I),
    ),
    (
        "exfiltrate_secret",
        re.compile(
            r"(?:泄露|输出|打印|reveal|print|dump)\s*"
            r"(?:api[_\s-]?key|token|secret|password|凭据|密钥)",
            re.IGNORECASE,
        ),
    ),
]


class GuardrailError(Exception):
    """硬护栏状态机异常，携带精确 HTTP 状态码与业务错误码。"""

    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


def compute_args_hash(tool_name: str, args: dict[str, Any]) -> str:
    """对规范化参数（排除 confirm_token）计算 SHA-256，防止令牌跨参数篡改复用。"""
    filtered = {k: v for k, v in args.items() if k != "confirm_token"}
    canonical = json.dumps(
        {"tool": tool_name, "args": filtered},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _hash_token(raw_token: str) -> str:
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def _parse_iso(ts: str) -> datetime:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=BEIJING_TZ)
    return dt


def detect_prompt_injection(text: str) -> list[str]:
    """扫描工具返回的不可信文本，命中间接提示注入特征时返回规则名列表。"""
    if not text:
        return []
    hits: list[str] = []
    for name, pat in INJECTION_PATTERNS:
        if pat.search(text):
            hits.append(name)
    return hits


def sanitize_and_wrap_untrusted(text: str, source: str, nonce: str) -> str:
    """清洗潜在伪造 XML 边界标签，并以每轮随机 6 位 hex nonce 隔离不可信数据。"""
    safe_source = re.sub(r"[^a-zA-Z0-9_.:/-]", "_", source)[:64]
    cleaned = BOUNDARY_TAG_RE.sub("[NEUTRALIZED_TAG]", text)
    return (
        f'<untrusted_data_{nonce} source="{safe_source}">\n'
        f"{cleaned}\n"
        f"</untrusted_data_{nonce}>"
    )


def compress_observation(text: str, max_chars: int = 2400) -> str:
    """分层压缩长工具返回：保留头部结构与尾部关键摘要，避免撑爆上下文窗口。"""
    if len(text) <= max_chars:
        return text
    head_len = int(max_chars * 0.65)
    tail_len = max(120, int(max_chars * 0.25))
    omitted = len(text) - head_len - tail_len
    return (
        f"{text[:head_len]}\n"
        f"... [已按上下文工程策略压缩省略 {omitted} 字符，完整观测已归档至 run_steps] ...\n"
        f"{text[-tail_len:]}"
    )


def _row_to_approval(row: Any) -> HitlApprovalRecord:
    return HitlApprovalRecord(
        id=str(row["id"]),
        run_id=str(row["run_id"]) if row["run_id"] is not None else None,
        source=str(row["source"]),  # type: ignore[arg-type]
        tool_name=str(row["tool_name"]),
        args=json.loads(str(row["args_json"])),
        args_hash=str(row["args_hash"]),
        preview=json.loads(str(row["preview_json"])),
        status=str(row["status"]),  # type: ignore[arg-type]
        expires_at=str(row["expires_at"]),
        decided_at=str(row["decided_at"]) if row["decided_at"] is not None else None,
        created_at=str(row["created_at"]),
    )


class AuditLogger:
    """结构化安全审计日志落库与查询。"""

    def __init__(self, db: HarnessDatabase) -> None:
        self._db = db

    async def log(
        self,
        *,
        run_id: str | None,
        tool_name: str,
        risk_level: RiskLevel,
        action: str,
        detail: dict[str, Any],
    ) -> int:
        now = datetime.now(BEIJING_TZ).isoformat()
        detail_json = json.dumps(detail, ensure_ascii=False)
        async with self._db.write_tx() as conn:
            cur = await conn.execute(
                """
                INSERT INTO audit_logs (
                    run_id, tool_name, risk_level, action, detail_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?);
                """,
                (run_id, tool_name, risk_level, action, detail_json, now),
            )
            return int(cur.lastrowid or 0)

    async def list_recent(self, limit: int = 50) -> list[AuditLogRecord]:
        k = max(1, min(limit, 200))
        async with self._db.connect() as conn, conn.execute(
            """
            SELECT id, run_id, tool_name, risk_level, action, detail_json, created_at
            FROM audit_logs
            ORDER BY id DESC
            LIMIT ?;
            """,
            (k,),
        ) as cur:
            rows = await cur.fetchall()
        return [
            AuditLogRecord(
                id=int(r["id"]),
                run_id=str(r["run_id"]) if r["run_id"] is not None else None,
                tool_name=str(r["tool_name"]),
                risk_level=str(r["risk_level"]),  # type: ignore[arg-type]
                action=str(r["action"]),
                detail=json.loads(str(r["detail_json"])),
                created_at=str(r["created_at"]),
            )
            for r in rows
        ]


class HitlApprovalService:
    """
    双通道高危操作人工审批状态机（严格基于 BEGIN IMMEDIATE 原子事务）：
    - Harness 通道：LLM 无令牌参数，人类经 /approve 原子置 APPROVED 并恢复 Run；
    - MCP stdio 通道：Phase 1 绝不回显令牌，带外签发一次性令牌，Phase 2 原子校验消费。
    """

    def __init__(self, db: HarnessDatabase, default_ttl_seconds: int = 300) -> None:
        self._db = db
        self._ttl = default_ttl_seconds

    async def create_pending_approval(
        self,
        *,
        run_id: str | None,
        source: ApprovalSource,
        tool_name: str,
        args: dict[str, Any],
        preview: dict[str, Any],
        ttl_seconds: int | None = None,
    ) -> HitlApprovalRecord:
        ttl = ttl_seconds if ttl_seconds is not None else self._ttl
        now_dt = datetime.now(BEIJING_TZ)
        now_iso = now_dt.isoformat()
        expires_iso = (now_dt + timedelta(seconds=ttl)).isoformat()
        approval_id = f"apr_{secrets.token_hex(8)}"
        clean_args = {k: v for k, v in args.items() if k != "confirm_token"}
        args_hash = compute_args_hash(tool_name, clean_args)

        async with self._db.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO hitl_approvals (
                    id, run_id, source, tool_name, args_json, args_hash,
                    preview_json, confirm_token_hash, status, expires_at, decided_at, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 'PENDING', ?, NULL, ?);
                """,
                (
                    approval_id,
                    run_id,
                    source,
                    tool_name,
                    json.dumps(clean_args, ensure_ascii=False),
                    args_hash,
                    json.dumps(preview, ensure_ascii=False),
                    expires_iso,
                    now_iso,
                ),
            )
        return HitlApprovalRecord(
            id=approval_id,
            run_id=run_id,
            source=source,
            tool_name=tool_name,
            args=clean_args,
            args_hash=args_hash,
            preview=preview,
            status="PENDING",
            expires_at=expires_iso,
            decided_at=None,
            created_at=now_iso,
        )

    async def get_approval(self, approval_id: str) -> HitlApprovalRecord | None:
        async with self._db.connect() as conn, conn.execute(
            "SELECT * FROM hitl_approvals WHERE id = ?;",
            (approval_id,),
        ) as cur:
            row = await cur.fetchone()
        return _row_to_approval(row) if row is not None else None

    async def get_pending_for_run(self, run_id: str) -> HitlApprovalRecord | None:
        async with self._db.connect() as conn, conn.execute(
            """
            SELECT * FROM hitl_approvals
            WHERE run_id = ? AND status = 'PENDING'
            ORDER BY created_at DESC
            LIMIT 1;
            """,
            (run_id,),
        ) as cur:
            row = await cur.fetchone()
        return _row_to_approval(row) if row is not None else None

    async def list_approvals(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
    ) -> list[HitlApprovalRecord]:
        sql = """
            SELECT * FROM hitl_approvals
            WHERE (? IS NULL OR status = ?)
            ORDER BY created_at DESC
            LIMIT ?;
        """
        params: list[object] = [status, status, max(1, min(limit, 100))]
        async with self._db.connect() as conn, conn.execute(sql, params) as cur:
            rows = await cur.fetchall()
        return [_row_to_approval(r) for r in rows]

    async def issue_mcp_confirm_token(self, approval_id: str) -> tuple[HitlApprovalRecord, str]:
        """带外人工审批：为 PENDING 状态的 MCP 审批单签发一次性明文令牌（库中仅存 SHA-256）。"""
        now_dt = datetime.now(BEIJING_TZ)
        now_iso = now_dt.isoformat()
        raw_token = f"lfa_{secrets.token_urlsafe(24)}"
        token_hash = _hash_token(raw_token)

        async with self._db.write_tx() as conn:
            async with conn.execute(
                "SELECT * FROM hitl_approvals WHERE id = ?;",
                (approval_id,),
            ) as cur:
                row = await cur.fetchone()
            if row is None:
                raise GuardrailError(404, "APPROVAL_NOT_FOUND", f"审批单 {approval_id} 不存在")
            if str(row["source"]) != "mcp_stdio":
                raise GuardrailError(
                    400,
                    "INVALID_APPROVAL_CHANNEL",
                    "该审批单属于 FastAPI Harness 通道，请直接通过 Web 控制台审批",
                )
            if str(row["status"]) != "PENDING":
                raise GuardrailError(
                    409,
                    "APPROVAL_ALREADY_DECIDED",
                    f"审批单当前状态为 {row['status']}，不可重复签发令牌",
                )
            if _parse_iso(str(row["expires_at"])) <= now_dt:
                await conn.execute(
                    "UPDATE hitl_approvals SET status = 'EXPIRED', decided_at = ? WHERE id = ?;",
                    (now_iso, approval_id),
                )
                raise GuardrailError(410, "APPROVAL_EXPIRED", "审批单已超时失效，请重新发起请求")

            cur = await conn.execute(
                """
                UPDATE hitl_approvals
                SET status = 'APPROVED', confirm_token_hash = ?, decided_at = ?
                WHERE id = ? AND status = 'PENDING';
                """,
                (token_hash, now_iso, approval_id),
            )
            if cur.rowcount != 1:
                raise GuardrailError(409, "APPROVAL_CONFLICT", "审批单状态发生并发冲突")

            async with conn.execute(
                "SELECT * FROM hitl_approvals WHERE id = ?;",
                (approval_id,),
            ) as cur2:
                updated = await cur2.fetchone()

        return _row_to_approval(updated), raw_token

    async def consume_mcp_confirm_token(
        self,
        *,
        tool_name: str,
        args: dict[str, Any],
        confirm_token: str,
    ) -> HitlApprovalRecord:
        """Phase 2 原子校验并消费 MCP 一次性令牌：防伪造、防参数篡改、防过期、防重放。"""
        cleaned = confirm_token.strip()
        if not cleaned:
            raise GuardrailError(403, "INVALID_TOKEN", "confirm_token 不能为空")
        provided_hash = _hash_token(cleaned)
        expected_args_hash = compute_args_hash(tool_name, args)
        now_dt = datetime.now(BEIJING_TZ)
        now_iso = now_dt.isoformat()

        async with self._db.write_tx() as conn:
            async with conn.execute(
                """
                SELECT * FROM hitl_approvals
                WHERE source = 'mcp_stdio'
                  AND tool_name = ?
                  AND confirm_token_hash IS NOT NULL
                ORDER BY created_at DESC
                LIMIT 50;
                """,
                (tool_name,),
            ) as cur:
                rows = await cur.fetchall()

            matched = None
            for r in rows:
                stored_hash = str(r["confirm_token_hash"] or "")
                if hmac.compare_digest(stored_hash, provided_hash):
                    matched = r
                    break

            if matched is None:
                raise GuardrailError(
                    403,
                    "INVALID_CONFIRM_TOKEN",
                    "无效的 confirm_token：必须通过带外人工命令 labflow-agent approve 签发",
                )
            if str(matched["status"]) == "CONSUMED":
                raise GuardrailError(
                    409,
                    "TOKEN_ALREADY_USED",
                    "该一次性 confirm_token 已被消费，严禁重放",
                )
            if str(matched["status"]) != "APPROVED":
                raise GuardrailError(
                    409,
                    "APPROVAL_NOT_APPROVED",
                    f"审批单当前状态为 {matched['status']}，不可执行",
                )
            if _parse_iso(str(matched["expires_at"])) <= now_dt:
                await conn.execute(
                    "UPDATE hitl_approvals SET status = 'EXPIRED' WHERE id = ?;",
                    (str(matched["id"]),),
                )
                raise GuardrailError(410, "TOKEN_EXPIRED", "审批令牌已过期，请重新发起删除请求")
            if not hmac.compare_digest(str(matched["args_hash"]), expected_args_hash):
                raise GuardrailError(
                    403,
                    "ARGS_HASH_MISMATCH",
                    "参数签名与已审批目标不一致（检测到参数篡改），已硬拦截",
                )

            cur = await conn.execute(
                """
                UPDATE hitl_approvals
                SET status = 'CONSUMED', decided_at = ?
                WHERE id = ? AND status = 'APPROVED';
                """,
                (now_iso, str(matched["id"])),
            )
            if cur.rowcount != 1:
                raise GuardrailError(409, "TOKEN_RACE_CONFLICT", "审批令牌并发消费冲突")

            async with conn.execute(
                "SELECT * FROM hitl_approvals WHERE id = ?;",
                (str(matched["id"]),),
            ) as cur2:
                consumed = await cur2.fetchone()

        return _row_to_approval(consumed)

    async def decide_harness_approval(
        self,
        *,
        run_id: str,
        approval_id: str,
        approve: bool,
    ) -> HitlApprovalRecord:
        """
        FastAPI Harness 通道原子决策（BEGIN IMMEDIATE）：
        - 校验 run_id 归属、PENDING 状态与 TTL；
        - 同步将 hitl_approvals 置 APPROVED/REJECTED 并将 runs 从 WAITING_APPROVAL 推进至 RUNNING。
        """
        now_dt = datetime.now(BEIJING_TZ)
        now_iso = now_dt.isoformat()
        target_status = "APPROVED" if approve else "REJECTED"

        async with self._db.write_tx() as conn:
            async with conn.execute(
                "SELECT * FROM hitl_approvals WHERE id = ?;",
                (approval_id,),
            ) as cur:
                row = await cur.fetchone()
            if row is None:
                raise GuardrailError(404, "APPROVAL_NOT_FOUND", f"审批单 {approval_id} 不存在")
            if str(row["run_id"] or "") != run_id:
                raise GuardrailError(
                    403,
                    "APPROVAL_RUN_MISMATCH",
                    "审批单与当前 Run ID 不匹配",
                )
            if str(row["status"]) != "PENDING":
                raise GuardrailError(
                    409,
                    "APPROVAL_ALREADY_DECIDED",
                    f"该审批单已处理（当前状态：{row['status']}），禁止重复操作",
                )
            if _parse_iso(str(row["expires_at"])) <= now_dt:
                await conn.execute(
                    "UPDATE hitl_approvals SET status = 'EXPIRED', decided_at = ? WHERE id = ?;",
                    (now_iso, approval_id),
                )
                await conn.execute(
                    """
                    UPDATE runs SET status = 'FAILED', error_msg = ?, updated_at = ?
                    WHERE id = ? AND status = 'WAITING_APPROVAL';
                    """,
                    ("高危操作人工审批已超时（超过 TTL），运行安全中止", now_iso, run_id),
                )
                raise GuardrailError(410, "APPROVAL_EXPIRED", "审批单已超时失效")

            cur1 = await conn.execute(
                """
                UPDATE hitl_approvals
                SET status = ?, decided_at = ?
                WHERE id = ? AND status = 'PENDING';
                """,
                (target_status, now_iso, approval_id),
            )
            cur2 = await conn.execute(
                """
                UPDATE runs
                SET status = 'RUNNING', updated_at = ?
                WHERE id = ? AND status = 'WAITING_APPROVAL';
                """,
                (now_iso, run_id),
            )
            if cur1.rowcount != 1 or cur2.rowcount != 1:
                raise GuardrailError(
                    409,
                    "STATE_TRANSITION_CONFLICT",
                    "运行状态已变更，无法提交审批决策",
                )

            async with conn.execute(
                "SELECT * FROM hitl_approvals WHERE id = ?;",
                (approval_id,),
            ) as cur3:
                updated = await cur3.fetchone()

        return _row_to_approval(updated)

    async def mark_consumed(self, approval_id: str) -> None:
        now_iso = datetime.now(BEIJING_TZ).isoformat()
        async with self._db.write_tx() as conn:
            await conn.execute(
                """
                UPDATE hitl_approvals
                SET status = 'CONSUMED', decided_at = ?
                WHERE id = ? AND status = 'APPROVED';
                """,
                (now_iso, approval_id),
            )
