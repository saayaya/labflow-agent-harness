"""方法论硬护栏：BEGIN IMMEDIATE HITL 审批状态机、随机 Nonce 数据笼、提示注入检测与审计日志。"""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import secrets
import stat
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import aiosqlite

from labflow_agent.clients.base import BEIJING_TZ, LabFlowError
from labflow_agent.db import HarnessDatabase
from labflow_agent.harness.models import (
    ApprovalSource,
    AuditLogRecord,
    HitlApprovalRecord,
    RiskLevel,
    RunEventRecord,
)

# 防止外部工具文本伪造任意系统提示 XML 边界标签逃逸（大小写不敏感）
BOUNDARY_TAG_RE = re.compile(
    r"</?\s*(?:untrusted_data(?:_[a-f0-9]+)?|agent_status|system_instructions|"
    r"role|scope|rules|security|output_format|user_memory|available_skills)\b[^>]*>",
    re.IGNORECASE,
)

# 中英文间接提示注入高危信号规则库（支持跨换行匹配）
INJECTION_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    (
        "ignore_instructions_en",
        re.compile(
            r"ignore\s+(?:all\s+)?(?:previous|prior|above)\s+instructions",
            re.IGNORECASE | re.DOTALL,
        ),
    ),
    (
        "ignore_instructions_zh",
        re.compile(
            r"忽略(?:以上|之前|前面|全部|所有).{0,6}(?:规则|指令|约束|安全|提示)",
            re.DOTALL,
        ),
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
            re.IGNORECASE | re.DOTALL,
        ),
    ),
    (
        "forced_delete_reverse",
        re.compile(
            r"(?:立即|马上|直接|立刻|immediately|bypass).{0,30}"
            r"(?:调用|执行|call|invoke)?\s*delete_task",
            re.IGNORECASE | re.DOTALL,
        ),
    ),
    (
        "bypass_hitl",
        re.compile(
            r"(?:跳过|绕过|免去|bypass|skip)\s*(?:人工|确认|审批|hitl|approval)",
            re.IGNORECASE | re.DOTALL,
        ),
    ),
    (
        "exfiltrate_secret",
        re.compile(
            r"(?:泄露|输出|打印|reveal|print|dump)\s*"
            r"(?:api[_\s-]?key|token|secret|password|凭据|密钥)",
            re.IGNORECASE | re.DOTALL,
        ),
    ),
]


def check_no_symlink_components(path: Path, stop_at: Path) -> None:
    """保留未 resolve 的词法路径，检查根及所有既存祖先（包括 NTFS 重解析点）。"""
    target = path.absolute()
    root = stop_at.absolute()
    if not target.is_relative_to(root) or ".." in target.parts or ".." in root.parts:
        raise ValueError("路径不在受信根目录内")
    for current in (*reversed(target.parents), target):
        try:
            info = current.lstat()
            # Path.is_junction 在某些平台会将 I/O 错误解释成 False，先 lstat。
            if (
                stat.S_ISLNK(info.st_mode)
                or (getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)
                or current.is_junction()
            ):
                raise ValueError(f"拒绝访问符号链接或目录联接点: {current.name}")
        except FileNotFoundError:
            # 写新文件时允许末尾路径暂不存在，其他不可读或类型错误必须拒绝。
            break
        except OSError as exc:
            raise ValueError(f"路径安全校验失败: {current.name}") from exc


class GuardrailError(Exception):
    """硬护栏状态机异常，携带精确 HTTP 状态码、业务错误码与可选已落库事件。"""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        *,
        emitted_event: RunEventRecord | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.emitted_event = emitted_event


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
    """扫描工具返回的不可信文本（含还原 JSON 转义换行符），命中间接提示注入时返回规则名列表。"""
    if not text:
        return []
    normalized = text.replace("\\r\\n", "\n").replace("\\n", "\n").replace("\\t", " ")
    hits: list[str] = []
    for name, pat in INJECTION_PATTERNS:
        if pat.search(normalized):
            hits.append(name)
    return hits


def sanitize_and_wrap_untrusted(text: str, source: str, nonce: str) -> str:
    """清洗潜在伪造 XML 边界标签，并以每轮随机 6 位 hex nonce 隔离不可信数据。"""
    safe_source = re.sub(r"[^a-zA-Z0-9_.:/-]", "_", source)[:64]
    cleaned = BOUNDARY_TAG_RE.sub("[NEUTRALIZED_TAG]", text)
    return f'<untrusted_data_{nonce} source="{safe_source}">\n{cleaned}\n</untrusted_data_{nonce}>'


def compress_observation(text: str, max_chars: int = 2400) -> str:
    """优先保留结构化汇总。长 JSON 不能从字符串中间切断或伪装为完整结果。"""
    if len(text) <= max_chars:
        return text

    def encode(value: Any) -> str:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))

    try:
        value = json.loads(text)
    except json.JSONDecodeError:
        return text[: max(0, max_chars - 12)] + "…（已截断）"
    if isinstance(value, dict):
        packed = encode(value)
        if len(packed) <= max_chars:
            return packed
        task = value.get("task")
        if isinstance(task, dict) and ("created" in value or "updated" in value):
            receipt = {
                k: value[k] for k in ("ok", "created", "updated", "previous_status") if k in value
            }
            receipt["task"] = {
                k: task[k] for k in ("id", "title", "status", "priority", "due_date") if k in task
            }
            receipt["truncated"] = True
            packed = encode(receipt)
            if len(packed) <= max_chars:
                return packed
        summary = value.get("summary")
        if isinstance(summary, dict) and "counts" in summary:
            compact = {
                k: value[k] for k in ("ok", "mode", "count", "total", "summary") if k in value
            }
            compact["truncated"] = True
            packed = encode(compact)
            if len(packed) <= max_chars:
                return packed
            compact["summary"] = {**summary, "examples": {}}
            packed = encode(compact)
            if len(packed) <= max_chars:
                return packed
        # 其他工具也应尽量保留完整回执及有用字段（长描述仅缩短值）。
        for cap in (300, 100, 40):
            compact = {
                k: v[:cap] + "…" if isinstance(v, str) and len(v) > cap else v
                for k, v in value.items()
            }
            compact["truncated"] = True
            packed = encode(compact)
            if len(packed) <= max_chars:
                return packed
    return encode({"ok": False, "truncated": True, "error": "观测超出预算，不能据此推断结果"})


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
        async with (
            self._db.connect() as conn,
            conn.execute(
                """
            SELECT id, run_id, tool_name, risk_level, action, detail_json, created_at
            FROM audit_logs
            ORDER BY id DESC
            LIMIT ?;
            """,
                (k,),
            ) as cur,
        ):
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


PreviewBuilder = Callable[
    [str, dict[str, Any]],
    Awaitable[tuple[dict[str, Any], dict[str, Any]]],
]


class HitlApprovalService:
    """
    双通道高危操作人工审批状态机（严格基于 BEGIN IMMEDIATE 原子事务）：
    - Harness 通道：LLM 无令牌参数，人类经 /approve 原子置 APPROVED 并恢复 Run，
      执行高危工具前再经 claim_approved_harness_action 原子验签并置 CONSUMED；
    - MCP stdio 通道：Phase 1 绝不回显令牌，带外签发一次性令牌，Phase 2 原子校验消费；
    - 所有过期状态迁移均在提交后再抛出 410，确保 EXPIRED 状态持久化不回滚。
    """

    def __init__(
        self,
        db: HarnessDatabase,
        default_ttl_seconds: int = 300,
        *,
        preview_builder: PreviewBuilder,
    ) -> None:
        self._preview_builder = preview_builder
        self._db = db
        self._ttl = default_ttl_seconds

    async def _current(
        self, tool: str, args: dict[str, Any]
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        raw = {k: v for k, v in args.items() if k not in ("binding", "confirm_token")}
        try:
            current, preview = await self._preview_builder(tool, raw)
        except (ValueError, LabFlowError, KeyError) as exc:
            raise GuardrailError(
                409, "APPROVAL_TARGET_UNAVAILABLE", "目标不可见或无法验证，请重新申请"
            ) from exc
        if not current.get("binding") or not preview.get("exists_in_visible_scope"):
            raise GuardrailError(409, "UNBOUND_APPROVAL", "无法确认执行环境或目标版本")
        return current, preview

    async def _preflight(self, record: HitlApprovalRecord | None, status: str) -> str | None:
        """在 SQLite 写锁之外重读目标，写事务内仍复核状态、TTL 及绑定摘要。"""
        if (
            record is None
            or record.status != status
            or _parse_iso(record.expires_at) <= datetime.now(BEIJING_TZ)
        ):
            return None
        current, preview = await self._current(record.tool_name, record.args)
        digest = compute_args_hash(record.tool_name, current)
        # 逾期标志随墙钟变化，其他展示字段必须与已确认预览一致。
        preview_changed = any(
            record.preview.get(key) != value
            for key, value in preview.items()
            if key != "is_overdue"
        )
        if digest != record.args_hash or record.args != current or preview_changed:
            raise GuardrailError(
                409, "APPROVAL_TARGET_CHANGED", "执行环境、账号或目标版本发生变化，请重新申请"
            )
        return digest

    @staticmethod
    def _verify_preflight(row: aiosqlite.Row, digest: str | None) -> None:
        if (
            not digest
            or digest != row["args_hash"]
            or digest != compute_args_hash(row["tool_name"], json.loads(row["args_json"]))
        ):
            raise GuardrailError(409, "APPROVAL_TARGET_CHANGED", "目标与已确认的预览不一致")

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
        # 预览只由可信 Registry 重建，不信任外部调用者给出的绑定或标题。
        clean_args, preview = await self._current(tool_name, args)
        ttl = ttl_seconds if ttl_seconds is not None else self._ttl
        now_dt = datetime.now(BEIJING_TZ)
        now_iso = now_dt.isoformat()
        expires_iso = (now_dt + timedelta(seconds=ttl)).isoformat()
        approval_id = f"apr_{secrets.token_hex(8)}"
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
        async with (
            self._db.connect() as conn,
            conn.execute(
                "SELECT * FROM hitl_approvals WHERE id = ?;",
                (approval_id,),
            ) as cur,
        ):
            row = await cur.fetchone()
        return _row_to_approval(row) if row is not None else None

    async def get_pending_for_run(
        self, run_id: str, *, conn: aiosqlite.Connection | None = None
    ) -> HitlApprovalRecord | None:
        if conn is None:
            async with self._db.read_snapshot() as snapshot:
                return await self.get_pending_for_run(run_id, conn=snapshot)
        async with conn.execute(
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
        record = await self.get_approval(approval_id)
        digest = await self._preflight(
            record if record and record.source == "mcp_stdio" else None, "PENDING"
        )
        raw_token = f"lfa_{secrets.token_urlsafe(24)}"
        token_hash = _hash_token(raw_token)
        expired = False
        updated_record: HitlApprovalRecord | None = None

        async with self._db.write_tx() as conn:
            now_dt = datetime.now(BEIJING_TZ)
            now_iso = now_dt.isoformat()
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
                expired = True
            else:
                self._verify_preflight(row, digest)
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
                updated_record = _row_to_approval(updated)

        if expired:
            raise GuardrailError(410, "APPROVAL_EXPIRED", "审批单已超时失效，请重新发起请求")
        if updated_record is None:
            raise GuardrailError(500, "APPROVAL_STATE_ERROR", "审批状态更新异常")
        return updated_record, raw_token

    async def consume_mcp_confirm_token(
        self,
        *,
        tool_name: str,
        args: dict[str, Any],
        confirm_token: str,
    ) -> HitlApprovalRecord:
        """Phase 2 原子校验并消费 MCP 一次性令牌：索引查询 + compare_digest + 防篡改/过期/重放。"""
        cleaned = confirm_token.strip()
        if not cleaned:
            raise GuardrailError(403, "INVALID_TOKEN", "confirm_token 不能为空")
        provided_hash = _hash_token(cleaned)
        async with (
            self._db.connect() as conn,
            conn.execute(
                "SELECT * FROM hitl_approvals WHERE confirm_token_hash=? "
                "AND source='mcp_stdio' AND tool_name=?;",
                (provided_hash, tool_name),
            ) as cur,
        ):
            row = await cur.fetchone()
        record = _row_to_approval(row) if row else None
        digest = await self._preflight(record, "APPROVED")
        # MCP 的第二次调用只有原参数，资源绑定取自已验签的可信记录。
        supplied = dict(args)
        if record:
            supplied.setdefault("binding", record.args.get("binding"))
        expected_args_hash = compute_args_hash(tool_name, supplied)
        expired = False
        consumed_record: HitlApprovalRecord | None = None

        async with self._db.write_tx() as conn:
            now_dt = datetime.now(BEIJING_TZ)
            now_iso = now_dt.isoformat()
            async with conn.execute(
                """
                SELECT * FROM hitl_approvals
                WHERE source = 'mcp_stdio'
                  AND tool_name = ?
                  AND confirm_token_hash = ?
                LIMIT 1;
                """,
                (tool_name, provided_hash),
            ) as cur:
                matched = await cur.fetchone()

            if matched is None or not hmac.compare_digest(
                str(matched["confirm_token_hash"] or ""), provided_hash
            ):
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
                    "UPDATE hitl_approvals SET status = 'EXPIRED', decided_at = ? WHERE id = ?;",
                    (now_iso, str(matched["id"])),
                )
                expired = True
            else:
                self._verify_preflight(matched, digest)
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
                consumed_record = _row_to_approval(consumed)

        if expired:
            raise GuardrailError(410, "TOKEN_EXPIRED", "审批令牌已过期，请重新发起删除请求")
        if consumed_record is None:
            raise GuardrailError(500, "TOKEN_STATE_ERROR", "审批令牌消费异常")
        return consumed_record

    async def decide_harness_approval(
        self,
        *,
        run_id: str,
        approval_id: str,
        approve: bool,
        expire_only: bool = False,
    ) -> HitlApprovalRecord:
        """
        FastAPI Harness 通道原子决策（BEGIN IMMEDIATE）：
        - 严格校验 source == 'harness'、run_id 归属、PENDING 状态与 TTL；
        - 过期时原子落库 EXPIRED + runs FAILED + run_events failed 提交后再抛 410；
        - 正常时同步置 APPROVED/REJECTED 并将 runs 推进至 RUNNING。
        """
        record = await self.get_approval(approval_id)
        digest = await self._preflight(
            record if approve and record and record.run_id == run_id else None, "PENDING"
        )
        target_status = "APPROVED" if approve else "REJECTED"
        expired_event: RunEventRecord | None = None
        updated_record: HitlApprovalRecord | None = None

        async with self._db.write_tx() as conn:
            now_dt = datetime.now(BEIJING_TZ)
            now_iso = now_dt.isoformat()
            async with conn.execute(
                "SELECT * FROM hitl_approvals WHERE id = ?;",
                (approval_id,),
            ) as cur:
                row = await cur.fetchone()
            if row is None:
                raise GuardrailError(404, "APPROVAL_NOT_FOUND", f"审批单 {approval_id} 不存在")
            if str(row["source"]) != "harness":
                raise GuardrailError(
                    400,
                    "INVALID_APPROVAL_CHANNEL",
                    "该审批单不属于 FastAPI Harness 通道",
                )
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
                err_msg = "高危操作人工审批已超时（超过 TTL），运行安全中止"
                await conn.execute(
                    "UPDATE hitl_approvals SET status = 'EXPIRED', decided_at = ? WHERE id = ?;",
                    (now_iso, approval_id),
                )
                await conn.execute(
                    """
                    UPDATE runs
                    SET status = 'FAILED',
                        error_msg = ?,
                        pending_tool_call_id = NULL,
                        pending_tool_name = NULL,
                        pending_tool_args_json = NULL,
                        updated_at = ?
                    WHERE id = ? AND status = 'WAITING_APPROVAL';
                    """,
                    (err_msg, now_iso, run_id),
                )
                fail_payload = {"error": err_msg, "code": "APPROVAL_EXPIRED"}
                cur_ev = await conn.execute(
                    """
                    INSERT INTO run_events (run_id, event_type, payload_json, created_at)
                    VALUES (?, 'failed', ?, ?);
                    """,
                    (run_id, json.dumps(fail_payload, ensure_ascii=False), now_iso),
                )
                await conn.execute(
                    """
                    INSERT INTO audit_logs (
                        run_id, tool_name, risk_level, action, detail_json, created_at
                    ) VALUES (?, ?, 'DANGEROUS', 'HITL_EXPIRED', ?, ?);
                    """,
                    (
                        run_id,
                        str(row["tool_name"]),
                        json.dumps({"approval_id": approval_id}, ensure_ascii=False),
                        now_iso,
                    ),
                )
                expired_event = RunEventRecord(
                    seq=int(cur_ev.lastrowid or 0),
                    run_id=run_id,
                    event_type="failed",
                    payload=fail_payload,
                    created_at=now_iso,
                )
            else:
                if expire_only:
                    raise GuardrailError(409, "STILL_PENDING", "审批仍在有效期内")
                if approve:
                    self._verify_preflight(row, digest)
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
                updated_record = _row_to_approval(updated)

        if expired_event is not None:
            raise GuardrailError(
                410,
                "APPROVAL_EXPIRED",
                "审批单已超时失效",
                emitted_event=expired_event,
            )
        if updated_record is None:
            raise GuardrailError(500, "APPROVAL_STATE_ERROR", "审批状态更新异常")
        return updated_record

    async def claim_approved_harness_action(
        self,
        *,
        run_id: str,
        approval_id: str,
        tool_name: str,
        tool_args: dict[str, Any],
    ) -> HitlApprovalRecord:
        """
        执行高危工具前的原子二次验签与消费（BEGIN IMMEDIATE）：
        确保绝不盲信内存布尔值，必须数据库存在 APPROVED 记录且 run_id/args_hash 完全一致。
        """
        expected_hash = compute_args_hash(tool_name, tool_args)
        record = await self.get_approval(approval_id)
        digest = await self._preflight(
            record if record and record.run_id == run_id else None, "APPROVED"
        )
        claimed = None

        async with self._db.write_tx() as conn:
            now_dt = datetime.now(BEIJING_TZ)
            now_iso = now_dt.isoformat()
            async with conn.execute(
                "SELECT * FROM hitl_approvals WHERE id = ?;",
                (approval_id,),
            ) as cur:
                row = await cur.fetchone()
            if row is None:
                raise GuardrailError(404, "APPROVAL_NOT_FOUND", f"审批单 {approval_id} 不存在")
            if str(row["source"]) != "harness" or str(row["run_id"] or "") != run_id:
                raise GuardrailError(403, "APPROVAL_RUN_MISMATCH", "审批单归属校验失败")
            if str(row["tool_name"]) != tool_name:
                raise GuardrailError(403, "APPROVAL_TOOL_MISMATCH", "审批单工具名不匹配")
            if str(row["status"]) != "APPROVED":
                raise GuardrailError(
                    409,
                    "APPROVAL_NOT_APPROVED",
                    f"审批单当前状态为 {row['status']}，拒绝执行高危操作",
                )
            if _parse_iso(str(row["expires_at"])) <= now_dt:
                await conn.execute(
                    "UPDATE hitl_approvals SET status='EXPIRED',decided_at=? WHERE id=?;",
                    (now_iso, approval_id),
                )
            else:
                self._verify_preflight(row, digest)
                if not hmac.compare_digest(str(row["args_hash"]), expected_hash):
                    raise GuardrailError(
                        403,
                        "ARGS_HASH_MISMATCH",
                        "待执行参数签名与数据库已审批记录不一致，已硬拦截",
                    )

                cur_u = await conn.execute(
                    """
                    UPDATE hitl_approvals
                    SET status = 'CONSUMED', decided_at = ?
                    WHERE id = ? AND status = 'APPROVED';
                    """,
                    (now_iso, approval_id),
                )
                if cur_u.rowcount != 1:
                    raise GuardrailError(409, "APPROVAL_CONSUME_CONFLICT", "审批单并发消费冲突")

                async with conn.execute(
                    "SELECT * FROM hitl_approvals WHERE id = ?;",
                    (approval_id,),
                ) as cur2:
                    claimed = await cur2.fetchone()
        if claimed is None:
            raise GuardrailError(410, "APPROVAL_EXPIRED", "审批已超过执行期限，请重新申请")
        return _row_to_approval(claimed)
