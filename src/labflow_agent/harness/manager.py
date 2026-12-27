"""FastAPI lifespan 托管的后台任务调度器与完整应用容器（RunManager）。"""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from collections.abc import Callable, Coroutine, Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Literal

from pydantic import SecretStr

from labflow_agent.clients.base import BEIJING_TZ, LabFlowClient
from labflow_agent.clients.live_labflow import LiveLabFlowClient
from labflow_agent.clients.sandbox_labflow import SandboxLabFlowClient
from labflow_agent.config import Settings
from labflow_agent.db import HarnessDatabase
from labflow_agent.harness.context import ContextBuilder
from labflow_agent.harness.guardrails import (
    AuditLogger,
    GuardrailError,
    HitlApprovalService,
    check_no_symlink_components,
)
from labflow_agent.harness.llm_client import DemoLLMClient, LLMClient, OpenAICompatibleLLMClient
from labflow_agent.harness.loop import ReActHarnessEngine, RunEventBus
from labflow_agent.harness.models import HitlApprovalRecord, RunSummary
from labflow_agent.harness.skill_loader import SkillLoader
from labflow_agent.local_secrets import persist_config
from labflow_agent.model_access import check_model, credentials, trusted_endpoint
from labflow_agent.tools.registry import ToolRegistry
from labflow_agent.wiki.store import WikiStore

logger = logging.getLogger("labflow_agent.manager")


class RunManager:
    """
    统一装配并托管 Harness 全部运行时组件：
    - 持有后台 asyncio.Task 强引用，防 GC 意外销毁；
    - 并发信号量（MAX_CONCURRENT_RUNS）、排队上限与超时硬约束（RUN_TIMEOUT_SECONDS）；
    - 启动恢复异常中断的僵尸 RUNNING/PENDING 任务（保留 WAITING_APPROVAL 真检查点）。
    """

    def __init__(
        self,
        settings: Settings,
        *,
        labflow_override: LabFlowClient | None = None,
        llm_override: LLMClient | None = None,
    ) -> None:
        self.settings = settings
        self.db = HarnessDatabase(settings.resolved_db_path)
        self.labflow: LabFlowClient = labflow_override or (
            LiveLabFlowClient(
                base_url=settings.labflow_base_url,
                email=settings.labflow_email,
                password=settings.labflow_password.get_secret_value(),
            )
            if settings.labflow_mode == "live"
            else SandboxLabFlowClient(self.db)
        )
        self.llm: LLMClient = llm_override or (
            OpenAICompatibleLLMClient(
                base_url=settings.llm_base_url,
                api_key=settings.llm_api_key.get_secret_value(),
                model=settings.llm_model,
                timeout_seconds=settings.llm_timeout_seconds,
            )
            if settings.llm_mode == "openai"
            else DemoLLMClient()
        )
        self.wiki = WikiStore(settings.knowledge_dir, self.db)
        self.skills = SkillLoader(settings.skills_dir)
        self.context = ContextBuilder(
            workspace_dir=settings.workspace_dir,
            memory_dir=settings.memory_dir,
            skill_loader=self.skills,
        )
        self.registry = ToolRegistry(labflow=self.labflow, wiki=self.wiki, skills=self.skills)
        self.hitl = HitlApprovalService(
            self.db,
            default_ttl_seconds=settings.hitl_ttl_seconds,
            preview_builder=self.registry.build_dangerous_preview,
        )
        self.audit = AuditLogger(self.db)
        self.event_bus = RunEventBus()
        self.engine = ReActHarnessEngine(
            settings=settings,
            db=self.db,
            registry=self.registry,
            context_builder=self.context,
            llm_client=self.llm,
            hitl=self.hitl,
            audit=self.audit,
            event_bus=self.event_bus,
        )
        self._semaphore = asyncio.Semaphore(settings.max_concurrent_runs)
        self._max_queued_tasks = settings.max_concurrent_runs * 4
        self._tasks: set[asyncio.Task[None]] = set()
        self._retired_llms: list[LLMClient] = []
        self._config_lock = asyncio.Lock()
        self._admitting = 0
        self._owner: sqlite3.Connection | None = None

    async def startup(self) -> None:
        """同一数据库只允许一个运行管理器；独立锁不阻塞 MCP 与 CLI 审批。"""
        lock_path = self.db.db_path.with_name(self.db.db_path.name + ".run.lock")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        check_no_symlink_components(lock_path, lock_path.parent)
        lock = sqlite3.connect(lock_path, timeout=0, isolation_level=None)
        try:
            # OS 在进程崩溃时释放文件锁。既不轮询 PID，也不删除其他进程的锁文件。
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            lock.close()
            raise GuardrailError(
                409, "MANAGER_ALREADY_RUNNING", "运行库已被占用，请复用现有服务或配置独立 DB_PATH"
            ) from exc
        self._owner = lock
        try:
            await self.db.initialize()
            if isinstance(self.labflow, SandboxLabFlowClient):
                await self.labflow.ensure_seeded()
            await self.wiki.sync_corpus(labflow_client=self.labflow)
            await self._recover_stale_runs()
        except BaseException:
            self._release_owner()
            raise

    def _release_owner(self) -> None:
        if self._owner is not None:
            self._owner.close()
            self._owner = None

    async def _close_idle_llms(self) -> None:
        # 先从共享列表摘除，再异步关闭，避免并发回收同一实例。
        idle = [llm for llm in self._retired_llms if not self.engine.uses_client(llm)]
        self._retired_llms = [llm for llm in self._retired_llms if self.engine.uses_client(llm)]
        for llm in idle:
            await llm.close()

    @contextmanager
    def _admission(self) -> Iterator[None]:
        """在第一个 await 前占位，直到成功转交后台任务或失败退出。"""
        if self._owner is None:
            raise GuardrailError(503, "MANAGER_NOT_READY", "当前管理器未取得运行库所有权")
        if self._admitting + len(self._tasks) >= self._max_queued_tasks:
            raise GuardrailError(429, "SERVER_BUSY", "当前并发排队运行数已达上限，请稍后再试")
        self._admitting += 1
        try:
            yield
        finally:
            self._admitting -= 1

    async def expire_waiting(self) -> None:
        """释放无人处理的过期等待项。决策事务内以服务器时间再确认，避免误拒。"""
        async with (
            self.db.connect() as conn,
            conn.execute(
                "SELECT id, run_id FROM hitl_approvals "
                "WHERE source='harness' AND status='PENDING' "
                "AND julianday(expires_at)<=julianday('now')"
            ) as cur,
        ):
            rows = await cur.fetchall()
        for row in rows:
            run_id = str(row["run_id"])
            try:
                await self.hitl.decide_harness_approval(
                    run_id=run_id, approval_id=row["id"], approve=False, expire_only=True
                )
            except GuardrailError as exc:
                if exc.emitted_event:
                    self.event_bus.publish(exc.emitted_event)
                    await self.engine.release_if_finished(run_id)
                elif exc.status_code != 409:
                    raise
        if rows:
            await self._close_idle_llms()

    async def _recover_stale_runs(self) -> None:
        """重启自愈：清理异常中断的 RUNNING/PENDING 僵尸行并补写终态事件，保留 WAITING_APPROVAL。"""
        if self._owner is None or self._tasks or self._admitting:
            raise GuardrailError(409, "RECOVERY_UNSAFE", "仅允许独占且无活跃任务时恢复")
        now = datetime.now(BEIJING_TZ).isoformat()
        err_msg = "服务端重启，上次未完成的运行已自动标记为中止"
        fail_payload_json = json.dumps(
            {"error": err_msg, "code": "SERVER_RESTART_RECOVERY"},
            ensure_ascii=False,
        )
        async with self.db.write_tx() as conn:
            async with conn.execute(
                "SELECT id FROM runs WHERE status IN ('RUNNING', 'PENDING');"
            ) as cur:
                stale_ids = [str(r["id"]) for r in await cur.fetchall()]
            if not stale_ids:
                return
            await conn.execute(
                """
                UPDATE runs
                SET status = 'FAILED', error_msg = ?, updated_at = ?
                WHERE status IN ('RUNNING', 'PENDING');
                """,
                (err_msg, now),
            )
            for rid in stale_ids:
                await conn.execute(
                    """
                    INSERT INTO run_events (run_id, event_type, payload_json, created_at)
                    VALUES (?, 'failed', ?, ?);
                    """,
                    (rid, fail_payload_json, now),
                )
                await conn.execute(
                    """
                    UPDATE hitl_approvals
                    SET status = 'EXPIRED', decided_at = ?
                    WHERE run_id = ? AND status = 'APPROVED';
                    """,
                    (now, rid),
                )

    def _spawn(
        self,
        run_id: str,
        coro_factory: Callable[[], Coroutine[Any, Any, None]],
    ) -> asyncio.Task[None]:
        async def _guarded() -> None:
            async with self._semaphore:
                try:
                    await asyncio.wait_for(
                        coro_factory(),
                        timeout=self.settings.run_timeout_seconds,
                    )
                except TimeoutError:
                    limit_s = self.settings.run_timeout_seconds
                    await self.engine.fail_run(
                        run_id,
                        f"运行超过全局超时限制（{limit_s:.0f}s），已强制熔断。",
                        "RUN_TIMEOUT",
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Unhandled exception in run %s", run_id)
                    await self.engine.fail_run(
                        run_id,
                        "运行期间发生未预期内部错误，已安全中止（详情见服务端日志）。",
                        "UNHANDLED_EXCEPTION",
                    )

        async def _run() -> None:
            try:
                await _guarded()
            finally:
                await self.engine.release_if_finished(run_id)
                await self._close_idle_llms()

        task = asyncio.create_task(_run(), name=f"harness-{run_id}")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def start_run(self, user_prompt: str, session_id: str = "default") -> RunSummary:
        with self._admission():
            summary = await self.engine.create_run(user_prompt, session_id=session_id)
            self._spawn(summary.id, lambda: self.engine.execute_run(summary.id))
            return summary

    async def decide_and_resume(
        self, run_id: str, approval_id: str, approved: bool
    ) -> HitlApprovalRecord:
        """先占位，再原子提交审批；队列满时审批仍可稍后处理。"""
        with self._admission():
            try:
                # 模型配置变更后仍允许人工拒绝，绝不把旧上下文发给新模型。
                if approved:
                    await self.engine.check_resume_profile(run_id)
                record = await self.hitl.decide_harness_approval(
                    run_id=run_id,
                    approval_id=approval_id,
                    approve=approved,
                )
            except GuardrailError as exc:
                if exc.emitted_event is not None:
                    self.event_bus.publish(exc.emitted_event)
                    await self.engine.release_if_finished(run_id)
                    await self._close_idle_llms()
                raise
            self._enqueue_resume(run_id, approval_id, approved)
            return record

    def _enqueue_resume(self, run_id: str, approval_id: str, approved: bool) -> asyncio.Task[None]:
        return self._spawn(
            run_id,
            lambda: self.engine.resume_after_decision(run_id, approval_id, approved),
        )

    def schedule_resume(self, run_id: str, approval_id: str, approved: bool) -> asyncio.Task[None]:
        """兼容已完成决策的内部调用；正常请求应使用 decide_and_resume。"""
        with self._admission():
            return self._enqueue_resume(run_id, approval_id, approved)

    async def wait_all(self) -> None:
        """供测试或 CLI 等待所有活跃后台任务收敛。"""
        while self._tasks:
            pending = list(self._tasks)
            await asyncio.gather(*pending, return_exceptions=True)

    def get_llm_config_public(self) -> dict[str, Any]:
        """返回脱敏后的推理引擎配置（绝不回显明文 API Key）。"""
        raw_key = self.settings.llm_api_key.get_secret_value().strip()
        if len(raw_key) >= 8:
            masked = f"***{raw_key[-4:]}"
        elif raw_key:
            masked = "***"
        else:
            masked = ""
        return {
            "llm_mode": self.settings.llm_mode,
            "llm_base_url": self.settings.llm_base_url,
            "llm_model": self.settings.llm_model,
            "active_model_name": self.llm.model_name,
            "has_api_key": bool(raw_key),
            "api_key_masked": masked,
        }

    def resolve_model_credentials(
        self, base_url: str, api_key: str | None, clear: bool
    ) -> tuple[str, str]:
        url = trusted_endpoint(base_url, self.settings.llm_allowed_endpoints)
        key = credentials(
            target=url,
            previous=self.settings.llm_base_url,
            saved=self.settings.llm_api_key.get_secret_value(),
            supplied=api_key,
            clear=clear,
        )
        return url, key

    async def update_llm_config(
        self,
        *,
        llm_mode: Literal["demo", "openai"],
        llm_base_url: str,
        llm_model: str,
        llm_api_key: str | None = None,
        clear_api_key: bool = False,
        persist_to_env: bool = False,
    ) -> dict[str, Any]:
        """校验并热切换运行时推理引擎（不中断已有运行，审计日志严格脱敏）。"""
        clean_model = check_model(llm_model)
        async with self._config_lock:
            clean_url, final_key = self.resolve_model_credentials(
                llm_base_url, llm_api_key, clear_api_key
            )
            new_llm: LLMClient = (
                OpenAICompatibleLLMClient(
                    base_url=clean_url,
                    api_key=final_key,
                    model=clean_model,
                    timeout_seconds=self.settings.llm_timeout_seconds,
                )
                if llm_mode == "openai"
                else DemoLLMClient()
            )

            if persist_to_env:
                try:
                    persist_config(
                        self.settings.workspace_dir,
                        {
                            "LLM_MODE": llm_mode,
                            "LLM_BASE_URL": clean_url,
                            "LLM_MODEL": clean_model,
                            "LLM_API_KEY": final_key,
                        },
                    )
                except ValueError:
                    await new_llm.close()
                    raise
                except OSError as exc:
                    await new_llm.close()
                    raise ValueError("写入 .env 失败，请检查目录权限与配置格式") from exc

            old_llm = self.llm
            self.settings.llm_mode = llm_mode
            self.settings.llm_base_url = clean_url
            if clean_model:
                self.settings.llm_model = clean_model
            self.settings.llm_api_key = SecretStr(final_key)
            self.llm = new_llm
            self.engine.set_llm_client(new_llm)

            self._retired_llms.append(old_llm)
            snapshot = self.get_llm_config_public()
            await self._close_idle_llms()
            await self.audit.log(
                run_id=None,
                tool_name="llm_config",
                risk_level="WRITE",
                action="LLM_CONFIG_UPDATED",
                detail={
                    "llm_mode": llm_mode,
                    "llm_base_url": clean_url,
                    "llm_model": clean_model,
                    "has_api_key": bool(final_key),
                    "persisted_to_env": persist_to_env,
                },
            )
            return snapshot

    async def shutdown(self) -> None:
        try:
            for task in list(self._tasks):
                task.cancel()
            if self._tasks:
                await asyncio.gather(*list(self._tasks), return_exceptions=True)
            await self.labflow.close()
            await self.llm.close()
            for old in self._retired_llms:
                await old.close()
            self._retired_llms.clear()
        finally:
            self._release_owner()
