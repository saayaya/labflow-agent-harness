"""FastAPI lifespan 托管的后台任务调度器与完整应用容器（RunManager）。"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Coroutine
from datetime import datetime
from typing import Any

from labflow_agent.clients.base import BEIJING_TZ, LabFlowClient
from labflow_agent.clients.live_labflow import LiveLabFlowClient
from labflow_agent.clients.sandbox_labflow import SandboxLabFlowClient
from labflow_agent.config import Settings
from labflow_agent.db import HarnessDatabase
from labflow_agent.harness.context import ContextBuilder
from labflow_agent.harness.guardrails import AuditLogger, GuardrailError, HitlApprovalService
from labflow_agent.harness.llm_client import DemoLLMClient, LLMClient, OpenAICompatibleLLMClient
from labflow_agent.harness.loop import ReActHarnessEngine, RunEventBus
from labflow_agent.harness.models import RunSummary
from labflow_agent.harness.skill_loader import SkillLoader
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
        self.hitl = HitlApprovalService(self.db, default_ttl_seconds=settings.hitl_ttl_seconds)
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

    async def startup(self) -> None:
        await self.db.initialize()
        if isinstance(self.labflow, SandboxLabFlowClient):
            await self.labflow.ensure_seeded()
        await self.wiki.sync_corpus(labflow_client=self.labflow)
        await self._recover_stale_runs()

    async def _recover_stale_runs(self) -> None:
        """重启自愈：清理异常中断的 RUNNING/PENDING 僵尸行并补写终态事件，保留 WAITING_APPROVAL。"""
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

        task = asyncio.create_task(_guarded(), name=f"harness-{run_id}")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def start_run(self, user_prompt: str, session_id: str = "default") -> RunSummary:
        if len(self._tasks) >= self._max_queued_tasks:
            raise GuardrailError(
                429,
                "SERVER_BUSY",
                "当前并发排队运行数已达上限，请稍后再试",
            )
        summary = await self.engine.create_run(user_prompt, session_id=session_id)
        self._spawn(summary.id, lambda: self.engine.execute_run(summary.id))
        return summary

    def schedule_resume(self, run_id: str, approval_id: str, approved: bool) -> asyncio.Task[None]:
        return self._spawn(
            run_id,
            lambda: self.engine.resume_after_decision(run_id, approval_id, approved),
        )

    async def wait_all(self) -> None:
        """供测试或 CLI 等待所有活跃后台任务收敛。"""
        while self._tasks:
            pending = list(self._tasks)
            await asyncio.gather(*pending, return_exceptions=True)

    async def shutdown(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)
        await self.labflow.close()
        await self.llm.close()
