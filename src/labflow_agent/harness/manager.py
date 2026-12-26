"""FastAPI lifespan 托管的后台任务调度器与完整应用容器（RunManager）。"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Coroutine
from datetime import datetime
from typing import Any, Literal

from pydantic import SecretStr

from labflow_agent.clients.base import BEIJING_TZ, LabFlowClient
from labflow_agent.clients.live_labflow import LiveLabFlowClient
from labflow_agent.clients.sandbox_labflow import SandboxLabFlowClient
from labflow_agent.config import Settings, validate_http_url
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
        self._retired_llms: list[LLMClient] = []
        self._config_lock = asyncio.Lock()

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

    def get_llm_config_public(self) -> dict[str, Any]:
        """返回脱敏后的推理引擎配置（绝不回显明文 API Key）。"""
        raw_key = self.settings.llm_api_key.get_secret_value().strip()
        if len(raw_key) >= 8:
            masked = f"{raw_key[:3]}***{raw_key[-4:]}"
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

    def _persist_llm_env(
        self,
        *,
        llm_mode: str,
        llm_base_url: str,
        llm_model: str,
        llm_api_key: str,
    ) -> None:
        """安全地将 LLM_* 4 项配置写入工作区 .env（已 gitignore，绝不修改其他安全配置）。"""
        ws = self.settings.workspace_dir.resolve()
        env_path = ws / ".env"
        check_no_symlink_components(env_path, ws)
        if not env_path.resolve().is_relative_to(ws):
            raise ValueError("拒绝写入工作区外的 .env 文件")

        updates = {
            "LLM_MODE": llm_mode,
            "LLM_BASE_URL": llm_base_url,
            "LLM_API_KEY": llm_api_key,
            "LLM_MODEL": llm_model,
        }
        for k, v in updates.items():
            if any(ch in v for ch in ("\r", "\n", "\x00")):
                raise ValueError(f"{k} 不允许包含换行或控制字符")

        if env_path.is_file():
            existing_lines = env_path.read_text(encoding="utf-8").splitlines()
        else:
            example_path = ws / ".env.example"
            existing_lines = (
                example_path.read_text(encoding="utf-8").splitlines()
                if example_path.is_file() and not example_path.is_symlink()
                else []
            )

        seen: set[str] = set()
        new_lines: list[str] = []
        for line in existing_lines:
            stripped = line.strip()
            matched_key = None
            if stripped and not stripped.startswith("#") and "=" in stripped:
                key_part = stripped.split("=", 1)[0].strip()
                if key_part in updates:
                    matched_key = key_part
            if matched_key is not None:
                new_lines.append(f"{matched_key}={updates[matched_key]}")
                seen.add(matched_key)
            else:
                new_lines.append(line)

        for k, v in updates.items():
            if k not in seen:
                new_lines.append(f"{k}={v}")

        env_path.write_text("\n".join(new_lines) + "\n", encoding="utf-8")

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
        clean_url = validate_http_url(llm_base_url, "LLM_BASE_URL")
        clean_model = llm_model.strip()
        if any(ch in clean_model for ch in ("\r", "\n", "\x00")):
            raise ValueError("LLM_MODEL 不允许包含换行或控制字符")
        if llm_mode == "openai" and not clean_model:
            raise ValueError("切换到 openai 模式时必须填写模型名称（如 deepseek-chat / qwen-plus）")

        async with self._config_lock:
            existing_key = self.settings.llm_api_key.get_secret_value().strip()
            if clear_api_key:
                final_key = ""
            elif llm_api_key is not None and llm_api_key.strip() != "":
                cleaned_key = llm_api_key.strip()
                if any(ch in cleaned_key for ch in ("\r", "\n", "\x00")):
                    raise ValueError("LLM_API_KEY 不允许包含换行或控制字符")
                final_key = cleaned_key
            else:
                final_key = existing_key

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
                self._persist_llm_env(
                    llm_mode=llm_mode,
                    llm_base_url=clean_url,
                    llm_model=clean_model or self.settings.llm_model,
                    llm_api_key=final_key,
                )

            old_llm = self.llm
            self.settings.llm_mode = llm_mode
            self.settings.llm_base_url = clean_url
            if clean_model:
                self.settings.llm_model = clean_model
            self.settings.llm_api_key = SecretStr(final_key)
            self.llm = new_llm
            self.engine.set_llm_client(new_llm)

            if not self._tasks:
                await old_llm.close()
            else:
                self._retired_llms.append(old_llm)

        await self.audit.log(
            run_id=None,
            tool_name="llm_config",
            risk_level="WRITE",
            action="LLM_CONFIG_UPDATED",
            detail={
                "llm_mode": self.settings.llm_mode,
                "llm_base_url": self.settings.llm_base_url,
                "llm_model": self.settings.llm_model,
                "has_api_key": bool(self.settings.llm_api_key.get_secret_value().strip()),
                "persisted_to_env": persist_to_env,
            },
        )
        return self.get_llm_config_public()

    async def shutdown(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)
        await self.labflow.close()
        await self.llm.close()
        for old in self._retired_llms:
            await old.close()
        self._retired_llms.clear()
