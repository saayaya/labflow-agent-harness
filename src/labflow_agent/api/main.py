"""FastAPI 应用工厂：lifespan 资源托管、严格本机 CORS、CSP 安全响应头与鉴权守卫。"""

from __future__ import annotations

import asyncio
import hmac
import logging
import secrets
import sqlite3
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.datastructures import MutableHeaders
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from labflow_agent.api.routes_inspect import router as inspect_router
from labflow_agent.api.routes_runs import router as runs_router
from labflow_agent.clients.base import LabFlowClient, LabFlowError
from labflow_agent.config import Settings, get_settings
from labflow_agent.harness.guardrails import GuardrailError
from labflow_agent.harness.llm_client import LLMClient
from labflow_agent.harness.manager import RunManager
from labflow_agent.local_secrets import operator_key

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"
MAX_REQUEST_BODY_BYTES = 1_048_576  # 1 MiB 请求体上限

STRICT_CSP = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self'; "
    "img-src 'self' data:; "
    "connect-src 'self'; "
    "font-src 'self'; "
    "form-action 'self'; "
    "object-src 'none'; "
    "base-uri 'none'; "
    "frame-ancestors 'none'"
)

DOCS_CSP = (
    "default-src 'self'; "
    "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
    "style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
    "img-src 'self' data: https://fastapi.tiangolo.com; "
    "connect-src 'self'; "
    "form-action 'self'; "
    "object-src 'none'; "
    "base-uri 'none'; "
    "frame-ancestors 'none'"
)

MUTATING_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})
PUBLIC_API_PATHS = frozenset({"/api/v1/health"})


def _secure(headers: MutableHeaders, path: str) -> None:
    headers["X-Content-Type-Options"] = "nosniff"
    headers["X-Frame-Options"] = "DENY"
    headers["Referrer-Policy"] = "no-referrer"
    headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
    headers["Content-Security-Policy"] = DOCS_CSP if path in ("/docs", "/redoc") else STRICT_CSP
    if path.startswith("/api/"):
        headers["Cache-Control"] = "no-store"


def _error_response(
    status_code: int, code: str, message: str, path: str = "/api/v1"
) -> JSONResponse:
    res = JSONResponse(
        status_code=status_code,
        content={"ok": False, "error": {"code": code, "message": message}},
    )
    _secure(res.headers, path)
    return res


SESSION_COOKIE = "labflow_session"
SESSION_SECONDS = 1800


def _matches(value: str, expected: str) -> bool:
    return bool(value) and hmac.compare_digest(value.encode(), expected.encode())


class SecurityAndWriteGuardMiddleware:
    """ASGI 层限流式请求体。原生 EventSource 可用同源短会话，审批另验操作者。"""

    def __init__(self, app: ASGIApp, settings: Settings) -> None:
        self.app = app
        self.cfg = settings
        self.origins = set(settings.cors_origin_list)
        self.api_key = settings.harness_api_key.get_secret_value()
        self.sessions: dict[str, float] = {}

    def _guard(self, request: Request) -> Response | None:
        path = request.url.path.rstrip("/")
        method = request.method
        if not path.startswith("/api/v1/") or method == "OPTIONS":
            return None
        login = path == "/api/v1/session" and method == "POST"
        header = request.headers.get("x-api-key", "")
        cookie = request.cookies.get(SESSION_COOKIE, "")
        request.state.operator_verified = _matches(
            request.headers.get("x-operator-key", ""), request.app.state.operator
        )
        request.state.session_active = self.sessions.get(cookie, 0) > time.monotonic()
        using_session = bool(self.api_key and not header)
        if (
            self.api_key
            and path not in PUBLIC_API_PATHS
            and not _matches(header, self.api_key)
            and (login or header or self.sessions.get(cookie, 0) <= time.monotonic())
        ):
            return _error_response(401, "UNAUTHORIZED", "需要有效服务密钥或控制台会话")
        if method not in MUTATING_METHODS:
            return None
        origin = request.headers.get("origin")
        if (using_session and not origin) or (
            origin is not None and origin.rstrip("/") not in self.origins
        ):
            return _error_response(403, "ORIGIN_FORBIDDEN", "来源不在允许列表中")

        privileged = (
            path in {"/api/v1/llm-config", "/api/v1/wiki/sync"}
            or path.startswith("/api/v1/llm-config/")
            or path.endswith(("/approve", "/reject", "/issue-token"))
            or (
                path == "/api/v1/runs"
                and not self.api_key
                and (self.cfg.labflow_mode == "live" or self.cfg.llm_mode == "openai")
            )
        )
        if privileged and not _matches(
            request.headers.get("x-operator-key", ""), request.app.state.operator
        ):
            return _error_response(403, "OPERATOR_REQUIRED", "此操作需要独立的操作者凭据")

        size = request.headers.get("content-length")
        if size is not None:
            if not size.isascii() or not size.isdecimal():
                return _error_response(400, "INVALID_LENGTH", "请求体长度无效")
            if len(size) > 12 or int(size) > MAX_REQUEST_BODY_BYTES:
                return _error_response(413, "PAYLOAD_TOO_LARGE", "请求体超过 1 MiB")
        return None

    def session(self, req: Request) -> Response:
        now = time.monotonic()
        self.sessions = {k: v for k, v in self.sessions.items() if v > now}
        previous = req.cookies.get(SESSION_COOKIE, "")
        self.sessions.pop(previous, None)
        res = JSONResponse({"ok": True, "data": {"authenticated": True}})
        if len(self.sessions) >= 128:
            return _error_response(429, "SESSION_LIMIT", "活动会话过多，请稍后重试")
        if self.api_key:
            token = secrets.token_urlsafe(32)
            self.sessions[token] = now + SESSION_SECONDS
            res.set_cookie(
                SESSION_COOKIE,
                token,
                max_age=SESSION_SECONDS,
                httponly=True,
                secure=req.url.scheme == "https",
                samesite="strict",
                path="/api/v1",
            )
        _secure(res.headers, req.url.path)
        return res

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        req = Request(scope)
        path = req.url.path
        denied = self._guard(req)
        if denied is not None:
            await denied(scope, receive, send)
            return

        async def secured(message: Message) -> None:
            if message["type"] == "http.response.start":
                _secure(MutableHeaders(scope=message), path)
            await send(message)

        if not path.startswith("/api/v1/") or req.method not in MUTATING_METHODS:
            await self.app(scope, receive, secured)
            return
        body = bytearray()
        while True:
            msg = await receive()
            if msg["type"] == "http.disconnect":
                return
            chunk = msg.get("body", b"")
            if len(body) + len(chunk) > MAX_REQUEST_BODY_BYTES:
                await _error_response(413, "PAYLOAD_TOO_LARGE", "请求体超过 1 MiB")(
                    scope, receive, send
                )
                return
            body.extend(chunk)
            if not msg.get("more_body", False):
                break

        media = req.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        if body and media != "application/json":
            await _error_response(415, "UNSUPPORTED_MEDIA_TYPE", "仅支持 application/json")(
                scope, receive, send
            )
            return
        if path == "/api/v1/session" and req.method == "POST":
            await self.session(req)(scope, receive, send)
            return
        if path == "/api/v1/session" and req.method == "DELETE":
            self.sessions.pop(req.cookies.get(SESSION_COOKIE, ""), None)
            res = JSONResponse({"ok": True, "data": {}})
            res.delete_cookie(SESSION_COOKIE, path="/api/v1")
            await res(scope, receive, secured)
            return

        first = True

        async def replay() -> Message:
            nonlocal first
            if first:
                first = False
                return {"type": "http.request", "body": bytes(body), "more_body": False}
            return await receive()

        await self.app(scope, replay, secured)


def create_app(
    settings: Settings | None = None,
    *,
    labflow_override: LabFlowClient | None = None,
    llm_override: LLMClient | None = None,
) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        application.state.operator = operator_key(
            cfg.workspace_dir, cfg.harness_operator_key.get_secret_value()
        )
        mgr = RunManager(
            cfg,
            labflow_override=labflow_override,
            llm_override=llm_override,
        )
        application.state.manager = mgr
        try:
            await mgr.startup()

            async def expire_periodically() -> None:
                while True:
                    try:
                        await mgr.expire_waiting()
                    except sqlite3.OperationalError:
                        logging.getLogger(__name__).warning("审批清理暂不可用，将在下一轮重试")
                    await asyncio.sleep(10)

            worker = asyncio.create_task(expire_periodically(), name="expire-approvals")
            try:
                yield
            finally:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)
        finally:
            await mgr.shutdown()

    app = FastAPI(
        title="LabFlow Agent Harness",
        description=(
            "《Internet应用开发》(23306046) 作业 2：基于 mcp==2.3.0 MCPServer、"
            "Skills 三层渐进式披露、LLM Wiki（SQLite FTS5）与 HITL 硬护栏的 AI Agent 工程平台。"
        ),
        version="0.1.0",
        lifespan=lifespan,
    )

    # Starlette LIFO：先注册内层安全守卫，后注册外层 CORSMiddleware（确保预检放行与错误头完整）
    app.add_middleware(SecurityAndWriteGuardMiddleware, settings=cfg)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origin_list,
        allow_credentials=False,
        allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
        allow_headers=["Content-Type", "X-API-Key", "X-Operator-Key", "Last-Event-ID"],
    )

    app.add_middleware(
        TrustedHostMiddleware,
        allowed_hosts=[urlsplit(origin).hostname or "" for origin in cfg.cors_origin_list],
        www_redirect=False,
    )

    @app.exception_handler(RequestValidationError)
    async def _invalid_body(req: Request, exc: RequestValidationError) -> JSONResponse:
        # Pydantic 的 errors() 中含原始 input、ctx，不能透传客户端。
        return _error_response(
            422, "INVALID_REQUEST", "请求字段格式、长度或类型不正确", req.url.path
        )

    @app.exception_handler(GuardrailError)
    async def _guardrail_handler(req: Request, exc: GuardrailError) -> JSONResponse:
        return _error_response(exc.status_code, exc.code, exc.message, req.url.path)

    @app.exception_handler(LabFlowError)
    async def _labflow_handler(req: Request, exc: LabFlowError) -> JSONResponse:
        return _error_response(exc.status_code, exc.code, exc.message, req.url.path)

    @app.exception_handler(ValueError)
    async def _value_handler(req: Request, exc: ValueError) -> JSONResponse:
        return _error_response(400, "VALIDATION_ERROR", str(exc), req.url.path)

    app.include_router(runs_router)
    app.include_router(inspect_router)

    if STATIC_DIR.is_dir():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    async def index_page() -> Response:
        index_file = STATIC_DIR / "index.html"
        if index_file.is_file():
            return FileResponse(index_file, media_type="text/html; charset=utf-8")
        return JSONResponse(
            {
                "ok": True,
                "message": "LabFlow Agent Harness API 正在运行，请访问 /docs 查看 OpenAPI 文档。",
            }
        )

    return app
