"""FastAPI 应用工厂：lifespan 资源托管、严格本机 CORS、CSP 安全响应头与鉴权守卫。"""

from __future__ import annotations

import hmac
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint

from labflow_agent.api.routes_inspect import router as inspect_router
from labflow_agent.api.routes_runs import router as runs_router
from labflow_agent.clients.base import LabFlowClient, LabFlowError
from labflow_agent.config import Settings, get_settings
from labflow_agent.harness.guardrails import GuardrailError
from labflow_agent.harness.llm_client import LLMClient
from labflow_agent.harness.manager import RunManager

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


def _apply_security_headers(response: Response, path: str) -> Response:
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
    response.headers["Content-Security-Policy"] = (
        DOCS_CSP if path in ("/docs", "/redoc") else STRICT_CSP
    )
    return response


def _error_response(
    status_code: int, code: str, message: str, path: str = "/api/v1"
) -> JSONResponse:
    res = JSONResponse(
        status_code=status_code,
        content={"ok": False, "error": {"code": code, "message": message}},
    )
    _apply_security_headers(res, path)
    return res


class SecurityAndWriteGuardMiddleware(BaseHTTPMiddleware):
    """为全部响应注入安全头与严格 CSP，并对非公开 API 路由执行 API Key/Origin/JSON 守卫。"""

    def __init__(self, app: Any, settings: Settings) -> None:
        super().__init__(app)
        self._allowed_origins = set(settings.cors_origin_list)
        self._api_key = settings.harness_api_key.get_secret_value().strip()

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        path = request.url.path
        method = request.method.upper()

        # CORS 预检 OPTIONS 放行由外层 CORSMiddleware 处理
        if (
            self._api_key
            and path.startswith("/api/v1/")
            and method != "OPTIONS"
            and path not in PUBLIC_API_PATHS
        ):
            provided = request.headers.get("x-api-key", "").strip()
            if not provided or not hmac.compare_digest(provided, self._api_key):
                return _error_response(401, "UNAUTHORIZED", "缺少或无效的 X-API-Key", path)

        if path.startswith("/api/v1/") and method in MUTATING_METHODS:
            origin = request.headers.get("origin")
            if origin is not None:
                cleaned_origin = origin.strip().rstrip("/")
                if cleaned_origin not in self._allowed_origins:
                    return _error_response(
                        403,
                        "ORIGIN_FORBIDDEN",
                        f"拒绝跨站写请求：来源 {cleaned_origin} 不在允许白名单内",
                        path,
                    )

            # 先检查 Content-Length 头短路拦截超大请求体，再读取真实请求体覆盖 chunked 编码
            cl_header = request.headers.get("content-length", "").strip()
            if (
                cl_header.isascii()
                and cl_header.isdigit()
                and int(cl_header) > MAX_REQUEST_BODY_BYTES
            ):
                return _error_response(
                    413,
                    "PAYLOAD_TOO_LARGE",
                    "请求体超过 1 MiB 大小限制",
                    path,
                )
            raw_body = await request.body()
            if len(raw_body) > MAX_REQUEST_BODY_BYTES:
                return _error_response(
                    413,
                    "PAYLOAD_TOO_LARGE",
                    "请求体超过 1 MiB 大小限制",
                    path,
                )
            if len(raw_body) > 0:
                raw_ct = request.headers.get("content-type", "")
                media_type = raw_ct.split(";", 1)[0].strip().lower()
                if media_type != "application/json":
                    return _error_response(
                        415,
                        "UNSUPPORTED_MEDIA_TYPE",
                        "API 写接口仅接受 application/json 请求体",
                        path,
                    )

        response = await call_next(request)
        return _apply_security_headers(response, path)


def create_app(
    settings: Settings | None = None,
    *,
    labflow_override: LabFlowClient | None = None,
    llm_override: LLMClient | None = None,
) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        mgr = RunManager(
            cfg,
            labflow_override=labflow_override,
            llm_override=llm_override,
        )
        application.state.manager = mgr
        await mgr.startup()
        try:
            yield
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
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Content-Type", "X-API-Key", "Last-Event-ID"],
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
