"""可观测性、Skills 三层披露检查、LLM Wiki 混合检索、安全审计与 MCP 配置只读路由。"""

from __future__ import annotations

from typing import Any, Literal

import httpx
from fastapi import APIRouter, Query, Request
from pydantic import BaseModel, Field

from labflow_agent.harness.guardrails import GuardrailError
from labflow_agent.harness.manager import RunManager
from labflow_agent.model_access import PinnedModelTransport, check_model

router = APIRouter(prefix="/api/v1", tags=["Observability & Knowledge"])

LLM_PRESETS: list[dict[str, str]] = [
    {
        "id": "demo",
        "label": "离线 Demo（零 Key）",
        "llm_mode": "demo",
        "llm_base_url": "https://api.deepseek.com/v1",
        "llm_model": "deepseek-chat",
    },
    {
        "id": "deepseek",
        "label": "DeepSeek",
        "llm_mode": "openai",
        "llm_base_url": "https://api.deepseek.com/v1",
        "llm_model": "deepseek-chat",
    },
    {
        "id": "qwen",
        "label": "通义千问 (Qwen)",
        "llm_mode": "openai",
        "llm_base_url": "https://dashscope.aliyuncs.com/compatible-mode/v1",
        "llm_model": "qwen-plus",
    },
    {
        "id": "kimi",
        "label": "Kimi (Moonshot)",
        "llm_mode": "openai",
        "llm_base_url": "https://api.moonshot.cn/v1",
        "llm_model": "moonshot-v1-8k",
    },
    {
        "id": "ollama",
        "label": "本机 Ollama（无需 Key）",
        "llm_mode": "openai",
        "llm_base_url": "http://127.0.0.1:11434/v1",
        "llm_model": "qwen2.5:7b",
    },
]


class WikiSearchRequest(BaseModel):
    query: str = Field(..., min_length=1, max_length=120, description="中文或英文检索关键词")
    top_k: int = Field(default=6, ge=1, le=15, description="最大返回条数")


class UpdateLlmConfigRequest(BaseModel):
    llm_mode: Literal["demo", "openai"] = Field(description="推理模式：demo 或 openai")
    llm_base_url: str = Field(
        default="https://api.deepseek.com/v1",
        min_length=8,
        max_length=256,
        description="OpenAI 兼容 API Base URL（不含末尾 /chat/completions）",
    )
    llm_model: str = Field(
        default="deepseek-chat",
        max_length=120,
        description="模型名称（如 deepseek-chat / qwen-plus / qwen2.5:7b）",
    )
    llm_api_key: str | None = Field(
        default=None,
        max_length=256,
        description="API Key（仅同一端点可留空沿用）",
    )
    clear_api_key: bool = Field(default=False, description="是否清除当前已存 API Key")
    persist_to_env: bool = Field(
        default=False,
        description="是否同步写入本地 .env 文件（已加入 .gitignore，重启仍生效）",
    )


class TestLlmConfigRequest(BaseModel):
    clear_api_key: bool = False
    llm_mode: Literal["demo", "openai"] = "openai"
    llm_base_url: str = Field(default="https://api.deepseek.com/v1", max_length=256)
    llm_model: str = Field(default="deepseek-chat", max_length=120)
    llm_api_key: str | None = Field(default=None, max_length=256)


def _get_manager(request: Request) -> RunManager:
    mgr: RunManager = request.app.state.manager
    return mgr


@router.get("/health")
async def health(request: Request) -> dict[str, Any]:
    mgr = _get_manager(request)
    db_info = await mgr.db.check_health()
    upstream = await mgr.labflow.check_public_health()
    _block, l1_tokens, full_tokens = mgr.skills.format_l1_prompt_block()
    return {
        "ok": True,
        "data": {
            "service": "labflow-agent-harness",
            "session_required": bool(mgr.settings.harness_api_key.get_secret_value()),
            "session_active": request.state.session_active,
            "version": "0.1.0",
            "mcp_sdk": "2.3.0",
            "llm_mode": mgr.settings.llm_mode,
            "llm_model": mgr.llm.model_name,
            "labflow_mode": mgr.settings.labflow_mode,
            "db": db_info,
            "labflow_upstream": upstream,
            "skills_tokens": {
                "estimate": "UTF-8 bytes / 3, rounded up",
                "l1": l1_tokens,
                "full": full_tokens,
                "saved": max(0, full_tokens - l1_tokens),
            },
        },
    }


@router.get("/skills")
async def list_skills(request: Request) -> dict[str, Any]:
    mgr = _get_manager(request)
    catalog = mgr.skills.list_l1_catalog()
    _block, l1_tokens, full_tokens = mgr.skills.format_l1_prompt_block()
    saved = max(0, full_tokens - l1_tokens)
    saved_pct = round((saved / full_tokens) * 100, 1) if full_tokens > 0 else 0.0
    return {
        "ok": True,
        "data": {
            "skills": [c.model_dump() for c in catalog],
            "metrics": {
                "estimate": "UTF-8 bytes / 3, rounded up",
                "l1_tokens": l1_tokens,
                "full_tokens": full_tokens,
                "saved_tokens": saved,
                "saved_percent": saved_pct,
            },
        },
    }


@router.get("/skills/{name}")
async def inspect_skill(
    name: str,
    request: Request,
    ref: str | None = Query(default=None, description="可选 L3 细则文件名，如 template.md"),
) -> dict[str, Any]:
    mgr = _get_manager(request)
    try:
        loaded = mgr.skills.load_skill(name, reference_file=ref)
    except FileNotFoundError as exc:
        raise GuardrailError(404, "SKILL_NOT_FOUND", str(exc)) from exc
    except ValueError as exc:
        raise GuardrailError(400, "INVALID_SKILL_REQUEST", str(exc)) from exc
    return {"ok": True, "data": loaded.model_dump()}


@router.post("/wiki/sync")
async def sync_wiki(request: Request) -> dict[str, Any]:
    """重新索引本地材料和当前上游身份可见的文档。"""
    mgr = _get_manager(request)
    count = await mgr.wiki.sync_corpus(labflow_client=mgr.labflow)
    await mgr.audit.log(
        run_id=None,
        tool_name="wiki_sync",
        risk_level="WRITE",
        action="WIKI_SYNC",
        detail={"indexed": count, "mode": mgr.settings.labflow_mode},
    )
    return {"ok": True, "data": {"indexed": count}}


@router.get("/wiki")
async def list_wiki(request: Request) -> dict[str, Any]:
    mgr = _get_manager(request)
    docs = await mgr.wiki.list_all_docs()
    return {
        "ok": True,
        "data": {
            "index_md": mgr.wiki.read_index_markdown(),
            "docs": [
                {
                    "slug": d.slug,
                    "title": d.title,
                    "source_type": d.source_type,
                    "tags": d.tags,
                    "has_conflict": d.has_conflict,
                    "source_refs": d.source_refs,
                    "updated_at": d.updated_at,
                    "excerpt": " ".join(d.body.split())[:160],
                }
                for d in docs
            ],
        },
    }


@router.get("/wiki/{slug}")
async def get_wiki_doc(slug: str, request: Request) -> dict[str, Any]:
    mgr = _get_manager(request)
    try:
        doc = await mgr.wiki.get_doc(slug)
    except ValueError as exc:
        raise GuardrailError(400, "INVALID_SLUG", str(exc)) from exc
    if doc is None:
        raise GuardrailError(404, "WIKI_DOC_NOT_FOUND", f"知识库文档 {slug} 不存在")
    return {"ok": True, "data": doc.model_dump()}


@router.post("/wiki/search")
async def search_wiki(body: WikiSearchRequest, request: Request) -> dict[str, Any]:
    mgr = _get_manager(request)
    hits = await mgr.wiki.search(body.query, top_k=body.top_k)
    return {"ok": True, "data": {"query": body.query, "hits": [h.model_dump() for h in hits]}}


@router.get("/audit")
async def get_audit_logs(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
) -> dict[str, Any]:
    mgr = _get_manager(request)
    logs = await mgr.audit.list_recent(limit=limit)
    approvals = await mgr.hitl.list_approvals(limit=30)
    return {
        "ok": True,
        "data": {
            "logs": [entry.model_dump() for entry in logs],
            "approvals": [apr.model_dump() for apr in approvals],
        },
    }


@router.get("/memory")
async def get_memory_snapshot(request: Request) -> dict[str, Any]:
    mgr = _get_manager(request)
    return {"ok": True, "data": mgr.context.load_memory_snapshot()}


@router.get("/llm-config")
async def get_llm_config(request: Request) -> dict[str, Any]:
    """查看当前推理引擎配置（API Key 仅返回脱敏掩码，绝不回显明文）。"""
    mgr = _get_manager(request)
    return {
        "ok": True,
        "data": {
            **mgr.get_llm_config_public(),
            "presets": LLM_PRESETS,
        },
    }


@router.post("/llm-config")
async def update_llm_config(
    body: UpdateLlmConfigRequest,
    request: Request,
) -> dict[str, Any]:
    """在 Web 控制台内快捷配置或切换 Demo / OpenAI 兼容大模型 API。"""
    mgr = _get_manager(request)
    updated = await mgr.update_llm_config(
        llm_mode=body.llm_mode,
        llm_base_url=body.llm_base_url,
        llm_model=body.llm_model,
        llm_api_key=body.llm_api_key,
        clear_api_key=body.clear_api_key,
        persist_to_env=body.persist_to_env,
    )
    return {"ok": True, "data": {**updated, "presets": LLM_PRESETS}}


@router.post("/llm-config/test")
async def test_llm_config(
    body: TestLlmConfigRequest,
    request: Request,
) -> dict[str, Any]:
    """轻量探测 OpenAI 兼容接口连通性（GET /models，不消耗对话 Token）。"""
    mgr = _get_manager(request)
    if body.llm_mode == "demo":
        return {
            "ok": True,
            "data": {"reachable": True, "message": "离线 Demo 引擎就绪，无需 API Key。"},
        }

    check_model(body.llm_model)
    clean_url, raw_key = mgr.resolve_model_credentials(
        body.llm_base_url, body.llm_api_key, body.clear_api_key
    )
    headers: dict[str, str] = {"Accept": "application/json"}
    if raw_key:
        headers["Authorization"] = f"Bearer {raw_key}"

    try:
        async with (
            httpx.AsyncClient(
                base_url=clean_url,
                transport=PinnedModelTransport(clean_url),
                trust_env=False,
                follow_redirects=False,
                timeout=httpx.Timeout(8.0, connect=4.0),
            ) as client,
            client.stream("GET", "/models", headers=headers) as res,
        ):
            status = res.status_code
    except httpx.HTTPError:
        return {
            "ok": True,
            "data": {"reachable": False, "message": "无法连接模型服务，请核对网络和出站策略"},
        }

    if status == 200:
        return {
            "ok": True,
            "data": {
                "reachable": True,
                "status_code": 200,
                "message": "模型列表接口可达（HTTP 200）。未验证指定模型的推理或工具调用。",
            },
        }
    if status in (401, 403):
        return {
            "ok": True,
            "data": {
                "reachable": False,
                "status_code": status,
                "message": f"鉴权未通过（HTTP {status}），请核对 API Key 是否有效。",
            },
        }
    return {
        "ok": True,
        "data": {
            "reachable": False,
            "status_code": status,
            "message": (f"接口返回 HTTP {status}，请确认 Base URL（需以 /v1 结尾）是否正确。"),
        },
    }


@router.get("/mcp-config")
async def get_mcp_config(request: Request) -> dict[str, Any]:
    mgr = _get_manager(request)
    ws_resolved = mgr.settings.workspace_dir.resolve()
    ws_posix = str(ws_resolved).replace("\\", "/")
    # 最小配置仅从受控字段构造，不转发本机示例文件或其他服务的凭据。
    config_obj = {
        "mcpServers": {
            "labflow-agent-mcp": {
                "command": "uv",
                "args": ["--directory", ws_posix, "run", "labflow-agent", "mcp"],
                "env": {
                    "PYTHONUTF8": "1",
                    "HARNESS_WORKSPACE_DIR": ws_posix,
                    "LABFLOW_MODE": mgr.settings.labflow_mode,
                    "LABFLOW_BASE_URL": mgr.settings.labflow_base_url,
                },
            }
        }
    }
    return {
        "ok": True,
        "data": {
            "mcp_sdk": "mcp==2.3.0 (MCPServer)",
            "transport": "stdio (UTF-8)",
            "tools": [
                {
                    "name": s.name,
                    "title": s.title,
                    "risk_level": s.risk_level,
                    "destructive_hint": s.destructive_hint,
                }
                for s in mgr.registry.list_specs()
            ],
            "resources": [
                "labflow://teams",
                "labflow://tasks/overdue",
                "labflow://wiki/index",
            ],
            "prompts": ["weekly_standup_prompt", "wiki_compile_prompt"],
            "config_json": config_obj,
        },
    }
