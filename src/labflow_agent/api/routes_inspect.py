"""可观测性、Skills 三层披露检查、LLM Wiki 混合检索、安全审计与 MCP 配置只读路由。"""

from __future__ import annotations

import json
from typing import Any

from fastapi import APIRouter, Query, Request
from pydantic import BaseModel, Field

from labflow_agent.harness.guardrails import GuardrailError
from labflow_agent.harness.manager import RunManager

router = APIRouter(prefix="/api/v1", tags=["Observability & Knowledge"])


class WikiSearchRequest(BaseModel):
    query: str = Field(..., min_length=1, max_length=120, description="中文或英文检索关键词")
    top_k: int = Field(default=6, ge=1, le=15, description="最大返回条数")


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
            "version": "0.1.0",
            "mcp_sdk": "2.3.0",
            "llm_mode": mgr.settings.llm_mode,
            "llm_model": mgr.llm.model_name,
            "labflow_mode": mgr.settings.labflow_mode,
            "db": db_info,
            "labflow_upstream": upstream,
            "skills_tokens": {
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


@router.get("/mcp-config")
async def get_mcp_config(request: Request) -> dict[str, Any]:
    mgr = _get_manager(request)
    ws_posix = str(mgr.settings.workspace_dir).replace("\\", "/")
    cfg_path = mgr.settings.workspace_dir / "configs" / "mcp.example.json"
    if cfg_path.is_file():
        config_obj = json.loads(cfg_path.read_text(encoding="utf-8"))
        # 动态替换为当前运行工作区绝对路径，避免返回写死的开发者本机路径
        server_cfg = config_obj.get("mcpServers", {}).get("labflow-agent-mcp")
        if isinstance(server_cfg, dict):
            args_list = server_cfg.get("args")
            if (
                isinstance(args_list, list)
                and len(args_list) >= 2
                and args_list[0] == "--directory"
            ):
                args_list[1] = ws_posix
            env_map = server_cfg.get("env")
            if isinstance(env_map, dict):
                env_map["HARNESS_WORKSPACE_DIR"] = ws_posix
                env_map["LABFLOW_MODE"] = mgr.settings.labflow_mode
                env_map["LABFLOW_BASE_URL"] = mgr.settings.labflow_base_url
    else:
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
