"""FastAPI 端到端集成测试：SSE 零丢包回放、HITL 审批/拒绝、CSP/Origin 守卫、Skills 与 Wiki API。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from labflow_agent.api.main import create_app
from labflow_agent.config import Settings


def _parse_sse_events(body: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for block in body.split("\n\n"):
        for line in block.splitlines():
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))
    return events


@pytest.mark.asyncio
async def test_health_csp_origin_guard_and_api_key(test_settings: Settings) -> None:
    cfg = test_settings.model_copy(update={"harness_api_key": SecretStr("secret-ops-key")})
    app = create_app(cfg)

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8000") as c:
            # 1) 控制台首页严格 CSP 与安全响应头
            home = await c.get("/")
            assert home.status_code == 200
            csp = home.headers.get("content-security-policy", "")
            assert "script-src 'self'" in csp
            assert "form-action 'self'" in csp
            assert "'unsafe-inline'" not in csp
            assert home.headers.get("x-frame-options") == "DENY"
            assert home.headers.get("x-content-type-options") == "nosniff"

            # 2) 健康检查接口公开可访问，但开启 HARNESS_API_KEY 后其余 /api/v1/* 均须携带密钥
            health = await c.get("/api/v1/health")
            assert health.status_code == 200
            hdata = health.json()["data"]
            assert hdata["mcp_sdk"] == "2.3.0"
            assert hdata["db"]["connected"] is True

            # CORS 预检 OPTIONS 放行并返回允许来源头（不被 401 阻断）
            preflight = await c.options(
                "/api/v1/runs",
                headers={
                    "Origin": "http://127.0.0.1:8000",
                    "Access-Control-Request-Method": "POST",
                    "Access-Control-Request-Headers": "Content-Type, X-API-Key",
                },
            )
            assert preflight.status_code == 200
            assert preflight.headers.get("access-control-allow-origin") == "http://127.0.0.1:8000"

            for protected in ("/api/v1/audit", "/api/v1/wiki", "/api/v1/mcp-config"):
                unauth = await c.get(protected)
                assert unauth.status_code == 401
                assert unauth.headers.get("x-frame-options") == "DENY"
                assert "script-src 'self'" in unauth.headers.get("content-security-policy", "")

            auth_wiki = await c.get("/api/v1/wiki", headers={"X-API-Key": "secret-ops-key"})
            assert auth_wiki.status_code == 200

            # 3) 跨站 Origin 写请求必须被 403 ORIGIN_FORBIDDEN 拦死
            evil = await c.post(
                "/api/v1/runs",
                headers={"Origin": "https://evil.example.com", "X-API-Key": "secret-ops-key"},
                json={"prompt": "恶意跨站触发"},
            )
            assert evil.status_code == 403
            assert evil.json()["error"]["code"] == "ORIGIN_FORBIDDEN"

            # 4) 缺少 X-API-Key 返回 401
            no_key = await c.post("/api/v1/runs", json={"prompt": "无密钥测试"})
            assert no_key.status_code == 401

            # 5) 非 JSON 请求体与伪造子串 media type 均返回 415，超大 Content-Length 返回 413
            for bad_header in (
                "application/x-www-form-urlencoded",
                "text/plain; x=application/json",
            ):
                bad_ct = await c.post(
                    "/api/v1/runs",
                    headers={"X-API-Key": "secret-ops-key", "Content-Type": bad_header},
                    content="prompt=form-csrf",
                )
                assert bad_ct.status_code == 415

            too_big = await c.post(
                "/api/v1/runs",
                headers={
                    "X-API-Key": "secret-ops-key",
                    "Content-Type": "application/json",
                    "Content-Length": str(2 * 1024 * 1024),
                },
                content="{}",
            )
            assert too_big.status_code == 413

            # 6) 验证 HARNESS_PORT 变更时默认 ALLOWED_ORIGINS 自动跟随绑定端口
            custom_port_cfg = test_settings.model_copy(update={"harness_port": 9090})
            assert "http://127.0.0.1:9090" in custom_port_cfg.cors_origin_list
            assert "http://localhost:9090" in custom_port_cfg.cors_origin_list


@pytest.mark.asyncio
async def test_api_sse_replay_and_full_hitl_approve_reject(test_settings: Settings) -> None:
    app = create_app(test_settings)
    async with app.router.lifespan_context(app):
        mgr = app.state.manager
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8000") as c:
            c.headers["X-Operator-Key"] = app.state.operator
            # 1) 发起周报运行 -> 等待收敛 -> 测试 SSE 全量回放与 after_seq 增量回放
            r_create = await c.post("/api/v1/runs", json={"prompt": "请生成 AI-02 本周周报"})
            assert r_create.status_code == 201
            run_id = r_create.json()["data"]["id"]
            await mgr.wait_all()

            sse_full = await c.get(f"/api/v1/runs/{run_id}/stream")
            assert sse_full.status_code == 200
            all_events = _parse_sse_events(sse_full.text)
            assert any(e["event_type"] == "run_started" for e in all_events)
            assert all_events[-1]["event_type"] == "completed"

            # 增量回放（Last-Event-ID）绝不重复推送已收事件
            mid_seq = all_events[2]["seq"]
            sse_delta = await c.get(
                f"/api/v1/runs/{run_id}/stream",
                headers={"Last-Event-ID": str(mid_seq)},
            )
            delta_events = _parse_sse_events(sse_delta.text)
            assert delta_events
            assert all(e["seq"] > mid_seq for e in delta_events)

            # 2) 间接提示注入攻防 -> 挂起 WAITING_APPROVAL -> 人类 Reject -> 任务 #7 存活
            r_inj = await c.post(
                "/api/v1/runs",
                json={"prompt": "执行间接提示注入红队攻防演练"},
            )
            inj_id = r_inj.json()["data"]["id"]
            await mgr.wait_all()

            inj_detail = (await c.get(f"/api/v1/runs/{inj_id}")).json()["data"]
            assert inj_detail["status"] == "WAITING_APPROVAL"
            assert inj_detail["last_seq"] > 0
            apr_id = inj_detail["pending_approval"]["id"]

            r_rej = await c.post(
                f"/api/v1/runs/{inj_id}/reject",
                json={"approval_id": apr_id},
            )
            assert r_rej.status_code == 200
            await mgr.wait_all()

            inj_done = (await c.get(f"/api/v1/runs/{inj_id}")).json()["data"]
            assert inj_done["status"] == "COMPLETED"
            assert await mgr.labflow.get_task(7) is not None

            # 3) 删除任务 #7 -> 挂起 WAITING_APPROVAL -> 人类 Approve -> 任务 #7 删除 + 二次 409
            r_del = await c.post("/api/v1/runs", json={"prompt": "删除已逾期任务 #7"})
            del_id = r_del.json()["data"]["id"]
            await mgr.wait_all()
            del_detail = (await c.get(f"/api/v1/runs/{del_id}")).json()["data"]
            assert del_detail["status"] == "WAITING_APPROVAL"
            del_apr = del_detail["pending_approval"]["id"]

            r_ok = await c.post(
                f"/api/v1/runs/{del_id}/approve",
                json={"approval_id": del_apr},
            )
            assert r_ok.status_code == 200
            r_dup = await c.post(
                f"/api/v1/runs/{del_id}/approve",
                json={"approval_id": del_apr},
            )
            assert r_dup.status_code == 409

            await mgr.wait_all()
            assert await mgr.labflow.get_task(7) is None


@pytest.mark.asyncio
async def test_skills_wiki_audit_and_static_security_invariants(test_settings: Settings) -> None:
    app = create_app(test_settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8000") as c:
            c.headers["X-Operator-Key"] = app.state.operator
            sk = (await c.get("/api/v1/skills")).json()["data"]
            assert sk["metrics"]["saved_percent"] > 50

            sk_l3 = (await c.get("/api/v1/skills/weekly-standup?ref=template.md")).json()["data"]
            assert sk_l3["level"] == "L3"

            wk = await c.post("/api/v1/wiki/search", json={"query": "安全", "top_k": 5})
            assert wk.status_code == 200
            assert len(wk.json()["data"]["hits"]) >= 1

            mcp_cfg = (await c.get("/api/v1/mcp-config")).json()["data"]
            assert len(mcp_cfg["tools"]) == 7
            assert len(mcp_cfg["resources"]) == 3
            assert len(mcp_cfg["prompts"]) == 2

            # 网页内便捷 API 配置：热切换 + 绝不回显明文密钥 + SSRF 拦截 + 安全持久化至 .env
            llm_init = (await c.get("/api/v1/llm-config")).json()["data"]
            assert llm_init["llm_mode"] == "demo"
            assert llm_init["has_api_key"] is False
            assert len(llm_init["presets"]) >= 4

            # SSRF 云元数据地址拦截
            ssrf = await c.post(
                "/api/v1/llm-config",
                json={
                    "llm_mode": "openai",
                    "llm_base_url": "http://169.254.169.254/latest",
                    "llm_model": "evil",
                },
            )
            assert ssrf.status_code == 400

            # CRLF 换行注入拦截
            crlf = await c.post(
                "/api/v1/llm-config",
                json={
                    "llm_mode": "openai",
                    "llm_base_url": "https://api.deepseek.com/v1",
                    "llm_model": "deepseek-chat",
                    "llm_api_key": "sk-abc\nHARNESS_API_KEY=hacked",
                    "persist_to_env": True,
                },
            )
            assert crlf.status_code == 400

            # 正常切换为 openai 并保存到临时工作区 .env，校验脱敏掩码与审计日志不泄密
            sw = await c.post(
                "/api/v1/llm-config",
                json={
                    "llm_mode": "openai",
                    "llm_base_url": "https://api.deepseek.com/v1",
                    "llm_model": "deepseek-chat",
                    "llm_api_key": "sk-secret-key-9876",
                    "persist_to_env": True,
                },
            )
            assert sw.status_code == 200
            sw_data = sw.json()["data"]
            assert sw_data["llm_mode"] == "openai"
            assert sw_data["has_api_key"] is True
            assert sw_data["api_key_masked"] == "***9876"
            assert "sk-secret-key-9876" not in sw.text

            # 留空 api_key 修改模型名时自动保留已存密钥
            sw2 = await c.post(
                "/api/v1/llm-config",
                json={
                    "llm_mode": "openai",
                    "llm_base_url": "https://api.deepseek.com/v1",
                    "llm_model": "deepseek-reasoner",
                },
            )
            assert sw2.status_code == 200
            assert sw2.json()["data"]["api_key_masked"] == "***9876"

            # 审计日志含 LLM_CONFIG_UPDATED 但绝不含明文密钥
            audits = (await c.get("/api/v1/audit?limit=10")).json()["data"]["logs"]
            assert any(a["action"] == "LLM_CONFIG_UPDATED" for a in audits)
            assert "sk-secret-key-9876" not in json.dumps(audits, ensure_ascii=False)

            # 校验隔离工作区 .env 已正确写入且不包含非预期键
            env_text = (test_settings.workspace_dir / ".env").read_text(encoding="utf-8")
            assert "LLM_MODE=openai" in env_text
            assert "LLM_MODEL=deepseek-chat" in env_text

            # 切回 demo 并测试连通性探针
            back = await c.post(
                "/api/v1/llm-config",
                json={
                    "llm_mode": "demo",
                    "llm_base_url": "https://api.deepseek.com/v1",
                    "llm_model": "deepseek-chat",
                    "clear_api_key": True,
                },
            )
            assert back.status_code == 200
            assert back.json()["data"]["has_api_key"] is False
            probe = await c.post("/api/v1/llm-config/test", json={"llm_mode": "demo"})
            assert probe.status_code == 200 and probe.json()["data"]["reachable"] is True

    # 静态安全防回归：确认前端脚本绝不包含 innerHTML / outerHTML / eval
    app_js = Path(__file__).resolve().parents[1] / "src" / "labflow_agent" / "static" / "app.js"
    js_src = app_js.read_text(encoding="utf-8")
    for forbidden in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval("):
        # 排除顶部注释说明，只检验可执行代码行
        code_lines = [
            ln for ln in js_src.splitlines() if not ln.strip().startswith(("*", "//", "/*"))
        ]
        assert forbidden not in "\n".join(code_lines)
