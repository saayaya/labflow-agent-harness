"""作业 1 LabFlow Web 实机 HTTP 客户端（LiveLabFlowClient）契约与单飞登录锁测试。"""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from labflow_agent.clients.base import LabFlowError
from labflow_agent.clients.live_labflow import LiveLabFlowClient


@pytest.mark.asyncio
async def test_live_client_single_flight_login_no_cookie_and_contract_parity() -> None:
    login_calls = 0
    seen_cookies: list[str | None] = []
    token_seq = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal login_calls, token_seq
        seen_cookies.append(request.headers.get("cookie"))

        if request.url.path == "/api/v1/auth/login":
            login_calls += 1
            token_seq += 1
            body = json.loads(request.content.decode("utf-8"))
            assert body["includeToken"] is True
            return httpx.Response(
                200,
                headers={"Set-Cookie": "labflow_session=should_be_cleared; Path=/; HttpOnly"},
                json={"ok": True, "data": {"token": f"jwt-token-{token_seq}"}},
            )

        if request.url.path == "/api/v1/health":
            return httpx.Response(200, json={"ok": True, "data": {"status": "healthy"}})

        auth = request.headers.get("authorization", "")
        is_post_tasks = request.url.path == "/api/v1/tasks" and request.method == "POST"
        if auth == "Bearer jwt-token-1" and is_post_tasks:
            return httpx.Response(
                401,
                json={"ok": False, "error": {"code": "TOKEN_EXPIRED", "message": "Token 已过期"}},
            )

        if request.url.path == "/api/v1/tasks" and request.method == "GET":
            assert request.url.params.get("limit") == "100"
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "data": [
                        {
                            "id": 9,
                            "title": "实机任务样本",
                            "description": "来自作业 1",
                            "status": "TODO",
                            "priority": "HIGH",
                            "dueDate": "2026-12-31T23:59:00+08:00",
                            "teamId": 2,
                            "team": {"code": "AI-02"},
                            "creatorId": 3,
                            "creator": {"name": "Agent 助手"},
                            "assigneeId": 3,
                            "assignee": {"name": "Agent 助手"},
                            "updatedAt": "2026-12-26T10:00:00+08:00",
                        }
                    ],
                },
            )

        if request.url.path == "/api/v1/tasks" and request.method == "POST":
            assert auth == "Bearer jwt-token-2"
            payload = json.loads(request.content.decode("utf-8"))
            assert "+08:00" in payload["dueDate"]
            return httpx.Response(
                201,
                json={
                    "ok": True,
                    "data": {
                        "id": 10,
                        "title": payload["title"],
                        "description": payload["description"],
                        "status": "TODO",
                        "priority": payload["priority"],
                        "dueDate": payload["dueDate"],
                        "teamId": 2,
                        "team": {"code": "AI-02"},
                        "creatorId": 3,
                        "creator": {"name": "Agent 助手"},
                        "updatedAt": "2026-12-26T10:05:00+08:00",
                    },
                },
            )

        if request.url.path == "/api/v1/docs/nextjs-rendering-strategies":
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "data": {
                        "id": 1,
                        "slug": "nextjs-rendering-strategies",
                        "title": "Next.js 渲染策略",
                        "excerpt": "摘要",
                        "contentMd": "# 正文\n\nSSG 与 SSR",
                        "tags": ["Next.js", "SSR"],
                        "isPublic": True,
                        "teamId": 1,
                        "team": {"code": "COMM-01"},
                        "authorId": 1,
                        "author": {"name": "林导师"},
                        "updatedAt": "2026-12-26T10:00:00+08:00",
                    },
                },
            )

        if request.url.path == "/api/v1/tasks/1" and request.method == "DELETE":
            return httpx.Response(
                403,
                json={"ok": False, "error": {"code": "FORBIDDEN", "message": "仅创建者或管理员"}},
            )

        return httpx.Response(
            404,
            json={"ok": False, "error": {"code": "NOT_FOUND", "message": "404"}},
        )

    client = LiveLabFlowClient(
        base_url="http://127.0.0.1:3000",
        email="agent@shu.edu.cn",
        password="Agent123!",
        transport=httpx.MockTransport(handler),
    )
    try:
        # 1) 健康探针不触发登录
        health = await client.check_public_health()
        assert health["reachable"] is True
        assert login_calls == 0

        # 2) 并发调用 get_task 与 get_doc -> 单飞锁保证仅登录 1 次，且不回传 Cookie
        t_item, doc_item = await asyncio.gather(
            client.get_task(9),
            client.get_doc("nextjs-rendering-strategies"),
        )
        assert login_calls == 1
        assert t_item is not None and t_item.id == 9 and t_item.team_code == "AI-02"
        assert doc_item.content_md.startswith("# 正文")
        assert all(c is None for c in seen_cookies)

        # 3) 401 TOKEN_EXPIRED 自动刷新 token 后重试成功，并自动补齐 +08:00 时区
        created = await client.create_task(title="自动续期测试", due_date="2026-12-31")
        assert created.id == 10
        assert login_calls == 2

        # 4) 跨权限删除 403 精准透传
        with pytest.raises(LabFlowError) as exc_403:
            await client.delete_task(1)
        assert exc_403.value.status_code == 403
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_live_client_connect_error_wrapped_and_concurrent_401_single_flight() -> None:
    def offline_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    offline = LiveLabFlowClient(
        base_url="http://127.0.0.1:39999",
        email="agent@shu.edu.cn",
        password="Agent123!",
        transport=httpx.MockTransport(offline_handler),
    )
    try:
        with pytest.raises(LabFlowError) as exc:
            await offline.list_tasks()
        assert exc.value.status_code == 503
        assert exc.value.code == "UPSTREAM_UNREACHABLE"
    finally:
        await offline.close()

    # 并发 2 个请求同时遇 401 TOKEN_EXPIRED -> 单飞刷新锁保证只重新登录 1 次
    login_count = 0

    def refresh_handler(request: httpx.Request) -> httpx.Response:
        nonlocal login_count
        if request.url.path == "/api/v1/auth/login":
            login_count += 1
            return httpx.Response(200, json={"ok": True, "data": {"token": f"tok-{login_count}"}})
        if request.headers.get("authorization") == "Bearer tok-1":
            return httpx.Response(
                401,
                json={"ok": False, "error": {"code": "TOKEN_EXPIRED", "message": "expired"}},
            )
        return httpx.Response(200, json={"ok": True, "data": []})

    client = LiveLabFlowClient(
        base_url="http://127.0.0.1:3000",
        email="agent@shu.edu.cn",
        password="Agent123!",
        transport=httpx.MockTransport(refresh_handler),
    )
    try:
        await client._login()
        assert login_count == 1
        r1, r2 = await asyncio.gather(client.list_tasks(), client.list_tasks())
        assert r1 == [] and r2 == []
        assert login_count == 2  # 仅刷新 1 次，绝不触发 2 次并发登录
    finally:
        await client.close()
