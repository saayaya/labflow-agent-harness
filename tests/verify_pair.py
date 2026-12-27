"""Opt-in integration. LABFLOW_WEB_DIR must point at the trusted, built Web checkout.

Run with uv run --frozen pytest tests/verify_pair.py -s. Never takes a service URL.
Both HTTP services use a fresh temporary directory and independent ephemeral ports.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import shutil
import socket
import subprocess
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest
import uvicorn
from pydantic import SecretStr

from labflow_agent.api.main import create_app
from labflow_agent.clients.base import LabFlowError
from labflow_agent.config import Settings

HOST = "127.0.0.1"


@pytest.fixture
async def pair(test_settings: Settings) -> AsyncIterator[tuple[str, str, str, str]]:
    web = Path(os.environ["LABFLOW_WEB_DIR"]).resolve(strict=True)
    assert (web / ".next/BUILD_ID").is_file(), "Build LabFlow Web first"
    node = shutil.which("node")
    assert node
    with socket.socket() as temp:
        temp.bind((HOST, 0))
        web_port = temp.getsockname()[1]
    base = f"http://{HOST}:{web_port}"
    work = test_settings.workspace_dir
    env = dict(
        os.environ,
        NODE_ENV="production",
        APP_ORIGIN=base,
        COOKIE_SECURE="false",
        DATABASE_URL="file:" + (work / "pair.db").as_posix(),
        JWT_SECRET=secrets.token_hex(32),
        ALLOW_PROD_SEED="true",
    )
    for args in (["scripts/migrate.mjs"], ["node_modules/tsx/dist/cli.mjs", "prisma/seed.ts"]):
        subprocess.run([node, *args], cwd=web, env=env, timeout=90, check=True)  # noqa: S603
    proc = subprocess.Popen(  # noqa: S603
        [node, "scripts/serve.mjs", "-p", str(web_port)],
        cwd=web,
        env=env,
    )
    try:
        async with httpx.AsyncClient(base_url=base, trust_env=False) as check:
            for _ in range(100):
                assert proc.poll() is None
                try:
                    if (await check.get("/api/v1/health")).is_success:
                        break
                except httpx.TransportError:
                    pass
                await asyncio.sleep(0.2)
            else:
                pytest.fail("Web did not become ready")
        with socket.socket() as sock:
            sock.bind((HOST, 0))
            port = sock.getsockname()[1]
            service, operator = secrets.token_hex(24), secrets.token_hex(24)
            settings = test_settings.model_copy(
                update={
                    "labflow_mode": "live",
                    "labflow_base_url": base,
                    "labflow_email": "agent@shu.edu.cn",
                    "labflow_password": SecretStr("Agent123!"),
                    "harness_port": port,
                    "harness_api_key": SecretStr(service),
                    "harness_operator_key": SecretStr(operator),
                }
            )
            app = create_app(settings)
            server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
            running = asyncio.create_task(server.serve(sockets=[sock]))
            try:
                async with asyncio.timeout(30):
                    while not server.started:
                        assert not running.done()
                        await asyncio.sleep(0.05)
                yield base, f"http://{HOST}:{port}", service, operator
            finally:
                server.should_exit = True
                await running
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.wait(timeout=20)


async def test_live_pair(pair: tuple[str, str, str, str]) -> None:
    from labflow_agent.clients.live_labflow import LiveLabFlowClient

    base, agent, service, op = pair
    client = LiveLabFlowClient(base_url=base, email="agent@shu.edu.cn", password="Agent123!")
    try:
        async with (
            httpx.AsyncClient(base_url=base, headers={"Origin": base}, trust_env=False) as web,
            httpx.AsyncClient(
                base_url=agent, headers={"X-API-Key": service}, trust_env=False, timeout=35
            ) as api,
        ):

            async def run(prompt: str, expected: str = "COMPLETED") -> dict:
                start = await api.post("/api/v1/runs", json={"prompt": prompt})
                start.raise_for_status()
                rid = start.json()["data"]["id"]
                for _ in range(200):
                    detail = (await api.get("/api/v1/runs/" + rid)).json()["data"]
                    if detail["status"] not in ("PENDING", "RUNNING"):
                        assert detail["status"] == expected, detail.get("error_msg")
                        return detail
                    await asyncio.sleep(0.1)
                pytest.fail("agent timed out")

            health = (await api.get("/api/v1/health")).json()["data"]
            assert health["labflow_mode"] == "live" and health["labflow_upstream"]["reachable"]
            assert len(await client.list_teams()) >= 2
            assert (await client.get_doc("nextjs-rendering-strategies")).content_md
            assert len(await client.list_tasks(limit=None)) == 2
            for i in range(6):
                await client.create_task(title=f"联调任务-{i}", description="检查跨页周报" * 24)
            weekly = (await run("本周周报"))["final_answer"]
            assert "live" in weekly and "**8**" in weekly and "48 小时" in weekly
            failure = (await run("将任务 #9999 标记为完成"))["final_answer"]
            assert "已更新" not in failure and "#None" not in failure
            print("[pair] live report covers 8 tasks and missing ID does not report success")

            login = await web.post(
                "/api/v1/auth/login",
                json={"email": "student@shu.edu.cn", "password": "Student123!"},
            )
            login.raise_for_status()
            created = await web.post(
                "/api/v1/docs",
                json={
                    "title": "a" * 47 + " B",
                    "contentMd": "PairVisibilityMarker",
                    "isPublic": True,
                },
            )
            slug = created.json()["data"]["slug"]
            assert "--" not in slug and (await web.get("/docs/" + slug)).status_code == 200
            path = "/api/v1/wiki/search"
            payload = {"query": "PairVisibilityMarker"}

            async def visible() -> bool:
                items = (await api.post(path, json=payload)).json()["data"]["hits"]
                return any(item["slug"] == slug for item in items)

            assert (await api.post("/api/v1/wiki/sync")).status_code == 403
            synced = await api.post("/api/v1/wiki/sync", headers={"X-Operator-Key": op})
            synced.raise_for_status()
            assert await visible()
            hidden = await web.patch("/api/v1/docs/" + slug, json={"isPublic": False})
            hidden.raise_for_status()
            with pytest.raises(LabFlowError) as denied:
                await client.get_doc(slug)
            assert denied.value.status_code == 403
            assert not await visible()
            assert (await api.get("/api/v1/wiki/" + slug)).status_code == 404
            print("[pair] slug boundary, public to private, revoked FTS and Wiki detail")

            explicit = await run("新建任务「整理 Wiki」截止 2030-12-31T19:30:56.789Z")
            assert "创建成功" in explicit["final_answer"]
            exact = (await client.list_tasks(q="整理 Wiki"))[0]
            assert exact.due_date == "2030-12-31T19:30:56.789Z"
            emoji = await client.create_task(title="😀", due_date="2030-12-31")
            assert (await client.get_task(emoji.id)).title == "😀"
            for i in range(97):
                await client.create_task(title=f"游标测试-{i}", due_date="2030-12-31")
            item = await client.create_task(title="待审批的无日期任务")
            all_tasks = await client.list_tasks(limit=None)
            assert len(all_tasks) == len({task.id for task in all_tasks}) == 108
            assert (await client.get_task(item.id)).id == item.id
            assert "15:59:00" in next(t for t in all_tasks if t.title == "游标测试-0").due_date
            old, new = await client.update_task_status(task_id=item.id, status="IN_PROGRESS")
            assert old and old.status == "TODO" and new.status == "IN_PROGRESS"
            with pytest.raises(LabFlowError) as changed:
                await client.delete_task(item.id, expected_updated_at=item.updated_at)
            assert changed.value.status_code == 409
            print("[pair] 108 unique tasks, UTC conversion and stale version rejection")

            pending = await run(f"删除任务 #{item.id}", "WAITING_APPROVAL")
            approval = pending["pending_approval"]
            assert approval["preview"]["title"] == item.title
            endpoint = "/api/v1/runs/" + pending["id"]
            body = {"approval_id": approval["id"]}
            assert (await api.post(endpoint + "/approve", json=body)).status_code == 403
            ok = await api.post(endpoint + "/approve", json=body, headers={"X-Operator-Key": op})
            ok.raise_for_status()
            stream = await api.get(endpoint + "/stream")
            assert (
                "event: completed" in stream.text
                and "text/event-stream" in stream.headers["content-type"]
            )
            assert await client.get_task(item.id) is None

            def ids(response: httpx.Response) -> list[int]:
                return [
                    int(line[3:]) for line in response.text.splitlines() if line.startswith("id:")
                ]

            seq = ids(stream)
            tail = await api.get(
                endpoint + "/stream",
                params={"after_seq": seq[3]},
                headers={"Last-Event-ID": str(seq[1])},
            )
            assert seq == sorted(set(seq)) and ids(tail) == seq[4:]
            print("[pair] operator-gated delete, SSE replay", len(seq), len(ids(tail)))
    finally:
        await client.close()
