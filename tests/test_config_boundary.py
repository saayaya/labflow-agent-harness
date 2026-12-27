"""覆盖密钥归属、出站策略、dotenv、鉴权、SSE 会话与请求体的独立回归。"""

from __future__ import annotations

import asyncio
import socket
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from dotenv import dotenv_values
from pydantic import SecretStr

from labflow_agent.api.main import MAX_REQUEST_BODY_BYTES, create_app
from labflow_agent.config import Settings
from labflow_agent.local_secrets import checked_path, operator_key, persist_config
from labflow_agent.model_access import (
    OLLAMA,
    PinnedModelTransport,
    credentials,
    trusted_endpoint,
)

FIRST = "https://api.deepseek.com/v1"
SECOND = "https://api.moonshot.cn/v1"
BASE = "http://127.0.0.1:8000"
CONFIG = "/api/v1/llm-config"


@pytest.mark.parametrize(
    "bad",
    [
        "https://api.deepseek.com/v1?secret=bad",
        FIRST + "#test",
        FIRST + "/..",
        FIRST + "/%2e",
        FIRST + "\r\n",
        "https://api.deepseek.com:9000/v1",
        "https://api.unapproved.example/v1",
        "https://metadata.google.internal/v1",
        "https://api.deepseek.com@other.example/v1",
        "http://127.0.0.1:3000/v1",
        "http://169.254.169.254/latest",
    ],
)
def test_endpoints_are_exact(bad: str) -> None:
    with pytest.raises(ValueError):
        trusted_endpoint(bad, "")
    assert trusted_endpoint("https://API.DEEPSEEK.COM:443/v1/", "") == FIRST
    assert trusted_endpoint("https://llm.example/v1", "https://llm.example/v1")
    assert trusted_endpoint(OLLAMA, "") == OLLAMA


async def test_pin_host_and_sni_and_reject_mixed_dns() -> None:
    transport = PinnedModelTransport(FIRST)
    req = httpx.Request("GET", FIRST + "/models")
    public = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("1.1.1.1", 443))
    private = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443))
    async with transport:
        with (
            patch.object(
                asyncio.get_running_loop(),
                "getaddrinfo",
                new=AsyncMock(return_value=[public, private]),
            ) as resolver,
            patch.object(
                httpx.AsyncHTTPTransport,
                "handle_async_request",
                new=AsyncMock(return_value=httpx.Response(200)),
            ) as send,
        ):
            with pytest.raises(httpx.ConnectError):
                await transport.handle_async_request(req)
            send.assert_not_awaited()
            resolver.return_value = [public]
            await transport.handle_async_request(req)
            sent = send.await_args.args[0]
            assert sent.url.host == "1.1.1.1"
            assert sent.headers["Host"] == sent.extensions["sni_hostname"] == "api.deepseek.com"


def test_config_roundtrip(tmp_path: Path) -> None:
    path = tmp_path / ".env"
    path.write_text("KEEP=ok\nexport LLM_API_KEY=old\nLLM_API_KEY='duplicate'\n", encoding="utf-8")
    testkey = "a'\"#\\x$!test"
    persist_config(tmp_path, {"LLM_API_KEY": testkey})
    values = dotenv_values(path)
    assert values == {"KEEP": "ok", "LLM_API_KEY": testkey}
    original = path.read_bytes()
    with pytest.raises(OSError), patch("os.replace", side_effect=OSError("offline")):
        persist_config(tmp_path, {"LLM_API_KEY": "new"})
    assert path.read_bytes() == original and not list(tmp_path.glob(".env.*.tmp"))
    for invalid in ["key\nWRITE=x", "abc\r", "x\x00", "$" + "{OTHER}"]:
        with pytest.raises(ValueError):
            persist_config(tmp_path, {"LLM_API_KEY": invalid})
        assert path.read_bytes() == original
    assert operator_key(tmp_path, "") == operator_key(tmp_path, "")
    assert operator_key(tmp_path, "external") == "external"
    with pytest.raises(ValueError), patch.object(Path, "lstat", side_effect=PermissionError):
        checked_path(path)


def test_secret_paths_deny_links(tmp_path: Path) -> None:
    other = tmp_path / "outside"
    other.mkdir()
    link = tmp_path / "alias"
    try:
        link.symlink_to(other, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"symlinks unavailable: {exc}")
    with pytest.raises(ValueError):
        persist_config(link, {"LLM_MODEL": "test"})
    assert not (other / ".env").exists()


async def test_credentials_never_cross_providers(test_settings: Settings) -> None:
    marker = "fake-original-0029"
    app = create_app(test_settings.model_copy(update={"llm_api_key": SecretStr(marker)}))
    seen: list[tuple[str, str]] = []

    def handle(req: httpx.Request) -> httpx.Response:
        seen.append((str(req.url), req.headers.get("authorization", "")))
        return httpx.Response(200)

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE) as c,
    ):
        assert (await c.post(CONFIG, json={})).status_code == 403
        c.headers["X-Operator-Key"] = app.state.operator
        assert marker not in (await c.get(CONFIG)).text
        cloud = {"llm_base_url": SECOND, "llm_mode": "openai", "llm_model": "demo"}
        probe = CONFIG + "/test"
        with patch(
            "labflow_agent.api.routes_inspect.PinnedModelTransport",
            side_effect=lambda _: httpx.MockTransport(handle),
        ):
            for path in (CONFIG, probe):
                invalid = await c.post(path, json={**cloud, "llm_api_key": marker * 20})
                assert invalid.status_code == 422 and marker not in invalid.text
                res = await c.post(path, json=cloud)
                assert res.status_code == 400 and marker not in res.text
                newline = await c.post(path, json={**cloud, "llm_api_key": "abc\r\n"})
                assert newline.status_code == 400
            assert not seen
            await c.post(probe, json={**cloud, "llm_base_url": FIRST + "/"})
            await c.post(probe, json={**cloud, "clear_api_key": True, "llm_api_key": "fake-input"})
            await c.post(probe, json={**cloud, "llm_api_key": "fake-next"})
            await c.post(probe, json={**cloud, "llm_base_url": OLLAMA})
            assert seen == [
                (FIRST + "/models", "Bearer " + marker),
                (SECOND + "/models", ""),
                (SECOND + "/models", "Bearer fake-next"),
                (OLLAMA + "/models", ""),
            ]
            assert (await c.get(CONFIG)).json()["data"]["llm_base_url"] == FIRST
            saved = await c.post(CONFIG, json={**cloud, "clear_api_key": True})
            assert not saved.json()["data"]["has_api_key"]
            assert marker not in (await c.get("/api/v1/audit")).text
        assert (
            credentials(target=OLLAMA, previous=FIRST, saved=marker, supplied=None, clear=False)
            == ""
        )


async def test_session_operator_and_streaming_limit(test_settings: Settings) -> None:
    app = create_app(test_settings.model_copy(update={"harness_api_key": SecretStr("client-only")}))
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE) as c,
    ):
        session = "/api/v1/session"
        hdr = {"X-API-Key": "client-only"}
        assert (await c.post(session)).status_code == 401
        for path in [
            CONFIG,
            CONFIG + "/test",
            "/api/v1/runs/example/approve",
            "/api/v1/approvals/example/issue-token",
        ]:
            r = await c.post(path, headers=hdr, json={})
            assert r.status_code == 403 and r.json()["error"]["code"] == "OPERATOR_REQUIRED"
        response = await c.post(session, headers=hdr)
        assert response.status_code == 200
        assert "HttpOnly" in response.headers["set-cookie"]
        assert "SameSite=strict" in response.headers["set-cookie"]
        assert (await c.get(CONFIG)).status_code == 200
        assert (await c.post("/api/v1/runs", json={"prompt": "test"})).status_code == 403
        c.headers["Origin"] = BASE
        started = await c.post("/api/v1/runs", json={"prompt": "周报"})
        await app.state.manager.wait_all()
        stream = await c.get("/api/v1/runs/" + started.json()["data"]["id"] + "/stream")
        assert stream.status_code == 200 and "event: completed" in stream.text
        assert "client-only" not in stream.text

        async def chunks():
            yield b" " * MAX_REQUEST_BODY_BYTES
            yield b"!"
            pytest.fail("must stop reading oversized chunked input immediately")

        oversized = await c.post("/api/v1/runs", content=chunks())
        assert oversized.status_code == 413
        assert (await c.delete(session)).status_code == 200
        assert (await c.get(CONFIG)).status_code == 401


def test_no_dotenv_environment_endpoint_mix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / ".env"
    path.write_text("LLM_BASE_URL=" + SECOND + "\nLLM_API_KEY=fake-file\n", encoding="utf-8")
    monkeypatch.delenv("LLM_BASE_URL", raising=False)
    monkeypatch.setenv("LLM_API_KEY", "fake-other-provider")
    with pytest.raises(ValueError, match="成对") as exc:
        Settings(_env_file=path, workspace_dir=tmp_path)
    assert "fake-other-provider" not in str(exc.value)
    with pytest.raises(ValueError, match="覆盖"):
        persist_config(tmp_path, {"LLM_API_KEY": "", "LLM_BASE_URL": FIRST})
    monkeypatch.setenv("LLM_BASE_URL", FIRST)
    assert Settings(_env_file=path, workspace_dir=tmp_path).llm_base_url == FIRST


async def test_mcp_minimal_template_and_recheck_after_upload(test_settings: Settings) -> None:
    config_dir = test_settings.workspace_dir / "configs"
    config_dir.mkdir(exist_ok=True)
    (config_dir / "mcp.example.json").write_text(
        '{"mcpServers":{"other":{"env":{"KEY":"private-marker"}}}}', encoding="utf-8"
    )
    app = create_app(test_settings)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE) as c,
    ):
        rendered = await c.get("/api/v1/mcp-config")
        assert rendered.status_code == 200 and "private-marker" not in rendered.text
        assert set(rendered.json()["data"]["config_json"]["mcpServers"]) == {"labflow-agent-mcp"}

        async def upload():
            yield b'{"prompt":'
            test_settings.llm_mode = "openai"
            yield b'"fixture"}'

        result = await c.post(
            "/api/v1/runs", content=upload(), headers={"Content-Type": "application/json"}
        )
        assert result.status_code == 403 and result.json()["error"]["code"] == "OPERATOR_REQUIRED"
        assert not (await c.get("/api/v1/runs")).json()["data"]


async def test_cli_approval_executes_in_trusted_terminal_without_printing_token(
    test_settings: Settings, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from labflow_agent import cli
    from labflow_agent.harness.manager import RunManager

    manager = RunManager(test_settings)
    await manager.startup()
    try:
        pending = await manager.hitl.create_pending_approval(
            run_id=None,
            source="mcp_stdio",
            tool_name="delete_task",
            args={"task_id": 7, "reason": "local sandbox check"},
            preview={},
        )
        monkeypatch.setattr(cli, "get_settings", lambda: test_settings)
        monkeypatch.setattr(cli, "_operator_confirm", lambda: False)
        assert await cli._cmd_approve(pending.id) == 1
        assert await manager.labflow.get_task(7) is not None
        monkeypatch.setattr(cli, "_operator_confirm", lambda: True)
        assert await cli._cmd_approve(pending.id) == 0
        assert await manager.labflow.get_task(7) is None
        assert await cli._cmd_approve(pending.id) == 1
        out = capsys.readouterr().out
        assert "confirm_token" not in out and '"deleted": true' in out
    finally:
        await manager.shutdown()


def test_local_env_hard_link_not_followed(tmp_path: Path) -> None:
    target = tmp_path / "existing"
    target.write_text("EXISTING=keep", encoding="utf-8")
    alias = tmp_path / ".env"
    alias.hardlink_to(target)
    with pytest.raises(ValueError):
        persist_config(tmp_path, {"LLM_MODEL": "safe-model"})
    assert target.read_text(encoding="utf-8") == "EXISTING=keep"
