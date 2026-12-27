"""LabFlow Agent Harness 统一命令行入口（serve / mcp / approve / run）。"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import hmac
import json
import os
import sys

import uvicorn

from labflow_agent.clients.base import LabFlowError
from labflow_agent.config import get_settings
from labflow_agent.harness.guardrails import GuardrailError
from labflow_agent.harness.manager import RunManager
from labflow_agent.local_secrets import operator_key
from labflow_agent.mcp_server.server import run_stdio_server


def _operator_confirm() -> bool:
    if not sys.stdin.isatty() or not sys.stdout.isatty():
        print("需要可信交互终端，拒绝管道审批。", file=sys.stderr)
        return False
    settings = get_settings()
    expected = operator_key(
        settings.workspace_dir, settings.harness_operator_key.get_secret_value()
    )
    secret = getpass.getpass("操作者凭据（默认从 data/operator.key 读取）: ")
    if not hmac.compare_digest(secret.encode(), expected.encode()):
        print("操作者凭据无效", file=sys.stderr)
        return False
    return input("确认批准并立即执行上述操作？[y/N] ").strip().lower() in ("y", "yes")


async def _cmd_approve(approval_id: str) -> int:
    mgr = RunManager(get_settings())
    try:
        await mgr.db.initialize()
        pending = await mgr.hitl.get_approval(approval_id)
        if pending is None or pending.source != "mcp_stdio" or pending.status != "PENDING":
            print("没有匹配的 MCP 待审批单", file=sys.stderr)
            return 1
        print("即将执行不可逆操作，请核对审批单、目标与版本。")
        print(json.dumps({"id": pending.id, "preview": pending.preview}, ensure_ascii=False))
        if not _operator_confirm():
            return 1
        record, token = await mgr.hitl.issue_mcp_confirm_token(approval_id)
        consumed = await mgr.hitl.consume_mcp_confirm_token(
            tool_name=record.tool_name, args=record.args, confirm_token=token
        )
        result = await mgr.registry.execute(record.tool_name, consumed.args)
        await mgr.audit.log(
            run_id=None,
            tool_name=record.tool_name,
            risk_level="DANGEROUS",
            action="MCP_CLI_APPROVED_EXECUTED",
            detail={"approval_id": record.id, "channel": "cli"},
        )
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except (GuardrailError, LabFlowError) as exc:
        print(f"[拦截] {exc.code}: {exc.message}", file=sys.stderr)
        return 1
    finally:
        await mgr.shutdown()


async def _cmd_run(prompt: str, auto_reject: bool = False) -> int:
    settings = get_settings()
    mgr = RunManager(settings)
    await mgr.startup()
    try:
        summary = await mgr.start_run(prompt)
        await mgr.wait_all()
        detail = await mgr.engine.get_run_detail(summary.id)
        if detail is None:
            print("未找到运行记录", file=sys.stderr)
            return 1

        while (
            detail is not None
            and detail.status == "WAITING_APPROVAL"
            and detail.pending_approval is not None
        ):
            apr = detail.pending_approval
            print("\n[HITL 硬护栏触发] 高危操作等待人工确认：")
            print(f"  工具: {apr.tool_name} | 审批单: {apr.id}")
            print(f"  预览: {json.dumps(apr.preview, ensure_ascii=False)}")
            approved = not auto_reject and _operator_confirm()
            try:
                await mgr.decide_and_resume(summary.id, apr.id, approved)
            except GuardrailError as exc:
                print(f"[拦截] {exc.code}: {exc.message}", file=sys.stderr)
                return 1
            await mgr.wait_all()
            detail = await mgr.engine.get_run_detail(summary.id)

        if detail is not None:
            print(f"\n状态: {detail.status} | 步数: {detail.step_count}/{detail.max_steps}")
            if detail.final_answer:
                print("\n" + detail.final_answer)
            elif detail.error_msg:
                print(f"\n错误: {detail.error_msg}", file=sys.stderr)
                return 1
        return 0
    finally:
        await mgr.shutdown()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="labflow-agent",
        description="LabFlow Agent Harness CLI（serve / mcp / approve / run）",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_serve = sub.add_parser("serve", help="启动 FastAPI Web Harness 控制台与 SSE 服务")
    p_serve.add_argument("--host", default=None, help="监听地址（默认 127.0.0.1）")
    p_serve.add_argument("--port", type=int, default=None, help="监听端口（默认 8000）")

    sub.add_parser("mcp", help="以标准 UTF-8 stdio 模式启动 mcp==2.3.0 MCPServer")

    p_approve = sub.add_parser("approve", help="为外部 MCP stdio 待审批高危操作带外确认并直接执行")
    p_approve.add_argument("approval_id", help="Phase 1 返回的审批单 ID（如 apr_xxxx）")

    p_run = sub.add_parser("run", help="在终端中直接运行一次 ReAct Harness 会话")
    p_run.add_argument("prompt", help="任务指令内容")
    p_run.add_argument("--reject", action="store_true", help="遇 HITL 审批时自动拒绝（非交互模式）")

    args = parser.parse_args(argv)
    if args.command == "mcp":
        run_stdio_server()
        return

    if args.command == "serve":
        cfg = get_settings()
        host = args.host or cfg.harness_host
        port = args.port if args.port is not None else cfg.harness_port
        if host not in {"127.0.0.1", "localhost"} and not cfg.harness_api_key.get_secret_value():
            parser.error("非本机监听需要设置 HARNESS_API_KEY 和受信 ALLOWED_ORIGINS")
        if not (1 <= port <= 65535):
            print(f"[参数错误] 端口必须在 1-65535 之间，收到: {port}", file=sys.stderr)
            raise SystemExit(2)
        if port != cfg.harness_port:
            origins = list(cfg.cors_origin_list)
            for candidate in (f"http://127.0.0.1:{port}", f"http://localhost:{port}"):
                if candidate not in origins:
                    origins.append(candidate)
            os.environ["HARNESS_PORT"] = str(port)
            os.environ["ALLOWED_ORIGINS"] = ",".join(origins)
            get_settings.cache_clear()
        uvicorn.run(
            "labflow_agent.api.main:create_app",
            factory=True,
            host=host,
            port=port,
            log_level="info",
        )
        return

    if args.command == "approve":
        raise SystemExit(asyncio.run(_cmd_approve(args.approval_id)))

    if args.command == "run":
        raise SystemExit(asyncio.run(_cmd_run(args.prompt, auto_reject=bool(args.reject))))


if __name__ == "__main__":
    main()
