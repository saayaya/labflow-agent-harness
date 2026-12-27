"""Launch a real, isolated HTTP server for the optional browser regression suite."""

import asyncio
import os
import shutil
import socket
import sys
import tempfile
from pathlib import Path

import uvicorn

from labflow_agent.api.main import create_app
from labflow_agent.config import Settings


async def serve() -> None:
    source = Path(__file__).resolve().parents[2]
    with tempfile.TemporaryDirectory() as scratch, socket.socket() as sock:
        root = Path(scratch)
        for name in ("skills", "memory", "knowledge_base"):
            shutil.copytree(source / name, root / name)
        shutil.copy2(source / "AGENTS.md", root)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        base = f"http://127.0.0.1:{port}"
        settings = Settings(
            _env_file=None,
            workspace_dir=root,
            db_path=root / "test.db",
            llm_mode="demo",
            labflow_mode="sandbox",
            llm_api_key="",
            harness_port=port,
            allowed_origins=base,
            harness_api_key=os.environ["TEST_SVC"],
            harness_operator_key=os.environ["TEST_OP"],
        )
        server = uvicorn.Server(uvicorn.Config(create_app(settings), log_level="warning"))
        task = asyncio.create_task(server.serve(sockets=[sock]))
        while not server.started:
            if task.done():
                await task
                raise RuntimeError("server did not start")
            await asyncio.sleep(0.05)
        print(base, flush=True)
        await asyncio.to_thread(sys.stdin.readline)
        server.should_exit = True
        await task


if __name__ == "__main__":
    asyncio.run(serve())
