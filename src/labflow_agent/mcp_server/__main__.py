"""支持 `python -m labflow_agent.mcp_server` 干净启动 stdio MCPServer。"""

from labflow_agent.mcp_server.server import run_stdio_server

if __name__ == "__main__":
    run_stdio_server()
