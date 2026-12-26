"""基于官方 mcp==2.3.0 MCPServer 的标准 MCP 服务端。"""

from labflow_agent.mcp_server.server import build_mcp_server, run_stdio_server

__all__ = ["build_mcp_server", "run_stdio_server"]
