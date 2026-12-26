# MCP 2.3.0 与 LabFlow 作业 2 联调笔记

- MCP 版本: 2.3.0
- 服务端口: 3000
- Token 有效期: 24h
- Prisma 版本: 6.19.3
- Node 版本: 22.9.0

## 核心要点
1. 根据《Internet应用开发》讲义 5.5.2，课程固定 `mcp==2.3.0`，导入类名为 `from mcp.server.mcpserver import MCPServer`，不再使用 1.x 旧名 `FastMCP`。
2. 作业 1 `LabFlow Web` 运行在 `3000` 端口，签发 `HS256` 瘦身 JWT，有效期 `24h`，通过 `POST /api/v1/auth/login`（带 `includeToken: true`）获取 Bearer Token。
3. Windows 下 MCP `stdio` 子进程必须开启 `PYTHONUTF8=1` 且严禁向 `stdout` 打印日志，否则会破坏 JSON-RPC 帧解析。
