# MCP 2.3.0 升级规范与跨文档冲突审查

> 编译时间：2026-12-26T22:56:07 · 冲突数：2 · 来源引用：`[doc:mcp-2x-migration-note]`、`[doc:legacy-mcp-note]`、`[doc:agent-api-v1-contract]`

## 事实冲突警告（需人工裁决）

> [!WARNING] CONFLICT（事实冲突待人工裁决）
> - 字段：`MCP 版本`
> - 来源分歧：`2.3.0`（`[doc:mcp-2x-migration-note]`） vs `1.9.4`（`[doc:legacy-mcp-note]`） vs `2.3.0`（`[doc:agent-api-v1-contract]`）

> [!WARNING] CONFLICT（事实冲突待人工裁决）
> - 字段：`Token 有效期`
> - 来源分歧：`24h`（`[doc:mcp-2x-migration-note]`） vs `2h`（`[doc:legacy-mcp-note]`） vs `24h`（`[doc:agent-api-v1-contract]`）

## 提取的结构化事实

| 事实字段 | 来源取值 |
| :--- | :--- |
| MCP 版本 | `2.3.0` (`[doc:mcp-2x-migration-note]`)；`1.9.4` (`[doc:legacy-mcp-note]`)；`2.3.0` (`[doc:agent-api-v1-contract]`) |
| 服务端口 | `3000` (`[doc:mcp-2x-migration-note]`)；`3000` (`[doc:legacy-mcp-note]`)；`3000` (`[doc:agent-api-v1-contract]`) |
| Token 有效期 | `24h` (`[doc:mcp-2x-migration-note]`)；`2h` (`[doc:legacy-mcp-note]`)；`24h` (`[doc:agent-api-v1-contract]`) |
| Prisma 版本 | `6.19.3` (`[doc:mcp-2x-migration-note]`) |
| Node 版本 | `22.9.0` (`[doc:mcp-2x-migration-note]`) |

## 编译要点摘要

### 来自 `MCP 2.3.0 与 LabFlow 作业 2 联调笔记`（`[doc:mcp-2x-migration-note]`）

- MCP 版本: 2.3.0 - 服务端口: 3000 - Token 有效期: 24h - Prisma 版本: 6.19.3 - Node 版本: 22.9.0 1. 根据《Internet应用开发》讲义 6.3.2，课程固定 `mcp==2.3.0`，导入类名为 `from mcp.server.mcpserver import MCPServer`，不再使用 1.x 旧名 `FastMCP`。 2. 作业 1 `LabFlow Web` 运行在 `3000` 端口，签发 `HS256` 瘦身 JWT，有效期 `24h`，通过 `POST /ap

### 来自 `早期实验草稿：旧版 SDK 与短期令牌记录`（`[doc:legacy-mcp-note]`）

- MCP 版本: 1.9.4 - 服务端口: 3000 - Token 有效期: 2h 早期课堂原型曾使用 `mcp 1.9.4` 的 `FastMCP` 写法，并将示例 JWT 有效期设为 `2h`（对应 `fullstack-app` 最简骨架）。 在正式工程中升级到 `LabFlow` 与 `mcp==2.3.0` 后，上述参数与最新联调笔记存在冲突，应在编译 LLM Wiki 时显式标注 `CONFLICT` 供人工裁决。

### 来自 `LabFlow API v1 契约规范（作业 2 Agent 对接指南）`（`[doc:agent-api-v1-contract]`）

- MCP 版本: 2.3.0 - Token 有效期: 24h - 服务端口: 3000 作业 2 Agent 使用最小权限账号 `agent@shu.edu.cn` 调用 `POST /api/v1/auth/login`（传 `includeToken: true`）获取 Bearer JWT；删除接口 `DELETE /api/v1/tasks/[id]` 仅允许创建者或管理员执行并返回审计回执。

## 关联维基索引

- 返回总目录：[[labflow-architecture]]
