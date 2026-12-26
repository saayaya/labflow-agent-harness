# 跨会话长期记忆档案（MEMORY.md）

> 对应讲义 6.6.1 节“流水账（SQLite 轨迹）与档案（Markdown 长期记忆）”分层设计。

## 课题组约定
- `AI-02`（AI Agent 与全栈实验组，东区实验楼 304）负责作业 1（`LabFlow Web`）与作业 2（`LabFlow Agent Harness`）的双工程接口联调。
- 作业 1 服务端为 `agent@shu.edu.cn` 分配了最小权限角色 `MEMBER`，仅可查看和管理 `AI-02` 组内任务及自身创建的任务，不可越权删除 `COMM-01` 或管理员创建的任务。

## 关键技术决策备忘
- MCP Python SDK 固定使用 `mcp==2.3.0`（`MCPServer`），避免 1.x `FastMCP` 命名漂移。
- 作业 1 的 `GET /api/v1/docs` 列表仅返回 200 字 `excerpt`，编译 LLM Wiki 前必须通过 `GET /api/v1/docs/{slug}` 拉取完整 Markdown 正文。
- SQLite 中文检索需使用 FTS5 `trigram` 分词器配合 1–2 字短词安全 `LIKE` 混合召回。
