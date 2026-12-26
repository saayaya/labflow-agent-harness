# LabFlow 双作业联动架构总览

> 编译状态：已编译 · 冲突数：0 · 来源引用：`[doc:mcp-2x-migration-note]`

## 架构摘要
- **作业 1（LabFlow Web）**：Next.js 16 + React 19 + Prisma 6.19.3 + SQLite，对外提供 `/api/v1/*` RESTful API 与双通道 JWT 鉴权（浏览器 `HttpOnly` Cookie + Agent `Authorization: Bearer`）。
- **作业 2（LabFlow Agent Harness）**：Python 3.12 + FastAPI + `mcp==2.3.0` (`MCPServer`) + Skills 三层渐进披露 + LLM Wiki（SQLite FTS5 `trigram` 混合检索）+ 方法论硬护栏（HITL 人工审批、Nonce 注入隔离与步数/错误熔断）。

## 关联条目
- 参考笔记：`[doc:mcp-2x-migration-note]`、`[doc:legacy-mcp-note]`
- 安全防御演练样本：`[doc:prompt-injection-test-note]`
