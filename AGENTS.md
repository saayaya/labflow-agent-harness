# AGENTS.md — LabFlow Agent Harness 操作手册

> 遵循跨工具开放标准 `AGENTS.md`（对应讲义 6.6.1 节）：面向人类开发者与 AI Agent 的统一工作规范。

## 项目定位
本仓库为《Internet应用开发》（课程号 `23306046`）作业 2，构建面向作业 1（`LabFlow Web`）的 **AI Agent Harness**，遵循公式：

`Agent = LLM + Harness = LLM + (工具集 + 记忆 + 方法论)`

## 核心工程铁律
1. **工具单一信源**：全部业务工具统一定义在 `src/labflow_agent/tools/registry.py`，`mcp_server/server.py` 与 `harness/loop.py` 共享同一套 Pydantic 校验与执行逻辑，禁止双份实现。
2. **安全方法论必须硬执行**：
   - 工具按 `READ` / `WRITE` / `DANGEROUS` 分级；
   - `delete_task` 属于 `DANGEROUS`，必须经代码层 Hook 强制拦截并走 **HITL 人工审批**；
   - `confirm_token` 绝不暴露给 LLM，且在 `BEGIN IMMEDIATE` 事务内校验 `SHA-256`、`args_hash` 与 TTL 后原子消费；
   - 所有外部工具输出必须经每轮随机 nonce 边界 `<untrusted_data_xxxxxx>` 包裹后才进入上下文。
3. **MCP 2.x 与 Windows `stdio` 规范**：
   - 锁定 `mcp==2.3.0`，统一导入 `from mcp.server.mcpserver import MCPServer`（禁用 1.x 旧名 `FastMCP`）；
   - `stdio` 模式下严禁向 `stdout` 打印任何非 JSON-RPC 文本，所有日志强制走 `sys.stderr`，所有本地路径锚定至仓库根目录绝对路径。
4. **验证门禁**：任何改动提交前须保证 `uv run ruff check .`、`uv run mypy src`、`uv run pytest` 全绿通过。
