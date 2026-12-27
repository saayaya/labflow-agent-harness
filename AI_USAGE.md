# AI 使用声明与课程合规说明（AI_USAGE.md）

> **课程**：《Internet应用开发》（课程号 `23306046`，2026 年秋季学期，上海大学通信学院）  
> **作业**：平时作业 2 — **LabFlow Agent Harness**（方向 3：AI Agent 项目，深度融合方向 2：Python FastAPI 并与作业 1 联动）  
> **学生**：邵俊霖（学号：`23124001`）  
> **公开仓库**：`https://github.com/saayaya/labflow-agent-harness`

---

## 一、AI 工具使用透明声明

本作业遵循课程“**允许合理使用 AI 辅助工具、必须透明声明、本人须完全理解并能解释工程实现**”的学术诚信规范。

- **使用的 AI 工具**：Antigravity Agent（基于 Gemini 系列大模型）、OpenAI Codex（后续独立审计与修订）
- **使用范围与人机分工**：

| 开发阶段 | 本人主导与负责的工作 | AI 工具辅助完成的工作 |
| :--- | :--- | :--- |
| **选题与总体架构设计** | 确定以方向 3（AI Agent）融合方向 2（FastAPI）作为作业 2 主题，并与本人作业 1 `LabFlow Web` 形成双作业实机联调；对照自编讲义第 5.4–5.5 与 6.2–6.7 节确定 `mcp==2.3.0`、`uv`、Skills 三层渐进式披露、LLM Wiki（SQLite FTS5）与 HITL 硬护栏核心方案 | 协助梳理工程蓝图草案，通过独立只读红队审查子代理对照作业 1 API 源码定位 6 项 P0 级与 6 项 P1 级设计隐患（见 `docs/ai-audit-log.md`） |
| **核心代码与 MCP 2.3.0 实现** | 审定双通道 HITL 防自我审批边界（Harness 无 token 字段、MCP `stdio` 带外 CLI 确认并执行）、SQLite `BEGIN IMMEDIATE` 原子事务策略、中文 FTS5 `trigram` + `LIKE` 混合检索方案及 `agent@shu.edu.cn` 最小权限边界 | 依据定稿蓝图辅助编写 `clients/`、`wiki/`、`tools/`、`harness/`、`mcp_server/`、`api/`、`static/` 与 `cli.py` 模块代码 |
| **自动化测试、CI 与实机联调** | 设定质量验收红线（`ruff` 零警告、`mypy --strict` 零报错、含真实 Windows `mcp==2.3.0` `stdio` 子进程与 FastAPI SSE/HITL 端到端测试、作业 1 实机 `live` 联调验证及 GitHub Actions 双平台绿灯） | 协助编写 6 组 `pytest` 测试套件、配置 `.github/workflows/ci.yml`、执行实机联调脚本与浏览器视觉巡检，并协助修复审查发现的边界缺陷 |
| **文档整理与独立审查验收** | 早期版本审核 `README.md`、架构图与 5 张界面截图，要求进行多轮全新独立盲审并复核 `AI_USAGE.md` 声明的真实性与准确性 | 协助撰写文档初稿与 API 示例脚本（`docs/api.http`），并在多轮独立评审反馈后迭代打磨至验收通过 |

---

### 2026-12-27 后续修订

OpenAI Codex 参与两份作业的源码审计、修复、交叉复审和测试。新增内容包括模型端点及凭据保护、操作者权限、审批目标绑定、SSE 与并发、Wiki 撤权、结构化周报、工具回执、Skills 统计、控制台和接口示例。Codex 在 Windows 使用临时数据、真实 MCP stdio 子进程、两个本机 HTTP 服务与浏览器完成回归，重新采集 7 张桌面截图和 1 张移动视口截图。模型传输使用离线模拟，没有调用付费模型。下方学生个人确认沿用原声明，不代表学生已经逐项复核本轮生成的改动。

## 二、人工审查与核心技术掌握清单

本人在提交前对仓库全部关键机制完成了复核，确认能够结合源码完整解释以下核心设计与实现细节：

1. **为什么锁定 `mcp==2.3.0` 与 `MCPServer`**：对照讲义 6.3.2 节，放弃已过时的 1.x `FastMCP` 写法，统一采用 `from mcp.server.mcpserver import MCPServer` 与蛇形命名 `ToolAnnotations(destructive_hint=..., read_only_hint=...)`，并通过真实子进程 `stdio_client` 验证 Windows UTF-8 帧纯净性。
2. **双通道 HITL 硬护栏如何防止模型自我审批与并发重放**：
   - FastAPI 通道：暴露给 LLM 的 `delete_task` 参数模型不包含 `confirm_token`，前置护栏在 `WAITING_APPROVAL` 处持久化 `messages_checkpoint_json` 并硬暂停，人类审批后在服务端直接执行；
   - MCP `stdio` 通道：Phase 1 绝不回显令牌，人类带外执行 `uv run labflow-agent approve <approval_id>` 在终端确认并直接执行，内部生成一次性随机令牌（库中仅存 `SHA-256` 哈希 + `args_hash` + 300s TTL），Phase 2 在 `BEGIN IMMEDIATE` 事务内用 `hmac.compare_digest` 原子校验并消费。
3. **上下文工程与间接提示注入防御**：
   - Skills 仅将 L1 摘要目录常驻系统提示（本版仅按 Skills 片段 UTF-8 字节估算约 87.5%，未测量模型 Token 用量），执行时按需经 `load_skill` 加载 L2/L3；
   - 工具返回经分层压缩后统一封装在每轮随机 6 位 hex `<untrusted_data_xxxxxx>` 数据笼中，并经大小写不敏感标签中和与中英文提示注入规则扫描；
   - Web 控制台全量零 `innerHTML` 渲染 + `script-src 'self'` 严格 CSP，阻断通过 Markdown XSS 伪造点击审批按钮的绕过路径。
4. **中文 LLM Wiki 混合检索与持久化 SSE 回放**：
   - SQLite FTS5 `trigram` 结合转义双引号防御语法崩溃，配合转义 `LIKE` 覆盖 1–2 字中文短词（如“安全”“渲染”）；
   - `run_events(seq AUTOINCREMENT)` 先落库后推总线，`/stream` 先订阅再按 `Last-Event-ID`/`after_seq` 回放去重并跨 HITL 暂停保持长连接。

---

## 三、学术诚信承诺

本人确认：本仓库所有代码、测试、截图与 Git 提交记录均真实可复现，未伪造提交历史，未在公开仓库中夹带任何违规材料，所有外部参考与 AI 辅助贡献均已如实声明。
