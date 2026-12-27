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
| **选题与总体架构设计** | 确定以方向 3（AI Agent）融合方向 2（FastAPI）作为作业 2 主题，并与本人作业 1 `LabFlow Web` 形成双作业实机联调；对照自编讲义第 5.4–5.5 与 6.2–6.7 节确立 `mcp==2.3.0`、`uv`、Skills 三层渐进式披露、LLM Wiki（SQLite FTS5）与 HITL 硬护栏核心架构 | 协助梳理工程蓝图草案，通过独立只读红队审查子代理对照作业 1 API 源码定位 6 项 P0 级与 6 项 P1 级设计隐患（见 `docs/ai-audit-log.md`） |
| **产品体验与核心边界拍板** | 面向教学演示与实际使用痛点，主动提出“控制台内便捷配置大模型 API（含常用服务商模板、连通性探测与运行期热切换）”需求；审定双通道 HITL 防自我审批边界（Harness 无 token 字段、MCP `stdio` 带外 CLI 直接确认执行）、普通服务密钥与高危人工操作者凭据分离、SQLite `BEGIN IMMEDIATE` 原子事务策略、中文 FTS5 `trigram` + `LIKE` 混合检索及 `agent@shu.edu.cn` 最小权限边界 | 依据定稿蓝图与产品需求辅助编写 `clients/`、`wiki/`、`tools/`、`harness/`、`mcp_server/`、`api/`、`static/`、`model_access.py`、`local_secrets.py` 与 `cli.py` 模块代码 |
| **跨模型对抗审查与质量验收** | 制定严苛的质量红线（`ruff` 零警告、`mypy --strict` 零报错、含真实 Windows `mcp==2.3.0` `stdio` 子进程与 FastAPI SSE/HITL 端到端测试、GitHub Actions 双平台绿灯）；在完成 4 轮独立三路盲审后，主动引入异构工具 OpenAI Codex 开展双仓库源码复审与边界加固，并主导完成终版独立全量复验（91+ 项 `pytest`、Playwright + `axe-core` 无障碍回归与真机双服务联调 `tests/verify_pair.py`） | 协助编写与扩充自动化测试套件、配置双平台 `.github/workflows/ci.yml`、执行真机跨服联调脚本与浏览器视觉/无障碍巡检，并按审查意见逐条修复边界缺陷 |
| **文档整理、合规把关与答辩准备** | 逐项审核 `README.md`、架构/时序图、8 张实机截图与 Skills 统计口径说明，确保文档与真实代码行为一致、严守学术诚信红线并核验所有核心改动的可解释性 | 协助撰写文档初稿与 API 示例脚本（`docs/api.http`），并在多轮审查反馈后迭代对齐至最终版本 |

---

### 2026-12-27 跨模型复审与本人复核记录

在完成多轮独立盲审及网页内 API 配置面板开发后，本人进一步引入异构工具 **OpenAI Codex** 对作业 1 与作业 2 开展跨仓库源码审计与边界加固。本轮核心修订包括：模型端点白名单与凭据按端点绑定（`PinnedModelTransport` 防 SSRF 与代理绕过）、普通服务密钥与高危人工操作者凭据（`X-Operator-Key` / `data/operator.key`）分离、审批单目标身份与任务 `updatedAt` 版本绑定、MCP `labflow-agent approve <id>` 终端直接确认执行、SSE 状态/水位同快照对齐、Wiki 动态可见性复查与撤权失效、结构化周报统计以及 Skills 片段估算口径澄清（`~87.5%`）。

本人已完成上述全部新增改动的理解与人工复核，并通过独立验证环境重新运行了 `ruff`、`mypy`、`pytest`（91 passed，2 skipped 为 Windows 非管理员符号链接限制）、Playwright + `axe-core` 7 状态无障碍扫描以及双仓库真机联调 `tests/verify_pair.py`，确认全部核心功能、安全边界与 8 张实机截图均真实一致。

## 二、人工审查与核心技术掌握清单

本人在提交前对仓库全部关键机制（含 2026-12-27 终版加固）完成了复核，确认能够结合源码完整解释以下核心设计与实现细节：

1. **为什么锁定 `mcp==2.3.0` 与 `MCPServer`**：对照讲义 6.3.2 节，放弃已过时的 1.x `FastMCP` 写法，统一采用 `from mcp.server.mcpserver import MCPServer` 与蛇形命名 `ToolAnnotations(destructive_hint=..., read_only_hint=...)`，并通过真实子进程 `stdio_client` 验证 Windows UTF-8 帧纯净性。
2. **双通道 HITL 硬护栏与操作者权限分离如何防模型越权与重放**：
   - FastAPI 通道：暴露给 LLM 的 `delete_task` 参数模型不包含 `confirm_token`，前置护栏在 `WAITING_APPROVAL` 处绑定目标任务身份与 `updatedAt` 版本、持久化 `messages_checkpoint_json` 并硬暂停；人工审批/拒绝、同步 Wiki 及测试/保存模型配置均需额外校验独立的 `X-Operator-Key`（默认落于本地 `.gitignore` 的 `data/operator.key`，浏览器按次弹窗校验且不落盘）；
   - MCP `stdio` 通道：Phase 1 绝不回显令牌，推荐人类在可信终端运行 `uv run labflow-agent approve <approval_id>` 核对预览、验证操作者凭据后直接消费一次性令牌并执行（令牌不进入模型对话）；数据库内仅存 `SHA-256` 哈希 + `args_hash` + 300s TTL，并在 `BEGIN IMMEDIATE` 事务内用 `hmac.compare_digest` 原子校验消费。
3. **模型端点防 SSRF 与多轮上下文安全工程**：
   - 控制台「配置 API」预设 DeepSeek / 通义千问 / Kimi / OpenAI / 本机 Ollama（`127.0.0.1:11434`）白名单，凭据与规范化端点强绑定，经 `PinnedModelTransport` 固定公网 IP 解析并禁用环境代理防 SSRF，且每次运行锁定创建时的模型客户端快照（热切换仅影响新运行）；
   - Skills 仅将 L1 摘要目录常驻系统提示（本版按 Skills 片段 UTF-8 字节数 ÷ 3 向上取整估算为 `231` vs `1851`，约节省 `87.5%`，明确标注并非模型分词器实测），执行时按需经 `load_skill` 加载 L2/L3；
   - 工具返回经分层压缩后统一封装在每步随机 6 位 hex `<untrusted_data_xxxxxx>` 数据笼中，并经大小写不敏感标签中和与中英文提示注入规则扫描；命中后限制后续未审批写入；
   - Web 控制台全量零 `innerHTML` 渲染 + `script-src 'self'` 严格 CSP，阻断通过 Markdown XSS 伪造点击审批按钮的绕过路径。
4. **中文 LLM Wiki 权限对齐检索与持久化 SSE 回放**：
   - SQLite FTS5 `trigram` 结合转义双引号防御语法崩溃，配合转义 `LIKE` 覆盖 1–2 字中文短词（如“安全”“渲染”）；实时同步并复查上游作业 1 文档可见性，文档由公开改为私有后即时失效 FTS 与派生页；
   - `run_events(seq AUTOINCREMENT)` 先落库后推总线，`/stream` 基于同一只读快照对齐状态与游标，按 `Last-Event-ID`/`after_seq` 回放去重并跨 HITL 暂停保持长连接。

---

## 三、学术诚信承诺

本人确认：本仓库所有代码、测试、截图与 Git 提交记录均真实可复现，未伪造提交历史，未在公开仓库中夹带任何违规材料，所有外部参考与 AI 辅助贡献均已如实声明，本人理解全部核心设计与实现并承担答辩解释责任。

学号/姓名：23124001 / 邵俊霖　复核与提交日期：2026-12-27
