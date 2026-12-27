# AI使用声明

> 本声明依据《Internet应用开发》（23306046）课程官方模板编写，随作业 2 仓库提交。  
> 课程原则：**可用AI、须声明、能解释**。

## 一、基本信息

| 项目 | 内容 |
| :--- | :--- |
| 作业名称 | 作业2 — LabFlow Agent Harness（方向 3：AI Agent 项目融合方向 2：Python FastAPI，实机联动本人作业 1 `LabFlow Web`） |
| 学号 | 23124001 |
| 姓名 | 邵俊霖 |
| 提交日期 | 2026-12-27 |

## 二、总体声明

以下两项请勾选且仅勾选一项：

- [ ] 本次作业我**未使用**任何AI工具。
- [x] 本次作业我**使用了**AI工具，已在下方如实、完整声明，并能解释所提交的代码与设计。

## 三、所用AI工具清单

| 工具名称 | 提供方/来源 | 用途概述 |
| :--- | :--- | :--- |
| Antigravity（AI 编程协作助手） | Google DeepMind | 架构细化、分阶段核心模块代码初稿编写、网页内 API 配置面板开发、测试脚本与文档整理、终版独立复验 |
| Antigravity（独立只读代码审查会话） | Google DeepMind | 编码前对照作业 1 源码与课程讲义开展红队评审，编码后开展四轮三路独立盲审（后端安全、前端 UX/无障碍、课程综合验收） |
| Antigravity（内置浏览器巡检工具） | Google DeepMind | Web 控制台交互视觉巡检、响应式布局校验与实机截图核查 |
| OpenAI Codex | OpenAI | 终版交付前跨仓库异构源码审计、安全边界加固（模型端点与凭据隔离、操作者凭据、审批版本绑定、Wiki 撤权、Playwright/axe 浏览器测试与双服联调套件）及截图刷新 |

## 四、使用明细

> 说明：以下模块均在本人确立的选题方向、产品需求、讲义落点与安全红线下由 AI 辅助起草；标注“修改后采用”的模块均经过实机运行、多轮独立盲审或跨模型复审后反复修订定稿，标注“直接采用”的为标准工程配置文件。

| 对应模块/文件 | 用途（解决了什么问题） | 提示词或交互要点 | 采用程度 |
| :--- | :--- | :--- | :--- |
| `pyproject.toml`, `uv.lock`, `.gitignore`, `.env.example`, `.github/workflows/ci.yml`, `configs/mcp.example.json` | 搭建 Python 3.12 + `uv` 工程脚手架、锁文件、环境模板、外部 MCP 配置与双平台 CI 流水线 | 要求锁定 `mcp==2.3.0` 与官方 PyPI 源，配置 Ubuntu + Windows 双平台 `ruff` + `mypy --strict` + `pytest` + Linux 浏览器无障碍回归 | 直接采用 |
| `AGENTS.md`, `memory/{USER.md,MEMORY.md}`, `skills/*`, `knowledge_base/{raw,schema.md,wiki/*}` | 落地讲义 6.5.2 与 6.6.1–6.6.2 的开放标准规范、长期记忆、Skills 三层披露与编译型 LLM Wiki 素材 | 要求编写 3 组可路由 L1/L2/L3 技能文件与含跨文档版本冲突的实验素材，用于演练 Skills 渐进加载、LLM Wiki 冲突检测与间接提示注入攻防 | 修改后采用 |
| `src/labflow_agent/config.py`, `src/labflow_agent/db.py`, `src/labflow_agent/local_secrets.py`, `src/labflow_agent/model_access.py` | 配置管理、SQLite WAL/FTS5/事务层、本地操作者凭据与模型端点防 SSRF 传输层 | 要求锚定绝对路径防 Windows `stdio` 相对路径失败、`BEGIN IMMEDIATE` 原子写事务、本地自动生成 `data/operator.key` 并用 `PinnedModelTransport` 禁用环境代理与私有 IP | 修改后采用 |
| `src/labflow_agent/clients/*`, `src/labflow_agent/wiki/store.py`, `src/labflow_agent/tools/*` | 作业 1 实机 HTTP 客户端（单飞 JWT + 游标翻页）/同构沙盒、LLM Wiki 编译器（FTS5 `trigram` + `LIKE` 中文混合检索）与单一权威 7 工具注册表 | 对照作业 1 源码要求：支持 `GET /tasks/[id]`、`nextCursor` 翻页、删除乐观锁 `X-Expected-Updated-At`、动态可见性撤权失效、NTFS 联接点与符号链接 Fail-Closed 防护 | 修改后采用 |
| `src/labflow_agent/harness/{context.py,guardrails.py,llm_client.py,loop.py,manager.py,models.py,skill_loader.py}` | 上下文工程（XML/分层压缩/随机 Nonce 数据笼/`<agent_status>`）、代码级 HITL 硬护栏、多态 LLM 引擎与持久化 ReAct 编排器 | 要求暴露给 LLM 的删除工具绝不含 `confirm_token`；审批绑定目标身份与 `updatedAt` 版本；单运行锁定模型快照；`run_events` 事件溯源防 SSE 丢包与跨重启恢复 | 修改后采用 |
| `src/labflow_agent/mcp_server/*`, `src/labflow_agent/cli.py` | 严格采用讲义 5.5.2–5.5.3 与 6.5.1 指定的 `mcp==2.3.0` (`MCPServer`) 服务端及统一 4 命令 CLI | 要求采用 2.x 蛇形命名 `ToolAnnotations`、强制 Windows UTF-8 stdio 且日志定向 `stderr`；`labflow-agent approve <id>` 在终端核验操作者凭据后直接消费执行 | 修改后采用 |
| `src/labflow_agent/api/*`, `src/labflow_agent/static/{index.html,styles.css,app.js}` | FastAPI 应用、零丢包 SSE 流、鉴权/操作者门控守卫、零 `innerHTML` 严格 CSP 前端控制台与网页内「配置 API」热切换弹窗 | 按本人提出的课堂演示需求新增网页内快捷填 API 弹窗（预设 DeepSeek/通义千问/Kimi/OpenAI/Ollama + 连通探测）；全文件零 `innerHTML`、WCAG 2.1 AA 无障碍、桌面/移动端自适应 | 修改后采用 |
| `tests/*`, `tests/browser/*`, `tests/verify_pair.py` | 91+ 项 `pytest` 单元测试与集成测试（含真 Windows MCP `stdio` 子进程）、Playwright + `axe-core` 无障碍回归与双仓库真机联调套件 | 要求覆盖 HITL 并发重放、NTFS 联接点阻断、间接提示注入红队演练、模型端点防 SSRF、108 任务跨页去重、公开转私有撤权与 SSE 断线回放 | 修改后采用 |
| `README.md`, `docs/api.http`, `docs/ai-audit-log.md`, `docs/screenshots/*` | 架构/时序图、课程知识点对照表、接口示例集、审计日志与 8 张桌面/移动实机截图 | 对照真实讲义 PDF 校准全部章节编号与 Skills 片段字节估算口径（明确区别于模型分词器实测），确保所有命令、截图与真实代码 100% 一致 | 修改后采用 |

### 附：本人主导的工程决策、产品需求与跨模型质量把关

在整个开发周期中，本人主导了以下核心架构决策、产品需求定型与质量控制：

1. **选题融合与跨作业联动拍板**：确定以 **方向 3（AI Agent）深度融合方向 2（Python FastAPI）** 作为作业 2 定位，并与本人作业 1 `LabFlow Web` 形成双仓库实机联动；对照自编讲义 5.4–5.5 与 6.2–6.7 节确立 `mcp==2.3.0` (`MCPServer`)、`uv`、ReAct 循环、Skills 三层渐进式披露、LLM Wiki（SQLite FTS5）与方法论硬护栏（HITL / 熔断 / 审计）主线。
2. **真实演示需求与交互体验主导**：结合课堂演示与自测痛点，主动提出“零 API Key 开箱演示 + 网页内便捷配置大模型 API（预设国内常用服务商与本机 Ollama、在线测通并热切换）”需求；审定普通服务凭据与高危人工操作者凭据（`X-Operator-Key` / `data/operator.key`）分离，确保演示便捷性与安全边界兼得。
3. **四轮独立盲审 + 跨模型对抗复审质量门禁**：制定“编码前对照作业 1 源码红队审设计 → 四轮全新独立会话三路盲审（后端安全、前端 UX/无障碍、综合评审）→ 引入异构工具 OpenAI Codex 开展双仓库源码复审与边界加固 → 回到独立会话执行全套本地复验（`ruff`、`mypy`、91+ 项 `pytest`、Playwright + `axe-core` 零违规扫描、双服务真机 `tests/verify_pair.py` 联调）与 GitHub Actions 双平台 CI 绿灯验收”的闭环标准。
4. **核心实现复核与讲义对齐把关**：提交前对照课程官方模板与真实讲义 PDF 逐项复核并校准了全部章节引用与核心机制：
   - **为什么锁定 `mcp==2.3.0` 与 `MCPServer`**（讲义 5.5.2–5.5.3、6.5.1）：放弃 1.x `FastMCP`，统一采用 `from mcp.server.mcpserver import MCPServer` 与蛇形命名 `ToolAnnotations`，并通过真实 Windows 子进程 `stdio_client` 验证 UTF-8 帧纯净性；
   - **双通道 HITL 硬护栏与操作者权限分离**（讲义 6.6.3）：FastAPI 通道暴露给 LLM 的 `delete_task` 不含 `confirm_token`，暂停时绑定任务身份与 `updatedAt` 版本并持久化检查点，审批/拒绝/同步 Wiki/修改模型配置均额外校验 `X-Operator-Key`；MCP `stdio` 通道 Phase 1 绝不回显令牌，推荐人工在可信终端运行 `uv run --frozen labflow-agent approve <approval_id>` 验证凭据后直接消费一次性令牌执行；
   - **上下文工程、模型防 SSRF 与零 `innerHTML` 防线**（讲义 6.4.1–6.4.2、6.5.2、6.7.5）：Skills L1 摘要常驻、按需加载 L2/L3（按片段 UTF-8 字节估算，非分词器实测）；工具观测经分层压缩并装入每步随机 6 位 hex `<untrusted_data_xxxxxx>` 数据笼与注入扫描；`PinnedModelTransport` 固定公网解析防 SSRF 并按运行锁定模型快照；前端全量零 `innerHTML` + 严格 CSP；
   - **中文 LLM Wiki 权限对齐与零丢包 SSE**（讲义 5.4、6.6.1–6.6.2）：SQLite FTS5 `trigram` + 转义 `LIKE` 兼顾长短中文词，读取前复查作业 1 可见性并在公开转私有后即时失效 FTS 与派生页；`run_events` 先落库后推总线，`/stream` 同快照对齐水位并支持 `Last-Event-ID`/`after_seq` 断线回放。

## 五、可解释性确认

- [x] 我能说明本作业的整体设计、各模块作用与关键代码的实现思路；
- [x] 教师抽查答辩时，我能复现并回答与AI生成内容相关的问题。

本人确认以上声明真实、准确。

学号/姓名：23124001 / 邵俊霖　日期：2026-12-27
