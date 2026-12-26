# LabFlow Agent Harness

[![Python 3.12](https://img.shields.io/badge/Python-3.12+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![MCP 2.3.0](https://img.shields.io/badge/MCP_SDK-2.3.0_MCPServer-4338CA)](https://modelcontextprotocol.io/)
[![FastAPI](https://img.shields.io/badge/FastAPI-SSE_%2B_OpenAPI-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![uv](https://img.shields.io/badge/Package_Manager-uv-6366F1)](https://docs.astral.sh/uv/)
[![License: MIT](https://img.shields.io/badge/License-MIT-047857.svg)](LICENSE)

> **上海大学通信学院《Internet应用开发》（课程号 `23306046`，2026 年秋季学期）平时作业 2**  
> 选题方向：**方向 3（AI Agent 项目）深度融合方向 2（Python FastAPI 后端）**，并实机联动本人作业 1 全栈项目 **[LabFlow Web](https://github.com/saayaya/labflow-web)**。

**LabFlow Agent Harness** 是一套面向高校课题组协作与知识沉淀场景的工程化 **AI Agent Harness** 平台：以官方 **`mcp==2.3.0` (`MCPServer`)** 为标准协议底座，集成 **ReAct + Function Calling 推理循环**、**Skills 三层渐进式披露**、**LLM Wiki 编译型知识库（SQLite FTS5 `trigram` + `LIKE` 中文混合检索 & 跨文档冲突检测）**、**FastAPI 零丢包 SSE 流式控制台** 以及 **代码级方法论硬护栏（双通道 HITL 审批、随机 Nonce 不可信数据笼、间接提示注入红队防御与熔断器）**。

---

## 一、核心界面一览（1440×900 实机截图）

| 1. Web Harness 控制台：课题组周报 + 实时 ReAct 轨迹 & `<agent_status>` | 2. 间接提示注入红队拦截 + 实时 HITL 审批卡片 & 安全审计日志 |
| :---: | :---: |
| ![Web Harness 控制台周报与 ReAct 轨迹](docs/screenshots/01-console-standup.png) | ![间接提示注入告警与 HITL 硬护栏审批卡片](docs/screenshots/02-hitl-guardrail.png) |

| 3. LLM Wiki 知识编译、跨源冲突警告与安全 Markdown 事实表 | 4. Skills 三层渐进式披露与 Token 节省对照（89.4%） |
| :---: | :---: |
| ![LLM Wiki 跨文档冲突检测与事实表](docs/screenshots/03-wiki-conflict.png) | ![Skills 三层渐进式披露与按需加载](docs/screenshots/04-skills-disclosure.png) |

| 5. FastAPI OpenAPI `/docs` 交互式接口文档（Runs & HITL + Observability） |
| :---: |
| ![FastAPI OpenAPI Swagger UI](docs/screenshots/05-swagger-docs.png) |

---

## 二、系统架构与双通道 HITL 安全状态机

```mermaid
flowchart TB
    WebUI["Web Harness 控制台 (零 innerHTML + 严格 CSP + SSE + HITL)"]
    CLI["labflow-agent CLI (serve / mcp / approve / run)"]
    ExtHost["外部 MCP 宿主 (VS Code / Qoder / MCP Inspector)"]

    subgraph Core["LabFlow Agent Harness (Python 3.12 + uv + FastAPI + mcp==2.3.0)"]
        API["FastAPI (create_app + lifespan + RunManager + Zero-Gap SSE)"]
        Loop["事件溯源 ReAct 循环 + SQLite 检查点跨重启续跑"]
        Ctx["上下文工程: XML写 / 分层压 / Nonce隔离 / Agent状态栏"]
        Guard["硬护栏: 权限分级 / BEGIN IMMEDIATE HITL / 注入扫描 / 熔断"]
        LLM["纯多态 LLMClient: OpenAI兼容 (DeepSeek/Qwen/Ollama) | Demo引擎"]
        Reg["单一权威 ToolRegistry (7 工具 Pydantic 契约)"]
        Skills["Skills 三层渐进式披露 (L1 摘要 / L2 正文 / L3 细则)"]
        Wiki["LLM Wiki 编译器 + SQLite FTS5 trigram/LIKE 中文混合检索"]
        MCP["薄适配 MCPServer (mcp==2.3.0: 7 Tools / 3 Resources / 2 Prompts)"]
        Client["LabFlowClient: Live 实机 HTTP (单飞 JWT) | 同构 SQLite 沙盒"]
    end

    DB[("data/harness.db (aiosqlite WAL + BEGIN IMMEDIATE + FTS5)")]
    HW1["作业 1 LabFlow Web (http://127.0.0.1:3000/api/v1)"]

    WebUI -- "HTTP + SSE (Last-Event-ID)" --> API
    CLI --> API
    CLI --> MCP
    ExtHost -- "stdio UTF-8 JSON-RPC" --> MCP
    API --> Loop
    Loop <--> Ctx
    Loop <--> LLM
    Loop --> Guard
    Guard --> Reg
    MCP --> Reg
    Reg --> Skills
    Reg --> Wiki
    Reg --> Client
    Client -- "Bearer JWT (agent@shu.edu.cn)" --> HW1
    Loop --> DB
    Guard --> DB
    Wiki --> DB
```

### 高危操作双通道 HITL 硬护栏时序（杜绝模型自我审批）

```mermaid
sequenceDiagram
    participant User as 人类操作者
    participant UI as Web 控制台 / CLI
    participant Engine as ReAct 引擎 & 硬护栏
    participant DB as SQLite (BEGIN IMMEDIATE)
    participant HW1 as LabFlow (Live / Sandbox)

    Engine->>Engine: 模型发起 DANGEROUS 工具 delete_task(task_id=7)
    Engine->>DB: 写入 PENDING 审批单 + 保存 messages_checkpoint_json + 置 WAITING_APPROVAL
    Engine-->>UI: SSE 推送 hitl_required（含任务预览、风险警告、300s TTL，不含令牌）
    UI-->>User: 弹出 HITL 审批卡片（批准 / 拒绝）
    alt 人类点击“批准”
        User->>UI: 点击 ✓ 批准执行删除
        UI->>DB: POST /approve → BEGIN IMMEDIATE 原子推进 PENDING→APPROVED & WAITING→RUNNING
        Engine->>DB: 执行前原子验签（run_id + args_hash）并置 APPROVED→CONSUMED（至多执行一次）
        Engine->>HW1: 服务端直接执行 DELETE（作业 1 再次执行 RBAC 最小权限纵深校验）
        Engine->>DB: 写 audit_logs + 从检查点恢复 ReAct 汇报回执
    else 人类点击“拒绝”
        User->>UI: 点击 ✕ 拒绝拦截
        UI->>DB: POST /reject → 原子置 REJECTED
        Engine->>Engine: 注入 HUMAN_REJECTED 工具观测，目标任务完好保留
    end
```

---

## 三、课程讲义核心知识点落地对照

| 自编讲义章节 | 核心工程概念 | 本项目落地实现与源码位置 |
| :--- | :--- | :--- |
| **5.4–5.5** | Python `uv` / FastAPI `create_app()` + `lifespan` + `APIRouter` + `/docs` + SSE | `pyproject.toml`, `uv.lock`, `src/labflow_agent/api/{main.py,routes_runs.py,routes_inspect.py}` |
| **6.2** | ReAct 循环 + OpenAI Function Calling + 连续错误/步数熔断 | `src/labflow_agent/harness/{loop.py,llm_client.py,manager.py}`（`parallel_tool_calls=False`） |
| **6.3.2** | 官方 **`mcp==2.3.0` (`MCPServer`)** Tools / Resources / Prompts / `ToolAnnotations` | `src/labflow_agent/mcp_server/server.py`, `configs/mcp.example.json`, `tests/test_mcp_stdio.py` |
| **6.4.1–6.4.3** | 上下文工程（写、压、隔、选）+ 动态 `<agent_status>` + 防间接提示注入 | `src/labflow_agent/harness/{context.py,guardrails.py}`（每轮随机 6 位 hex `<untrusted_data_xxxxxx>`） |
| **6.5** | **Skills 三层渐进式披露**（L1 目录 → L2 `SKILL.md` → L3 `references/*.md`） | `skills/{weekly-standup,wiki-compiler,safe-ops-guard}/`, `src/labflow_agent/harness/skill_loader.py`（实测节省 **89.4%** 初始 Token） |
| **6.6.1–6.6.2** | 开放标准 `AGENTS.md` / Markdown 长期记忆 / **LLM Wiki** 编译与冲突检测 | `AGENTS.md`, `memory/{USER.md,MEMORY.md}`, `knowledge_base/{raw,wiki,schema.md}`, `src/labflow_agent/wiki/store.py` |
| **6.7** | 方法论硬护栏（代码级权限分级、HITL 审批拦截、不可绕过审计日志） | `src/labflow_agent/harness/guardrails.py`, `src/labflow_agent/tools/registry.py`, 零 `innerHTML` + 严格 CSP 控制台 |

---

## 四、30 秒零门槛快速启动（零 API Key 开箱即用）

本项目默认采用 `LLM_MODE=demo`（零 Key 纯多态离线推理引擎）+ `LABFLOW_MODE=sandbox`（同构 SQLite 沙盒），评审与助教无需配置任何付费 API Key 或外部数据库即可在 30 秒内体验全部 ReAct、Skills、LLM Wiki、HITL 与提示注入攻防流程：

```bash
# 1. 克隆并进入工程目录
git clone https://github.com/saayaya/labflow-agent-harness.git
cd labflow-agent-harness

# 2. 使用 uv 按 uv.lock 精确还原 Python 3.12 环境与依赖
uv sync --frozen --group dev

# 3. 启动 FastAPI Web Harness 控制台（默认监听 127.0.0.1:8000）
uv run labflow-agent serve
```

启动后打开浏览器访问：
- **Web Harness 可视化控制台**：`http://127.0.0.1:8000`
  - 点击顶部 4 个快捷场景胶囊即可一键演练：**课题组周报**、**LLM Wiki 编译与冲突检测**、**高危删除 HITL 审批**、**间接提示注入红队攻防**；
  - 右侧 4 个标签页实时透视 **ReAct 轨迹 & `<agent_status>`**、**Skills 三层披露 Token 节省**、**LLM Wiki 中文混合检索** 与 **安全审计 & MCP 配置**。
- **FastAPI OpenAPI Swagger 文档**：`http://127.0.0.1:8000/docs`

---

## 五、进阶联调模式

### 1. 接入真实大模型（DeepSeek / 通义千问 Qwen / Kimi / 本地 Ollama）

支持 **两种方式** 零代码热切换真实 OpenAI 兼容模型（`loop.py` 严格多态，零 `if demo` 分支）：

- **方式 A（推荐 · 网页内一键配置）**：打开控制台 `http://127.0.0.1:8000`，点击右上角 **「⚙ 配置 API」** 按钮，选择 DeepSeek / 通义千问 / Kimi / 本机 Ollama 快捷模板并填入 `API Key`，支持**一键测试连通性**、**内存热生效**或勾选**同步写入本地 `.env`**（密钥绝不在接口响应或审计日志中明文回显）；
- **方式 B（手动编辑 `.env`）**：复制 `.env.example` 为 `.env`，修改推理引擎配置后重启服务：

```dotenv
LLM_MODE=openai
LLM_BASE_URL=https://api.deepseek.com/v1
LLM_API_KEY=sk-your-real-api-key
LLM_MODEL=deepseek-chat
```

### 2. 与作业 1 LabFlow Web 实机联调（`LABFLOW_MODE=live`）

1. 先启动作业 1 [LabFlow Web](https://github.com/saayaya/labflow-web)（监听 `http://127.0.0.1:3000`，内置最小权限演示账号 `agent@shu.edu.cn` / `Agent123!`）；
2. 在 `.env` 中切换：
   ```dotenv
   LABFLOW_MODE=live
   LABFLOW_BASE_URL=http://127.0.0.1:3000
   LABFLOW_EMAIL=agent@shu.edu.cn
   LABFLOW_PASSWORD=Agent123!
   ```
3. 重启 `uv run labflow-agent serve`，所有任务查询、创建、状态更新、高危删除与文档编译均经由单飞 Bearer JWT 实时落库至作业 1，且删除非本人创建的管理员任务 `#1` 时会触发作业 1 真实 `403 FORBIDDEN` 纵深防御。

### 3. 外部 MCP 宿主接入 & 带外人工审批（`mcp==2.3.0` `stdio`）

1. 将 [`configs/mcp.example.json`](configs/mcp.example.json) 中的 `labflow-agent-mcp` 配置按本机克隆目录替换 `--directory` 与 `HARNESS_WORKSPACE_DIR` 路径（或启动控制台后直接从 `GET /api/v1/mcp-config` 一键复制已自动填充当前工作区绝对路径的配置），填入 VS Code / Qoder / Claude Desktop 或使用官方 MCP Inspector 测试：
   ```bash
   uv run labflow-agent mcp
   ```
2. 服务端暴露 **7 个 Tools**（均带 `ToolAnnotations`）、**3 个 Resources**（`labflow://teams`、`labflow://tasks/overdue`、`labflow://wiki/index`）与 **2 个 Prompts**（`weekly_standup_prompt`、`wiki_compile_prompt`）。
3. 当外部宿主触发高危 `delete_task` 时，Phase 1 仅返回 `approval_id` 与目标预览（绝不向模型泄露令牌），操作者须在本地终端执行带外人工确认命令获取一次性 `confirm_token`：
   ```bash
   uv run labflow-agent approve apr_xxxxxxxxxxxx
   ```

### 4. 无头终端单次演练

```bash
uv run labflow-agent run "请为 AI-02 课题组生成本周进展与风险预警周报"
```

---

## 六、质量保障与全量自动化测试

```bash
# 代码规范与安全静态扫描（含 Bandit S 规则）
uv run ruff check .

# 严格静态类型检查（mypy --strict）
uv run mypy src

# 运行全量测试套件（Wiki FTS5 中文混合检索 + 真实 Windows MCP 2.3.0 stdio 子进程 + HITL/注入/跨重启续跑/熔断 + FastAPI SSE E2E + Live 客户端契约）
uv run pytest -v
```

---

## 七、相关文档与声明

- 工程设计审计与红队迭代日志：[`docs/ai-audit-log.md`](docs/ai-audit-log.md)
- REST / SSE API 请求示例集：[`docs/api.http`](docs/api.http)
- AI 使用声明与课程合规说明：[`AI_USAGE.md`](AI_USAGE.md)
- 开源协议：[`LICENSE`](LICENSE)（MIT）
