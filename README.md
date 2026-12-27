# LabFlow Agent Harness

[![Python 3.12](https://img.shields.io/badge/Python-3.12+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![MCP 2.3.0](https://img.shields.io/badge/MCP_SDK-2.3.0_MCPServer-4338CA)](https://modelcontextprotocol.io/)
[![FastAPI](https://img.shields.io/badge/FastAPI-SSE_%2B_OpenAPI-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![uv](https://img.shields.io/badge/Package_Manager-uv-6366F1)](https://docs.astral.sh/uv/)
[![License: MIT](https://img.shields.io/badge/License-MIT-047857.svg)](LICENSE)

> **上海大学通信学院《Internet应用开发》（课程号 `23306046`，2026 年秋季学期）平时作业 2**  
> 选题方向：**方向 3（AI Agent 项目）深度融合方向 2（Python FastAPI 后端）**，并实机联动本人作业 1 全栈项目 **[LabFlow Web](https://github.com/saayaya/labflow-web)**。

**LabFlow Agent Harness** 是一套面向高校课题组协作与知识沉淀场景的工程化 **AI Agent Harness** 平台：以官方 **`mcp==2.3.0` (`MCPServer`)** 为标准协议底座，集成 **ReAct + Function Calling 推理循环**、**Skills 三层渐进式披露**、**LLM Wiki 编译型知识库（SQLite FTS5 `trigram` + `LIKE` 中文混合检索 & 跨文档冲突检测）**、**FastAPI 可回放 SSE 流式控制台** 以及 **代码级方法论硬护栏（双通道 HITL 审批、随机 Nonce 不可信数据笼、间接提示注入红队防御与熔断器）**。

---

## 一、核心界面一览（Chromium 实机截图，桌面 1440×900，移动端 390×844）

| 1. Web Harness 控制台：课题组周报 + 实时 ReAct 轨迹 & `<agent_status>` | 2. 人工审批卡片与目标版本 |
| :---: | :---: |
| ![Web Harness 控制台周报与 ReAct 轨迹](docs/screenshots/01-console-standup.png) | ![删除任务前的预览和审批流程](docs/screenshots/02-hitl-guardrail.png) |

| 3. LLM Wiki 知识编译、跨源冲突警告与安全 Markdown 事实表 | 4. Skills 三层渐进式披露与 Skills 片段估算 |
| :---: | :---: |
| ![LLM Wiki 跨文档冲突检测与事实表](docs/screenshots/03-wiki-conflict.png) | ![Skills 三层渐进式披露与按需加载](docs/screenshots/04-skills-disclosure.png) |

| 5. FastAPI OpenAPI `/docs` 交互式接口文档（Runs & HITL + Observability） |
| :---: |
| ![FastAPI OpenAPI Swagger UI](docs/screenshots/05-swagger-docs.png) |

| 6. 切换模型端点 | 7. 窄屏配置 | 8. 注入告警与审批 |
| :---: | :---: | :---: |
| ![模型配置](docs/screenshots/06-model-settings.png) | ![移动端配置](docs/screenshots/07-mobile-settings.png) | ![告警与人工审批](docs/screenshots/08-injection-warning.png) |

---

## 二、系统架构与双通道 HITL 安全状态机

```mermaid
flowchart TB
    WebUI["Web Harness 控制台 (零 innerHTML + 严格 CSP + SSE + HITL)"]
    CLI["labflow-agent CLI (serve / mcp / approve / run)"]
    ExtHost["外部 MCP 宿主 (VS Code / Qoder / MCP Inspector)"]

    subgraph Core["LabFlow Agent Harness (Python 3.12 + uv + FastAPI + mcp==2.3.0)"]
        API["FastAPI (create_app + lifespan + RunManager + SSE 持久化回放)"]
        Loop["ReAct 单运行模型快照 + 待审批检查点"]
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
    Operator["独立操作者凭据"] --> API
    API --> Endpoint["端点白名单与密钥归属检查"]
    Endpoint --> LLM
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
    Wiki -- "受权限约束的索引与派生页" --> DB
```

### Harness 删除审批时序

```mermaid
sequenceDiagram
    participant User as 人类操作者
    participant UI as Web 控制台 / CLI
    participant Engine as ReAct 引擎 & 硬护栏
    participant DB as SQLite (BEGIN IMMEDIATE)
    participant HW1 as LabFlow (Live / Sandbox)

    Engine->>Engine: 模型发起 DANGEROUS 工具 delete_task(task_id=7)
    Engine->>HW1: 读取可见目标与 updatedAt，绑定服务和身份
    Engine->>DB: 写入 PENDING 审批单 + 保存 messages_checkpoint_json + 置 WAITING_APPROVAL
    Engine-->>UI: SSE 推送 hitl_required（含任务预览、风险警告、300s TTL，不含令牌）
    UI-->>User: 弹出 HITL 审批卡片（批准 / 拒绝）
    alt 人类点击“批准”
        User->>UI: 点击 ✓ 批准执行删除
        UI->>Engine: 操作者凭据 + POST /approve
        Engine->>DB: 复核目标版本 → BEGIN IMMEDIATE 原子推进 PENDING→APPROVED & WAITING→RUNNING
        Engine->>DB: 执行前原子验签（run_id + args_hash）并置 APPROVED→CONSUMED（至多执行一次）
        Engine->>HW1: 携带目标版本执行 DELETE（作业 1 再次执行 RBAC 最小权限纵深校验）
        Engine->>DB: 写 audit_logs + 从检查点恢复 ReAct 汇报回执
    else 人类点击“拒绝”
        User->>UI: 点击 ✕ 拒绝拦截
        UI->>Engine: 操作者凭据 + POST /reject
        Engine->>DB: 核对审批归属 → 原子置 REJECTED
        Engine->>Engine: 注入 HUMAN_REJECTED 工具观测，目标任务完好保留
    end
```

---

## 三、课程讲义核心知识点落地对照

| 自编讲义章节 | 核心工程概念 | 本项目落地实现与源码位置 |
| :--- | :--- | :--- |
| **5.4** | Python `uv` / FastAPI `create_app()` + `lifespan` + `APIRouter` + `/docs` + SSE | `pyproject.toml`, `uv.lock`, `src/labflow_agent/api/{main.py,routes_runs.py,routes_inspect.py}` |
| **5.5.2–5.5.3、6.5.1** | 官方 **`mcp==2.3.0` (`MCPServer`)** Tools / Resources / Prompts / `ToolAnnotations` | `src/labflow_agent/mcp_server/server.py`, `configs/mcp.example.json`, `tests/test_mcp_stdio.py` |
| **6.3.1–6.3.2** | ReAct 运行循环 + OpenAI Function Calling + 连续错误/步数熔断 | `src/labflow_agent/harness/{loop.py,llm_client.py,manager.py}`（`parallel_tool_calls=False`） |
| **6.4.1–6.4.2** | 上下文工程（写、压、隔、选）+ 动态 `<agent_status>` 状态栏 + 防间接提示注入 | `src/labflow_agent/harness/{context.py,guardrails.py}`（每轮随机 6 位 hex `<untrusted_data_xxxxxx>`） |
| **6.5.2** | **Skills 三层渐进式披露**（L1 目录 → L2 `SKILL.md` → L3 `references/*.md`） | `skills/{weekly-standup,wiki-compiler,safe-ops-guard}/`, `src/labflow_agent/harness/skill_loader.py`（仅估算 Skills 片段，计算方法见下） |
| **6.6.1–6.6.2** | 开放标准 `AGENTS.md` / Markdown 长期记忆 / **LLM Wiki** 编译与冲突检测 | `AGENTS.md`, `memory/{USER.md,MEMORY.md}`, `knowledge_base/{raw,wiki,schema.md}`, `src/labflow_agent/wiki/store.py` |
| **6.6.3** | 方法论硬护栏（代码级权限分级、HITL 人工确认与检查点、熔断、服务端审计日志） | `src/labflow_agent/harness/guardrails.py`, `src/labflow_agent/tools/registry.py`, 零 `innerHTML` + 严格 CSP 控制台 |
| **6.7.5** | 本地模型基础设施接入（Ollama 兼容端点预设与在线热切换） | `src/labflow_agent/model_access.py`, `src/labflow_agent/api/routes_inspect.py`, 控制台「配置 API」弹窗 |

---

## 四、在本机启动

使用 Python 3.12 和 uv。在仓库根目录执行以下命令。默认使用 Demo 推理引擎和独立 SQLite 沙盒，不需要外部模型账号。

```powershell
uv sync --frozen --group dev --python 3.12
uv run --frozen labflow-agent serve
```

打开 [控制台](http://127.0.0.1:8000) 或 [OpenAPI](http://127.0.0.1:8000/docs)。控制台的周报、Wiki 编译、删除审批和注入演练可用沙盒数据操作。离线 Demo 支持单目标命令，如「将任务 #5 标记为完成」或`新建任务「准备数据」`（标题请使用 `「」` 或英文双引号）。遇到多目标、状态歧义或不明确的日期时先澄清。首次使用建议选择「拒绝」，可保留演示任务。Swagger UI 和 ReDoc 需要联网加载文档静态资源，`/openapi.json` 本身可离线获取。

| 操作者类型 | 配置和行为 |
|---|---|
| 本机课堂演示 | `HARNESS_API_KEY` 留空时，回环服务允许查看和发起沙盒 Demo。安全边界是受信本机，避免在共享机器上使用真实数据。 |
| 普通服务调用 | 设置 `HARNESS_API_KEY` 后，除健康探针外需 `X-API-Key` 或同源短会话。登录页以 `POST /api/v1/session` 换取 30 分钟 HttpOnly、SameSite=Strict 会话，原生 EventSource 使用同一 Cookie。会话写入校验 Origin，退出通过 DELETE 注销。 |
| 人工操作者 | 审批、拒绝、MCP 签发、同步 Wiki、测试及保存模型配置额外校验 `X-Operator-Key`。未启用服务密钥时，Live 或 OpenAI 发起运行也需操作者凭据。两种密钥须不同，均不得交给模型。 |

默认首次启动在 `data/operator.key` 生成本地随机凭据，已忽略。操作者仅在可信终端私下查看并输入，也可独立设置 `HARNESS_OPERATOR_KEY`。浏览器按操作验证，不写入 URL、本地存储或运行历史。单机服务不实现多租户身份隔离。不要把工作区、密钥文件、终端或浏览器控制权交给模型进程。对外部署另需 TLS、访问控制、受信来源和出站策略。

## 五、配置、联调和数据边界

### 5.1 模型与端点

- 入口为顶部「配置 API」。DeepSeek、通义千问、Kimi、OpenAI 公共 API 以及本机 Ollama 位于预先批准的端点列表中。其他地址由管理员在 `LLM_ALLOWED_ENDPOINTS` 配置逗号分隔的 HTTPS API 根地址。测试发送 GET /models，实际调用使用 POST /chat/completions。探针通过不保证所选模型支持工具。
- 仅同一规范化端点可留空复用 Key。跨服务商需重输或勾选清除。清除优先，本机 `http://127.0.0.1:11434/v1` 不发送凭据。域名解析拒绝受限地址，连接使用检查后的数字 IP 并校验原域名证书，不跟随重定向或继承环境代理。
- 默认只更改内存。勾选保存时校验字段、转义并原子替换本地 `.env`，该文件含明文凭据，请保护系统权限。在进程环境中配置时成对提供 `LLM_BASE_URL` 和 `LLM_API_KEY`。进程环境覆盖模型字段时，界面拒绝持久化，避免重启后混用不同来源。不要把密钥放入模型名、提示词或 URL。
- 每个运行固定创建时的客户端。热切换只影响新运行。待审批项跨进程恢复会核对模型、凭据、后端和主体指纹。旧版无指纹或配置不符的记录只能拒绝后重新发起。

### 5.2 连接 LabFlow Web 与同步知识库

先启动同版 [LabFlow Web](https://github.com/saayaya/labflow-web)。仅在独立教学环境使用样本账号。配置模板见 [`.env.example`](.env.example)。在启动前设置以下字段即可保留离线推理并访问真实 Web API。

```dotenv
LABFLOW_MODE=live
LABFLOW_BASE_URL=http://127.0.0.1:3000
LABFLOW_EMAIL=agent@shu.edu.cn
LABFLOW_PASSWORD=Agent123!
LLM_MODE=demo
```

1. 客户端通过 `includeToken=true` 登录并以 Bearer 请求。按 `meta.nextCursor` 取完整列表，读取任务使用 `GET /tasks/{id}`，删除携带 `X-Expected-Updated-At`。纯日期按北京时间 23:59 解释。任务、文档查询均受 Web 当前账号权限约束。
2. 启动时同步本地材料与上游可见文档。索引以 slug 为唯一标识，同名时优先保留本地 raw，其次是本地 Wiki，再收录 Web 文档。出现同名时请为不同来源指定不同标识。新建或修改后可在 Wiki 面板点击「同步」，对应 `POST /api/v1/wiki/sync`。读取前重查授权与版本，撤权时使正文、全文索引和相关派生页失效。暂时断网时隐藏未授权的远程副本。
3. 纯本地来源可编译为 `knowledge_base/wiki/*.md` 与本地目录。含上游来源的编译结果仅存在受可见性检查约束的 SQLite 索引与动态目录中，返回 `sqlite:wiki_docs/<slug>`。编译不会写回 Web。升级前请检查旧版导出的 Markdown，将含受限信息的文件移出共享目录。程序不会自动删除用户文件。
4. `run_steps`、事件、审批和历史消息保留执行时的记录，撤权不能追回已经展示、导出或发送给模型的内容。数据库含业务数据，应为不同主体或实验使用独立 `DB_PATH`，并自行制定留存期限。切换身份时不要共享旧库。

### 5.3 MCP 与人工审批

按控制台「安全审计 & MCP」生成的最小模板或 [示例配置](configs/mcp.example.json) 设置工作目录。使用 `uv run --frozen labflow-agent mcp`，stdio 负责 JSON-RPC，日志走 stderr。

- 7 个工具为 `list_tasks`、`create_task`、`update_task_status`、`delete_task`、`search_knowledge`、`compile_wiki_page`、`load_skill`。任务列表可按需返回部分明细，附总数、截断标识与全量风险分组。
- 3 个资源为 `labflow://teams`、`labflow://tasks/overdue`、`labflow://wiki/index`。到期资源仅传 48 小时上界，分别统计已逾期及即将到期任务。
- 2 个提示模板为 `weekly_standup_prompt` 和 `wiki_compile_prompt`。
- MCP 删除首次调用只生成审批预览。推荐在可信终端使用 `uv run --frozen labflow-agent approve <approval_id>`，输入操作者凭据并确认。CLI 内部消费一次性令牌并直接执行，结果以终端回执为准。无需再向模型提供令牌。也可以由受信宿主通过独立操作者接口签发一次性令牌，再在模型上下文之外注入第二阶段请求。两条路径互斥。
- 预览关联工具、规范化参数、服务身份、组、创建者与资源版本，默认 300 秒有效。FastAPI 每 10 秒清理无人处理的过期等待项并释放相关旧客户端，执行前仍在事务中复查时限。审批与消费在 SQLite 写事务内检查状态、摘要、归属和有效期。远端写入与本地提交无法构成跨库事务，遇网络中断需按任务 ID 核对上游状态，避免盲目重试。

### 5.4 运行与恢复

同一个 SQLite 文件同时只允许一个运行管理器。`serve` 和 `run` 同时执行时使用不同的 `DB_PATH`。独立 MCP 进程和可信终端审批可使用同一库。离线 CLI 示例为 `uv run --frozen labflow-agent run "请生成本周周报"`。

默认最多 8 步、连续 3 次错误中止，待审批续跑沿用原预算。外部观测使用分步随机边界，中英文规则扫描命中后限制后续未审批写入。规则匹配不能覆盖所有提示注入。服务先持久化事件，再通知订阅者。SSE 按 `Last-Event-ID` 和 `after_seq` 较大值回放。详情和游标在同一快照读取。终态和终态事件在同一事务提交。重启后待审批检查点可续跑，异常中断的 RUNNING/PENDING 标记失败。

### 5.5 Skills 统计口径

度量对象仅为 Skills 片段。`SkillLoader.format_l1_prompt_block()` 用实际 L1 提示块，对比相同标签中按目录顺序拼接的 L2 正文与声明的 L3 细则。两端分别用 UTF-8 字节数除以 3 后向上取整。当前 LF 文件下结果为 231 和 1851，约减少 87.5%。该值属于片段估算，无法代表整个提示、模型分词器实测用量或计费节省。可用 `tests/test_feature_contracts.py` 复算。

## 六、质量验证

```powershell
uv run --frozen ruff check .
uv run --frozen mypy src
uv run --frozen pytest --collect-only tests/test_wiki_fts.py
uv run --frozen pytest
```

可选浏览器检查需要 Node 22。浏览器脚本使用临时服务、临时库和随机凭据。Linux CI 也执行浏览器回归。Windows 若系统未授予创建符号链接权限，相关 pytest 会明确标为 skip，NTFS 联接点单独验证。

```powershell
cd tests/browser
npm ci
npx playwright install chromium
npm test
# 需要重新拍摄图像时执行，Swagger 页面需要联网
npm test -- --screenshots
cd ../..
```

双服务集成检查使用已构建的本地 Web 仓库，创建自己的临时库和两个回环端口。请仅指定可信的本地源码目录。

```powershell
$env:LABFLOW_WEB_DIR="D:\labflow-web"
uv run --frozen pytest tests/verify_pair.py -s
```

联调覆盖 8 项任务的周报、108 项任务跨页去重、日期与字符边界、错误回执、公开转私有、条件删除、独立审批与 SSE 续传。使用真实 HTTP、SQLite 和离线推理，不消耗第三方模型额度。

## 七、相关文档与声明

- 工程设计审计与红队迭代日志：[`docs/ai-audit-log.md`](docs/ai-audit-log.md)
- REST / SSE API 请求示例集：[`docs/api.http`](docs/api.http)
- AI 使用声明与课程合规说明：[`AI_USAGE.md`](AI_USAGE.md)
- 开源协议：[`LICENSE`](LICENSE)（MIT）
