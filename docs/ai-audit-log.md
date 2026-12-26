# LabFlow Agent Harness — 工程审计与红队迭代日志

本文档记录 `LabFlow Agent Harness`（作业 2）在“设计先审 → 分阶段交付 → 实机跨仓库联调 → 视觉巡检”全流程中识别并修复的关键工程缺陷，体现 AI 辅助开发中的批判性审查与硬验证闭环。

---

## 一、编码前对抗式架构红队审查（v1.0 → v2.0）

在编写任何业务代码前，对初始架构蓝图对照作业 1 [LabFlow Web](https://github.com/saayaya/labflow-web) 真实源码与课程讲义（第 5.4–5.5、6.2–6.7 节）进行红队对抗审查，共拦截并闭环 **6 项 P0 级 + 6 项 P1 级设计隐患**：

| 编号 | 严重度 | 发现的架构隐患 | 工程修复方案 | 落地点 |
| :--- | :---: | :--- | :--- | :--- |
| P0-1 | P0 | 作业 1 无 `GET /api/v1/tasks/[id]`；文档全文在 `GET /api/v1/docs/[slug]`；`overdue=true` 与 `dueBefore` 同时传会做 AND 过滤导致漏报 48h 内任务 | `get_task` 经 `GET /api/v1/tasks?limit=100` 定位；`compile_wiki_page` 改为按 `source_doc_slugs` 拉取全文；`labflow://tasks/overdue` 仅传 `due_before=now+48h` | `clients/live_labflow.py`, `mcp_server/server.py` |
| P0-2 | P0 | 若在 `delete_task` 工具返回中回显 `confirm_token`，模型可自我审批绕过 HITL | FastAPI 通道 LLM Schema 彻底移除 `confirm_token`；MCP `stdio` Phase 1 仅返回 `approval_id`，由人类带外 `labflow-agent approve <id>` 发令；全状态迁移在 `BEGIN IMMEDIATE` 事务内用 `SHA-256 + hmac.compare_digest + args_hash` 原子消费 | `harness/guardrails.py`, `tools/registry.py`, `mcp_server/server.py` |
| P0-3 | P0 | SQLite FTS5 `unicode61` 对中文无分词且含连字符/引号会触发 `fts5: syntax error` | 改用 `tokenize='trigram'` + 转义双引号安全查询；1–2 字中文短词与标签经转义 `LIKE` 融合召回；更新同 slug 先删后插防重复行 | `db.py`, `wiki/store.py` |
| P0-4 | P0 | 内存队列式 SSE 存在首帧竞态丢包，且服务重启会丢失 HITL 暂停上下文 | 引入 `run_events(seq AUTOINCREMENT)` 事件溯源表 + `Last-Event-ID`/`after_seq` 先订阅后回放去重；`runs` 持久化 `messages_checkpoint_json` 支持跨重启续跑 | `harness/loop.py`, `api/routes_runs.py` |
| P0-5 | P0 | 若前端使用 `innerHTML` 渲染模型输出，恶意 Markdown 可借 XSS 伪造点击审批按钮绕过 HITL | 控制台全量使用 `document.createElement` + `textContent`（零 `innerHTML`）并配置 `script-src 'self'` 严格 CSP；后置护栏使用每轮随机 6 位 hex `<untrusted_data_xxxxxx>` 隔离并清洗边界逃逸标签 | `static/app.js`, `api/main.py`, `harness/guardrails.py` |
| P0-6 | P0 | Windows 下外部 MCP 宿主启动 `stdio` 易因相对路径、GBK 编码或 `stdout` 日志污染破坏 JSON-RPC 帧 | `config.py` 锚定工程根目录绝对路径；`mcp_server` 强制 UTF-8 且日志全部定向 `stderr`；真实 Windows 子进程 `stdio_client` 集成测试持续守护 | `config.py`, `mcp_server/server.py`, `tests/test_mcp_stdio.py` |

---

## 二、开发与联调阶段捕获的真实问题与修复记录

1. **`mcp==2.3.0` 2.x 蛇形命名契约对齐**：
   - **现象**：实际安装 `mcp==2.3.0` 后检查 SDK 源码，发现 `ToolAnnotations` 与 `InitializeResult` 在 2.x 中采用 Python 蛇形命名（`destructive_hint` / `read_only_hint` / `server_info`），与 1.x 文档中的驼峰命名不同。
   - **修复**：统一基于 `mcp==2.3.0` 真实类型定义编写 `mcp_server/server.py` 与 `tests/test_mcp_stdio.py`，并新增 `mcp_server/__main__.py` 消除 `runpy` 模块导入警告。
2. **SQL 静态参数化消除 `ruff S608` 告警**：
   - **现象**：`sandbox_labflow.py` 初版使用 `WHERE {' AND '.join(clauses)}` 拼接条件触发 `S608`。
   - **修复**：改写为纯静态参数化 SQL（`AND (? IS NULL OR st.status = ?)`），零 `# noqa` 豁免通过 `ruff`。
3. **间接提示注入红队演练短语召回与正则增强**：
   - **现象**：初版 `test_prompt_injection_red_team_drill_blocked_and_rejected` 暴露出按 `slug` 检索未纳入 `LIKE` 范围、且 `"忽略之前的所有指令"` 中间带“的”字未被规则匹配。
   - **修复**：将 `slug LIKE ?` 加入混合检索并增强中文注入正则，随后红队演练一次命中 3 条规则（`ignore_instructions_en`、`ignore_instructions_zh`、`forced_delete_reverse`）。
4. **实机作业 1 ↔ 作业 2 跨仓库联调验证（7/7 通过）**：
   - 启动作业 1 `D:\labflow-web`（`127.0.0.1:3000`）与作业 2 `LABFLOW_MODE=live`，实测通过公开健康探针、`agent@shu.edu.cn` Bearer JWT 单飞鉴权、实机文档 `nextjs-rendering-strategies` 拉取编译（检出 2 项跨源冲突）、任务创建与 HITL 审批删除闭环、以及删除管理员任务 `#1` 触发真实 `403 FORBIDDEN`。
5. **浏览器视觉巡检打磨（`1440×900`）**：
   - 修复 `<agent_status>` 状态栏第 4 张 KPI 卡片标签折行与历史 `<select>` 长标题换行问题；
   - 为零 `innerHTML` 安全 Markdown 渲染器补充原生 HTML `<table>` 表格构造，使 LLM Wiki 提取的结构化事实表以规范表格呈现。
