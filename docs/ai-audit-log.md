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
5. **浏览器视觉巡检打磨（`1440×900` & `390×844`）**：
   - 修复 `<agent_status>` 状态栏第 4 张 KPI 卡片标签折行与历史 `<select>` 长标题截断问题（采用紧凑中文状态标签）；
   - 为零 `innerHTML` 安全 Markdown 渲染器补充原生 HTML `<table>`（含 `<thead>`/`<tbody>`/`scope="col"`）与合并红框 `[!WARNING]` 冲突警报块；
   - 修复 `.preview-box` Flexbox 高度塌缩（`flex-shrink: 0`）、补全 `<640px` 移动端断点、将表单边框对比度提升至 WCAG 2.1 AA（`4.76:1`）并完善 Tabs `Home`/`End` 键盘导航。

---

## 三、第 1 轮独立盲审深度加固记录

在首个完整版本推送后，经由三路独立只读盲审（后端与安全审计、前端 UX/无障碍审计、课程评审委员会严格评分）定位并全量闭环以下工程与安全边界缺陷：

1. **HITL 过期状态迁移持久化防回滚**：修复 `write_tx()` 内抛出 `410` 导致 `UPDATE ... SET status='EXPIRED'` 被事务回滚的问题，改为提交事务并写入 `failed` 事件与审计日志后再抛 410，并新增 `claim_approved_harness_action` 在执行高危工具前原子复核数据库 `APPROVED` 状态与 `args_hash`。
2. **零丢包 SSE 终态原子化与前端增量续传**：将 `UPDATE runs SET status='COMPLETED'/'FAILED'` 与 `INSERT INTO run_events` 合入同一 `BEGIN IMMEDIATE` 事务，并在 `/stream` 终态退出前排空剩余 `seq > last_sent`；前端 `loadHistoricalRun` 携带 `detail.last_seq` 订阅并补齐 `pagehide`/`beforeunload` 清理、断线退避重连与 REST 状态回退。
3. **FTS5 BM25 相关性方向与符号链接安全加固**：修正 SQLite `bm25()` 负值映射方向，确保高相关文档严格排前；新增 `check_no_symlink_components` 在 `.resolve()` 前逐级拦截工作区内符号链接（阻断经 `memory/USER.md -> ../.env` 读密钥），并在 `SkillLoader` 中封堵 `CON.md`/`NUL.md` 等 Windows 保留文件名。
4. **`LiveLabFlowClient` 容错与单飞刷新锁**：为 `_login()` 与 401 重试补齐 `httpx.HTTPError -> LabFlowError(503)` 异常转换（作业 1 离线时不阻塞服务启动），使用独立短连接登录避免 Cookie 污染主连接池，并以 `failed_token` 判重保证并发 401 时仅触发一次登录刷新。
5. **跨平台 CI 与 Ruff 规则收紧**：移除全局 `S101` 豁免（仅对 `tests/**` 放行），在 `.github/workflows/ci.yml` 增加 `ubuntu-latest` + `windows-latest` 双平台矩阵，持续守护 Windows `stdio` 与保留名回归测试。

---

## 四、第 2–3 轮独立盲审深度收口记录

1. **CORS/API Key 守卫顺序与全端点覆盖**：调整 Starlette LIFO 中间件注册顺序将 `CORSMiddleware` 置于外层、放行 `OPTIONS` 预检并统一保护除 `/api/v1/health` 外的全部 `/api/v1/*` 路由；新增 `Content-Length` 1 MiB 前置短路拦截（413）与严格媒体类型匹配（415）。
2. **Windows NTFS 联接点（Junction）与 Fail-Closed 路径沙箱**：在 `check_no_symlink_components` 中同时拦截 `Path.is_symlink()` 与 Python 3.12 Windows `Path.is_junction()`，遇 `OSError` 改为 Fail-Closed 拒绝；`WikiStore` 与 `SkillLoader` 保留未解析根目录，所有 `is_relative_to()` 严格锚定至根边界，消除子目录联接点越界风险。
3. **平滑 Logistic BM25、JSON 换行注入扫描与端口同步**：将 BM25 映射改为全局单调平滑 Logistic 曲线；`detect_prompt_injection` 先还原 JSON 转义 `\n`/`\t` 再匹配多行规则；`Settings.cors_origin_list` 与 `HARNESS_PORT` 自动联动。
4. **前端无障碍与交互细节打磨**：强化 `#6366f1` / `#b45309` 边框对比度（全面达标 WCAG 2.1 AA 1.4.11）、HITL 断连回退后审批自动重连 SSE、增加中文输入法 `isComposing` 保护与 `RunManager` 崩溃恢复/Phase 2 过期回归测试。

## 2026-12-27 · 交叉审查及本机复验

Codex 使用离线传输、临时 SQLite 和双服务 HTTP 验证。配置改为按端点绑定密钥，禁止凭据通过校验失败响应回显，配置保存执行原子替换。热切换期间现有运行使用创建时的客户端。审批核对目标身份和版本，原始令牌不进入模型对话。SSE 的状态和水位来自同一快照，队列拥塞后依靠落库事件补读。单运行管理器和终态状态条件防止重复恢复。

周报按结构化数据统计风险分组。新文档可主动同步，Wiki 读取前复查可见性，撤权不追回先前运行的历史文本。Skills 当前仅报告片段字节估算。验证命令、数据保留和部署边界以本版 README 为准。本轮全部改动已完成本机复验、跨仓库双服务联调（`tests/verify_pair.py`）与 GitHub Actions 双平台（Ubuntu + Windows，含 Linux 浏览器无障碍回归）CI 绿灯验收。
