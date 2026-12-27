---
name: wiki-compiler
title: LLM Wiki 编译型知识库维护技能
when_to_use: 当用户要求检索知识库、把零散笔记或 LabFlow 文档编译成结构化 Wiki 维基页、或检测多文档冲突时按需加载
references:
  - schema.md
---

# LLM Wiki 编译规程（L2 正文）

## 核心思想（对应讲义 6.6.2）
将本地原始素材与已授权的 LabFlow 文档编译为互链维基页，标出跨文档事实冲突。纯本地页面可生成 Markdown 文件。含 Web 来源的派生页仅进入可撤销的 SQLite 索引，禁止将远程正文转抄到本地补充笔记。

## 执行步骤
1. 调用 `search_knowledge(query)` 检索相关原始素材与既有 Wiki 页，记录命中的 `slug`。
2. 如需遵循字段提取规范，按需加载 L3 细则 `load_skill("wiki-compiler", "schema.md")`。
3. 调用 `compile_wiki_page(topic_slug, title, source_doc_slugs=[...])` 生成或增量更新维基页，同步刷新授权目录与 FTS5 索引，纯本地页面另行更新 wiki/index.md。
4. 若检测到 `CONFLICT`（例如两份文档对 MCP 版本或 Token 有效期表述不一致），必须在最终回复中重点提醒用户人工裁决。

## 禁止清单
- 禁止忽略或静默抹平多来源之间的事实冲突；
- 禁止编造不存在的 `source_doc_slugs` 或使用含路径分隔符的 `topic_slug`。
