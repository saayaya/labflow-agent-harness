# L3 LLM Wiki 编译格式与冲突检测细则

## 冲突检测追踪字段（确定性规则）
编译器自动从来源文档提取以下 `键: 值` 事实并跨来源比对：
- `MCP 版本`
- `服务端口`
- `Token 有效期`
- `Prisma 版本`
- `Node 版本`

## 冲突块标准 Markdown 语法
```markdown
> [!WARNING] CONFLICT（事实冲突待人工裁决）
> - 字段：`MCP 版本`
> - 来源分歧：`2.3.0`（[doc:mcp-2x-migration-note]） vs `1.9.4`（[doc:legacy-mcp-note]）
```

## 互链规范
- 内部维基页使用 `[[topic-slug]]` 双向引用标记；
- 外部/原始文档使用 `[doc:<slug>]` 精确溯源。
