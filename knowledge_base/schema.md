# LLM Wiki 编译规则与目录说明（schema.md）

本目录遵循 Karpathy 2026 编译型知识库三层结构（对应讲义 6.6.2）：
- `raw/`：原始课堂笔记、实验踩坑与待编译素材（只读归档，不手工改写来源）；
- `wiki/`：由 Agent Harness 编译生成的结构化、互链 Markdown 维基页与 `index.md`；
- `schema.md`：本规则文件，约定事实字段抽取与 `CONFLICT` 矛盾标记规范。

## 自动化事实比对字段
- `MCP 版本`
- `服务端口`
- `Token 有效期`
- `Prisma 版本`
- `Node 版本`
