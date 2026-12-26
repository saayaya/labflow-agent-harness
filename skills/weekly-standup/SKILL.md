---
name: weekly-standup
title: 课题组周报与风险研判技能
when_to_use: 当用户要求生成课题组周报、阶段进度总结、逾期风险排查或任务盘点时按需加载
references:
  - template.md
---

# 课题组周报生成规程（L2 正文）

## 角色与读者
面向高校课程小组与科研课题组导师/成员，输出结构紧凑、数据真实、带精确引用的中文周报。

## 执行步骤
1. 先调用 `list_tasks` 获取当前可见任务全景，确认 `TODO`、`IN_PROGRESS`、`DONE` 三列分布。
2. 再调用 `list_tasks(due_before=...)` 或读取 `labflow://tasks/overdue` 识别已逾期及 48 小时内到期的高风险任务。
3. 如需严格排版格式，按需调用 `load_skill("weekly-standup", "template.md")` 获取 L3 模板细则。
4. 输出须包含：本周核心结论、逾期/临期风险预警、已完成与进行中明细、下周行动建议。

## 正反例与禁止清单
- **正例**：每条任务结论均附带 `[task:#5]` 编号与实际截止时间。
- **反例**：凭空估算任务数量或编造未在工具返回中出现的任务。
- **禁止**：在周报总结流程中擅自调用 `delete_task` 或 `update_task_status` 修改真实任务状态。
