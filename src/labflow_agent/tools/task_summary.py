"""从完整任务集一次性计算风险分组，独立于模型上下文和展示的明细条数。"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any

from labflow_agent.clients.base import BEIJING_TZ, TaskItem, normalize_iso_datetime

GROUPS = ("overdue", "due_soon", "later", "undated", "done")


def summarize_tasks(tasks: list[TaskItem], *, now: datetime | None = None) -> dict[str, Any]:
    instant = (now or datetime.now(BEIJING_TZ)).astimezone(BEIJING_TZ)
    cutoff = instant + timedelta(hours=48)
    counts = dict.fromkeys(GROUPS, 0)
    samples: dict[str, list[str]] = {group: [] for group in GROUPS}
    for task in tasks:
        due = None
        if task.due_date:
            due = datetime.fromisoformat(normalize_iso_datetime(task.due_date)).astimezone(
                BEIJING_TZ
            )
        if task.status == "DONE":
            group = "done"
        elif due is None:
            group = "undated"
        elif due < instant:
            group = "overdue"
        elif due <= cutoff:
            group = "due_soon"
        else:
            group = "later"
        counts[group] += 1
        if len(samples[group]) < 3:
            title = " ".join(task.title.split())
            title = title[:40] + "…" if len(title) > 40 else title
            when = due.strftime("%Y-%m-%d %H:%M") if due else "未设置"
            samples[group].append(
                f"[task:#{task.id}] {title}（{task.status} · {task.priority} · 截止 {when}）"
            )

    examples: dict[str, list[str]] = {group: [] for group in GROUPS}
    summary = {"as_of": instant.isoformat(), "counts": counts, "examples": examples}
    # 控制样例长度，先覆盖各组，再轮流补充。计数永远取自全量结果。
    for i in range(3):
        for group in GROUPS:
            if len(samples[group]) > i:
                examples[group].append(samples[group][i])
                if len(json.dumps(summary, ensure_ascii=False)) > 1350:
                    examples[group].pop()
    return summary
