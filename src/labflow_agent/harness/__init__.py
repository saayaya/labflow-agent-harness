"""按需导出核心组件，避免初始化期间形成 Wiki 与 Harness 的循环依赖。"""

from importlib import import_module
from typing import Any

_EXPORTS = {
    "AuditLogger": "guardrails",
    "ContextBuilder": "context",
    "DemoLLMClient": "llm_client",
    "GuardrailError": "guardrails",
    "HitlApprovalService": "guardrails",
    "LLMClient": "llm_client",
    "OpenAICompatibleLLMClient": "llm_client",
    "ReActHarnessEngine": "loop",
    "RunEventBus": "loop",
    "RunManager": "manager",
    "SkillLoader": "skill_loader",
}
__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name not in _EXPORTS:
        raise AttributeError(name)
    value = getattr(import_module(f".{_EXPORTS[name]}", __name__), name)
    globals()[name] = value
    return value
