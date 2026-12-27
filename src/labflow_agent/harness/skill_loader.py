"""Skills 三层渐进式披露加载器（L1 元数据目录 -> L2 SKILL.md 正文 -> L3 references/*.md 细则）。"""

from __future__ import annotations

import math
import re
from pathlib import Path

import yaml
from pydantic import BaseModel, Field

from labflow_agent.harness.guardrails import check_no_symlink_components
from labflow_agent.harness.safe_files import read_markdown
from labflow_agent.wiki.store import SAFE_SLUG_RE, WINDOWS_RESERVED_NAMES

SAFE_REF_FILE_RE = re.compile(r"^[a-zA-Z0-9_-]{1,64}\.md$")


def estimate_tokens(text: str) -> int:
    """估算中英混合文本 Token 消耗（用于直观展示 Skills 渐进式披露节省量）。"""
    if not text:
        return 0
    return max(1, math.ceil(len(text.encode("utf-8")) / 3))


class SkillCatalogItem(BaseModel):
    name: str
    title: str
    when_to_use: str
    references: list[str] = Field(default_factory=list)
    source_bytes: int = Field(exclude=True)
    l1_tokens: int
    l2_tokens: int
    total_tokens: int


class SkillLoadResult(BaseModel):
    name: str
    level: str
    reference_file: str | None = None
    content: str
    tokens: int
    available_references: list[str] = Field(default_factory=list)


def _parse_frontmatter(raw_md: str) -> tuple[dict[str, object], str]:
    if not raw_md.startswith("---"):
        return {}, raw_md
    parts = raw_md.split("---", 2)
    if len(parts) < 3:
        return {}, raw_md
    loaded = yaml.safe_load(parts[1])
    meta = loaded if isinstance(loaded, dict) else {}
    return meta, parts[2].strip()


class SkillLoader:
    """严格防路径穿越与 Windows 保留名绕过的 Skills 加载器。"""

    def __init__(self, skills_dir: Path) -> None:
        self._skills_dir_raw = skills_dir
        self._skills_dir = skills_dir.absolute()

    def _validate_skill_name(self, name: str) -> str:
        cleaned = name.strip().lower()
        if not SAFE_SLUG_RE.match(cleaned) or cleaned in WINDOWS_RESERVED_NAMES:
            raise ValueError(f"非法技能名: {name}")
        return cleaned

    def _safe_resolve_file(self, base: Path, relative: Path) -> Path:
        raw_target = base / relative
        check_no_symlink_components(raw_target, self._skills_dir_raw)
        target = raw_target.resolve()
        if not target.is_relative_to(self._skills_dir):
            raise ValueError("检测到非法技能路径穿越")
        if not target.is_file():
            raise FileNotFoundError(f"目标技能文件不存在或不允许访问: {relative}")
        return target

    def list_l1_catalog(self) -> list[SkillCatalogItem]:
        """L1 层：仅读取每个技能的 YAML frontmatter，实现最低 Token 常驻目录。"""
        try:
            check_no_symlink_components(self._skills_dir_raw, self._skills_dir_raw)
        except ValueError:
            return []
        if not self._skills_dir_raw.is_dir():
            return []
        items: list[SkillCatalogItem] = []
        for entry in sorted(self._skills_dir_raw.iterdir()):
            try:
                check_no_symlink_components(entry, self._skills_dir_raw)
            except ValueError:
                continue
            if not entry.is_dir():
                continue
            skill_name = entry.name.lower()
            if not SAFE_SLUG_RE.match(skill_name) or skill_name in WINDOWS_RESERVED_NAMES:
                continue
            skill_md = entry / "SKILL.md"
            try:
                check_no_symlink_components(skill_md, self._skills_dir_raw)
            except ValueError:
                continue
            if not skill_md.is_file() or not skill_md.resolve().is_relative_to(self._skills_dir):
                continue

            raw_text = read_markdown(skill_md, self._skills_dir_raw, metadata_only=True)
            meta, _body = _parse_frontmatter(raw_text)
            title = str(meta.get("title") or skill_name)
            when_to_use = str(meta.get("when_to_use") or "")
            raw_refs = meta.get("references")
            refs: list[str] = []
            l2_bytes = skill_md.lstat().st_size
            full_bytes = l2_bytes
            if isinstance(raw_refs, list):
                for r in raw_refs:
                    r_name = str(r).strip()
                    if (
                        SAFE_REF_FILE_RE.match(r_name)
                        and Path(r_name).stem.lower() not in WINDOWS_RESERVED_NAMES
                    ):
                        ref_path = entry / "references" / r_name
                        try:
                            check_no_symlink_components(ref_path, self._skills_dir_raw)
                        except ValueError:
                            continue
                        if ref_path.is_file() and ref_path.resolve().is_relative_to(
                            self._skills_dir
                        ):
                            refs.append(r_name)
                            full_bytes += 1 + ref_path.lstat().st_size

            refs_hint = f" [L3 细则: {', '.join(refs)}]" if refs else ""
            l1_line = f"- {skill_name}（{title}）：{when_to_use}{refs_hint}"
            l1_tokens = estimate_tokens(l1_line)
            l2_tokens = math.ceil(l2_bytes / 3)
            items.append(
                SkillCatalogItem(
                    name=skill_name,
                    title=title,
                    when_to_use=when_to_use,
                    references=refs,
                    l1_tokens=l1_tokens,
                    l2_tokens=l2_tokens,
                    total_tokens=math.ceil(full_bytes / 3),
                    source_bytes=full_bytes,
                )
            )
        return items

    def load_skill(
        self,
        skill_name: str,
        reference_file: str | None = None,
    ) -> SkillLoadResult:
        """按需加载 L2（SKILL.md）或 L3（references/<file>.md）。"""
        safe_name = self._validate_skill_name(skill_name)
        raw_skill_dir = self._skills_dir_raw / safe_name
        check_no_symlink_components(raw_skill_dir, self._skills_dir_raw)
        skill_dir = raw_skill_dir.resolve()
        if not skill_dir.is_relative_to(self._skills_dir) or not skill_dir.is_dir():
            raise FileNotFoundError(f"技能不存在: {safe_name}")

        skill_md_path = self._safe_resolve_file(raw_skill_dir, Path("SKILL.md"))
        raw_md = read_markdown(skill_md_path, self._skills_dir_raw)
        meta, _ = _parse_frontmatter(raw_md)
        raw_refs = meta.get("references")
        available_refs = (
            [
                str(r).strip()
                for r in raw_refs
                if SAFE_REF_FILE_RE.match(str(r).strip())
                and Path(str(r).strip()).stem.lower() not in WINDOWS_RESERVED_NAMES
            ]
            if isinstance(raw_refs, list)
            else []
        )

        if reference_file is None or not reference_file.strip():
            return SkillLoadResult(
                name=safe_name,
                level="L2",
                content=raw_md,
                tokens=estimate_tokens(raw_md),
                available_references=available_refs,
            )

        clean_ref = reference_file.strip()
        if (
            not SAFE_REF_FILE_RE.match(clean_ref)
            or Path(clean_ref).stem.lower() in WINDOWS_RESERVED_NAMES
        ):
            raise ValueError(
                "reference_file 仅允许安全纯文件名（如 template.md），严禁路径分隔符或系统保留名"
            )
        ref_path = self._safe_resolve_file(raw_skill_dir / "references", Path(clean_ref))
        if clean_ref not in available_refs:
            raise ValueError("该文件未在技能的 L3 目录中声明")
        ref_text = read_markdown(ref_path, self._skills_dir_raw)
        return SkillLoadResult(
            name=safe_name,
            level="L3",
            reference_file=clean_ref,
            content=ref_text,
            tokens=estimate_tokens(ref_text),
            available_references=available_refs,
        )

    def format_l1_prompt_block(self) -> tuple[str, int, int]:
        """返回 (<available_skills> 文本, L1 总 token, 若全量注入所需 token)。"""
        catalog = self.list_l1_catalog()
        lines = ["<available_skills>"]
        for item in catalog:
            refs_hint = f" [L3 细则: {', '.join(item.references)}]" if item.references else ""
            lines.append(f"- {item.name}（{item.title}）：{item.when_to_use}{refs_hint}")
        lines.append("</available_skills>")
        block = "\n".join(lines)
        # 基线是相同标签内按目录顺序以换行拼接所有 L2/L3 原文。
        # 用实际文件字节数，不在 L1 阶段载入完整正文或调用模型分词器。
        full_bytes = (
            len(lines[0]) + len(lines[-1]) + 1 + sum(1 + item.source_bytes for item in catalog)
        )
        return block, estimate_tokens(block), math.ceil(full_bytes / 3)
