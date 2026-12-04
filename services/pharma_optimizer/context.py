# -*- coding: utf-8 -*-
"""
services/pharma_optimizer/context.py —— 技能与规则上下文加载器

复用 evidence_card 既有的 “skills/<name>/SKILL.md” 约定，但在其之上补齐一层：
SkillLoader 只读 SKILL.md，而 pharma 技能高度依赖 references/*.md 与 assets/*，
本模块负责把 SKILL.md + references + 工作记录模板 一并读入内存，并按“步骤”
切出对应的规则文本，供每一步的 LLM 提示词注入，实现高保真执行。

所有路径都相对 skills/pharma_geo_optimizer/ 解析，不依赖当前工作目录。
"""

from __future__ import annotations

import json
import os
from functools import lru_cache
from typing import Dict

from loggers import logger

# skills/pharma_geo_optimizer 目录（.../evidence_card/skills/pharma_geo_optimizer）
_BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SKILL_ROOT = os.path.join(_BASE_DIR, "skills", "pharma_geo_optimizer")

REFERENCE_FILES = {
    "workflow": "workflow-and-gates.md",
    "evidence": "evidence-and-claim-rules.md",
    "article": "article-and-publication-patterns.md",
    "entity": "entity-citation-and-sponsorship-controls.md",
}


def _read(path: str) -> str:
    if not os.path.exists(path):
        logger.warning(f"[PharmaContext] 文件缺失: {path}")
        return ""
    with open(path, "r", encoding="utf-8") as f:
        return f.read().strip()


class SkillContext:
    """加载并缓存 pharma 技能包的全部规则文本与模板。"""

    def __init__(self, root: str = SKILL_ROOT):
        self.root = root
        self.skill_md = _read(os.path.join(root, "SKILL.md"))
        self.references: Dict[str, str] = {
            key: _read(os.path.join(root, "references", fname))
            for key, fname in REFERENCE_FILES.items()
        }
        template_path = os.path.join(root, "assets", "article-work-record.template.json")
        self.work_record_template = self._load_json(template_path)
        self.scripts_dir = os.path.join(root, "scripts")
        self.assets_dir = os.path.join(root, "assets")
        if not self.skill_md:
            logger.warning("[PharmaContext] SKILL.md 为空，方法论上下文缺失，产出质量会明显下降。")

    @staticmethod
    def _load_json(path: str) -> dict:
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[PharmaContext] 读取工作记录模板失败 {path}: {e}")
            return {}

    def refs(self, *keys: str) -> str:
        """拼接若干 reference 文本；未知 key 自动忽略。"""
        parts = []
        for key in keys:
            text = self.references.get(key, "")
            if text:
                parts.append(text)
        return "\n\n".join(parts)

    def rules_for(self, *ref_keys: str) -> str:
        """
        组装某一步的“方法论规则”系统上下文：
        始终包含 SKILL.md 主方法论，再叠加该步骤最相关的 reference。
        """
        blocks = ["# 方法论主纲 (SKILL.md)\n\n" + self.skill_md]
        detail = self.refs(*ref_keys)
        if detail:
            blocks.append("# 本步骤适用的详细规则 (references)\n\n" + detail)
        return "\n\n---\n\n".join(blocks)


@lru_cache(maxsize=1)
def get_context() -> SkillContext:
    """进程内单例，避免每篇文章重复读盘。"""
    return SkillContext()
