# -*- coding: utf-8 -*-
"""
services/pharma_optimizer/work_record.py —— 文章工作记录（article work record）读写与合并

工作记录是 12 步方法论的“骨架数据结构”，与
skills/pharma_geo_optimizer/assets/article-work-record.template.json 完全对齐。
每一步产出的结构化结果都被深合并进这份记录，最终由
scripts/validate_work_record.py 校验、随 Word 文档一同落盘。
"""

from __future__ import annotations

import copy
import json
from typing import Any, Dict

from services.pharma_optimizer.context import SkillContext


def fresh_work_record(ctx: SkillContext) -> Dict[str, Any]:
    """基于模板生成一份全新的、可写的工作记录。"""
    return copy.deepcopy(ctx.work_record_template) if ctx.work_record_template else {}


def deep_merge(base: Dict[str, Any], patch: Dict[str, Any]) -> Dict[str, Any]:
    """
    递归合并：patch 覆盖 base。
      - dict  → 递归合并
      - list / 标量 → 直接整体替换（列表不做逐项合并，避免模板占位项残留）
    以 None 为值的 patch 键会被忽略，避免把模板里已填好的字段清空。
    """
    for key, value in patch.items():
        if value is None:
            continue
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            deep_merge(base[key], value)
        else:
            base[key] = value
    return base


def dumps(record: Dict[str, Any]) -> str:
    return json.dumps(record, ensure_ascii=False, indent=2)


def write_record(record: Dict[str, Any], path: str) -> None:
    with open(path, "w", encoding="utf-8") as f:
        f.write(dumps(record))
