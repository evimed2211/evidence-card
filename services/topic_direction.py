# -*- coding: utf-8 -*-
"""
topic_direction.py —— 定向选题方向（TOPIC_DIRECTIONS）的解析与校验工具

一个 task_id（卡片批次）下可以跑多个方向，每个方向在内部是独立的执行单元：
    执行单元 ID = f"{task_id}__{code}"
Mongo 任务 / 素材 / 证据落点 / 链路日志都按执行单元 ID 隔离，
卡片入库时 evidence_card.batch_id 仍写 task_id（card_batch_id）。
"""

import re
from typing import Dict, List, Optional, Tuple

from config import TOPIC_DIRECTIONS
from loggers import logger

RUN_ID_SEPARATOR = "__"
_CODE_PATTERN = re.compile(r"^[A-Za-z0-9_]+$")


def _norm(text: Optional[str]) -> str:
    """方向名比对用：去空白、统一全角空格"""
    return re.sub(r"\s+", "", (text or "").replace("　", " ")).strip()


def _validate_config() -> None:
    """启动时校验一次配置，配错直接打日志，避免跑到一半才发现 code 冲突"""
    seen_codes = set()
    for name, cfg in TOPIC_DIRECTIONS.items():
        code = (cfg or {}).get("code", "")
        if not code or not _CODE_PATTERN.match(code):
            logger.error(f"[TopicDirection] 方向「{name}」的 code 非法（只能是字母数字下划线）: {code!r}")
        elif code in seen_codes:
            logger.error(f"[TopicDirection] 方向 code 重复: {code}")
        seen_codes.add(code)
        for key in ("definition", "evidence_focus"):
            if not (cfg or {}).get(key):
                logger.error(f"[TopicDirection] 方向「{name}」缺少必填字段 {key}")


_validate_config()


def list_direction_names() -> List[str]:
    return list(TOPIC_DIRECTIONS.keys())


def resolve_topic_direction(direction: Optional[str]) -> Optional[Tuple[str, Dict]]:
    """
    按方向名或别名匹配配置。
    先找 config.TOPIC_DIRECTIONS 的预设方向；找不到再找「GEO 内容生成」插件在对话里定的临时方向
    （MongoDB custom_topic_directions，见 geo_plugin/direction_store.py）。临时方向的字段和预设方向一样。
    :return: (标准方向名, 配置字典)；匹配不到返回 None
    """
    target = _norm(direction)
    if not target:
        return None
    for name, cfg in TOPIC_DIRECTIONS.items():
        if _norm(name) == target:
            return name, cfg
        if any(_norm(a) == target for a in (cfg.get("aliases") or [])):
            return name, cfg
    custom = find_custom_direction(direction)
    if custom:
        return custom["name"], custom["config"]
    return None


def find_custom_direction(direction: Optional[str] = None, code: Optional[str] = None) -> Optional[Dict]:
    """
    按名称/别名或 code 找临时方向。读不到（Mongo 不可用等）时返回 None，不影响预设方向。
    :return: {"name", "config", "version", ...} 或 None
    """
    try:
        from geo_plugin.direction_store import get_store
        store = get_store()
        return store.find_by_code(code) if code else store.find(direction or "")
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[TopicDirection] 读取临时方向失败（按未配置处理）: {e}")
        return None


def build_direction_run_id(card_batch_id: str, code: str) -> str:
    """执行单元 ID：{卡片批次}__{方向code}"""
    return f"{card_batch_id}{RUN_ID_SEPARATOR}{code}"


def get_search_terms(direction_name: str, cfg: Dict) -> List[str]:
    """检索词：配置的 search_terms，去空去重；没配就退化为方向名本身"""
    terms: List[str] = []
    for t in (cfg.get("search_terms") or []):
        t = (t or "").strip()
        if t and t not in terms:
            terms.append(t)
    return terms or [direction_name]


def get_target_cards(cfg: Dict, override: Optional[int] = None,
                     max_cards: Optional[int] = None) -> int:
    if override is not None and override >= 0:
        target = int(override)
    else:
        try:
            target = max(0, int(cfg.get("target_cards", 0)))
        except (TypeError, ValueError):
            target = 0
    if max_cards is not None:
        target = min(target, max_cards)
    return target
