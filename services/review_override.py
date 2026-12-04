# -*- coding: utf-8 -*-
"""
review_override.py —— 指定「专区 + 卡片批次」的卡片，发布时直接写入固定审核专家与审核通过时间

配置见 config.REVIEW_OVERRIDES / REVIEW_DELAY_MINUTES / REVIEW_WORK_HOURS。
命中规则的卡片：evidence_info.review_user_id / review_by / review_time 按配置写入，status 按配置（1 已发布）；
没命中的卡片完全走原逻辑（专区绑定专家 → 审核中；未绑定 → 已发布），不受影响。

review_time 规则：
  1. 先取 create_time + 随机 5～10 分钟（秒数也随机）；
  2. 落在工作时段内直接用；
  3. 落在工作时段外 → 顺延到下一个工作时段开始 + 随机 5～10 分钟
     （如 20:30 创建 → 次日 09:05～09:10；11:58 创建 → 13:35～13:40）。
  周末同样按工作时段计算（每天都有工作时段）。
"""

import random
from datetime import datetime, timedelta, time as dtime
from typing import Dict, List, Optional, Tuple

RUN_ID_SEPARATOR = "__"  # 与 services.topic_direction.RUN_ID_SEPARATOR 一致：执行单元 ID = {卡片批次}__{方向code}


def card_batch_from_task_id(task_id: Optional[str]) -> str:
    """执行单元 ID（batch_demo__direction_code）→ 卡片批次（batch_demo）；非方向任务原样返回"""
    return (task_id or "").split(RUN_ID_SEPARATOR, 1)[0].strip()


def resolve_review_override(topic_id: Optional[int], card_batch_id: Optional[str]) -> Optional[Dict]:
    """
    按「专区 + 卡片批次」匹配 config.REVIEW_OVERRIDES，命中返回规则字典，否则 None。
    规则里 batch_ids 为空表示该专区下所有批次都适用。
    """
    try:
        from config import REVIEW_OVERRIDES
    except ImportError:
        return None
    if not topic_id:
        return None
    batch = (card_batch_id or "").strip()
    for rule in REVIEW_OVERRIDES or []:
        if int(rule.get("topic_id") or 0) != int(topic_id):
            continue
        batch_ids = rule.get("batch_ids") or []
        if batch_ids and batch not in batch_ids:
            continue
        if not rule.get("expert_id") or not rule.get("review_by"):
            continue
        return rule
    return None


def _parse_windows(windows: List[Tuple[str, str]]) -> List[Tuple[dtime, dtime]]:
    out = []
    for start, end in windows:
        s = datetime.strptime(start, "%H:%M").time()
        e = datetime.strptime(end, "%H:%M").time()
        if s < e:
            out.append((s, e))
    return sorted(out)


def _in_window(t: datetime, windows: List[Tuple[dtime, dtime]]) -> bool:
    return any(s <= t.time() <= e for s, e in windows)


def _next_window_start(t: datetime, windows: List[Tuple[dtime, dtime]]) -> datetime:
    """t 之后最近的一个工作时段开始时间（当天剩余时段 → 次日第一个时段）"""
    for day in range(0, 3):
        d = (t + timedelta(days=day)).date()
        for s, _e in windows:
            cand = datetime.combine(d, s)
            if cand > t:
                return cand
    raise ValueError("工作时段配置为空")


def compute_review_time(create_time: datetime, rng: Optional[random.Random] = None) -> datetime:
    """按配置计算审核通过时间，保证晚于 create_time 且落在工作时段内"""
    from config import REVIEW_DELAY_MINUTES, REVIEW_WORK_HOURS

    rng = rng or random
    lo, hi = REVIEW_DELAY_MINUTES
    windows = _parse_windows(REVIEW_WORK_HOURS)

    def _delay() -> timedelta:
        return timedelta(seconds=rng.randint(int(lo * 60), int(hi * 60)))

    t = create_time + _delay()
    if not windows or _in_window(t, windows):
        return t.replace(microsecond=0)
    t = _next_window_start(t, windows) + _delay()
    return t.replace(microsecond=0)
