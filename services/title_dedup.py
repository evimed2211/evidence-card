# -*- coding: utf-8 -*-
"""
title_dedup.py —— 卡片标题去重（不依赖向量库，仅用 MySQL evidence_card + 进程内缓存）

判定规则（按顺序）：
  1. 正在生成中的同名/近似标题（进程内 in-flight）→ 重复，防并发 worker 撞题
  2. 规范化后完全相同（去空格/标点、全角转半角、大小写统一）→ 重复
  3. 字符二元组 Dice 相似度 >= 阈值 → 重复

数据来源：evidence_card 表 status=1 的卡片，按主键增量加载到内存并建倒排索引；
命中后回表确认该卡仍是 status=1，已作废/删除的卡片从缓存剔除、不算重复。
"""
import re
import threading
import time
import unicodedata
from collections import defaultdict
from typing import Dict, Optional, Set, Tuple

from loggers import logger

_STRIP_RE = re.compile(r"[\W_]+", re.UNICODE)   # 中文、字母、数字保留，其余全部去掉
_PAGE_SIZE = 5000


def normalize_title(title: str) -> str:
    text = unicodedata.normalize("NFKC", title or "").lower()
    return _STRIP_RE.sub("", text)


def _bigrams(norm: str) -> Set[str]:
    if len(norm) < 2:
        return {norm} if norm else set()
    return {norm[i:i + 2] for i in range(len(norm) - 1)}


def _dice(a: Set[str], b: Set[str]) -> float:
    if not a or not b:
        return 0.0
    return 2.0 * len(a & b) / (len(a) + len(b))


class TitleDeduplicator:
    def __init__(self, repository, threshold: float = 0.9, only_batch_cards: bool = True,
                 refresh_seconds: float = 60.0):
        self._repo = repository
        self.threshold = threshold
        self._only_batch = only_batch_cards
        self._refresh_seconds = refresh_seconds
        self._lock = threading.RLock()
        self._last_id = 0
        self._loaded_at = 0.0
        self._titles: Dict[int, Tuple[str, Set[str]]] = {}   # card_id -> (原标题, bigrams)
        self._exact: Dict[str, int] = {}                     # 规范化标题 -> card_id
        self._index: Dict[str, Set[int]] = defaultdict(set)  # bigram -> card_ids
        self._inflight: Dict[str, Tuple[str, Set[str]]] = {} # 规范化标题 -> (原标题, bigrams)

    # ---------------- 缓存维护 ----------------
    def _add(self, card_id: int, title: str) -> None:
        norm = normalize_title(title)
        if not norm or card_id in self._titles:
            return
        grams = _bigrams(norm)
        self._titles[card_id] = (title, grams)
        self._exact.setdefault(norm, card_id)
        for g in grams:
            self._index[g].add(card_id)

    def _remove(self, card_id: int) -> None:
        item = self._titles.pop(card_id, None)
        if not item:
            return
        title, grams = item
        norm = normalize_title(title)
        if self._exact.get(norm) == card_id:
            self._exact.pop(norm, None)
        for g in grams:
            ids = self._index.get(g)
            if ids:
                ids.discard(card_id)

    def _refresh(self, force: bool = False) -> None:
        if not force and time.time() - self._loaded_at < self._refresh_seconds:
            return
        started, added = time.time(), 0
        while True:
            rows = self._repo.get_titles_after_id(self._last_id, _PAGE_SIZE, self._only_batch)
            for row in rows:
                self._add(int(row["id"]), row.get("title") or "")
                self._last_id = max(self._last_id, int(row["id"]))
            added += len(rows)
            if len(rows) < _PAGE_SIZE:
                break
        first_load = self._loaded_at == 0.0
        self._loaded_at = time.time()
        if first_load or added:
            scope = "仅系统批量生成卡片(batch_id非空)" if self._only_batch else "全表"
            logger.info(f"[标题去重] {'首次加载' if first_load else '增量加载'}标题缓存 {added} 条，"
                        f"缓存共 {len(self._titles)} 条，范围={scope}，status=1，"
                        f"last_id={self._last_id}，耗时 {time.time() - started:.2f}s")

    def _still_active(self, card_id: int) -> bool:
        try:
            row = self._repo.get_card_status(card_id)
        except Exception as e:  # noqa: BLE001 - 回表失败按「仍有效」处理，宁可少生成一张
            logger.warning(f"[标题去重] 回表确认 card_id={card_id} 失败: {e}")
            return True
        return bool(row) and row.get("status") == 1

    # ---------------- 判定 ----------------
    def _find_duplicate(self, norm: str, grams: Set[str]) -> Tuple[Optional[Tuple[str, float, int]], str, float]:
        """
        :return: (重复命中 or None, 最相似的标题, 最高相似度)
                 未命中时后两项用于日志，便于判断阈值是否合适
        """
        best_title, best_score = "", 0.0

        # 1) 进行中的标题
        for other_norm, (other_title, other_grams) in self._inflight.items():
            score = 1.0 if other_norm == norm else _dice(grams, other_grams)
            if score >= self.threshold:
                return (other_title, score, 0), other_title, score
            if score > best_score:
                best_title, best_score = other_title, score

        # 2) 完全相同
        card_id = self._exact.get(norm)
        if card_id is not None:
            if self._still_active(card_id):
                title = self._titles[card_id][0]
                return (title, 1.0, card_id), title, 1.0
            logger.info(f"[标题去重] 同名卡片 card_id={card_id} 已非 status=1，移出缓存")
            self._remove(card_id)

        # 3) 近似：倒排索引统计共享 bigram 数
        counts: Dict[int, int] = defaultdict(int)
        for g in grams:
            for cid in self._index.get(g, ()):
                counts[cid] += 1
        candidates = []
        for cid, shared in counts.items():
            other_grams = self._titles[cid][1]
            score = 2.0 * shared / (len(grams) + len(other_grams))
            if score >= self.threshold:
                candidates.append((score, cid))
            elif score > best_score:
                best_title, best_score = self._titles[cid][0], score
        for score, cid in sorted(candidates, reverse=True):
            if self._still_active(cid):
                title = self._titles[cid][0]
                return (title, score, cid), title, score
            logger.info(f"[标题去重] 近似卡片 card_id={cid} 已非 status=1，移出缓存")
            self._remove(cid)
        return None, best_title, best_score

    def try_reserve(self, title: str) -> Optional[Tuple[str, float, int]]:
        """
        判重并占位（原子操作，线程安全）。
        :return: None 表示不重复且已占位（生成结束后必须调用 release）；
                 否则返回 (相似标题, 相似度, card_id)，card_id=0 表示撞上的是正在生成中的标题。
        """
        norm = normalize_title(title)
        if not norm:
            return None
        grams = _bigrams(norm)
        with self._lock:
            try:
                self._refresh()
            except Exception as e:  # noqa: BLE001 - 刷新失败沿用旧缓存，不阻断生成
                logger.warning(f"[标题去重] 刷新缓存失败，沿用旧缓存: {e}")
            started = time.time()
            dup, best_title, best_score = self._find_duplicate(norm, grams)
            cost_ms = (time.time() - started) * 1000
            if dup:
                logger.info(f"[标题去重] ❌ 判定重复：【{title}】≈【{dup[0]}】"
                            f"相似度={dup[1]:.2f} 阈值={self.threshold} card_id={dup[2]} 耗时={cost_ms:.1f}ms")
                return dup
            self._inflight[norm] = (title, grams)
            logger.info(
                f"[标题去重] ✅ 通过：【{title}】缓存 {len(self._titles)} 条，"
                + (f"最相近【{best_title}】相似度={best_score:.2f}" if best_title else "无相近标题")
                + f"，阈值={self.threshold}，生成中 {len(self._inflight)} 个，耗时={cost_ms:.1f}ms"
            )
            return None

    def release(self, title: str, card_id: Optional[int] = None) -> None:
        """
        释放占位。card_id > 0 时立即把新卡片记入缓存，
        避免等下次刷新期间被别的 worker 撞题。
        """
        norm = normalize_title(title)
        with self._lock:
            self._inflight.pop(norm, None)
            if card_id and int(card_id) > 0:
                self._add(int(card_id), title)
                logger.info(f"[标题去重] 释放占位并记入缓存：【{title}】card_id={card_id}")
            else:
                logger.info(f"[标题去重] 释放占位（未生成卡片）：【{title}】")
