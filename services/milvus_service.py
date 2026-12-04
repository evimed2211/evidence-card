# -*- coding: utf-8 -*-
"""
services/milvus_service.py —— 统一向量检索与专区匹配服务

整合原：
  1. services/matcher.py（专区语义向量匹配）
  2. agents/reference_agent.py（Milvus 优质案例 Few-Shot 检索与 Prompt 格式化）
"""

import json
import os
import re
import threading
import time

import numpy as np
from filelock import FileLock
from typing import List, Optional, Tuple, Dict, Any
from sklearn.metrics.pairwise import cosine_similarity
from pymilvus import MilvusClient

from config import (
    MILVUS_MAIN_URI, MILVUS_MAIN_TOKEN, MILVUS_EVIDENCE_CARD,
    TOPIC_MATCH_CENTERING, TOPIC_MATCH_THRESHOLD, TOPIC_MATCH_MIN_MARGIN,
    TOPIC_MATCH_MIN_ENTITY_HITS, TOPIC_MATCH_RERANK_TOPK, TOPIC_ENTITY_FILE,
    TOPIC_MATCH_REQUIRE_TITLE_ENTITY,
)
from utils import vector_4b
from loggers import logger
from services.dao import TopicRepository

DEFAULT_SIMILARITY_THRESHOLD = TOPIC_MATCH_THRESHOLD

# Milvus 连接失败后的重试冷却时间（秒）。
# 不设冷却的话，服务不可用期间每次调用都要卡满一个 grpc 连接超时，接口会被拖死。
MILVUS_RETRY_COOLDOWN = 60

# 专区标题向量的磁盘缓存：避免每次启动都为全部专区重新调 embedding
TOPIC_VECTOR_CACHE_FILE = ".claude/topic_vectors.json"
TOPIC_VECTOR_CACHE_LOCK = ".claude/topic_vectors.json.lock"
# 进程内缓存有效期（秒）：到期后只重查一次 id+title 对比增删改，
# 标题没变不会触发任何 embedding 调用
TOPIC_CACHE_TTL = 600

# 全角转半角的转换表：卡片正文里「ＧＬＰ－１」要能匹配上「GLP-1」
_FULLWIDTH_MAP = {c: c - 0xFEE0 for c in range(0xFF01, 0xFF5F)}
_FULLWIDTH_MAP[0x3000] = 0x20        # 全角空格


def _is_empty_vec(v) -> bool:
    """
    判断向量是否为空，同时兼容 list 与 numpy 数组。

    不能直接写 `if not v`：numpy 数组走到 __bool__ 会抛
    ValueError: The truth value of an array with more than one element is ambiguous。
    调用方既可能传 list（线上生成时来自 vector_4b），也可能传 ndarray
    （重刷脚本为了省内存缓存的是 float32 数组），所以这里统一处理。
    """
    if v is None:
        return True
    try:
        return len(v) == 0
    except TypeError:
        return not bool(v)


def _norm_text(s: str) -> str:
    """实体匹配前的文本归一化：全角转半角、去空白、统一小写"""
    if not s:
        return ""
    return re.sub(r"\s+", "", str(s).translate(_FULLWIDTH_MAP)).lower()


def _l2_normalize(mat: np.ndarray) -> np.ndarray:
    """按最后一维做 L2 归一化，零向量兜住不除零"""
    norm = np.linalg.norm(mat, axis=-1, keepdims=True)
    norm[norm == 0] = 1e-12
    return mat / norm


def _hit_get(hit, key, default=None):
    """兼容 MilvusClient 的 dict 命中与 ORM Hit 对象（属性式）两种返回形态"""
    if isinstance(hit, dict):
        return hit.get(key, default)
    return getattr(hit, key, default)


class MilvusService:
    """统一向量服务：专区语义匹配 + Few-Shot 优质案例检索"""

    def __init__(self, milvus_client: Optional[MilvusClient] = None,
                 similarity_threshold: float = DEFAULT_SIMILARITY_THRESHOLD):
        """
        构造函数不做任何网络 IO。

        原来这里直接 new MilvusClient() 并加载专区数据，而模块末尾又有一个
        全局单例 milvus_service = MilvusService()，等于「import 这个模块就要连
        Zilliz + 查 MySQL + 调 embedding 服务」。任何一环不通，整个 FastAPI
        服务都起不来（import 阶段就抛异常），向量库抖一下就全站挂掉。
        改成惰性初始化：连接和专区数据都推迟到真正用到时再建。
        """
        self._client = milvus_client
        self._client_last_fail_at = 0.0
        self.similarity_threshold = similarity_threshold

        # 专区匹配内存缓存（只用标题，不用 describe）
        self.topic_ids = []
        self.topic_titles = []
        self.title_embeddings = np.array([])        # 原始向量，与磁盘缓存一一对应
        # 打分矩阵：中心化 + 归一化之后的专区向量。匹配时直接点积，
        # 比 sklearn.cosine_similarity 快 1~2 个数量级（1w 专区实测 0.87ms vs 56.8ms）
        self._score_matrix = np.array([])
        self._topic_mean = None                     # 中心化用的均值向量（由全部专区算出）
        # 每个专区的实体词表，与 topic_ids 同序：
        #   [ [ (实体名, [归一化后的所有写法]) , ... ] , ... ]
        self.topic_entities: List[List[Tuple[str, List[str]]]] = []
        self._entity_warned = False
        self._topic_loaded = False
        self._topic_expire_at = 0.0

        # 用可重入锁：_ensure_topic_data 持锁期间若有代码路径再访问 client 属性，
        # 普通 Lock 会直接死锁
        self._lock = threading.RLock()

    @property
    def client(self) -> Optional[MilvusClient]:
        """惰性建立 Milvus 连接；失败返回 None 并在冷却期内不重试。"""
        if self._client is not None:
            return self._client

        if time.time() - self._client_last_fail_at < MILVUS_RETRY_COOLDOWN:
            return None

        with self._lock:
            if self._client is not None:
                return self._client
            try:
                self._client = MilvusClient(uri=MILVUS_MAIN_URI, token=MILVUS_MAIN_TOKEN)
                logger.info("[MilvusService] Milvus 连接建立成功")
            except Exception as e:
                self._client_last_fail_at = time.time()
                logger.error(
                    f"[MilvusService] Milvus 连接失败，向量检索能力暂不可用"
                    f"（{MILVUS_RETRY_COOLDOWN}s 内不再重试）: {e}"
                )
                return None
        return self._client

    # ==========================================
    # 一、专区向量匹配（原 matcher.py）
    # ==========================================
    # ---- 专区标题向量的磁盘缓存 ----
    # embedding 接口是单条调用（vector_4b 一次只能传一段文本），200 个专区就是
    # 200 次串行 HTTP。所以向量必须落盘缓存，并按「专区标题是否变化」做增量更新：
    #   · 首次：N 次 embedding，写入缓存文件
    #   · 之后每次启动：0 次 embedding，直接读缓存
    #   · 新增/改名 1 个专区：只为它算 1 次
    # 每次匹配前只做一次很轻的 SQL（拉 id+title）来发现增删改。
    def _ensure_topic_data(self):
        """
        保证专区向量可用。

        进程内缓存 TTL 到期后重新对一次库（只查 id+title，几毫秒），
        标题没变就直接复用向量，不会重复调 embedding。
        """
        now = time.time()
        if self._topic_loaded and now < self._topic_expire_at:
            return
        with self._lock:
            if self._topic_loaded and time.time() < self._topic_expire_at:
                return
            self._load_topic_data()
            self._topic_loaded = len(self.title_embeddings) > 0
            self._topic_expire_at = time.time() + TOPIC_CACHE_TTL

    def _reset_topic_cache(self):
        self.topic_ids, self.topic_titles = [], []
        self.title_embeddings = np.array([])
        self._score_matrix = np.array([])
        self._topic_mean = None
        self.topic_entities = []

    # ---- 实体门限 ----
    # 纯向量挡不住「一个共同实体都没有、分数却 0.6」的误判，例如
    #   「恢复期血浆治疗新冠疗效评估」 -> 「维持性血液透析患者的抗菌药物剂量调整」(0.6233)
    # 实体门限要求：专区标题里的核心医学实体，卡片至少命中 N 个，否则一律落兜底。
    # 词表由 test_build_topic_entities.py 生成到 .claude/topic_entities.json，可人工编辑。
    def _load_topic_entities(self):
        """按 topic_ids 的顺序装载实体词表；文件缺失则该门限自动关闭"""
        self.topic_entities = [[] for _ in self.topic_ids]
        if TOPIC_MATCH_MIN_ENTITY_HITS <= 0:
            return
        try:
            if not os.path.exists(TOPIC_ENTITY_FILE):
                if not self._entity_warned:
                    logger.warning(
                        f"[MilvusService] 未找到实体词表 {TOPIC_ENTITY_FILE}，实体门限已跳过。"
                        f"生成方式: python3 test_build_topic_entities.py"
                    )
                    self._entity_warned = True
                return
            with open(TOPIC_ENTITY_FILE, "r", encoding="utf-8") as f:
                data = json.load(f) or {}
        except Exception as e:
            logger.warning(f"[MilvusService] 实体词表读取失败，实体门限跳过: {e}")
            return

        table = data.get("topics", {}) if isinstance(data, dict) else {}
        covered = 0
        for i, tid in enumerate(self.topic_ids):
            item = table.get(str(tid))
            if not isinstance(item, dict):
                continue
            ents = []
            for e in item.get("entities") or []:
                name = (e.get("name") or "").strip()
                if not name:
                    continue
                # 实体名本身也算一种写法；去重后全部归一化，匹配时直接 in 判断
                forms = {_norm_text(x) for x in [name] + list(e.get("aliases") or [])}
                forms = [x for x in forms if len(x) >= 2]
                if forms:
                    ents.append((name, forms))
            if ents:
                self.topic_entities[i] = ents
                covered += 1

        logger.info(
            f"[MilvusService] 实体词表就绪：{covered}/{len(self.topic_ids)} 个专区有实体，"
            f"最少命中数={TOPIC_MATCH_MIN_ENTITY_HITS}"
            + ("" if covered == len(self.topic_ids)
               else "（没有实体的专区不受该门限限制）")
        )

    def count_entity_hits(self, idx: int, norm_text: str):
        """
        返回 (命中数, 命中的实体名列表)。
        专区没配实体时返回 (-1, [])，表示「该专区不参与实体门限」。
        """
        if idx >= len(self.topic_entities):
            return -1, []
        ents = self.topic_entities[idx]
        if not ents:
            return -1, []
        hit_names = [name for name, forms in ents
                     if any(f in norm_text for f in forms)]
        return len(hit_names), hit_names

    def _build_score_matrix(self):
        """
        由原始专区向量构建打分矩阵。

        中心化（mean centering）：减掉全部专区向量的均值，再 L2 归一化。
        均值代表「所有中文医学标题共有的方向」，减掉它之后剩下的才是区分主题的
        成分。磁盘缓存里存的仍是原始向量，所以这一步不需要重新调 embedding，
        新增专区时均值会自动跟着变。
        """
        if len(self.title_embeddings) == 0:
            self._score_matrix = np.array([])
            self._topic_mean = None
            return

        raw = np.asarray(self.title_embeddings, dtype=np.float32)
        if TOPIC_MATCH_CENTERING:
            self._topic_mean = raw.mean(axis=0)
            self._score_matrix = _l2_normalize(raw - self._topic_mean)
        else:
            self._topic_mean = None
            self._score_matrix = _l2_normalize(raw)

    def _project_query(self, title_vec) -> Optional[np.ndarray]:
        """把卡片标题向量投到与专区同一个尺度上（同样的均值、同样归一化）"""
        q = np.asarray(title_vec, dtype=np.float32).reshape(-1)
        if q.size == 0 or self._score_matrix.size == 0:
            return None
        if q.size != self._score_matrix.shape[1]:
            logger.error(
                f"[MilvusService] 卡片向量维度 {q.size} 与专区向量 "
                f"{self._score_matrix.shape[1]} 不一致，放弃匹配"
            )
            return None
        if self._topic_mean is not None:
            q = q - self._topic_mean
        return _l2_normalize(q)

    def refresh_topics(self):
        """新建/改名专区后可手工调用，立刻失效缓存，下次匹配时重新对库。"""
        with self._lock:
            self._topic_loaded = False
            self._topic_expire_at = 0.0
        logger.info("[MilvusService] 专区向量缓存已标记失效，下次匹配时刷新")

    @staticmethod
    def _read_vector_cache() -> Dict[str, Any]:
        try:
            if os.path.exists(TOPIC_VECTOR_CACHE_FILE):
                with open(TOPIC_VECTOR_CACHE_FILE, "r", encoding="utf-8") as f:
                    return json.load(f) or {}
        except Exception as e:
            logger.warning(f"[MilvusService] 读取专区向量缓存失败，将全量重算: {e}")
        return {}

    @staticmethod
    def _write_vector_cache(payload: Dict[str, Any]) -> None:
        try:
            os.makedirs(os.path.dirname(TOPIC_VECTOR_CACHE_FILE), exist_ok=True)
            with FileLock(TOPIC_VECTOR_CACHE_LOCK, timeout=10):
                with open(TOPIC_VECTOR_CACHE_FILE, "w", encoding="utf-8") as f:
                    json.dump(payload, f, ensure_ascii=False)
        except Exception as e:
            logger.warning(f"[MilvusService] 写入专区向量缓存失败（不影响本次匹配）: {e}")

    def _load_topic_data(self):
        """
        从数据库加载专区列表，并用磁盘缓存增量补齐标题向量。

        只用专区标题做向量，describe 不参与（描述是长文本，会稀释标题里的核心词）。
        """
        try:
            topic_results = TopicRepository.get_topics_for_match()
            if not topic_results:
                logger.warning("[MilvusService] 没有查到可匹配的专区，自动匹配将全部落到兜底专区")
                self._reset_topic_cache()
                return

            cached = self._read_vector_cache()
            cached_topics = cached.get("topics", {}) if isinstance(cached, dict) else {}

            ids, titles, vectors = [], [], []
            reused, recomputed, failed = 0, 0, []
            new_cache: Dict[str, Any] = {}

            for row in topic_results:
                tid = str(row["id"])
                title = (row.get("title") or "").strip()
                if not title:
                    continue

                hit = cached_topics.get(tid)
                # 标题没变才算命中：改了名就得重算，否则匹配还按老名字走
                if isinstance(hit, dict) and hit.get("title") == title and hit.get("vec"):
                    vec = hit["vec"]
                    reused += 1
                else:
                    vec = vector_4b(title)
                    recomputed += 1
                    if not vec:
                        failed.append(title)
                        continue

                ids.append(row["id"])
                titles.append(title)
                vectors.append(vec)
                new_cache[tid] = {"title": title, "vec": vec}

            if not vectors:
                logger.error("[MilvusService] 专区向量全部获取失败，自动匹配不可用")
                self._reset_topic_cache()
                return

            # 维度不一致会让 cosine_similarity 直接抛错，这里先兜住
            dims = {len(v) for v in vectors}
            if len(dims) > 1:
                logger.error(f"[MilvusService] 专区向量维度不一致 {dims}，丢弃缓存并全量重算")
                try:
                    os.remove(TOPIC_VECTOR_CACHE_FILE)
                except Exception:
                    pass
                self._reset_topic_cache()
                return

            self.topic_ids = ids
            self.topic_titles = titles
            self.title_embeddings = np.array(vectors, dtype=np.float32)
            # 中心化 + 归一化，得到真正用于打分的矩阵
            self._build_score_matrix()
            self._load_topic_entities()

            # 有变化才落盘，避免每次都写文件。
            # 注意：落盘的是**原始**向量，中心化只在内存里做，
            # 这样新增专区时不必重算任何已有向量。
            if recomputed or len(new_cache) != len(cached_topics):
                self._write_vector_cache({"dim": dims.pop(), "topics": new_cache})

            msg = (f"[MilvusService] 专区匹配器就绪：共 {len(ids)} 个专区"
                   f"（缓存命中 {reused}，新算 {recomputed}）"
                   f"，中心化={'开' if TOPIC_MATCH_CENTERING else '关'}"
                   f"，阈值={TOPIC_MATCH_THRESHOLD}，最小分差={TOPIC_MATCH_MIN_MARGIN}")
            if failed:
                msg += f"，{len(failed)} 个取向量失败已跳过: {failed[:3]}"
            logger.info(msg)

        except Exception as e:
            logger.error(f"[MilvusService] 加载专区数据失败: {e}")
            self._reset_topic_cache()

    def score_topics(self, title_vec, allowed_topic_ids: Optional[List[int]] = None):
        """
        只算分不做判定，返回 (ids, titles, scores)。
        调参脚本、重刷脚本可以直接用它，不用复制一份打分逻辑。
        """
        self._ensure_topic_data()
        if not self.topic_titles or self._score_matrix.size == 0:
            return [], [], np.array([])

        q = self._project_query(title_vec)
        if q is None:
            return [], [], np.array([])

        if allowed_topic_ids is not None:
            idxs = [i for i, tid in enumerate(self.topic_ids) if tid in allowed_topic_ids]
            if not idxs:
                logger.warning(f"[MilvusService] 指定专区 IDs {allowed_topic_ids} 不在已加载的缓存库中")
                return [], [], np.array([])
            # 注意：均值始终用「全部专区」算出来的，不随子集变化，
            # 否则同一张卡片在不同候选集下分数不可比
            mat = self._score_matrix[idxs]
            ids = [self.topic_ids[i] for i in idxs]
            titles = [self.topic_titles[i] for i in idxs]
        else:
            mat = self._score_matrix
            ids = self.topic_ids
            titles = self.topic_titles

        # 两边都已归一化，点积就是余弦；比 sklearn 快 1~2 个数量级
        return ids, titles, mat @ q

    def rank_topics(self, title_vec, card_title: str, card_text: str = "",
                    threshold: Optional[float] = None,
                    min_margin: Optional[float] = None,
                    min_entity_hits: Optional[int] = None,
                    allowed_topic_ids: Optional[List[int]] = None,
                    require_title: Optional[bool] = None) -> Dict[str, Any]:
        """
        完整的匹配判定，返回一个结构体，便于脚本复用同一套逻辑做统计。

        三道门限，全过才落专区：
          1) 实体门限  专区标题的核心医学实体，卡片至少命中 min_entity_hits 个
          2) 绝对分    Top1 >= threshold
          3) 相对分差  Top1 - Top2 >= min_margin
        实体门限放在最前面，因为它是「硬约束」：一个共同实体都没有，
        余弦分数再高也只是噪声（实测「新冠血浆」判给「血液透析抗菌药物」0.6233）。

        实现上先按向量取 Top-K 候选再做实体判定，所以专区涨到 1w 个也只检查 K 次，
        不会因为实体匹配把复杂度拉成 O(专区数)。
        """
        threshold = TOPIC_MATCH_THRESHOLD if threshold is None else threshold
        min_margin = TOPIC_MATCH_MIN_MARGIN if min_margin is None else min_margin
        min_entity_hits = (TOPIC_MATCH_MIN_ENTITY_HITS if min_entity_hits is None
                           else min_entity_hits)
        require_title = (TOPIC_MATCH_REQUIRE_TITLE_ENTITY if require_title is None
                         else require_title)

        out = {"topic_id": None, "topic_name": None, "score": 0.0, "margin": 0.0,
               "entity_hits": 0, "title_hits": 0, "hit_entities": [],
               "top3": "", "reason": ""}

        if _is_empty_vec(title_vec):
            out["reason"] = "无标题向量"
            return out

        sub_ids, sub_titles, sims = self.score_topics(title_vec, allowed_topic_ids)
        if len(sub_ids) == 0:
            out["reason"] = "无可匹配专区"
            return out

        order = np.argsort(sims)[::-1]
        top_n = min(3, len(sub_ids))
        out["top3"] = " | ".join(f"{sub_titles[i]}({sims[i]:.4f})" for i in order[:top_n])

        # ---- 门限 1：实体 ----
        # 标题命中和正文命中必须分开算。
        # 「减重干预如何改善多囊卵巢综合征症状与激素」这张卡，正文里必然提到
        # 「胰岛素抵抗/糖尿病风险」，于是「2型糖尿病」被命中，卡片就被判给了
        # 「肠道菌群失调与2型糖尿病的靶向干预」—— 但这张卡讲的根本不是糖尿病。
        # 正文里顺带提一句 ≠ 这张卡的主题是它。所以：
        #   · 标题命中 = 强信号，说明卡片主体就是这个实体
        #   · 正文命中 = 弱信号，只能作为补充
        # require_title 打开时，必须有标题命中才允许落专区。
        norm_title = _norm_text(card_title)
        norm_all = _norm_text(f"{card_title} {card_text or ''}")

        # 子集匹配时 score_topics 返回的下标是子集内的，要映射回全局下标才能取实体表
        if allowed_topic_ids is not None:
            gidx = {i: self.topic_ids.index(tid) for i, tid in enumerate(sub_ids)}
        else:
            gidx = None

        topk = max(1, TOPIC_MATCH_RERANK_TOPK)
        survivors = []      # [(下标, 向量分, 总命中, 命中实体名, 标题命中数)]
        blocked_by_title = 0
        for i in order[:topk]:
            i = int(i)
            g = gidx[i] if gidx else i
            t_hits, _ = self.count_entity_hits(g, norm_title)
            a_hits, a_names = self.count_entity_hits(g, norm_all)

            if a_hits < 0:
                # 该专区没配实体，无法判定，放行但命中数记 0
                survivors.append((i, float(sims[i]), 0, [], 0))
                continue
            if a_hits < min_entity_hits:
                continue
            if require_title and t_hits < 1:
                blocked_by_title += 1
                continue
            survivors.append((i, float(sims[i]), a_hits, a_names, max(t_hits, 0)))

        if not survivors:
            best = int(order[0])
            out["score"] = float(sims[best])
            if blocked_by_title:
                out["reason"] = (f"实体门限未过：有 {blocked_by_title} 个专区只在正文里被提到、"
                                 f"标题无共同实体（顺带提及不算主题）")
            else:
                out["reason"] = (f"实体门限未过：Top{topk} 候选中没有专区被命中 "
                                 f">= {min_entity_hits} 个核心实体")
            logger.info(
                f"[MilvusService] 实体门限拦截: 【{card_title}】 "
                f"最高分 {sims[best]:.4f}（{sub_titles[best]}）—— {out['reason']}，落兜底"
            )
            return out

        # 排序键：标题命中数优先，其次才是向量分。
        # 向量分在 0.2 附近挤成一团、区分度有限，而「标题里点名了几个该专区的实体」
        # 是强得多的信号，理应压过零点几的分数差。
        survivors.sort(key=lambda x: (-x[4], -x[1]))

        best_i, best_score, best_hits, best_names, best_title_hits = survivors[0]
        second = survivors[1][1] if len(survivors) > 1 else -1.0
        margin = best_score - second if len(survivors) > 1 else 1.0

        out.update(score=best_score, margin=margin, entity_hits=best_hits,
                   title_hits=best_title_hits, hit_entities=best_names)

        logger.info(
            f"[MilvusService] 专区匹配 【{card_title}】 候选 {len(sub_ids)} 个，"
            f"Top{top_n}: {out['top3']}；过实体门限 {len(survivors)} 个"
            f"（标题无实体被拦 {blocked_by_title} 个），"
            f"首选【{sub_titles[best_i]}】分 {best_score:.4f} 分差 {margin:.4f} "
            f"标题命中 {best_title_hits} 总命中 {best_hits} {best_names or '—'}"
        )

        # ---- 门限 2：绝对分 ----
        if best_score < threshold:
            out["reason"] = f"最高分 {best_score:.4f} < 阈值 {threshold}"
            logger.info(f"[MilvusService] 未达阈值: 【{card_title}】 {out['reason']}，落兜底")
            return out

        # ---- 门限 3：分差 ----
        if min_margin > 0 and margin < min_margin:
            out["reason"] = f"分差 {margin:.4f} < {min_margin}，Top1/Top2 难分辨"
            logger.info(f"[MilvusService] 分差不足: 【{card_title}】 {out['reason']}，落兜底")
            return out

        out["topic_id"] = sub_ids[best_i]
        out["topic_name"] = sub_titles[best_i]
        out["reason"] = "通过"
        logger.info(
            f"[MilvusService] 专区匹配成功: 【{card_title}】 -> 【{out['topic_name']}】 "
            f"(ID={out['topic_id']}, 分 {best_score:.4f}>={threshold}, "
            f"分差 {margin:.4f}>={min_margin}, 标题命中 {best_title_hits} 个, "
            f"总命中 {best_hits} 个: {best_names})"
        )
        return out

    def match_topic(self, title_vec: list, card_title: str,
                    threshold: Optional[float] = None,
                    allowed_topic_ids: Optional[List[int]] = None,
                    min_margin: Optional[float] = None,
                    card_text: str = "",
                    min_entity_hits: Optional[int] = None,
                    require_title: Optional[bool] = None) -> Tuple[Optional[int], Optional[str]]:
        """
        根据标题向量匹配最相似的专区，返回 (topic_id, topic_name)。
        未通过任一门限返回 (None, None)，由上层走兜底专区。
        判定细节见 rank_topics。
        """
        r = self.rank_topics(title_vec, card_title, card_text=card_text,
                             threshold=threshold, min_margin=min_margin,
                             min_entity_hits=min_entity_hits,
                             allowed_topic_ids=allowed_topic_ids,
                             require_title=require_title)
        return r["topic_id"], r["topic_name"]

    def cardDistribution(self, title_vec, card_title, threshold=None,
                         allowed_topic_ids=None, min_margin=None,
                         card_text="", min_entity_hits=None, require_title=None):
        """兼容原 matcher.cardDistribution 接口名"""
        return self.match_topic(title_vec, card_title, threshold=threshold,
                                allowed_topic_ids=allowed_topic_ids,
                                min_margin=min_margin, card_text=card_text,
                                min_entity_hits=min_entity_hits,
                                require_title=require_title)

    # ==========================================
    # 二、Few-Shot 案例检索与格式化（原 reference_agent.py）
    # ==========================================
    def search_examples(self, title_vector: list, limit: int = 2,
                        zone_id: Optional[int] = None) -> List[dict]:
        """
        给定新标题向量，从优质案例库检索最相似的 few-shot 参考
        """
        if _is_empty_vec(title_vector):
            logger.info("[MilvusService] 标题向量为空，无法检索参考案例。")
            return []

        client = self.client
        if client is None:
            # 向量库不可用时降级：不给 few-shot 案例，卡片照常生成，只是少了参考样例
            logger.warning("[MilvusService] Milvus 不可用，跳过 Few-Shot 检索（降级，不影响卡片生成）")
            return []

        filter_expr = 'is_premium_case == 1 and status == 1'
        if zone_id is not None:
            logger.info(f"[MilvusService] zone_id={zone_id} 参数已传入，但当前 schema 无此字段，忽略。")

        try:
            search_res = client.search(
                collection_name=MILVUS_EVIDENCE_CARD,
                data=[title_vector],
                anns_field="title_vector",
                search_params={"metric_type": "COSINE"},
                limit=limit,
                filter=filter_expr,
                output_fields=["title", "text", "source"]
            )
        except Exception as e:
            logger.error(f"[MilvusService] Few-Shot 检索失败: {e}")
            return []

        examples = []
        if search_res and len(search_res[0]) > 0:
            for hit in search_res[0]:
                score = _hit_get(hit, "distance", 0.0)
                if score < self.similarity_threshold:
                    logger.info(f"[MilvusService] 检索案例相似度 {score:.4f} < {self.similarity_threshold}，过滤。")
                    continue

                entity = _hit_get(hit, "entity", {}) or {}
                title = entity.get("title", "") if isinstance(entity, dict) else getattr(entity, "title", "")
                text = entity.get("text", "") if isinstance(entity, dict) else getattr(entity, "text", "")
                source_score = entity.get("source", "") if isinstance(entity, dict) else getattr(entity, "source", "")

                examples.append({
                    "title": title,
                    "text": text,
                    "score": score,
                    "source": source_score
                })

        logger.info(f"[MilvusService] 检索到 {len(examples)} 条符合阈值的优质参考案例。")
        return examples

    def format_few_shot_prompt(self, examples: List[dict]) -> str:
        """将检索到的优质案例格式化为 few-shot prompt 片段"""
        if not examples:
            return ""

        few_shot_text = "【优质参考案例】（仅供结构参考，内容不得重复）：\n\n"
        for i, ex in enumerate(examples, 1):
            few_shot_text += f"案例 {i}：{ex['title']}\n"
            few_shot_text += f"{ex['text']}\n"
            few_shot_text += f"（相似度: {ex['score']:.4f}，质检分: {ex['source']}）\n\n"

        few_shot_text += "请参考上述案例的【结构和风格】，生成符合四段式标准的新卡片，但内容必须基于本次文献素材，绝不可重复案例内容。\n"
        return few_shot_text


# ==========================================
# 别名兼容与全局单例导出
# ==========================================
QwenEmbeddingMatcher = MilvusService
ReferenceAgent = MilvusService

# 全局单例对象。
# 构造已改为零 IO，import 本模块不会再触发 Milvus/MySQL/embedding 调用，
# 向量库不可达时服务仍能正常启动，只是向量相关能力降级。
milvus_service = MilvusService()


def get_milvus_client() -> Optional[MilvusClient]:
    """
    进程级共享的惰性 Milvus 客户端，供其它 Agent 复用。

    连接不可用时返回 None（并在冷却期内不重试），调用方需自行判空降级，
    不要在模块导入阶段 new MilvusClient()，否则向量库一挂服务就起不来。
    """
    return milvus_service.client