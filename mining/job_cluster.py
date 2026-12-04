"""
链路A 第一步 — 事件聚类 Job

流程：
  raw_articles(embedded)
    → DBSCAN 语义聚类
    → 每个新簇与近 N 天已有 cluster 做质心合并判重：
        命中 → 并入老 cluster（追加文章、刷新统计与质心、重置 analysis_status=pending）
        未命中 → 新建 event_cluster(analysis_status=pending)
    → 回写 craw_articles.status=clustered

调度频率：建议每 30 分钟（聚类是纯计算，可比 AI 挖掘跑得勤）

说明：
  本 Job 只负责聚类与分组，不做 AI 医学挖掘。
  代表文章选取与医学主题挖掘由 job_mining 消费 analysis_status=pending 的 cluster 完成。
  噪声点（DBSCAN label=-1，未凑够 min_samples）保持 embedded 状态，留待下次聚类。

  合并判重解决的问题：同一事件的文章分批到达时，本次的新簇可能与上次已入库的
  cluster 讲同一件事。若不合并，会产生重复 cluster，且老线索的热度（article_count
  等）被冻结。合并后老 cluster 吸收新文章并重新进入 pending，由 mining 刷新热度。
"""

from datetime import datetime, timedelta, timezone
import numpy as np
from bson import ObjectId
from sklearn.cluster import DBSCAN
from services.mongodb import (
    craw_articles_collection as ArticleCollection,
    event_clusters_collection as EventClustersCollection,
)
from loggers import logger

# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

DBSCAN_EPS = 0.22           # 对应余弦相似度
DBSCAN_MIN_SAMPLES = 2      # 至少 2 篇才成 cluster，单篇视为噪声

MAX_ARTICLES_PER_RUN = 5000  # 单次最多取多少篇 embedded 文章，防止积压时 OOM / O(N²) 爆炸

# 取数窗口：只聚最近 N 天采集入库的文章（按 collected_time，保证跨天补采的也能处理）
CLUSTER_WINDOW_DAYS = 3

# 噪声文章冷却期：参与聚类但未成簇的文章，N 小时内不再参与，防止死循环
# 给新文章时间进来凑成簇，冷却期过后若还孤立则再尝试
NOISE_COOLDOWN_HOURS = 3

# 新簇与已有 cluster 合并判重
MERGE_SIMILARITY = 0.85      # 簇质心 vs 簇质心：超过则判为同一事件并合并
SINGLE_MERGE_SIMILARITY = 0.88  # 单条噪声文章 vs 簇质心：样本少更易误判，用更严阈值
MERGE_WINDOW_DAYS = 3        # 只与近 N 天的已有 cluster 比对，超窗的老事件不再合并


# ---------------------------------------------------------------------------
# 主入口
# ---------------------------------------------------------------------------

def run() -> None:
    logger.info("=== 链路A-1 开始：事件聚类 ===")

    articles = _fetch_embedded_articles()
    if not articles:
        logger.info("没有待聚类的 embedded 文章，跳过")
        return

    logger.info("获取到 %d 篇 embedded 文章", len(articles))

    clusters, centroids, noise_indices = _cluster_articles(articles)
    logger.info("聚类完成，有效 cluster 数: %d，噪声单条: %d", len(clusters), len(noise_indices))

    new_count = merged_count = single_merged = 0
    if clusters:
        new_count, merged_count = _save_or_merge_clusters(clusters, centroids, articles)

    # 噪声单条文章：逐条尝试并入已有 cluster（含本轮刚新建的），并不上则保持 embedded
    if noise_indices:
        single_merged = _merge_single_articles(noise_indices, articles)

    # 政策类噪声处理：source_type=gov 的文章即使无法成簇/合并，也创建单文章 cluster
    # 适用于低频但高价值的政策公告、监管文件等
    authority_created = 0
    if noise_indices:
        authority_created = _create_authority_single_clusters(noise_indices, articles)

    # 回写 last_cluster_attempt 给本次所有参与聚类的文章（不管成簇与否），防止噪声死循环
    article_ids = [a["_id"] for a in articles]
    now = datetime.now(timezone.utc)
    ArticleCollection.update_many(
        {"_id": {"$in": article_ids}},
        {"$set": {"last_cluster_attempt": now}},
    )
    logger.debug("已回写 last_cluster_attempt 给 %d 篇文章", len(article_ids))

    logger.info(
        "=== 链路A-1 完成，新增 cluster: %d，新簇合并: %d，单条合并: %d，政策类单簇: %d ===",
        new_count,
        merged_count,
        single_merged,
        authority_created,
    )


# ---------------------------------------------------------------------------
# Step 1：获取待处理文章
# ---------------------------------------------------------------------------

def _fetch_embedded_articles() -> list[dict]:
    """
    取出近 CLUSTER_WINDOW_DAYS 天采集入库、status=embedded 的文章。

    按 collected_time（采集时间）过滤而非 published_time（发布时间）：
    爬虫可能今天才采到昨天发布的文章，用采集时间保证这些跨天内容也能参与聚类，
    不会因发布时间偏早而被永久漏掉。

    噪声文章冷却期：参与过聚类但未成簇的文章，NOISE_COOLDOWN_HOURS 小时内不再取出，
    防止死循环。冷却期过后（可能有新文章进来凑成簇）再重试。

    单次设上限，防止积压时 OOM。
    """
    cutoff_ms = int(
        (datetime.now(timezone.utc) - timedelta(days=CLUSTER_WINDOW_DAYS)).timestamp() * 1000
    )
    cooldown_cutoff = datetime.now(timezone.utc) - timedelta(hours=NOISE_COOLDOWN_HOURS)

    return list(
        ArticleCollection.find(
            {
                "status": "embedded",
                "collected_time": {"$gte": cutoff_ms},
                # 冷却期过滤：从未尝试过(null) 或 冷却期已过
                "$or": [
                    {"last_cluster_attempt": {"$exists": False}},
                    {"last_cluster_attempt": None},
                    {"last_cluster_attempt": {"$lt": cooldown_cutoff}},
                ],
            },
            {
                "_id": 1,
                "source": 1,
                "source_type": 1,
                "embedding": 1,
                "status": 1,  # 用于判断是否已被合并
            },
        ).limit(MAX_ARTICLES_PER_RUN)
    )


# ---------------------------------------------------------------------------
# Step 2：DBSCAN 聚类
# ---------------------------------------------------------------------------

def _cluster_articles(
    articles: list[dict],
) -> tuple[list[list[int]], list[list[float]], list[int]]:
    """
    对文章向量做 DBSCAN 聚类。

    Returns:
        (clusters, centroids, noise_indices)
        clusters：有效 cluster 列表，每个元素是该 cluster 内文章的索引列表。
        centroids：与 clusters 一一对应的质心向量（归一化），用于后续合并判重。
        noise_indices：噪声点（label=-1，未凑够 min_samples）的索引，
                       交给单条合并逻辑去找已有 cluster，找不到则保持 embedded。
    """
    embeddings = np.array([a["embedding"] for a in articles], dtype=np.float32)

    clustering = DBSCAN(
        eps=DBSCAN_EPS,
        min_samples=DBSCAN_MIN_SAMPLES,
        metric="cosine",
        n_jobs=-1,
    ).fit(embeddings)

    labels = clustering.labels_
    grouped: dict[int, list[int]] = {}
    noise_indices: list[int] = []
    for i, label in enumerate(labels):
        if label == -1:
            noise_indices.append(i)
            continue
        grouped.setdefault(label, []).append(i)

    clusters: list[list[int]] = []
    centroids: list[list[float]] = []
    for indices in grouped.values():
        clusters.append(indices)
        centroids.append(_centroid(embeddings[indices]))

    return clusters, centroids, noise_indices


def _centroid(vecs: np.ndarray) -> list[float]:
    """计算一组向量的归一化质心。"""
    mean = vecs.mean(axis=0)
    norm = np.linalg.norm(mean)
    if norm > 0:
        mean = mean / norm
    return mean.astype(np.float32).tolist()


# ---------------------------------------------------------------------------
# Step 3：合并入已有 cluster 或新建
# ---------------------------------------------------------------------------

def _save_or_merge_clusters(
    clusters: list[list[int]],
    centroids: list[list[float]],
    articles: list[dict],
) -> tuple[int, int]:
    """
    对每个新簇：先尝试合并入近 N 天的已有 cluster，命中则合并，否则新建。

    Returns:
        (new_count, merged_count) 新建数与合并数。
    """
    candidates = _load_recent_clusters()
    cand_centroids = (
        np.array([c["centroid"] for c in candidates], dtype=np.float32)
        if candidates
        else np.empty((0, 0), dtype=np.float32)
    )

    new_count = 0
    merged_count = 0

    for indices, centroid in zip(clusters, centroids):
        match_idx = _find_merge_target(centroid, cand_centroids)
        if match_idx is not None:
            target = candidates[match_idx]
            _merge_into_cluster(target, indices, centroid, articles)
            merged_count += 1
        else:
            _insert_new_cluster(indices, centroid, articles)
            new_count += 1

    return new_count, merged_count


def _load_recent_clusters() -> list[dict]:
    """取近 MERGE_WINDOW_DAYS 天、且有质心的已有 cluster，作为合并候选。"""
    cutoff = datetime.now(timezone.utc) - timedelta(days=MERGE_WINDOW_DAYS)
    return list(
        EventClustersCollection.find(
            {"created_time": {"$gte": cutoff}, "centroid": {"$ne": []}},
            {"_id": 1, "centroid": 1},
        )
    )


def _merge_single_articles(noise_indices: list[int], articles: list[dict]) -> int:
    """
    噪声单条文章：逐条尝试并入已有 cluster。

    用更严的 SINGLE_MERGE_SIMILARITY 阈值（单条样本少，易误判）。
    候选在本函数内重新加载，因此包含本轮 _save_or_merge_clusters 刚新建/更新的 cluster。
    合并不上的文章保持 embedded 状态（什么都不做），留待下次有同类文章来凑成簇。

    Returns:
        成功合并的单条数。
    """
    candidates = _load_recent_clusters()
    if not candidates:
        return 0

    cand_centroids = np.array([c["centroid"] for c in candidates], dtype=np.float32)
    merged = 0

    for idx in noise_indices:
        emb = np.array(articles[idx]["embedding"], dtype=np.float32)
        norm = np.linalg.norm(emb)
        single_centroid = (emb / norm).tolist() if norm > 0 else emb.tolist()

        match_idx = _find_merge_target(
            single_centroid, cand_centroids, threshold=SINGLE_MERGE_SIMILARITY
        )
        if match_idx is None:
            continue  # 并不上，保持 embedded

        target = candidates[match_idx]
        _merge_into_cluster(target, [idx], single_centroid, articles)
        merged += 1

    return merged


# ---------------------------------------------------------------------------
# 任务专用聚类入口（oneshot task）
# ---------------------------------------------------------------------------


def _create_authority_single_clusters(noise_indices: list[int], articles: list[dict]) -> int:
    """
    为政策类噪声文章创建单文章 cluster。

    对于 source_type=gov 的文章，即使无法成簇或合并到已有 cluster，
    也创建单文章 cluster，避免低频但高价值的政策公告被永久忽略。

    Returns:
        创建的单文章 cluster 数量。
    """
    created = 0

    for idx in noise_indices:
        article = articles[idx]

        # 只处理仍为 embedded 状态的文章（未被 _merge_single_articles 合并）
        if article.get("status") != "embedded":
            continue

        # 只处理政策类来源
        if article.get("source_type") != "gov":
            continue

        # 创建单文章 cluster
        emb = np.array(article["embedding"], dtype=np.float32)
        norm = np.linalg.norm(emb)
        centroid = (emb / norm).tolist() if norm > 0 else emb.tolist()

        cluster_id = _insert_new_cluster([idx], centroid, articles)
        created += 1
        logger.info(
            "为政策类噪声创建单文章 cluster: %s (source: %s)",
            cluster_id,
            article.get("source", "unknown"),
        )

    return created


def _find_merge_target(
    centroid: list[float],
    cand_centroids: np.ndarray,
    threshold: float = MERGE_SIMILARITY,
) -> int | None:
    """
    在候选质心中找与给定质心最相似且超过 threshold 的那个，返回其下标。
    质心均已归一化，点积即余弦相似度。无候选或都不达标时返回 None。
    """
    if cand_centroids.size == 0:
        return None

    query = np.array(centroid, dtype=np.float32)
    scores = cand_centroids @ query  # (M,)
    best = int(np.argmax(scores))
    if scores[best] >= threshold:
        return best
    return None


# ---------------------------------------------------------------------------
# 新建 / 合并的具体写入
# ---------------------------------------------------------------------------

def _compute_source_stats(indices: list[int], articles: list[dict]) -> tuple[dict, dict, float]:
    """统计一组文章的来源分布、来源类型分布、专业占比。"""
    source_dist: dict[str, int] = {}
    source_type_dist: dict[str, int] = {}
    for i in indices:
        a = articles[i]
        src = a.get("source", "unknown")
        source_dist[src] = source_dist.get(src, 0) + 1
        st = a.get("source_type", "unknown")
        source_type_dist[st] = source_type_dist.get(st, 0) + 1
    professional_ratio = source_type_dist.get("professional", 0) / len(indices)
    return source_dist, source_type_dist, professional_ratio


def _mark_articles_clustered(article_ids: list[ObjectId], cluster_id: ObjectId) -> None:
    """回写 raw_articles：标记已聚类，记录所属 cluster。"""
    ArticleCollection.update_many(
        {"_id": {"$in": article_ids}},
        {"$addToSet": {"cluster_ids": cluster_id}, "$set": {"status": "clustered"}},
    )


def _insert_new_cluster(
    indices: list[int],
    centroid: list[float],
    articles: list[dict],
) -> ObjectId:
    """新建一个 event_cluster。"""
    article_ids = [articles[i]["_id"] for i in indices]
    source_dist, source_type_dist, professional_ratio = _compute_source_stats(indices, articles)

    now = datetime.now(timezone.utc)
    doc = {
        "article_ids": article_ids,
        "representative_article_id": None,  # 由 job_mining 回写
        "article_count": len(indices),
        "source_distribution": source_dist,
        "source_type_distribution": source_type_dist,
        "professional_ratio": professional_ratio,
        "topic_ids": [],                    # 由 job_mining 回写
        "centroid": centroid,
        "analysis_status": "pending",       # pending → analyzed，供 job_mining 消费
        "created_time": now,
        "updated_time": now,
    }
    cluster_id = EventClustersCollection.insert_one(doc).inserted_id
    _mark_articles_clustered(article_ids, cluster_id)
    return cluster_id


def _merge_into_cluster(
    target: dict,
    indices: list[int],
    new_centroid: list[float],
    articles: list[dict],
) -> None:
    """
    将新簇文章并入已有 cluster：
      - 追加去重后的文章、累加来源统计、按文章数加权重算质心
      - 重置 analysis_status=pending，让 job_mining 重新评估、刷新热度
    用聚合管道在单条 update 内完成，避免并发回读竞态。
    """
    cluster_id = target["_id"]
    new_article_ids = [articles[i]["_id"] for i in indices]
    add_source_dist, add_source_type_dist, _ = _compute_source_stats(indices, articles)

    # 读当前 cluster 的统计基线（用于累加与加权质心）
    current = EventClustersCollection.find_one(
        {"_id": cluster_id},
        {"article_ids": 1, "article_count": 1, "centroid": 1,
         "source_distribution": 1, "source_type_distribution": 1},
    )
    if not current:
        # 候选已被删除的极端情况：退化为新建
        _insert_new_cluster(indices, new_centroid, articles)
        return

    # 文章合并去重
    existing_ids = current.get("article_ids", [])
    existing_set = set(existing_ids)
    truly_new = [aid for aid in new_article_ids if aid not in existing_set]
    merged_ids = existing_ids + truly_new
    if not truly_new:
        # 没有新增文章（理论上少见），仅重置状态以触发重新挖掘
        EventClustersCollection.update_one(
            {"_id": cluster_id},
            {"$set": {"analysis_status": "pending", "updated_time": datetime.now(timezone.utc)}},
        )
        _mark_articles_clustered(new_article_ids, cluster_id)
        return

    # 来源分布累加
    merged_source = dict(current.get("source_distribution", {}))
    for k, v in add_source_dist.items():
        merged_source[k] = merged_source.get(k, 0) + v
    merged_source_type = dict(current.get("source_type_distribution", {}))
    for k, v in add_source_type_dist.items():
        merged_source_type[k] = merged_source_type.get(k, 0) + v

    merged_count = len(merged_ids)
    professional_ratio = merged_source_type.get("professional", 0) / merged_count

    # 按文章数加权合并质心：(old*old_n + new*new_n) / total，再归一化
    old_n = current.get("article_count", len(existing_ids)) or len(existing_ids)
    old_c = np.array(current.get("centroid") or new_centroid, dtype=np.float32)
    new_c = np.array(new_centroid, dtype=np.float32)
    blended = old_c * old_n + new_c * len(truly_new)
    norm = np.linalg.norm(blended)
    if norm > 0:
        blended = blended / norm
    merged_centroid = blended.astype(np.float32).tolist()

    EventClustersCollection.update_one(
        {"_id": cluster_id},
        {
            "$set": {
                "article_ids": merged_ids,
                "article_count": merged_count,
                "source_distribution": merged_source,
                "source_type_distribution": merged_source_type,
                "professional_ratio": professional_ratio,
                "centroid": merged_centroid,
                "analysis_status": "pending",   # 复活，重新挖掘以刷新热度
                "updated_time": datetime.now(timezone.utc),
            }
        },
    )
    _mark_articles_clustered(truly_new, cluster_id)