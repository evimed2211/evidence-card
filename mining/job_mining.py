"""
链路A 第二步 — 医学主题挖掘 Job

流程：
  event_clusters(analysis_status=pending)
    → 加载簇内文章
    → 选代表文章
    → AI 挖掘医学主题
    → 质量评分与过滤
    → 与已有线索去重
    → 写入 medical_topics
    → 回写 cluster.topic_ids / representative_article_id，analysis_status=analyzed

调度频率：建议每 2 小时（AI 调用较重，与聚类解耦）

说明：
  本 Job 消费 job_cluster 产出的 pending cluster，独立于聚类节奏运行。
  AI 挖掘失败的 cluster 保持 pending，下次 run 会重试。
"""
import math
import re
import time
from datetime import datetime, timedelta, timezone
import numpy as np
from bson import ObjectId
from utils import vector_4b

from mining import ai_client
from services.mongodb import (
    craw_articles_collection as ArticleCollection,
    event_clusters_collection as EventClustersCollection,
    medical_topics_collection as MedicalTopicsCollection,
)
from services.trace_logger import log_trace, SYSTEM_CLUE
from loggers import logger

# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

DEDUP_SIMILARITY = 0.85     # 线索去重阈值
DEDUP_WINDOW_HOURS = 72    # 去重时间窗口（3天，与时效性评分窗口对齐，覆盖完整新闻周期）
DEDUP_MAX_TOPIC_AGE_DAYS = 3  # 主题参与去重的创建时间硬上限：created_time 超过 3 天的老主题"退休"，
                              # 不再吸附新文章（防止老主题靠 updated_time 刷新而"永葆青春"）
MAX_CLUSTERS_PER_RUN = 100  # 单次 run 最多处理的 cluster 数

# 文本构建（与 job_embedding 保持一致）
MAX_BODY_CHARS = 1000       # 正文（description/content）截断长度
MAX_TEXT_CHARS = 1200       # 最终文本（title + body）整体上限

# 代表文章来源优先级（数字越小越优先）
SOURCE_PRIORITY = {"professional": 0, "media": 1, "gov": 2, "social_search": 3}

# 质量评分权重
QUALITY_WEIGHTS = {
    "diversity_score": 0.20,       # 0.15 → 0.20，提高来源多样性权重
    "ai_confidence": 0.45,         # 0.60 → 0.45，降低 AI 依赖，避免评分虚高
    "timeliness_score": 0.20,      # 0.15 → 0.20，提高时效性权重
    "volume_score": 0.15,          # 0.10 → 0.15，提高文章数量权重
}

# 重试配置
MAX_RETRY_COUNT = 3  # 最大重试次数（技术性失败和业务失败共用）
BUSINESS_FAILURE_RETRY_ENABLED = True  # 是否对业务失败（无医学关联、质量不过）启用重试

# ---------------------------------------------------------------------------
# 主入口
# ---------------------------------------------------------------------------

def run() -> None:
    logger.info("=== 链路A-2 开始：医学主题挖掘 ===")

    clusters = _fetch_pending_clusters()
    if not clusters:
        logger.info("没有待挖掘的 pending cluster，跳过")
        return

    logger.info("获取到 %d 个 pending cluster", len(clusters))

    topic_count = 0
    for cluster in clusters:
        topic_count += _process_cluster(cluster)

    logger.info("=== 链路A-2 完成，新增主题: %d ===", topic_count)


# ---------------------------------------------------------------------------
# Step 1：获取待挖掘的 cluster
# ---------------------------------------------------------------------------

def _fetch_pending_clusters() -> list[dict]:
    """
    取出 analysis_status=pending 的 cluster。

    政策类（source_type_distribution 中 gov 占比 100%）允许单文章 cluster，
    其他类型需要 article_count >= 3。
    """
    # 获取所有 pending cluster
    all_pending = list(
        EventClustersCollection
        .find({"analysis_status": "pending"})
        .sort("created_time", -1)
        .limit(MAX_CLUSTERS_PER_RUN)
    )

    # 过滤：政策类 or article_count >= 3
    filtered = []
    for cluster in all_pending:
        article_count = cluster.get("article_count", 0)
        source_type_dist = cluster.get("source_type_distribution", {})

        # 政策类判断：source_type_distribution 中只有 gov
        is_authority = (
            len(source_type_dist) == 1
            and source_type_dist.get("gov", 0) > 0
        )

        if is_authority or article_count >= 3:
            filtered.append(cluster)

    return filtered


def _load_cluster_articles(article_ids: list[ObjectId]) -> list[dict]:
    """加载 cluster 内文章的文本与元信息（聚类时未存，需回查）。"""
    return list(
        ArticleCollection.find(
            {"_id": {"$in": article_ids}},
            {
                "_id": 1,
                "title": 1,
                "description": 1,
                "content": 1,
                "source": 1,
                "source_type": 1,
                "published_time": 1,
                "url": 1,
            },
        )
    )


# ---------------------------------------------------------------------------
# Step 2：处理单个 cluster
# ---------------------------------------------------------------------------

def _process_cluster(cluster: dict, task_keyword: str | None = None, allow_small_cluster: bool = False, task_id: str | None = None) -> int:
    """
    处理单个 cluster：选代表 → AI 挖掘 → 存主题 → 回写 cluster。

    Args:
        cluster: cluster 文档
        task_keyword: 任务关键词（可选），用于引导AI更聚焦在特定主题上
        allow_small_cluster: 是否允许挖掘小于3篇的 cluster（用于一次性任务）
        task_id: 任务ID（可选），用于标记主题来源任务

    Returns:
        本 cluster 新增的主题数。
    """
    analyze_start_time = int(time.time()*1000)

    cluster_id = cluster["_id"]
    article_count = cluster.get("article_count", 0)
    source_type_dist = cluster.get("source_type_distribution", {})

    # 政策类判断：source_type_distribution 中只有 gov
    is_authority = (
        len(source_type_dist) == 1
        and source_type_dist.get("gov", 0) > 0
    )

    # 提前过滤：article_count < 3 不调 AI，省 token，且不改状态（保持 pending）
    # 原因：后续聚类可能合并新文章使 article_count 增长，届时可重新挖掘
    # 例外1：政策类单文章允许挖掘，避免低频但高价值的政策公告被永久忽略
    # 例外2：一次性任务允许小 cluster 挖掘，因为用户主动搜索的关键词即使文章少也值得挖掘
    if article_count < 3 and not is_authority and not allow_small_cluster:
        logger.info("cluster %s article_count=%d < 3，暂不挖掘", cluster_id, article_count)
        return 0

    article_ids = cluster.get("article_ids", [])

    # 复活重挖场景：cluster 因合并新文章被重置回 pending，但它上一轮已产出过主题
    # 策略：如果旧主题还存在，直接追加新文章（增量更新）；如果旧主题已删除，才重新挖掘
    # 例外：如果是 oneshot 任务触发的挖掘（有 task_id），强制重新挖掘，确保针对任务关键词生成相关线索
    old_topic_ids = cluster.get("topic_ids") or []
    if old_topic_ids and task_id:
        logger.info("cluster %s 有旧主题，但因为是 oneshot 任务（%s），跳过增量追加策略，强制重新挖掘", cluster_id, task_id)
    elif old_topic_ids and not task_id:
        # 检查旧主题是否还存在，且创建时间未超过硬上限
        # created_time 硬上限：与 _is_duplicate_topic 的去重策略对齐，防止老主题通过
        # "cluster 复活增量追加"这条路径永久吸附新文章（老主题该退休，新文章去生成新主题）
        created_cutoff = datetime.now(timezone.utc) - timedelta(days=DEDUP_MAX_TOPIC_AGE_DAYS)
        existing_topics = list(
            MedicalTopicsCollection.find(
                {
                    "_id": {"$in": old_topic_ids},
                    "created_time": {"$gte": created_cutoff},  # 只对未超期的老主题做增量追加
                },
                {"_id": 1, "title": 1, "article_ids": 1}
            )
        )

        if not existing_topics and old_topic_ids:
            logger.info("cluster %s 的旧主题均已超过 %d 天硬上限，跳过增量追加，重新挖掘生成新主题",
                        cluster_id, DEDUP_MAX_TOPIC_AGE_DAYS)

        if existing_topics:
            # 旧主题还在（可能是独占或共享），直接追加新文章，避免重复挖掘
            logger.info("cluster %s 复活，旧主题仍存在，采用增量追加策略", cluster_id)

            # 找出新增的文章（当前 cluster 的文章 - 旧主题中已有的文章）
            all_topic_article_ids = set()
            for topic in existing_topics:
                all_topic_article_ids.update(topic.get("article_ids", []))

            new_article_ids = [aid for aid in article_ids if aid not in all_topic_article_ids]

            if not new_article_ids:
                logger.info("cluster %s 没有新文章，跳过", cluster_id)
                # 状态仍标记为 analyzed（已经处理过了）
                _mark_analyzed(cluster_id, representative_id=None, topic_ids=old_topic_ids, failure_reason=None)
                return 0

            # 加载新文章
            new_articles = _load_cluster_articles(new_article_ids)
            if not new_articles:
                logger.warning("cluster %s 加载新文章失败", cluster_id)
                return 0

            # 追加到每个关联的主题（通常只有1个，但支持多个）
            for topic in existing_topics:
                _append_articles_to_topic(
                    topic["_id"],
                    new_articles,
                    cluster_id,
                    task_id=task_id,
                )
                logger.info("cluster %s 追加 %d 篇新文章到主题: %s",
                           cluster_id, len(new_articles), topic.get("title", "")[:40])

            # 回写 cluster 状态（topic_ids 保持不变）
            _mark_analyzed(cluster_id, representative_id=None, topic_ids=old_topic_ids, failure_reason=None)
            return 0  # 没有新增主题，只是更新了已有主题

        else:
            # 旧主题已不存在（被清理/人工删除）或已全部超过硬上限，需要重新挖掘
            logger.info("cluster %s 复活，但无可追加的有效旧主题，重新挖掘", cluster_id)

    articles = _load_cluster_articles(article_ids)

    if not articles:
        logger.warning("cluster %s 无可用文章，保持 pending 待后续处理", cluster_id)
        return 0

    representative = _pick_representative(articles)

    # 调用 AI 分析，区分技术性失败和业务判断
    try:
        topics, reject_reason = _analyze_cluster(representative, task_keyword=task_keyword, task_id=task_id)
    except ValueError:
        # JSON解析失败（技术性错误）
        _mark_technical_failure(cluster_id, reason="json_parse_error")
        return 0
    except Exception:
        # API调用失败（技术性错误）
        _mark_technical_failure(cluster_id, reason="api_error")
        return 0

    analyze_end_time = int(time.time() * 1000)
    generate_duration_seconds = int((analyze_end_time - analyze_start_time) / 1000)

    topic_ids: list[ObjectId] = []
    failure_reason: str | None = None

    if topics is None:
        # 业务判断：无医学关联或空topics
        failure_reason = "no_medical_relevance"

        # 检查是否是明确拒绝的类型（政治、经济政策等），如果是则直接标记为 analyzed 不重试
        should_skip_retry = _should_skip_retry(reject_reason)

        if should_skip_retry:
            # 明确拒绝类型（如政治内容），直接标记为 analyzed，不再重试
            _mark_analyzed(
                cluster_id,
                representative_id=representative["_id"],
                topic_ids=[],
                failure_reason=failure_reason,
            )
            logger.info("cluster %s 明确拒绝类型（%s），直接标记为 analyzed", cluster_id, reject_reason)
            return 0

        # 如果启用了业务失败重试，检查重试次数
        if BUSINESS_FAILURE_RETRY_ENABLED:
            retry_count = cluster.get("analysis_retry_count", 0)
            if retry_count < MAX_RETRY_COUNT:
                # 保持 pending 状态，增加重试计数，下次会重试
                _mark_business_failure_pending(cluster_id, failure_reason, retry_count + 1)
                logger.info("cluster %s 无医学关联，保持 pending 待重试（第 %d 次）", cluster_id, retry_count + 1)
                return 0
    else:
        # 尝试保存主题
        topic_ids = _save_topics(
            topics, articles, cluster_id=cluster_id, representative_id=representative["_id"], task_id=task_id,
            generate_duration_seconds=generate_duration_seconds
        )
        if not topic_ids:
            # 所有主题都质量评分不通过
            failure_reason = "low_quality"

            # 如果启用了业务失败重试，检查重试次数
            if BUSINESS_FAILURE_RETRY_ENABLED:
                retry_count = cluster.get("analysis_retry_count", 0)
                if retry_count < MAX_RETRY_COUNT:
                    # 保持 pending 状态，增加重试计数，下次会重试
                    _mark_business_failure_pending(cluster_id, failure_reason, retry_count + 1)
                    logger.info("cluster %s 质量评分不通过，保持 pending 待重试（第 %d 次）", cluster_id, retry_count + 1)
                    return 0

    # 回写 cluster：代表文章、产出主题、分析状态
    # analysis_status 统一标 analyzed（表示已调用 AI），用 topic_ids 是否为空区分：
    #   - topic_ids != [] → 成功产出主题
    #   - topic_ids == [] → 调了但没产出（业务判断：无医学关联/质量不过）
    # 下游需要"只看成功产出"时，query: {"analysis_status":"analyzed", "topic_ids":{"$ne":[]}}
    _mark_analyzed(
        cluster_id,
        representative_id=representative["_id"],
        topic_ids=topic_ids,
        failure_reason=failure_reason,
    )

    if topic_ids:
        logger.info("cluster %s 成功产出 %d 个主题", cluster_id, len(topic_ids))
    else:
        logger.info("cluster %s 已调 AI 但未产出主题（%s）", cluster_id, failure_reason)

    return len(topic_ids)


def _should_skip_retry(reject_reason: str | None) -> bool:
    """
    判断是否应该跳过重试，直接标记为 analyzed。

    对于明确拒绝的类型（如政治内容、纯经济政策等），不需要重试，
    因为重试也不会改变结果。

    Args:
        reject_reason: AI 返回的拒绝原因

    Returns:
        True: 应该跳过重试，直接标记为 analyzed
        False: 可以重试
    """
    if not reject_reason:
        return False

    # 定义明确拒绝的关键词（参考 prompt 中的拒绝规则）
    skip_keywords = [
        "政治",
        "外交",
        "国际关系",
        "利率",
        "汇率",
        "财政政策",
        "经济政策",
        "技术标准",
        "技术规范",
        "违纪违法",  # 针对你的案例
    ]

    reason_lower = reject_reason.lower()
    for keyword in skip_keywords:
        if keyword in reason_lower:
            return True

    return False


def _mark_business_failure_pending(cluster_id: ObjectId, reason: str, retry_count: int) -> None:
    """
    标记 cluster 为业务失败（无医学关联、质量不过），保持 pending 状态待重试。

    业务失败不一定是 AI 的问题，可能是 AI 输出的随机性导致。
    保持 pending 状态，下次会重新挖掘。

    Args:
        cluster_id: cluster ID
        reason: 失败原因，no_medical_relevance 或 low_quality
        retry_count: 当前重试次数
    """
    EventClustersCollection.update_one(
        {"_id": cluster_id},
        {
            "$set": {
                "analysis_failure_reason": reason,
                "analysis_retry_count": retry_count,
            }
        },
    )


def _mark_technical_failure(cluster_id: ObjectId, reason: str) -> None:
    """
    标记 cluster 为技术性失败（JSON解析错误、API错误等）。

    技术性失败保持 pending 状态，增加重试计数。
    超过最大重试次数后，标记为 analyzed（放弃重试）。

    Args:
        cluster_id: cluster ID
        reason: 失败原因，json_parse_error 或 api_error
    """
    cluster = EventClustersCollection.find_one({"_id": cluster_id}, {"analysis_retry_count": 1})
    if not cluster:
        return

    retry_count = cluster.get("analysis_retry_count", 0) + 1

    if retry_count >= MAX_RETRY_COUNT:
        # 超过最大重试次数，标记为 analyzed 放弃重试
        logger.warning(
            "cluster %s 技术性失败超过 %d 次，标记为 analyzed 不再重试（原因: %s）",
            cluster_id, MAX_RETRY_COUNT, reason
        )
        EventClustersCollection.update_one(
            {"_id": cluster_id},
            {
                "$set": {
                    "analysis_status": "analyzed",
                    "analysis_failure_reason": reason,
                    "analysis_retry_count": retry_count,
                    "analyzed_time": datetime.now(timezone.utc),
                }
            },
        )
    else:
        # 保持 pending 状态，增加重试计数
        logger.info(
            "cluster %s 技术性失败（%s），保持 pending 待重试（第 %d 次）",
            cluster_id, reason, retry_count
        )
        EventClustersCollection.update_one(
            {"_id": cluster_id},
            {
                "$set": {
                    "analysis_failure_reason": reason,
                    "analysis_retry_count": retry_count,
                }
            },
        )


def _mark_analyzed(
    cluster_id: ObjectId,
    representative_id: ObjectId | None,
    topic_ids: list[ObjectId],
    failure_reason: str | None = None,
) -> None:
    """回写 cluster 的分析结果，状态置为 analyzed。

    Args:
        cluster_id: cluster ID
        representative_id: 代表文章 ID
        topic_ids: 产出的主题 ID 列表
        failure_reason: 失败原因（业务判断类型），如 no_medical_relevance, low_quality
    """
    update_fields = {
        "representative_article_id": representative_id,
        "topic_ids": topic_ids,
        "analysis_status": "analyzed",
        "analyzed_time": datetime.now(timezone.utc),
    }

    # 业务判断失败时记录原因，清空重试计数
    if failure_reason:
        update_fields["analysis_failure_reason"] = failure_reason
        update_fields["analysis_retry_count"] = 0
    else:
        # 成功产出主题时清空失败标记
        update_fields["analysis_failure_reason"] = None
        update_fields["analysis_retry_count"] = 0

    EventClustersCollection.update_one(
        {"_id": cluster_id},
        {"$set": update_fields},
    )
    # 回写代表文章标记
    if representative_id is not None:
        ArticleCollection.update_one(
            {"_id": representative_id},
            {"$set": {"is_representative": True}},
        )


def _append_articles_to_topic(
    topic_id: ObjectId,
    new_articles: list[dict],
    cluster_id: ObjectId,
    task_id: str | None = None,
) -> None:
    """
    将新文章追加到已有主题中（增量更新），并重新计算质量评分。

    Args:
        topic_id: 主题 _id
        new_articles: 新文章列表
        cluster_id: 当前 cluster 的 _id
        task_id: 任务ID（可选），如果提供则添加到主题的 task_ids
    """
    # 读取已有主题
    existing_topic = MedicalTopicsCollection.find_one({"_id": topic_id})
    if not existing_topic:
        logger.warning("主题 %s 不存在，跳过追加", topic_id)
        return

    # 构建新文章详情
    new_article_details = []
    new_article_ids = []
    for a in new_articles:
        new_article_ids.append(a["_id"])
        detail = {
            "article_id": a["_id"],
            "title": a.get("title", ""),
            "description": a.get("description"),
            "content": a.get("content"),
            "url": a.get("url"),
            "source": a.get("source", ""),
            "source_type": a.get("source_type", ""),
            "published_time": a.get("published_time"),
            "is_representative": False,  # 追加的文章不是代表文章
        }
        new_article_details.append(detail)

    # 合并文章（去重）
    existing_article_ids = set(existing_topic.get("article_ids", []))
    truly_new_ids = [aid for aid in new_article_ids if aid not in existing_article_ids]

    if not truly_new_ids:
        logger.info("主题 %s 没有新文章需要追加", topic_id)
        return

    merged_article_ids = list(existing_article_ids) + truly_new_ids

    # 合并文章详情
    existing_articles_map = {a["article_id"]: a for a in existing_topic.get("articles", [])}
    for detail in new_article_details:
        if detail["article_id"] not in existing_articles_map:
            existing_articles_map[detail["article_id"]] = detail

    merged_articles = list(existing_articles_map.values())
    merged_count = len(merged_articles)

    # 重新计算来源分布和质量评分
    source_dist: dict[str, int] = {}
    source_type_dist: dict[str, int] = {}
    latest_pub = 0

    for a in merged_articles:
        src = a.get("source", "unknown")
        st = a.get("source_type", "unknown")
        source_dist[src] = source_dist.get(src, 0) + 1
        source_type_dist[st] = source_type_dist.get(st, 0) + 1
        pub = a.get("published_time") or 0
        if pub > latest_pub:
            latest_pub = pub

    ai_confidence = existing_topic.get("ai_confidence", 0.0)

    quality = _compute_quality(
        article_count=merged_count,
        source_type_dist=source_type_dist,
        ai_confidence=ai_confidence,
        latest_pub_ms=latest_pub,
    )

    # 确保 cluster_id 在 cluster_ids 中
    existing_cluster_ids = existing_topic.get("cluster_ids", [])
    if not existing_cluster_ids:
        existing_cluster_ids = [existing_topic.get("cluster_id")]
    if cluster_id not in existing_cluster_ids:
        existing_cluster_ids.append(cluster_id)

    now = datetime.now(timezone.utc)
    # 准备更新字段
    update_fields = {
        "article_ids": merged_article_ids,
        "articles": merged_articles,
        "article_count": merged_count,
        "source_distribution": source_dist,
        "source_type_distribution": source_type_dist,
        "quality": quality,
        "cluster_ids": existing_cluster_ids,
        "updated_time": now,
    }

    # 如果有 task_id，更新任务来源字段
    if task_id:
        update_fields["task_id"] = task_id  # 更新为最新的 task_id

        # 将 task_id 添加到 task_ids 数组（去重）
        existing_task_ids = existing_topic.get("task_ids", [])
        if task_id not in existing_task_ids:
            existing_task_ids.append(task_id)
        update_fields["task_ids"] = existing_task_ids

    # 更新主题
    MedicalTopicsCollection.update_one(
        {"_id": topic_id},
        {"$set": update_fields},
    )

    logger.info(
        "主题 %s 追加 %d 篇新文章，总数: %d → %d，质量: %s → %s",
        topic_id,
        len(truly_new_ids),
        len(existing_article_ids),
        merged_count,
        existing_topic.get("quality", {}).get("grade", "?"),
        quality["grade"],
    )


# ---------------------------------------------------------------------------
# Step 3：选代表文章
# ---------------------------------------------------------------------------

def _build_article_text(article: dict) -> str:
    """
    构造文章的完整文本，用于选代表文章和 AI 分析。

    数据源差异：
      - 微博热搜：title == 热搜词（短），description == 概要（关键），content 空
      - 知乎：短 title（问题）+ description + 超长发散 content
      - 人民日报：完整 title + 完整 content，无 description
      - 医脉通：完整 title + 干净 description + 完整 content

    处理逻辑：
      1. 正文取 description 优先（通常是干净摘要），content 兜底
      2. content 截断到 MAX_BODY_CHARS，避免长文稀释核心事件信号
      3. 若 title 与 body 互相包含（微博场景），只保留信息更全的一方，避免重复
    """
    title = (article.get("title") or "").strip()

    # 正文：description 优先（更干净），content 兜底并截断
    description = (article.get("description") or "").strip()
    if description:
        body = description
    else:
        body = (article.get("content") or "").strip()[:MAX_BODY_CHARS]

    # 去重：标题与正文互相包含时（如微博 title==content），不重复拼接
    if not body:
        text = title
    elif title and (title in body or body in title):
        # 保留更长的一方（信息量更大）
        text = body if len(body) >= len(title) else title
    else:
        text = f"{title} {body}".strip()

    return text[:MAX_TEXT_CHARS]


def _pick_representative(articles: list[dict]) -> dict:
    """
    按优先级选代表文章：来源类型 > 文本完整度（长度）> 发布时间（越早越好）。

    文本完整度按 _build_article_text 构建后的长度排序，而非只看 description，
    保证 description 为空但 content 丰富的文章也能被正确评估。
    """
    def sort_key(a: dict):
        type_priority = SOURCE_PRIORITY.get(a.get("source_type", ""), 99)
        text_len = -len(_build_article_text(a))  # 负数，越长排越前
        pub_time = a.get("published_time") or 0
        return (type_priority, text_len, pub_time)

    return min(articles, key=sort_key)


# ---------------------------------------------------------------------------
# Step 4：AI 挖掘医学主题
# ---------------------------------------------------------------------------

# 匹配一个"已完整闭合"的 JSON 字符串，并捕获其后是否紧跟冒号（用于区分字段名与值）。
#   group(1): 字符串内容（允许内部转义，如 \"）
#   group(2): 紧随其后的可选冒号（有冒号说明这是 key/字段名，无冒号说明是 value/内容）
# 只匹配带结束引号的字符串，半截内容（引号未闭合）不会命中，避免展示残缺文字。
_JSON_STRING_PATTERN = re.compile(r'"((?:[^"\\]|\\.)*)"(\s*:)?')

# 这些是 prompt 输出结构里的字段名，即使被当作值也无展示意义，过滤掉
_FIELD_NAME_BLACKLIST = {
    "relevance_check", "topics", "priority", "dimension", "title", "core_points",
    "communication_angle", "dimensions", "emotion", "behavior", "population",
    "environment", "medical_anchors", "mechanism", "long_term", "intervention",
    "mapping_path", "ai_confidence", "priority_reason", "reason",
}


def _extract_mining_progress_detail(accumulated_text: str) -> str | None:
    """
    从流式累积的残缺 JSON 文本中，提取可展示的进度详情：最新一段已完整生成的内容。

    流式文本是未闭合的 JSON，不能 json.loads，因此用正则提取所有已闭合的字符串值。
    AI 生成过程中会依次产出标题、核心知识点、维度描述、传播角度等大量文字，
    这里取最新完成的一段完整内容展示，让前端看到"此刻在写什么"，而非枯燥字数。

    区分字段名与内容：JSON 里 key 后面紧跟冒号（如 "title":），value 不跟。
    只保留 value，并过滤掉结构字段名。

    Returns:
        最新一段可展示内容；提取不到时返回 None（由调用方回退到字数展示）。
    """
    def _unescape(s: str) -> str:
        return s.replace('\\"', '"').replace("\\n", " ").replace("\\", "").strip()

    values: list[str] = []
    for content, colon in _JSON_STRING_PATTERN.findall(accumulated_text):
        if colon:
            # 后面跟冒号 → 是字段名，跳过
            continue
        text = _unescape(content)
        if not text or text in _FIELD_NAME_BLACKLIST:
            continue
        values.append(text)

    if not values:
        return None

    # 取最新一段完整内容（代表当前生成进度）
    latest = values[-1]
    # 内容可能较长（如核心知识点），截断避免日志过长
    if len(latest) > 60:
        latest = latest[:60] + "…"
    return f"正在分析：{latest}"


def _make_mining_progress_callback(task_id: str):
    """
    构造 AI 流式挖掘的进度心跳回调，写入 trace_logger。

    回调签名 (accumulated_text, char_count)，由 ai_client 在流式生成过程中周期性调用
    （节流已在 ai_client 层做）。此处只做上报，任何异常都吞掉——
    进度心跳失败绝不能影响挖掘主流程。

    展示策略：从累积文本中提取最新一段已完整生成的内容（标题/知识点/维度描述等）作为详情；
    提取不到（刚开始生成、还没有任何字段闭合）时，回退到"已生成 N 字"的字数进度。
    """

    def _on_progress(accumulated_text: str, char_count: int) -> None:
        try:
            detail = _extract_mining_progress_detail(accumulated_text)
            if detail:
                log_trace(str(task_id), SYSTEM_CLUE, f"AI 线索分析中：{detail}")
        except Exception:
            logger.exception("写入挖掘进度心跳失败（已忽略）")

    return _on_progress


def _analyze_cluster(
    representative: dict,
    task_keyword: str | None = None,
    task_id: str | None = None,
) -> tuple[list[dict] | None, str | None]:
    """
    用代表文章调用 AI，返回挖掘出的主题列表和拒绝原因。

    传给 AI 的内容：
      - title: 保留原始标题（简洁主题）
      - description: 用 _build_article_text 构建的完整文本（title+description/content，
        处理了互相包含和空字段，保证内容完整度）

    返回值：
      - (topics, None): 成功挖掘出主题
      - (None, reason): 无医学关联，reason 是 AI 返回的拒绝原因
      - 抛出异常: 技术性错误（JSON解析失败、API调用失败）

    Args:
        representative: 代表文章
        task_keyword: 任务关键词（可选），用于引导AI更聚焦在特定主题上
        task_id: 任务ID（可选）。传入时启用流式挖掘，AI 生成过程中周期性把进度写入
            trace_logger，让前端在这一步不至于长时间无反馈。

    Returns:
        (topics, reject_reason): 主题列表和拒绝原因（至少一个为 None）
    """
    title = representative.get("title", "")
    # 构建完整文本（description 优先，content 兜底，处理互相包含）
    full_text = _build_article_text(representative)

    # 有 task_id 时构造心跳回调：AI 流式生成过程中周期性上报进度到 trace_logger
    on_progress = _make_mining_progress_callback(task_id) if task_id else None

    try:
        result = ai_client.analyze_hotspot(
            title=title,
            description=full_text,
            guidance_keywords=task_keyword,
            on_progress=on_progress,
        )
    except ValueError as e:
        # JSON解析失败，向上抛出让调用方标记为技术性失败
        logger.error("AI分析失败（JSON解析错误）（%s）: %s", title[:30], e)
        raise
    except Exception as e:
        # API调用失败（网络、超时等），向上抛出让调用方标记为技术性失败
        logger.error("AI分析失败（API错误）（%s）: %s", title[:30], e)
        raise

    # 以下是业务判断
    if not result.get("relevance_check"):
        reject_reason = result.get("reason", "unknown")
        logger.info("无医学关联，跳过: %s (原因: %s)", title[:40], reject_reason)
        return None, reject_reason

    topics = result.get("topics")
    if not topics:
        logger.info("AI返回空topics，跳过: %s", title[:40])
        return None, "empty_topics"

    return topics, None


# ---------------------------------------------------------------------------
# Step 5：保存 medical_topics + 质量评分
# ---------------------------------------------------------------------------

def _save_topics(
    topics: list[dict],
    articles: list[dict],
    cluster_id: ObjectId,
    representative_id: ObjectId,
    task_id: str | None = None,
    generate_duration_seconds: int | None = None,
) -> list[ObjectId]:
    """对每个主题计算质量分，通过过滤后写入 medical_topics，返回写入的主题 ID 列表。

    Args:
        task_id: 任务ID（可选），如果提供则记录到主题的 task_id 和 task_ids 字段
    """
    article_ids = [a["_id"] for a in articles]
    article_count = len(articles)

    # 构建文章详情快照数组（嵌入到每个 topic，自包含，避免 join）
    article_details = []
    for a in articles:
        detail = {
            "article_id": a["_id"],
            "title": a.get("title", ""),
            "description": a.get("description"),
            "content": a.get("content"),
            "url": a.get("url"),
            "source": a.get("source", ""),
            "source_type": a.get("source_type", ""),
            "published_time": a.get("published_time"),
            "is_representative": (a["_id"] == representative_id),  # 标记代表文章
        }
        article_details.append(detail)

    source_dist: dict[str, int] = {}
    source_type_dist: dict[str, int] = {}
    latest_pub = 0

    for a in articles:
        src = a.get("source", "unknown")
        st = a.get("source_type", "unknown")
        source_dist[src] = source_dist.get(src, 0) + 1
        source_type_dist[st] = source_type_dist.get(st, 0) + 1
        pub = a.get("published_time") or 0
        if pub > latest_pub:
            latest_pub = pub

    inserted_ids: list[ObjectId] = []
    for topic in topics:
        ai_confidence = float(topic.get("ai_confidence", 0.0))
        quality = _compute_quality(
            article_count=article_count,
            source_type_dist=source_type_dist,
            ai_confidence=ai_confidence,
            latest_pub_ms=latest_pub,
        )

        if not quality["is_valid"]:
            logger.info("主题未通过质量过滤: %s | 原因: %s", topic.get("title", "")[:30], quality["reject_reason"])
            # 存档无效主题用于统计有效率（精简字段：不存全文快照，不生成 embedding，
            # 因此不会被去重/向量化/清理等下游消费点选中，也不进 inserted_ids 回写 cluster）
            now = datetime.now(timezone.utc)
            invalid_doc = {
                "is_valid": False,
                "dimension": topic.get("dimension", ""),
                "title": topic.get("title", ""),
                "core_points": topic.get("core_points", []),
                "communication_angle": topic.get("communication_angle", ""),
                "ai_confidence": ai_confidence,
                "cluster_id": cluster_id,
                "article_ids": article_ids,
                "article_count": article_count,
                "quality": quality,  # 含 reject_reason / grade / score
                "ai_model": ai_client.MODEL_MAIN,
                "analyzed_time": now,
                "created_time": now,
                "updated_time": now,
                "generate_duration_seconds": generate_duration_seconds
            }
            if task_id:
                invalid_doc["task_id"] = task_id
                invalid_doc["task_ids"] = [task_id]
            MedicalTopicsCollection.insert_one(invalid_doc)
            continue

        # 与近72小时已有线索去重/合并
        duplicate_topic_id = _is_duplicate_topic(topic.get("title", ""), topic.get("core_points", []))
        if duplicate_topic_id:
            # 合并文章到已有主题
            _merge_articles_to_topic(
                duplicate_topic_id,
                article_ids,
                article_details,
                cluster_id,
                task_id=task_id,  # 传入 task_id
            )
            logger.info("主题重复，已合并文章到已有主题: %s", topic.get("title", "")[:40])
            # 记录合并关系到当前 cluster
            inserted_ids.append(duplicate_topic_id)
            continue

        now = datetime.now(timezone.utc)
        doc = {
            "is_valid": True,
            "dimension": topic.get("dimension", ""),
            "priority": topic.get("priority", 1),
            "title": topic.get("title", ""),
            "core_points": topic.get("core_points", []),
            "communication_angle": topic.get("communication_angle", ""),
            "dimensions": topic.get("dimensions", {}),
            "medical_anchors": topic.get("medical_anchors", {}),
            "mapping_path": topic.get("mapping_path", []),
            "ai_confidence": ai_confidence,
            "cluster_id": cluster_id,
            "article_ids": article_ids,
            "articles": article_details,  # 嵌入完整文章详情快照
            "representative_article_id": representative_id,
            "article_count": article_count,
            "source_distribution": source_dist,
            "source_type_distribution": source_type_dist,
            "quality": quality,
            "evidence": {"articles": article_ids, "literature": [], "user_signals": []},
            "ai_model": ai_client.MODEL_MAIN,
            "analyzed_time": now,
            "created_time": now,
            "updated_time": now,
            "generate_duration_seconds": generate_duration_seconds
        }

        # 如果有 task_id，记录任务来源
        if task_id:
            doc["task_id"] = task_id          # 最新的任务ID
            doc["task_ids"] = [task_id]       # 任务ID列表（初始只有一个）

        result = MedicalTopicsCollection.insert_one(doc)
        inserted_ids.append(result.inserted_id)
        logger.info("新增主题: %s（质量: %s）", doc["title"][:40], quality["grade"])

    return inserted_ids


# ---------------------------------------------------------------------------
# 质量评分
# ---------------------------------------------------------------------------

def _compute_quality(
    article_count: int,
    source_type_dist: dict[str, int],
    ai_confidence: float,
    latest_pub_ms: int,
) -> dict:
    """计算综合质量分，返回 quality 字段结构。"""
    # 政策类判断：source_type_distribution 中只有 gov
    is_authority = (
        len(source_type_dist) == 1
        and source_type_dist.get("gov", 0) > 0
    )

    # 硬性过滤
    reject_reason = None
    if ai_confidence < 0.6:  # 0.5 → 0.6，提高 AI 置信度要求
        reject_reason = f"ai_confidence={ai_confidence:.2f} < 0.6"

    if reject_reason:
        return {"is_valid": False, "reject_reason": reject_reason, "score": 0.0, "grade": "D"}

    # 各维度得分
    diversity_score = min(len(source_type_dist) / 4, 1.0)

    # 时效性：7天内线性衰减
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    age_days = (now_ms - latest_pub_ms) / (1000 * 86400) if latest_pub_ms else 7
    timeliness_score = max(0.0, 1.0 - age_days / 7)

    # 文章数量：对数缩放，20篇满分
    volume_score = min(math.log(article_count + 1) / math.log(21), 1.0)

    detail = {
        "diversity_score": round(diversity_score, 3),
        "ai_confidence": round(ai_confidence, 3),
        "timeliness_score": round(timeliness_score, 3),
        "volume_score": round(volume_score, 3),
    }

    score = sum(detail[k] * QUALITY_WEIGHTS[k] for k in QUALITY_WEIGHTS)
    score = round(score, 3)

    # 政策类小样本（< 3篇）：降低质量阈值，只要 ai_confidence >= 0.6 就放行
    # 理由：政策公告本身就是高价值内容，不应用"热度"指标衡量
    # 适用于：1篇或2篇纯政策类文章的 cluster
    if is_authority and article_count < 3:
        if score >= 0.3:
            grade = "C"  # 强制提升到 C 级，确保通过
        elif score >= 0.8:
            grade = "A"
        elif score >= 0.6:
            grade = "B"
        elif score >= 0.4:
            grade = "C"
        else:
            grade = "D"
    else:
        # 常规评分
        if score >= 0.8:
            grade = "A"
        elif score >= 0.6:
            grade = "B"
        elif score >= 0.4:
            grade = "C"
        else:
            grade = "D"

    buzz = round((diversity_score * 0.4 + timeliness_score * 0.4 + volume_score * 0.2), 3)
    credibility = round(ai_confidence, 3)  # 直接使用 ai_confidence 作为可信度

    return {
        "is_valid": grade != "D",
        "reject_reason": None if grade != "D" else f"quality_score={score} < 0.4" + (" (政策类已降低阈值)" if is_authority else ""),
        "score": score,
        "grade": grade,
        "buzz_score": buzz,
        "credibility_score": credibility,
        "detail": detail,
    }


# ---------------------------------------------------------------------------
# 线索去重
# ---------------------------------------------------------------------------

def _is_duplicate_topic(title: str, core_points: list[str]) -> ObjectId | None:
    """
    检查近期是否已有相似线索。
    用 title + core_points 拼接后做向量相似度检索。

    双重时间限制：
      - updated_time 在 DEDUP_WINDOW_HOURS 内：使持续更新的热点主题能持续参与去重，
        避免持续发酵的医学事件被拆分成多个主题。
      - created_time 在 DEDUP_MAX_TOPIC_AGE_DAYS 内：设创建时间硬上限，让老主题"退休"，
        防止老主题靠 updated_time 不断刷新而永久吸附新文章。

    Returns:
        如果找到重复主题，返回其 _id；否则返回 None。
    """
    text = title + " " + " ".join(core_points)
    query_vec = vector_4b(text)
    if not query_vec:
        # 查询向量生成失败：无法去重，降级为"非重复"，让主题作为新线索插入，
        # 比让整个 cluster 挖掘崩溃更安全（漏一次去重可后续合并）。
        logger.warning("去重查询向量生成失败，跳过去重")
        return None

    now = datetime.now(timezone.utc)
    updated_cutoff = now - timedelta(hours=DEDUP_WINDOW_HOURS)
    created_cutoff = now - timedelta(days=DEDUP_MAX_TOPIC_AGE_DAYS)
    recent_topics = list(
        MedicalTopicsCollection.find(
            {
                "updated_time": {"$gte": updated_cutoff},
                "created_time": {"$gte": created_cutoff},  # 硬上限：老主题不再参与去重
                "embedding": {"$exists": True},
            },
            {"_id": 1, "embedding": 1},
        )
    )

    if not recent_topics:
        return None

    # 余弦相似度：两边都先归一化，取最相似的一条，达到阈值才算重复
    query = np.asarray(query_vec, dtype=np.float32)
    query = query / (np.linalg.norm(query) + 1e-9)
    candidates = np.asarray([t["embedding"] for t in recent_topics], dtype=np.float32)
    norms = np.linalg.norm(candidates, axis=1, keepdims=True)
    candidates = candidates / np.where(norms == 0, 1e-9, norms)
    scores = candidates @ query
    best = int(np.argmax(scores))
    if scores[best] < DEDUP_SIMILARITY:
        return None
    return recent_topics[best]["_id"]


def _merge_articles_to_topic(
    topic_id: ObjectId,
    new_article_ids: list[ObjectId],
    new_article_details: list[dict],
    new_cluster_id: ObjectId,
    task_id: str | None = None,
) -> None:
    """
    将新 cluster 的文章合并到已有主题中，并重新计算质量评分。

    Args:
        topic_id: 已有主题的 _id
        new_article_ids: 新 cluster 的文章 ID 列表
        new_article_details: 新 cluster 的文章详情列表
        new_cluster_id: 新 cluster 的 _id
        task_id: 任务ID（可选），如果提供则添加到主题的 task_ids
    """
    # 读取已有主题
    existing_topic = MedicalTopicsCollection.find_one({"_id": topic_id})
    if not existing_topic:
        logger.warning("主题 %s 不存在，跳过合并", topic_id)
        return

    # 合并文章 ID（去重）
    existing_article_ids = set(existing_topic.get("article_ids", []))
    new_article_ids_set = set(new_article_ids)
    truly_new_ids = new_article_ids_set - existing_article_ids

    if not truly_new_ids:
        logger.info("主题 %s 没有新文章需要合并", topic_id)
        return

    merged_article_ids = list(existing_article_ids | new_article_ids_set)

    # 合并文章详情（去重）
    existing_articles_map = {a["article_id"]: a for a in existing_topic.get("articles", [])}
    for detail in new_article_details:
        if detail["article_id"] not in existing_articles_map:
            existing_articles_map[detail["article_id"]] = detail

    merged_articles = list(existing_articles_map.values())
    merged_count = len(merged_articles)

    # 重新计算来源分布和质量评分
    source_dist: dict[str, int] = {}
    source_type_dist: dict[str, int] = {}
    latest_pub = 0

    for a in merged_articles:
        src = a.get("source", "unknown")
        st = a.get("source_type", "unknown")
        source_dist[src] = source_dist.get(src, 0) + 1
        source_type_dist[st] = source_type_dist.get(st, 0) + 1
        pub = a.get("published_time") or 0
        if pub > latest_pub:
            latest_pub = pub

    ai_confidence = existing_topic.get("ai_confidence", 0.0)

    quality = _compute_quality(
        article_count=merged_count,
        source_type_dist=source_type_dist,
        ai_confidence=ai_confidence,
        latest_pub_ms=latest_pub,
    )

    # 合并 cluster_id（支持一个主题对应多个 cluster）
    existing_cluster_ids = existing_topic.get("cluster_ids", [])
    if not existing_cluster_ids:
        # 兼容旧数据：如果没有 cluster_ids，用 cluster_id 初始化
        existing_cluster_ids = [existing_topic.get("cluster_id")]

    if new_cluster_id not in existing_cluster_ids:
        existing_cluster_ids.append(new_cluster_id)

    now = datetime.now(timezone.utc)
    # 准备更新字段
    update_fields = {
        "article_ids": merged_article_ids,
        "articles": merged_articles,
        "article_count": merged_count,
        "source_distribution": source_dist,
        "source_type_distribution": source_type_dist,
        "quality": quality,
        "cluster_ids": existing_cluster_ids,  # 记录所有相关 cluster
        "updated_time": now,
    }

    # 如果有 task_id，更新任务来源字段
    if task_id:
        update_fields["task_id"] = task_id  # 更新为最新的 task_id

        # 将 task_id 添加到 task_ids 数组（去重）
        existing_task_ids = existing_topic.get("task_ids", [])
        if task_id not in existing_task_ids:
            existing_task_ids.append(task_id)
        update_fields["task_ids"] = existing_task_ids

    # 更新主题
    MedicalTopicsCollection.update_one(
        {"_id": topic_id},
        {"$set": update_fields},
    )

    logger.info(
        "主题 %s 合并 %d 篇新文章，总数: %d → %d，质量: %s → %s",
        topic_id,
        len(truly_new_ids),
        len(existing_article_ids),
        merged_count,
        existing_topic.get("quality", {}).get("grade", "?"),
        quality["grade"],
    )

# ---------------------------------------------------------------------------
# 外部调用接口：挖掘单个 cluster
# ---------------------------------------------------------------------------

def analyze_single_cluster(
    cluster_id,
    task_keyword: str | None = None,
    allow_small_cluster: bool = False,
    task_id: str | None = None,
    force_reanalyze: bool = False,
):
    """
    挖掘单个指定的 cluster（供外部调用）
    Args:
        cluster_id: cluster ID (ObjectId 或字符串)
        task_keyword: 任务关键词（可选），用于引导AI更聚焦在特定主题上
        allow_small_cluster: 是否允许挖掘小于3篇的 cluster（用于一次性任务）
        task_id: 任务ID（可选），用于标记主题来源任务
        force_reanalyze: 是否忽略 analyzed 状态强制重新挖掘
    Returns:
        新增的主题数
    """
    if isinstance(cluster_id, str):
        cluster_id = ObjectId(cluster_id)

    # 获取 cluster
    cluster = EventClustersCollection.find_one({"_id": cluster_id})

    if not cluster:
        logger.warning(f"Cluster {cluster_id} 不存在")
        return 0

    # 检查状态
    if cluster.get("analysis_status") == "analyzed" and not force_reanalyze:
        logger.info(f"Cluster {cluster_id} 已经挖掘过")
        return 0

    if cluster.get("analysis_status") == "analyzed" and force_reanalyze:
        logger.info(f"Cluster {cluster_id} 已经挖掘过，本次强制重新挖掘")

    # 挖掘
    log_parts = [f"挖掘单个 cluster: {cluster_id}"]
    if task_keyword:
        log_parts.append(f"（任务关键词: {task_keyword}）")
    if allow_small_cluster:
        log_parts.append("（允许小 cluster）")
    if task_id:
        log_parts.append(f"（任务ID: {task_id}）")
    logger.info("".join(log_parts))

    try:
        topic_count = _process_cluster(cluster, task_keyword=task_keyword, allow_small_cluster=allow_small_cluster, task_id=task_id)
        logger.info(f"Cluster {cluster_id} 挖掘完成，生成 {topic_count} 个主题")
        return topic_count
    except Exception as e:
        logger.error(f"Cluster {cluster_id} 挖掘失败: {e}", exc_info=True)
        return 0
