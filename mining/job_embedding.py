"""
Embedding 生成 Job

职责：
  为 status=raw 的文章生成向量，更新为 status=embedded。
  为 medical_topics 生成向量，用于线索去重。

调度频率：每 15 分钟（与采集频率对齐）

说明：
  向量模型为线上 qwen3-4b（2560 维），通过 utils.embedding 调用远程 HTTP 接口。
  每次 run 会循环处理，直到没有待处理数据为止，避免单批积压。
  向量生成失败的条目会被跳过（不写 embedding），文章回滚为 raw 待下次重试。
"""

import hashlib
from datetime import datetime, timedelta, timezone

from pymongo import UpdateOne

from utils import vector_4b_batch
from services.mongodb import (
    craw_articles_collection as ArticleCollection,
    medical_topics_collection as MedicalTopicsCollection,
)
from loggers import logger

# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

BATCH_SIZE = 50          # 每批送入模型的文本数
MAX_BATCHES_PER_RUN = 10  # 单次 run 最多处理的批数，防止异常情况下死循环
EMBEDDING_MODEL = "qwen3-4B"

# 用于聚类的文本长度上限。
# 聚类只需判断"是否同一件事"，标题 + 一段正文即可；
# 过长的正文（如知乎长帖）会稀释核心事件信号，反而降低聚类准确度。
MAX_BODY_CHARS = 800     # 正文（description/content）截断长度
MAX_TEXT_CHARS = 900     # 最终文本（title + body）整体上限

EMBEDDING_WINDOW_DAYS = 7    # 取7天内的文章向量化
TOPIC_EMBEDDING_WINDOW_DAYS = 7  # 为7天内的主题生成向量（与清理窗口对齐）

# ---------------------------------------------------------------------------
# 主入口
# ---------------------------------------------------------------------------

def run() -> None:
    logger.info("=== Embedding 生成 Job 开始 ===")

    topic_count = _process_medical_topics()
    logger.info("处理 medical_topics 累计: %d 条", topic_count)

    article_count = _process_craw_articles()
    logger.info("处理 craw_articles 累计: %d 篇", article_count)

    logger.info("=== Embedding 生成 Job 完成 ===")


# ---------------------------------------------------------------------------
# 文本构造
# ---------------------------------------------------------------------------

def _build_article_text(article: dict) -> str:
    """
    构造文章用于向量化（聚类）的文本。

    设计原则：不按来源硬编码，用一套统一规则覆盖各来源的差异。

    各来源数据形态差异：
      - 微博：title 即全文，content 与 title 重复，无 description
      - 百度：短 title + 半截 description（带省略号），无 content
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


def _build_topic_text(topic: dict) -> str:
    """构造主题用于去重检索的文本：标题 + 核心要点。"""
    title = (topic.get("title") or "").strip()
    points = topic.get("core_points") or []
    text = (title + " " + " ".join(points)).strip()
    return text[:MAX_TEXT_CHARS]


# ---------------------------------------------------------------------------
# Step 1：为 craw_articles 生成向量
# ---------------------------------------------------------------------------

def _process_craw_articles() -> int:
    """
    循环批量处理 status=raw 的文章，生成向量后更新为 embedded。

    使用原子更新避免与 oneshot 任务并发冲突：
    1. 先批量查询候选文章ID
    2. 逐个原子性地将 status 从 "raw" 改为 "embedding_processing"（只有一个任务能成功）
    3. 生成向量后更新为 "embedded"
    4. 失败时回滚为 "raw"

    Returns:
        本次 run 处理的文章总数
    """
    total = 0

    cutoff_ms = int(
        (datetime.now(timezone.utc) - timedelta(days=EMBEDDING_WINDOW_DAYS)).timestamp() * 1000
    )
    for _ in range(MAX_BATCHES_PER_RUN):
        # 步骤 1: 查询候选文章ID
        candidate_ids = [
            doc["_id"] for doc in ArticleCollection.find(
                {"status": "raw", "embedding": {"$exists": False}, "published_time": {"$gte": cutoff_ms}},
                {"_id": 1}
            ).limit(BATCH_SIZE * 2)  # 多查一些，因为可能被其他任务抢占
        ]

        if not candidate_ids:
            break

        # 步骤 2: 原子性地标记为 processing（避免并发冲突）
        articles = []
        article_ids = []

        for article_id in candidate_ids:
            updated = ArticleCollection.find_one_and_update(
                {"_id": article_id, "status": "raw"},  # 只更新 status=raw 的
                {"$set": {"status": "embedding_processing"}},
                projection={"_id": 1, "title": 1, "description": 1, "content": 1},
                return_document=True
            )
            if updated:
                articles.append(updated)
                article_ids.append(article_id)

            # 达到批量大小就停止
            if len(articles) >= BATCH_SIZE:
                break

        if not articles:
            logger.info("没有可处理的文章（可能被其他任务抢占）")
            break

        logger.info("craw_articles 原子锁定 %d 篇文章，开始生成向量", len(articles))

        texts = [_build_article_text(a) for a in articles]

        try:
            embeddings = vector_4b_batch(texts)
        except Exception:
            logger.exception("批量生成文章向量失败，回滚状态")
            # 失败时回滚为 raw，允许下次重试
            ArticleCollection.update_many(
                {"_id": {"$in": article_ids}},
                {"$set": {"status": "raw"}}
            )
            break

        now = datetime.now(timezone.utc)
        # embeddings 与 articles 等长且顺序一致，失败位置为 None：跳过不写 embedding，
        # 保持 embedding_processing 状态，等下次 run 重试（避免写入空向量污染聚类）。
        ops = [
            UpdateOne(
                {"_id": article["_id"]},
                {
                    "$set": {
                        "embedding": embeddings[i],
                        "embedding_model": EMBEDDING_MODEL,
                        "embedding_time": now,
                        "status": "embedded",
                    }
                },
            )
            for i, article in enumerate(articles)
            if embeddings[i] is not None
        ]

        failed = len(articles) - len(ops)
        if failed:
            # 失败的文章回滚为 raw，允许下次 run 重新向量化
            failed_ids = [
                articles[i]["_id"] for i in range(len(articles)) if embeddings[i] is None
            ]
            ArticleCollection.update_many(
                {"_id": {"$in": failed_ids}},
                {"$set": {"status": "raw"}}
            )
            logger.warning("本批 %d 篇文章向量生成失败，已回滚为 raw 待重试", failed)

        if not ops:
            logger.warning("本批无成功向量，跳过写入")
            continue

        result = ArticleCollection.bulk_write(ops, ordered=False)
        total += result.modified_count
        logger.info("本批已更新 %d 篇文章状态为 embedded", result.modified_count)

        # 不足一批说明已取空，提前结束
        if len(articles) < BATCH_SIZE:
            break

    return total


# ---------------------------------------------------------------------------
# Step 2：为 medical_topics 生成向量
# ---------------------------------------------------------------------------

def _process_medical_topics() -> int:
    """
    循环批量为尚未生成向量的 medical_topics 生成向量，用于后续去重。

    只为 updated_time 在 10 天内的主题生成向量，避免为已清理的旧主题重复生成。

    Returns:
        本次 run 处理的主题总数
    """
    total = 0

    # 只为最近 10 天内的主题生成向量（与清理窗口对齐）
    cutoff = datetime.now(timezone.utc) - timedelta(days=TOPIC_EMBEDDING_WINDOW_DAYS)

    for _ in range(MAX_BATCHES_PER_RUN):
        topics = list(
            MedicalTopicsCollection.find(
                {
                    "embedding": {"$exists": False},
                    "is_valid": {"$ne": False},  # 排除无效主题，不为其生成向量（避免污染去重）
                    "updated_time": {"$gte": cutoff}  # 只处理最近的主题
                },
                {"_id": 1, "title": 1, "core_points": 1},
            ).limit(BATCH_SIZE)
        )

        if not topics:
            break

        logger.info("medical_topics 获取到 %d 条主题，开始生成向量", len(topics))

        texts = [_build_topic_text(t) for t in topics]

        try:
            embeddings = vector_4b_batch(texts)
        except Exception:
            logger.exception("批量生成主题向量失败，终止本批")
            break

        now = datetime.now(timezone.utc)
        # embeddings 失败位置为 None：跳过不写，该主题下次 run 会再次被查出并重试。
        ops = [
            UpdateOne(
                {"_id": topic["_id"]},
                {
                    "$set": {
                        "embedding": embeddings[i],
                        "embedding_model": EMBEDDING_MODEL,
                        "embedding_time": now,
                    }
                },
            )
            for i, topic in enumerate(topics)
            if embeddings[i] is not None
        ]

        failed = len(topics) - len(ops)
        if failed:
            logger.warning("本批 %d 条主题向量生成失败，下次 run 重试", failed)

        if not ops:
            logger.warning("本批无成功向量，跳过写入")
            continue

        result = MedicalTopicsCollection.bulk_write(ops, ordered=False)
        total += result.modified_count
        logger.info("本批已更新 %d 条主题向量", result.modified_count)

        if len(topics) < BATCH_SIZE:
            break

    return total


# ---------------------------------------------------------------------------
# 工具函数：计算 content_hash
# ---------------------------------------------------------------------------

def compute_content_hash(title: str, description: str) -> str:
    """
    计算文章的内容哈希，用于完全重复去重。

    Args:
        title: 文章标题
        description: 文章摘要

    Returns:
        SHA256 哈希值（16进制字符串）
    """
    text = (title or "") + (description or "")
    return hashlib.sha256(text.encode("utf-8")).hexdigest()