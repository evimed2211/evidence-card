"""
数据清理 Job

职责：
  清理旧数据的 embedding 字段，释放存储空间。
  清理规则：
    - medical_topics: updated_time 在 10 天之前的 embedding 字段
    - raw_articles: collected_time 在 10 天之前的 embedding 字段

调度频率：每天 00:00

说明：
  - medical_topics 去重窗口是 7 天（基于 updated_time），清理 10 天前的数据是安全的
  - raw_articles 聚类窗口是 3 天、合并窗口是 7 天（基于 collected_time），清理 10 天前的数据是安全的
"""

from datetime import datetime, timedelta, timezone
from services.mongodb import (
    craw_articles_collection as ArticleCollection,
    medical_topics_collection as MedicalTopicsCollection,
)
from loggers import logger

# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

CLEANUP_WINDOW_DAYS = 10  # 清理 10 天之前的 embedding（去重窗口是 7 天，留 3 天余量）

# ---------------------------------------------------------------------------
# 主入口
# ---------------------------------------------------------------------------

def run() -> None:
    logger.info("=== 数据清理 Job 开始 ===")

    topic_count = _cleanup_old_topic_embeddings()
    article_count = _cleanup_old_article_embeddings()

    logger.info("=== 数据清理 Job 完成，清理主题数: %d，清理文章数: %d ===", topic_count, article_count)


def _cleanup_old_topic_embeddings() -> int:
    """
    清理旧主题的 embedding 字段。

    清理规则：
      - updated_time 在 10 天之前的主题
      - 有 embedding 字段的主题

    为什么基于 updated_time：
      - 去重检测基于 updated_time 判断是否在窗口内（7天）
      - 只有长期不更新的主题（updated_time > 10天）才会被清理
      - 持续活跃的主题（updated_time 很新）会保留 embedding 用于去重

    例如：
      - 主题 A：created_time=15天前，updated_time=昨天（最近合并了新文章）
        → 会参与去重（updated_time < 7天），不会被清理（updated_time < 10天）✓
      - 主题 B：created_time=15天前，updated_time=15天前（长期无更新）
        → 不参与去重（updated_time > 7天），会被清理（updated_time > 10天）✓

    Returns:
        清理的主题数量
    """
    cutoff = datetime.now(timezone.utc) - timedelta(days=CLEANUP_WINDOW_DAYS)

    # 先统计符合条件的数量
    count = MedicalTopicsCollection.count_documents({
        "updated_time": {"$lt": cutoff},
        "embedding": {"$exists": True}
    })

    if count == 0:
        logger.info("没有需要清理的 embedding 数据")
        return 0

    logger.info("找到 %d 个主题的 embedding 需要清理（updated_time < %s）",
               count, cutoff.strftime("%Y-%m-%d %H:%M:%S"))

    # 执行清理（清理三个字段：embedding, embedding_model, embedding_time）
    result = MedicalTopicsCollection.update_many(
        {
            "updated_time": {"$lt": cutoff},
            "embedding": {"$exists": True}
        },
        {
            "$unset": {
                "embedding": "",
                "embedding_model": "",
                "embedding_time": ""
            }
        }
    )

    logger.info("成功清理 %d 个主题的 embedding 相关字段（embedding, embedding_model, embedding_time）", result.modified_count)

    return result.modified_count


def _cleanup_old_article_embeddings() -> int:
    """
    清理旧文章的 embedding 字段。

    清理规则：
      - collected_time 在 10 天之前的文章
      - 有 embedding 字段的文章

    为什么基于 collected_time：
      - 聚类窗口是 3 天（基于 collected_time）
      - 合并窗口是 7 天（基于 collected_time）
      - 超过 10 天的文章不再参与聚类和合并，embedding 可以清理

    Returns:
        清理的文章数量
    """
    # collected_time 是毫秒时间戳
    cutoff_ms = int(
        (datetime.now(timezone.utc) - timedelta(days=CLEANUP_WINDOW_DAYS)).timestamp() * 1000
    )

    # 先统计符合条件的数量
    count = ArticleCollection.count_documents({
        "collected_time": {"$lt": cutoff_ms},
        "embedding": {"$exists": True}
    })

    if count == 0:
        logger.info("没有需要清理的文章 embedding 数据")
        return 0

    cutoff_dt = datetime.fromtimestamp(cutoff_ms / 1000, tz=timezone.utc)
    logger.info("找到 %d 篇文章的 embedding 需要清理（collected_time < %s）",
               count, cutoff_dt.strftime("%Y-%m-%d %H:%M:%S"))

    # 执行清理（清理三个字段：embedding, embedding_model, embedding_time）
    result = ArticleCollection.update_many(
        {
            "collected_time": {"$lt": cutoff_ms},
            "embedding": {"$exists": True}
        },
        {
            "$unset": {
                "embedding": "",
                "embedding_model": "",
                "embedding_time": ""
            }
        }
    )

    logger.info("成功清理 %d 篇文章的 embedding 相关字段（embedding, embedding_model, embedding_time）", result.modified_count)

    return result.modified_count