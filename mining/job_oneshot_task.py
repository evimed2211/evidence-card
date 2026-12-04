"""
指定主题任务处理器（简化版 - 主动触发）

功能：
1. 从 craw_search_task 表中获取 task_type==oneshot 且 status==crawled 的任务
2. 取出 article_ids（要处理的文章列表）
3. 主动触发向量化和聚类（不等待）
4. 等待挖掘完成
5. 收集结果，更新任务状态为 completed
"""
from typing import Any
import numpy as np
from mining import job_embedding
from utils import vector_4b, vector_4b_batch
from services.trace_logger import log_trace, SYSTEM_CLUE
from pymongo import ReturnDocument, UpdateOne
from datetime import datetime, timezone
from bson import ObjectId

from services.mongodb import (
    craw_articles_collection as ArticleCollection,
    event_clusters_collection as EventClustersCollection,
    medical_topics_collection as MedicalTopicsCollection,
    craw_search_task_collection as SearchTaskCollection,
)
from loggers import logger

# 配置项
RELEVANCE_FILTER_THRESHOLD = 0.30  # 相关性过滤阈值（0-1），可通过环境变量覆盖


# ---------------------------------------------------------------------------
# 相关性过滤
# ---------------------------------------------------------------------------

def filter_relevant_articles(articles: list[dict], task_keyword: str, threshold: float = RELEVANCE_FILTER_THRESHOLD,
                             search_terms: list[str] | None = None) -> list[dict]:
    """
    过滤与任务关键词相关的文章
    强制关键词匹配：文章标题或内容必须包含任务关键词（大小写不敏感）

    Args:
        articles: 文章列表
        task_keyword: 任务关键词
        threshold: 保留参数以保持接口兼容，但不再使用
        search_terms: 多检索词（定向选题方向任务）。传了就「命中任一检索词即保留」，
                      带空格的检索词（如「亚健康 肠道菌群」）要求每个词都出现。
                      不传则只按 task_keyword 匹配，与改造前一致。

    Returns:
        包含关键词的文章列表
    """
    if not articles:
        return []

    # 匹配规则：每条规则是一组必须同时出现的词
    rules: list[list[str]] = []
    if search_terms:
        for term in list(search_terms) + [task_keyword or ""]:
            tokens = [t for t in str(term).strip().lower().split() if t]
            if tokens and tokens not in rules:
                rules.append(tokens)
    elif task_keyword and task_keyword.strip():
        # 老逻辑：整个关键词作为一个子串匹配，不拆分
        rules.append([task_keyword.strip().lower()])

    if not rules:
        logger.warning("任务关键词为空，跳过相关性过滤")
        return articles

    keyword_matched_articles = []

    for article in articles:
        title = article.get("title", "").lower()
        description = article.get("description", "").lower()
        content = article.get("content", "").lower()
        text = f"{title}\n{content}"

        # 检查标题或内容中是否命中任一规则
        if any(all(tok in text for tok in rule) for rule in rules):
            keyword_matched_articles.append(article)

    logger.info(
        f"关键词匹配过滤: {len(articles)} → {len(keyword_matched_articles)} 篇 "
        f"(关键词: {task_keyword}，检索词 {len(rules)} 组)"
    )

    if not keyword_matched_articles:
        logger.warning(f"没有文章包含关键词 '{task_keyword}'")
        return []

    return keyword_matched_articles


# ---------------------------------------------------------------------------
# 主处理流程
# ---------------------------------------------------------------------------

def process_oneshot_tasks():
    """
    处理一次性任务的主入口（定时任务调用）

    流程：
    1. 找到 status=crawled 的任务
    2. 原子性地将任务状态改为 processing（避免并发重复处理）
    3. 检查 article_ids 中的文章状态
    4. 主动触发向量化/聚类
    5. 等待挖掘完成
    6. 收集结果，更新任务状态
    """
    # 1. 找到待处理的任务，使用 findAndModify 原子性地修改状态
    # 这样可以避免多个并发任务同时处理同一个任务

    # 逐个获取并锁定任务
    processed_count = 0
    max_batch = 5  # 每次最多处理10个任务

    for _ in range(max_batch):
        # 使用 find_one_and_update 原子性地获取并锁定任务
        task = SearchTaskCollection.find_one_and_update(
            {
                "task_type": "oneshot",
                "status": "crawled"
            },
            {
                "$set": {
                    "status": "processing",
                    "processing_start_time": datetime.utcnow()
                }
            },
            return_document=True  # 返回更新后的文档
        )

        if not task:
            # 没有更多待处理的任务
            break

        processed_count += 1

        try:
            process_single_task(task)
        except Exception as e:
            logger.error(f"处理任务 {task['_id']} 失败: {e}", exc_info=True)
            # 失败时将状态改回 crawled，允许重试
            SearchTaskCollection.update_one(
                {"_id": task["_id"]},
                {
                    "$set": {
                        "status": "crawled",
                        "error_message": str(e),
                        "error_time": datetime.utcnow()
                    }
                }
            )

    if processed_count > 0:
        logger.info(f"本次处理了 {processed_count} 个 oneshot 任务")


def process_oneshot_task_by_id(task_id: str) -> dict:
    """原子领取并处理指定 task_id 的 crawled 任务。"""
    task = SearchTaskCollection.find_one_and_update(
        {
            "$or": [
                {"_id": task_id},
                {"task_id": task_id},
            ],
            "task_type": "oneshot",
            "status": "crawled",
        },
        {
            "$set": {
                "status": "processing",
                "processing_start_time": datetime.utcnow(),
            }
        },
        return_document=ReturnDocument.AFTER,
    )

    if not task:
        return {
            "success": False,
            "task_id": task_id,
            "error": "任务不存在、不是 crawled 状态，或已被其他线程领取",
        }

    claimed_task_id = task["_id"]
    try:
        process_single_task(task)
    except Exception as exc:
        logger.error("处理指定任务 %s 失败: %s", task_id, exc, exc_info=True)
        SearchTaskCollection.update_one(
            {"_id": claimed_task_id},
            {
                "$set": {
                    "status": "crawled",
                    "error_message": str(exc),
                    "error_time": datetime.utcnow(),
                }
            },
        )
        return {
            "success": False,
            "task_id": task_id,
            "error": str(exc),
        }

    final_task = SearchTaskCollection.find_one({"_id": claimed_task_id})
    final_status = final_task.get("status") if final_task else "unknown"
    success = final_status in {"completed", "completed_empty"}
    result = {
        "success": success,
        "task_id": task_id,
        "status": final_status,
    }
    if not success:
        result["error"] = f"任务处理结束，但最终状态为 {final_status}"
    return result


def process_single_task(task: dict):
    """
    处理单个任务

    Args:
        task: 任务文档
    """
    task_id = task["_id"]
    keyword = task.get("keyword", "")
    article_ids = task.get("article_ids", [])
    # 定向选题方向任务：多检索词做相关性过滤，方向定义做语义排序锚点
    search_terms = (task.get("search_params") or {}).get("search_terms") or []
    semantic_anchor = task.get("direction_definition") or keyword

    # 记录任务开始
    log_trace(
        str(task_id),
        SYSTEM_CLUE,
        f"开始分析已采集资讯（共 {len(article_ids)} 篇），准备挖掘医学线索",
    )

    if not article_ids:
        logger.warning(f"任务 {task_id} ({keyword}) 没有文章，跳过")
        mark_task_empty(task_id, "no_articles")
        return

    logger.info(f"处理任务 {task_id} ({keyword})，共 {len(article_ids)} 篇文章")

    # 步骤 1: 检查文章状态
    articles = list(ArticleCollection.find({
        "_id": {"$in": [aid for aid in article_ids]}
    }))

    if not articles:
        logger.warning(f"任务 {task_id} 找不到文章，跳过")
        mark_task_empty(task_id, "articles_not_found")
        return

    # 统计状态
    total = len(articles)

    # 步骤 2: 先做纯内存关键词相关性过滤，再只对候选文章做远程向量化（避免为无关文章浪费 embedding 耗时）
    relevant_articles = filter_relevant_articles(
        articles,
        task_keyword=keyword,
        threshold=RELEVANCE_FILTER_THRESHOLD,
        search_terms=search_terms,
    )

    if relevant_articles:
        candidate_articles = relevant_articles
        filtered_article_ids = [a["_id"] for a in relevant_articles]
        SearchTaskCollection.update_one(
            {"_id": task_id},
            {
                "$set": {
                    "filtered_article_ids": filtered_article_ids,
                    "filtered_article_count": len(filtered_article_ids),
                }
            }
        )
        logger.info(f"任务 {task_id}: 关键词预过滤完成 {total} → {len(relevant_articles)} 篇")
    else:
        # 关键词未命中时仅对前 15 篇兜底向量化（最终只取 top 5），避免全量 50 篇空跑
        candidate_articles = articles[:15]
        logger.warning(
            f"任务 {task_id}: 关键词预过滤无命中，取前 {len(candidate_articles)} 篇做兜底语义筛选"
        )

    raw_articles = [a for a in candidate_articles if a.get("status") == "raw"]
    # 步骤 3: 仅对候选集合中的 RAW 文章触发向量化
    if raw_articles:
        log_trace(
            str(task_id),
            SYSTEM_CLUE,
            f"已初筛 {len(candidate_articles)} 篇相关资讯，正在对其中 {len(raw_articles)} 篇进行语义向量化...",
        )

        logger.info(f"任务 {task_id}: 主动触发向量化，处理 {len(raw_articles)}/{total} 篇 RAW 文章")
        trigger_embedding(raw_articles)
        logger.info(f"任务 {task_id}: 向量化完成，准备选取高相关文章")

        candidate_ids = [a["_id"] for a in candidate_articles]
        candidate_articles = list(ArticleCollection.find({
            "_id": {"$in": candidate_ids}
        }))
    else:
        logger.info(f"任务 {task_id}: 候选文章均已有向量，跳过向量化")

    # 取有 embedding 的候选文章
    articles_with_embedding = [a for a in candidate_articles if a.get("embedding")]

    if not articles_with_embedding:
        logger.warning(f"任务 {task_id}: 没有文章有向量，跳过")
        mark_task_empty(task_id, "no_embedding")
        return

    single_card_mode = task.get("max_cards") == 1
    if not relevant_articles:
        max_articles = min(3 if single_card_mode else 5, len(articles_with_embedding))
    else:
        max_articles = min(3 if single_card_mode else 9, len(articles_with_embedding))

    log_trace(
        str(task_id),
        SYSTEM_CLUE,
        "正在筛选高相关度资讯...",
    )
    top_articles = _select_top_articles_for_mining(articles_with_embedding, semantic_anchor, max_count=max_articles)

    if not top_articles:
        logger.warning(f"任务 {task_id}: 无法选取高相关文章")
        mark_task_empty(task_id, "no_top_articles")
        return

    # 单卡模式只需 1 组挖掘，减少冗余模型调用；多卡/不限量模式保持 3 组并发
    total_count = len(top_articles)
    target_groups = 1 if single_card_mode else 3
    group_size = max(1, (total_count + target_groups - 1) // target_groups)

    article_groups = []
    for i in range(0, total_count, group_size):
        group = top_articles[i:i + group_size]
        if group:
            article_groups.append(group)

    logger.info(f"任务 {task_id}: 选取 {total_count} 篇高相关文章，分成 {len(article_groups)} 组挖掘")
    log_trace(
        str(task_id),
        SYSTEM_CLUE,
        f"已筛选出 {total_count} 篇高相关资讯，分 {len(article_groups)} 组并发挖掘医学线索",
    )

    # 先为每组创建/查找 cluster（数据库操作，串行执行）
    cluster_tasks = []  # [(idx, cluster_id, is_reused), ...]
    for idx, group in enumerate(article_groups, 1):
        single_cluster_id, is_reused = _find_or_create_single_article_cluster(group, task_id=task_id)
        if not single_cluster_id:
            logger.warning(f"任务 {task_id}: 第 {idx} 组创建 cluster 失败，跳过")
            continue
        cluster_tasks.append((idx, single_cluster_id, is_reused))

    # 并发挖掘各个 cluster
    all_cluster_ids = set()
    successful_count = 0

    def _fetch_topic_titles(topic_ids: list) -> list[str]:
        """根据 topic_ids 查出线索标题列表（用于进度日志展示）。"""
        if not topic_ids:
            return []
        topics = MedicalTopicsCollection.find(
            {"_id": {"$in": list(topic_ids)}},
            {"_id": 1, "title": 1},
        )
        return [t.get("title", "") for t in topics if t.get("title")]

    def _process_one_group(idx: int, cluster_id: ObjectId, is_reused: bool) -> tuple[ObjectId | None, int]:
        """处理单个分组，返回 (cluster_id, topic_count)"""
        # 复用的 cluster 且已有主题，直接返回
        if is_reused:
            logger.info(f"任务 {task_id}: 第 {idx} 组复用已有 cluster {cluster_id}")
            cluster = EventClustersCollection.find_one({"_id": cluster_id})
            if cluster and cluster.get("topic_ids"):
                topic_titles = _fetch_topic_titles(cluster["topic_ids"])
                for title in topic_titles:
                    log_trace(str(task_id), SYSTEM_CLUE, f"复用已有线索：{title}")
                logger.info(f"任务 {task_id}: cluster {cluster_id} 已有 {len(cluster['topic_ids'])} 个主题")
                return cluster_id, len(cluster["topic_ids"])
            else:
                log_trace(str(task_id), SYSTEM_CLUE, f"第 {idx} 组资讯未提炼出医学线索，已跳过")
                logger.warning(f"任务 {task_id}: cluster {cluster_id} 没有主题，跳过")
                return None, 0

        # 挖掘这个 cluster
        logger.info(f"任务 {task_id}: 开始挖掘第 {idx} 组的 cluster {cluster_id}")
        from mining import job_mining
        topic_count = job_mining.analyze_single_cluster(
            cluster_id,
            task_keyword=keyword,
            allow_small_cluster=True,
            task_id=task_id,
            force_reanalyze=True,
        )
        if topic_count > 0:
            # 挖掘完成后重新查 cluster 拿 topic_ids，再查出线索标题用于展示
            mined_cluster = EventClustersCollection.find_one({"_id": cluster_id}, {"topic_ids": 1})
            topic_titles = _fetch_topic_titles(mined_cluster.get("topic_ids", []) if mined_cluster else [])
            for title in topic_titles:
                log_trace(str(task_id), SYSTEM_CLUE, f"发现医学线索：{title}")
            logger.info(f"任务 {task_id}: 第 {idx} 组挖掘完成，生成 {topic_count} 个主题")
            return cluster_id, topic_count
        else:
            log_trace(str(task_id), SYSTEM_CLUE, f"第 {idx} 组资讯未提炼出医学线索，已跳过")
            logger.warning(f"任务 {task_id}: 第 {idx} 组挖掘未产生主题")
            return None, 0

    if cluster_tasks:
        from concurrent.futures import ThreadPoolExecutor, as_completed

        # 用线程池并发挖掘（AI 调用是 IO 密集型，线程池有效）
        with ThreadPoolExecutor(max_workers=len(cluster_tasks)) as executor:
            futures = {
                executor.submit(_process_one_group, idx, cid, reused): idx
                for idx, cid, reused in cluster_tasks
            }
            for future in as_completed(futures):
                idx = futures[future]
                try:
                    result_cluster_id, topic_count = future.result()
                    if result_cluster_id:
                        all_cluster_ids.add(result_cluster_id)
                        successful_count += 1
                except Exception as e:
                    logger.error(f"任务 {task_id}: 第 {idx} 组挖掘异常: {e}", exc_info=True)

    # 检查是否至少有一个成功
    if successful_count == 0:
        logger.warning(f"任务 {task_id}: 所有分组都未产生主题")
        mark_task_empty(task_id, "no_topics_generated")
        return

    logger.info(f"任务 {task_id}: 成功处理 {successful_count}/{len(article_groups)} 组")

    # 收集结果
    cluster_ids = all_cluster_ids

    # 步骤 4: 收集结果
    topic_ids = []

    # 从 cluster 收集线索
    if cluster_ids:
        clusters = list(EventClustersCollection.find({
            "_id": {"$in": list(cluster_ids)}
        }, {"_id": 1, "topic_ids": 1}))

        for cluster in clusters:
            topic_ids.extend(cluster.get("topic_ids", []))

    # 步骤 5: 更新任务状态
    if topic_ids:
        SearchTaskCollection.update_one(
            {"_id": task_id},
            {
                "$set": {
                    "status": "completed",
                    "topic_ids": topic_ids,
                    "topic_count": len(topic_ids),
                    "completed_time": datetime.utcnow(),
                    "stats": {
                        "total_articles": total,
                        "filtered_articles": len(top_articles),
                        "total_clusters": len(cluster_ids),
                        "total_topics": len(topic_ids)
                    }
                }
            }
        )

        log_trace(
            str(task_id),
            SYSTEM_CLUE,
            f"线索挖掘完成，共提取 {len(topic_ids)} 条医学线索",
        )
        logger.info(f"任务 {task_id} 完成，生成 {len(topic_ids)} 条线索")

        # 通知外部接口任务已完成
    else:
        # 没有生成线索（mark_task_empty 内已记录轨迹日志）
        mark_task_empty(task_id, "no_topics")


# ---------------------------------------------------------------------------
# 主动触发函数
# ---------------------------------------------------------------------------

def trigger_embedding(articles: list[dict]):
    """
    主动触发向量化（批量处理）

    使用原子更新避免与定时任务并发冲突：
    1. 先原子性地将文章标记为 "embedding_processing"
    2. 生成向量后更新为 "embedded"
    3. 失败时回滚为 "raw"

    Args:
        articles: 需要向量化的文章列表（status=RAW）
    """
    logger.info(f"开始批量向量化 {len(articles)} 篇文章")

    # 步骤 1: 原子性地锁定文章（避免与定时任务冲突）
    locked_articles = []
    locked_article_ids = []

    for article in articles:
        updated = ArticleCollection.find_one_and_update(
            {"_id": article["_id"], "status": "raw"},  # 只更新 status=raw 的
            {"$set": {"status": "embedding_processing"}},
            return_document=True
        )
        if updated:
            locked_articles.append(updated)
            locked_article_ids.append(article["_id"])

    if not locked_articles:
        logger.warning("所有文章都已被其他任务处理，跳过向量化")
        return

    logger.info(f"成功锁定 {len(locked_articles)}/{len(articles)} 篇文章")

    try:
        # 步骤 2: 构造文本
        texts = [job_embedding._build_article_text(a) for a in locked_articles]

        # 步骤 3: 批量生成向量（embeddings 与 locked_articles 等长，失败位置为 None）
        embeddings = vector_4b_batch(texts)

        # 步骤 4: 批量更新数据库（跳过失败的 None，不写空向量）
        now = datetime.now(timezone.utc)
        ops = [
            UpdateOne(
                {"_id": locked_articles[i]["_id"]},
                {
                    "$set": {
                        "embedding": embeddings[i],
                        "embedding_model": "qwen3-4B",
                        "embedding_time": now,
                        "status": "embedded",
                    }
                },
            )
            for i in range(len(locked_articles))
            if embeddings[i] is not None
        ]

        # 失败的文章回滚为 raw，允许下次重试
        failed_ids = [
            locked_articles[i]["_id"]
            for i in range(len(locked_articles))
            if embeddings[i] is None
        ]
        if failed_ids:
            ArticleCollection.update_many(
                {"_id": {"$in": failed_ids}},
                {"$set": {"status": "raw"}}
            )
            logger.warning(f"{len(failed_ids)} 篇文章向量生成失败，已回滚为 raw")

        if ops:
            result = ArticleCollection.bulk_write(ops, ordered=False)
            logger.info(f"向量化完成，更新了 {result.modified_count} 篇文章")

    except Exception as e:
        logger.error(f"向量化失败: {e}", exc_info=True)
        # 失败时回滚为 raw，允许下次重试
        ArticleCollection.update_many(
            {"_id": {"$in": locked_article_ids}},
            {"$set": {"status": "raw"}}
        )
        raise


def _select_top_articles_for_mining(articles: list[dict], task_keyword: str, max_count: int = 5) -> list[dict]:
    """
    选取相似度最高的文章用于单独挖掘

    Args:
        articles: 文章列表（必须有 embedding）
        task_keyword: 任务关键词
        max_count: 最多选取几篇

    Returns:
        相似度最高的文章列表
    """
    if not articles or not task_keyword:
        return []

    # 生成关键词 embedding
    keyword_emb = vector_4b(task_keyword)
    if not keyword_emb:
        logger.error("生成关键词 embedding 失败")
        return []

    # 计算相似度
    articles_with_sim = []
    for article in articles:
        article_emb = article.get("embedding")
        if not article_emb:
            continue

        similarity = float(np.dot(keyword_emb, article_emb))
        articles_with_sim.append((article, similarity))

    # 按相似度排序，取 top N
    articles_with_sim.sort(key=lambda x: x[1], reverse=True)
    top_articles = [a for a, sim in articles_with_sim[:max_count]]

    if articles_with_sim:
        logger.info(f"选取 top {len(top_articles)} 篇文章，相似度范围: [{articles_with_sim[min(max_count-1, len(articles_with_sim)-1)][1]:.3f}, {articles_with_sim[0][1]:.3f}]")

    return top_articles


def _find_or_create_single_article_cluster(articles: list[dict], task_id: str) -> tuple[ObjectId | None, bool]:
    """
    查找或创建单文章 cluster
    如果文章已有 cluster 且该 cluster 只包含这些文章，并且挖掘的主题在一天之内，则复用旧 cluster
    否则创建新 cluster
    Args:
        articles: 文章列表
        task_id: 任务ID
    Returns:
        (cluster_id, is_reused): cluster ID 和是否复用的标志，失败返回 (None, False)
    """
    if not articles:
        return None, False

    article_ids = [a["_id"] for a in articles]
    article_ids_set = set(article_ids)

    # 检查文章是否已有 cluster
    for article in articles:
        existing_cluster_ids = article.get("cluster_ids", [])

        for cluster_id in existing_cluster_ids:
            # 查询这个 cluster
            cluster = EventClustersCollection.find_one({"_id": cluster_id})
            if not cluster:
                continue

            cluster_article_ids = set(cluster.get("article_ids", []))

            # 检查是否是相同的文章集合
            if cluster_article_ids == article_ids_set:
                logger.info(f"找到已有 cluster {cluster_id}，包含相同的 {len(articles)} 篇文章")

                # 检查是否已挖掘
                if cluster.get("analysis_status") == "analyzed":
                    topic_ids = cluster.get("topic_ids", [])

                    if topic_ids:
                        # 检查主题是否在一天之内创建
                        topics = list(MedicalTopicsCollection.find(
                            {"_id": {"$in": topic_ids}},
                            {"_id": 1, "created_time": 1}
                        ))

                        if topics:
                            from datetime import timedelta
                            now = datetime.now(timezone.utc)
                            one_day_ago = now - timedelta(days=1)

                            # 处理时区问题：如果数据库中的时间是 naive，需要添加 UTC 时区
                            all_recent = all(
                                t.get("created_time") and
                                (t["created_time"].replace(tzinfo=timezone.utc) if t["created_time"].tzinfo is None else t["created_time"]) >= one_day_ago
                                for t in topics
                            )

                            if all_recent:
                                logger.info(f"cluster {cluster_id} 的主题在一天之内，复用旧 cluster 和主题")
                                return cluster_id, True  # 复用且有效
                            else:
                                logger.info(f"cluster {cluster_id} 的主题超过一天，需要重新挖掘")
                        else:
                            logger.info(f"cluster {cluster_id} 的主题已不存在，需要重新挖掘")
                    else:
                        logger.info(f"cluster {cluster_id} 没有产生主题，需要重新挖掘")

                logger.info(f"复用 cluster {cluster_id}，准备重新挖掘")
                return cluster_id, False  # 复用但需要重新挖掘

    # 没有找到可复用的 cluster，创建新的
    logger.info(f"未找到可复用的 cluster，创建新 cluster")
    cluster_id = _create_single_article_cluster(articles, task_id)
    return cluster_id, False  # 新创建


def _create_single_article_cluster(articles: list[dict], task_id: str) -> ObjectId | None:
    """
    为单文章创建一个 cluster

    Args:
        articles: 文章列表
        task_id: 任务ID

    Returns:
        创建的 cluster ID，失败返回 None
    """
    if not articles:
        return None

    from datetime import datetime, timezone
    import numpy as np

    # 计算质心（所有文章 embedding 的平均值）
    embeddings = [a["embedding"] for a in articles if a.get("embedding")]
    if not embeddings:
        logger.error("文章没有 embedding，无法创建 cluster")
        return None

    embeddings_array = np.array(embeddings, dtype=np.float32)
    centroid = np.mean(embeddings_array, axis=0)
    # 归一化
    norm = np.linalg.norm(centroid)
    if norm > 0:
        centroid = centroid / norm
    centroid_list = centroid.tolist()

    # 统计来源分布
    source_dist = {}
    source_type_dist = {}
    for a in articles:
        src = a.get("source", "unknown")
        st = a.get("source_type", "unknown")
        source_dist[src] = source_dist.get(src, 0) + 1
        source_type_dist[st] = source_type_dist.get(st, 0) + 1

    # 创建 cluster 文档
    article_ids = [a["_id"] for a in articles]
    now = datetime.now(timezone.utc)

    cluster_doc = {
        "centroid": centroid_list,
        "article_ids": article_ids,
        "article_count": len(articles),
        "source_distribution": source_dist,
        "source_type_distribution": source_type_dist,
        "analysis_status": "pending",
        "created_time": now,
        "updated_time": now,
        "is_single_article_cluster": True,  # 标记为单文章 cluster
        "task_id": task_id,  # 记录任务来源
    }

    # 插入数据库
    result = EventClustersCollection.insert_one(cluster_doc)
    cluster_id = result.inserted_id

    # 更新文章的 cluster_id 和 cluster_ids
    ArticleCollection.update_many(
        {"_id": {"$in": article_ids}},
        {
            "$set": {
                "cluster_id": cluster_id,
                "status": "clustered",
            },
            "$addToSet": {"cluster_ids": cluster_id},
        }
    )

    logger.info(f"创建单文章 cluster {cluster_id}，包含 {len(articles)} 篇文章")
    return cluster_id


# ---------------------------------------------------------------------------
# 辅助函数
# ---------------------------------------------------------------------------

def mark_task_empty(task_id: str, reason: str):
    """
    标记任务为完成但无结果

    Args:
        task_id: 任务 ID
        reason: 原因（no_articles | articles_not_found | no_topics | no_relevant_articles | single_article_cluster_no_topics）
    """
    SearchTaskCollection.update_one(
        {"_id": task_id},
        {
            "$set": {
                "status": "completed_empty",
                "failure_reason": reason,
                "completed_time": datetime.utcnow()
            }
        }
    )
    reason_labels = {
        "no_articles": "未采集到相关资讯",
        "articles_not_found": "未找到已采集资讯",
        "no_embedding": "资讯向量化未产出有效结果",
        "no_top_articles": "未筛选出高相关资讯",
        "no_topics_generated": "未提炼出有效医学线索",
        "no_topics": "未提炼出有效医学线索",
    }
    log_trace(
        str(task_id),
        SYSTEM_CLUE,
        f"线索发现阶段结束（{reason_labels.get(reason, '无有效线索')}）",
    )
    logger.info(f"任务 {task_id} 完成但无结果: {reason}")


# ---------------------------------------------------------------------------
# 查询函数
# ---------------------------------------------------------------------------

def get_task_status(task_id: str | ObjectId) -> dict[str, Any]:
    """
    获取任务状态

    Args:
        task_id: 任务 ID（字符串或 ObjectId）

    Returns:
        任务状态信息
    """

    task = SearchTaskCollection.find_one({"_id": task_id})
    if not task:
        return {"error": "任务不存在"}

    result = {
        "task_id": str(task_id),
        "keyword": task.get("keyword"),
        "status": task.get("status"),
        "article_count": len(task.get("article_ids", [])),
    }

    # 如果是 crawled，显示处理进度
    if task["status"] == "crawled":
        article_ids = task.get("article_ids", [])
        if article_ids:
            articles = list(ArticleCollection.find({
                "_id": {"$in": [aid for aid in article_ids]}
            }))

            total = len(articles)
            raw = sum(1 for a in articles if a.get("status") == "raw")
            embedded = sum(1 for a in articles if a.get("status") == "embedded")
            clustered = sum(1 for a in articles if a.get("status") == "clustered")

            result["progress"] = {
                "total": total,
                "raw": raw,
                "embedded": embedded,
                "clustered": clustered,
                "percentage": round(clustered / total * 100, 1) if total > 0 else 0
            }

    # 如果是 completed，显示结果
    elif task["status"] == "completed":
        result["topic_count"] = task.get("topic_count", 0)
        result["stats"] = task.get("stats", {})

    # 如果是 completed_empty，显示原因
    elif task["status"] == "completed_empty":
        result["failure_reason"] = task.get("failure_reason")

    return result


# ---------------------------------------------------------------------------
# 定时任务入口
# ---------------------------------------------------------------------------

def run():
    """定时任务入口（每分钟执行一次）"""
    process_oneshot_tasks()


# ---------------------------------------------------------------------------
# 测试
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import sys

    # 测试获取任务状态
    if len(sys.argv) > 1:
        task_id = sys.argv[1]
        status = get_task_status(task_id)
        print(f"\n任务状态: {status}")
    else:
        # 运行一次处理
        run()
