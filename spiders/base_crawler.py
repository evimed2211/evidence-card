# -*- coding: utf-8 -*-
"""
BaseCrawler - 爬虫抽象基类
提取 BaseSpider 和 BaseSearchSpider 的公共逻辑
"""
import hashlib
import logging
import time
from abc import ABC, abstractmethod
from typing import List, Tuple
from pymongo.errors import BulkWriteError

from spiders.models import Article

logger = logging.getLogger(__name__)
_ARTICLE_LOOKUP_BATCH_SIZE = 200


class BaseCrawler(ABC):
    """
    爬虫抽象基类，提供公共功能：
    - 去重逻辑（URL去重 + 内容哈希）
    - 入库逻辑（批量写入 + 错误处理）
    - 资源管理报告（成功/失败）
    - 钩子方法（on_start / on_finish）

    子类需实现：
    - fetch() 或 search(keyword)：采集逻辑
    - 提供 source、source_id 等属性
    """

    def __init__(self):
        """初始化爬虫，自动使用 db_manager"""
        # 使用 db_manager
        from services.mongodb import craw_articles_collection as ArticleCollection
        self.article_collection = ArticleCollection
        self.resource = None  # 资源引用（如需要）

    @property
    @abstractmethod
    def source(self) -> str:
        """来源平台名称（如 'weibo', 'baidu'）"""
        pass

    @property
    @abstractmethod
    def source_id(self) -> str:
        """来源平台ID（如 '1', '2'）"""
        pass

    # ------------------------------------------------------------------
    # 核心公共方法：去重 + 入库
    # ------------------------------------------------------------------

    def save_articles(self, articles: List[Article]) -> Tuple[int, List[str], int]:
        """
        去重后批量入库

        Returns:
            (新增数量, 所有文章ID列表, 已存在数量)
        """
        if not articles:
            return 0, [], 0

        articles_by_id = {}
        for article in articles:
            doc_id = self._gen_id(article.source_id, article.url)
            articles_by_id.setdefault(doc_id, article)

        all_article_ids = list(articles_by_id)
        to_insert = []
        existing_count = 0
        for start in range(0, len(all_article_ids), _ARTICLE_LOOKUP_BATCH_SIZE):
            batch_ids = all_article_ids[start:start + _ARTICLE_LOOKUP_BATCH_SIZE]
            with self.article_collection.find({"_id": {"$in": batch_ids}}, {"_id": 1}) as cursor:
                existing_ids = {row["_id"] for row in cursor}
            existing_count += len(existing_ids)

            for doc_id in batch_ids:
                if doc_id in existing_ids:
                    logger.debug(f"[{self.source}]-[文章已存在]-[{doc_id}]")
                    continue
                doc = articles_by_id[doc_id].to_dict(exclude_empty=True)
                doc["_id"] = doc_id
                to_insert.append(doc)

        if not to_insert:
            logger.info(
                f"[{self.source}]-[全部去重，无新增] "
                f"(总计 {len(all_article_ids)} 条，已存在 {existing_count} 条)"
            )
            return 0, all_article_ids, existing_count

        try:
            result = self.article_collection.insert_many(to_insert, ordered=False)
            saved_count = len(result.inserted_ids)
            logger.info(
                f"[{self.source}]-[入库成功 {saved_count} 条] "
                f"(总计 {len(all_article_ids)} 条，新增 {saved_count} 条，已存在 {existing_count} 条)"
            )
            return saved_count, all_article_ids, existing_count

        except BulkWriteError as e:
            n_inserted = e.details.get("nInserted", 0)
            write_errors = e.details.get("writeErrors", [])
            dup_errors = [err for err in write_errors if err.get("code") == 11000]
            other_errors = [err for err in write_errors if err.get("code") != 11000]

            existing_count += len(dup_errors)

            if other_errors:
                logger.error(
                    f"[{self.source}]-[入库部分失败] "
                    f"成功 {n_inserted} 条，重复跳过 {len(dup_errors)} 条，"
                    f"其它错误 {len(other_errors)} 条"
                )
            else:
                logger.info(
                    f"[{self.source}]-[入库完成] "
                    f"成功 {n_inserted} 条，重复跳过 {len(dup_errors)} 条"
                )

            return n_inserted, all_article_ids, existing_count

        except Exception as e:
            error_msg = str(e)

            # 超时错误：尝试分批插入
            if "timed out" in error_msg.lower() or "timeout" in error_msg.lower():
                logger.warning(
                    f"[{self.source}]-[入库超时，尝试分批插入] "
                    f"数据量: {len(to_insert)} 条"
                )
                saved_count = self._save_in_batches(to_insert)
                return saved_count, all_article_ids, existing_count

            logger.error(f"[{self.source}]-[入库失败]: {e}")
            return 0, [], 0

    def _save_in_batches(self, documents: list, batch_size: int = 5) -> int:
        """分批插入数据（处理超时）"""
        total_inserted = 0

        for i in range(0, len(documents), batch_size):
            batch = documents[i:i + batch_size]
            try:
                result = self.article_collection.insert_many(batch, ordered=False)
                total_inserted += len(result.inserted_ids)
                logger.debug(
                    f"[{self.source}]-[批次 {i//batch_size + 1}] "
                    f"插入 {len(result.inserted_ids)} 条"
                )
            except BulkWriteError as e:
                n_inserted = e.details.get("nInserted", 0)
                total_inserted += n_inserted
                logger.debug(
                    f"[{self.source}]-[批次 {i//batch_size + 1}] "
                    f"插入 {n_inserted} 条（部分重复）"
                )
            except Exception as e:
                logger.error(
                    f"[{self.source}]-[批次 {i//batch_size + 1} 失败]: {e}"
                )

        logger.info(
            f"[{self.source}]-[分批插入完成] "
            f"总共插入 {total_inserted}/{len(documents)} 条"
        )
        return total_inserted

    # ------------------------------------------------------------------
    # 工具方法
    # ------------------------------------------------------------------

    @staticmethod
    def _gen_id(source_id: str, article_url: str) -> str:
        """主键：SHA256(source_id#url) 取前 24 位 hex"""
        raw = f"{source_id}#{article_url}"
        return hashlib.sha256(raw.encode('utf-8')).hexdigest()[:24]

    @staticmethod
    def _gen_content_hash(title: str, description: str) -> str:
        """内容去重哈希：SHA256(title + description)"""
        raw = (title + description).strip()
        return hashlib.sha256(raw.encode()).hexdigest()

    # ------------------------------------------------------------------
    # 钩子方法（子类可选覆盖）
    # ------------------------------------------------------------------

    def on_start(self):
        """采集/搜索开始前的钩子"""
        pass

    def on_finish(self, saved_count: int):
        """采集/搜索结束后的钩子"""
        pass