# -*- coding: utf-8 -*-
"""
SearchSpider - 搜索采集爬虫基类
用于按需搜索采集（主动触发）
"""
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Iterator, List, Optional
from abc import abstractmethod
from services.mongodb import craw_search_task_collection as SearchTaskCollection

from spiders.base_crawler import BaseCrawler
from spiders.models import Article, SearchTask

logger = logging.getLogger(__name__)

# 导入全局日志记录器
try:
    from services.trace_logger import log_trace, SYSTEM_CLUE
except ImportError:
    log_trace = None
    SYSTEM_CLUE = "线索发现系统"
    logger.warning("无法导入 log_trace，日志记录功能将被禁用")


class SearchSpider(BaseCrawler):
    """
    搜索采集爬虫基类

    子类只需实现 search(keyword) 方法，返回 CrawArticle 列表
    """

    _search_workers = 1

    def __init__(self, task_config: dict):
        """
        Args:
            task_config: 搜索任务配置（来自 search_tasks 表）
        """
        super().__init__()

        # 解析任务配置
        self.task = SearchTask(**task_config)
        self._doc_id = task_config.get("_id") or task_config["task_id"]  # MongoDB 的 _id

        # 获取 tasks 集合引用（使用 db_manager）
        self.task_collection = SearchTaskCollection

    @property
    def source(self) -> str:
        return self.task.platform

    @property
    def source_id(self) -> str:
        # 搜索类爬虫使用平台名作为 source_id（或从配置映射）
        platform_id_map = {
            "bocha": "8",
            "weibo": "4",
            "baidu": "5"
        }
        return platform_id_map.get(self.task.platform, "0")

    @abstractmethod
    def search(self, keyword: str) -> List[Article]:
        """
        子类实现搜索逻辑

        Args:
            keyword: 搜索关键词

        Returns:
            List[Article]: 搜索结果列表
        """
        raise NotImplementedError(f"{self.__class__.__name__} 必须实现 search(keyword)")

    # ------------------------------------------------------------------
    # 运行流程（统一处理）
    # ------------------------------------------------------------------

    def run(self) -> dict:
        """
        执行搜索任务

        Returns:
            dict: 执行结果
            {
                "success": bool,
                "article_count": int,
                "article_ids": List[str],
                "duration_ms": int,
                "error_message": str
            }
        """
        logger.info(
            f"[搜索任务]-[{self.source}]-[{self.task.keyword}]-[开始执行]"
        )

        start_time = time.time()
        result = {
            "success": False,
            "article_count": 0,
            "article_ids": [],
            "existing_count": 0,
            "duration_ms": 0,
            "error_message": ""
        }

        try:
            self.on_start()
            # 注意：状态已由调度器设置为 "crawling"，这里不再重复更新

            search_terms = self._get_search_terms()
            articles: List[Article] = []
            failed_count = 0
            total_terms = len(search_terms)
            cancelled = False
            for idx, (term, term_articles) in enumerate(zip(search_terms, self._search_results(search_terms)), 1):
                if self._is_cancelled():
                    cancelled = True
                    logger.warning(f"[搜索任务]-[{self.source}]-[{self.task.keyword}]-[收到取消信号，提前停止采集]")
                    break
                if term_articles is None:
                    failed_count += 1
                    if total_terms > 1 and log_trace:
                        log_trace(
                            str(self._doc_id or self.task.task_id),
                            SYSTEM_CLUE,
                            f"检索词「{term}」采集失败，继续下一项（{idx}/{total_terms}）",
                        )
                else:
                    articles.extend(term_articles)
                    if total_terms > 1 and log_trace:
                        log_trace(
                            str(self._doc_id or self.task.task_id),
                            SYSTEM_CLUE,
                            f"检索词「{term}」采集完成，获取 {len(term_articles)} 篇（{idx}/{total_terms}）",
                        )

            if cancelled or self._is_cancelled():
                result["success"] = False
                result["cancelled"] = True
                result["error_message"] = "任务已取消"
                result["duration_ms"] = int((time.time() - start_time) * 1000)
                return result

            if search_terms and failed_count == len(search_terms):
                raise RuntimeError(f"全部 {len(search_terms)} 个检索词都检索失败")
            if len(search_terms) > 1:
                logger.info(
                    f"[搜索任务]-[{self.source}]-[{self.task.keyword}]-[多检索词]-"
                    f"[{len(search_terms)} 个，失败 {failed_count} 个，合计 {len(articles)} 条（未去重）]"
                )

            # 为所有文章添加任务关联信息
            for article in articles:
                article.task_id = self.task.task_id
                article.keyword = self.task.keyword

            # 保存到数据库（save_articles 内部按 URL 批内去重，多检索词搜到的同一篇只留一条）
            saved_count, article_ids, existing_count = self.save_articles(articles) if articles else (0, [], 0)

            self.on_finish(saved_count)

            # 记录成功结果
            result["success"] = True
            result["article_count"] = saved_count
            result["article_ids"] = article_ids
            result["existing_count"] = existing_count
            result["duration_ms"] = int((time.time() - start_time) * 1000)

            self._update_task_status(
                "crawled",
                article_count=saved_count,
                article_ids=article_ids,  # ← 添加所有文章ID
                duration_ms=result["duration_ms"]
            )

            logger.info(
                f"[搜索任务]-[{self.source}]-[{self.task.keyword}]-[完成]-"
                f"[采集{len(articles)}条]-[新增{saved_count}条]-[耗时{result['duration_ms']}ms]"
            )

        except Exception as e:
            result["success"] = False
            result["error_message"] = str(e)
            result["duration_ms"] = int((time.time() - start_time) * 1000)

            self._update_task_status(
                "failed",
                error_message=str(e),
                duration_ms=result["duration_ms"]
            )

            logger.error(
                f"[搜索任务]-[{self.source}]-[{self.task.keyword}]-[失败] 错误: {e}",
                exc_info=True
            )

        return result

    def _is_cancelled(self) -> bool:
        """检查任务是否已收到 /api/stop-task 取消指令。"""
        try:
            doc = self.task_collection.find_one(
                {"_id": self._doc_id},
                {"status": 1, "cancel_requested": 1},
            )
            return bool(doc and (doc.get("cancel_requested") or doc.get("status") == "cancelled"))
        except Exception:
            return False

    def _search_results(self, search_terms: List[str]) -> Iterator[Optional[List[Article]]]:
        def search_term(term: str) -> Optional[List[Article]]:
            if self._is_cancelled():
                return None
            try:
                return self.search(term)
            except Exception as error:
                if len(search_terms) == 1:
                    raise
                logger.warning(
                    "[搜索任务]-[%s]-[检索词: %s]-[失败，跳过]: %s", self.source, term, error,
                )
                return None

        if self._search_workers > 1 and len(search_terms) > 1:
            with ThreadPoolExecutor(max_workers=self._search_workers) as executor:
                yield from executor.map(search_term, search_terms)
        else:
            yield from map(search_term, search_terms)

    def _get_search_terms(self) -> List[str]:
        """检索词列表：search_params.search_terms 优先，去空去重；为空则退回 task.keyword"""
        terms = []
        raw_terms = (self.task.search_params or {}).get("search_terms") or []
        if isinstance(raw_terms, str):
            raw_terms = [raw_terms]
        for term in raw_terms:
            term = str(term or "").strip()
            if term and term not in terms:
                terms.append(term)
        return terms or [self.task.keyword]

    # ------------------------------------------------------------------
    # 任务状态管理
    # ------------------------------------------------------------------

    def _update_task_status(self, status: str, article_count: int = 0,
                           error_message: str = "", duration_ms: int = 0,
                           article_ids: List[str] = None):
        """更新搜索任务状态"""
        try:
            now = int(time.time() * 1000)
            update_data = {"status": status}

            # 根据状态设置相应的时间字段
            if status == "crawling":
                update_data["crawl_start_time"] = now
            elif status == "crawled":
                update_data["crawl_end_time"] = now
                if duration_ms > 0:
                    update_data["crawl_duration_ms"] = duration_ms
            elif status == "mining":
                update_data["mining_start_time"] = now
            elif status == "completed":
                update_data["mining_end_time"] = now
                if duration_ms > 0:
                    update_data["mining_duration_ms"] = duration_ms
            elif status == "failed":
                # 失败时记录当前时间（根据前一个状态判断是采集失败还是挖掘失败）
                update_data["failed_time"] = now

            if article_count > 0:
                update_data["article_count"] = article_count

            if error_message:
                update_data["error_message"] = error_message

            if article_ids is not None:
                update_data["article_ids"] = article_ids

            query_filter = {"_id": self._doc_id}
            if status != "cancelled":
                # 防止采集收尾把 /api/stop-task 已写入的 cancelled 状态覆盖回 crawled/failed
                query_filter["status"] = {"$ne": "cancelled"}
                query_filter["cancel_requested"] = {"$ne": True}
            self.task_collection.update_one(
                query_filter,
                {"$set": update_data}
            )
            logger.debug(f"[搜索任务]-[{self.task.keyword}]-[更新状态: {status}]")
        except Exception as e:
            logger.warning(f"[搜索任务]-[{self.task.keyword}]-[更新状态失败]: {e}")