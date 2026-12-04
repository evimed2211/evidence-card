# -*- coding: utf-8 -*-
"""
ScheduledSpider - 定时采集爬虫基类
用于周期性采集固定频道（热榜、RSS等）
"""
import logging
import time
from typing import List
from abc import abstractmethod

from services.mongodb import craw_channels_collection as ChannelCollection
from spiders.base_crawler import BaseCrawler
from spiders.models import Article, Channel

logger = logging.getLogger(__name__)


class ScheduledSpider(BaseCrawler):
    """
    定时采集爬虫基类

    子类只需实现 fetch() 方法，返回 CrawArticle 列表
    """

    def __init__(self, channel_config: dict):
        """
        Args:
            channel_config: 频道配置（来自 craw_channels 表）
        """
        super().__init__()

        # 解析频道配置
        self.channel = Channel(**channel_config)
        self._doc_id = channel_config["_id"]  # MongoDB 自动生成的 _id

        # 获取 channels 集合引用（使用 db_manager）
        self.channels_collection = ChannelCollection

    @property
    def source(self) -> str:
        return self.channel.source

    @property
    def source_id(self) -> str:
        return self.channel.source_id

    @abstractmethod
    def fetch(self) -> List[Article]:
        """
        子类实现采集逻辑

        Returns:
            List[CrawArticle]: 采集到的文章列表
        """
        raise NotImplementedError(f"{self.__class__.__name__} 必须实现 fetch()")

    # ------------------------------------------------------------------
    # 运行流程（统一处理）
    # ------------------------------------------------------------------

    def run(self):
        """执行定时采集任务"""
        logger.info(
            f"[{self.source}]-[{self.channel.channel_name}]-"
            f"[{self.channel.channel_id}]-[开始采集]"
        )

        result = {
            "success": False,
            "article_count": 0,
            "error_message": ""
        }

        try:
            self.on_start()

            # 调用子类实现的采集逻辑
            articles = self.fetch()

            if not articles:
                logger.info(
                    f"[{self.source}]-[{self.channel.channel_name}] "
                    f"fetch() 返回空列表"
                )
            else:
                saved, _, _ = self.save_articles(articles)
                result["article_count"] = saved
                logger.info(
                    f"[{self.source}]-[{self.channel.channel_name}] "
                    f"采集完成，新增 {saved} 条"
                )

            self.on_finish(result["article_count"])
            result["success"] = True

        except Exception as e:
            result["error_message"] = str(e)
            logger.error(
                f"[{self.source}]-[{self.channel.channel_name}] 采集异常: {e}",
                exc_info=True
            )
            raise  # 重新抛出异常，由调度器处理

        return result

    # ------------------------------------------------------------------
    # 频道状态管理
    # ------------------------------------------------------------------

    def _update_channel_status(self, success: bool, error_times: int = None):
        """
        更新频道状态：错误次数和下次采集时间
        """
        try:
            now_ms = int(time.time() * 1000)
            interval_seconds = self.channel.interval_seconds

            if success:
                # 成功：重置错误计数，按正常间隔设置下次时间
                update_data = {
                    "error_times": 0 if error_times is None else error_times,
                    "next_crawl_time": now_ms + interval_seconds * 1000,
                    "last_success_time": now_ms
                }
                logger.info(
                    f"[{self.source}]-[{self.channel.channel_name}]-[采集成功]-"
                    f"[下次执行时间]-[{interval_seconds}秒后]"
                )
            else:
                # 失败：增加错误计数，延长重试时间
                current_errors = self.channel.error_times
                new_errors = current_errors + 1 if error_times is None else error_times

                # 重试策略：10分钟 → 30分钟 → 1小时 → 2小时
                retry_delays = {
                    1: 10 * 60,
                    2: 30 * 60,
                    3: 60 * 60,
                }
                next_interval_seconds = retry_delays.get(new_errors, 2 * 60 * 60)

                update_data = {
                    "error_times": new_errors,
                    "next_crawl_time": now_ms + next_interval_seconds * 1000,
                    "last_error_time": now_ms
                }
                logger.warning(
                    f"[{self.source}]-[{self.channel.channel_name}]-[采集失败]-"
                    f"[错误次数: {new_errors}] 下次执行时间: {next_interval_seconds}秒后"
                )

            self.channels_collection.update_one(
                {"_id": self._doc_id},
                {"$set": update_data}
            )
        except Exception as e:
            logger.error(f"[{self.source}]-[{self.channel.channel_name}] 更新频道状态失败: {e}")

    def _update_crawl_status(self, status: str, error_message: str = ""):
        """更新频道的采集状态"""
        try:
            update_data = {"crawl_status": status}
            if error_message:
                update_data["crawl_error_message"] = error_message

            self.channels_collection.update_one(
                {"_id": self._doc_id},
                {"$set": update_data}
            )
            logger.debug(f"[{self.source}]-[{self.channel.channel_name}]-[更新采集状态: {status}]")
        except Exception as e:
            logger.warning(f"[{self.source}]-[{self.channel.channel_name}]-[更新采集状态失败]: {e}")