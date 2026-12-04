# -*- coding: utf-8 -*-
"""
博查API搜索爬虫（重构版）
"""
import logging
import os
import random
import threading
import time
import requests
import json
from typing import List
from datetime import datetime

from spiders.search_spider import SearchSpider
from spiders.models import Article

logger = logging.getLogger(__name__)

# 博查 API 进程级发包节流：避免多检索词 + M1 多 worker 叠加打爆 QPS 触发 429
_BOCHA_RATE_LOCK = threading.Lock()
_BOCHA_NEXT_AT = 0.0
_BOCHA_MIN_INTERVAL = max(0.0, float(os.getenv("BOCHA_MIN_INTERVAL_SECONDS", "0.35")))


def _acquire_bocha_slot() -> None:
    """进程级简单间隔闸门，确保连续请求不瞬间扎堆撞上 429。"""
    global _BOCHA_NEXT_AT
    if _BOCHA_MIN_INTERVAL <= 0:
        return
    with _BOCHA_RATE_LOCK:
        now = time.monotonic()
        wait = _BOCHA_NEXT_AT - now
        if wait > 0:
            _BOCHA_NEXT_AT += _BOCHA_MIN_INTERVAL
        else:
            _BOCHA_NEXT_AT = now + _BOCHA_MIN_INTERVAL
            wait = 0.0
    if wait > 0:
        time.sleep(wait)


class BochaSearchSpider(SearchSpider):
    """
    博查搜索爬虫
    调用博查API进行搜索采集
    """

    # 博查有较严格的 QPS 限流（约 3~5 QPS），叠加 M1_WORKERS=2 时保持单任务 2 并发最稳
    _search_workers = max(1, int(os.getenv("BOCHA_SEARCH_WORKERS", "2")))

    def __init__(self, task_config: dict, api_config: dict = None):
        """
        Args:
            task_config: 搜索任务配置
            api_config: API配置 {"api_url": "...", "api_key": "..."}
        """
        super().__init__(task_config)

        # API配置（从外部传入或从 config 读取）
        if api_config:
            self.api_url = api_config.get("api_url")
            self.api_key = api_config.get("api_key")
        else:
            # 从项目配置读取
            try:
                from config import BOCHA_API_URL, BOCHA_API_KEY
                self.api_url = BOCHA_API_URL
                self.api_key = BOCHA_API_KEY
            except (ImportError, AttributeError):
                logger.warning("[博查爬虫] 未配置 BOCHA_API_URL 或 BOCHA_API_KEY")
                self.api_url = ""
                self.api_key = ""

    def search(self, keyword: str) -> List[Article]:
        """
        执行搜索

        Args:
            keyword: 搜索关键词

        Returns:
            List[Article]: 搜索结果列表
        """
        # 时效默认 oneDay（与改造前一致）；定向选题方向任务可在 search_params.freshness 放宽，
        # 否则「菌群一度失衡」这类冷门主题一天内几乎搜不到东西
        freshness = (self.task.search_params or {}).get("freshness") or "oneDay"
        payload = json.dumps({
            "query": keyword,
            "freshness": freshness,
            "summary": True,
            "count": 50
        })

        headers = {
            'Authorization': self.api_key,
            'Content-Type': 'application/json'
        }

        # 重试配置
        max_retries = 3
        timeout = 60  # 增加超时时间到 60 秒

        for attempt in range(1, max_retries + 1):
            try:
                _acquire_bocha_slot()
                logger.info(f"[博查/搜索]-[{keyword}]-[第 {attempt} 次请求]")
                resp = requests.post(self.api_url, headers=headers, data=payload, timeout=timeout)
                if resp.status_code == 429 or 500 <= resp.status_code < 600:
                    if attempt < max_retries:
                        retry_after = resp.headers.get("Retry-After")
                        try:
                            wait_time = float(retry_after) if retry_after else (attempt * 2.0 + random.uniform(0.3, 1.0))
                        except (TypeError, ValueError):
                            wait_time = attempt * 2.0 + random.uniform(0.3, 1.0)
                        logger.warning(
                            f"[博查/搜索]-[{keyword}]-[HTTP {resp.status_code} 限流/波动，第 {attempt} 次重试前等待 {wait_time:.1f}s]"
                        )
                        time.sleep(wait_time)
                        continue
                resp.raise_for_status()
                break  # 请求成功，跳出重试循环

            except requests.exceptions.Timeout as e:
                logger.warning(f"[博查/搜索]-[{keyword}]-[第 {attempt} 次超时]: {e}")
                if attempt < max_retries:
                    wait_time = attempt * 5  # 指数退避：5秒、10秒、15秒
                    logger.info(f"[博查/搜索]-[{keyword}]-[等待 {wait_time} 秒后重试]")
                    time.sleep(wait_time)
                else:
                    logger.error(f"[博查/搜索]-[{keyword}]-[重试 {max_retries} 次后仍然超时]")
                    raise

            except requests.exceptions.RequestException as e:
                logger.error(f"[博查/搜索]-[{keyword}]-[请求异常]: {e}")
                raise

        result = resp.json()

        if result.get('code') != 200:
            error_msg = result.get('message', '未知错误')
            logger.error(f"[博查/搜索]-[{keyword}]-[API错误]: {error_msg}")
            raise Exception(f"博查API错误: {error_msg}")

        items = result.get('data', {}).get('webPages', {}).get('value', [])
        if not items:
            logger.info(f"[博查/搜索]-[{keyword}]-[没有数据]")
            return []

        articles = []
        for item in items:
            title = item.get('name', '')
            description = item.get('summary', '')
            detail_url = item.get('url', '')
            published_time_str = item.get('datePublished', '')
            channel_name = item.get('siteName', '')

            # 解析时间（博查返回的是ISO格式字符串）
            published_time = self._parse_time(published_time_str)

            article = Article(
                source="博查",
                source_type="media",
                source_id="8",
                channel_name=channel_name,
                title=title,
                description=description,
                url=detail_url,
                published_time=published_time,
                published_time_str=self._format_timestamp(published_time) if published_time else '',
                collected_time=int(time.time() * 1000),
                collected_time_str=self._format_timestamp(int(time.time() * 1000)),
                task_id=self.task.task_id,
                keyword=keyword
            )
            articles.append(article)

        logger.info(f"[博查/搜索]-[{keyword}]-[共采集 {len(articles)} 条]")
        return articles

    @staticmethod
    def _parse_time(time_str: str) -> int:
        """
        解析时间字符串为13位时间戳

        Args:
            time_str: ISO格式时间字符串

        Returns:
            13位时间戳，解析失败返回0
        """
        if not time_str:
            return 0

        try:
            # 尝试解析ISO格式：2024-01-01T12:00:00Z
            dt = datetime.fromisoformat(time_str.replace('Z', '+00:00'))
            return int(dt.timestamp() * 1000)
        except Exception as e:
            logger.warning(f"[时间解析失败]: {time_str}, 错误: {e}")
            return 0

    @staticmethod
    def _format_timestamp(timestamp: int) -> str:
        """
        将13位时间戳格式化为字符串

        Args:
            timestamp: 13位时间戳

        Returns:
            格式化的时间字符串，格式：YYYY-MM-DD HH:MM:SS
        """
        if not timestamp:
            return ""

        try:
            # 转换为秒级时间戳
            dt = datetime.fromtimestamp(timestamp / 1000)
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        except Exception as e:
            logger.warning(f"[时间格式化失败]: {timestamp}, 错误: {e}")
            return ""