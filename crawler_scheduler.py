#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
数据采集调度器（APScheduler 入口）。

负责：
  1. 轮询并执行一次性搜索任务；
  2. 轮询并执行到期的频道采集任务。

运行方式：python crawler_scheduler.py
"""

import signal
import sys
import time
from datetime import datetime

from apscheduler.executors.pool import ThreadPoolExecutor
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger
from pymongo import ReturnDocument

from loggers import logger
from services.task_recovery import inflight_fields
from services.trace_logger import log_trace, SYSTEM_CLUE
from spiders.baidu_hot_spider import BaiduHotSpider
from spiders.bocha_search_spider import BochaSearchSpider
from services.mongodb import (
    craw_channels_collection as ChannelCollection,
    craw_resource_collection as ResourceCollection,
    craw_search_task_collection as SearchTaskCollection,
)
from spiders.weibo_hot_spider import WeiboHotSpider
from spiders.weibo_resource_update import update_weibo_resource


SEARCH_INTERVAL_SECONDS = 3
CHANNEL_INTERVAL_SECONDS = 10
# 资源刷新间隔：12 小时（cookie 不会秒级失效，刷太频繁纯属浪费且占用浏览器）
RESOURCE_INTERVAL_SECONDS = 12 * 3600

SPIDER_MAP = {
    "BaiduHotSpider": BaiduHotSpider,
    "WeiboHotSpider": WeiboHotSpider,
}


def run_search_task() -> dict | None:
    """原子领取并执行一条 pending 搜索任务。"""
    now = int(time.time() * 1000)
    task = SearchTaskCollection.find_one_and_update(
        {
            "task_type": "oneshot",
            "status": "pending",
        },
        {
            "$set": {
                "status": "crawling",
                "crawl_start_time": now,
                # 标记由哪个进程在处理：进程中途退出后，重启时据此自动续跑（services/task_recovery.py）
                **inflight_fields(),
            }
        },
        sort=[("created_time", 1)],
    )

    if not task:
        return

    return execute_search_task(task)


def run_search_task_by_id(task_id: str) -> dict:
    """原子领取并执行指定 task_id 的 pending 搜索任务。"""
    now = int(time.time() * 1000)
    task = SearchTaskCollection.find_one_and_update(
        {
            "$or": [
                {"_id": task_id},
                {"task_id": task_id},
            ],
            "task_type": "oneshot",
            "status": "pending",
        },
        {
            "$set": {
                "status": "crawling",
                "crawl_start_time": now,
                **inflight_fields(),
            }
        },
        return_document=ReturnDocument.AFTER,
    )

    if not task:
        return {
            "success": False,
            "task_id": task_id,
            "error": "任务不存在、不是 pending 状态，或已被其他线程领取",
        }

    return execute_search_task(task)


def execute_search_task(task: dict) -> dict:
    """执行一条已经领取的搜索任务。"""
    task_id = task.get("_id") or task.get("task_id")
    keyword = task.get("keyword")
    platform = task.get("platform", "bocha")

    logger.info(
        "[搜索采集] 开始执行任务: %s - %s - %s",
        task_id,
        keyword,
        platform,
    )

    try:
        search_terms = (task.get("search_params") or {}).get("search_terms") or []
        term_count = len([t for t in search_terms if str(t or "").strip()]) if isinstance(search_terms, list) else 0
        start_msg = (
            f"开始采集全网资讯（共 {term_count} 个检索词）"
            if term_count > 1 else
            f"开始采集全网资讯（关键词「{keyword}」）"
        )
        log_trace(str(task_id), SYSTEM_CLUE, start_msg)

        if platform != "bocha":
            logger.warning(
                "[搜索采集] %s %s 不支持的平台: %s",
                keyword,
                task_id,
                platform,
            )
            SearchTaskCollection.update_one(
                {"_id": task_id},
                {
                    "$set": {
                        "status": "failed",
                        "error_message": f"不支持的平台: {platform}",
                    }
                },
            )
            log_trace(str(task_id), SYSTEM_CLUE, f"采集失败：不支持的平台 {platform}")
            return {
                "success": False,
                "task_id": str(task_id),
                "keyword": keyword,
                "error": f"不支持的平台: {platform}",
            }

        spider = BochaSearchSpider(task)
        result = spider.run()
        if result.get("cancelled"):
            log_trace(str(task_id), SYSTEM_CLUE, "任务已取消，停止资讯采集")
            return {
                "success": False,
                "cancelled": True,
                "task_id": str(task_id),
                "keyword": keyword,
                "error": "任务已取消",
            }
        if not result.get("success"):
            err_msg = result.get("error_message", "搜索采集任务执行失败")
            log_trace(str(task_id), SYSTEM_CLUE, f"资讯采集失败：{err_msg}")
            return {
                "success": False,
                "task_id": str(task_id),
                "keyword": keyword,
                "error": err_msg,
            }

        article_count = result.get("article_count", 0)
        logger.info(
            "[搜索采集] [%s] 任务完成: %s, 采集 %s 条",
            keyword,
            task_id,
            article_count,
        )

        log_trace(
            str(task_id),
            SYSTEM_CLUE,
            f"资讯采集完成，共获取 {article_count} 篇相关文章",
        )

        return {
            "success": True,
            "task_id": str(task_id),
            "keyword": keyword,
            "article_count": article_count,
        }

    except Exception as exc:
        logger.error(
            "[搜索采集] 任务失败: %s, %s",
            task_id,
            exc,
            exc_info=True,
        )
        log_trace(str(task_id), SYSTEM_CLUE, f"资讯采集异常：{str(exc)[:100]}")

        SearchTaskCollection.update_one(
            {"_id": task_id},
            {
                "$set": {
                    "status": "failed",
                    "error_message": str(exc),
                }
            },
        )
        return {
            "success": False,
            "task_id": str(task_id),
            "keyword": keyword,
            "error": str(exc),
        }


def run_channel_task() -> None:
    """原子领取并执行一条已到期的频道任务。"""
    now = int(time.time() * 1000)
    far_future = now + 365 * 24 * 3600 * 1000

    channel = ChannelCollection.find_one_and_update(
        {
            "is_active": True,
            "next_crawl_time": {"$lte": now},
        },
        {
            "$set": {
                "crawl_status": "running",
                "last_crawl_time": now,
                "next_crawl_time": far_future,
            }
        },
        sort=[("next_crawl_time", 1)],
    )

    if not channel:
        return

    channel_id = channel.get("_id")
    channel_name = channel.get("channel_name")
    spider_template = channel.get("spider_template")
    crawl_interval = channel.get(
        "interval_seconds",
        channel.get("crawl_interval", 3600),
    )
    is_need_resource = channel.get("is_need_resource", False)
    source = channel.get("source", "")
    source_id = channel.get("source_id", "")

    logger.info(
        "[频道采集]-[%s]-[%s]-[开始采集]-[%s]-[%s]",
        source,
        source_id,
        channel_name,
        spider_template,
    )

    try:
        if is_need_resource and source_id:
            logger.info(
                "[频道采集] %s 需要资源，查询资源表: source_id=%s",
                channel_name,
                source_id,
            )
            resource = ResourceCollection.find_one({"source_id": source_id})
            if resource:
                channel["resource"] = {
                    "headers": resource.get("headers", {}),
                    "cookies": resource.get("cookies", {}),
                    "proxy": resource.get("proxy", ""),
                }
                logger.info("[频道采集] %s 资源加载成功", channel_name)
            else:
                logger.warning(
                    "[频道采集] %s 未找到资源: source_id=%s",
                    channel_name,
                    source_id,
                )

        spider_class = SPIDER_MAP.get(spider_template)
        if spider_class is None:
            logger.warning(
                "[频道采集] %s 不支持的平台: %s",
                channel_name,
                spider_template,
            )
            ChannelCollection.update_one(
                {"_id": channel_id},
                {
                    "$set": {
                        "crawl_status": "failed",
                        "next_crawl_time": now + 3600000,
                        "error_message": f"不支持的平台: {spider_template}",
                    }
                },
            )
            return

        result = spider_class(channel).run()
        next_crawl_time = now + crawl_interval * 1000
        ChannelCollection.update_one(
            {"_id": channel_id},
            {
                "$set": {
                    "crawl_status": "idle",
                    "status": "success",
                    "next_crawl_time": next_crawl_time,
                    "last_article_count": result.get("article_count", 0),
                },
                "$unset": {
                    "error_message": "",
                },
            },
        )

        logger.info(
            "[频道采集]-[%s]-[%s]-[%s] 完成: 采集 %s 条, 下次采集: %s",
            source,
            source_id,
            channel_name,
            result.get("article_count", 0),
            time.strftime(
                "%Y-%m-%d %H:%M:%S",
                time.localtime(next_crawl_time / 1000),
            ),
        )

    except Exception as exc:
        logger.error(
            "[频道采集] %s 失败: %s",
            channel_name,
            exc,
            exc_info=True,
        )
        ChannelCollection.update_one(
            {"_id": channel_id},
            {
                "$set": {
                    "crawl_status": "failed",
                    "status": "failed",
                    "next_crawl_time": now + crawl_interval * 1000,
                    "error_message": str(exc),
                }
            },
        )


def run_resource_update_task() -> None:
    """定时刷新采集资源（微博 cookies/headers）。"""
    logger.info("[资源更新] 开始刷新采集资源")
    result = update_weibo_resource()
    logger.info(
        "[资源更新] 完成：成功 %s / 失败 %s / 共 %s",
        result["success"],
        result["failed"],
        result["total"],
    )


def _safe_run(job_name: str, job_func) -> None:
    """捕获调度任务异常，避免单次失败影响后续触发。"""
    try:
        job_func()
    except Exception:
        logger.exception("[调度器] Job 异常: %s", job_name)


def build_scheduler() -> BackgroundScheduler:
    """创建并注册采集调度任务。"""
    scheduler = BackgroundScheduler(
        executors={
            "default": ThreadPoolExecutor(max_workers=10),
        },
        job_defaults={
            "coalesce": True,
        },
        timezone="Asia/Shanghai",
    )
    now = datetime.now()

    scheduler.add_job(
        _safe_run,
        args=["频道定时采集", run_channel_task],
        trigger=IntervalTrigger(seconds=CHANNEL_INTERVAL_SECONDS),
        id="job_channel_task",
        name="频道定时采集",
        max_instances=3,
        misfire_grace_time=60,
        next_run_time=now,
    )

    # 资源定时更新：启动即执行一次，之后每 12 小时刷新一次。
    # 浏览器自动化重且不可并发，max_instances=1；coalesce 合并堆积的错过任务。
    scheduler.add_job(
        _safe_run,
        args=["资源定时更新", run_resource_update_task],
        trigger=IntervalTrigger(seconds=RESOURCE_INTERVAL_SECONDS),
        id="job_resource_update",
        name="资源定时更新",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=300,
        next_run_time=now,
    )

    return scheduler


def main() -> None:
    """启动调度器并等待退出信号。"""
    scheduler = build_scheduler()
    scheduler.start()

    logger.info("🕷️ 数据采集调度器已启动，注册任务：")
    for job in scheduler.get_jobs():
        logger.info(
            "  - [%s] %s | 下次触发: %s",
            job.id,
            job.name,
            job.next_run_time,
        )

    def _shutdown(signum, frame):
        logger.info("收到退出信号，正在关闭数据采集调度器...")
        scheduler.shutdown(wait=True)
        logger.info("数据采集调度器已关闭")
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    while True:
        time.sleep(60)


if __name__ == "__main__":
    main()
