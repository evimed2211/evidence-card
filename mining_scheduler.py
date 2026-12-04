#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
线索挖掘调度器（APScheduler 入口）

注册挖掘链 A 的定时任务，统一管理调度频率和异常处理。
运行方式：python mining_scheduler.py

任务链路：
  job_embedding  →  job_cluster  →  job_mining  →  job_cleanup
  job_oneshot_task 独立轮询 crawled 状态的一次性任务
"""
import signal
import sys
import time
from datetime import datetime

from apscheduler.executors.pool import ThreadPoolExecutor
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from loggers import logger

# ------------------------------------------------------------------------
# Job 启用开关（改这里控制哪些 job 注册到调度器）
# ---------------------------------------------------------------------------

JOB_ENABLED = {
    "embedding": True,      # Embedding 生成（每 10 分钟）
    "cluster": True,         # 链路 A-1：事件聚类（每 20 分钟）
    "mining": True,         # 链路 A-2：医学主题挖掘（每 30 分钟）
    "cleanup": True,        # 数据清理：清理旧 embedding（每天 00:00）
    "oneshot_task": False,   # Oneshot 任务处理
}


# ---------------------------------------------------------------------------
# Job 包装：统一异常捕获，防止单个 job 崩溃影响调度器
# ---------------------------------------------------------------------------

def _safe_run(job_name: str, job_func, silent: bool = False) -> None:
    """
    安全运行 job

    Args:
        job_name: job 名称
        job_func: job 函数
        silent: 是否静默模式（不打印开始/完成日志）
    """
    if not silent:
        logger.info(">>> Job 开始: %s", job_name)
    try:
        job_func()
    except Exception:
        logger.exception("Job 异常: %s", job_name)
    else:
        if not silent:
            logger.info("<<< Job 完成: %s", job_name)


def run_embedding():
    from mining.job_embedding import run
    _safe_run("Embedding生成", run)


def run_cluster():
    from mining.job_cluster import run
    _safe_run("链路A-1-事件聚类", run)


def run_mining():
    from mining.job_mining import run
    _safe_run("链路A-2-医学主题挖掘", run)


def run_cleanup():
    from mining.job_cleanup import run
    _safe_run("数据清理", run)


def run_oneshot_task():
    from mining.job_oneshot_task import run
    _safe_run("Oneshot任务处理", run, silent=True)


def run_oneshot_task_by_id(task_id: str) -> dict:
    """执行指定 task_id 的一次性挖掘任务。"""
    from mining.job_oneshot_task import process_oneshot_task_by_id

    return process_oneshot_task_by_id(task_id)


# ---------------------------------------------------------------------------
# 调度器配置
# ---------------------------------------------------------------------------

def build_scheduler() -> BackgroundScheduler:
    executors = {
        # 增加线程池大小以支持多个 oneshot 任务并发执行
        # oneshot 任务可能并发10个 + 其他定时任务5个 = 至少需要15个线程
        "default": ThreadPoolExecutor(max_workers=15),
    }
    scheduler = BackgroundScheduler(executors=executors, timezone="Asia/Shanghai")

    # 所有 job 统一设 next_run_time=now：启动后立即先跑一次，之后再按各自 trigger 间隔运行。
    # 否则 IntervalTrigger 默认要等满一个间隔才首次触发，调试时很不方便。
    now = datetime.now()

    # Embedding生成：每10分钟运行一次（与采集频率对齐）
    if JOB_ENABLED["embedding"]:
        scheduler.add_job(
            run_embedding,
            trigger=IntervalTrigger(minutes=10),
            id="job_embedding",
            name="Embedding生成",
            max_instances=1,
            misfire_grace_time=300,
            next_run_time=now,
        )

    # 链路A-1 事件聚类：每20分钟运行一次（纯计算，可跑得勤）
    if JOB_ENABLED["cluster"]:
        scheduler.add_job(
            run_cluster,
            trigger=IntervalTrigger(minutes=20),
            id="job_cluster",
            name="链路A-1-事件聚类",
            max_instances=1,
            misfire_grace_time=300,
            next_run_time=now,
        )

    # 链路A-2 医学主题挖掘：每30分钟运行一次（AI 调用较重，与聚类解耦）
    if JOB_ENABLED["mining"]:
        scheduler.add_job(
            run_mining,
            trigger=IntervalTrigger(minutes=30),
            id="job_mining",
            name="链路A-2-医学主题挖掘",
            max_instances=1,
            misfire_grace_time=300,
            next_run_time=now,
        )

    # 数据清理：每天 00:00 运行（清理旧 embedding）
    if JOB_ENABLED["cleanup"]:
        scheduler.add_job(
            run_cleanup,
            trigger=CronTrigger(hour=0, minute=0),
            id="job_cleanup",
            name="数据清理",
            max_instances=1,
            misfire_grace_time=600,
            next_run_time=now,  # 启动时立即执行一次
        )

    # Oneshot 任务处理：每 5 秒运行一次
    # 允许并发执行多个任务实例，避免单个慢任务阻塞其他任务
    if JOB_ENABLED["oneshot_task"]:
        scheduler.add_job(
            run_oneshot_task,
            trigger=IntervalTrigger(seconds=5),
            id="job_oneshot_task",
            name="Oneshot任务处理",
            max_instances=10,  # 允许最多10个任务并发执行
            misfire_grace_time=60,
            next_run_time=now,  # 启动时立即执行一次
        )

    return scheduler


# ---------------------------------------------------------------------------
# 主进程
# ---------------------------------------------------------------------------

def main() -> None:

    scheduler = build_scheduler()
    scheduler.start()
    logger.info("调度器已启动，注册任务：")
    for job in scheduler.get_jobs():
        logger.info("  - [%s] %s | 下次触发: %s", job.id, job.name, job.next_run_time)

    # 优雅退出：捕获 SIGINT / SIGTERM
    def _shutdown(signum, frame):
        logger.info("收到退出信号，正在安全关闭调度器...")

        try:
            # 1. 暂停所有任务调度，阻止产生新的触发计划
            scheduler.pause()
            # 2. 清空队列中的所有待办任务，防止后台轮询线程拿到旧任务去提交
            scheduler.remove_all_jobs()
        except Exception as e:
            logger.debug(f"清理任务队列时发生异常 (可忽略): {e}")

        # 3. 此时再进行非阻塞关闭，就不会有任务往已关闭的线程池里撞了
        scheduler.shutdown(wait=False)

        logger.info("数据采集调度器已安全退出")
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    # 保持主线程存活
    try:
        while True:
            time.sleep(60)
    except (KeyboardInterrupt, SystemExit):
        logger.info("主循环中断，准备退出...")
    finally:
        # 只要主线程跳出循环，强制关闭调度器
        if scheduler.running:
            scheduler.shutdown(wait=False)


if __name__ == "__main__":
    main()
