import asyncio
from datetime import datetime

from config import TZ_CST
from . import docs_records
from . import stats
from ..db import redis
from ..utils import logger

# MongoDB 刷新间隔（秒）
SYNC_INTERVAL = 300

# 预设时间段（与 stats 保持一致）
PRESET_PERIODS = stats.PRESET_PERIODS

# 全局累计（全生命周期）在缓存中的 period 键名
TOTAL_KEY = 'total'


async def get_docs_stats(period=None, start=None, end=None, fresh=False):
    """
    获取文档去重统计数据

    数据来源优先级：Redis 缓存 > MongoDB 实时查询。
    文档以 doc_id 去重计数，无成败概念（success=total, failed=0, success_rate=1.0）。

    Args:
        period: 预设时间段字符串（如 '1h', '7d', 'today'）；特殊值 'total' 表示
                全生命周期累计（所有含 created_at 的文档去重总数）
        start: ISO 8601 开始时间字符串
        end: ISO 8601 结束时间字符串
        fresh: 是否主动触发一次刷新后再返回最新数据。受冷却锁限流。

    Returns:
        Tuple[dict, bool]: (统计数据, 本次数据是否来自 MongoDB 实时查询)

    Raises:
        ValueError: start/end 不完整，或时间格式非法
        humanfriendly.InvalidTimespan: period 格式非法
    """
    # 情况1：有 period 参数
    if period:
        # period=total：全生命周期累计
        if period == 'total':
            cached = await redis.docs_stats_cache.get_preset(TOTAL_KEY)
            if cached is not None:
                return cached, False
            data = await docs_records.query_total_docs()
            await redis.docs_stats_cache.set_preset(TOTAL_KEY, data)
            return data, True

        is_preset = period in PRESET_PERIODS

        # 主动刷新：抢到该 period 的独立锁则绕过缓存实时查库
        if fresh and await redis.docs_stats_cache.try_acquire_fresh_lock(scope=period):
            return await _period_fresh(period, is_preset), True

        # 优先读缓存
        cached = await redis.docs_stats_cache.get_preset(period)
        if cached is not None:
            return cached, False

        # 缓存未命中，实时查 MongoDB 并回写缓存
        return await _period_fresh(period, is_preset), True

    # 情况2：有 start 和 end 参数
    elif start and end:
        cached = await redis.docs_stats_cache.get_range(start, end)
        if cached is not None:
            return cached, False
        start_dt, end_dt = stats.resolve_time_range(start, end)
        data = await docs_records.query_period_docs(start_dt, end_dt)
        await redis.docs_stats_cache.set_range(start, end, data)
        return data, True

    # 情况3：start/end 不完整
    elif start or end:
        raise ValueError("start 和 end 参数必须同时提供")

    # 情况4：无参数，返回全局累计 + 所有预设时间段
    else:
        refreshed = False
        if fresh and await redis.docs_stats_cache.try_acquire_fresh_lock():
            await refresh_docs_stats_cache()
            refreshed = True

        result = {}
        # 全局累计（读缓存，未命中降级实时查询）
        cached = await redis.docs_stats_cache.get_preset(TOTAL_KEY)
        if cached is not None:
            result['total'] = cached
        else:
            result['total'] = await docs_records.query_total_docs()
        # 预设时间段（读缓存，未命中降级实时查询）
        for p in PRESET_PERIODS:
            cached = await redis.docs_stats_cache.get_preset(p)
            if cached is not None:
                result[p] = cached
            else:
                start_dt, end_dt = stats.resolve_start_time(p)
                result[p] = await docs_records.query_period_docs(start_dt, end_dt)
        return result, refreshed


async def _period_fresh(period, is_preset):
    """实时查库并按 period 类型选择 TTL 回写缓存"""
    start_dt, end_dt = stats.resolve_start_time(period)
    data = await docs_records.query_period_docs(start_dt, end_dt)
    if is_preset:
        await redis.docs_stats_cache.set_preset(period, data)
    else:
        await redis.docs_stats_cache.set_preset(period, data, expire=redis.docs_stats_cache.PERIOD_EXPIRE)
    return data


async def refresh_docs_stats_cache():
    """
    刷新文档统计缓存（定时任务与冷启动共用）

    重算全局累计（去重总数）与所有预设时间段，覆盖写入 Redis 缓存。
    文档直接读库，无缓冲落盘、无实时计数器校正，故流程比 stats 简单。
    """
    now = datetime.now(TZ_CST)

    # 全局累计
    try:
        total = await docs_records.query_total_docs()
        await redis.docs_stats_cache.set_preset(TOTAL_KEY, total)
    except Exception as e:
        logger.error(f"刷新文档全局累计失败: {e}")

    # 预设时间段（并发重算）
    try:
        tasks = []
        for p in PRESET_PERIODS:
            start_dt, end_dt = stats.resolve_start_time(p, now=now)
            tasks.append(docs_records.query_period_docs(start_dt, end_dt))
        stats_list = await asyncio.gather(*tasks)
        for p, data in zip(PRESET_PERIODS, stats_list):
            await redis.docs_stats_cache.set_preset(p, data)
        logger.info("文档预设时间段缓存已刷新")
    except Exception as e:
        logger.error(f"刷新文档预设缓存失败: {e}")


