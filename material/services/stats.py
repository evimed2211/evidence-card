import asyncio
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import Tuple

from humanfriendly import parse_timespan

from config import TZ_CST
from services.mongodb import material_data_async_collection
from . import task_records
from ..db import redis
from ..utils import logger

# MongoDB 同步间隔（秒）
SYNC_INTERVAL = 300

# 预设时间段（无参数查询时返回这些时间段的统计）
PRESET_PERIODS = ['today', '5m', '30m', '1h', '12h', '1d', '3d', '7d', '14d', '30d']


async def get_stats(period=None, start=None, end=None, fresh=False):
    """
    获取任务统计数据

    数据来源优先级：Redis 缓存 > MongoDB 实时查询。

    Args:
        period: 预设时间段字符串（如 '1h', '7d', 'today'）；特殊值 'total' 表示
                全生命周期累计数据（实时全局计数器）
        start: ISO 8601 开始时间字符串
        end: ISO 8601 结束时间字符串
        fresh: 是否主动触发一次刷新后再返回最新数据。受冷却锁限流（冷却期内的重复请求直接返回当前缓存）。

    Returns:
        Tuple[dict, bool]: (统计数据, 本次是否真的触发了刷新)
            - 无参数时数据：{'total': {...全局累计...}, '1h': {...}, ..., '30d': {...}}
            - 有参数时数据：{total, success, failed, success_rate, avg_duration, start_time, end_time}
            - refreshed 仅在 fresh=True 且成功抢到冷却锁并完成刷新时为 True

    Raises:
        ValueError: start/end 不完整，或时间格式非法
        humanfriendly.InvalidTimespan: period 格式非法
    """
    # 情况1：有 period 参数
    if period:
        # period=total：返回全生命周期累计数据（实时全局计数器）
        if period == 'total':
            return await redis.task_stats.get(), False

        is_preset = period in PRESET_PERIODS

        # 主动刷新
        if fresh and await redis.stats_cache.try_acquire_fresh_lock(scope=period):
            return await period_fresh(period, is_preset), True

        # 优先读缓存
        cached = await redis.stats_cache.get_preset(period)
        if cached is not None:
            return cached, False

        # 缓存未命中，实时查 MongoDB 并回写缓存
        return await period_fresh(period, is_preset), True

    # 情况2：有 start 和 end 参数
    elif start and end:
        # 先查区间缓存
        cached = await redis.stats_cache.get_range(start, end)
        if cached is not None:
            return cached, False
        # 未命中：查 MongoDB 并回写缓存
        start_dt, end_dt = resolve_time_range(start, end)
        stats = await task_records.query_period_stats(start_dt, end_dt)
        await redis.stats_cache.set_range(start, end, stats)
        return stats, True

    # 情况3：start/end 不完整
    elif start or end:
        raise ValueError("start 和 end 参数必须同时提供")

    # 情况4：无参数，返回全局累计 + 所有预设时间段
    else:
        # fresh：尝试抢冷却锁，抢到才触发全量刷新（限流）
        refreshed = False
        if fresh and await redis.stats_cache.try_acquire_fresh_lock():
            await refresh_stats_cache()
            refreshed = True

        result = {}
        # 全局累计（实时计数器）
        result['total'] = await redis.task_stats.get()
        # 预设时间段（读缓存，未命中的降级为实时查询）
        for p in PRESET_PERIODS:
            cached = await redis.stats_cache.get_preset(p)
            if cached is not None:
                result[p] = cached
            else:
                start_dt, end_dt = resolve_start_time(p)
                result[p] = await task_records.query_period_stats(start_dt, end_dt)
        return result, refreshed


async def period_fresh(period, is_preset):
    start_dt, end_dt = resolve_start_time(period)
    stats = await task_records.query_period_stats(start_dt, end_dt)
    if is_preset:
        await redis.stats_cache.set_preset(period, stats)
    else:
        await redis.stats_cache.set_preset(period, stats, expire=redis.stats_cache.PERIOD_EXPIRE)
    return stats


async def refresh_stats_cache():
    """
    刷新统计缓存（定时任务与冷启动共用）

    严格按顺序执行，保证重算时 MongoDB 已是最新：
    1. flush 任务缓冲区到 MongoDB
    2. 扫描 MongoDB 校正 Redis 全局计数器，并同步到 material_data_async_collection
    3. 从 MongoDB 重算所有预设时间段，覆盖写入 Redis 预设缓存
    """
    # 1. 先落盘缓冲区，保证后续重算能读到最新数据
    try:
        await task_records.flush_task_buffer()
    except Exception as e:
        logger.error(f"刷新缓存-落盘缓冲区失败: {e}")

    # 2. 校正全局计数器
    try:
        await _recompute_and_sync_global()
    except Exception as e:
        logger.error(f"刷新缓存-校正全局计数器失败: {e}")

    # 3. 重算预设时间段缓存
    try:
        await _refresh_preset_cache()
    except Exception as e:
        logger.error(f"刷新缓存-重算预设缓存失败: {e}")


async def _recompute_and_sync_global():
    """扫描 MongoDB 重算全局累计，校正 Redis 计数器并同步到持久化文档"""
    global_stats = await task_records.recompute_global_stats()

    # 校正 Redis 全局计数器（processing 是瞬时状态，不在此处理）
    await redis.task_stats.restore(
        total=global_stats['total'],
        success=global_stats['success'],
        failed=global_stats['failed'],
        total_duration=global_stats['total_duration'],
    )

    # 同步到 MongoDB 持久化文档（供下次冷启动快速恢复）
    processing = int(await redis.client.get(redis.task_stats.KEY_PROCESSING) or 0)
    completed = global_stats['success'] + global_stats['failed']
    avg_duration = global_stats['total_duration'] / completed if completed > 0 else 0
    await material_data_async_collection.update_one(
        {'_id': 'current'},
        {
            '$set': {
                'total': global_stats['total'],
                'success': global_stats['success'],
                'failed': global_stats['failed'],
                'processing': processing,
                'avg_duration': round(avg_duration, 2),
                'total_duration': global_stats['total_duration'],
                'updated_at': datetime.now(TZ_CST),
            }
        },
        upsert=True,
    )
    logger.info(f"全局计数器已校正并同步到 MongoDB: {global_stats}")


async def _refresh_preset_cache():
    """从 MongoDB 重算所有预设时间段，覆盖写入 Redis 预设缓存"""
    now = datetime.now(TZ_CST)

    # 并发重算所有预设
    tasks = []
    for p in PRESET_PERIODS:
        start_dt, end_dt = resolve_start_time(p, now=now)
        tasks.append(task_records.query_period_stats(start_dt, end_dt))
    stats_list = await asyncio.gather(*tasks)

    # 写入缓存
    for p, stats in zip(PRESET_PERIODS, stats_list):
        await redis.stats_cache.set_preset(p, stats)
    logger.info("预设时间段缓存已刷新")


def resolve_start_time(period: str, *, now: datetime = None) -> Tuple[datetime, datetime]:
    """
    将表示时间范围的字符串解析为对应的起始时间点。

    支持任意 N<unit> 写法（依赖 humanfriendly 解析）：
        - s 秒, m 分钟, h 小时, d 天, w 周, y 年
        - 例: 1h, 90m, 3d, 2w 均可
    另外保留日历边界特例 today（当天 0 点）。

    Args:
        period: 时间范围字符串，如 1h, 30d, today
        now: 参考的当前时间，默认东八区当前时间，主要便于测试。
             注意不能用 datetime.now() 作为默认值，那样会在导入时固化，
             故用 None 哨兵在调用时求值。

    Returns:
        Tuple[datetime, datetime]: (开始时间, 结束时间)，均为东八区 aware datetime

    Raises:
        humanfriendly.InvalidTimespan: period 无法被解析时抛出
    """
    if now is None:
        now = datetime.now(TZ_CST)
    # 确保 now 是东八区 aware datetime
    if now.tzinfo is None:
        now = now.replace(tzinfo=TZ_CST)

    if period == 'today':
        return now.replace(hour=0, minute=0, second=0, microsecond=0), now
    seconds = parse_timespan(period)
    return now - timedelta(seconds=seconds), now


def resolve_time_range(start: str, end: str) -> Tuple[datetime, datetime]:
    """
    将 ISO 8601 格式的开始/结束时间字符串解析为东八区的时间对象。

    无论传入字符串带何种时区信息（如 'Z'、'+00:00'、'+08:00'），
    均统一转换为东八区，并返回带时区信息（aware）的 datetime。

    如果传入的 ISO 8601 字符串没有时区后缀，则认定为 UTC +00:00，
    然后转换为东八区 +08:00。

    作为底层工具函数，除 start > end 外不做额外校验：
    传入非法格式时，由底层 datetime.fromisoformat 直接抛出异常。

    Args:
        start: ISO 8601 开始时间字符串，如 '2026-07-13T00:00:00+08:00'
        end:   ISO 8601 结束时间字符串

    Returns:
        Tuple[datetime, datetime]: (开始时间, 结束时间)，均为东八区 aware datetime

    Raises:
        ValueError: 格式非法，或 start > end
    """
    start_dt = _parse_iso_to_cst(start)
    end_dt = _parse_iso_to_cst(end)
    if start_dt > end_dt:
        raise ValueError(f"开始时间 {start} 不能晚于结束时间 {end}")
    return start_dt, end_dt


def _parse_iso_to_cst(value: str) -> datetime:
    """
    解析 ISO 8601 字符串并转换为东八区的 aware datetime。

    兼容 Python 3.8+：3.11 之前的 datetime.fromisoformat 不识别 'Z'
    后缀（前端 Date.toISOString() 会产生），故先替换为 '+00:00'。

    如果输入的字符串没有时区信息，则认定为 UTC +00:00。
    """
    # 兼容 3.8~3.10：将末尾的 'Z' 视为 UTC
    if value.endswith('Z'):
        value = value[:-1] + '+00:00'
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(TZ_CST)
