from datetime import datetime

from ..db import mongo
from ..db import redis
from ..utils import logger


async def save_task_record(task_id: str, start_datetime: datetime, end_datetime: datetime, status: str):
    """
    将任务记录追加到 Redis 缓冲区（由定时任务批量写入 MongoDB）

    为缓解 MongoDB 写压力，任务记录不再逐条 insert_one，而是先缓冲在 Redis，
    再由 flush_task_buffer() 定时批量入库。

    缓冲区中 datetime 以 ISO 8601 字符串（东八区）存储，入库时再还原为 datetime。

    Args:
        task_id: 任务ID
        start_datetime: 开始时间（东八区 aware datetime）
        end_datetime: 结束时间（东八区 aware datetime）
        status: 任务状态 ("success" / "failed")
    """
    try:
        record = {
            "task_id": task_id,
            "start_datetime": start_datetime.isoformat(),
            "end_datetime": end_datetime.isoformat(),
            "duration": (end_datetime - start_datetime).total_seconds(),
            "status": status,
        }
        await redis.task_buffer.append(record)
        logger.info(f"任务记录已进入缓冲区: {task_id}, 状态: {status}")
    except Exception as e:
        logger.error(f"任务记录写入缓冲区失败: {task_id}, 错误: {e}")


async def flush_task_buffer():
    """
    将 Redis 缓冲区中的任务记录批量写入 MongoDB

    定时任务调用。执行步骤：
    1. 原子取出缓冲区全部记录并清空
    2. 将 ISO 字符串还原为东八区 aware datetime
    3. 按月份分组，分别 insert_many 到对应的按月分表集合

    Returns:
        int: 写入的记录条数
    """
    try:
        records = await redis.task_buffer.drain()
        if not records:
            return 0

        # 按月份集合分组
        grouped = {}
        for record in records:
            start_dt = datetime.fromisoformat(record["start_datetime"])
            end_dt = datetime.fromisoformat(record["end_datetime"])
            doc = {
                "task_id": record["task_id"],
                "start_datetime": start_dt,
                "end_datetime": end_dt,
                "duration": record["duration"],
                "status": record["status"],
            }
            coll_name = mongo.task_records.collection_name(start_dt)
            grouped.setdefault(coll_name, []).append(doc)

        # 分集合批量写入
        total_written = 0
        for coll_name, docs in grouped.items():
            collection = mongo.task_records.get_collection_by_name(coll_name)
            await collection.insert_many(docs)
            await ensure_index(collection)
            total_written += len(docs)

        logger.info(f"缓冲区批量入库完成：共 {total_written} 条记录，涉及 {len(grouped)} 个集合")
        return total_written
    except Exception as e:
        logger.error(f"缓冲区批量入库失败: {e}")
        return 0


async def ensure_index(collection):
    """
    确保集合有正确的索引

    Args:
        collection: MongoDB collection 对象
    """
    try:
        # 检查索引是否存在
        indexes = await collection.index_information()
        if 'start_time_-1' not in indexes:
            await collection.create_index([("start_datetime", -1)])
            logger.info(f"已为 {collection.name} 创建索引")
    except Exception as e:
        logger.warning(f"创建索引失败: {e}")


async def query_period_stats(start_datetime: datetime, end_datetime: datetime):
    """
    查询指定时间段的任务统计

    Args:
        start_datetime: 开始时间
        end_datetime: 结束时间

    Returns:
        dict: 统计数据
    """
    pipeline = _get_pipeline(start_datetime, end_datetime)
    total = 0
    success = 0
    failed = 0
    total_duration = 0.0

    collections_list = mongo.task_records.get_range_collection(start_datetime, end_datetime)
    for collection in collections_list:
        try:
            cursor = await collection.aggregate(pipeline)
            async for result in cursor:
                total += result.get('total', 0)
                success += result.get('success', 0)
                failed += result.get('failed', 0)
                total_duration += result.get('total_duration', 0.0)
        except Exception as e:
            logger.warning(f"查询集合 {collection.name} 失败: {e}")
            continue

    # 计算平均时长和成功率
    avg_duration = total_duration / total if total > 0 else 0
    success_rate = success / total if total > 0 else 0.0

    return {
        'total': total,
        'success': success,
        'failed': failed,
        'success_rate': round(success_rate, 4),
        'avg_duration': round(avg_duration, 2),
        'start_time': start_datetime.replace(microsecond=0).isoformat(),
        'end_time': end_datetime.replace(microsecond=0).isoformat(),
    }


async def recompute_global_stats():
    """
    扫描所有任务记录集合（含归档），重新计算全局累计统计

    用于冷启动时从 MongoDB 恢复 Redis 全局计数器的真实值。
    不包含 processing（正在处理数），该字段为瞬时状态，冷启动应重置为 0。

    Returns:
        dict: {'total', 'success', 'failed', 'total_duration'}
    """
    total = 0
    success = 0
    failed = 0
    total_duration = 0.0

    pipeline = _get_global_pipeline()

    # 收集所有任务记录集合 + 归档集合
    all_collections = await mongo.task_records.list_collection_names()
    record_coll_names = [
        name for name in all_collections
        if name.startswith('task_records_')
    ]

    collections = [mongo.task_records.get_collection_by_name(name) for name in record_coll_names]
    for collection in collections:
        try:
            cursor = await collection.aggregate(pipeline)
            async for result in cursor:
                total += result.get('total', 0)
                success += result.get('success', 0)
                failed += result.get('failed', 0)
                total_duration += result.get('total_duration', 0.0)
        except Exception as e:
            logger.warning(f"扫描集合 {collection.name} 失败: {e}")
            continue

    return {
        'total': total,
        'success': success,
        'failed': failed,
        'total_duration': round(total_duration, 2),
    }


def _get_pipeline(start_datetime, end_datetime):
    pipeline = [
        {
            "$match": {
                "start_datetime": {"$gte": start_datetime, "$lte": end_datetime},
            },
        },
        {
            "$group": {
                "_id": None,
                "total": {"$sum": 1},
                "success": {
                    "$sum": {"$cond": [{"$eq": ["$status", "success"]}, 1, 0]}
                },
                "failed": {
                    "$sum": {"$cond": [{"$eq": ["$status", "failed"]}, 1, 0]}
                },
                "total_duration": {"$sum": "$duration"},
            },
        },
    ]
    return pipeline


def _get_global_pipeline():
    """全局累计统计的聚合管道（不限时间范围）"""
    pipeline = [
        {
            "$group": {
                "_id": None,
                "total": {"$sum": 1},
                "success": {
                    "$sum": {"$cond": [{"$eq": ["$status", "success"]}, 1, 0]}
                },
                "failed": {
                    "$sum": {"$cond": [{"$eq": ["$status", "failed"]}, 1, 0]}
                },
                "total_duration": {"$sum": "$duration"},
            },
        },
    ]
    return pipeline
