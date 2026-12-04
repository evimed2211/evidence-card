from services.mongodb import material_data_async_collection

from ..utils import logger


async def query_period_docs(start_datetime, end_datetime):
    """
    统计指定时间区间内的去重文档数

    文档以 doc_id 去重计数：同一 doc_id 的多条文本块记为 1 篇。
    文档本身无成功/失败概念，故 success=total、failed=0、success_rate=1.0。

    Args:
        start_datetime: 开始时间（东八区 aware datetime）
        end_datetime: 结束时间（东八区 aware datetime）

    Returns:
        dict: {total, success, failed, success_rate, start_time, end_time}
    """
    pipeline = _get_period_pipeline(start_datetime, end_datetime)
    total = await _run_count(pipeline)

    return _build_result(
        total,
        start_time=start_datetime.replace(microsecond=0).isoformat(),
        end_time=end_datetime.replace(microsecond=0).isoformat(),
    )


async def query_total_docs():
    """
    统计全生命周期的去重文档总数（所有含 created_at 字段的文档）

    Returns:
        dict: {total, success, failed, success_rate}
    """
    pipeline = _get_total_pipeline()
    total = await _run_count(pipeline)
    return _build_result(total)


async def _run_count(pipeline):
    """执行聚合管道，返回去重后的文档数量"""
    try:
        cursor = material_data_async_collection.aggregate(pipeline)
        result = await cursor.to_list(length=1)
        if result:
            return result[0].get('count', 0)
        return 0
    except Exception as e:
        logger.error(f"文档统计聚合失败: {e}")
        return 0


def _build_result(total, start_time=None, end_time=None):
    """构造统计结果。文档无成败概念：success=total, failed=0, success_rate=1.0"""
    success_rate = 1.0 if total > 0 else 0.0
    result = {
        'total': total,
        'success': total,
        'failed': 0,
        'success_rate': success_rate,
    }
    if start_time is not None:
        result['start_time'] = start_time
        result['end_time'] = end_time
    return result


def _get_period_pipeline(start_datetime, end_datetime):
    """时间区间内按 doc_id 去重计数的聚合管道"""
    return [
        {
            "$match": {
                "created_at": {"$gte": start_datetime, "$lte": end_datetime},
            },
        },
        {
            "$group": {"_id": "$doc_id"},
        },
        {
            "$count": "count",
        },
    ]


def _get_total_pipeline():
    """全局（含 created_at 的全部文档）按 doc_id 去重计数的聚合管道"""
    return [
        {
            "$match": {
                "created_at": {"$exists": True},
            },
        },
        {
            "$group": {"_id": "$doc_id"},
        },
        {
            "$count": "count",
        },
    ]
