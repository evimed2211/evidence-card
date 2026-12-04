# -*- coding: utf-8 -*-
# @Time    : 29.06.2026
# @File    : trace_logger.py
# @Software: PyCharm

"""
trace_logger.py - 记录任务全链路执行日志（M1 ~ M4）

对外统一使用四个阶段系统名：
  - SYSTEM_CLUE       ("线索发现系统")：任务创建/复用、M1 采集与线索挖掘
  - SYSTEM_MATERIAL   ("素材构建系统")：M2 文献检索词提炼与素材入库
  - SYSTEM_CARD       ("卡片生成系统")：M3 选题、去重、专区匹配、循证生成、质检发布
  - SYSTEM_CONVERSION ("风格转换系统")：M4 六平台图文生成与发布
"""

import datetime
from typing import Optional

from loggers import logger
from services.mongodb import trace_collection

SYSTEM_CLUE = "线索发现系统"
SYSTEM_MATERIAL = "素材构建系统"
SYSTEM_CARD = "卡片生成系统"
SYSTEM_CONVERSION = "风格转换系统"


class MongoTraceLogger:

    def append_log(
        self,
        task_id: Optional[str],
        system_name: str,
        message: str,
        task_name: Optional[str] = None,
        is_card_generated: bool = False,
        status: Optional[str] = None,
        user_id: Optional[str] = None,
    ) -> bool:
        """
        追加一条执行轨迹事件到 MongoDB evidence_log。

        :param task_id: 任务/执行单元 ID（为空时静默跳过）
        :param system_name: 阶段系统名（推荐使用 SYSTEM_* 常量）
        :param message: 面向前端展示的简洁进度文案
        :param task_name: 任务名称（仅首次/更新时传入）
        :param is_card_generated: 本次日志代表一张卡片成功发布时传 True，generated_card_count 自增 1
        :param status: 任务最外层状态（running / completed / failed / cancelled），不传则保持原值
        :param user_id: 任务归属用户 ID
        """
        if not task_id or not message:
            return False

        task_id = str(task_id).strip()
        if not task_id:
            return False

        now = datetime.datetime.now()
        time_str = now.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

        # 保持前端约定的 {system, message, time} 结构不变
        new_event = {
            "system": system_name,
            "message": message,
            "time": time_str,
        }

        set_fields = {
            "updated_at": now,
            "current_system": system_name,
        }

        if task_name:
            set_fields["task_name"] = task_name

        if status:
            set_fields["status"] = status

        if user_id:
            set_fields["user_id"] = user_id

        update_query = {
            "$setOnInsert": {
                "created_at": now,
            },
            "$set": set_fields,
            "$push": {
                "events": new_event,
            },
        }

        if is_card_generated:
            update_query["$inc"] = {"generated_card_count": 1}
        else:
            update_query["$setOnInsert"]["generated_card_count"] = 0

        if trace_collection is None:
            logger.warning(f"[TraceLogger] trace_collection 未初始化，跳过写入: [{system_name}] {message}")
            return False

        try:
            trace_collection.update_one(
                {"_id": task_id},
                update_query,
                upsert=True,
            )
            print(f"[{system_name}] {message}")
            return True
        except Exception as e:
            # 轨迹日志写入失败绝不能中断 M1~M4 主业务流程
            logger.warning(f"[TraceLogger] 写入轨迹失败 task_id={task_id}: {e}")
            return False


# 创建全局单例，供所有其他文件 import 使用
try:
    global_trace_logger = MongoTraceLogger()
    logger.info("✅ 全局 MongoTraceLogger 初始化成功")
except Exception as e:
    logger.error(f"❌ 全局 MongoTraceLogger 初始化失败: {e}")
    global_trace_logger = None  # 容错处理


def log_trace(
    task_id: Optional[str],
    system_name: str,
    message: str,
    *,
    task_name: Optional[str] = None,
    is_card_generated: bool = False,
    status: Optional[str] = None,
    user_id: Optional[str] = None,
) -> bool:
    """安全写入轨迹日志的便捷入口（自动判空并吞掉底层异常）。"""
    if not global_trace_logger or not task_id:
        return False
    return global_trace_logger.append_log(
        task_id=task_id,
        system_name=system_name,
        message=message,
        task_name=task_name,
        is_card_generated=is_card_generated,
        status=status,
        user_id=user_id,
    )