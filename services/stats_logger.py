# -*- coding: utf-8 -*-
"""
stats_logger.py —— 卡片生成统计记录器（JSONL 文件）

职责：
  1. 记录每张卡片的处理统计（耗时、成功、通过率等）
  2. 追加写入 JSONL 文件（线程安全）
  3. 提供统计聚合查询（成功率、通过率、平均用时）

统计指标：
  - 生产成功率 = 成功生成数 / 总尝试数
  - 医学覆盖率（通过率）= 质检通过数 / 成功生成数
  - 单张平均用时 = 总耗时 / 处理数
"""

import os
import json
import threading
from datetime import datetime
from typing import Dict, Any, Optional, List
from filelock import FileLock

from loggers import logger

# 统计文件路径
STATS_FILE = "logs/card_generation_stats.jsonl"
STATS_LOCK = "logs/card_generation_stats.jsonl.lock"

# 内存锁（同进程多线程）
_write_lock = threading.Lock()


class StatsLogger:
    """卡片生成统计记录器"""

    def __init__(self, stats_file: str = STATS_FILE):
        self.stats_file = stats_file
        self.lock_file = f"{stats_file}.lock"

        # 确保目录存在
        os.makedirs(os.path.dirname(stats_file), exist_ok=True)

    def record(
        self,
        card_id: int = 0,
        task_id: Optional[str] = None,
        batch_id: Optional[str] = None,
        title: str = "",
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        duration_seconds: float = 0.0,
        generation_success: bool = False,
        audit_passed: Optional[bool] = None,
        score: Optional[int] = None,
        retry_count: int = 0,
        fail_reason: Optional[str] = None,
        fail_stage: Optional[str] = None
    ):
        """
        记录一条卡片处理统计

        Args:
            card_id: 卡片ID（失败为0）
            task_id: MongoDB task_id
            batch_id: 批次ID
            title: 卡片标题
            start_time: 开始时间
            end_time: 结束时间
            duration_seconds: 耗时（秒）
            generation_success: 是否生成成功
            audit_passed: 质检是否通过
            score: 质检分数
            retry_count: 重试次数
            fail_reason: 失败原因
            fail_stage: 失败阶段（generation/audit/other）
        """
        record = {
            "card_id": card_id,
            "task_id": task_id,
            "batch_id": batch_id,
            "title": title[:100] if title else "",  # 限制标题长度
            "start_time": start_time,
            "end_time": end_time,
            "duration_seconds": round(duration_seconds, 2),
            "generation_success": generation_success,
            "audit_passed": audit_passed,
            "score": score,
            "retry_count": retry_count,
            "fail_reason": fail_reason[:200] if fail_reason else None,  # 限制长度
            "fail_stage": fail_stage,
            "record_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }

        try:
            # 双重锁：内存锁 + 文件锁（支持多进程）
            with _write_lock:
                with FileLock(self.lock_file, timeout=10):
                    with open(self.stats_file, "a", encoding="utf-8") as f:
                        f.write(json.dumps(record, ensure_ascii=False) + "\n")

            logger.debug(f"[统计] 已记录：card_id={card_id}, success={generation_success}, duration={duration_seconds:.2f}s")

        except Exception as e:
            logger.error(f"[统计] 记录失败: {e}")

    def load_all(self) -> List[Dict[str, Any]]:
        """
        加载所有统计记录

        Returns:
            记录列表
        """
        if not os.path.exists(self.stats_file):
            return []

        records = []
        try:
            with open(self.stats_file, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        try:
                            records.append(json.loads(line))
                        except json.JSONDecodeError:
                            continue
        except Exception as e:
            logger.error(f"[统计] 加载失败: {e}")

        return records

    def get_statistics(self, batch_id: Optional[str] = None, task_id: Optional[str] = None) -> Dict[str, Any]:
        """
        统计聚合计算

        Args:
            batch_id: 过滤指定批次（可选）
            task_id: 过滤指定 task_id（可选）

        Returns:
            统计结果字典
        """
        records = self.load_all()

        # 过滤
        if batch_id:
            records = [r for r in records if r.get("batch_id") == batch_id]
        if task_id:
            records = [r for r in records if r.get("task_id") == task_id]

        if not records:
            return {
                "total_attempts": 0,
                "message": "无统计数据"
            }

        # 统计计算
        total_attempts = len(records)
        success_records = [r for r in records if r.get("generation_success")]
        success_count = len(success_records)
        passed_count = len([r for r in success_records if r.get("audit_passed")])

        # 成功率
        success_rate = round(success_count / total_attempts * 100, 2) if total_attempts > 0 else 0

        # 通过率（基于成功生成的卡片）
        pass_rate = round(passed_count / success_count * 100, 2) if success_count > 0 else 0

        # 平均用时（只统计成功生成的）
        durations = [r.get("duration_seconds", 0) for r in success_records if r.get("duration_seconds")]
        avg_duration = round(sum(durations) / len(durations), 2) if durations else 0
        min_duration = round(min(durations), 2) if durations else 0
        max_duration = round(max(durations), 2) if durations else 0

        # 平均分数
        scores = [r.get("score", 0) for r in success_records if r.get("score") is not None]
        avg_score = round(sum(scores) / len(scores), 2) if scores else 0

        return {
            "filter": {
                "batch_id": batch_id,
                "task_id": task_id
            },
            "total_attempts": total_attempts,          # 总尝试数
            "success_count": success_count,             # 生成成功数
            "success_rate": f"{success_rate}%",         # 生产成功率
            "passed_count": passed_count,               # 质检通过数
            "pass_rate": f"{pass_rate}%",               # 医学覆盖率（通过率）
            "avg_duration_seconds": avg_duration,       # 单张平均用时
            "min_duration_seconds": min_duration,       # 最短用时
            "max_duration_seconds": max_duration,       # 最长用时
            "avg_score": avg_score                      # 平均质检分数
        }

    def print_statistics(self, batch_id: Optional[str] = None, task_id: Optional[str] = None):
        """打印统计报告"""
        stats = self.get_statistics(batch_id, task_id)

        print("\n" + "=" * 80)
        print("📊 卡片生成统计报告")
        print("=" * 80)

        if batch_id:
            print(f"批次ID：{batch_id}")
        if task_id:
            print(f"任务ID：{task_id}")

        if stats.get("total_attempts", 0) == 0:
            print("暂无统计数据")
            print("=" * 80 + "\n")
            return

        print(f"\n【核心指标】")
        print(f"  生产成功率：{stats['success_rate']} ({stats['success_count']}/{stats['total_attempts']})")
        print(f"  医学覆盖率（通过率）：{stats['pass_rate']} ({stats['passed_count']}/{stats['success_count']})")
        print(f"  单张平均用时：{stats['avg_duration_seconds']} 秒")

        print(f"\n【详细统计】")
        print(f"  总尝试数：{stats['total_attempts']}")
        print(f"  生成成功：{stats['success_count']}")
        print(f"  质检通过：{stats['passed_count']}")
        print(f"  平均分数：{stats['avg_score']}")
        print(f"  最短用时：{stats['min_duration_seconds']} 秒")
        print(f"  最长用时：{stats['max_duration_seconds']} 秒")

        print("=" * 80 + "\n")


# 全局单例
_stats_logger = None


def get_stats_logger() -> StatsLogger:
    """获取全局统计记录器单例"""
    global _stats_logger
    if _stats_logger is None:
        _stats_logger = StatsLogger()
    return _stats_logger


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="卡片生成统计工具")
    parser.add_argument("--batch-id", type=str, default=None, help="过滤指定批次")
    parser.add_argument("--task-id", type=str, default=None, help="过滤指定任务")

    args = parser.parse_args()

    logger_instance = StatsLogger()
    logger_instance.print_statistics(batch_id=args.batch_id, task_id=args.task_id)
