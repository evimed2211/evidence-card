# -*- coding: utf-8 -*-
"""
task_recovery.py —— 进程意外退出后，任务自动接着跑

问题：
  任务从 M1 领取后，M1/M2/M3 都在本进程内存里流转（M3 队列是内存 queue）。
  进程一旦退出（被 kill、崩溃、重启），正在跑和排队中的任务就丢了：
    - 任务文档停在 crawling / completed 等中间态，不会再被领取；
    - 正在处理的素材停在 process_status=2，也不会再被领取。

做法：
  1. 领取任务时（crawler_scheduler.run_search_task）在任务文档上写 inflight_pid / inflight_at，
     任务收尾（_finalize）时清掉；
  2. 服务启动时（recover_on_startup）：
       a. 素材 process_status=2 → 0，MySQL 里对应的半成品卡片（status≠1）置 0；
       b. 任务文档带 inflight_pid、且该进程已经不存在的 → 重置为 pending，M1 会重新领取接着跑；
          · 方向任务：清空上一轮采集结果（与重新提交一致），并把 target_cards 扣掉上一轮已出的卡，避免超量出卡；
          · 已被 /api/stop-task 要求停止的任务：不续跑，直接标记 cancelled。
  已经落库的卡片不会重复生成：方向任务按批次黑名单 + 全局标题去重拦截，素材驱动的任务只处理 process_status=0 的素材。

环境变量：AUTO_RESUME_TASKS=1（默认开启；设为 0 则只回滚素材、不自动续跑任务）
"""

import os
import time
import datetime
from typing import Any, Callable, Dict, Optional

from loggers import logger

AUTO_RESUME = os.getenv("AUTO_RESUME_TASKS", "1").strip().lower() not in ("0", "false", "no", "off")


def inflight_fields() -> Dict[str, Any]:
    """领取任务时一起 $set 的字段"""
    return {"inflight_pid": os.getpid(), "inflight_at": datetime.datetime.now()}


def clear_task_inflight(craw_collection, task_id: str) -> None:
    try:
        craw_collection.update_one({"_id": task_id}, {"$unset": {"inflight_pid": "", "inflight_at": ""}})
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[任务恢复] 清除 inflight 标记失败 task_id={task_id}: {e}")


def _pid_alive(pid: Any) -> bool:
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return False
    if pid <= 0 or pid == os.getpid():
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def rollback_inflight_materials(material_collection, get_db_connection: Callable, reason: str) -> int:
    """素材 process_status=2 → 0，MySQL 对应半成品卡片置 0。返回回滚的素材条数"""
    stuck_docs = list(material_collection.find({"process_status": 2}, {"title": 1}))
    if not stuck_docs:
        return 0
    res = material_collection.update_many(
        {"process_status": 2},
        {"$set": {"process_status": 0, "error_message": reason}},
    )
    titles = [d["title"] for d in stuck_docs if d.get("title")]
    if titles:
        conn = None
        try:
            conn = get_db_connection()
            with conn.cursor() as cursor:
                ph = ",".join(["%s"] * len(titles))
                cursor.execute(f"UPDATE evidence_card SET status = 0 WHERE title IN ({ph}) AND status != 1",
                               tuple(titles))
                rows = cursor.rowcount
            conn.commit()
            logger.info(f"[任务恢复] MySQL 半成品卡片置 0：{rows} 条")
        except Exception as e:  # noqa: BLE001
            logger.error(f"[任务恢复] MySQL 半成品回滚失败: {e}")
        finally:
            if conn:
                conn.close()
    return res.modified_count


def _cards_since(get_db_connection: Callable, batch_id: str, since: datetime.datetime) -> int:
    """批次在 since 之后新出的正常卡片数"""
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM evidence_card WHERE batch_id = %s AND status = 1 AND create_time >= %s",
                (batch_id, since),
            )
            row = cursor.fetchone()
        return int(row[0] if not isinstance(row, dict) else list(row.values())[0])
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[任务恢复] 统计批次已出卡数失败 batch_id={batch_id}: {e}")
        return 0
    finally:
        if conn:
            conn.close()


def recover_on_startup(craw_collection, material_collection, get_db_connection: Callable) -> Dict[str, int]:
    """服务启动、worker 开始领任务之前调用一次"""
    summary = {"materials": 0, "resumed": 0, "cancelled": 0}

    try:
        summary["materials"] = rollback_inflight_materials(
            material_collection, get_db_connection, "服务重启，处理中的素材已回滚为未处理")
        if summary["materials"]:
            logger.info(f"[任务恢复] 素材 process_status 2→0：{summary['materials']} 条")
    except Exception as e:  # noqa: BLE001
        logger.error(f"[任务恢复] 素材回滚失败: {e}")

    if not AUTO_RESUME:
        logger.info("[任务恢复] AUTO_RESUME_TASKS=0，不自动续跑任务")
        return summary

    try:
        docs = list(craw_collection.find({"inflight_pid": {"$exists": True}}))
    except Exception as e:  # noqa: BLE001
        logger.error(f"[任务恢复] 查询中断任务失败: {e}")
        return summary

    now_ms = int(time.time() * 1000)
    for d in docs:
        tid = d.get("_id")
        if _pid_alive(d.get("inflight_pid")):
            continue  # 另一个仍在运行的进程领走的，不动
        unset = {"inflight_pid": "", "inflight_at": ""}
        try:
            if d.get("cancel_requested"):
                unset.update({"cancel_requested": "", "cancel_requested_at": ""})
                craw_collection.update_one({"_id": tid}, {"$set": {"status": "cancelled", "updated_time": now_ms},
                                                          "$unset": unset})
                summary["cancelled"] += 1
                logger.info(f"[任务恢复] 任务 {tid} 中断前已被要求停止，标记为 cancelled")
                continue

            fields: Dict[str, Any] = {"status": "pending", "scheduled_time": 0, "updated_time": now_ms,
                                      "resumed_at": now_ms}
            note = ""
            if d.get("direction"):
                # 与重新提交一致：清掉上一轮采集结果，重新采集
                fields["article_ids"] = []
                fields["article_count"] = 0
                target = int(d.get("target_cards") or 0)
                since = d.get("inflight_at")
                batch = d.get("card_batch_id") or tid
                if target and isinstance(since, datetime.datetime):
                    produced = _cards_since(get_db_connection, batch, since)
                    fields["target_cards"] = max(0, target - produced)
                    note = f"，上一轮已出 {produced} 张，剩余目标 {fields['target_cards']} 张"
            craw_collection.update_one({"_id": tid}, {"$set": fields, "$unset": unset, "$inc": {"resume_count": 1}})
            summary["resumed"] += 1
            logger.info(f"[任务恢复] 任务 {tid} 上次被中断（原状态 {d.get('status')}），已重置为 pending 自动续跑{note}")
        except Exception as e:  # noqa: BLE001
            logger.error(f"[任务恢复] 重置任务失败 task_id={tid}: {e}")

    logger.info(f"[任务恢复] 启动恢复完成：素材回滚 {summary['materials']} 条，续跑任务 {summary['resumed']} 个，"
                f"标记取消 {summary['cancelled']} 个")
    return summary
