# -*- coding: utf-8 -*-
"""
generate_scheduler.py —— MongoDB 素材扫描 Agent

职责：
  1. 从 MongoDB 查询未处理的素材（process_status=0）
  2. 逐个生成证据卡片
  3. 失败重试控制（retry_count < 3）
  4. 更新处理状态
"""

import time
from datetime import datetime
from typing import Dict, Any, List, Optional
from pymongo import MongoClient
from services.trace_logger import log_trace, SYSTEM_CARD
from loggers import logger
from langgraph.graph import StateGraph, END
import re
from workflow.graph import build_single_card_workflow
from agents.topic_selection_agent import TopicSelectionAgent
from config import SKIP_TITLE_GENERATION_BATCH_IDS, MONGO_URI, MONGO_DATABASE, MONGO_COLLECTION, \
    BACK_SCAN_BATCH_SIZE, M3_MAX_RETRIES, TITLE_DEDUP_ENABLED, TITLE_DEDUP_THRESHOLD, \
    TITLE_DEDUP_ONLY_BATCH_CARDS, TITLE_DEDUP_REFRESH_SECONDS
from services.dao import CardRepository
from services.evidence_card_prompts import get_regenerate_card_id
from utils import vector_4b
from services.mongodb import client, db
from services.stats_logger import get_stats_logger
from services.title_dedup import TitleDeduplicator

# 标题去重：进程级单例，多个 M3 worker 线程共用同一份标题缓存与「生成中」占位
_TITLE_DEDUP = TitleDeduplicator(
    CardRepository,
    threshold=TITLE_DEDUP_THRESHOLD,
    only_batch_cards=TITLE_DEDUP_ONLY_BATCH_CARDS,
    refresh_seconds=TITLE_DEDUP_REFRESH_SECONDS,
)


class MongoDBScanAgent:
    """MongoDB 扫描 Agent（简化版）"""

    def __init__(self, mongo_uri: str, database: str, collection: str, batch_size: int = 10):
        """
        初始化 Agent (已改造为复用全局公共 MongoDB 连接)
        """
        # 保留参数签名，兼容 run_api_back.py 等旧代码的调用方式
        self.mongo_uri = mongo_uri
        self.database_name = database
        self.collection_name = collection
        self.batch_size = int(batch_size)
        self.max_cards: Optional[int] = None
        self.card_limit_reached = False
        # 从 config 取，别写死：/api/task-status 判断「还有多少素材可挖」时要用同一个值，
        # 两边不一致进度就会算错
        self.max_retries = M3_MAX_RETRIES

        # ================= 🌟 核心修改点：复用 services.mongodb 全局连接 =================
        if client is None or db is None:
            error_msg = "[MongoDB Agent] 全局 MongoDB 连接未就绪，请检查 services/mongodb.py"
            logger.error(error_msg)
            raise ConnectionError(error_msg)

        self.client = client
        self.db = db
        # 动态根据传入的 collection_name 从公共 db 获取集合对象
        self.collection = self.db[self.collection_name]

        logger.info(f"[MongoDB Agent] 成功复用全局 MongoDB 连接，当前操作集合：{self.collection_name}")
        # =================================================================================
        # ================= 🌟 修复点 1：将统计 Logger 提升为单例，避免在循环中重复创建 =================
        self.stats_logger = get_stats_logger()

        # 直接使用公共图，删除原来的 build_single_card_workflow 整个庞大方法！
        self.workflow = build_single_card_workflow()
        logger.info("[MongoDB Agent] 🧠 单卡片 LangGraph 工作流已初始化完成")

    def run(self, stop_event=None):
        """Agent 主循环"""
        logger.info("\n" + "=" * 80)
        logger.info("🤖 MongoDB Scan Agent 启动")
        logger.info("=" * 80 + "\n")

        # 打印初始统计
        self.print_statistics()
        iteration = 0

        while True:
            # 🌟 外层拦截：检测 API 下发的结束信号
            if stop_event and stop_event.is_set():
                logger.info("接收到 API 结束指令，后台自动挖掘任务安全退出！")
                break  # 直接退出死循环，结束该守护线程

            now = datetime.now()

            # =================  1. 时间限制校验  =================
            # 仅仅在早上 9 点 (含) 到晚上 6 点 (不含18:00及以后) 期间执行
            if not (9 <= now.hour < 18):
                logger.info(f"⏳ 当前时间 {now.strftime('%H:%M')} 不在 09:00-18:00 执行区间，休眠10分钟...")
                time.sleep(600)  # 休眠10分钟后再次检查
                continue

            # =================  2. 外层批次拦截 (用于长时间休眠)  =================
            today_processed_count = CardRepository.get_today_processed_count()
            if today_processed_count >= 50:
                logger.info(f"🛑 [批次熔断] 今天已生成 {today_processed_count} 个卡片，达到上限。休眠 1 小时...")
                time.sleep(3600)
                continue


            iteration += 1

            # 清理上一轮/其他进程遗留的僵尸数据
            self.cleanup_stale_processing(timeout_minutes=30)

            # 动态调整本次查询的 limit
            current_limit = min(self.batch_size, 100 - today_processed_count)
            docs = self.query_unprocessed(limit=current_limit)

            if not docs:
                logger.info("✅ 所有文档已处理完毕，等待新数据...")
                time.sleep(10)
                continue

            logger.info(f"\n{'=' * 80}")
            logger.info(f"[迭代 #{iteration}] 获取 {len(docs)} 条待处理文档")
            logger.info(f"{'=' * 80}\n")

            success_count = 0
            failed_count = 0

            # =================  3. 逐个处理  =================
            for i, doc in enumerate(docs, 1):
                # 🌟 内层拦截：如果在处理这批数据的中途点击了结束接口，立即打断后续执行
                if stop_event and stop_event.is_set():
                    logger.warning("🛑 接收到 API 结束指令，跳过本批次剩余文档，安全退出！")
                    break

                #  内层单条拦截 (防止并发超卖)
                # 每处理 1 条数据前，实时查一次 MySQL 确认总数
                real_time_count = CardRepository.get_today_processed_count()
                if real_time_count >= 100:
                    logger.warning(
                        f"🛑 [实时熔断] 检测到总生成量已达 {real_time_count}，可能被 API 模式抢占额度，立即中止本批次！")
                    break  # 直接跳出 for 循环，回到外层 while True 触发长时间休眠

                logger.info(f"  [{i}/{len(docs)}] 处理：{doc.get('title', '')[:40]}...")
                result = self.process_single_document(doc)

                if result["success"]:
                    success_count += 1
                else:
                    failed_count += 1

            logger.info(f"\n[迭代 #{iteration}] 完成：成功 {success_count}，失败 {failed_count}\n")

            if stop_event and stop_event.is_set():
                break

            # 每 10 次迭代打印统计
            if iteration % 10 == 0:
                self.print_statistics()

    def run_batch(self, task_id: str, task_name: str = "", cancel_check=None, topic_id: Optional[int] = None,
                  direction: Optional[str] = None, card_batch_id: Optional[str] = None,
                  max_cards: Optional[int] = None) -> Dict[str, int]:
        """
        处理指定 task_id 的所有未处理数据

        Args:
            task_id: 批次ID（方向任务下为执行单元 ID）
            task_name: 任务名称
            cancel_check: 取消状态检查的回调函数
            topic_id: 选题ID
            direction: 定向选题方向名，传了就按方向定义出题
            card_batch_id: 卡片入库的业务批次，为空则沿用 task_id

        Returns:
            {"cards_generated": 本次实际出卡数（质检通过且真正落库的卡片）}
        """
        self.max_cards = max_cards
        self.card_limit_reached = False
        # ================= 🌟 防御性清洗：防止 API 层传进来异常类型 =================
        if isinstance(task_name, list):
            logger.warning(f"⚠️ API 传递的 task_name 为列表格式 {task_name}，尝试提取文本...")
            task_name = task_name[0] if task_name else ""

        task_name = str(task_name).strip()
        if not task_name or task_name == "[]":
            task_name = f"未命名特殊任务_{task_id}"  # 终极兜底，保证一定是个合法字符串
        # =========================================================================

        logger.info("\n" + "=" * 80)
        logger.info(f"🤖 MongoDB Scan Agent 启动（task_id: {task_id}）{task_name}")
        logger.info("=" * 80 + "\n")

        # ================= 🌟 核心新增：直接拦截特殊批次并根据 task_name 生成 =================
        if task_id in SKIP_TITLE_GENERATION_BATCH_IDS:
            logger.info(
                f"[Batch: {task_id}] 🎯 命中直接生成特例，跳过MongoDB扫描，直接根据 task_name: 【{task_name}】 进行生成！")

            if cancel_check and cancel_check():
                logger.warning(f"[Batch: {task_id}] 🛑 接收到主动取消指令！")
                return {"cards_generated": 0}

            import time as _time
            stats_start = _time.time()
            stats_start_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            # 构造虚拟文档（绕过MongoDB process_status 管理，直接进入 generate_cards）
            mock_doc = {
                "_id": f"virtual_{task_id}",
                "task_id": task_id,
                "title": task_name,  # 核心：直接使用 task_name 作为原标题
                "text": "",  # 直接生成的卡片大多无需外部素材，给空字符串即可
                "topic_id": topic_id
            }

            result: Dict[str, Any] = {}
            try:
                log_trace(task_id, SYSTEM_CARD, f"开始按指定主题直接生成卡片「{task_name}」")

                # 直接调用底层的流转逻辑（因为 generate_cards 里已经有跳过标题提炼的判断，这会完美衔接）
                result = self.generate_cards(mock_doc, task_name=task_name, topic_id=topic_id) or {}

                stats_end = _time.time()
                stats_duration = stats_end - stats_start
                stats_end_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                if result.get("success"):
                    logger.info(f"\n[Batch: {task_id}] ✅ 特殊卡片生成成功 (卡片ID: {result.get('card_id')})\n")
                    self._record_stats(
                        card_id=result.get("card_id", 0),
                        task_id=task_id,
                        title=task_name,
                        start_time=stats_start_time,
                        end_time=stats_end_time,
                        duration=stats_duration,
                        generation_success=True,
                        audit_passed=result.get("audit_passed", True),
                        score=result.get("score"),
                        retry_count=0
                    )
                else:
                    logger.warning(f"\n[Batch: {task_id}] ❌ 特殊卡片生成失败: {result.get('error')}\n")
                    self._record_stats(
                        card_id=0,
                        task_id=task_id,
                        title=task_name,
                        start_time=stats_start_time,
                        end_time=stats_end_time,
                        duration=stats_duration,
                        generation_success=result.get("audit_passed") is not None,
                        audit_passed=result.get("audit_passed", False),
                        score=result.get("score"),
                        retry_count=0,
                        fail_reason=result.get("error", "未知错误"),
                        fail_stage="audit" if result.get("audit_passed") is not None else "generation"
                    )

            except Exception as e:
                logger.error(f"[Batch: {task_id}] ❌ 特殊卡片生成异常: {e}")
                stats_end = _time.time()
                self._record_stats(
                    card_id=0,
                    task_id=task_id,
                    title=task_name,
                    start_time=stats_start_time,
                    end_time=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    duration=stats_end - stats_start,
                    generation_success=False,
                    audit_passed=None,
                    score=None,
                    retry_count=0,
                    fail_reason=str(e),
                    fail_stage="exception"
                )

            # 🌟 重点：特殊任务处理完一次直接 return 返回，不会执行下方的 while 循环去查 MongoDB 导致直接退出！
            return {"cards_generated": 1 if result.get("success") and result.get("card_id") else 0}
        # =========================================================================================

        # 以下为原有的常规 MongoDB 扫描逻辑
        # 统计该 task_id 的数据
        total = self.collection.count_documents({"task_id": task_id})
        processed = self.collection.count_documents({"task_id": task_id, "process_status": 1})
        unprocessed = self.collection.count_documents({"task_id": task_id, "process_status": 0})

        logger.info(f"[Batch: {task_id}] 统计：")
        logger.info(f"  - 总数：{total}")
        logger.info(f"  - 已处理：{processed}")
        logger.info(f"  - 未处理：{unprocessed}\n")

        if unprocessed == 0:
            logger.info(f"[Batch: {task_id}] 所有数据已处理完毕")
            log_trace(task_id, SYSTEM_CARD, "当前无待处理文献素材")
            return {"cards_generated": 0}

        log_trace(task_id, SYSTEM_CARD, f"开始生成证据卡片，共 {unprocessed} 条待处理素材")

        iteration = 0
        total_success = 0
        total_failed = 0
        total_cards = 0  # 真正落库的卡片数（熔断跳过/标题重复跳过的 success 不算）

        while not self.card_limit_reached and (max_cards is None or total_cards < max_cards):
            #  中断检查：外层大循环
            if cancel_check and cancel_check():
                logger.warning(f"[Batch: {task_id}] 🛑 接收到主动取消指令，安全停止当前大循环！")
                break

            iteration += 1

            # 定期清理僵尸数据
            self.cleanup_stale_processing(timeout_minutes=30)

            # 查询该 task_id 的未处理数据
            docs = self.query_unprocessed_by_batch(task_id)

            if not docs:
                logger.info(f"[Batch: {task_id}] ✅ 所有数据处理完毕")
                break

            logger.info(f"\n{'=' * 80}")
            logger.info(f"[Batch: {task_id}] [迭代 #{iteration}] 获取 {len(docs)} 条待处理文档")
            logger.info(f"{'=' * 80}\n")

            # 逐个处理
            success_count = 0
            failed_count = 0

            for i, doc in enumerate(docs, 1):
                if max_cards is not None and total_cards >= max_cards:
                    break
                # 中断检查：内层文档处理循环
                if cancel_check and cancel_check():
                    logger.warning(f"[Batch: {task_id}] 🛑 接收到主动取消指令，跳过本批次剩余文档！")
                    break

                doc_title_preview = (doc.get("title") or "")[:36]
                logger.info(f"[{i}/{len(docs)}] 处理：{doc_title_preview}...")
                log_trace(
                    task_id, SYSTEM_CARD,
                    f"正在处理第 {i}/{len(docs)} 条素材：{doc_title_preview}",
                )

                # 处理单个文档
                result = self.process_single_document(doc, task_name=task_name, topic_id=topic_id,
                                                      direction=direction, card_batch_id=card_batch_id)
                if result.get("limit_reached"):
                    break

                if result["success"]:
                    success_count += 1
                    total_success += 1
                    if result.get("card_id"):
                        total_cards += 1
                else:
                    failed_count += 1
                    total_failed += 1

            logger.info(f"\n[Batch: {task_id}] [迭代 #{iteration}] 完成：成功 {success_count}，失败 {failed_count}\n")

        # 最终统计
        logger.info("\n" + "=" * 80)
        logger.info(f"[Batch: {task_id}] 📊 处理完成/终止统计")
        logger.info("=" * 80)
        logger.info(f"  总迭代次数：{iteration}")
        logger.info(f"  成功：{total_success}")
        logger.info(f"  失败：{total_failed}")
        logger.info(f"  实际出卡：{total_cards}")
        logger.info("=" * 80 + "\n")
        return {"cards_generated": total_cards}

    def run_direction_fallback(self, task_id: str, direction: str, card_batch_id: str, need: int,
                               topic_id: Optional[int] = None, cancel_check=None,
                               max_cards: Optional[int] = None) -> Dict[str, int]:
        """
        兜底出题：素材驱动出卡不足时，按方向定义直接让模型出题，再逐个按标题生成卡片。

        Args:
            task_id: 执行单元 ID（{card_batch_id}__{code}），证据落点按它登记
            direction: 方向名（TOPIC_DIRECTIONS 的 key）
            card_batch_id: 卡片业务批次，黑名单按它查已有标题
            need: 需要补的卡片数

        Returns:
            {"cards_generated": 实际补出的卡片数, "titles_tried": 尝试过的标题数}
        """
        from config import DIRECTION_FALLBACK_MAX_ROUNDS, DIRECTION_FALLBACK_MAX_CARDS
        from services.topic_direction import resolve_topic_direction
        import time as _time

        self.max_cards = max_cards
        resolved = resolve_topic_direction(direction)
        if not resolved:
            logger.warning(f"[兜底出题] 方向「{direction}」未配置，跳过")
            return {"cards_generated": 0, "titles_tried": 0}
        direction, direction_cfg = resolved

        need = min(max(0, int(need)), DIRECTION_FALLBACK_MAX_CARDS)
        if max_cards is not None:
            need = min(need, max_cards)
        if need <= 0 or self.card_limit_reached:
            return {"cards_generated": 0, "titles_tried": 0}

        if not hasattr(self, 'topic_agent'):
            self.topic_agent = TopicSelectionAgent()

        produced = 0
        tried_titles: List[str] = []
        msg = f"[兜底出题] 方向「{direction}」素材驱动出卡不足，开始由模型出题补齐 {need} 张"
        logger.info(msg)

        for round_no in range(1, DIRECTION_FALLBACK_MAX_ROUNDS + 1):
            remain = need - produced
            if remain <= 0 or self.card_limit_reached:
                break
            if cancel_check and cancel_check():
                logger.warning(f"[兜底出题] 🛑 接收到取消指令，停止补卡 task_id={task_id}")
                break

            # 黑名单 = 本批次已落库的卡片标题（所有方向）+ 本次已尝试过的标题
            try:
                existing = [r.get("title", "") for r in (CardRepository.get_cards_by_batch(card_batch_id) or [])]
            except Exception as e:
                logger.warning(f"[兜底出题] 查询批次已有标题失败 batch_id={card_batch_id}: {e}")
                existing = []

            titles = self.topic_agent.plan_titles_by_direction(
                direction, direction_cfg, remain, exclude_titles=existing + tried_titles
            )
            if not titles:
                logger.warning(f"[兜底出题] 第{round_no}轮模型未产出合规标题，结束补卡")
                break

            log_trace(
                task_id, SYSTEM_CARD,
                f"第 {round_no} 轮补充选题完成，共规划 {len(titles)} 个选题",
            )

            for idx, title in enumerate(titles, 1):
                if cancel_check and cancel_check():
                    break
                tried_titles.append(title)
                stats_start = _time.time()
                stats_start_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                mock_doc = {
                    "_id": f"fallback_{task_id}_{round_no}_{idx}",
                    "task_id": task_id,
                    "title": title,
                    "text": "",
                    "topic_id": topic_id,
                }
                try:
                    result = self.generate_cards(
                        mock_doc, task_name=title, topic_id=topic_id, use_raw_title=True,
                        direction=direction, card_batch_id=card_batch_id,
                    ) or {}
                except Exception as e:
                    logger.error(f"[兜底出题] 标题【{title}】生成异常: {e}")
                    result = {"success": False, "error": str(e)}

                if result.get("limit_reached"):
                    break
                ok = bool(result.get("success") and result.get("card_id"))
                if ok:
                    produced += 1
                self._record_stats(
                    card_id=result.get("card_id", 0) or 0,
                    task_id=task_id,
                    title=result.get("title", title),
                    start_time=stats_start_time,
                    end_time=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    duration=_time.time() - stats_start,
                    generation_success=ok or result.get("audit_passed") is not None,
                    audit_passed=result.get("audit_passed"),
                    score=result.get("score"),
                    retry_count=0,
                    fail_reason=None if ok else (result.get("error") or result.get("title") or "未出卡"),
                    fail_stage=None if ok else "fallback",
                )
                logger.info(f"[兜底出题] [{idx}/{len(titles)}] 【{title}】{'✅ 出卡' if ok else '❌ 未出卡'}"
                            f"（累计 {produced}/{need}）")
                if produced >= need:
                    break

        msg = f"[兜底出题] 方向「{direction}」补卡结束：补出 {produced}/{need} 张，尝试标题 {len(tried_titles)} 个"
        logger.info(msg)
        log_trace(task_id, SYSTEM_CARD, f"方向「{direction}」补充选题结束，共补出 {produced}/{need} 张卡片")
        return {"cards_generated": produced, "titles_tried": len(tried_titles)}

    def query_unprocessed(self, limit: int = None) -> List[Dict]:
        """查询未处理的文档"""
        query_limit = limit if limit is not None else self.batch_size
        try:
            # =================  修复点 2：使用 with 语句显式管理 Cursor 生命周期，防止 Session 挂起 =================
            with self.collection.find({
                "process_status": 0,
                "$or": [
                    {"task_id": {"$exists": False}},
                    {"task_id": None},
                    {"task_id": ""}
                ],
                "$and": [
                    {
                        "$or": [
                            {"retry_count": {"$exists": False}},
                            {"retry_count": {"$lt": self.max_retries}}
                        ]
                    }
                ]
            }).limit(query_limit) as cursor:
                return list(cursor)

        except Exception as e:
            logger.error(f"[MongoDB Agent] 查询失败: {e}")
            return []

    def query_unprocessed_by_batch(self, task_id: str) -> List[Dict]:
        """查询指定 task_id 的未处理文档"""
        try:
            # ================= 🌟 修复点 2：显式关闭 Cursor =================
            with self.collection.find({
                "task_id": task_id,
                "process_status": 0,
                "$or": [
                    {"retry_count": {"$exists": False}},
                    {"retry_count": {"$lt": self.max_retries}}
                ]
            }).limit(self.batch_size) as cursor:
                return list(cursor)

        except Exception as e:
            logger.error(f"[MongoDB Agent] 查询失败 (task_id={task_id}): {e}")
            return []

    def process_single_document(self, doc: Dict, task_name: str = "", topic_id: Optional[int] = None,
                                direction: Optional[str] = None,
                                card_batch_id: Optional[str] = None) -> Dict[str, Any]:
        """
        处理单个文档（带乐观锁 + 统计埋点）

        Args:
            doc: MongoDB 文档

        Returns:
            {"success": bool, "card_id": int, "error": str}
        """
        import time as _time
        doc_id = doc["_id"]

        # 🌟 统计埋点：记录开始时间
        stats_start = _time.time()
        stats_start_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        stats_task_id = doc.get("task_id")
        stats_title = doc.get("title", "")

        try:
            # 🌟 乐观锁：原子更新，标记为"处理中"
            result = self.collection.update_one(
                {
                    "_id": doc_id,
                    "process_status": 0  # 条件：必须是未处理状态
                },
                {
                    "$set": {
                        "process_status": 2,  # 标记为"处理中"
                        "processing_started": datetime.now()
                    }
                }
            )

            # 检查是否成功标记（如果已被其他进程标记，matched_count = 0）
            if result.matched_count == 0:
                logger.warning(f"    ⚠️ 文档已被其他进程处理，跳过")
                return {"success": False, "error": "已被其他进程处理"}

            # 生成卡片
            card_result = self.generate_cards(doc, task_name=task_name, topic_id=topic_id,
                                              direction=direction, card_batch_id=card_batch_id)
            if card_result.get("limit_reached"):
                self.collection.update_one(
                    {"_id": doc_id}, {"$set": {"process_status": 0}, "$unset": {"processing_started": ""}}
                )
                return card_result

            # 🌟 统计埋点：计算耗时
            stats_end = _time.time()
            stats_duration = stats_end - stats_start
            stats_end_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            if card_result["success"]:
                # ✅ 成功：标记为已处理
                self.collection.update_one(
                    {"_id": doc_id},
                    {
                        "$set": {
                            "process_status": 1,
                            "last_attempt": datetime.now()
                        }
                    }
                )
                logger.info(f"    ✅ 成功 (卡片ID: {card_result['card_id']})")

                # 🌟 记录统计（成功）
                self._record_stats(
                    card_id=card_result.get("card_id", 0),
                    task_id=stats_task_id,
                    title=card_result.get("title", stats_title),
                    start_time=stats_start_time,
                    end_time=stats_end_time,
                    duration=stats_duration,
                    generation_success=True,
                    audit_passed=card_result.get("audit_passed", True),
                    score=card_result.get("score"),
                    retry_count=doc.get("retry_count", 0)
                )

                return {"success": True, "card_id": card_result["card_id"]}

            else:
                retryable = card_result.get("generation_retryable", True)
                retry_count = doc.get("retry_count", 0) + 1
                self.collection.update_one(
                    {"_id": doc_id},
                    {
                        "$set": {
                            "process_status": 0 if retryable else 1,
                            "last_attempt": datetime.now(),
                            "error_message": card_result.get("error", "未知错误")
                        },
                        "$inc": {"retry_count": 1}
                    }
                )
                retry_status = f"{retry_count}/{self.max_retries}" if retryable else "已停止重试"
                logger.warning("    ❌ 失败 (%s): %s", retry_status, card_result.get("error"))

                # 🌟 记录统计（失败）
                self._record_stats(
                    card_id=0,
                    task_id=stats_task_id,
                    title=stats_title,
                    start_time=stats_start_time,
                    end_time=stats_end_time,
                    duration=stats_duration,
                    generation_success=card_result.get("audit_passed") is not None,  # 生成了但质检失败
                    audit_passed=card_result.get("audit_passed", False),
                    score=card_result.get("score"),
                    retry_count=retry_count,
                    fail_reason=card_result.get("error", "未知错误"),
                    fail_stage="audit" if card_result.get("audit_passed") is not None else "generation"
                )

                return {"success": False, "error": card_result.get("error")}

        except Exception as e:
            # 🌟 统计埋点：计算耗时
            stats_end = _time.time()
            stats_duration = stats_end - stats_start
            stats_end_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            # 异常：恢复为未处理，增加重试次数
            retry_count = doc.get("retry_count", 0) + 1
            self.collection.update_one(
                {"_id": doc_id},
                {
                    "$set": {
                        "process_status": 0,  # 恢复为未处理
                        "last_attempt": datetime.now(),
                        "error_message": str(e)
                    },
                    "$inc": {"retry_count": 1}
                }
            )
            logger.error(f"    ❌ 异常 ({retry_count}/{self.max_retries}): {e}")

            # 🌟 记录统计（异常）
            self._record_stats(
                card_id=0,
                task_id=stats_task_id,
                title=stats_title,
                start_time=stats_start_time,
                end_time=stats_end_time,
                duration=stats_duration,
                generation_success=False,
                audit_passed=None,
                score=None,
                retry_count=retry_count,
                fail_reason=str(e),
                fail_stage="exception"
            )

            return {"success": False, "error": str(e)}

    def _record_stats(self, card_id, task_id, title, start_time, end_time,
                      duration, generation_success, audit_passed, score,
                      retry_count, fail_reason=None, fail_stage=None):
        """记录统计到 JSONL 文件"""
        try:
            # ================= 🌟 修复点 1：复用初始化时创建的 Logger 实例 =================
            self.stats_logger.record(
                card_id=card_id,
                task_id=task_id,
                title=title,
                start_time=start_time,
                end_time=end_time,
                duration_seconds=duration,
                generation_success=generation_success,
                audit_passed=audit_passed,
                score=score,
                retry_count=retry_count,
                fail_reason=fail_reason,
                fail_stage=fail_stage
            )
        except Exception as e:
            logger.error(f"[统计埋点] 记录失败: {e}")

    def generate_cards(self, doc: Dict, task_name: str = "", topic_id: Optional[int] = None,
                       use_raw_title: bool = False, direction: Optional[str] = None,
                       card_batch_id: Optional[str] = None) -> Dict[str, Any]:
        """
        使用 LangGraph Agent 生成卡片

        :param direction: 定向选题方向名，传了就按方向定义出题（素材驱动）
        :param card_batch_id: 卡片入库的业务批次；方向任务下是对外 task_id，为空沿用 task_id
        """
        reserved_title = None   # 标题去重占位，finally 中释放
        final_card_id = 0
        slot_reserved = False
        release_slot = True
        try:
            # 单例模式：只在第一次调用时初始化工作流图
            if not hasattr(self, 'workflow'):
                self.workflow = self.build_single_card_workflow()
                logger.info("[MongoDB Agent] 🧠 单卡片 LangGraph 工作流已初始化完成")

            # ================= 🌟 核心修改点：实例化选题Agent并直接调用 🌟 =================
            # 2. 单例初始化 TopicSelectionAgent（复用现有的方法）
            if not hasattr(self, 'topic_agent'):

                # 实例化选题 Agent
                self.topic_agent = TopicSelectionAgent()
                logger.info("[MongoDB Agent] 🧠 选题 Agent 实例已挂载，准备复用 generate_titles 方法")

            task_id = doc.get("task_id")
            task_id = task_id or f"mongodb_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

            if self.max_cards is not None:
                # 原子预占额度，素材与兜底共用；重启后保留已用额度。
                reservation = self.db['craw_search_task'].update_one(
                    {"_id": task_id, "$expr": {"$lt": [
                        {"$ifNull": ["$card_slots_used", 0]}, self.max_cards
                    ]}},
                    {"$inc": {"card_slots_used": 1}},
                )
                if not reservation.matched_count:
                    if not self.db['craw_search_task'].find_one({"_id": task_id}, {"_id": 1}):
                        raise RuntimeError(f"无法预占出卡额度，任务不存在: {task_id}")
                    self.card_limit_reached = True
                    logger.info(f"[Batch: {task_id}] 已达到出卡额度上限 {self.max_cards}，结束生成")
                    return {"success": False, "card_id": 0, "limit_reached": True}
                slot_reserved = True

            pdf_title = doc.get("title", "")
            chunk_text = doc.get("text", "")
            # ================= 🌟 核心修改点：针对特定批次跳过智能选题 🌟 =================
            # 重新生成（带 card_id）同样必须沿用原标题，不能再走大模型选题
            # use_raw_title：调用方（如 /api/process-batch 直接指定选题）已给定最终标题，原样使用
            if use_raw_title or task_id in SKIP_TITLE_GENERATION_BATCH_IDS or get_regenerate_card_id(task_id):
                logger.info(f"⏩ 检测到 task_id 为 [{task_id}] 命中豁免配置/重新生成/指定标题场景，跳过标题提炼，直接使用原标题")
                generated_title = pdf_title
            else:
                # 单例初始化 TopicSelectionAgent（仅在需要提取标题时才按需加载）
                if not hasattr(self, 'topic_agent'):

                    # 实例化选题 Agent
                    self.topic_agent = TopicSelectionAgent()
                    logger.info("[MongoDB Agent] 🧠 选题 Agent 实例已挂载，准备复用 generate_titles 方法")

                logger.info("🧠 正在直接调用 generate_titles 方法提取标题...")
                log_trace(task_id, SYSTEM_CARD, "正在从文献素材提炼卡片选题...")

                # 将当前文本块组装成符合 generate_titles 口味的 materials_str
                # 截取适量字符防止超长报错，如果 chunk_text 为空则直接赋空字符串
                if chunk_text:
                    materials_str = f"【单本文献来源】：《{pdf_title}》\n【文献片段素材】\n{chunk_text[:1500]}"
                else:
                    materials_str = ""

                # 直接调用你的方法！它会返回一个 List[str]
                generated_titles = self.topic_agent.generate_titles(materials_str, task_id, task_name,
                                                                    direction=direction)
                # 从返回的列表中取第一个高质量标题
                if generated_titles and len(generated_titles) > 0:
                    generated_title = generated_titles[0]
                    # 基础清洗防错
                    generated_title = generated_title.replace('"', '').replace("'", "").replace("```", "").strip()
                else:
                    # 去掉未能返回有效标题，降级使用原表标题

                    # ================= 🌟 核心修改点：触发熔断跳过机制 🌟 =================
                    logger.warning(f"⚠️ generate_titles 判定素材无关返回 []，触发熔断！直接标记为处理完成并跳过。")
                    log_trace(task_id, SYSTEM_CARD, "当前素材与目标主题相关性不足，已跳过")
                    return {
                        "success": True,  # 返回 True 让外层将 MongoDB 的 process_status 设为 1
                        "card_id": 0,  # 由于直接跳过，没有实际的 MySQL card_id
                        "score": 0,
                        "audit_passed": True,
                        "title": "【无关素材跳过】"  # 方便统计埋点里查看
                    }
                    # =====================================================================


                # 兜底：如果提取出来的特别离谱（比如超长），也降级
                if len(generated_title) > 50:
                    generated_title = pdf_title

            logger.info(f"📝 最终确定发往流程的卡片标题: 【{generated_title}】")
            generated_title = re.sub(r'[\\/:*?"<>|]', '_', generated_title)
            # =================================================================================

            # ================= 标题去重（文本比对，不走向量库） =================
            # 豁免批次、重新生成场景沿用原标题，不做去重
            if not TITLE_DEDUP_ENABLED:
                dedup_skip_reason = "TITLE_DEDUP_ENABLED=false"
            elif task_id in SKIP_TITLE_GENERATION_BATCH_IDS:
                dedup_skip_reason = f"task_id={task_id} 属于豁免批次"
            elif get_regenerate_card_id(task_id):
                dedup_skip_reason = f"重新生成场景 card_id={get_regenerate_card_id(task_id)}"
            else:
                dedup_skip_reason = ""

            if dedup_skip_reason:
                logger.info(f"[标题去重] ⏩ 不做去重（{dedup_skip_reason}）：【{generated_title}】")
            else:
                logger.info(f"[标题去重] 开始检查：【{generated_title}】")
                dup = _TITLE_DEDUP.try_reserve(generated_title)
                if dup:
                    exist_title, sim, exist_card_id = dup
                    where = "正在生成的卡片" if exist_card_id == 0 else f"已有卡片(card_id={exist_card_id})"
                    msg = f"标题【{generated_title}】与{where}【{exist_title}】相似度 {sim:.2f}，跳过生成"
                    logger.info(f"[标题去重] {msg}")
                    log_trace(
                        task_id, SYSTEM_CARD,
                        f"选题「{generated_title}」与已有内容重复（相似度 {sim:.0%}），已跳过",
                    )
                    return {
                        "success": True,  # 与「无关素材跳过」一致：素材标记为已处理，不再重试
                        "card_id": 0,
                        "score": 0,
                        "audit_passed": True,
                        "title": f"【标题重复跳过】{generated_title}",
                    }
                reserved_title = generated_title
                log_trace(task_id, SYSTEM_CARD, f"确定选题「{generated_title}」，准备生成卡片")
            # ====================================================================

            specified_topic_id = 0
            for candidate_topic_id in (topic_id, doc.get("topic_id")):
                try:
                    parsed_topic_id = int(candidate_topic_id or 0)
                except (TypeError, ValueError, OverflowError):
                    continue
                if parsed_topic_id > 0:
                    specified_topic_id = parsed_topic_id
                    break

            title_vector = []
            if not specified_topic_id:
                logger.info(f"🧠 正在计算标题向量: {generated_title[:30]}...")
                title_vector = vector_4b(generated_title)
                if not title_vector:
                    logger.warning("⚠️ 标题向量计算失败，将使用空向量向下流转")
                    title_vector = []

            # 1. 构造发给 Agent 的初始上下文（State）
            initial_state = {
                "task_id": task_id,
                "card_batch_id": card_batch_id or task_id,
                "direction": direction or "",
                # "current_title": doc.get("title", ""),
                "current_title": generated_title,
                "current_title_vector": title_vector,
                "specified_topic_id": specified_topic_id,
                "matched_topic_id": 0,
                "execution_path": [],
                "errors": [],
                "materials": doc.get("text", ""),
                "mongo_batch_id": task_id,
                "card_id": 0
            }

            logger.info(f"🚀 将任务交接给 LangGraph Agent，开始自主流转...")

            # 🌟 2. 核心魔法：启动 Agent，抛给图去自主运行！
            # 它会自动在 generation -> qa -> router(大模型决策) -> retry/memory 之间循环流转
            # 工作流异常退出时保留额度，防止已落库但未返回的卡片造成超量。
            release_slot = False
            final_state = self.workflow.invoke(initial_state)

            # 3. 提取最终流转结束后的结果
            quality_scores = final_state.get("quality_scores", {})
            passed = quality_scores.get("passed", False)
            score = quality_scores.get("score", 0)
            card_id = final_state.get("card_id", 0)
            # 只有质检通过的卡片才记入标题去重缓存；质检未通过的已被置为 status=0，不应拦截后续同题
            final_card_id = card_id if passed else 0
            release_slot = not bool(final_card_id)

            # 判断图流转的结果
            if passed:
                return {
                    "success": True,
                    "card_id": card_id,
                    "score": score,             # 🌟 质检分数
                    "audit_passed": True,       # 🌟 质检通过
                    "title": generated_title    # 🌟 最终标题
                }
            else:
                incomplete_card_id = final_state.get("incomplete_card_id", 0)
                if incomplete_card_id:
                    reason = final_state.get("errors") or "内容不达标"
                    error_msg = f"{reason}，已存为残缺卡（card_id={incomplete_card_id}），未进入质检"
                elif not final_state.get("quality_scores"):
                    error_msg = f"卡片生成失败，未进入质检：{final_state.get('errors') or '未知原因'}"
                else:
                    error_msg = f"质检未通过（分数：{score}）"
                return {
                    "success": False,
                    "error": error_msg,
                    "score": score,             # 🌟 质检分数
                    "audit_passed": False if quality_scores else None,
                    "generation_retryable": final_state.get("generation_retryable", True),
                    "title": generated_title    # 🌟 最终标题
                }

        except Exception as e:
            logger.error(f"[MongoDB Agent] Agent执行异常: {e}")
            import traceback
            traceback.print_exc()
            return {
                "success": False,
                "error": str(e)
            }
        finally:
            # 释放「生成中」占位；生成出了卡片则立即记入去重缓存
            # （卡片之后若被质检作废，命中时会回表确认 status，不会误拦）
            if reserved_title:
                _TITLE_DEDUP.release(reserved_title, final_card_id)
            if slot_reserved and release_slot:
                self.db['craw_search_task'].update_one(
                    {"_id": task_id, "card_slots_used": {"$gt": 0}},
                    {"$inc": {"card_slots_used": -1}},
                )


    def print_statistics(self):
        """打印统计信息"""
        # try:
        total = self.collection.count_documents({})
        processed = self.collection.count_documents({"process_status": 1})
        unprocessed = self.collection.count_documents({"process_status": 0})
        failed = self.collection.count_documents({
            "retry_count": {"$gte": self.max_retries}
        })

        print(unprocessed)

        progress = (processed / total * 100) if total > 0 else 0

        logger.info("\n" + "=" * 80)
        logger.info("📊 处理进度统计")
        logger.info("=" * 80)
        logger.info(f"  总文档数：{total}")
        logger.info(f"  已处理：{processed} ({progress:.2f}%)")
        logger.info(f"  未处理：{unprocessed}")
        logger.info(f"  失败（达最大重试）：{failed}")
        logger.info("=" * 80 + "\n")


    def reset_all_status(self):
        """重置所有文档状态（危险操作）"""
        try:
            result = self.collection.update_many(
                {},
                {
                    "$set": {
                        "process_status": 0,
                        "retry_count": 0,
                        "last_attempt": None,
                        "error_message": None
                    }
                }
            )
            logger.info(f"[MongoDB Agent] 重置完成：{result.modified_count} 条文档")
        except Exception as e:
            logger.error(f"[MongoDB Agent] 重置失败: {e}")

    def cleanup_stale_processing(self, timeout_minutes: int = 30):
        """
        清理僵尸状态（处理中但超时）

        Args:
            timeout_minutes: 超时时间（分钟），超过此时间的"处理中"状态将被重置为"未处理"
        """
        from datetime import timedelta

        try:
            cutoff_time = datetime.now() - timedelta(minutes=timeout_minutes)

            result = self.collection.update_many(
                {
                    "process_status": 2,  # 处理中状态
                    "processing_started": {"$lt": cutoff_time}  # 超时
                },
                {
                    "$set": {
                        "process_status": 0,  # 恢复为未处理
                        "error_message": f"处理超时（超过 {timeout_minutes} 分钟）"
                    },
                    "$inc": {"retry_count": 1}
                }
            )

            if result.modified_count > 0:
                logger.warning(f"[MongoDB Agent] 清理僵尸状态：{result.modified_count} 条文档（超时 {timeout_minutes} 分钟）")
            else:
                logger.info(f"[MongoDB Agent] 无需清理僵尸状态")

        except Exception as e:
            logger.error(f"[MongoDB Agent] 清理僵尸状态失败: {e}")

    def close(self):
        """关闭连接"""
        if self.client:
            self.client.close()
            logger.info("[MongoDB Agent] 连接已关闭")


if __name__ == "__main__":

    # 启动脚本（生成卡片）
    agent = MongoDBScanAgent(mongo_uri=MONGO_URI,database=MONGO_DATABASE,collection=MONGO_COLLECTION,batch_size=BACK_SCAN_BATCH_SIZE)

    try:
        agent.run()
    except KeyboardInterrupt:
        logger.info("\n⚠️  检测到中断信号，正在退出...")
        agent.close()
