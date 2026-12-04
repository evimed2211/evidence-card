# -*- coding: utf-8 -*-
"""
run_api.py —— 核心业务流转调度中心与 API 服务

职责：
  1. 作为项目主启动文件 (运行 uvicorn 服务)。
  2. 提供 HTTP API 兼容外部请求，支持查询、触发和停止任务。
  3. 将 M1, M2, M3, M4 彻底解耦，通过 TaskOrchestrator 统一调度。

启动：python3 run_api.py
"""

# ============================================================
# 启动入口（必须放在文件最前面，在任何重量级 import 之前）
# ============================================================
# 直接 python3 run_api.py 时，本文件是 __main__。这里只做三件事就把控制权交给 uvicorn：
#   1. 把 sys.modules["__main__"] 换成一个空模块：
#      M4 风格转换用 multiprocessing 的 spawn 方式起常驻子进程，spawn 子进程启动时会按 __main__ 的文件路径
#      把主脚本重新执行一遍。不置空的话，子进程会把下面 FastAPI / LangGraph / sklearn / 数据库连接池
#      整套加载一遍（实测约 380MB），而它真正只需要 ecac 里的几个模块；
#   2. uvicorn 按模块名 "run_api:app" 加载应用，下面的业务代码只执行这一次
#      （以前脚本本身执行一遍 + uvicorn 再 import 一遍，主进程里有两份模块级对象）；
#   3. 服务结束后直接退出，不再往下执行。
if __name__ == "__main__":
    import sys as _sys
    import types as _types
    import uvicorn as _uvicorn
    from config import API_HOST as _HOST, API_PORT as _PORT
    from services.instance_lock import acquire_instance_lock as _acquire_lock

    # 单实例保护：旧进程还在 / 端口被占用时直接退出，不执行启动恢复、不起 worker，避免干扰正在跑的进程
    _ok, _msg = _acquire_lock(int(_PORT), _HOST)
    if not _ok:
        print(f"[run_api] {_msg}", file=_sys.stderr, flush=True)
        raise SystemExit(1)

    _sys.modules["__main__"] = _types.ModuleType("__main__")
    _uvicorn.run(app="run_api:app", host=_HOST, port=int(_PORT), workers=1)
    raise SystemExit(0)

import asyncio
import datetime
import sys
import queue
import random
import string
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Optional, Dict, Any, List, Union, Tuple
import uvicorn
from fastapi import FastAPI, HTTPException, Request, Depends, Query
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.encoders import jsonable_encoder

from fastapi.responses import FileResponse
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from urllib.parse import quote

import services.mongodb as mongodb_service
from config import API_HOST, API_PORT, M3_WORKERS, M1_WORKERS, MONGO_URI, MONGO_DATABASE, MONGO_COLLECTION, \
    BACK_SCAN_BATCH_SIZE, PUBLIC_BASE_URL, CORS_ALLOW_ORIGINS, M3_MAX_RETRIES, \
    TASK_CANCEL_GRACE_SECONDS, KEYWORD_FIXED_TASK_IDS
from crawler_scheduler import run_search_task
from generate_scheduler import MongoDBScanAgent
from loggers import logger
from material import generate_material_async
from mining.job_oneshot_task import process_oneshot_task_by_id
from services.mongodb import trace_collection, craw_search_task_collection, material_test_data_collection
from services.trace_logger import (
    global_trace_logger,
    log_trace,
    SYSTEM_CLUE,
    SYSTEM_MATERIAL,
    SYSTEM_CARD,
)
from services.evidence_card_prompts import (
    set_evidence_focus,
    clear_evidence_focus,
    set_regenerate_card_id,
    clear_regenerate_card_id,
    set_direction_focus,
    clear_direction_focus,
)
from services.topic_direction import (
    resolve_topic_direction,
    build_direction_run_id,
    list_direction_names,
    get_search_terms,
    get_target_cards,
)
from services.database import get_db_connection
from services.dao import CardRepository, EvidenceCardDAO
from services.process_guard import install_crash_diagnostics, memory_guard, log_exit_event
from services.task_recovery import recover_on_startup, clear_task_inflight
from services.auth import get_current_user_id
from agents.generation_agent import build_markdown_name
import pymysql
import os
import re
import logging
from style_conversion_scheduler import StyleConversionScheduler
from ecac.style_conversion_settings import (
    get_style_conversion_settings,
    is_style_conversion_enabled,
)
# ============================================================
# 第一部分：全局配置与任务队列
# ============================================================
# 退出诊断：记录启动/收到的信号/C 层崩溃栈，终端断开（SIGHUP）不再带走进程
install_crash_diagnostics()

m3_task_queue = queue.Queue()  # M1/M2 完成后把上下文交给 M3 线程池
task_status = {}
task_status_lock = threading.Lock()

# 正在重新生成的证据占位表：{evidence_info.id: {task_id, internal_task_id, card_id, start_time}}
# 用于拦截同一条证据的重复点击；进入 _run_regenerate_card 的 finally 时释放
regenerating_info_ids: Dict[int, Dict[str, Any]] = {}
regenerating_lock = threading.Lock()

# 全局线程停止信号
m1_stop_event = threading.Event()


def _is_task_cancelled(task_id: Optional[str], *, check_db: bool = True) -> bool:
    """
    统一判断任务是否已收到取消指令：
      1. 优先检查进程内存 task_status（O(1)）；
      2. 内存未命中且 check_db=True 时，按主键回查 MongoDB craw_search_task 的
         cancel_requested / status=="cancelled"（兜住 M1 尚未入内存、进程重启续跑、多入口等场景）。
    """
    if not task_id:
        return False
    with task_status_lock:
        if (task_status.get(task_id) or {}).get("cancel_requested", False):
            return True
    if not check_db:
        return False
    try:
        doc = craw_search_task_collection.find_one(
            {"_id": task_id},
            {"status": 1, "cancel_requested": 1},
        )
        if doc and (doc.get("cancel_requested") or doc.get("status") == "cancelled"):
            with task_status_lock:
                entry = task_status.get(task_id)
                if entry is not None:
                    entry["cancel_requested"] = True
                else:
                    task_status[task_id] = {
                        "status": "cancelled",
                        "task_id": task_id,
                        "task_name": task_id,
                        "cancel_requested": True,
                    }
            return True
    except Exception as e:
        logger.warning(f"[CancelCheck] 回查 MongoDB 取消状态失败 task_id={task_id}: {e}")
    return False

# ------------------------------------------------------------
# 每线程常驻 event loop
# ------------------------------------------------------------
_thread_local = threading.local()


# --- 卡片列表接口返回模型 ---
class CardListItem(BaseModel):
    id: int
    title: str
    score: int
    create_time: str


class CardListResponse(BaseModel):
    code: int
    msg: str
    data: List[CardListItem]


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUTS_DIR = os.path.join(BASE_DIR, "outputs")


def _get_thread_loop() -> asyncio.AbstractEventLoop:
    """获取（或惰性创建）当前线程专属的常驻 event loop。"""
    loop = getattr(_thread_local, "loop", None)
    if loop is None or loop.is_closed():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        _thread_local.loop = loop
    return loop


def run_async_in_thread_loop(coro):
    """在当前线程的常驻 loop 上运行协程（替代 asyncio.run，避免 loop 反复开关）。"""
    return _get_thread_loop().run_until_complete(coro)


class ProcessBatchRequest(BaseModel):
    task_id: Optional[str] = Field(
        default=None,
        description="批次ID：走原有全链路（不传 card_id）时必填；重新生成场景（传了 card_id）可不传，系统自动生成",
    )
    task_name: Optional[str] = None
    evidence_focus: Optional[str] = Field(
        default=None,
        description="循证落点：本批次卡片必须落到的循证口径，为空则不注入该段规则",
    )
    card_id: Optional[Union[int, str]] = Field(
        default=None,
        description="重新生成的证据ID（evidence_info.id，不是 evidence_card.id）："
                    "传入后按关系表反查出真正的卡片再原地重新生成，并注入循证落点；"
                    "为空则走正常新建流程。字符串和数字都接受，如 155411 或 \"155411\"",
    )


class StopTaskRequest(BaseModel):
    task_id: str


class SubmitTaskRequest(BaseModel):
    keyword: Optional[str] = Field(
        default=None,
        description="搜索关键词。传 direction 时可不传，默认取方向名",
    )
    task_id: Optional[str] = Field(
        default=None,
        description="任务id，不传则由系统生成；传 direction 时必填，表示卡片批次",
    )
    topic_id: Optional[int] = Field(
        default=None,
        description="指定的证据专区ID，不传则自动向量匹配",
    )
    direction: Optional[str] = Field(
        default=None,
        description="定向选题方向（config.TOPIC_DIRECTIONS 的名称或别名），如「一度失衡」。"
                    "传了就按方向配置多检索词采集、按方向定义出题并注入证据落点，出卡不足时由模型出题补齐",
    )
    target_cards: Optional[int] = Field(
        default=None,
        ge=0,
        description="本次至少出多少张卡，不传取方向配置的 target_cards；0 表示不兜底",
    )
    max_cards: Optional[int] = Field(
        default=None,
        ge=1,
        strict=True,
        description="本次提交最多生成多少张成功卡片；可单独设置，方向默认目标按此上限收敛；不传则不限",
    )
    direction_config: Optional[Dict[str, Any]] = Field(
        default=None,
        description="临时选题方向（和 direction 二选一）：{\"name\": 方向名, \"config\": {字段同 config.TOPIC_DIRECTIONS 的一项}}，"
                    "或直接 {方向名: {...}}。校验通过后存进 MongoDB custom_topic_directions，之后和预设方向一样使用。"
                    "传它时 task_id（卡片批次）必填",
    )
    replace_direction: Optional[bool] = Field(
        default=False,
        description="已有同名、内容不同的临时方向时，是否用这次的配置替换（正被任务使用的不能替换）",
    )
    evidence_focus: Optional[str] = Field(
        default=None,
        description="可选循证落点：注入本批次卡片生成 Prompt，为空则不注入",
    )
    search_terms: Optional[List[str]] = Field(
        default=None,
        description="可选多检索词列表（仅非 direction 任务生效，最多 15 个）：M1 博查与 M2 文献库均按此多词检索并合并去重",
    )


def _normalize_submit_search_terms(raw_terms: Optional[List[str]], max_terms: int = 15, max_len: int = 60) -> List[str]:
    """规范化 /api/search/submit 可选传入的 search_terms：去空、截断、保序去重。"""
    if not raw_terms:
        return []
    out: List[str] = []
    seen = set()
    for item in raw_terms:
        term = normalize_keyword(item) if isinstance(item, str) else ""
        if not term:
            continue
        term = term[:max_len].strip()
        if not term or term in seen:
            continue
        seen.add(term)
        out.append(term)
        if len(out) >= max_terms:
            break
    return out


# ============================================================
# 第二部分：互相独立的工作模块 (解耦的 M1, M2, M3, M4)
# ============================================================
class ModuleM1:
    def process_next(self) -> dict | None:
        crawler_result = run_search_task()
        if crawler_result is None:
            return None

        logger.info("[M1] 已领取到搜索任务，开始采集与挖掘")
        task_id = crawler_result.get("task_id")
        task_doc = craw_search_task_collection.find_one({"_id": task_id}) if task_id else None
        keyword = crawler_result.get("keyword", "")
        topic_id = crawler_result.get("topic_id")
        if not topic_id and task_doc:
            topic_id = task_doc.get("topic_id")

        # 采集阶段如果已经收到 /api/stop-task，立刻中止，不再进入线索挖掘
        if _is_task_cancelled(task_id, check_db=True):
            logger.warning(f"[M1] 任务在采集阶段已取消，跳过线索挖掘 task_id={task_id}")
            return {
                "m1_status": "cancelled",
                "task_id": task_id,
                "task_name": keyword or task_id,
                "keyword": keyword,
                "topic_id": topic_id,
            }

        # 定向选题方向任务：采集/挖掘失败不中断链路，继续走 M2（方向检索词直检文献库）
        # 和 M3（出卡不足时模型兜底出题），否则「搜不到」就一张卡都出不来
        is_direction_task = bool(task_doc and task_doc.get("direction"))
        m1_status = "success"

        if not crawler_result.get("success"):
            if not is_direction_task:
                raise RuntimeError(crawler_result.get("error", "搜索采集任务执行失败"))
            m1_status = "degraded"
            logger.warning(f"[M1] 方向任务采集失败，降级继续 task_id={task_id}: {crawler_result.get('error')}")
            log_trace(
                task_id, SYSTEM_CLUE,
                "全网资讯采集未命中，将直接检索医学文献库继续生成",
            )

        if m1_status == "success":
            mining_result = process_oneshot_task_by_id(task_id)
            if _is_task_cancelled(task_id, check_db=True):
                logger.warning(f"[M1] 任务在挖掘阶段已取消 task_id={task_id}")
                m1_status = "cancelled"
            elif not mining_result.get("success"):
                if not is_direction_task:
                    raise RuntimeError(mining_result.get("error", "线索挖掘任务执行失败"))
                m1_status = "degraded"
                logger.warning(f"[M1] 方向任务挖掘失败，降级继续 task_id={task_id}: {mining_result.get('error')}")
                log_trace(
                    task_id, SYSTEM_CLUE,
                    "线索挖掘未产出有效结果，将直接检索医学文献库继续生成",
                )

        return {
            "m1_status": m1_status,
            "task_id": task_id,
            "task_name": keyword or task_id,
            "keyword": keyword,
            "topic_id": topic_id,
        }



class ModuleM2:
    def process(self, task_id: str, task_keyword: str = '', extra_keywords: Optional[List[str]] = None) -> dict:
        logger.info(f"[M2] 开始执行 {task_id=}, {task_keyword=}, {extra_keywords=}")
        result = run_async_in_thread_loop(
            generate_material_async(task_id=task_id, task_keyword=task_keyword,
                                    extra_keywords=extra_keywords)
        )
        logger.info(f"[M2] 执行结束 {result=}")

        # 🌟 修复：防止 keywords 是列表破坏结构
        m2_keywords = result.get('keywords', task_keyword)
        if isinstance(m2_keywords, list):
            # 如果是列表，取第一个元素，否则回退到 task_keyword
            m2_keywords = m2_keywords[0] if m2_keywords else task_keyword

        return {
            "batch_id": result.get('batch_id', task_id),
            "task_id": result.get('task_id', task_id),
            "task_name": m2_keywords,
        }

class ModuleM3:
    def process(self, task_id: str, task_name: str, cancel_check, topic_id: Optional[int] = None,
                direction: Optional[str] = None, card_batch_id: Optional[str] = None,
                target_cards: int = 0, max_cards: Optional[int] = None) -> dict:
        logger.info(f"[M3] 开始执行核心扫描任务，task_id: {task_id}, direction: {direction or '-'}")
        agent = MongoDBScanAgent(
            mongo_uri=MONGO_URI,
            database=MONGO_DATABASE,
            collection=MONGO_COLLECTION,
            batch_size=BACK_SCAN_BATCH_SIZE
        )
        stats = agent.run_batch(task_id, task_name=task_name, cancel_check=cancel_check, topic_id=topic_id,
                                direction=direction, card_batch_id=card_batch_id, max_cards=max_cards) or {}
        material_cards = int(stats.get("cards_generated", 0))
        result = {"m3_status": "completed", "material_cards": material_cards, "fallback_cards": 0}

        # 定向选题方向任务：素材驱动出卡不足 target_cards，由模型按方向定义出题补齐差额
        target_cards = get_target_cards({}, target_cards, max_cards)
        if (direction and target_cards > material_cards and not agent.card_limit_reached
                and not (cancel_check and cancel_check())):
            need = target_cards - material_cards
            msg = (f"[M3] 素材驱动出卡 {material_cards}/{target_cards} 张，"
                   f"触发兜底出题补齐 {need} 张（方向：{direction}）")
            logger.info(msg)
            log_trace(
                task_id, SYSTEM_CARD,
                f"当前已生成 {material_cards}/{target_cards} 张卡片，开始围绕「{direction}」补充选题（还需 {need} 张）",
            )
            try:
                fb = agent.run_direction_fallback(
                    task_id=task_id, direction=direction,
                    card_batch_id=card_batch_id or task_id, need=need,
                    topic_id=topic_id, cancel_check=cancel_check, max_cards=max_cards,
                )
                result["fallback_cards"] = int(fb.get("cards_generated", 0))
            except Exception as e:
                # 兜底失败不影响素材驱动已出的卡，任务仍按完成收尾
                logger.error(f"[M3] 兜底出题异常 task_id={task_id}: {e}", exc_info=True)
                log_trace(task_id, SYSTEM_CARD, "补充选题过程出现异常，已保留此前生成的卡片")
        elif direction:
            logger.info(f"[M3] 素材驱动出卡 {material_cards}/{target_cards} 张，无需兜底（方向：{direction}）")
        return result


class ModuleM4:
    def __init__(
        self,
        *,
        scheduler: StyleConversionScheduler | None = None,
    ) -> None:
        self._scheduler = scheduler

    def bindScheduler(
        self,
        scheduler: StyleConversionScheduler,
    ) -> None:
        if type(scheduler) is not StyleConversionScheduler:
            raise TypeError(
                "scheduler must be StyleConversionScheduler"
            )
        if self._scheduler is not None:
            raise RuntimeError(
                "ModuleM4 scheduler is already bound"
            )
        self._scheduler = scheduler

    def start(self) -> None:
        if self._scheduler is not None:
            self._scheduler.start()

    async def stop(self) -> None:
        if self._scheduler is not None:
            await self._scheduler.stop()


module_m4 = ModuleM4()


def _configureProductionM4() -> None:
    if not is_style_conversion_enabled():
        return

    collection = getattr(
        mongodb_service,
        "evidence_conversion_collection",
        None,
    )
    if collection is None:
        raise RuntimeError(
            "Style conversion collection is unavailable"
        )

    settings = get_style_conversion_settings()
    scheduler = StyleConversionScheduler(
        collection=collection,
        markdown_root=settings.markdown_root,
        convert_result_root=settings.convert_result_root,
        settings=settings,
    )
    module_m4.bindScheduler(scheduler)


try:
    _configureProductionM4()
except Exception as error:
    logger.error(
        "[M4] 生产配置绑定失败，不影响宿主其他模块: %s",
        error,
        exc_info=True,
    )


# ============================================================
# 第三部分：中控调度器 (Orchestrator)
# ============================================================
class TaskOrchestrator:
    def __init__(self):
        self.m1 = ModuleM1()
        self.m2 = ModuleM2()
        self.m3 = ModuleM3()

    def run_m1_m2_stage(self) -> dict | None:
        try:
            workflow_context = self.m1.process_next()
        except Exception as e:
            logger.error(f"[Orchestrator] M1 领取/处理任务失败: %s", e, exc_info=True)
            return None

        if workflow_context is None:
            return None

        task_id = workflow_context["task_id"]

        # 🌟 修复：优先从内存字典 (API提交时存入的) 获取真实的 task_name，
        # 同时必须保留已写入的 cancel_requested，绝不能被覆盖清空
        with task_status_lock:
            prev_entry = task_status.get(task_id) or {}
            real_api_task_name = prev_entry.get("task_name")
            if real_api_task_name and isinstance(real_api_task_name, str) and real_api_task_name != task_id:
                task_name = real_api_task_name
            else:
                task_name = workflow_context.get("task_name", task_id)

            evidence_focus = prev_entry.get("evidence_focus", "")
            regenerate_card_id = prev_entry.get("regenerate_card_id", "")
            prev_cancel = bool(prev_entry.get("cancel_requested", False))

            task_status[task_id] = {
                "status": "processing",
                "task_id": task_id,
                "task_name": task_name,
                "evidence_focus": evidence_focus,
                "regenerate_card_id": regenerate_card_id,
                "cancel_requested": prev_cancel,
                "start_time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }

        # 回查任务文档：内存里没有的 evidence_focus/regenerate_card_id（如进程重启、调度器入口），
        # 以及定向选题方向字段（只存在任务文档里）
        task_doc: Dict[str, Any] = {}
        try:
            task_doc = craw_search_task_collection.find_one(
                {"$or": [{"_id": task_id}, {"task_id": task_id}]}
            ) or {}
        except Exception as e:
            logger.warning(f"[Orchestrator] 读取任务文档失败 task_id={task_id}: {e}")
        if not evidence_focus:
            evidence_focus = (task_doc.get("evidence_focus") or "").strip()
        if not regenerate_card_id:
            regenerate_card_id = str(task_doc.get("regenerate_card_id") or "").strip()

        # 登记到 Prompt 层（为空则等价于清除，底层不注入循证落点）
        set_evidence_focus(task_id, evidence_focus)
        set_regenerate_card_id(task_id, regenerate_card_id)
        workflow_context["evidence_focus"] = evidence_focus
        workflow_context["regenerate_card_id"] = regenerate_card_id

        workflow_context["max_cards"] = task_doc.get("max_cards")

        # ===== 定向选题方向 =====
        # 以当前 config 为准（改了配置重启即生效），配置被删了才用任务文档里的快照兜底
        direction = (task_doc.get("direction") or "").strip()
        search_terms: List[str] = []
        if direction:
            resolved = resolve_topic_direction(direction)
            if resolved:
                direction, direction_cfg = resolved
                direction_focus = direction_cfg.get("evidence_focus", "")
                search_terms = get_search_terms(direction, direction_cfg)
            else:
                logger.warning(f"[Orchestrator] 方向「{direction}」已不在配置中，使用任务文档快照")
                direction_focus = task_doc.get("direction_focus", "")
                search_terms = list((task_doc.get("search_params") or {}).get("search_terms") or [])
            set_direction_focus(task_id, direction, direction_focus)
            workflow_context["direction"] = direction
            workflow_context["card_batch_id"] = task_doc.get("card_batch_id") or task_id
            workflow_context["target_cards"] = get_target_cards(
                {}, task_doc.get("target_cards"), workflow_context["max_cards"]
            )
            workflow_context["search_terms"] = search_terms
            # task_name 统一用方向名：M2 并入检索词、M3 做方向相关性审查
            task_name = direction
            with task_status_lock:
                if task_id in task_status:
                    task_status[task_id]["task_name"] = task_name
                    task_status[task_id]["direction"] = direction
                    task_status[task_id]["card_batch_id"] = workflow_context["card_batch_id"]
        else:
            raw_terms = (task_doc.get("search_params") or {}).get("search_terms") or []
            search_terms = _normalize_submit_search_terms(raw_terms if isinstance(raw_terms, list) else None)
            if search_terms:
                workflow_context["search_terms"] = search_terms

        # 强制写回到上下文，确保它是字符串
        workflow_context["task_name"] = task_name
        logger.info(f"[Orchestrator] M1 完成，开始后续调度 task_id: {task_id}, 锁定 task_name: {task_name}")

        def cancel_check() -> bool:
            return (
                workflow_context.get("m1_status") == "cancelled"
                or _is_task_cancelled(task_id, check_db=True)
            )

        if self._should_cancel(cancel_check, task_id, "M2"):
            return self._finalize(task_id, "cancelled", workflow_context)

        try:
            m2_result = self.m2.process(task_id=task_id, task_keyword=task_name,
                                        extra_keywords=search_terms or None)

            # 🌟 核心修复：坚决不让 M2 返回的 task_name(可能为空或格式不对) 覆盖掉我们真实的 API 标题
            if "task_name" in m2_result:
                del m2_result["task_name"]

            workflow_context.update(m2_result)
        except Exception as e:
            self._handle_failure("M2", e, task_id)
            if not direction:
                return self._finalize(task_id, "failed", workflow_context)
            # 方向任务：M2 失败也继续进 M3，素材不足由兜底出题补齐
            logger.warning(f"[Orchestrator] 方向任务 M2 失败，降级进入 M3 兜底 task_id={task_id}")

        if self._should_cancel(cancel_check, task_id, "M3"):
            return self._finalize(task_id, "cancelled", workflow_context)

        workflow_context["workflow_status"] = "pending_m3"
        return workflow_context

    def run_m3_m4_stage(self, workflow_context: dict) -> dict:
        task_id = workflow_context["task_id"]
        task_name = workflow_context.get("task_name", task_id)
        topic_id = workflow_context.get("topic_id")

        def cancel_check() -> bool:
            # 先判取消再申请内存卡槽：已取消的任务无需排队等卡槽，立刻退出
            if _is_task_cancelled(task_id, check_db=True):
                return True
            # 每开始一张新卡片前都会调用：按内存情况限制同时生成的卡片数（至少放行 1 张，不会卡死），
            # 进行中的卡片不受影响
            memory_guard.acquire_card_slot(f"[M3] 任务 {task_id}")
            return _is_task_cancelled(task_id, check_db=True)

        if self._should_cancel(cancel_check, task_id, "M3"):
            return self._finalize(task_id, "cancelled", workflow_context)
        try:
            workflow_context.update(self.m3.process(
                task_id=task_id,
                task_name=task_name,
                cancel_check=cancel_check,
                topic_id=topic_id,
                direction=workflow_context.get("direction"),
                card_batch_id=workflow_context.get("card_batch_id"),
                target_cards=int(workflow_context.get("target_cards") or 0),
                max_cards=workflow_context.get("max_cards"),
            ))
            if workflow_context.get("direction"):
                # 出卡统计落库，/api/task-status 按执行单元查不到卡片数（卡片 batch_id 是业务批次），这里留一份
                try:
                    craw_search_task_collection.update_one(
                        {"_id": task_id},
                        {"$set": {
                            "material_cards": workflow_context.get("material_cards", 0),
                            "fallback_cards": workflow_context.get("fallback_cards", 0),
                            "cards_updated_time": int(time.time() * 1000),
                        }}
                    )
                except Exception as e:
                    logger.warning(f"[Orchestrator] 写入方向任务出卡统计失败 task_id={task_id}: {e}")
        except Exception as e:
            self._handle_failure("M3", e, task_id)
            return self._finalize(task_id, "failed", workflow_context)

        if _is_task_cancelled(task_id, check_db=True):
            logger.warning(f"[Orchestrator] 任务在 M3 执行中途已取消 task_id: {task_id}")
            return self._finalize(task_id, "cancelled", workflow_context)

        logger.info(f"[Orchestrator] 任务全链路执行成功 task_id: {task_id}")
        return self._finalize(task_id, "completed", workflow_context)

    def _finalize(self, task_id: str, status: str, workflow_context: dict) -> dict:
        # 任务正常收尾，清掉「进行中」标记；进程中途退出时标记会留下，重启后自动续跑
        clear_task_inflight(craw_search_task_collection, task_id)
        if status in ("completed", "failed", "cancelled"):
            clear_evidence_focus(task_id)
            clear_regenerate_card_id(task_id)
            clear_direction_focus(task_id)

        with task_status_lock:
            if task_id in task_status:
                task_status[task_id]["status"] = status
                task_status[task_id]["cancel_requested"] = False
                task_status[task_id]["end_time"] = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        workflow_context["workflow_status"] = status
        try:
            trace_collection.update_one(
                {"_id": task_id},
                {"$set": {
                    "status": status,
                    "updated_at": datetime.datetime.now()
                }}
            )
        except Exception as e:
            logger.error(f"[Orchestrator] 更新 trace_collection 最终状态失败: {e}")

        # worker 真正收尾了，清掉「停止中」标记，这个 task_id 才允许被重新提交。
        # 这是 /api/stop-task 那边置位的 cancel_requested 的唯一正规清除点 ——
        # 没有它，停过一次的任务会被宽限期锁住直到超时。
        try:
            update_doc: Dict[str, Any] = {
                "$unset": {"cancel_requested": "", "cancel_requested_at": ""}
            }
            if status == "cancelled":
                update_doc["$set"] = {"status": "cancelled", "updated_at": datetime.datetime.now()}
            craw_search_task_collection.update_one({"_id": task_id}, update_doc)
        except Exception as e:
            logger.error(f"[Orchestrator] 清除 cancel_requested 失败 task_id={task_id}: {e}")

        return workflow_context

    def _handle_failure(self, step: str, error: Exception, task_id: str) -> bool:
        step_map = {
            "M1": (SYSTEM_CLUE, "线索发现"),
            "M2": (SYSTEM_MATERIAL, "素材构建"),
            "M3": (SYSTEM_CARD, "卡片生成"),
        }
        sys_name, step_label = step_map.get(step, (SYSTEM_CARD, step))
        error_msg = f"[Orchestrator] 任务链路中断！{step} 节点执行失败, 错误: {error}"
        logger.error(error_msg, exc_info=True)
        log_trace(task_id, sys_name, f"{step_label}阶段执行失败：{str(error)[:120]}")
        return False

    def _should_cancel(self, cancel_check, task_id: str, step_name: str) -> bool:
        if cancel_check and cancel_check():
            logger.warning(f"[Orchestrator] 任务已被取消，终止于到达 {step_name} 节点前: {task_id}")
            return True
        return False


def submit_workflow_task(
        task_id: str,
        task_name: Optional[str] = None,
        evidence_focus: Optional[str] = None,
        card_id: Optional[str] = None
) -> Dict[str, Any]:
    if not task_name:
        task_name = f"未知任务_{task_id}"

    # 循证落点：为空则不登记，底层 get_commercial_rule 会自动跳过该段注入
    evidence_focus = (evidence_focus or "").strip()
    set_evidence_focus(task_id, evidence_focus)

    # 重新生成的卡片 ID：传了就登记，底层 Prompt 据此强制注入循证落点
    card_id = set_regenerate_card_id(task_id, card_id)

    update_fields: Dict[str, Any] = {"status": "pending"}
    if evidence_focus:
        # 落库一份，供进程重启/其他入口（如调度器）复用
        update_fields["evidence_focus"] = evidence_focus
    if card_id:
        update_fields["regenerate_card_id"] = card_id

    # 真正驱动执行的是这句：把任务文档置为 pending，M1 轮询线程据此领取。
    # 文档不存在时 update_one 是空操作（没有 upsert），任务永远不会被执行，
    # 所以这里必须显式判断 matched_count，不能继续往下走返回 accepted。
    update_result = craw_search_task_collection.update_one(
        {"$or": [{"_id": task_id}, {"task_id": task_id}]},
        {"$set": update_fields, "$unset": {"cancel_requested": "", "cancel_requested_at": ""}}
    )
    if update_result.matched_count == 0:
        logger.warning(f"[Queue] 任务文档不存在，拒绝提交：task_id={task_id}")
        clear_evidence_focus(task_id)
        clear_regenerate_card_id(task_id)
        return {
            "code": 404,
            "status": "error",
            "message": f"任务 {task_id} 不存在，请先调用 /api/search/submit 创建"
        }

    with task_status_lock:
        if task_id in task_status:
            current_status = task_status[task_id].get("status")
            if current_status in ["pending", "processing"]:
                logger.warning(f"[Queue] 拦截重复提交：task_id={task_id}, 状态={current_status}")
                return {
                    "code": 200, "status": "duplicate",
                    "message": f"当前任务 {task_id} 已存在 (状态: {current_status})，请勿重新创建"
                }

        task_status[task_id] = {
            "status": "pending",
            "submit_time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "task_name": task_name,
            "evidence_focus": evidence_focus,
            "regenerate_card_id": card_id,
            "cancel_requested": False,
        }

    logger.info(f"[Queue] 全链路任务已提交，等待 M1 从任务表领取：task_id={task_id}")
    return {"code": 200, "status": "accepted", "task_id": task_id, "message": "全链路任务已加入队列"}


# ============================================================
# 重新生成通路：传了 card_id 就不走队列和 M1/M2，直接按原标题重新生成
# ============================================================
def _run_regenerate_card(task_id: str, internal_task_id: str, card_id: str, info_id: int,
                         restore_status: int, card_title: str, topic_id: int, evidence_focus: str) -> None:
    """
    后台线程：跳过采集与物料挖掘，直接调 generate_cards 重新生成指定卡片。

    注意这里用的是独立的 internal_task_id，不是调用方传的 task_id：
    M1 轮询线程会自己从 Mongo 领取 status=pending 的任务，如果沿用同一个 task_id，
    那条流水线也会读到这里登记的 card_id / 循证落点，把无关内容写进这张卡片。

    :param info_id: evidence_info.id，生成结束后要把它的状态从 3 还原回去
    :param restore_status: 重新生成前的原状态，结束时（无论成败）还原为该值
    """
    # 登记到 Prompt 层：card_id 让底层复用卡片壳并强制注入循证落点
    set_evidence_focus(internal_task_id, evidence_focus)
    set_regenerate_card_id(internal_task_id, card_id, card_title)

    final_status = "failed"
    try:
        log_trace(
            task_id, SYSTEM_CARD,
            f"开始重新生成卡片「{card_title}」",
        )

        agent = MongoDBScanAgent(
            mongo_uri=MONGO_URI,
            database=MONGO_DATABASE,
            collection=MONGO_COLLECTION,
            batch_size=BACK_SCAN_BATCH_SIZE
        )
        # 构造虚拟文档，绕过 MongoDB 扫描直接进入 LangGraph 流转
        mock_doc = {
            "_id": f"regenerate_{card_id}",
            "task_id": internal_task_id,
            "title": card_title,
            "text": "",
            "topic_id": topic_id,
        }
        result = agent.generate_cards(mock_doc, task_name=card_title, topic_id=topic_id) or {}

        if result.get("success"):
            final_status = "completed"
            logger.info(f"[Regenerate] ✅ 卡片重新生成成功 card_id={result.get('card_id') or card_id}")
            log_trace(
                task_id, SYSTEM_CARD,
                f"卡片「{card_title}」重新生成完成",
            )
        else:
            logger.error(f"[Regenerate] ❌ 卡片重新生成失败 card_id={card_id}: {result.get('error')}")
            log_trace(
                task_id, SYSTEM_CARD,
                f"卡片「{card_title}」重新生成失败：{result.get('error') or '未知原因'}",
            )
    except Exception as e:
        logger.exception(f"[Regenerate] 重新生成异常 card_id={card_id}: {e}")
    finally:
        clear_evidence_focus(internal_task_id)
        clear_regenerate_card_id(internal_task_id)

        # 无论成败都要把 evidence_info 从「3 重新生成中」还原回原状态，
        # 否则这条证据会一直卡在 3，前端和审核流程都取不到它
        EvidenceCardDAO.update_evidence_info_status_by_id(info_id, restore_status)
        logger.info(f"[Regenerate] evidence_info 状态已还原 info_id={info_id} -> status={restore_status}")

        # 释放防重复点击的占位，之后才允许对这条证据再次发起重新生成
        with regenerating_lock:
            regenerating_info_ids.pop(info_id, None)

        with task_status_lock:
            if task_id in task_status:
                task_status[task_id]["status"] = final_status
                task_status[task_id]["end_time"] = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def submit_regenerate_task(
        info_id: str,
        task_id: Optional[str] = None,
        task_name: Optional[str] = None,
        evidence_focus: Optional[str] = None
) -> Dict[str, Any]:
    """
    传了 card_id（实为 evidence_info.id）的重新生成通路：
      1. 由 evidence_info.id 经 evidence_card_info_relation 反查出 evidence_card.id；
      2. 按 card_id 查出原卡片，取其原标题与专区；
      3. 不入队列、不跑 M1/M2（不重新采集、不重新挖物料）；
      4. 直接起后台线程调 generate_cards，底层复用同一张卡片并更新 evidence_info。

    task_id 可不传：重新生成本身不依赖任何批次任务，不传时用内部批次号顶替，
    仅作为本次重新生成的进度追踪键。
    """
    try:
        info_id_int = int(str(info_id).strip())
    except (TypeError, ValueError):
        return {"code": 400, "status": "error", "message": f"card_id(evidence_info.id) 非法: {info_id}"}

    # 接口传入的是 evidence_info.id，先换算成真正的 evidence_card.id
    card_id = CardRepository.get_card_id_by_info_id(info_id_int)
    if not card_id:
        return {
            "code": 404, "status": "error",
            "message": f"未找到 evidence_info.id={info_id_int} 关联的卡片，无法重新生成"
        }

    card = CardRepository.get_card_by_id(card_id)
    if not card:
        return {"code": 404, "status": "error", "message": f"卡片不存在: card_id={card_id}"}

    # 标题以卡片自身为准，卡片没有标题时才回落到接口传入的 task_name
    card_title = (card.get("title") or "").strip() or (task_name or "").strip()
    if not card_title:
        return {"code": 400, "status": "error", "message": f"卡片 {card_id} 没有标题，且未传 task_name"}

    topic_id = int(card.get("topic_id") or 0)
    evidence_focus = (evidence_focus or "").strip()

    # 记录原状态，生成结束后还原；若本身已是 3（上次异常中断残留），按 2 审核中兜底
    original_status = EvidenceCardDAO.get_evidence_info_status(info_id_int)
    restore_status = 2 if original_status is None or original_status == 3 else original_status

    # 独立的内部批次号：与 M1 轮询线程正在跑的 task_id 彻底隔离，
    # 否则那条流水线会读到本次登记的 card_id，把无关内容覆盖到这张卡片上
    internal_task_id = f"regen_{card_id}_{datetime.datetime.now().strftime('%Y%m%d%H%M%S')}"

    # 调用方不传 task_id 时，直接用内部批次号作为追踪键
    task_id = (task_id or "").strip() or internal_task_id

    # ===== 防重复点击：同一个 info_id 同时只允许跑一次重新生成 =====
    # 不能只靠 task_status（不传 task_id 时每次的 key 都不同，拦不住），
    # 必须按 info_id 维度加占位。注意 DB 里 status=3 不能单独作为判据：
    # 上次异常中断会残留 3，那种情况要允许重新发起，否则永久锁死。
    with regenerating_lock:
        running = regenerating_info_ids.get(info_id_int)
        if running:
            logger.warning(f"[Regenerate] 拦截重复点击：info_id={info_id_int} 正在重新生成中")
            return {
                "code": 200,
                "status": "duplicate",
                "info_id": str(info_id_int),
                "card_id": str(card_id),
                "task_id": running.get("task_id"),
                "start_time": running.get("start_time"),
                "message": "该证据正在重新生成中，请勿重复点击",
            }
        regenerating_info_ids[info_id_int] = {
            "task_id": task_id,
            "internal_task_id": internal_task_id,
            "card_id": str(card_id),
            "start_time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }

    with task_status_lock:
        current_status = task_status.get(task_id, {}).get("status")
        if current_status in ["pending", "processing"]:
            logger.warning(f"[Regenerate] 拦截重复提交：task_id={task_id}, 状态={current_status}")
            with regenerating_lock:
                regenerating_info_ids.pop(info_id_int, None)
            return {
                "code": 200, "status": "duplicate",
                "message": f"当前任务 {task_id} 已存在 (状态: {current_status})，请勿重复提交"
            }

        task_status[task_id] = {
            "status": "processing",
            "task_id": task_id,
            "internal_task_id": internal_task_id,
            "task_name": card_title,
            "evidence_focus": evidence_focus,
            "regenerate_card_id": str(card_id),
            "regenerate_info_id": str(info_id_int),
            "start_time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }

    # 先同步置为「3 重新生成中」，接口返回时前端立刻能看到状态变化
    EvidenceCardDAO.update_evidence_info_status_by_id(info_id_int, 3)

    try:
        threading.Thread(
            target=_run_regenerate_card,
            args=(task_id, internal_task_id, str(card_id), info_id_int, restore_status,
                  card_title, topic_id, evidence_focus),
            daemon=True,
            name=f"regenerate-{card_id}",
        ).start()
    except Exception as e:
        # 线程都没起来，必须把占位和状态都回滚，否则这条证据会永久锁死在 3
        logger.exception(f"[Regenerate] 启动线程失败 info_id={info_id_int}: {e}")
        with regenerating_lock:
            regenerating_info_ids.pop(info_id_int, None)
        EvidenceCardDAO.update_evidence_info_status_by_id(info_id_int, restore_status)
        with task_status_lock:
            task_status.pop(task_id, None)
        return {"code": 500, "status": "error", "message": f"重新生成任务启动失败: {e}"}

    logger.info(
        f"[Regenerate] 已启动重新生成：task_id={task_id}, internal_task_id={internal_task_id}, "
        f"info_id={info_id_int} -> card_id={card_id}, 标题={card_title}"
    )
    return {
        "code": 200,
        "status": "accepted",
        "task_id": task_id,
        "internal_task_id": internal_task_id,
        "info_id": str(info_id_int),
        "card_id": str(card_id),
        "card_title": card_title,
        "topic_id": topic_id,
        "info_status": 3,
        "restore_status": restore_status,
        "message": "重新生成任务已启动（跳过队列与采集，直接基于原标题生成）",
    }


def m1_worker(worker_id: int = 1):
    logger.info(f"[M1-Worker-{worker_id}] MongoDB 主动轮询线程启动")
    orchestrator = TaskOrchestrator()

    while not m1_stop_event.is_set():
        try:
            workflow_context = orchestrator.run_m1_m2_stage()
            if workflow_context is None:
                m1_stop_event.wait(2)
                continue

            task_id = workflow_context.get("task_id")
            if workflow_context.get("workflow_status") == "pending_m3":
                logger.info(f"[M1-Worker-{worker_id}] 前置处理完成，移交 M3 队列: {task_id}")
                m3_task_queue.put(workflow_context)
            else:
                final_status = workflow_context.get("workflow_status", "unknown")
                logger.info(f"[M1-Worker-{worker_id}] 任务提前结束 ({final_status}): {task_id}")

        except Exception as e:
            logger.error(f"[M1-Worker-{worker_id}] 严重异常: {e}")
            traceback.print_exc()
            m1_stop_event.wait(2)

    logger.info(f"[M1-Worker-{worker_id}] 已停止")


def m3_pool_worker(worker_id: int):
    logger.info(f"[M3-Worker-{worker_id}] 高并发扫描线程启动")
    orchestrator = TaskOrchestrator()

    while True:
        try:
            workflow_context = m3_task_queue.get()
            if workflow_context is None:
                break

            task_id = workflow_context["task_id"]
            logger.info(f"[M3-Worker-{worker_id}] 接手核心扫描任务：{task_id}")

            with task_status_lock:
                if task_id in task_status:
                    task_status[task_id]["worker_id"] = worker_id

            try:
                final_context = orchestrator.run_m3_m4_stage(workflow_context)
            finally:
                memory_guard.release_card_slot()  # 任务结束，归还本线程占的卡片名额

            final_status = final_context.get("workflow_status", "unknown")
            action_text = "正常完成" if final_status == "completed" else "异常失败/被主动取消"
            logger.info(f"[M3-Worker-{worker_id}] 全链路执行结束 ({action_text}): {task_id}")
            total_cards = int(final_context.get("material_cards") or 0) + int(final_context.get("fallback_cards") or 0)
            if final_status == "completed":
                if total_cards > 0:
                    end_msg = f"卡片生成阶段完成，共生成 {total_cards} 张卡片，已进入多平台风格转换队列"
                else:
                    end_msg = "卡片生成阶段完成，本次未产出符合条件的新卡片"
            elif final_status == "cancelled":
                end_msg = "任务已安全停止"
            else:
                end_msg = "任务执行异常终止"
            log_trace(task_id, SYSTEM_CARD, end_msg)

            m3_task_queue.task_done()
        except Exception as e:
            logger.error(f"[M3-Worker-{worker_id}] 严重异常: {e}")
            traceback.print_exc()


# ============================================================
# 第五部分：FastAPI 服务与路由配置
# ============================================================
@asynccontextmanager
async def lifespan(app: FastAPI):
    # 用 uvicorn 命令直接启动（没走 run_api.py 入口）时在这里加单实例锁；已持有则直接通过。
    # 必须放在 try 之外：抢不到锁就直接启动失败，不能触发下面 finally 里的全局回滚
    from services.instance_lock import acquire_instance_lock
    _ok, _msg = acquire_instance_lock()
    if not _ok:
        logger.error(f"[进程守护] {_msg}")
        raise RuntimeError(_msg)

    try:
        logger.info("=" * 80)
        logger.info("🚀 任务全链路调度与 API 服务启动")
        logger.info("=" * 80)

        # 上次进程中途退出留下的：处理中的素材回滚、被中断的任务重置为 pending 自动续跑（必须在 worker 启动前）
        try:
            from services.mongodb import db as _mongo_db
            recover_on_startup(craw_search_task_collection, _mongo_db[MONGO_COLLECTION], get_db_connection)
        except Exception as e:
            logger.error(f"[任务恢复] 启动恢复失败（不影响服务启动）: {e}", exc_info=True)

        memory_guard.start()

        for i in range(int(M1_WORKERS)):
            t_m1 = threading.Thread(target=m1_worker, args=(i + 1,), daemon=True, name=f"M1-Worker-{i + 1}")
            t_m1.start()
        logger.info(f"✅ {M1_WORKERS} 个 M1 轮询前置 Worker 线程已就绪")

        for i in range(int(M3_WORKERS)):
            t_m3 = threading.Thread(target=m3_pool_worker, args=(i + 1,), daemon=True, name=f"M3-Worker-{i + 1}")
            t_m3.start()
        logger.info(f"✅ {M3_WORKERS} 个 M3 高并发核心调度线程已就绪")


        try:
            module_m4.start()
        except Exception as error:
            logger.error(
                "[M4] 后台 Worker 启动失败，不影响宿主其他模块: %s",
                error,
                exc_info=True,
            )

        yield

    finally:
        # ==========================================
        # ⚠️ 快速强制退出与任务回滚逻辑 (Ctrl+C 触发)
        # ==========================================
        logger.info("⚠️ 收到 Ctrl+C 中断信号，正在执行快速强制退出与数据回滚...")

        try:
            from services.mongodb import db
            collection = db[MONGO_COLLECTION]

            # 🌟 步骤 A：先查出当前正在处理的僵尸记录（此时还没重置）
            stuck_docs = list(collection.find({"process_status": 2}, {"title": 1, "task_id": 1}))

            if stuck_docs:
                # 🌟 步骤 B：回滚 MongoDB
                rollback_result = collection.update_many(
                    {"process_status": 2},
                    {
                        "$set": {
                            "process_status": 0,
                            "error_message": "程序因 Ctrl+C 强制退出，状态已回滚"
                        }
                    }
                )
                logger.info(f"🔄 [MongoDB回滚] 已将 {rollback_result.modified_count} 条 M3 卡片安全回滚为未处理状态！")

                # 🌟 步骤 C：回滚 MySQL 对应数据
                titles = [doc["title"] for doc in stuck_docs if "title" in doc]
                if titles:
                    mysql_conn = None
                    try:
                        mysql_conn = get_db_connection()
                        with mysql_conn.cursor() as cursor:
                            # 拼接占位符 %s, %s, ...
                            format_strings = ','.join(['%s'] * len(titles))

                            # 执行更新。加上 AND status != 1 防止误伤刚好跑完的数据
                            sql = f"""
                                UPDATE evidence_card 
                                SET status = 0 
                                WHERE title IN ({format_strings}) 
                                AND status != 1
                            """
                            cursor.execute(sql, tuple(titles))

                        mysql_conn.commit()
                        logger.info(f"🔄 [MySQL回滚] 联动生效：已将 {cursor.rowcount} 条 MySQL 半成品记录状态重置为 0！")
                    except Exception as mysql_e:
                        logger.error(f"❌ MySQL 回滚异常: {mysql_e}")
                    finally:
                        if mysql_conn:
                            mysql_conn.close()
            else:
                logger.info("✅ 当前没有正在处理的任务，无需回滚。")

        except Exception as e:
            logger.error(f"❌ 回滚操作外层异常: {e}")

        logger.info("🚀 资源清理完成，服务即将退出...")

        try:
            await module_m4.stop()
        except asyncio.CancelledError as error:
            logger.error(
                "[M4] 后台 Worker 停止被取消，不影响宿主关闭: %s",
                error,
                exc_info=True,
            )
        except Exception as error:
            logger.error(
                "[M4] 后台 Worker 停止失败，不影响宿主关闭: %s",
                error,
                exc_info=True,
            )

        # 终极杀手锏：直接结束整个 Python 进程，防止后台线程(大模型网络请求等)阻塞退出
        log_exit_event("lifespan 收尾完成，进程正常退出（进行中的任务下次启动自动续跑）")
        import os
        os._exit(0)


# 屏蔽高频轮询接口在 uvicorn.access 中的访问日志
class EndpointFilter(logging.Filter):
    _MUTED_PATHS = (
        "/api/running-tasks",
        "/api/list-task/",
        "/api/trace-task/",
        "/api/task-status/",
    )

    def filter(self, record: logging.LogRecord) -> bool:
        msg = record.getMessage()
        return not any(path in msg for path in self._MUTED_PATHS)

logging.getLogger("uvicorn.access").addFilter(EndpointFilter())

app = FastAPI(title="Workflow Orchestrator API", lifespan=lifespan)

# ============================================================
# CORS：浏览器跨域调用前会先发 OPTIONS 预检请求，没有这个中间件时
# 只注册了 POST 的路由会直接返回 405 Method Not Allowed，
# 表现为前端调不通、Postman（不发预检）却一切正常。
# ============================================================
_cors_origins = [o.strip() for o in (CORS_ALLOW_ORIGINS or "").split(",") if o.strip()]
_cors_allow_all = "*" in _cors_origins or not _cors_origins
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"] if _cors_allow_all else _cors_origins,
    # 规范规定 allow_origins="*" 时不能同时允许携带凭证，否则浏览器直接拒绝整个响应
    allow_credentials=not _cors_allow_all,
    allow_methods=["*"],
    allow_headers=["*"],   # 放行自定义的 token 请求头
    expose_headers=["*"],
    max_age=600,           # 预检结果缓存 10 分钟，减少 OPTIONS 往返
)
logger.info(
    f"[CORS] 允许来源: {'*（全部）' if _cors_allow_all else _cors_origins}, "
    f"allow_credentials={not _cors_allow_all}"
)


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    """422 参数校验失败时，把原始请求体和具体错误打到日志，方便定位是哪个字段不合法"""
    try:
        raw_body = (await request.body()).decode("utf-8", "ignore")
    except Exception:
        raw_body = "<读取请求体失败>"
    logger.error(
        f"[API] 422 参数校验失败 path={request.url.path} body={raw_body} errors={exc.errors()}"
    )
    return JSONResponse(
        status_code=422,
        content={
            "code": 422,
            "status": "error",
            "message": "参数校验失败",
            "detail": jsonable_encoder(exc.errors()),
        },
    )


@app.post('/api/process-batch')
def process_batch(request: ProcessBatchRequest):
    try:
        # 注意：接口字段名仍叫 card_id，但传入的值是 evidence_info.id
        info_id = str(request.card_id).strip() if request.card_id is not None else ""
        task_id = (request.task_id or "").strip()

        if info_id and info_id != "0":
            # 传了 card_id(evidence_info.id)：走重新生成通路，不入队列、不跑 M1/M2，task_id 可省略
            result = submit_regenerate_task(
                info_id=info_id,
                task_id=task_id or None,
                task_name=request.task_name,
                evidence_focus=request.evidence_focus,
            )
        else:
            # 原有全链路：task_id 是 Mongo 任务文档的主键，必须传
            if not task_id:
                return JSONResponse(status_code=400, content={
                    "code": 400,
                    "status": "error",
                    "message": "task_id 不能为空：未传 card_id 时走原有全链路，必须指定已存在的批次ID",
                })
            result = submit_workflow_task(
                task_id,
                request.task_name,
                evidence_focus=request.evidence_focus,
            )
        return JSONResponse(status_code=result.get("code", 200), content=result)
    except Exception as e:
        logger.error(f"[API] 提交全链路任务失败: {e}")
        return JSONResponse(status_code=500, content={"code": 500, "status": "error", "message": str(e)})


def generate_task_id() -> str:
    time_part = datetime.datetime.now().strftime('%Y%m%d%H%M%S')
    random_part = ''.join(random.choices(string.ascii_lowercase + string.digits, k=4))
    return f"task_id_{time_part}_{random_part}"


def normalize_keyword(raw: Optional[str]) -> str:
    """
    关键词归一化，用于入库前清洗与后续按 keyword 精确匹配（复用/查重都依赖它）。

    - 全角空格转半角，连续空白压成一个
    - 剔除不可打印字符（零宽空格、控制符等，肉眼看不出但会让精确匹配失效）
    - 去首尾空白
    """
    text = (raw or "").replace("　", " ")
    text = "".join(ch for ch in text if ch.isprintable())
    return re.sub(r"\s+", " ", text).strip()


KEYWORD_MIN_LEN = 2
KEYWORD_MAX_LEN = 100


def validate_keyword(keyword: str) -> Optional[Dict[str, Any]]:
    """
    校验归一化后的关键词，通过返回 None，不通过返回错误响应体。
    注意：HTTP 状态码仍是 200，业务错误码放在 body 的 code 字段，
    与本接口 duplicate / reused 等分支保持一致，前端统一读 code。
    """
    if not keyword:
        return {"code": 400, "status": "error", "message": "keyword 不能为空"}
    if len(keyword) < KEYWORD_MIN_LEN:
        return {"code": 400, "status": "error",
                "message": f"keyword 过短，至少 {KEYWORD_MIN_LEN} 个字符"}
    if len(keyword) > KEYWORD_MAX_LEN:
        return {"code": 400, "status": "error",
                "message": f"keyword 过长，最多 {KEYWORD_MAX_LEN} 个字符（当前 {len(keyword)}）"}
    return None


# ============================================================
# 任务「是否正在执行」的统一判定
# ============================================================
# craw_search_task.status 的真实生命周期（crawler_scheduler / mining.job_oneshot_task 写入）：
#   pending → crawling(M1 采集) → crawled → processing(M2 挖掘) → completed / completed_empty / failed
#   以及 /api/stop-task 写入的 cancelled
#
# ⚠ craw 的 completed 只代表 M1+M2 结束。M3 生成卡片期间它已经是 completed，
#   「任务还在跑」这件事只记录在进程内存 task_status 里（processing）。
#   原来的重复提交守卫只查 craw 的 pending/crawling/mining（mining 实际从未写入），
#   M3 阶段再次提交会直接放行 → 文档被重置为 pending → M1 重新领取 → 同一任务跑两遍。
CRAW_ACTIVE_STATUSES = ("pending", "crawling", "crawled", "processing", "mining")
MEM_ACTIVE_STATUSES = ("pending", "processing", "running")
TERMINAL_STATUSES = ("completed", "completed_empty", "failed", "cancelled")


def get_in_flight_status(task_doc: Dict[str, Any]) -> Optional[str]:
    """
    判断任务是否正在执行，是则返回用于展示的状态，否则返回 None。

    优先级：
      1. craw=pending：已入队等 M1 领取，一定算在执行（此时内存可能还残留上一轮的终态）
      2. 进程内存 pending/processing：本进程 worker 正在跑（覆盖 M3 阶段 craw 已是 completed 的情况）
      3. 进程内存已是终态：worker 已收尾，craw 里残留的中间态不作数
      4. 内存无记录（如服务重启）：看 craw 是否处于 M1/M2 中间态
    """
    tid = str(task_doc.get("_id") or task_doc.get("task_id") or "")
    db_status = task_doc.get("status")
    if db_status == "pending":
        return "pending"
    with task_status_lock:
        mem_status = (task_status.get(tid) or {}).get("status")
    if mem_status in MEM_ACTIVE_STATUSES:
        return mem_status
    if mem_status in TERMINAL_STATUSES:
        return None
    return db_status if db_status in CRAW_ACTIVE_STATUSES else None


def find_in_flight_task_by_keyword(keyword: str) -> Optional[Tuple[Dict[str, Any], str]]:
    """同关键词下正在执行的任务（先查进程内存，再查 craw 中间态）。返回 (任务文档, 状态)"""
    with task_status_lock:
        mem_ids = [
            tid for tid, info in task_status.items()
            if (info or {}).get("status") in MEM_ACTIVE_STATUSES
            and (info or {}).get("task_name") == keyword
        ]
    for tid in mem_ids:
        doc = craw_search_task_collection.find_one({"$or": [{"_id": tid}, {"task_id": tid}]}) or {"_id": tid}
        if doc.get("task_type", "oneshot") != "oneshot":
            continue
        status = get_in_flight_status(doc)
        if status:
            return doc, status

    for doc in craw_search_task_collection.find({
        "keyword": keyword,
        "task_type": "oneshot",
        "status": {"$in": list(CRAW_ACTIVE_STATUSES)},
    }).sort("created_time", -1).limit(20):
        status = get_in_flight_status(doc)
        if status:
            return doc, status
    return None


def find_in_flight_task_by_direction(direction: str) -> Optional[str]:
    """正在用这个方向执行的任务 ID（替换临时方向前用它挡住）；没有返回 None"""
    for doc in craw_search_task_collection.find({"direction": direction}).sort("created_time", -1).limit(50):
        if get_in_flight_status(doc):
            return str(doc.get("_id"))
    return None


def is_task_stopping(task_doc: Dict[str, Any]) -> Tuple[bool, str]:
    """
    这个任务是不是「已发出取消、但 worker 还没停干净」。

    为什么需要这个判断：/api/stop-task 只是发信号，它把 craw_search_task.status
    立刻改成 cancelled 就返回了，但 worker 要跑到下一个 cancel_check 检查点才退出 ——
    中间可能隔着一次几分钟的大模型调用。这段时间里任务其实还在跑。
    而 submit 的两道重复提交守卫只看 pending/crawling/mining，cancelled 直接放行，
    于是同一个 task_id 会被第二个 worker 领走，两个 worker 互相覆盖状态。
    这就是「停止中又提交，任务又启动了」的成因。

    判定顺序和 /api/task-status 一致：进程内存 > craw_search_task。

    :return: (是否停止中, 人话说明)
    """
    task_id = str(task_doc.get("_id") or task_doc.get("task_id") or "")

    # 内存态最权威，但只在本进程有效（多 worker 部署时另一个进程看不到）
    with task_status_lock:
        mem = dict(task_status.get(task_id) or {})
    mem_status = mem.get("status")
    if mem_status in ("completed", "failed", "cancelled"):
        # 本进程的 worker 已经收尾了，无论库里的标记有没有清干净都该放行 ——
        # 内存到了终态是确定性信号，比库里可能没清的标记可靠
        return False, ""
    if mem.get("cancel_requested"):
        return True, "worker 正在退出中（进程内存状态）"

    # 库里的标记：跨进程、跨重启都看得到。
    # 正常情况由 _finalize() 在 worker 收尾时清除。
    if not task_doc.get("cancel_requested"):
        return False, ""

    requested_at = task_doc.get("cancel_requested_at") or 0
    elapsed = time.time() - (requested_at / 1000.0 if requested_at else 0)
    if elapsed < TASK_CANCEL_GRACE_SECONDS:
        left = int(TASK_CANCEL_GRACE_SECONDS - elapsed)
        return True, f"worker 正在退出中，还需等待最多 {left} 秒"

    # 超过宽限期还没等到 _finalize 清标记，多半是进程被 kill 了。
    # 继续锁着会让这个 task_id 永远提交不了，所以放行，但要留下警告。
    logger.warning(
        f"[API]-[submit]-[task_id: {task_id}]-"
        f"[取消信号已发出 {int(elapsed)}s 仍未收尾，判定 worker 已异常退出，放行]"
    )
    return False, ""


def find_reusable_task(keyword: str, topic_id: Optional[int]) -> Optional[Tuple[str, int]]:
    """
    按 keyword（+ topic_id）查找还有存量素材未消费的历史任务。

    背景：挖掘层的 cluster 是按文章内容去重复用的，同一个 keyword 第二次提交时
    不会产生新线索，M2 因此跳过、M3 也扫不到新 task_id 名下的素材，整条链路空转；
    而上一批没跑完的素材会一直挂在旧 task_id 下无人消费。
    这里直接复用那个旧 task_id，让本次提交接着把存量素材跑完。

    :return: (task_id, 剩余未处理素材条数)；没有可复用的任务返回 None
    """
    try:
        query: Dict[str, Any] = {
            "keyword": keyword,
            "task_type": "oneshot",
            # 正在跑的任务不能抢，否则会打断 M1 已领取的流程
            "status": {"$nin": list(CRAW_ACTIVE_STATUSES)},
            # 刚被 stop-task 停掉、worker 还没退干净的也不能抢 ——
            # 状态已经是 cancelled 能过上面那条，但 worker 还在跑
            "cancel_requested": {"$ne": True},
        }
        if topic_id:
            query["topic_id"] = topic_id
        else:
            # 不传 topic_id 表示要走自动向量匹配，只能复用同样没绑专区的历史任务。
            # 否则会被旧任务的 topic_id 绑死（M1 直接读 task_doc.topic_id），
            # 整批卡片落到错误的专区，且因果链很隐蔽、事后极难排查。
            query["$or"] = [{"topic_id": None}, {"topic_id": {"$exists": False}}]

        candidates = list(
            craw_search_task_collection
            .find(query, {"_id": 1, "task_id": 1, "status": 1})
            .sort("created_time", -1)
            .limit(20)
        )
        if not candidates:
            return None

        # M3 阶段 craw 已是 completed，库里筛不掉，按进程内存再排除一遍正在跑的
        candidate_ids = [c["_id"] for c in candidates if not get_in_flight_status(c)]
        if not candidate_ids:
            return None
        rows = material_test_data_collection.aggregate([
            {"$match": {"task_id": {"$in": candidate_ids}, "process_status": 0}},
            {"$group": {"_id": "$task_id", "remain": {"$sum": 1}}},
        ])
        remain_map = {r["_id"]: r["remain"] for r in rows}

        # candidate_ids 已按创建时间倒序，取最近一个仍有存量的任务
        for cid in candidate_ids:
            if remain_map.get(cid, 0) > 0:
                return cid, remain_map[cid]
        return None
    except Exception as e:
        logger.warning(f"[API] 查找可复用任务失败 keyword={keyword}: {e}")
        return None


@app.post('/api/search/submit', response_model=dict)
def submit_search_task(req: SubmitTaskRequest, user_id: str = Depends(get_current_user_id)):
    try:
        # 归一化后再用：后续的查重、复用都是按 keyword 精确匹配，
        # 带零宽字符或全角空格的关键词会匹配不上，变成永远建新任务
        keyword = normalize_keyword(req.keyword)
        task_id = req.task_id
        now = int(time.time() * 1000)

        # ===== 定向选题方向 =====
        # 对外 task_id 是卡片批次（card_batch_id），内部按方向拆成独立执行单元：
        #   执行单元 ID = {task_id}__{code}，Mongo 任务/素材/落点/链路日志都按它隔离，
        #   多个方向可以并发，互不串素材、互不覆盖落点；卡片 batch_id 仍写对外 task_id。
        direction_name: Optional[str] = None
        direction_cfg: Dict[str, Any] = {}
        card_batch_id: Optional[str] = None
        direction_arg = req.direction
        # 临时选题方向（「GEO 内容生成」插件在对话里定的方向）：校验、存库，之后按名称和预设方向一样解析
        if req.direction_config is not None:
            if req.direction and req.direction.strip():
                return {"code": 400, "status": "error", "message": "direction 和 direction_config 只能传一个"}
            if not (task_id or "").strip() or "__" in (task_id or ""):
                return {"code": 400, "status": "error",
                        "message": "传 direction_config 时必须指定 task_id（卡片批次，如 batch_demo），且不能包含「__」"}
            from geo_plugin.direction_store import save_direction_from_request
            direction_arg, direction_error = save_direction_from_request(
                req.direction_config, user_id=user_id, replace=bool(req.replace_direction),
                in_flight=find_in_flight_task_by_direction,
            )
            if direction_error:
                return direction_error
        if direction_arg and direction_arg.strip():
            resolved = resolve_topic_direction(direction_arg)
            if not resolved:
                return {
                    "code": 400, "status": "error",
                    "message": f"未配置的方向「{direction_arg}」，可选方向：{'、'.join(list_direction_names())}",
                }
            card_batch_id = (task_id or "").strip()
            if not card_batch_id:
                return {"code": 400, "status": "error",
                        "message": "传 direction 时必须指定 task_id（卡片批次，如 batch_demo）"}
            if "__" in card_batch_id:
                return {"code": 400, "status": "error",
                        "message": "传 direction 时 task_id 不能包含「__」，该分隔符保留给内部执行单元 ID"}
            direction_name, direction_cfg = resolved
            task_id = build_direction_run_id(card_batch_id, direction_cfg["code"])
            keyword = keyword or direction_name

        invalid = validate_keyword(keyword)
        if invalid:
            logger.warning(f"[API]-[craw_search_task]-[keyword 校验不通过]-[原始值: {req.keyword!r}]")
            return invalid

        # 方向任务要写进任务文档的字段（新建与沿用两条分支共用）
        direction_fields: Dict[str, Any] = {}
        if direction_name:
            direction_fields = {
                "direction": direction_name,
                "card_batch_id": card_batch_id,
                "direction_definition": direction_cfg.get("definition", ""),
                "direction_focus": direction_cfg.get("evidence_focus", ""),
                "target_cards": get_target_cards(direction_cfg, req.target_cards, req.max_cards),
                "search_params": {
                    "search_terms": get_search_terms(direction_name, direction_cfg),
                    "freshness": direction_cfg.get("freshness") or "oneDay",
                },
            }

        # 可选的自定义落点与多检索词（direction 任务仍以方向配置为准）
        custom_evidence_focus = (req.evidence_focus or "").strip()
        custom_search_terms = [] if direction_name else _normalize_submit_search_terms(req.search_terms)
        custom_fields: Dict[str, Any] = {}
        if custom_evidence_focus:
            custom_fields["evidence_focus"] = custom_evidence_focus
        if custom_search_terms:
            custom_fields["search_params"] = {"search_terms": custom_search_terms}

        # 同关键词只允许有一个任务在跑（全局，不分用户）。
        # 原因：挖掘层的 cluster 按文章内容去重复用，并行的第二个任务拿不到新线索，
        # M2 会直接 skip、M3 扫不到素材，最终空转且一张卡片都产不出，
        # 还白白多跑一遍采集。等前一个任务跑完再提交，反而能复用它的存量素材。
        # 注意：只拦「正在跑」的，跑完之后不拦，走复用或新建。
        # 判定口径见 get_in_flight_status：M3 阶段 craw 已是 completed，必须结合进程内存
        # 方向任务不按关键词拦：不同卡片批次可以同时跑同一个方向，
        # 同一执行单元的重复提交由下面「任务执行中，拒绝重建」按 task_id 拦截
        in_flight = None if direction_name else find_in_flight_task_by_keyword(keyword)
        if in_flight:
            running, running_status = in_flight
            is_self = str(running.get("user_id") or "") == str(user_id)
            logger.warning(
                f"[API]-[craw_search_task]-[拦截重复提交]-[task_id: {running['_id']}]-"
                f"[keyword: {keyword}]-[状态: {running_status}]-[库态: {running.get('status')}]-"
                f"[本人提交: {is_self}]"
            )
            return {
                "code": 200,
                "status": "duplicate",
                "message": (
                    "您已提交该关键词的任务，正在执行中，请勿重复提交"
                    if is_self else
                    f"关键词「{keyword}」已有任务在执行中，请稍后再试"
                ),
                "data": {
                    "task_id": running["_id"],
                    "keyword": keyword,
                    "status": running_status,
                    "is_self": is_self,
                }
            }

        # 「已发出取消、worker 还没停干净」的任务，一律拒绝重新提交。
        # 这一道是上面那道 running 守卫堵不住的：stop-task 会立刻把状态改成
        # cancelled，running 守卫只看 pending/crawling/mining，直接放行 ——
        # 结果同一个 task_id 被第二个 worker 领走，两个 worker 抢一个任务。
        stopping_doc = None
        if task_id:
            stopping_doc = craw_search_task_collection.find_one(
                {"$or": [{"_id": task_id}, {"task_id": task_id}]})
        else:
            stopping_doc = craw_search_task_collection.find_one({
                "keyword": keyword,
                "task_type": "oneshot",
                "cancel_requested": True,
            })
        if stopping_doc:
            stopping, why = is_task_stopping(stopping_doc)
            if stopping:
                sid = str(stopping_doc.get("_id"))
                logger.warning(
                    f"[API]-[craw_search_task]-[拦截：任务停止中]-[task_id: {sid}]-[{why}]")
                return {
                    "code": 200,
                    "status": "cancelling",
                    "message": f"任务正在停止中（{why}），请等它完全停下来后再提交",
                    "data": {
                        "task_id": sid,
                        "keyword": keyword,
                        "status": stopping_doc.get("status"),
                        "hint": "轮询 /api/task-status/{task_id}，"
                                "或直接重试本接口，停干净后会自动放行",
                    },
                }

        # 调用方没指定 task_id 时，优先复用同 keyword 下还有存量素材的历史任务，
        # 避免重复提交同一关键词时整条链路空转、存量素材永远无人消费
        if not task_id:
            reusable = find_reusable_task(keyword, req.topic_id)
            if reusable:
                reused_task_id, remain = reusable
                # 老任务文档可能缺 task_id / platform 等字段（早期 schema 没有），
                # 直接复用会让爬虫层的 SearchTask 校验失败，这里用 $ifNull 顺手补齐
                reused_extra_fields = {k: {"$literal": v} for k, v in custom_fields.items()}
                craw_search_task_collection.update_one(
                    {"_id": reused_task_id},
                    [
                        {
                            "$set": {
                                "status": "pending",
                                "scheduled_time": 0,
                                "max_cards": req.max_cards,
                                "card_slots_used": 0,
                                "updated_time": now,
                                **reused_extra_fields,
                                "task_id": {"$ifNull": ["$task_id", "$_id"]},
                                "task_type": {"$ifNull": ["$task_type", "oneshot"]},
                                "keyword": {"$ifNull": ["$keyword", keyword]},
                                "platform": {"$ifNull": ["$platform", "bocha"]},
                                "platforms": {"$ifNull": ["$platforms", ["bocha"]]},
                                "created_time": {"$ifNull": ["$created_time", now]},
                            }
                        },
                        {"$unset": ["cancel_requested", "cancel_requested_at"]},
                    ]
                )
                with task_status_lock:
                    task_status[reused_task_id] = {
                        "status": "pending",
                        "task_id": reused_task_id,
                        "task_name": keyword,
                        "cancel_requested": False,
                        "submit_time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    }
                logger.info(
                    f"[API]-[craw_search_task]-[复用历史任务]-[task_id: {reused_task_id}]-"
                    f"[keyword: {keyword}]-[剩余未处理素材: {remain}]"
                )
                try:
                    log_trace(
                        reused_task_id,
                        SYSTEM_CLUE,
                        f"已复用历史任务「{keyword}」，剩余 {remain} 条素材待处理",
                        task_name=keyword,
                        status="running",
                        user_id=user_id,
                    )
                except Exception as e:
                    logger.error(f"[API]-[evidence_log]-[复用任务状态记录失败]-[task_id: {reused_task_id}]: {e}")

                return {
                    "code": 200,
                    "status": "reused",
                    "message": f"已复用历史任务，剩余 {remain} 条未处理素材将继续生成",
                    "data": {
                        "task_id": reused_task_id,
                        "keyword": keyword,
                        "status": "pending",
                        "reused": True,
                        "remain_material": remain,
                        "max_cards": req.max_cards,
                        "created_time": now
                    }
                }

        if not task_id and KEYWORD_FIXED_TASK_IDS and keyword in KEYWORD_FIXED_TASK_IDS:
            task_id = KEYWORD_FIXED_TASK_IDS[keyword]
        elif not task_id:
            task_id = generate_task_id()

        task_doc = {
            "_id": task_id,
            "task_id": task_id,
            "user_id": user_id,
            "task_type": "oneshot",
            "keyword": keyword,
            "topic_id": req.topic_id,
            "max_cards": req.max_cards,
            "card_slots_used": 0,
            "platform": "bocha",
            "platforms": ["bocha"],
            "status": "pending",
            "scheduled_time": 0,
            "created_time": now,
            **custom_fields,
            **direction_fields,
        }

        # 正在执行中的任务绝不能删了重建：_id 不变，爬虫后续的 update_one 会落到新文档上，
        # 造成同一任务被两个 M1 worker 重复领取、状态互相覆盖；
        # 重建同一批次还会丢失 evidence_focus 等任务字段。
        existing = craw_search_task_collection.find_one({"_id": task_id})
        existing_in_flight = get_in_flight_status(existing) if existing else None
        if existing_in_flight:
            logger.warning(
                f"[API]-[craw_search_task]-[任务执行中，拒绝重建]-[task_id: {task_id}]-"
                f"[状态: {existing_in_flight}]-[库态: {existing.get('status')}]"
            )
            return {
                "code": 200,
                "status": "duplicate",
                "message": f"任务 {task_id} 正在执行中（状态: {existing_in_flight}），请勿重复提交",
                "data": {
                    "task_id": task_id,
                    "keyword": keyword,
                    "status": existing_in_flight,
                }
            }
        if existing:
            # 不再 delete + insert。删了重建会丢掉原文档上的 evidence_focus 等业务字段，
            # 还会把 topic_id 重置成本次请求的值（没传就变 None，整批卡片从
            # 「绑定专区」悄悄变成「自动向量匹配」）、created_time 也会被刷新。
            # 这里只改真正需要改的几个字段，其余一律沿用旧值 ——
            # 和「复用历史任务」分支的做法保持一致。
            resume_fields: Dict[str, Any] = {
                "max_cards": req.max_cards,
                "card_slots_used": 0,
                "status": "pending",
                "scheduled_time": 0,
                "updated_time": now,
            }
            if req.topic_id is not None:
                resume_fields["topic_id"] = req.topic_id
            if custom_fields:
                resume_fields.update({k: {"$literal": v} for k, v in custom_fields.items()})
            if direction_fields:
                # 方向配置以本次提交时的 config 为准；$literal 防止嵌套对象/数组被当成聚合表达式解析。
                # 同时清掉上一轮的采集结果，否则挖掘会读到旧的 article_ids
                resume_fields.update({k: {"$literal": v} for k, v in direction_fields.items()})
                resume_fields["article_ids"] = {"$literal": []}
                resume_fields["article_count"] = 0
            craw_search_task_collection.update_one(
                {"_id": task_id},
                [
                    {"$set": {
                        **resume_fields,
                        "task_id": {"$ifNull": ["$task_id", task_id]},
                        "task_type": {"$ifNull": ["$task_type", "oneshot"]},
                        "keyword": {"$ifNull": ["$keyword", keyword]},
                        "user_id": {"$ifNull": ["$user_id", user_id]},
                        "platform": {"$ifNull": ["$platform", "bocha"]},
                        "platforms": {"$ifNull": ["$platforms", ["bocha"]]},
                        "created_time": {"$ifNull": ["$created_time", now]},
                    }},
                    {"$unset": ["cancel_requested", "cancel_requested_at"]},
                ]
            )
            logger.info(
                f"[API]-[craw_search_task]-[沿用已有任务继续生成]-[task_id: {task_id}]-"
                f"[keyword: {keyword}]-[原状态: {existing.get('status')}]"
            )
        else:
            craw_search_task_collection.insert_one(task_doc)
            logger.info(f"[API]-[craw_search_task]-[创建任务成功]-[task_id: {task_id}]-[keyword: {keyword}]")

        # 同步重置进程内存状态：覆盖该 task_id 上一轮残留的 completed/failed/cancelled 与 cancel_requested，
        # 避免 /api/running-tasks 因内存优先级最高把它误判为旧终态，也避免 M1 领取后被残留取消标记误杀。
        with task_status_lock:
            task_status[task_id] = {
                "status": "pending",
                "task_id": task_id,
                "task_name": direction_name or keyword,
                "cancel_requested": False,
                "submit_time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }

        try:
            create_msg = (
                f"已创建定向选题任务「{direction_name}」，等待开始执行"
                if direction_name else
                f"已创建任务「{keyword}」，等待开始执行"
            )
            log_trace(
                task_id,
                SYSTEM_CLUE,
                create_msg,
                task_name=keyword,
                status="running",
                user_id=user_id,
            )
            logger.info(f"[API]-[evidence_log]-[创建状态记录成功]-[task_id: {task_id}]-[keyword: {keyword}]")
        except Exception as e:
            logger.error(f"[API]-[evidence_log]-[创建状态记录失败]-[task_id: {task_id}]: {e}")

        data: Dict[str, Any] = {
            "task_id": task_id,
            "keyword": keyword,
            "status": "pending",
            "max_cards": req.max_cards,
            "created_time": now
        }
        if direction_name:
            data.update({
                "card_batch_id": card_batch_id,
                "direction": direction_name,
                "target_cards": direction_fields["target_cards"],
                "search_terms": direction_fields["search_params"]["search_terms"],
                "hint": f"task_id 为内部执行单元，查进度/日志用它；卡片列表用 /api/list-task/{card_batch_id}",
            })
        else:
            if req.topic_id is not None:
                data["topic_id"] = req.topic_id
            if custom_evidence_focus:
                data["evidence_focus"] = custom_evidence_focus
            if custom_search_terms:
                data["search_terms"] = custom_search_terms
        return {
            "code": 200,
            "status": "success",
            "message": "任务创建成功",
            "data": data,
        }

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"[API] 创建任务失败: {e}")
        raise HTTPException(status_code=500, detail=f"服务器错误: {str(e)}")


# /api/running-tasks 专用 IO 线程池：素材统计(Mongo) 与 卡片数(MySQL) 并行发出，
# 两次网络往返叠加变成取最大值。pymongo / 连接池都是线程安全的。
_RUNNING_TASKS_IO_POOL = ThreadPoolExecutor(max_workers=8, thread_name_prefix="running-tasks-io")


@app.get('/api/running-tasks', summary="查询当前用户的任务：执行中 / 已完成 / 执行失败")
def get_running_tasks(
        limit: int = 20,
        user_id: str = Depends(get_current_user_id),
):
    """
    当前登录用户的任务清单：执行中（带进度）+ 已结束（精简）。

    ── 为什么把 /api/my-tasks 合并进来 ──────────────────────────
    两个接口查的是同一批数据、同一套判定逻辑，只是切法不同：
    my-tasks 按分页平铺，这里按状态分三组。分成两个接口的代价是
    两边口径要一直保持同步，一旦有一边漏改就会出现「列表说完成、
    另一个接口说还在跑」。所以保留这一个，my-tasks 已删除。

    ── 查询参数 ────────────────────────────────────────────────
    limit  finished_tasks 最多返回多少条，默认 20，最大 100。
           running_tasks 不受限制、全部返回 —— 那是前端要轮询的对象，不能截断。
           已结束的会随时间无限增长，必须限制，否则响应体越跑越大。

    ── 返回结构 ────────────────────────────────────────────────
    count            执行中的任务数。**保留这个字段是为了兼容旧前端**，
                     含义与改造前完全一致（= len(running_tasks)）
    counts           两个列表各自的条数
      ├ running      执行中（含排队中）
      └ finished     已结束（已完成 + 执行失败 + 已取消）
    truncated        finished_tasks 是否被 limit 截断。为 true 说明还有更早的
                     任务没返回，前端可以调大 limit

    running_tasks[]  执行中的任务，**带完整进度**，按开始时间倒序：

      task_id        批次 ID，就是 /api/search/submit 返回的那个
      task_name      选题关键词，如「幽门螺旋杆菌」
      topic_id       创建时指定的专区 ID；null 表示走自动向量匹配
      start_time     任务创建时间，格式 "YYYY-MM-DD HH:MM:SS"
                     （字段名沿用改造前，未改名）
      updated_at     全链路状态最后一次变更时间，同格式；没跑起来过时为空字符串
      status         pending / running / processing 三者之一。
                     取值域与 /api/task-status 的 status 是同一套，
                     只是终态（completed / failed / cancelled）不会出现在
                     这个列表里 —— 解析出终态的任务会被分到 finished_tasks
      status_text    status 的中文，可直接展示。
                     ⚠ running 和 processing 都是「执行中」，只是数据源不同
                       （processing 来自进程内存，running 来自 evidence_log），
                       前端不要只判断其中一个
      card_count     这批已落库的卡片数
      can_continue   同一个 task_id 再提交，还能不能产出新卡片
      hint           人话版说明，可直接展示
      progress       素材消耗进度。一条「素材」= 一个文本块，最多产出一张卡片
        ├ total        本批素材总数（M2 入库了多少条）
        ├ done         已成功生成卡片的条数        ← 日志里的「成功：N」
        ├ processing   正在生成中（卡死超 30 分钟会被自动回滚重跑）
        ├ pending      还没跑、且重试没用完        ← 只有它 > 0 才可能出新卡
        ├ abandoned    重试 M3_MAX_RETRIES 次仍失败、已放弃 ← 日志里的「失败：N」
        └ percent      done / total × 100

    finished_tasks[] 已结束的任务（完成 / 失败 / 取消合在一起），
                     按开始时间倒序，最多 limit 条。**只有 4 个字段**：

      task_id        批次 ID
      task_name      选题关键词
      start_time     任务创建时间，格式 "YYYY-MM-DD HH:MM:SS"，与 running_tasks
                     里的 start_time 同格式。
                     ⚠ 库里 craw_search_task.created_time 存的是
                       int(time.time()*1000) 毫秒时间戳，不是 datetime，
                       这里已统一格式化。历史文档里还可能是 datetime 或
                       字符串，三种都兼容
      status         状态码，**与 /api/task-status/{task_id} 的 status 完全一致**
                     （同一套优先级：进程内存 > evidence_log > craw_search_task，
                     两边都不做纠偏），取值就是那 7 种：
                       pending / running / processing /
                       completed / failed / cancelled / unknown
                     绝大多数是 completed / failed / cancelled；
                     少数会是 running / processing —— 见下面第 6 条

    ── 几个容易踩的点 ──────────────────────────────────────────

    1) 「排队中(pending)」的任务放在 running_tasks 里。
       它已提交、尚未结束、之后会出卡片，归到「已结束」不对。
       要单独显示「排队中」就看每条的 status / status_text。

    2) 已完成和执行失败合在 finished_tasks 一个列表里。
       要分开展示就按每条的 status 过滤，服务端不再拆成两个数组。

    3) progress.total == 0 不代表出错。
       M1 采集 / M2 挖掘还没跑完时素材表是空的，此时 percent 固定为 0，
       别显示成 100%。

    4) done + processing + pending + abandoned == total，四者互斥。
       失败的素材会被还原成 process_status=0 并 retry_count+1，
       所以「失败」和「待处理」在库里长得一样，只能靠 retry_count 区分。
       只按 process_status=0 算未完成的话，进度会永远停在 99%。

    5) card_count 通常小于 progress.done。
       一条素材生成的卡片可能因质检不过、标题重复被丢弃，不会落库。

    6) 归组看的是**解析后**的 status，不是库里的 status；但 status 本身不被改写。
       两步：
         a. 先按优先级解析出真实 status。craw_search_task.status 会滞后，
            直接拿它分组会出现「craw 写 pending、trace 已 completed」的任务
            带着 status=completed 待在 running_tasks 里。
         b. 解析后仍非终态的，再看素材：进程被 kill 时 status 会永远停在
            running，此时以数据为准 ——「没有可跑的(pending=0)、也没有在跑的
            (processing=0)」就算跑完，挪进 finished_tasks，
            但 status 原样返回 running。

       为什么不顺手改成 completed：/api/task-status 返回的就是原始状态码，
       那边用独立的 finished 字段表达「跑没跑完」。这里若改写，同一个
       task_id 两个接口就会给出不同的 status。所以统一约定：
         · status          = 记录到的生命周期状态（两个接口永远一致）
         · 在 finished_tasks 里 = 不会再有新卡片产出
           （等价于 task-status 的 finished=true）
       前端展示「已完成/失败」时按 status 判断即可；status 不在
       completed/failed/cancelled 三者之内的，说明是进程异常退出没回写，
       按「已结束（状态未回写）」展示，别当成还在跑。

    7) can_continue == false 时，同一个 task_id 再调 /api/process-batch
       是白跑，M3 扫到 0 条待处理文档会直接退出。
       想继续这个选题只能重新采集：同关键词调 /api/search/submit 建新批次。

    ── 实现说明 ────────────────────────────────────────────────
    这个接口是前端高频轮询的（access log 里专门屏蔽了它）。
    进度统计只对**执行中**的任务做，且是批量的（一次 aggregate + 一条 IN
    查询）。已结束的只回 4 个字段、不查进度 —— 这部分占返回条数的大头，
    省掉它们的统计是这次改造顺带拿到的性能收益。

    任务清单取自 craw_search_task（用户提交过的全部任务），而不是 trace
    （只有真正跑起来过的才有记录）—— 否则刚提交还没调度的任务会整个消失。
    """
    t_start = time.perf_counter()
    timings: Dict[str, float] = {}

    def _mark(step: str, since: float) -> float:
        now = time.perf_counter()
        timings[step] = round((now - since) * 1000, 1)
        return now

    try:
        limit = min(100, max(1, int(limit or 20)))

        # 先按状态粗筛：执行中的全要，已结束的取最近 limit+1 条
        #（多取一条只为判断有没有被截断）。
        # 不能一次 find 全量再在内存里分组 —— 跑几个月以后已结束会有几千条。
        base = {"user_id": user_id}
        # craw_search_task 里 M1/M2 阶段实际写的是 crawling / mining，
        # 原来只查 pending/running/processing，采集和挖掘中的任务会从两个列表里一起消失
        # 注意 M3 阶段 craw 已是 completed，这类任务会从 finished 查询里取出，
        # 再按进程内存解析成 processing、归入 running_tasks
        running_states = ["pending", "running", "processing", "crawling", "crawled", "mining"]
        finished_states = ["completed", "completed_empty", "failed", "cancelled"]

        # ── 一次网络往返拿齐「执行中 + 已结束 + trace 状态」──────────────
        # 原来是 3 次 find（执行中、已结束、trace），每次都要付一次到 MongoDB 的网络往返
        # （实测每次 ~22-26ms，服务端执行只有 1ms，时间几乎全在网络上），合计 ~70ms。
        # 改成一条聚合：$facet 同时产出两个列表，$lookup 在服务端关联 evidence_log，
        # 并在服务端投影掉日志数组 —— 只传回需要的几个字段，只付一次往返。
        task_project = {"_id": 1, "task_id": 1, "keyword": 1, "topic_id": 1,
                        "status": 1, "created_time": 1,
                        "trace.status": 1, "trace.task_name": 1,
                        "trace.created_at": 1, "trace.updated_at": 1}
        join_trace = [
            {"$addFields": {"_tid": {"$toString": {"$ifNull": ["$task_id", "$_id"]}}}},
            # localField/foreignField 形式走 evidence_log 的 _id 主键索引
            {"$lookup": {"from": trace_collection.name, "localField": "_tid",
                         "foreignField": "_id", "as": "trace"}},
            {"$project": task_project},
        ]
        t = time.perf_counter()
        try:
            facet_rows = list(craw_search_task_collection.aggregate([
                {"$match": base},
                {"$facet": {
                    "running": [
                        {"$match": {"status": {"$in": running_states}}},
                        {"$sort": {"created_time": -1}},
                        *join_trace,
                    ],
                    "finished": [
                        {"$match": {"status": {"$in": finished_states}}},
                        {"$sort": {"created_time": -1}},
                        {"$limit": limit + 1},
                        *join_trace,
                    ],
                }},
            ]))
            facet = facet_rows[0] if facet_rows else {}
            raw_running = facet.get("running") or []
            raw_finished = facet.get("finished") or []
            t = _mark("mongo_tasks_with_traces", t)
        except Exception as agg_error:
            # 兜底：聚合不可用（如 MongoDB < 4.0 不支持 $toString）时退回原来的分步查询
            logger.warning(f"[API]-[running-tasks]-[聚合查询失败，退回分步查询]: {agg_error}")
            task_fields = {"_id": 1, "task_id": 1, "keyword": 1, "topic_id": 1,
                           "status": 1, "created_time": 1}
            raw_running = list(craw_search_task_collection
                               .find({**base, "status": {"$in": running_states}}, task_fields)
                               .sort("created_time", -1))
            raw_finished = list(craw_search_task_collection
                                .find({**base, "status": {"$in": finished_states}}, task_fields)
                                .sort("created_time", -1)
                                .limit(limit + 1))
            fb_ids = [str(d.get("task_id") or d.get("_id")) for d in raw_running + raw_finished]
            fb_traces = {
                str(tr["_id"]): tr for tr in trace_collection.find(
                    {"_id": {"$in": fb_ids}},
                    {"_id": 1, "status": 1, "task_name": 1, "created_at": 1, "updated_at": 1})
            }
            for d in raw_running + raw_finished:
                tr = fb_traces.get(str(d.get("task_id") or d.get("_id")))
                d["trace"] = [tr] if tr else []
            t = _mark("mongo_tasks_fallback", t)
        truncated = len(raw_finished) > limit
        raw_finished = raw_finished[:limit]

        docs = raw_running + raw_finished
        task_ids = [str(d.get("task_id") or d.get("_id")) for d in docs]

        traces: Dict[str, Dict[str, Any]] = {}
        for d, tid in zip(docs, task_ids):
            joined = d.pop("trace", None) or []
            if joined:
                traces[tid] = joined[0]

        with task_status_lock:
            mem_snapshot = {tid: dict(task_status.get(tid) or {}) for tid in task_ids}

        def _status_of(doc: Dict[str, Any], tid: str) -> str:
            # 状态优先级：进程内存 > evidence_log > craw_search_task
            # 与 /api/task-status 完全相同的一套，两个接口不会给出不同的 status
            mem = mem_snapshot.get(tid) or {}
            return (mem.get("status") or (traces.get(tid) or {}).get("status")
                    or doc.get("status") or "unknown")

        def _epoch(doc: Dict[str, Any], tid: str):
            """
            取任务开始时间的原始值，用于排序。

            craw_search_task.created_time 存的是 int(time.time()*1000)，
            也就是**毫秒时间戳**，不是 datetime —— 早期版本这里直接
            hasattr(x,'strftime') 判断失败就原样返回，前端拿到的是
            1789442209536 这种数字。历史文档里也可能是 datetime 或字符串，
            所以三种都得认。
            """
            v = doc.get("created_time")
            if v in (None, "", 0):
                v = (traces.get(tid) or {}).get("created_at")
            return v

        def _fmt_time(v) -> str:
            """把 datetime / 毫秒或秒时间戳 / 字符串统一成 Y-m-d H:i:s"""
            if v in (None, "", 0):
                return ""
            if hasattr(v, "strftime"):
                return v.strftime("%Y-%m-%d %H:%M:%S")
            if isinstance(v, (int, float)):
                # 1e11 以上按毫秒算：秒级时间戳到 5138 年才会到 1e11，
                # 毫秒级从 1973 年起就超过了，这个分界不会误判
                sec = v / 1000.0 if v >= 1e11 else float(v)
                try:
                    return datetime.datetime.fromtimestamp(sec).strftime("%Y-%m-%d %H:%M:%S")
                except (OSError, OverflowError, ValueError):
                    return ""
            # 已经是字符串的（历史数据）原样返回
            return str(v)

        def _name(doc: Dict[str, Any], tid: str) -> str:
            return doc.get("keyword", "") or (traces.get(tid) or {}).get("task_name", "")

        # ── 先按**解析后的** status 分流，再决定谁需要查进度 ──────────
        # 不能直接拿 craw_search_task 的 status 分组：它会滞后。
        # 一个 craw 里写着 pending、trace 里已经是 completed 的任务，
        # 按库里的状态会被塞进 running_tasks，带着 status="completed" ——
        # 前端就会在「执行中」列表里看到一条「已完成」。
        FINAL = ("completed", "completed_empty", "failed", "cancelled")
        resolved = []          # [(doc, tid, status)]
        for doc in raw_running + raw_finished:
            tid = str(doc.get("task_id") or doc.get("_id"))
            resolved.append((doc, tid, _status_of(doc, tid)))

        # 只有解析后仍是「未结束」的才需要进度：一是前端要画进度条，
        # 二是要靠素材是否耗尽来纠正「进程被 kill 但状态还停在 running」。
        # 已结束的只回 4 个字段，不查进度 —— 这部分占返回条数的大头。
        live_ids = [tid for _, tid, st in resolved if st not in FINAL]
        t = time.perf_counter()
        if live_ids:
            # 两个查询互不依赖，并行发出：耗时从「相加」变成「取最大」
            f_materials = _RUNNING_TASKS_IO_POOL.submit(_count_materials_bulk, live_ids)
            f_cards = _RUNNING_TASKS_IO_POOL.submit(_count_cards_bulk, live_ids)
            materials, cards = f_materials.result(), f_cards.result()
        else:
            materials, cards = {}, {}
        t = _mark("materials_and_cards_parallel", t)

        running, finished = [], []
        for doc, tid, st in resolved:
            if st in FINAL:
                finished.append((_epoch(doc, tid), {
                    "task_id": tid,
                    "task_name": _name(doc, tid),
                    "start_time": _fmt_time(_epoch(doc, tid)),
                    "status": st,
                }))
                continue

            view = _build_progress_view(materials.get(tid) or _empty_counts())
            mem_st = (mem_snapshot.get(tid) or {}).get("status")
            craw_st = doc.get("status")
            # 正在当前进程执行中，或刚重新提交仍在 M1 排队/采集/挖掘中的任务，
            # 即使历史遗留素材已耗尽（如重新提交旧方向任务、或 M3 正在跑兜底出题），
            # 也绝不能误判为「进程死了未回写」而挪进 finished_tasks。
            actively_running = (
                mem_st in ("pending", "processing")
                or craw_st in ("pending", "crawling", "crawled", "mining")
            )
            if view["materials_drained"] and not actively_running:
                # 素材已耗尽却还挂在 running：进程死了没回写状态。
                # 归到已结束，但 **status 保持原值、不做纠正** ——
                # /api/task-status 返回的就是未经纠偏的原始状态码，
                # 这里改写会导致同一个 task_id 两个接口给出不同的 status。
                # 「跑没跑完」由它出现在 finished_tasks 里这件事表达，
                # 等价于 task-status 的 finished=true。
                finished.append((_epoch(doc, tid), {
                    "task_id": tid,
                    "task_name": _name(doc, tid),
                    "start_time": _fmt_time(_epoch(doc, tid)),
                    "status": st,
                }))
                continue

            running.append({
                "task_id": tid,
                "task_name": _name(doc, tid),
                "topic_id": doc.get("topic_id"),
                "start_time": _fmt_time(_epoch(doc, tid)),
                "updated_at": _fmt_time((traces.get(tid) or {}).get("updated_at")),
                "status": st,
                "status_text": _STATUS_TEXT.get(st, st),
                "progress": view["progress"],
                "card_count": cards.get(tid, 0),
                "can_continue": view["can_continue"],
                "hint": view["hint"],
            })

        # 按时间戳原始值排序，不能按格式化后的字符串 ——
        # 缺时间的那几条会是空串，混在字符串里排序位置不可控
        finished.sort(key=lambda x: (x[0] is not None, x[0] or 0), reverse=True)
        finished = [item for _, item in finished]

        total_ms = round((time.perf_counter() - t_start) * 1000, 1)
        if total_ms >= 1000:
            logger.warning(
                f"[API]-[running-tasks]-[user_id: {user_id}] 慢查询耗时 {total_ms}ms "
                f"running={len(running)} finished={len(finished)} live={len(live_ids)} 分段(ms)={timings}"
            )

        return {
            "code": 200,
            "status": "success",
            # 旧前端只认这两个字段，含义保持不变
            "count": len(running),
            "running_tasks": running,
            "finished_tasks": finished,
            "counts": {
                "running": len(running),
                "finished": len(finished),
            },
            "truncated": truncated,
        }
    except Exception as e:
        logger.error(f"[API]-[running-tasks]-[user_id: {user_id}]-[查询失败]: {e}")
        traceback.print_exc()
        return JSONResponse(status_code=500, content={
            "code": 500, "status": "error", "message": str(e)})


# ============================================================
# 任务执行状态查询
# ============================================================
# 「所有数据处理完毕」这句话原来只打在日志里，接口拿不到。
# 这里不去改 generate_scheduler 的返回值层层上抛，而是直接按数据事实反推——
# 进程重启、换 worker、日志被清都不影响结果，比内存里的计数可靠：
#
#   M3 的大循环退出条件就是 query_unprocessed_by_batch(task_id) 查不到文档，
#   也就是不存在  process_status=0 且 retry_count < M3_MAX_RETRIES  的素材。
#   所以只要按这个条件数一遍 Mongo，就等价于「本批还有没有东西可跑」。
_STATUS_TEXT = {
    "pending": "排队中",
    "processing": "执行中",
    "running": "执行中",
    "crawling": "采集中",
    "mining": "挖掘中",
    "completed": "已完成",
    "completed_empty": "已完成（无素材）",
    "failed": "执行失败",
    "cancelled": "已取消",
    "unknown": "未知",
}


def _empty_counts() -> Dict[str, int]:
    return {"total": 0, "done": 0, "processing": 0, "pending": 0, "abandoned": 0}


def _build_progress_view(m: Dict[str, int]) -> Dict[str, Any]:
    """
    把素材四态计数翻译成「进度 + 能不能继续 + 人话提示」。

    单任务查询和任务列表共用这一份，避免两个接口口径不一致 ——
    列表说"已完成"、点进去详情说"还能继续"这种事最难查。
    """
    total, done = m["total"], m["done"]
    processing, pending, abandoned = m["processing"], m["pending"], m["abandoned"]

    # 素材还没产出（M1/M2 没跑完）时百分比按 0，不能写成 100%
    percent = round(done / total * 100, 2) if total else 0.0

    # 「跑完了」以数据为准，不完全信 status 字段：
    # 进程被 kill 时 status 会永远停在 running
    materials_drained = total > 0 and pending == 0 and processing == 0

    if pending > 0:
        can_continue = True
        hint = f"还有 {pending} 条素材没跑，调 /api/process-batch 传这个 task_id 就能接着生成"
    elif processing > 0:
        can_continue = False
        hint = f"还有 {processing} 条正在处理中，等它跑完再看"
    elif total == 0:
        can_continue = False
        hint = "这个批次还没有素材，M1 采集 / M2 挖掘可能没跑完或没采到内容"
    else:
        can_continue = False
        hint = ("存量素材已全部消耗完，同一个 task_id 再提交也不会有新卡片。"
                "想继续这个选题，需要重新采集：用同样的关键词调 /api/search/submit 建一个新批次")
    if abandoned:
        hint += f"；另有 {abandoned} 条素材重试 {M3_MAX_RETRIES} 次仍失败，已放弃"

    return {
        "progress": {**m, "percent": percent},
        "materials_drained": materials_drained,
        "can_continue": can_continue,
        "hint": hint,
    }


def _count_materials_bulk(task_ids: List[str]) -> Dict[str, Dict[str, int]]:
    """
    一次聚合算出多个批次的素材四态，避免 N 个任务打 4N 次 count_documents。
    列表接口一页 20 条就是 80 次查询，必须批量。
    """
    if not task_ids:
        return {}
    pipeline = [
        {"$match": {"task_id": {"$in": task_ids}}},
        # 只保留统计要用的 3 个字段：配合索引 {task_id, process_status, retry_count}
        # 可以走覆盖索引，不用把素材正文（大字段）整条读出来
        {"$project": {"_id": 0, "task_id": 1, "process_status": 1, "retry_count": 1}},
        {"$group": {
            "_id": "$task_id",
            "total": {"$sum": 1},
            "done": {"$sum": {"$cond": [{"$eq": ["$process_status", 1]}, 1, 0]}},
            "processing": {"$sum": {"$cond": [{"$eq": ["$process_status", 2]}, 1, 0]}},
            # status=0 的总数，后面减去 pending 就是「重试耗尽已放弃」
            "zero": {"$sum": {"$cond": [{"$eq": ["$process_status", 0]}, 1, 0]}},
            # 口径必须和 query_unprocessed_by_batch 一致：retry_count 缺失按 0 算
            "pending": {"$sum": {"$cond": [
                {"$and": [
                    {"$eq": ["$process_status", 0]},
                    {"$lt": [{"$ifNull": ["$retry_count", 0]}, M3_MAX_RETRIES]},
                ]}, 1, 0]}},
        }},
    ]
    out: Dict[str, Dict[str, int]] = {}
    try:
        for row in material_test_data_collection.aggregate(pipeline):
            pending = int(row.get("pending", 0))
            out[str(row["_id"])] = {
                "total": int(row.get("total", 0)),
                "done": int(row.get("done", 0)),
                "processing": int(row.get("processing", 0)),
                "pending": pending,
                "abandoned": max(int(row.get("zero", 0)) - pending, 0),
            }
    except Exception as e:
        logger.warning(f"[API]-[running-tasks]-[批量统计素材失败]: {e}")
    return out


def _count_cards_bulk(task_ids: List[str]) -> Dict[str, int]:
    """一条 SQL 查出多个批次的卡片数，同样是为了避免 N 次往返"""
    if not task_ids:
        return {}
    conn = None
    try:
        conn = get_db_connection()
        placeholders = ",".join(["%s"] * len(task_ids))
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT batch_id, COUNT(1) FROM evidence_card "
                f"WHERE batch_id IN ({placeholders}) AND status IN (1, 2) "
                f"GROUP BY batch_id",
                task_ids,
            )
            return {str(r[0]): int(r[1]) for r in (cur.fetchall() or [])}
    except Exception as e:
        logger.warning(f"[API]-[running-tasks]-[批量统计卡片数失败]: {e}")
        return {}
    finally:
        if conn:
            conn.close()


def _count_cards(task_id: str) -> int:
    """该批次最终落库的卡片数"""
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(1) FROM evidence_card WHERE batch_id = %s AND status IN (1, 2)",
                (task_id,),
            )
            row = cur.fetchone()
            return int(row[0]) if row else 0
    except Exception as e:
        logger.warning(f"[API]-[task-status]-[统计卡片数失败 task_id={task_id}]: {e}")
        return -1
    finally:
        if conn:
            conn.close()


@app.get("/api/task-status/{task_id}", summary="查询单个任务的执行状态与出卡数")
def get_task_status_api(task_id: str):
    """
    查询一个批次现在是什么状态、出了多少张卡片。

    ── 返回结构 ──────────────────────────────────────────────────
    {
      "code": 200,
      "msg": "success",
      "data": {
        "task_id":     "task_id_20260915111649_zk4v",
        "task_name":   "牙龈肿痛",
        "status":      "completed",
        "status_text": "已完成",
        "card_count":  1
      }
    }

    task_id      批次 ID，就是 /api/search/submit 返回的那个
    task_name    选题关键词，如「牙龈肿痛」
    status       状态码，全部取值见下表
    status_text  status 对应的中文，可直接展示，无需前端再维护一份映射
    card_count   这批最终落库的卡片数
                 （evidence_card.batch_id = task_id 且 status in (1,2)）
                 **-1 表示查 MySQL 出错，不是 0 张** —— 显示成「0 张」
                 会让人以为任务跑空了，前端要区分对待

    ── status 全部取值（共 7 种，已与代码核对）────────────────────

      值           status_text   含义与写入时机
      ─────────────────────────────────────────────────────────────
      pending      排队中        已入队等调度。写入点：/api/search/submit
                                 创建任务、复用历史任务、重新生成卡片
      processing   执行中        M1 worker 已取到任务，正在跑
                                 M1 采集 → M2 挖掘 → M3 生成。只写进程内存
      running      执行中        同样是「正在跑」，但来自 evidence_log。
                                 创建/复用任务时由 global_trace_logger 写入
      completed    已完成        全链路正常跑完
      failed       执行失败      某一步抛异常中断
      cancelled    已取消        被 /api/stop-task 取消
      unknown      未知          进程重启过，且 Mongo 里也没有状态记录。
                                 一般是很久以前的任务，或 task_id 写错了

    ⚠ running 和 processing 是同一件事，前端必须都按「执行中」处理。
      两个值并存是因为它们来自不同的数据源：
        · processing 只会出现在进程内存里（优先级最高）
        · running    只会出现在 evidence_log 里
      所以同一个任务，服务没重启时查到的是 processing，
      服务重启后内存没了、回落到 evidence_log，查到的就变成 running。
      只判断 status == "processing" 会在服务重启后漏掉正在跑的任务。

    ⚠ 别和外层的 status 搞混。
      本接口 data 里的 status 是**任务状态**；
      /api/running-tasks 等接口顶层还有一个 status 字段，值是
      success / error / accepted / duplicate，那是**接口调用结果**，
      两者同名但没有任何关系。

    ── 状态从哪儿取 ──────────────────────────────────────────────
    优先级：进程内存 > evidence_log > craw_search_task > "unknown"。
    内存最实时，但服务重启就没了，所以必须能逐级回落到 Mongo。
    **/api/running-tasks 用的是同一套优先级**，两个接口对同一个 task_id
    返回的 status 永远一致。

    ── 两个需要知道的边界 ────────────────────────────────────────

    1) status 不做纠偏，进程被 kill 时会永远停在 running / processing。
       本接口不返回 progress / finished，也就无法靠「素材是否耗尽」
       把这种任务识别成已结束。需要这个判断时查 /api/running-tasks：
       那边会按素材数据把它归进 finished_tasks。

    2) card_count 通常小于实际处理过的素材条数。
       一条素材生成的卡片可能因质检不过、标题重复被丢弃，不会落库。

    ── 和 /api/running-tasks 的分工 ──────────────────────────────
    本接口：按 task_id 查单条，不校验 user_id（运维排查、跨账号可用），
            只回 5 个字段，适合高频轮询。
    running-tasks：当前用户的任务清单，执行中的带完整进度
            （progress / can_continue / hint），已结束的只回 4 个字段。
    """
    try:
        doc_trace = trace_collection.find_one({"_id": task_id}) or {}
        doc_task = craw_search_task_collection.find_one(
            {"$or": [{"_id": task_id}, {"task_id": task_id}]}
        ) or {}
        if not doc_trace and not doc_task:
            return JSONResponse(status_code=404, content={
                "code": 404, "msg": f"任务不存在: {task_id}", "data": None})

        # 状态取值优先级：进程内存 > evidence_log > craw_search_task。
        # 内存里最实时（带 cancel_requested / worker_id），但服务重启就没了，
        # 所以必须能回落到 Mongo。
        with task_status_lock:
            mem = dict(task_status.get(task_id) or {})
        status = (mem.get("status")
                  or doc_trace.get("status")
                  or doc_task.get("status")
                  or "unknown")

        return {
            "code": 200,
            "msg": "success",
            "data": {
                "task_id": task_id,
                "task_name": (mem.get("task_name")
                              or doc_trace.get("task_name")
                              or doc_task.get("keyword", "")),
                "status": status,
                "status_text": _STATUS_TEXT.get(status, status),
                "card_count": _count_cards(task_id),
            },
        }
    except Exception as e:
        logger.error(f"[API]-[task-status]-[task_id: {task_id}]-[查询失败]: {e}")
        traceback.print_exc()
        return JSONResponse(status_code=500, content={
            "code": 500, "msg": f"查询任务状态异常: {e}", "data": None})


@app.post('/api/stop-task')
def stop_task(request: StopTaskRequest, user_id: str = Depends(get_current_user_id)):
    try:
        task_id = request.task_id
        task_doc = craw_search_task_collection.find_one({"_id": task_id})
        if not task_doc:
            task_doc = trace_collection.find_one({"_id": task_id})

        if not task_doc:
            return JSONResponse(status_code=404, content={"code": 404, "message": f"未找到任务: {task_id}"})


        # 任务到底在不在飞：决定这次取消是「立即生效」还是「要等 worker 收尾」。
        # 判断顺序和 /api/task-status 一致：进程内存 > craw_search_task。
        with task_status_lock:
            mem_status = (task_status.get(task_id) or {}).get("status")
        db_status = (task_doc or {}).get("status")
        # pending 还在排队没有 worker，不算在飞；其余 M1/M2 中间态算
        in_flight = (mem_status in ("processing", "running")
                     or db_status in ("crawling", "crawled", "processing", "mining"))

        with task_status_lock:
            entry = task_status.get(task_id)
            if entry is not None:
                current_status = entry.get("status")
                if current_status not in ["completed", "failed", "cancelled"]:
                    entry["cancel_requested"] = True
                    if current_status == "pending":
                        entry["status"] = "cancelled"
            elif in_flight:
                # 任务在 M1 阶段或重启续跑时，task_status 里可能还没有条目；
                # 必须补写 cancel_requested=True，否则后续 cancel_check() 读不到取消信号。
                task_status[task_id] = {
                    "status": "cancelled",
                    "task_id": task_id,
                    "task_name": task_doc.get("keyword") or task_doc.get("task_name") or task_id,
                    "cancel_requested": True,
                }

        log_trace(
            task_id,
            SYSTEM_CARD if mem_status == "processing" else SYSTEM_CLUE,
            "收到停止指令，正在安全终止任务" if in_flight else "任务已取消",
            status="cancelled",
        )

        # cancel_requested 只在任务**真的在跑**时置位。
        # 这个标记的作用是让 /api/search/submit 知道「worker 还没停干净，
        # 现在重新提交会变成两个 worker 抢同一个 task_id」。
        # 还在排队（pending）的任务置位没有意义 —— 它根本没 worker 在跑，
        # 置了反而会把这个 task_id 白白锁住一个宽限期。
        update_fields: Dict[str, Any] = {
            "status": "cancelled",
            "updated_at": datetime.datetime.now(),
        }
        if in_flight:
            update_fields["cancel_requested"] = True
            update_fields["cancel_requested_at"] = int(time.time() * 1000)
        craw_search_task_collection.update_one({"_id": task_id}, {"$set": update_fields})

        logger.info(
            f"[API]-[stop-task]-[task_id: {task_id}]-[内存态: {mem_status}]-"
            f"[库态: {db_status}]-[在飞: {in_flight}]"
        )
        return JSONResponse(status_code=200, content={
            "code": 200,
            "stopping": in_flight,
            "message": (
                f"任务 {task_id} 取消请求已发出，worker 会在下一个检查点退出；"
                f"在它真正停下来之前，用同一个 task_id 重新提交会被拒绝"
                if in_flight else
                f"任务 {task_id} 已取消（此前并未在执行，立即生效）"
            ),
        })

    except Exception as e:
        logger.error(f"[API] 取消任务失败: {e}")
        return JSONResponse(status_code=500, content={"code": 500, "status": "error", "message": str(e)})


@app.get("/api/list-task/{task_id}", response_model=CardListResponse, summary="获取指定批次的卡片列表 (双重过滤)")
def get_card_list(task_id: str):
    connection = None
    try:
        connection = get_db_connection()
        with connection.cursor(cursor=pymysql.cursors.DictCursor) as cursor:
            sql = """
                SELECT id, title, score, create_time 
                FROM evidence_card 
                WHERE batch_id = %s AND status IN (1, 2) AND score > 0
                ORDER BY create_time DESC
            """
            cursor.execute(sql, (task_id,))
            db_results = cursor.fetchall()

        # 只返回真正落了 Markdown 的卡片。
        # 注意：生成端已改为「每卡一目录」outputs/{标题__card_id}/{标题__card_id}.md，
        # 不能再按旧的平铺路径 outputs/{标题}.md 去找，否则一条都匹配不上、接口返回空数组。
        valid_cards = []
        missing = []
        for row in db_results:
            title = row.get("title", "")
            if not title:
                continue

            card_id = row["id"]
            card_dir, stem = _resolve_card_dir(title, card_id)
            md_path = _pick_markdown_in_dir(card_dir, stem, knowledge=False) if card_dir else None

            # 兼容早期平铺在 outputs/ 根目录下的历史数据
            if not md_path:
                legacy_name = re.sub(r'[\\/:*?"<>|]', '_', title)
                legacy = os.path.join(OUTPUTS_DIR, f"{legacy_name}.md")
                md_path = legacy if os.path.isfile(legacy) else None

            if not md_path:
                missing.append(card_id)
                continue

            create_time_str = row["create_time"].strftime("%Y-%m-%d %H:%M:%S") if row["create_time"] else ""
            valid_cards.append({
                "id": card_id,
                "title": title,
                "score": row["score"],
                "create_time": create_time_str
            })

        if missing:
            logger.warning(
                f"[API]-[list-task]-[task_id: {task_id}]-"
                f"[DB 命中 {len(db_results)} 条，其中 {len(missing)} 条找不到 Markdown 文件]-"
                f"[card_ids: {missing[:20]}]"
            )

        return {
            "code": 200,
            "msg": "success",
            "data": valid_cards
        }

    except Exception as e:
        traceback.print_exc()
        return {"code": 500, "msg": f"查询卡片列表异常: {str(e)}", "data": []}
    finally:
        if connection:
            connection.close()


@app.get("/api/trace-task/{task_id}", summary="获取全局任务链路追踪日志")
def get_task_trace(task_id: str):
    try:
        doc = trace_collection.find_one({"_id": task_id})

        if not doc:
            return {"code": 404, "message": f"Task '{task_id}' not found", "data": None}

        return {
            "code": 200,
            "message": "success",
            "data": {
                "task_id": str(doc["_id"]),
                "task_name": doc.get("task_name", ""),
                "global_status": doc.get("status") or doc.get("global_status") or "running",
                "events": doc.get("events", [])
            }
        }
    except Exception as e:
        return {"code": 500, "message": f"Server internal error: {str(e)}", "data": None}

# ================= 风格转换产物目录结构 =================
# outputs/conversion/releases/<任务标题>/<平台>/article.md | cover.png
# xhs 平台特殊：caption.txt + tags.txt + page_01.png ...
RELEASES_DIR = os.path.join(OUTPUTS_DIR, "conversion", "releases")

# 文章类平台：读取 article.md
ARTICLE_PLATFORMS = ["wechat", "baijiahao", "toutiao", "zhihu", "zsxq"]

_IMG_EXTS = ('.png', '.jpg', '.jpeg', '.webp')


# ================= 0. 文件读取辅助函数 =================
def _read_text(path: str, default: str = "") -> str:
    """安全读取文本文件，不存在或读取失败时返回 default"""
    try:
        if os.path.isfile(path):
            with open(path, "r", encoding="utf-8") as f:
                return f.read()
    except Exception as e:
        print(f"读取文件失败 {path}: {e}")
    return default


def _public_base_url(request: Request) -> str:
    """
    推导对外可访问的服务根地址。

    反向代理（AutoDL 自定义服务、Nginx 等）后面，request.base_url 反映的是
    容器内部的 scheme/host/port，拼出来的链接在公网打不开——典型症状是外部用
    https://xxx:8443 访问，返回的图片链接却变成 http://xxx（协议和端口都丢了）。

    优先级：
      1. PUBLIC_BASE_URL：显式配置，最可靠，不依赖代理是否转发请求头
      2. X-Forwarded-Proto / X-Forwarded-Host：代理有转发时可用
         （uvicorn 需加 --proxy-headers 才会信任这些头）
      3. request.base_url：本地直连场景
    """
    if PUBLIC_BASE_URL:
        return PUBLIC_BASE_URL

    proto = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip()
    host = (
        request.headers.get("x-forwarded-host")
        or request.headers.get("host")
        or ""
    ).split(",")[0].strip()
    if proto and host:
        return f"{proto}://{host}"

    return str(request.base_url).rstrip("/")


def _static_url(request: Request, abs_path: str) -> str:
    """
    把 outputs 目录下的绝对路径转成对外可访问的 URL。
    走 /api/card/asset 接口读取，不依赖 StaticFiles 挂载
    （StaticFiles 遇到软链接目录、或线上入口 app 没做 mount 时会 404）。
    """
    rel = os.path.relpath(abs_path, OUTPUTS_DIR).replace(os.sep, "/")
    base_url = _public_base_url(request).rstrip("/")
    return f"{base_url}/api/card/asset?path={quote(rel, safe='')}"


def _resolve_card_dir(title: str, card_id: int) -> Tuple[Optional[str], str]:
    """
    定位单张卡片的独占输出目录 outputs/{标题__card_id}/。

    生成端已改为「每张卡片一个目录」，正文与知识卡片都落在里面：
        outputs/{标题__card_id}/{标题__card_id}.md
        outputs/{标题__card_id}/{标题__card_id}_知识卡片.md

    :return: (目录绝对路径 或 None, 目录名/文件名 stem)
    """
    stem = build_markdown_name(title, card_id)
    card_dir = os.path.join(OUTPUTS_DIR, stem)
    if os.path.isdir(card_dir):
        return card_dir, stem

    # 兜底：标题被改过、或历史上的截断规则不同，按 __{card_id} 后缀扫一遍
    suffix = f"__{card_id}"
    try:
        for name in sorted(os.listdir(OUTPUTS_DIR), reverse=True):
            if name.endswith(suffix) and os.path.isdir(os.path.join(OUTPUTS_DIR, name)):
                return os.path.join(OUTPUTS_DIR, name), name
    except Exception as e:
        print(f"扫描 outputs 目录失败: {e}")

    return None, stem


def _pick_markdown_in_dir(card_dir: str, stem: str, knowledge: bool) -> Optional[str]:
    """
    在卡片目录里挑出正文 / 知识卡片的 md 文件。
    优先按 stem 精确命中，命中不到再按文件名特征兜底扫描。
    """
    exact = os.path.join(card_dir, f"{stem}_知识卡片.md" if knowledge else f"{stem}.md")
    if os.path.isfile(exact):
        return exact

    try:
        for name in sorted(os.listdir(card_dir)):
            if not name.endswith(".md"):
                continue
            if name.endswith("_知识卡片.md") == knowledge:
                return os.path.join(card_dir, name)
    except Exception as e:
        print(f"扫描卡片目录失败 {card_dir}: {e}")
    return None


def _resolve_release_dir(title: str, safe_title: str, stem: str = "") -> Optional[str]:
    """
    定位该任务的 releases 目录。
    M4 现在按 markdown_name（标题__card_id）发布，同时兼容历史上用
    「原始标题」或「净化后标题」建目录的情况。
    """
    tried = []
    for name in (stem, safe_title, title, (title or "").strip()):
        if not name:
            continue
        d = os.path.join(RELEASES_DIR, name)
        tried.append(d)
        if os.path.isdir(d):
            return d

    # 没命中时打印排查信息：实际存在哪些任务目录
    try:
        existing = os.listdir(RELEASES_DIR) if os.path.isdir(RELEASES_DIR) else "<RELEASES_DIR 不存在>"
    except Exception as e:
        existing = f"<读取失败: {e}>"
    return None


@app.get("/api/card/asset", summary="读取 outputs 目录下的图片/静态文件")
def get_card_asset(path: str = Query(..., description="相对于 outputs 目录的路径，例如 conversion/releases/标题/zhihu/cover.png")):
    """
    以普通接口的方式吐出 outputs 目录下的文件（图片、封面等）。
    比 StaticFiles 挂载更可靠：不受软链接、以及线上入口 app 未挂载静态目录的影响。
    """
    rel = (path or "").replace("\\", "/").lstrip("/")
    parts = [p for p in rel.split("/") if p]

    # 防目录穿越
    if not parts or any(p in ("..", ".") for p in parts):
        raise HTTPException(status_code=400, detail="非法路径")

    abs_path = os.path.join(OUTPUTS_DIR, *parts)
    if not os.path.isfile(abs_path):
        print(f"[asset] 文件不存在: {abs_path}")
        raise HTTPException(status_code=404, detail="文件不存在")

    card_dir = parts[2] if len(parts) > 2 and parts[:2] == ["conversion", "releases"] else parts[0]
    card_suffix = re.search(r"__(\d+)$", card_dir)
    if card_suffix:
        card = CardRepository.get_card_status(int(card_suffix.group(1)))
        if not card or card["status"] not in (1, 2):
            raise HTTPException(status_code=404, detail="文件不存在")

    # 注意：不要传 filename，否则会带上 Content-Disposition: attachment 变成下载
    return FileResponse(abs_path, headers={"Cache-Control": "public, max-age=3600"})


@app.get("/api/card-task/{card_id}", summary="查询医学证据卡片 Markdown 内容")
def get_card_content(card_id: int, request: Request):
    """
    根据卡片 ID 从 MySQL 查询，并读取对应的本地医学证据卡片等
    （去除了 Pydantic 模型，直接返回 Dict，FastAPI 会自动转为 JSON）
    """
    connection = None
    try:
        connection = get_db_connection()
        with connection.cursor(cursor=pymysql.cursors.DictCursor) as cursor:
            sql = "SELECT id, title, info FROM evidence_card WHERE id = %s AND status IN (1, 2)"
            cursor.execute(sql, (card_id,))
            card = cursor.fetchone()

        if not card:
            return {"code": 404, "message": f"未找到卡片 ID 为 {card_id} 的记录", "data": None}

        title = card.get("title", "")
        fallback_info = card.get("info", "")

        safe_title = re.sub(r'[\\/:*?"<>|]', '_', title)

        # ===== 卡片正文与知识卡片：outputs/{标题__card_id}/ 目录下 =====
        card_dir, stem = _resolve_card_dir(title, card_id)

        file_path = _pick_markdown_in_dir(card_dir, stem, knowledge=False) if card_dir else None
        knowledge_file_path = _pick_markdown_in_dir(card_dir, stem, knowledge=True) if card_dir else None

        # 兼容旧数据：早期是平铺在 outputs/ 根目录下的
        if not file_path:
            legacy = os.path.join(OUTPUTS_DIR, f"{safe_title}.md")
            file_path = legacy if os.path.isfile(legacy) else None
        if not knowledge_file_path:
            legacy_k = os.path.join(OUTPUTS_DIR, f"{safe_title}_知识卡片.md")
            knowledge_file_path = legacy_k if os.path.isfile(legacy_k) else None

        markdown_content = _read_text(file_path) if file_path else ""
        if not markdown_content:
            if fallback_info:
                markdown_content = f"最终排版文件尚未生成或已丢失，以下为系统生成的初稿内容：\n\n{fallback_info}"
            else:
                markdown_content = "该卡片内容正在生成中..."

        knowledge_markdown = _read_text(knowledge_file_path) if knowledge_file_path else ""
        if not knowledge_markdown:
            knowledge_markdown = "关联的知识卡片文件尚未生成..."

        # ===== 风格转换产物：outputs/conversion/releases/<标题__card_id>/<平台>/ =====
        release_dir = _resolve_release_dir(title, safe_title, stem)

        data = {
            "card_id": str(card["id"]),
            "markdown": markdown_content,
            "knowledge_markdown": knowledge_markdown,
        }

        # 文章类平台：直接平铺成 data.<平台> = article.md 的字符串内容
        for platform in ARTICLE_PLATFORMS:
            p_dir = os.path.join(release_dir, platform) if release_dir else None
            article, cover = "", None
            if p_dir and os.path.isdir(p_dir):
                article = _read_text(os.path.join(p_dir, "article.md"))
                cover_path = os.path.join(p_dir, "cover.png")
                if os.path.isfile(cover_path):
                    cover = _static_url(request, cover_path)
            data[platform] = article or f"{platform} 风格转换文案尚未生成..."
            data[f"{platform}_cover"] = cover

        # xhs（小红书）：caption.txt + tags.txt + page_XX.png
        xhs_dir = os.path.join(release_dir, "xhs") if release_dir else None
        xhs_caption, xhs_tags, xiaohongshu_imgs = "", [], []
        if xhs_dir and os.path.isdir(xhs_dir):
            xhs_caption = _read_text(os.path.join(xhs_dir, "caption.txt"))
            tags_raw = _read_text(os.path.join(xhs_dir, "tags.txt"))
            xhs_tags = [t.strip() for t in re.split(r'[\s,，\n]+', tags_raw) if t.strip()]
            try:
                for fname in sorted(os.listdir(xhs_dir)):
                    if fname.lower().startswith("page_") and fname.lower().endswith(_IMG_EXTS):
                        xiaohongshu_imgs.append(_static_url(request, os.path.join(xhs_dir, fname)))
            except Exception as img_err:
                print(f"读取小红书图片目录失败: {img_err}")
                xiaohongshu_imgs = []

        data["xiaohongshu"] = xhs_caption or "小红书文案尚未生成..."
        data["xiaohongshu_img"] = xiaohongshu_imgs
        data["xiaohongshu_tags"] = xhs_tags

        return {
            "code": 200,
            "message": "success",
            "data": data
        }
    except Exception as e:
        import traceback
        traceback.print_exc()
        return {"code": 500, "message": f"服务器内部错误: {str(e)}", "data": None}
    finally:
        if connection:
            connection.close()


# ============================================================
# 「GEO 内容生成」插件：/mcp 接口（给 DSH 等 harness 用）+ 可选的接口认证
#   不配置 GEO_API_AUTH_ENABLED 时原有接口行为不变；/mcp 始终要求插件 API key。见 geo_plugin/README.md
# ============================================================
from geo_plugin.router import install_geo_plugin  # noqa: E402
install_geo_plugin(app, sys.modules[__name__])

# 启动入口在文件最前面（python3 run_api.py），见顶部注释
