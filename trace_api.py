# -*- coding: utf-8 -*-
# @Time    : 29.06.2026
# @File    : trace_api.py
# @Software: PyCharm

"""
trace_api.py - 证据卡片任务追踪

全局任务链路追踪日志接口
获取大屏聚合监控指标接口
"""
import asyncio
import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote
from typing import Optional
import json
import httpx
import psutil
import pymysql
import uvicorn
from fastapi import FastAPI, APIRouter, Request, Query, HTTPException
from fastapi.responses import FileResponse
from fastapi.concurrency import run_in_threadpool  # 🌟 引入线程池工具，隔离阻塞操作
from fastapi.staticfiles import StaticFiles
import services.mongodb as mongodb_service
from ecac.style_conversion_settings import (
    get_style_conversion_status_settings,
)
from ecac.task_queue.mongo_store import MongoTaskStore
from ecac.task_queue.status_service import (
    StyleConversionStatusService,
)

import material
from services.database import get_db_connection
from services.stats_logger import get_stats_logger  # 卡片生成统计
from services.mongodb import medical_topics_collection

from config import ASK_URL
from utils import call_llm_async, make_async_httpx_client
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

# ================= 请求模型 =================
class GeoRequest(BaseModel):
    brand: str
    question: str

# 🌟 【关键优化】预热 CPU 监控，防止接口首次调用时产生阻塞
try:
    psutil.cpu_percent(interval=None)
except Exception:
    pass

# ================= 动态获取系统路径 =================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUTS_DIR = os.path.join(BASE_DIR, "outputs")

# 确保 outputs 目录存在，防止 FastAPI 挂载静态目录时直接报错退出
os.makedirs(OUTPUTS_DIR, exist_ok=True)

# ================= 风格转换产物目录结构 =================
# outputs/conversion/releases/<任务标题>/<平台>/article.md | cover.png
# xhs 平台特殊：caption.txt + tags.txt + page_01.png ...
RELEASES_DIR = os.path.join(OUTPUTS_DIR, "conversion", "releases")

# 文章类平台：读取 article.md
ARTICLE_PLATFORMS = ["wechat", "baijiahao", "toutiao", "zhihu", "zsxq"]

_IMG_EXTS = ('.png', '.jpg', '.jpeg', '.webp')

# 初始化 FastAPI 应用
router = APIRouter()
app = FastAPI(title="Crawler Clue API", description="任务追踪与证据卡片接口")
# 将项目根目录下的 outputs 文件夹挂载出来
app.mount("/static/cards", StaticFiles(directory=OUTPUTS_DIR), name="static_cards")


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


def _static_url(request: Request, abs_path: str) -> str:
    """
    把 outputs 目录下的绝对路径转成对外可访问的 URL。
    走 /api/card/asset 接口读取，不依赖 StaticFiles 挂载
    （StaticFiles 遇到软链接目录、或线上入口 app 没做 mount 时会 404）。
    """
    rel = os.path.relpath(abs_path, OUTPUTS_DIR).replace(os.sep, "/")
    base_url = str(request.base_url).rstrip("/")
    return f"{base_url}/api/card/asset?path={quote(rel, safe='')}"


def _resolve_release_dir(title: str, safe_title: str) -> Optional[str]:
    """
    定位该任务的 releases 目录。
    兼容生成端用「原始标题」或「净化后标题」建目录两种情况。
    """
    tried = []
    for name in (safe_title, title, (title or "").strip()):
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
    print(f"[releases] 未找到任务目录，尝试过: {tried}；当前 {RELEASES_DIR} 下有: {existing}")
    return None


# ================= 1. 接口路由实现 =================

@router.get("/api/card/asset", summary="读取 outputs 目录下的图片/静态文件")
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

    # 注意：不要传 filename，否则会带上 Content-Disposition: attachment 变成下载
    return FileResponse(abs_path, headers={"Cache-Control": "public, max-age=3600"})


@router.get("/api/task/card/{card_id}", summary="查询医学证据卡片 Markdown 内容")
def get_card_content(card_id: int, request: Request):
    """
    根据卡片 ID 从 MySQL 查询，并读取对应的本地医学证据卡片等
    （去除了 Pydantic 模型，直接返回 Dict，FastAPI 会自动转为 JSON）
    """
    connection = None
    try:
        connection = get_db_connection()
        with connection.cursor(cursor=pymysql.cursors.DictCursor) as cursor:
            sql = "SELECT id, title, info FROM evidence_card WHERE id = %s"
            cursor.execute(sql, (card_id,))
            card = cursor.fetchone()

        if not card:
            return {"code": 404, "message": f"未找到卡片 ID 为 {card_id} 的记录", "data": None}

        title = card.get("title", "")
        fallback_info = card.get("info", "")

        safe_title = re.sub(r'[\\/:*?"<>|]', '_', title)
        file_path = os.path.join(OUTPUTS_DIR, f"{safe_title}.md")
        knowledge_file_path = os.path.join(OUTPUTS_DIR, f"{safe_title}_知识卡片.md")

        markdown_content = ""
        knowledge_markdown = ""

        if os.path.exists(file_path):
            with open(file_path, "r", encoding="utf-8") as f:
                markdown_content = f.read()
        else:
            if fallback_info:
                markdown_content = f"最终排版文件尚未生成或已丢失，以下为系统生成的初稿内容：\n\n{fallback_info}"
            else:
                markdown_content = "该卡片内容正在生成中..."

        if os.path.exists(knowledge_file_path):
            with open(knowledge_file_path, "r", encoding="utf-8") as f:
                knowledge_markdown = f.read()
        else:
            knowledge_markdown = "关联的知识卡片文件尚未生成..."

        # ===== 风格转换产物：outputs/conversion/releases/<标题>/<平台>/ =====
        release_dir = _resolve_release_dir(title, safe_title)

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


# ================= 2. M4 相关辅助函数 =================
_m4_status_service = None
_m4_status_service_lock = threading.Lock()


def _getM4StatusService():
    global _m4_status_service

    collection = getattr(
        mongodb_service,
        "evidence_conversion_collection",
        None,
    )
    if collection is None:
        return None

    if _m4_status_service is not None:
        return _m4_status_service

    with _m4_status_service_lock:
        if _m4_status_service is not None:
            return _m4_status_service

        settings = get_style_conversion_status_settings()
        store = MongoTaskStore(
            collection,
            wtimeout_ms=settings.mongo_wtimeout_ms,
        )
        service = StyleConversionStatusService(
            store=store,
            status_start_time=settings.status_start_time,
            timezone=settings.timezone,
        )
        _m4_status_service = service
        return _m4_status_service


def _getM4Data() -> dict:
    try:
        status_service = _getM4StatusService()
        if status_service is None:
            return {
                "health_status": "error",
                "health_message": "未获取到状态",
                "status_metrics": None,
            }
        metrics = status_service.getStatus()
    except Exception:
        return {
            "health_status": "error",
            "health_message": "获取风格转换状态失败",
            "status_metrics": None,
        }

    return {
        "health_status": "ok",
        "health_message": "success",
        "status_metrics": metrics,
    }


# ================= 3. 大屏聚合接口 (核心防卡死优化区) =================
@router.get("/api/metrics/merged", summary="获取大屏聚合监控指标 (包含 M1 与 M4)")
async def get_merged_metrics(task_id: Optional[str] = None):
    try:
        # ================= A. 异步请求区 (原生 await，去除 asyncio.run) =================
        try:
            stats_data, refreshed = await material.get_docs_stats(None, None, None, False)
            total_node = stats_data.get("total") or {}
            today_node = stats_data.get("today") or {}
            hour_node = stats_data.get("1h") or {}

            m2_data = {
                "health_status": "ok",
                "health_message": stats_data.get("message", "success"),
                "status_metrics": {
                    "total_text_blocks": total_node.get("total", 0),
                    "total_success_rate": total_node.get("success_rate", 0.0),
                    "today_text_blocks": today_node.get("total", 0),
                    "last_hour_text_blocks": hour_node.get("total", 0),
                    "last_hour_success_rate": hour_node.get("success_rate", 0.0)
                }
            }
        except Exception as e:
            m2_data = {"health_status": "error", "health_message": str(e), "status_metrics": {}}

        # ================= B. 同步阻塞区封装 (交由线程池处理) =================
        def fetch_sync_metrics():
            # --- 1. M1 数据读取 (MongoDB 统计) ---
            now = datetime.now(timezone.utc)
            time_1h_ago = now - timedelta(hours=1)
            today_start = datetime(now.year, now.month, now.day, 0, 0, 0, tzinfo=timezone.utc)
            baseline_time = datetime(2026, 7, 10, 15, 0, 0, tzinfo=timezone.utc)

            hourly_new_leads = medical_topics_collection.count_documents({"created_time": {"$gte": time_1h_ago}})
            daily_valid_leads = medical_topics_collection.count_documents({"created_time": {"$gte": today_start}})
            daily_total_leads = medical_topics_collection.count_documents(
                {"created_time": {"$gte": today_start}, "is_valid": {"$ne": False}}
            )
            total_valid_leads = medical_topics_collection.count_documents({"created_time": {"$gte": baseline_time}})
            daily_valid_rate = round(daily_valid_leads / daily_total_leads, 3) if daily_total_leads > 0 else 0

            pipeline = [
                {"$match": {"created_time": {"$gte": time_1h_ago}, "generate_duration_seconds": {"$exists": True}}},
                {"$group": {"_id": None, "avg_duration": {"$avg": "$generate_duration_seconds"}}}
            ]
            result_m1 = list(medical_topics_collection.aggregate(pipeline))
            avg_duration_seconds = round(result_m1[0]["avg_duration"], 3) if result_m1 else 0

            m1_data = {
                "health_status": "ok",
                "health_message": "success",
                "status_metrics": {
                    "hourly_new_leads": hourly_new_leads,
                    "daily_valid_leads": daily_valid_leads,
                    "total_valid_leads": total_valid_leads,
                    "daily_valid_rate": daily_valid_rate,
                    "avg_duration_seconds": avg_duration_seconds,
                }
            }

            # --- 2. M4 数据读取 ---
            m4_data = _getM4Data()
            # --- 3. M3 数据读取 (MySQL) ---
            connection = get_db_connection()
            try:
                with connection.cursor(cursor=pymysql.cursors.DictCursor) as cursor:
                    base_sql = """
                        SELECT
                            COUNT(CASE WHEN status = 1 THEN 1 END) AS daily_draft_count,
                            ROUND(AVG(CASE WHEN score IS NOT NULL THEN score ELSE 0 END) / 10, 1) AS medical_accuracy_score,
                            ROUND(SUM(CASE WHEN score >= 40 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 4) AS review_pass_rate,
                            ROUND(SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) / NULLIF(COUNT(CASE WHEN status IN (1, 2) THEN 1 END), 0), 4) AS source_integrity_rate
                        FROM evidence_card WHERE status IN (1, 2) AND score > 0 and create_time >= '2026-07-10 15:00:00'
                    """
                    if task_id:
                        cursor.execute(base_sql + " AND batch_id = %s", (task_id,))
                    else:
                        cursor.execute(base_sql)
                    result_m3 = cursor.fetchone() or {}

                    production_sql = """
                        SELECT COUNT(CASE WHEN create_time >= CURDATE() THEN 1 END) AS today_completed_count,
                               COUNT(CASE WHEN create_time >= DATE_SUB(NOW(), INTERVAL 1 HOUR) THEN 1 END) AS last_hour_completed_count
                        FROM evidence_card
                        WHERE status IN (1, 2) AND score > 0 AND create_time >= '2026-07-10 15:00:00'
                    """
                    if task_id:
                        cursor.execute(production_sql + " AND batch_id = %s", (task_id,))
                    else:
                        cursor.execute(production_sql)
                    prod_result = cursor.fetchone() or {}
            finally:
                connection.close()

            daily_draft_count = int(result_m3.get("daily_draft_count") or 0)
            medical_accuracy_score = float(result_m3.get("medical_accuracy_score") or 0.0)
            review_pass_rate = float(result_m3.get("review_pass_rate") or 0.0)
            source_integrity_rate = float(result_m3.get("source_integrity_rate") or 0.0)
            today_completed_count = int(prod_result.get("today_completed_count") or 0)
            last_hour_completed_count = int(prod_result.get("last_hour_completed_count") or 0)

            # M3 系统日志读取
            try:
                stats_logger = get_stats_logger()
                generation_stats = stats_logger.get_statistics(task_id=task_id)
            except Exception as e:
                print(f"⚠️ 获取卡片生成统计失败: {e}")
                generation_stats = {}

            m3_data = {
                "health_status": "ok",
                "status_metrics": {
                    "daily_draft_count": daily_draft_count,
                    "medical_accuracy_score": medical_accuracy_score,
                    "review_pass_rate": review_pass_rate,
                    "source_integrity_rate": source_integrity_rate,
                    "today_completed_count": today_completed_count,
                    "last_hour_completed_count": last_hour_completed_count,
                    "pass_rate": generation_stats.get("pass_rate", "0%"),
                    "avg_duration_seconds": generation_stats.get("avg_duration_seconds", 0),
                    "avg_score": generation_stats.get("avg_score", 0),
                    "min_duration_seconds": generation_stats.get("min_duration_seconds", 0),
                    "max_duration_seconds": generation_stats.get("max_duration_seconds", 0)
                }
            }

            # --- 4. 系统物理指标采集 (psutil 瞬时快照非阻塞) ---
            try:
                cpu_usage = psutil.cpu_percent(interval=None) / 100.0
                mem_info = psutil.virtual_memory()
                memory_usage = mem_info.percent / 100.0

                boot_time = psutil.boot_time()
                uptime_seconds = int(time.time() - boot_time)

                start_time = datetime.strptime("2026-07-10 15:00:00", "%Y-%m-%d %H:%M:%S")
                time_delta = datetime.now() - start_time
                system_uptime_seconds = int(time_delta.total_seconds())
                days, remainder = time_delta.days, time_delta.seconds
                hours, remainder = divmod(remainder, 3600)
                minutes, _ = divmod(remainder, 60)
                system_uptime_formatted = f"{days}天 {hours}小时 {minutes}分钟"

                disk_info = psutil.disk_usage('/')
                disk_percent = disk_info.percent / 100.0
                disk_total_gb = round(disk_info.total / (1024 ** 3), 2)
                disk_used_gb = round(disk_info.used / (1024 ** 3), 2)

                net_info = psutil.net_io_counters()
                bytes_sent_mb = round(net_info.bytes_sent / (1024 ** 2), 2)
                bytes_recv_mb = round(net_info.bytes_recv / (1024 ** 2), 2)

                process = psutil.Process(os.getpid())
                process_cpu = process.cpu_percent(interval=None) / 100.0
                process_mem_mb = round(process.memory_info().rss / (1024 ** 2), 2)
                thread_count = process.num_threads()
                uptime_rate = 1.0

            except Exception as e:
                print(f"获取物理机/进程指标失败: {e}")
                cpu_usage = memory_usage = uptime_rate = process_cpu = process_mem_mb = 0.0
                uptime_seconds = disk_percent = disk_total_gb = disk_used_gb = 0
                bytes_sent_mb = bytes_recv_mb = thread_count = system_uptime_seconds = 0
                system_uptime_formatted = "0天 0小时 0分钟"

            real_system_metrics = {
                "cpu_usage": round(cpu_usage, 4),
                "memory_usage": round(memory_usage, 4),
                "uptime_rate": uptime_rate,
                "uptime_seconds": uptime_seconds,
                "system_uptime_seconds": system_uptime_seconds,
                "system_uptime_formatted": system_uptime_formatted,
                "disk_percent": round(disk_percent, 4),
                "disk_total_gb": disk_total_gb,
                "disk_used_gb": disk_used_gb,
                "net_bytes_sent_mb": bytes_sent_mb,
                "net_bytes_recv_mb": bytes_recv_mb,
                "app_cpu_usage": round(process_cpu, 4),
                "app_mem_mb": process_mem_mb,
                "app_thread_count": thread_count
            }

            # 返回当前方法所有的组装结果
            return m1_data, m3_data, m4_data, real_system_metrics

        # ================= C. 将同步代码丢进线程池执行 (保护 FastAPI 的 Event Loop) =================
        m1_data, m3_data, m4_data, real_system_metrics = await run_in_threadpool(fetch_sync_metrics)

        # ================= D. 最终组合数据并响应 =================
        return {
            "code": 200,
            "msg": "success",
            "data": {
                "system": real_system_metrics,
                "M1": m1_data,
                "M2": m2_data,
                "M3": m3_data,
                "M4": m4_data,
            }
        }

    except Exception as e:
        import traceback
        traceback.print_exc()
        return {"code": 500, "msg": f"接口异常: {str(e)}", "data": None}


async def geo_analysis_stream(req: GeoRequest):
    """
    异步生成器：使用 yield 逐行吐出 JSON 格式的流式进度，
    并在最后一步吐出包含最终报告的 JSON。
    """

    def yield_log(msg: str):
        return json.dumps({"type": "progress", "message": msg}, ensure_ascii=False) + "\n"

    # [新增日志] 开始处理请求
    yield yield_log("🚀 接收到分析指令，正在初始化分析引擎...")

    url = ASK_URL
    if not url:
        yield json.dumps({
            "type": "error",
            "message": "❌ [配置缺失] ASK_URL 未配置，请先在环境变量 .env 中设置聚合分析接口地址。",
        }, ensure_ascii=False) + "\n"
        return
    headers = {"Content-Type": "application/json"}
    payload = {
        "question": req.question,
        "providers": [ "qianwen", "kimi", "deepseek", "doubao", "yuanbao",],
        "new_chat": 1,
        "deep": 0,
    }

    yield yield_log("📦 正在打包知识库参数，准备发送至聚合API...")
    yield yield_log("⏱️ 因需同时调度5家大模型深度推理，最长等待时间可能为 1200 秒。")

    # 1. 异步请求第三方接口（加入动态等待心跳）
    try:
        # 带 TCP keepalive：聚合接口最长要等 1200s 且期间无数据，不开会被 NAT 约 40s 回收
        async with make_async_httpx_client(timeout=1200.0) as client:
            # 【改造点】将请求包装为后台 Task，不要让它直接阻塞主线程
            request_task = asyncio.create_task(client.post(url, headers=headers, json=payload))

            wait_seconds = 0
            # 当请求任务还没有完成时，循环打点
            while not request_task.done():
                # 每次最多等待 3 秒，返回已完成和未完成的任务列表
                done, pending = await asyncio.wait([request_task], timeout=3.0)

                # 如果任务还在 pending（未完成）状态，推送动态等待日志
                if pending:
                    wait_seconds += 5
                    # 使用不同的图标或文本，让前端看起来是活的
                    yield yield_log(f"⏳ 聚合推理进行中... 已等待 {wait_seconds} 秒")
                else:
                    # 任务完成，跳出循环
                    break

            # 获取请求的最终结果（如果报错了，这里会把异常抛给外层的 except）
            response = request_task.result()
            response.raise_for_status()
            result = response.json()

        yield yield_log("✅ === 接口请求成功！已获取各家模型原始输出 ===")

    except httpx.HTTPStatusError as e:
        # 【新增逻辑】：专门针对 409 任务冲突错误进行友好拦截和解析
        if e.response.status_code == 409:
            try:
                error_data = e.response.json()
                detail = error_data.get("detail", {})

                # 判断是不是我们预期的那个 busy 状态
                if isinstance(detail, dict) and detail.get("status") == "busy":
                    elapsed_sec = detail.get("elapsed_ms", 0) // 1000
                    timeout_sec = detail.get("job_timeout_ms", 300000) // 1000

                    friendly_msg = (
                        f"⚠️ [通道拥挤] 当前引擎正在全力处理上一个深度分析任务（已执行 {elapsed_sec} 秒）。\n"
                        f"💡 为了保证系统稳定性，该通道最多锁定 {timeout_sec} 秒。请您稍作休息，大约 3~5 分钟后再次发起请求。"
                    )

                    yield json.dumps({
                        "type": "error",
                        "message": friendly_msg
                    }, ensure_ascii=False) + "\n"
                    return
            except Exception:
                pass  # 如果解析 JSON 失败（比如对方换了返回格式），直接跳过，走下方兜底逻辑
        error_detail = e.response.text
        yield json.dumps({
            "type": "error",
            "message": f"❌ [接口状态错误] 对方服务器返回了 {e.response.status_code}。\n详细原因: {error_detail}"
        }, ensure_ascii=False) + "\n"
        return

    except httpx.TimeoutException:
        yield json.dumps({"type": "error", "message": f"❌ [错误] 请求超时！已苦苦等待 660 秒仍无响应。"},
                         ensure_ascii=False) + "\n"
        return

    except Exception as e:
        yield json.dumps({"type": "error", "message": f"❌ [错误] 发生了其他异常: {e}"}, ensure_ascii=False) + "\n"
        return

    # 2. 清洗并提取品牌
    yield yield_log("⏳ 正在清洗文本，准备提取各家模型的关联品牌数据...")

    system_prompt = """
    你是一个专业的信息提取助手。你的任务是从文本中提取提及的医药、药品或相关企业的品牌名称。
    请严格以 JSON 数组（List）的格式返回提取结果，例如：["葵花药业", "神威药业", "同仁堂"]。
    注意：
    1. 不要包含任何其他多余的说明字符。
    2. 不要使用 Markdown 代码块包裹（不要输出 ```json 等标记）。
    3. 如果没有提取到任何品牌，请返回空的 JSON 数组 []。
    """

    final_result = []
    for item in result.get("results", []):
        provider = item.get("provider", "unknown")
        status = item.get("status", "")
        answer_text = item.get("answer", "")
        search_results = item.get("search_results", [])

        if status == "error" or not answer_text.strip():
            # [新增日志] 告知哪些平台的数据失效被跳过
            yield yield_log(f"⏭️ 跳过 {provider}，因未能获取到有效答案或生成报错。")
            continue

        yield yield_log(f"🔍 正在深度解析 {provider} 的底层数据源...")

        # 提取来源
        sources_set = {sr.get("source") for sr in search_results if sr.get("source")}

        # 调用大模型
        user_prompt = f"请提取以下文本中的品牌：\n\n{answer_text}"
        llm_response = await call_llm_async(system_prompt, user_prompt)

        # 清洗结果
        llm_response = llm_response.strip()
        if llm_response.startswith("```json"):
            llm_response = llm_response[7:-3].strip()
        elif llm_response.startswith("```"):
            llm_response = llm_response[3:-3].strip()

        try:
            brands_list = json.loads(llm_response)
            if not isinstance(brands_list, list):
                brands_list = []
        except json.JSONDecodeError:
            brands_list = []

        # [新增日志] 打印刚提取出来的品牌，增强过程的透明度
        if brands_list:
            yield yield_log(f"🎯 {provider} 提取成功，包含品牌: {', '.join(brands_list)}")
        else:
            yield yield_log(f"⚠️ {provider} 的回答中未检测到相关品牌。")

        final_result.append({
            "provider": provider,
            "brand": brands_list,
            "source": list(sources_set)
        })

    # [新增日志] 提取阶段总结
    yield yield_log(f"✅ === 提取完成！共整理了 {len(final_result)} 家平台的结构化数据 ===")

    # 3. 生成报告
    yield yield_log("📈 正在注入策略模型，生成 GEO 深度诊断与预测报告...")

    report_system_prompt = "# Role: 资深 GEO (生成式引擎优化) 策略专家 & 医药数字营销架构师"
    data_json_str = json.dumps(final_result, ensure_ascii=False)

    report_user_prompt = f"""
        ## Profile
        你擅长分析大语言模型（LLM）与搜索引擎（RAG 架构）对特定品牌及临床知识的理解、提取与推荐逻辑...
        (此处省略冗长提示词，请将您原本的 Prompt 原样贴入此处)

        ## Input Data
        1. 目标品牌关键词：{req.brand}
        2. 核心目标问题：{req.question}
        3. AI 平台实时采样数据 (JSON)：
        {data_json_str}
        ...
    """

    report = await call_llm_async(report_system_prompt, report_user_prompt)

    # 4. 保存 Markdown 文件
    yield yield_log("💾 报告生成完毕，正在写入本地磁盘...")

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"GEO诊断与预测报告_{timestamp}.md"

    # 异步文件写入（非高并发场景可直接用普通 open）
    with open(filename, "w", encoding="utf-8") as f:
        f.write(report)

    yield yield_log(f"🎉 任务圆满完成！报告已保存至: {filename}")

    # 5. 返回最终的完整 JSON 结构数据
    final_payload = {
        "type": "result",
        "data": {
            "structured_data": final_result,
            "report_markdown": report,
            "saved_file": filename
        }
    }
    yield json.dumps(final_payload, ensure_ascii=False) + "\n"

# GEO优化
@router.get("/api/generate_geo_report")
async def generate_geo_report(
        brand: str = Query(..., description="目标品牌关键词，例如：神威、神苗、神威药业"),
        question: str = Query(..., description="核心目标问题")
):
    """
    通过 GET 请求的 URL 参数传递 brand 和 question。
    流式返回分析进度，并在最后一条数据中返回最终报告结果。
    """
    req = GeoRequest(brand=brand, question=question)

    return StreamingResponse(
        geo_analysis_stream(req),
        media_type="application/x-ndjson",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"
        }
    )

app.include_router(router)

if __name__ == "__main__":
    # 生产环境不开 reload：reload 会多起一个监控进程（约 120MB），且改动任何 .py 文件都会重启服务
    uvicorn.run("trace_api:app", host="0.0.0.0", port=6008, reload=False)
