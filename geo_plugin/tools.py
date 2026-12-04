# -*- coding: utf-8 -*-
"""
给模型用的 geo_* 工具。每个工具只做参数整理和结果裁剪，业务全部交给 run_api.py 原有的接口函数（backend.py）。
"""
import asyncio
import re
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple

from starlette.concurrency import run_in_threadpool

from geo_plugin.backend import raise_if_failed
from geo_plugin.directions import FIELD_ORDER, FRESHNESS_VALUES, preset_view
from geo_plugin.mcp_protocol import Tool, ToolError


@dataclass
class ToolContext:
    user_id: str
    backend: Any                       # RunApiBackend
    request: Any                       # 当前 HTTP 请求（读卡片时拼图片地址用）
    store: Callable[[], Any]           # () -> DirectionStore
    presets_and_limit: Callable[[], Tuple[Dict[str, Dict[str, Any]], int]]


FIELD_GUIDE = {
    "code": "执行单元 ID 后缀（字母数字下划线，不能含「__」）；不填按名称自动生成",
    "aliases": "别名数组：用户说别名也能对上这个方向",
    "definition": "方向定义：人群、病理阶段、干预手段的范围。注入选题 Prompt，也是素材相关性审查的依据（必填）",
    "evidence_focus": "证据落点：卡片生成的最高优先级规则，写成「只能围绕…；不得延伸到…」（必填）",
    "core_feature": "核心特征：标题必须体现的特征（建议填）",
    "anchors": "微靶点锚点数组：具体切入点，每个标题选一个不同的锚点，避免一批标题扎堆（至少 3 个，建议 7 个左右）",
    "search_terms": "检索词数组：M1 博查检索 + M2 文献库检索，逐个检索后合并去重（建议 6 个左右）",
    "freshness": f"博查时效：{' / '.join(FRESHNESS_VALUES)}（默认 oneYear）",
    "target_cards": "本次至少出多少张卡；素材驱动出卡不足时由模型出题补齐（默认 10，上限见 max_target_cards）",
    "article_focus": "Word 自动优化的论述中心：简短名词短语（≤12 字、无标点），不是落点那种长句",
}

_BATCH_ID = re.compile(r"^[A-Za-z0-9_\-]{3,64}$")

# 任务结束的状态（与 run_api 的 _STATUS_TEXT 一致）
TERMINAL_STATUSES = ("completed", "completed_empty", "failed", "cancelled")
# geo_wait_task：单次最多等多久。DSH 的工具调用超时是 120 秒（cordis.patch.yml 的 toolCallTimeoutMs），留出余量
WAIT_DEFAULT_SECONDS = 90
WAIT_MAX_SECONDS = 110
WAIT_POLL_SECONDS = 5
_now = time.monotonic      # 测试里替换成假时钟
_sleep = asyncio.sleep


def _direction_arg(args: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """工具参数里的临时方向：{name, config}"""
    if args.get("name") is None and args.get("config") is None:
        return None
    return {"name": args.get("name"), "config": args.get("config")}


def _clip(text: Any, limit: int) -> Any:
    if not isinstance(text, str) or len(text) <= limit:
        return text
    return text[:limit] + f"\n\n……（已截断，原文 {len(text)} 字；要看全文请调大 max_chars）"


def _check_batch(card_batch_id: Any) -> str:
    batch = (card_batch_id or "").strip() if isinstance(card_batch_id, str) else ""
    if not _BATCH_ID.match(batch) or "__" in batch:
        raise ToolError("invalid", "card_batch_id（卡片批次）必填：3–64 位字母、数字、- 或 _，不能含「__」。例如 batch_demo。")
    return batch


# ---------------------------------------------------------------- 工具实现

async def list_directions(args: Dict[str, Any], ctx: ToolContext) -> Any:
    presets, max_cards = ctx.presets_and_limit()
    custom: List[Dict[str, Any]] = []
    custom_note = None
    if args.get("include_custom", True):
        try:
            custom = [{"name": d["name"], "source": "custom", "version": d["version"], "updated_at": d.get("updated_at"),
                       **d["config"]} for d in await run_in_threadpool(ctx.store().list, 50)]
        except Exception as error:  # noqa: BLE001
            custom_note = f"读不到临时方向：{error}"
    return {
        "presets": [preset_view(name, cfg) for name, cfg in presets.items()],
        "custom": custom, **({"custom_note": custom_note} if custom_note else {}),
        "field_guide": FIELD_GUIDE, "field_order": FIELD_ORDER, "max_target_cards": max_cards,
        "how_to_use": "预设方向和临时方向都用名称或别名提交（geo_submit_task 的 direction）。新方向先 geo_preview_direction。",
    }


async def preview_direction(args: Dict[str, Any], ctx: ToolContext) -> Any:
    from geo_plugin.direction_store import preview_direction as preview
    presets, max_cards = ctx.presets_and_limit()
    raw = _direction_arg(args)
    if raw is None:
        raise ToolError("invalid", "需要 name（方向名）和 config（TOPIC_DIRECTIONS 格式的字段）。")
    result = await run_in_threadpool(lambda: preview(raw, store=ctx.store(), presets=presets, max_cards=max_cards))
    if result["ok"]:
        result["next"] = ("把 summary 原样给用户确认。用户同意后调用 geo_submit_task，带上 card_batch_id、"
                          "同样的 name 和 config、以及 confirm_token" + ("、replace=true" if result.get("replaces") else "") + "。")
    else:
        result["next"] = "按 errors 修改后重新预览。"
    return result


async def submit_task(args: Dict[str, Any], ctx: ToolContext) -> Any:
    raw = _direction_arg(args)
    direction = (args.get("direction") or "").strip() if isinstance(args.get("direction"), str) else ""
    keyword = (args.get("keyword") or "").strip() if isinstance(args.get("keyword"), str) else ""
    chosen = [label for label, value in (("direction", direction), ("name/config", raw), ("keyword", keyword)) if value]
    if len(chosen) != 1:
        raise ToolError("invalid", "direction（预设或已存的方向名）、name+config（新的临时方向）、keyword（不带方向的关键词任务）三选一。")
    payload: Dict[str, Any] = {}
    for key in ("target_cards", "max_cards", "topic_id"):
        if args.get(key) is not None:
            payload[key] = args[key]

    if raw is not None:
        from geo_plugin.direction_store import preview_direction as preview
        presets, max_cards = ctx.presets_and_limit()
        check = await run_in_threadpool(lambda: preview(raw, store=ctx.store(), presets=presets, max_cards=max_cards))
        if not check["ok"]:
            raise ToolError("invalid_direction", "临时方向不合格，先按 errors 改好并重新预览。", {"errors": check["errors"]})
        if args.get("confirm_token") != check["confirm_token"]:
            raise ToolError("confirmation_required",
                            "提交临时方向前必须先 geo_preview_direction，把摘要给用户看并得到同意，再带上那次返回的 confirm_token。"
                            "配置改过一个字，确认码就会变，需要重新预览和确认。")
        payload.update({"task_id": _check_batch(args.get("card_batch_id")), "direction_config": raw,
                        "replace_direction": bool(args.get("replace"))})
    elif direction:
        payload.update({"task_id": _check_batch(args.get("card_batch_id")), "direction": direction})
    else:
        payload["keyword"] = keyword
        if args.get("card_batch_id"):
            payload["task_id"] = _check_batch(args.get("card_batch_id"))

    result = raise_if_failed(await run_in_threadpool(ctx.backend.submit, ctx.user_id, payload))
    data = (result or {}).get("data") or {}
    task_id = data.get("task_id")
    batch = data.get("card_batch_id") or payload.get("task_id") or task_id
    result["next"] = (f"等结果：geo_wait_task(task_id=\"{task_id}\")，服务端会等到有新卡片或任务结束再返回"
                      f"（单次最多约 {WAIT_MAX_SECONDS} 秒，没完成就再调一次），不要用 sleep 等命令等待；"
                      f"卡片列表：geo_list_cards(card_batch_id=\"{batch}\")。") if task_id else None
    return result


def _batch_of(task_id: str) -> str:
    """执行单元 ID {卡片批次}__{code} → 卡片批次；不带「__」的就是它自己"""
    return task_id.split("__", 1)[0]


async def _progress(ctx: ToolContext, task_id: str) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """(任务状态 data, 卡片批次下已出的卡片)。方向任务的卡片记在卡片批次下，不在执行单元下。"""
    status = raise_if_failed(await run_in_threadpool(ctx.backend.task_status, task_id))
    cards = raise_if_failed(await run_in_threadpool(ctx.backend.list_cards, _batch_of(task_id)))
    return dict((status or {}).get("data") or {}), list((cards or {}).get("data") or [])


async def task_status(args: Dict[str, Any], ctx: ToolContext) -> Any:
    task_id = (args.get("task_id") or "").strip()
    if not task_id:
        raise ToolError("invalid", "task_id 必填（geo_submit_task 返回的执行单元 ID）。")
    data, cards = await _progress(ctx, task_id)
    data["finished"] = data.get("status") in TERMINAL_STATUSES
    data["card_batch_id"] = _batch_of(task_id)
    data["batch_card_count"] = len(cards)
    if "__" in task_id:
        data["card_count_note"] = "方向任务的卡片记在卡片批次下：出卡数看 batch_card_count（card_count 按执行单元统计，通常是 0）"
    if not data["finished"]:
        data["next"] = f"要等结果用 geo_wait_task(task_id=\"{task_id}\")，不要用 sleep 等命令等待。"
    return {"code": 200, "data": data}


async def wait_task(args: Dict[str, Any], ctx: ToolContext) -> Any:
    """在服务端等：有新卡片或任务结束就立刻返回，最多等 max_wait_seconds。"""
    task_id = (args.get("task_id") or "").strip()
    if not task_id:
        raise ToolError("invalid", "task_id 必填（geo_submit_task 返回的执行单元 ID）。")
    wait = args.get("max_wait_seconds", WAIT_DEFAULT_SECONDS)
    if not isinstance(wait, int) or not 10 <= wait <= WAIT_MAX_SECONDS:
        raise ToolError("invalid", f"max_wait_seconds 是 10–{WAIT_MAX_SECONDS} 的整数。")
    until = args.get("until", "new_card")
    if until not in ("new_card", "finished"):
        raise ToolError("invalid", "until 只能是 new_card（有新卡片或任务结束就返回）或 finished（只在任务结束时返回）。")

    started = _now()
    data, cards = await _progress(ctx, task_id)
    seen = {card.get("id") for card in cards}
    seen.update(args.get("known_card_ids") or [])
    while True:
        new_cards = [card for card in cards if card.get("id") not in seen]
        if data.get("status") in TERMINAL_STATUSES:
            reason = "finished"
            break
        if until == "new_card" and new_cards:
            reason = "new_card"
            break
        if _now() - started + WAIT_POLL_SECONDS > wait:
            reason = "timeout"
            break
        await _sleep(WAIT_POLL_SECONDS)
        data, cards = await _progress(ctx, task_id)

    batch = _batch_of(task_id)
    status_text = data.get("status_text") or data.get("status")
    hints = {
        "finished": f"任务已结束（{status_text}）。卡片列表：geo_list_cards(card_batch_id=\"{batch}\")。"
                    "各平台文章由风格转换另外生成，卡片出来后一般还要 4–8 分钟。",
        "new_card": "有新卡片了，可以先用 geo_get_card 读；要继续等其余卡片，再调一次 geo_wait_task。",
        "timeout": f"还在执行（{status_text}），这段时间没有新卡片。要继续等就再调一次 geo_wait_task；"
                   "用户不想等的话，告诉他稍后问一句进度即可。不要用 sleep 等命令等待。",
    }
    return {
        "task_id": task_id,
        "card_batch_id": batch,
        "status": data.get("status"),
        "status_text": status_text,
        "finished": reason == "finished",
        "reason": reason,
        "waited_seconds": round(_now() - started),
        "batch_card_count": len(cards),
        "new_cards": new_cards[:20],
        "next": hints[reason],
    }


async def my_tasks(args: Dict[str, Any], ctx: ToolContext) -> Any:
    limit = args.get("limit", 20)
    if not isinstance(limit, int) or not 1 <= limit <= 100:
        raise ToolError("invalid", "limit 是 1–100 的整数。")
    return raise_if_failed(await run_in_threadpool(ctx.backend.my_tasks, ctx.user_id, limit))


async def list_cards(args: Dict[str, Any], ctx: ToolContext) -> Any:
    batch = (args.get("card_batch_id") or "").strip()
    if not batch:
        raise ToolError("invalid", "card_batch_id 必填（卡片批次，不是带「__」的执行单元 ID）。")
    if "__" in batch:
        batch = batch.split("__", 1)[0]
    return raise_if_failed(await run_in_threadpool(ctx.backend.list_cards, batch))


async def get_card(args: Dict[str, Any], ctx: ToolContext) -> Any:
    card_id = args.get("card_id")
    if isinstance(card_id, str) and card_id.strip().isdigit():
        card_id = int(card_id.strip())
    if not isinstance(card_id, int) or isinstance(card_id, bool) or card_id <= 0:
        raise ToolError("invalid", "card_id 是正整数（geo_list_cards 返回的 id）。")
    include = args.get("include") or ["markdown"]
    max_chars = args.get("max_chars", 20000)
    if not isinstance(max_chars, int) or not 1000 <= max_chars <= 200000:
        raise ToolError("invalid", "max_chars 是 1000–200000 的整数。")
    result = raise_if_failed(await run_in_threadpool(ctx.backend.get_card, card_id, ctx.request))
    data = dict((result or {}).get("data") or {})
    out: Dict[str, Any] = {"card_id": data.get("card_id")}
    if "markdown" in include:
        out["markdown"] = _clip(data.get("markdown"), max_chars)
    if "knowledge" in include:
        out["knowledge_markdown"] = _clip(data.get("knowledge_markdown"), max_chars)
    if "platforms" in include:
        out["platforms"] = {key: _clip(value, max_chars) for key, value in data.items()
                            if key not in ("card_id", "markdown", "knowledge_markdown")}
    return out


async def regenerate_card(args: Dict[str, Any], ctx: ToolContext) -> Any:
    evidence_id = str(args.get("evidence_id") or "").strip()
    if not evidence_id.isdigit() or evidence_id == "0":
        raise ToolError("invalid", "evidence_id 必填：证据 ID（evidence_info.id），不是卡片 ID。")
    focus = (args.get("evidence_focus") or "").strip() or None
    return raise_if_failed(await run_in_threadpool(ctx.backend.regenerate, evidence_id, focus, args.get("task_name")))


async def stop_task(args: Dict[str, Any], ctx: ToolContext) -> Any:
    task_id = (args.get("task_id") or "").strip()
    if not task_id:
        raise ToolError("invalid", "task_id 必填。")
    return raise_if_failed(await run_in_threadpool(ctx.backend.stop, ctx.user_id, task_id))


async def trace_task(args: Dict[str, Any], ctx: ToolContext) -> Any:
    task_id = (args.get("task_id") or "").strip()
    last = args.get("last", 30)
    if not task_id:
        raise ToolError("invalid", "task_id 必填。")
    if not isinstance(last, int) or not 1 <= last <= 300:
        raise ToolError("invalid", "last 是 1–300 的整数。")
    result = raise_if_failed(await run_in_threadpool(ctx.backend.trace, task_id))
    data = dict((result or {}).get("data") or {})
    events = data.get("events") or []
    data["events"] = events[-last:]
    data["event_total"] = len(events)
    return data


# ---------------------------------------------------------------- 工具清单

_DIRECTION_CONFIG_SCHEMA = {
    "type": "object",
    "description": "TOPIC_DIRECTIONS 一项的字段（见 geo_list_directions 的 field_guide）",
    "properties": {
        "code": {"type": "string"}, "aliases": {"type": "array", "items": {"type": "string"}},
        "definition": {"type": "string"}, "evidence_focus": {"type": "string"}, "core_feature": {"type": "string"},
        "anchors": {"type": "array", "items": {"type": "string"}}, "search_terms": {"type": "array", "items": {"type": "string"}},
        "freshness": {"type": "string", "enum": FRESHNESS_VALUES}, "target_cards": {"type": "integer", "minimum": 0},
        "article_focus": {"type": "string"},
    },
    "required": ["definition", "evidence_focus", "anchors", "search_terms"],
    "additionalProperties": False,
}

TOOLS: List[Tool] = [
    Tool("geo_list_directions", "列出选题方向",
         "列出 config.TOPIC_DIRECTIONS 里的预设方向和已存的临时方向（全部字段），以及每个字段的写法说明 field_guide。",
         {"type": "object", "properties": {"include_custom": {"type": "boolean"}}, "additionalProperties": False},
         list_directions, read_only=True),
    Tool("geo_preview_direction", "预览临时选题方向",
         "按 TOPIC_DIRECTIONS 的格式校验一个新方向，不保存。返回 errors / warnings、给用户确认的 summary、"
         "可粘进 config.py 的 python_snippet，以及提交要用的 confirm_token。",
         {"type": "object", "properties": {"name": {"type": "string", "description": "方向名称（不能和预设方向重名）"},
                                           "config": _DIRECTION_CONFIG_SCHEMA},
          "required": ["name", "config"], "additionalProperties": False},
         preview_direction, read_only=True),
    Tool("geo_submit_task", "提交生成任务",
         "提交一批卡片生成任务（会写入卡片库并消耗模型额度，须用户同意）。三选一：direction（预设或已存方向的名称/别名）、"
         "name+config+confirm_token（经用户确认的新临时方向）、keyword（不带方向的关键词任务）。方向任务必须给 card_batch_id。",
         {"type": "object", "properties": {
             "card_batch_id": {"type": "string", "description": "卡片批次，如 batch_demo；不能含「__」"},
             "direction": {"type": "string"}, "name": {"type": "string"}, "config": _DIRECTION_CONFIG_SCHEMA,
             "confirm_token": {"type": "string", "description": "geo_preview_direction 返回的确认码"},
             "replace": {"type": "boolean", "description": "替换同名、内容不同的临时方向"},
             "keyword": {"type": "string"}, "target_cards": {"type": "integer", "minimum": 0},
             "max_cards": {"type": "integer", "minimum": 1,
                           "description": "本次提交最多生成多少张成功卡片；不传则不限。用户要求只出N张时同时传target_cards=N和max_cards=N"},
             "topic_id": {"type": "integer", "description": "指定证据专区 ID，不传自动匹配"}},
          "additionalProperties": False},
         submit_task),
    Tool("geo_task_status", "查询任务进度",
         "按执行单元 task_id 立刻查一次状态和已出卡数（batch_card_count 是卡片批次下的卡片数）。要等结果请用 geo_wait_task。",
         {"type": "object", "properties": {"task_id": {"type": "string"}}, "required": ["task_id"], "additionalProperties": False},
         task_status, read_only=True),
    Tool("geo_wait_task", "等待任务进展",
         "提交任务后用它等结果，代替 sleep：服务端每 5 秒查一次，有新卡片（until=new_card，默认）或任务结束就立刻返回，"
         f"最多等 max_wait_seconds 秒（默认 {WAIT_DEFAULT_SECONDS}，上限 {WAIT_MAX_SECONDS}）。返回 reason=timeout 说明还在跑，可以再调一次。",
         {"type": "object", "properties": {
             "task_id": {"type": "string", "description": "geo_submit_task 返回的执行单元 ID"},
             "max_wait_seconds": {"type": "integer", "minimum": 10, "maximum": WAIT_MAX_SECONDS},
             "until": {"type": "string", "enum": ["new_card", "finished"],
                       "description": "new_card：有新卡片或任务结束就返回；finished：只在任务结束时返回"},
             "known_card_ids": {"type": "array", "items": {"type": "integer"},
                                "description": "已经告诉过用户的卡片 ID，这些不算新卡片"}},
          "required": ["task_id"], "additionalProperties": False},
         wait_task, read_only=True),
    Tool("geo_my_tasks", "我的任务", "当前用户的任务：执行中（带进度）和已结束。",
         {"type": "object", "properties": {"limit": {"type": "integer", "minimum": 1, "maximum": 100}}, "additionalProperties": False},
         my_tasks, read_only=True),
    Tool("geo_list_cards", "列出批次卡片", "按卡片批次列出已生成、已落 Markdown 的卡片（id、标题、质检分、时间）。",
         {"type": "object", "properties": {"card_batch_id": {"type": "string"}}, "required": ["card_batch_id"], "additionalProperties": False},
         list_cards, read_only=True),
    Tool("geo_get_card", "读取卡片", "读取卡片 Markdown；include 加 knowledge 读知识卡，加 platforms 读各平台文章（公众号、知乎、小红书等）。",
         {"type": "object", "properties": {
             "card_id": {"type": "integer"},
             "include": {"type": "array", "items": {"type": "string", "enum": ["markdown", "knowledge", "platforms"]}},
             "max_chars": {"type": "integer", "minimum": 1000, "maximum": 200000}},
          "required": ["card_id"], "additionalProperties": False},
         get_card, read_only=True),
    Tool("geo_regenerate_card", "重新生成卡片",
         "按证据 ID（evidence_info.id，不是卡片 ID）原地重新生成一张卡，可给新的证据落点。须用户同意。",
         {"type": "object", "properties": {"evidence_id": {"type": "string"}, "evidence_focus": {"type": "string"},
                                           "task_name": {"type": "string"}},
          "required": ["evidence_id"], "additionalProperties": False},
         regenerate_card),
    Tool("geo_stop_task", "停止任务", "停止一个正在执行的任务（已出的卡片保留）。须用户同意。",
         {"type": "object", "properties": {"task_id": {"type": "string"}}, "required": ["task_id"], "additionalProperties": False},
         stop_task),
    Tool("geo_trace_task", "任务执行轨迹", "看任务最近的执行日志（采集、挖掘、出题、生成、质检各步）。",
         {"type": "object", "properties": {"task_id": {"type": "string"}, "last": {"type": "integer", "minimum": 1, "maximum": 300}},
          "required": ["task_id"], "additionalProperties": False},
         trace_task, read_only=True),
]
