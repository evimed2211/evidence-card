# -*- coding: utf-8 -*-
"""
文件：services/card_creator_service.py
证据卡片初稿生成服务（并发优化版 + 内容完整性审查内联）
"""
import json
import asyncio
import operator
import random
import re
import time as _time
import weakref
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Optional, Dict, Any, List, Tuple, Awaitable
from tenacity import retry, stop_after_attempt, wait_fixed, retry_if_result

from services.dao import CARD_PENDING_QUALITY, CardRepository, EvidenceCardDAO, TopicRepository
from services.trace_logger import log_trace, SYSTEM_CARD
from utils import call_llm_async, extract_json_array_from_text, make_async_openai_client, vector_4b_batch
import services.evidence_card_prompts as prompt
from loggers import logger
from services.evimed_api import DEFAULT_TIMEOUT as EVIDENCE_API_TIMEOUT
from services.evimed_api import get_evidence, get_paper_infos, get_evidence_for_zhuanti
from services.citation import format_citation
from openai import AsyncOpenAI
from openai import (
    APIStatusError,
    APITimeoutError,
    APIConnectionError,
    RateLimitError,
    InternalServerError,
)
from config import (
    LLM_API_KEY, LLM_BASE_URL, LLM_MODEL_DEFAULT,
    LLM_TIMEOUT_SECONDS, LLM_MAX_RETRIES, LLM_RETRY_BASE_DELAY, LLM_MAX_CONCURRENCY,
    CARD_INCOMPLETE_ACTION, LLM_CARD_BUDGET_SECONDS,
    LLM_CARD_CORE_THINKING,
    LLM_CARD_EVIDENCE_RERANK,
    LLM_CARD_QUESTION_MODEL, LLM_CARD_QUESTION_THINKING,
    LLM_CARD_RESEARCH_PER_SOURCE,
    LLM_CARD_RESEARCH_ZH_PER_SOURCE,
    LLM_CARD_RESEARCH_EN_PER_SOURCE,
)


# =========================================================
# 大模型调用：限流 + 可见重试
# =========================================================
# 背景：测试环境和线上共用同一个 API key 时，一张卡片会并发打 7 个请求，
# 再乘以 M3_WORKERS 个并行卡片，很容易把上游打到排队，表现就是
#   openai.APITimeoutError: Request timed out
# 原来的代码超时后直接 `return None`，这一个模块的内容就空了，
# 但卡片照样落库 —— 用户看到的是「内容缺一块的卡片」，而不是一次失败重试。
#
# 这里做三件事：
#   1. 信号量限制同时在飞的请求数，从源头少制造超时
#   2. 超时/限流/5xx 自动重试，指数退避 + 随机抖动
#   3. 每次重试都打日志、写 trace，不静默

# 信号量必须按事件循环隔离：本服务会为每张卡片 new_event_loop()，
# 跨循环复用 asyncio 原语会直接报 "attached to a different loop"。
# 用 WeakKeyDictionary，循环被回收时条目自动消失，不会泄漏。
_LLM_SEMAPHORES: "weakref.WeakKeyDictionary" = weakref.WeakKeyDictionary()

# 这些错误重试有意义：都是「上游忙 / 网络抖」，换个时间点大概率能成。
# 参数错误、鉴权失败之类重试多少次都一样，不在此列。
_LLM_RETRIABLE_ERRORS = (
    APITimeoutError,
    APIConnectionError,
    RateLimitError,
    InternalServerError,
)


@dataclass(frozen=True)
class _ModuleFailure:
    reason: str
    retryable: bool


class CardGenerationFailure(Exception):
    def __init__(self, reason: str, *, retryable: bool, incomplete_card_id: int = 0):
        super().__init__(reason)
        self.retryable = retryable
        self.incomplete_card_id = incomplete_card_id


@dataclass
class _LLMRound:
    client: Optional[AsyncOpenAI] = None


_CARD_LLM_DEADLINE: ContextVar[Optional[float]] = ContextVar("card_llm_deadline", default=None)
_LLM_ROUND: ContextVar[_LLMRound] = ContextVar("card_llm_round")


def _remaining_llm_time() -> Optional[float]:
    deadline = _CARD_LLM_DEADLINE.get()
    return None if deadline is None else deadline - _time.monotonic()


class _NoLimit:
    """LLM_MAX_CONCURRENCY<=0 时的空占位，让调用处不用写两套分支"""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


_NO_LIMIT = _NoLimit()


def _get_llm_semaphore():
    """
    返回限流用的信号量；LLM_MAX_CONCURRENCY<=0 时返回空占位＝不限流（默认）。

    ⚠ 这里限的是「一张卡片内部 7 个模块的并发」，默认必须关掉。
    开着的后果实测过：设成 3 时 7 个模块被压成 3 个一批排队，
    而信号量包住的是整次调用，一个模块卡住 180s，后面 4 个就干等 180s，
    单模块耗时从几十秒涨到 251s —— 但超时率没降，因为超时的根因是
    上游本身慢，不是我们发得太密。要控总量应该调 M3_WORKERS（同时几张卡片）。
    """
    if LLM_MAX_CONCURRENCY <= 0:
        return _NO_LIMIT
    loop = asyncio.get_running_loop()
    sem = _LLM_SEMAPHORES.get(loop)
    if sem is None:
        sem = asyncio.Semaphore(LLM_MAX_CONCURRENCY)
        _LLM_SEMAPHORES[loop] = sem
    return sem


def _retry_after_seconds(error: Exception) -> Optional[float]:
    """限流响应里带了 Retry-After 就听服务端的，别自己瞎猜"""
    response = getattr(error, "response", None)
    headers = getattr(response, "headers", None)
    if not headers:
        return None
    raw = headers.get("retry-after") or headers.get("Retry-After")
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except (TypeError, ValueError):
        return None


async def _gather_llm_round(*tasks: Awaitable[Any]) -> list[Any]:
    llm_round = _LLMRound()
    token = _LLM_ROUND.set(llm_round)
    try:
        return await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        _LLM_ROUND.reset(token)
        if llm_round.client is not None:
            try:
                await llm_round.client.close()
            except Exception as error:
                logger.warning("[CardCreator] 关闭本轮模型客户端失败: %s", error)


async def _chat_completion_with_retry(
        *,
        system_prompt: str,
        user_prompt: str,
        module_name: str,
        task_id: Optional[str] = None,
        json_array: bool = False,
        question: bool = False,
) -> str | List[Dict[str, Any]] | _ModuleFailure:
    llm_round = _LLM_ROUND.get()
    model = LLM_CARD_QUESTION_MODEL if question else LLM_MODEL_DEFAULT
    extra_body = {}
    if (model or "").lower().startswith("deepseek-v4"):
        thinking_enabled = LLM_CARD_QUESTION_THINKING if question else LLM_CARD_CORE_THINKING
        extra_body["thinking"] = {"type": "enabled" if thinking_enabled else "disabled"}
    semaphore = _get_llm_semaphore()
    max_attempts = max(1, LLM_MAX_RETRIES)
    timeout_failure = _ModuleFailure(f"{module_name}：单卡模型调用预算耗尽", False)
    failure = timeout_failure
    format_retried = False
    base_user_prompt = user_prompt

    for attempt in range(1, max_attempts + 1):
        remaining = _remaining_llm_time()
        if remaining is not None and remaining <= 0:
            failure = timeout_failure
            break
        started = _time.monotonic()
        try:
            async with asyncio.timeout(remaining):
                async with semaphore:
                    # 同一轮的任务在同一个事件循环里共享客户端。
                    if llm_round.client is None:
                        llm_round.client = make_async_openai_client(timeout=LLM_TIMEOUT_SECONDS, max_retries=0)
                    completion = await llm_round.client.chat.completions.create(
                        model=model,
                        messages=[
                            {"role": "system", "content": system_prompt},
                            {"role": "user", "content": user_prompt},
                        ],
                        temperature=0.2,
                        extra_body=extra_body,
                    )
        except TimeoutError:
            failure = timeout_failure
            break
        except _LLM_RETRIABLE_ERRORS as error:
            error_name = type(error).__name__
            failure = _ModuleFailure(f"{module_name}：{error_name}（第 {attempt} 次请求失败）", True)
            logger.warning("[CardCreator] %s，耗时=%.1fs", failure.reason, _time.monotonic() - started)
            if attempt == max_attempts:
                break

            delay = _retry_after_seconds(error)
            if delay is None:
                delay = LLM_RETRY_BASE_DELAY * (2 ** (attempt - 1)) + random.uniform(0, 1.5)
            remaining = _remaining_llm_time()
            if remaining is not None and delay >= remaining:
                failure = _ModuleFailure(f"{failure.reason}，剩余预算不足以等待重试", False)
                break

            message = f"{module_name} 第 {attempt} 次调用失败（{error_name}），{delay:.1f}s 后重试"
            logger.warning("[CardCreator] %s", message)
            log_trace(task_id, SYSTEM_CARD, f"「{module_name}」请求波动，{delay:.0f} 秒后自动重试")
            await asyncio.sleep(delay)
            continue
        except APIStatusError as error:
            failure = _ModuleFailure(f"{module_name}：模型请求被拒绝（HTTP {error.status_code}）", False)
            break

        usage = completion.usage
        details = getattr(usage, "completion_tokens_details", None)
        input_details = getattr(usage, "prompt_tokens_details", None)
        cache_hit = getattr(usage, "prompt_cache_hit_tokens", None)
        cache_miss = getattr(usage, "prompt_cache_miss_tokens", None)
        cached_tokens = getattr(input_details, "cached_tokens", None)
        choice = completion.choices[0]
        finish_reason = getattr(choice, "finish_reason", None)
        logger.info(
            f"[CardCreator] {module_name} 第{attempt}次响应 耗时={_time.monotonic() - started:.1f}s "
            f"输入字符={len(system_prompt) + len(user_prompt)} prompt_tokens={getattr(usage, 'prompt_tokens', None)} "
            f"completion_tokens={getattr(usage, 'completion_tokens', None)} "
            f"reasoning_tokens={getattr(details, 'reasoning_tokens', None)} finish_reason={finish_reason} "
            f"model={completion.model} "
            f"prompt_cache_hit_tokens={cache_hit if cache_hit is not None else 'N/A'} "
            f"prompt_cache_miss_tokens={cache_miss if cache_miss is not None else 'N/A'} "
            f"cached_tokens={cached_tokens if cached_tokens is not None else 'N/A'}"
        )
        raw_text = choice.message.content or ""
        if not json_array:
            return raw_text.strip()

        is_truncated = finish_reason == "length"
        try:
            items = _parse_llm_json_array(raw_text, allow_repair=not is_truncated)
            if not all(isinstance(item, dict) for item in items):
                raise ValueError("JSON 数组元素应为对象")
            return items
        except (ValueError, TypeError) as error:
            if is_truncated:
                failure = _ModuleFailure(f"{module_name}：模型输出超长被截断", False)
                tail_preview = raw_text[-160:].replace("\n", "\\n")
                logger.warning(
                    "[CardCreator] %s（finish_reason=length, completion_tokens=%s），输出末尾: %s",
                    failure.reason, getattr(usage, "completion_tokens", None), tail_preview,
                )
            else:
                failure = _ModuleFailure(f"{module_name}：模型输出格式无效", False)
                logger.warning(
                    "[CardCreator] %s，出错位置附近: %s", failure.reason, _json_error_context(raw_text, error),
                )
            if format_retried or attempt == max_attempts:
                break

            format_retried = True
            if is_truncated:
                user_prompt = base_user_prompt + _JSON_TRUNCATED_RETRY_HINT
                log_trace(task_id, SYSTEM_CARD, f"「{module_name}」输出过长被截断，正在精简重试")
            else:
                user_prompt = base_user_prompt + _JSON_RETRY_HINT
                log_trace(task_id, SYSTEM_CARD, f"「{module_name}」输出格式校验未通过，正在重新生成")

    logger.warning("[CardCreator] %s", failure.reason)
    log_trace(task_id, SYSTEM_CARD, f"「{module_name}」撰写未成功，已跳过该项")
    return failure


# =========================================================
# 大模型 JSON 输出容错解析
# =========================================================
# 背景：模型输出偶发不合法 JSON，最常见的是正文里直接用了英文双引号
# （如 "content": "称为"三联疗法"的方案"），json.loads 报
# Expecting ',' delimiter，整个模块被丢弃。这里按「直接解析 → 去 ``` 外壳 →
# 转义字符串内部引号/换行 → 去尾逗号 → json_repair（若已安装）」逐级兜底，
# 仍失败再由调用方重新请求一次模型。
_JSON_RETRY_HINT = (
    "\n\n【输出格式强调】上一次输出不是合法 JSON，已被丢弃。请严格输出合法 JSON 数组："
    "字符串内容中如需引号一律使用中文引号“”或「」，不要使用英文双引号；"
    "不要输出代码块或任何额外文字。"
)
_JSON_TRUNCATED_RETRY_HINT = (
    "\n\n【输出超长截断修正】上一次输出因达到最大长度上限（finish_reason=length）被中途截断，"
    "导致 JSON 未闭合而被丢弃。请严格压缩篇幅重新输出完整合法的 JSON 数组："
    "1) 每个子模块最多保留 2 条最具代表性的条目；"
    "2) 每条 content 控制在 1-2 句话内；"
    "3) 若包含 echarts_option，仅保留核心绘图字段（tooltip/legend/grid/xAxis/yAxis/series），"
    "去掉非必要装饰属性，并输出紧凑 JSON（减少多余换行与缩进）；"
    "4) 字符串内不要使用英文双引号，不要输出代码块或任何额外文字。"
)


def _strip_json_fence(text: str) -> str:
    t = text.strip()
    if t.startswith("```"):
        t = t.split("\n", 1)[1] if "\n" in t else t[3:]
    if t.endswith("```"):
        t = t[:-3]
    t = t.strip()
    start = t.find("[")
    end = t.rfind("]")
    if start != -1 and end > start:
        return t[start:end + 1]
    return t


def _escape_inner_quotes(text: str) -> str:
    """把字符串值内部未转义的英文双引号、裸换行转义掉。

    判定规则：处于字符串内遇到 "，看其后第一个非空白字符，
    是 , : ] } 或文本结束 → 视为字符串结束；否则视为正文里的引号并转义。
    """
    out: List[str] = []
    in_str = False
    escaped = False
    n = len(text)
    for i, ch in enumerate(text):
        if in_str:
            if escaped:
                escaped = False
                out.append(ch)
            elif ch == "\\":
                escaped = True
                out.append(ch)
            elif ch == '"':
                j = i + 1
                while j < n and text[j] in " \t\r\n":
                    j += 1
                if j >= n or text[j] in ",:]}":
                    in_str = False
                    out.append(ch)
                else:
                    out.append('\\"')
            elif ch == "\n":
                out.append("\\n")
            elif ch == "\r":
                continue
            else:
                out.append(ch)
        else:
            if ch == '"':
                in_str = True
            out.append(ch)
    return "".join(out)


def _as_list(value: Any) -> Optional[List[Any]]:
    if isinstance(value, list):
        return value
    if isinstance(value, dict):
        return [value]
    return None


def _parse_llm_json_array(raw_text: str, *, allow_repair: bool = True) -> List[Any]:
    """容错解析模型返回的 JSON 数组，全部失败时抛出最后一次异常。"""
    candidates = [raw_text.strip(), _strip_json_fence(raw_text)]
    last_error: Optional[Exception] = None
    for candidate in candidates:
        try:
            result = _as_list(json.loads(candidate))
            if result is not None:
                return result
        except json.JSONDecodeError as error:
            last_error = error

    body = candidates[-1]
    fixed = _escape_inner_quotes(body)
    for attempt_text in (fixed, re.sub(r",\s*([\]}])", r"\1", fixed)):
        try:
            result = _as_list(json.loads(attempt_text))
            if result is not None:
                logger.warning("[CardCreator] 模型 JSON 不合法，已自动修复（转义内部引号/去尾逗号）")
                return result
        except json.JSONDecodeError as error:
            last_error = error

    if allow_repair:
        try:
            from json_repair import repair_json  # 可选依赖：pip install json-repair

            result = _as_list(repair_json(body, return_objects=True))
            if result:
                logger.warning("[CardCreator] 模型 JSON 不合法，已用 json_repair 修复")
                return result
        except ImportError:
            pass
        except Exception as error:  # noqa: BLE001
            last_error = error

    raise last_error or ValueError("无法解析模型返回的 JSON")


def _json_error_context(raw_text: str, error: Exception, radius: int = 80) -> str:
    pos = getattr(error, "pos", None)
    if not isinstance(pos, int):
        return ""
    text = _strip_json_fence(raw_text) if getattr(error, "doc", None) != raw_text else raw_text
    doc = getattr(error, "doc", None) or text
    return doc[max(0, pos - radius): pos + radius].replace("\n", "\\n")


# =========================================================
# 内容审查评估器（原 evidence_card_evaluator.py 内联合并）
# =========================================================
ABNORMAL_PHRASES = {"无数据", "未检索到证据", "无法生成", "无法提炼", "未检索到", "无相关内容"}


def _is_valid_paragraph(text: Optional[str]) -> bool:
    """判断单个段落文本是否有效"""
    if not text or not isinstance(text, str):
        return False
    t = text.strip()
    if len(t) < 4:
        return False
    return not any(phrase in t for phrase in ABNORMAL_PHRASES)


def _module_core_valid(arr: Optional[List[Dict[str, Any]]]) -> bool:
    """校验核心结论模块有效性"""
    if not arr or not isinstance(arr, list):
        return False
    return any(_is_valid_paragraph((item or {}).get("content")) for item in arr)


def _module_nested_valid(arr: Optional[List[Dict[str, Any]]]) -> bool:
    """校验嵌套结构模块（临床关键点/实战要点）有效性"""
    if not arr or not isinstance(arr, list):
        return False
    for block in arr:
        if not isinstance(block, dict):
            continue
        for item in (block.get("item") or []):
            if isinstance(item, dict) and _is_valid_paragraph(item.get("content")):
                return True
    return False


def evaluate_card_content(card_json: dict) -> Tuple[bool, Optional[str]]:
    """
    审查卡片内容完整性
    规则：
    1. 核心结论 (coreConclusion) 必须有至少一段有效段落
    2. 临床关键点 (clinicalPoint) 与 实战要点 (practicalPoint) 不能同时全部无效
    :return: (is_passed: bool, reason_code: Optional[str])
    """
    # 审查 1：核心结论
    if not _module_core_valid(card_json.get("coreConclusion")):
        return False, "CORE_INVALID"

    # 审查 2：临床关键点 与 实战要点（两者同时无效才算失败）
    clinical_ok = _module_nested_valid(card_json.get("clinicalPoint"))
    practical_ok = _module_nested_valid(card_json.get("practicalPoint"))

    if not clinical_ok and not practical_ok:
        return False, "KEY_BOTH_INVALID"

    return True, None


# =========================================================
# 证据卡片生成服务类
# =========================================================
class EvidenceCardCreatorServiceOptimized:
    def _collect_urls(self, source_obj: Any, reference_list: List[str]):
        """遍历结构收集其中的 URL，并保持首次出现顺序与去重"""
        if isinstance(source_obj, dict):
            url = source_obj.get("url")
            if url and isinstance(url, str) and url.strip():
                clean_url = url.strip()
                if clean_url not in reference_list:
                    reference_list.append(clean_url)
            for v in source_obj.values():
                self._collect_urls(v, reference_list)
        elif isinstance(source_obj, list):
            for item in source_obj:
                self._collect_urls(item, reference_list)

    @staticmethod
    def _join_str(val: Any) -> str:
        """把字符串 / 列表统一成去空白的字符串（列表取第一个非空值）"""
        if isinstance(val, (list, tuple)):
            for v in val:
                if v is not None and str(v).strip():
                    return str(v).strip()
            return ""
        return str(val).strip() if val is not None else ""

    def _format_instruction_reference(self, item: Dict[str, Any]) -> Dict[str, Any]:
        """
        药品说明书（instructions）专用格式化。

        evidenceForApi 返回的说明书条目没有 title / name 字段，药品名在：
          genericNames（通用名，如「替尔泊肽注射液」）、tradeNames（商品名，如「穆峰达」）
        且其 id 是说明书库的 id，不是文献 id，调 paper-info 拿不到标题，
        所以这里不走 paper-info，直接用通用名作参考文献标题，取不到再退回商品名。
        """
        generic_name = self._join_str(item.get("genericNames"))
        trade_name = self._join_str(item.get("tradeNames"))
        title = (
            generic_name
            or trade_name
            or self._join_str(item.get("title"))
            or self._join_str(item.get("name"))
        )
        if not title:
            logger.warning(
                f"[CardCreator] 药品说明书条目缺少药品名: url={item.get('url')}, 字段={list(item.keys())}"
            )

        return {
            "title": title,
            "url": item.get("url", ""),
            # author / journal / pubYear 留空；生产企业、修订日期另存，供 citation 生成标准引文
            "author": "",
            "journal": "",
            "pubYear": "",
            "genericNames": generic_name,
            "tradeNames": trade_name,
            "enterpriseName": self._join_str(item.get("enterpriseName")),
            "revisionDate": self._join_str(item.get("revisionDate")),
            "referenceType": "instructions",
        }

    def _format_reference(
            self, item: Dict[str, Any], ref_type: str, meta: Optional[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """
        格式化文献元数据，并附上 GB/T 7714-2015 标准引文（citation 字段）。
        citation 只是新增字段，title / author / journal / pubYear 等原有字段保持不变。
        """
        ref = self._format_reference_fields(item, ref_type, meta)
        ref["citation"] = format_citation(ref)
        return ref

    def _format_reference_fields(
            self, item: Dict[str, Any], ref_type: str, meta: Optional[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """整理各类型证据的元数据字段"""
        # 药品说明书结构与文献不同，单独处理（见 _format_instruction_reference）
        if ref_type == "instructions":
            return self._format_instruction_reference(item)

        # 以检索结果 item 自身的字段作为基线（一定带 url / 标题），
        # 再用 paper-info 元数据覆盖，避免元数据缺字段时把标题、URL 整个丢掉
        base = {
            "title": item.get("title") or item.get("name") or "",
            "url": item.get("url", ""),
            "author": item.get("author", ""),
            "journal": item.get("journal", ""),
            "pubYear": item.get("pubYear", "") or item.get("year", ""),
            "referenceType": ref_type,
        }
        # 生成标准引文需要的补充字段（检索结果里有才带上，不写空字段）：
        #   literatureTitle：接口给出的完整引文串，从中解析卷(期):页码
        #   formulator：指南制定机构
        #   belong / registerNo / registerDate：临床试验注册平台、注册号、注册日期
        for extra in ("literatureTitle", "formulator", "belong", "registerNo", "registerDate"):
            if item.get(extra):
                base[extra] = item.get(extra)

        # 忽略 paper-info 返回的错误体。
        if isinstance(meta, dict) and not ("code" in meta and "data" not in meta and not meta.get("title")):
            merged = dict(base)
            for k, v in meta.items():
                if v not in (None, "", [], {}):
                    merged[k] = v
            merged["title"] = merged.get("title") or base["title"]
            merged["url"] = merged.get("url") or base["url"]
            merged["referenceType"] = ref_type
            return merged

        return base

    @staticmethod
    def _detect_evidence_lang(item: Dict[str, Any], ref_title: str = "") -> str:
        """判断单条证据语种（'zh' 或 'en'）：优先看标题是否含中文字符，其次看 language 字段。"""
        title = ref_title or item.get("title") or item.get("name") or item.get("literatureTitle") or ""
        if isinstance(title, (list, tuple)):
            title = "".join(str(t) for t in title if t)
        if re.search(r"[\u4e00-\u9fff]", str(title)):
            return "zh"
        lang = str(item.get("language") or "").strip().lower()
        if lang.startswith("zh") or lang in ("cn", "chinese", "中文"):
            return "zh"
        return "en"

    @classmethod
    def _build_evidence_rerank_text(cls, item: Dict[str, Any], ref_title: str = "") -> str:
        """构造供向量重排使用的精简文本（标题 + 摘要/正文前段，截断至 450 字）。"""
        title = ref_title or cls._join_str(
            item.get("title") or item.get("name") or item.get("literatureTitle")
        )
        snippet = ""
        for key in ("abstract", "aiSummary", "summary", "content", "text", "snippet", "description"):
            val = item.get(key)
            if val:
                snippet = cls._join_str(val) if isinstance(val, (list, tuple)) else str(val).strip()
                if snippet:
                    break
        combined = f"{title}\n{snippet}" if snippet else title
        return combined[:450].strip()

    def _rerank_evidence(
            self,
            card_title: str,
            evidence: List[Tuple[str, dict]],
            reference_map: Optional[Dict[str, Any]] = None,
    ) -> List[Tuple[str, dict]]:
        """
        使用多语种向量模型（qwen3-4B / vector_4b_batch）按与 card_title 的语义相似度重排候选证据。
        在每个证据来源类别（paper / paperPdf / guide / clinicalTrials）内部按相似度降序排列，
        instructions 保持原序；若向量服务不可用则静默降级返回原序。
        """
        if not LLM_CARD_EVIDENCE_RERANK or not card_title or len(evidence) <= 1:
            return evidence

        rerankable_sources = {"paper", "paperPdf", "guide", "clinicalTrials"}
        rerank_indices = [idx for idx, (src, _) in enumerate(evidence) if src in rerankable_sources]
        if len(rerank_indices) <= 1:
            return evidence

        ref_map = reference_map or {}
        texts = [card_title]
        for idx in rerank_indices:
            _, item = evidence[idx]
            ref_title = str((ref_map.get(item.get("url", "")) or {}).get("title") or "")
            texts.append(self._build_evidence_rerank_text(item, ref_title) or card_title)

        started = _time.monotonic()
        try:
            vectors = vector_4b_batch(texts)
        except Exception as exc:
            logger.warning("[CardCreator] 候选证据向量重排失败，保留原始顺序: %s", exc)
            return evidence

        if not vectors or not vectors[0]:
            logger.warning("[CardCreator] 卡片标题向量获取失败，跳过候选证据重排")
            return evidence

        query_vec = vectors[0]
        scores_by_idx: Dict[int, float] = {}
        for pos, ev_idx in enumerate(rerank_indices, 1):
            vec = vectors[pos] if pos < len(vectors) else None
            if vec and len(vec) == len(query_vec):
                scores_by_idx[ev_idx] = float(sum(map(operator.mul, query_vec, vec)))
            else:
                scores_by_idx[ev_idx] = -1.0

        # 按来源类别分组（保持来源顺序），每个可重排类别内部按相似度降序排列
        buckets: Dict[str, List[Tuple[int, str, dict]]] = {}
        source_order: List[str] = []
        for idx, (src, item) in enumerate(evidence):
            if src not in buckets:
                buckets[src] = []
                source_order.append(src)
            buckets[src].append((idx, src, item))

        reranked: List[Tuple[str, dict]] = []
        top_paper_preview: List[str] = []
        for src in source_order:
            group = buckets[src]
            if src in rerankable_sources:
                group.sort(key=lambda entry: (-scores_by_idx.get(entry[0], -1.0), entry[0]))
            for idx, item_src, item in group:
                reranked.append((item_src, item))
                if src == "paper" and len(top_paper_preview) < 3:
                    t = str((ref_map.get(item.get("url", "")) or {}).get("title") or item.get("title") or "")[:45]
                    top_paper_preview.append(f"{scores_by_idx.get(idx, -1.0):.3f}:{t}")

        logger.info(
            "[CardCreator] 候选证据语义重排完成：共=%d 条，耗时=%.2fs，Top3 论文=%s",
            len(rerank_indices), _time.monotonic() - started, top_paper_preview,
        )
        return reranked

    @classmethod
    def _focus_research_evidence(
            cls,
            evidence: List[Tuple[str, dict]],
            reference_map: Optional[Dict[str, Any]] = None,
    ) -> List[dict]:
        """
        对已按相关性排序的候选证据做中英文分桶均衡选取：
          - paper / paperPdf / clinicalTrials：中文最多保留 LLM_CARD_RESEARCH_ZH_PER_SOURCE 条，
            英文最多保留 LLM_CARD_RESEARCH_EN_PER_SOURCE 条（0 表示该语种不限）；
          - guide / instructions：权威度高且数量少，全部保留。
        """
        zh_limit = LLM_CARD_RESEARCH_ZH_PER_SOURCE
        en_limit = LLM_CARD_RESEARCH_EN_PER_SOURCE
        research_sources = ("paper", "paperPdf", "clinicalTrials")
        counts = {src: {"zh": 0, "en": 0} for src in research_sources}
        ref_map = reference_map or {}
        selected = []
        seen_urls = set()

        for source, item in evidence:
            url = item["url"]
            if url in seen_urls:
                continue
            if source in counts:
                ref_title = str((ref_map.get(url) or {}).get("title") or "")
                lang = cls._detect_evidence_lang(item, ref_title)
                limit = zh_limit if lang == "zh" else en_limit
                if limit > 0 and counts[source][lang] >= limit:
                    continue
                counts[source][lang] += 1
            selected.append(item)
            seen_urls.add(url)

        logger.info(
            "[CardCreator] 中英文分桶筛选完成：全量=%d -> 入选=%d（配额 zh=%d, en=%d；实际=%s）",
            len(evidence), len(selected), zh_limit, en_limit, counts,
        )
        return selected

    async def _generate_all_sections_async(
            self,
            card_title: str,
            evidence: List[Tuple[str, dict]],
            task_id: Optional[str] = None
    ) -> Tuple[Dict[str, list], Dict[str, _ModuleFailure]]:
        """并发生成主要的 7 个核心内容模块"""
        ref_json_str = json.dumps([item for _, item in evidence], ensure_ascii=False)
        focused_ref_json_str = ref_json_str
        if LLM_CARD_RESEARCH_PER_SOURCE:
            focused = self._focus_research_evidence(evidence)
            if len(focused) < len(evidence):
                focused_ref_json_str = json.dumps(focused, ensure_ascii=False)
            logger.info("[CardCreator] 正文证据：全量=%d，重点模块=%d", len(evidence), len(focused))
        logger.info(f"[CardCreator] 🚀 开始并发生成 7 个核心模块...")
        progress_state = {"done": 0, "total": 7}
        tasks = [
            # 任务 1: 核心结论
            self._call_llm_json_array_async(
                prompt.CARD_CORE_CONCLUSION_SYSTEM,
                prompt.render_prompt(prompt.CARD_CORE_CONCLUSION_USER, task_id=task_id, card_title=card_title,
                                     reference=ref_json_str, example=prompt.CARD_CORE_CONCLUSION_EXAMPLE),
                "核心结论",
                task_id,
                progress_state=progress_state,
            ),
            # 任务 2: 指南推荐
            self._call_llm_json_array_async(
                prompt.CARD_GUIDE_SYSTEM,
                prompt.render_prompt(prompt.CARD_GUIDE_USER, task_id=task_id, card_title=card_title,
                                     reference=ref_json_str, example=prompt.CARD_GUIDE_EXAMPLE),
                "指南推荐",
                task_id,
                progress_state=progress_state,
            ),
            # 任务 3: 临床关键点
            self._call_llm_json_array_async(
                prompt.CARD_CLINICAL_POINT_SYSTEM,
                prompt.render_prompt(prompt.CARD_CLINICAL_POINT_USER, task_id=task_id, card_title=card_title,
                                     reference=focused_ref_json_str, example=prompt.CARD_CLINICAL_POINT_EXAMPLE),
                "临床关键点",
                task_id,
                progress_state=progress_state,
            ),
            # 任务 4: 实战要点
            self._call_llm_json_array_async(
                prompt.CARD_PRACTICAL_POINT_SYSTEM,
                prompt.render_prompt(prompt.CARD_PRACTICAL_POINT_USER, task_id=task_id, card_title=card_title,
                                     reference=focused_ref_json_str, example=prompt.CARD_PRACTICAL_POINT_EXAMPLE),
                "实战要点",
                task_id,
                progress_state=progress_state,
            ),
            # 任务 5: 详细数据支持
            self._call_llm_json_array_async(
                prompt.CARD_DATA_SUPPORT_SYSTEM,
                prompt.render_prompt(prompt.CARD_DATA_SUPPORT_USER, task_id=task_id, card_title=card_title,
                                     reference=focused_ref_json_str, example=prompt.CARD_DATA_SUPPORT_EXAMPLE),
                "详细数据支持",
                task_id,
                progress_state=progress_state,
            ),
            # 任务 6: 随访与调护
            self._call_llm_json_array_async(
                prompt.CARD_FOLLOW_UP_SYSTEM,
                prompt.render_prompt(prompt.CARD_FOLLOW_UP_USER, task_id=task_id, card_title=card_title,
                                     reference=ref_json_str, example=prompt.CARD_FOLLOW_UP_EXAMPLE),
                "随访与调护",
                task_id,
                progress_state=progress_state,
            ),
            # 任务 7: 证据边界与未解决问题
            self._call_llm_json_array_async(
                prompt.CARD_EVIDENCE_BOUNDARY_SYSTEM,
                prompt.render_prompt(prompt.CARD_EVIDENCE_BOUNDARY_USER, task_id=task_id, card_title=card_title,
                                     reference=ref_json_str, example=prompt.CARD_EVIDENCE_BOUNDARY_EXAMPLE),
                "证据边界与未解决问题",
                task_id,
                progress_state=progress_state,
            )
        ]

        # 并发执行
        results = await _gather_llm_round(*tasks)

        module_names = (
            "核心结论", "指南推荐", "临床关键点", "实战要点", "详细数据支持", "随访与调护", "证据边界与未解决问题",
        )
        section_keys = (
            "core_conclusion", "guide", "clinical_point", "practical_point", "data_support", "follow_up", "evidence_boundary",
        )
        sections = {}
        failures = {}
        for key, name, result in zip(section_keys, module_names, results):
            if isinstance(result, list):
                sections[key] = result
            elif isinstance(result, _ModuleFailure):
                failures[key] = result
            elif isinstance(result, BaseException):
                logger.error("[CardCreator] %s 生成异常: %s", name, result)
                failures[key] = _ModuleFailure(f"{name}：{type(result).__name__}", True)

        logger.info("[CardCreator] ✅ 7大模块并发生成完成")
        log_trace(task_id, SYSTEM_CARD, f"核心循证模块撰写完成（成功 {len(sections)}/7）")
        return sections, failures

    async def _call_llm_json_array_async(
            self,
            system_prompt: str,
            user_prompt: str,
            module_name: str,
            task_id: Optional[str],
            *,
            question: bool = False,
            progress_state: Optional[Dict[str, Any]] = None,
            touch_state: Optional[Dict[str, Any]] = None,
            trace_done_msg: Optional[str] = None,
    ) -> List[Dict[str, Any]] | _ModuleFailure:
        logger.info("[CardCreator] 开始生成 JSON 模块: %s", module_name)
        started = _time.monotonic()
        try:
            result = await _chat_completion_with_retry(
                system_prompt=system_prompt, user_prompt=user_prompt, module_name=module_name,
                task_id=task_id, json_array=True, question=question,
            )
        finally:
            if progress_state is not None:
                pending = progress_state.get("pending")
                if isinstance(pending, set):
                    pending.discard(module_name)
                progress_state["last_trace_at"] = _time.monotonic()
        elapsed = _time.monotonic() - started
        if isinstance(result, list) and progress_state is not None:
            progress_state["done"] = progress_state.get("done", 0) + 1
            total = progress_state.get("total", 0)
            suffix = f"（{progress_state['done']}/{total}）" if total else ""
            log_trace(task_id, SYSTEM_CARD, f"已完成「{module_name}」撰写{suffix}，耗时 {elapsed:.1f}s")
        elif isinstance(result, list) and result and trace_done_msg:
            if touch_state is not None:
                touch_state["last_trace_at"] = _time.monotonic()
            log_trace(task_id, SYSTEM_CARD, f"已完成{trace_done_msg}，耗时 {elapsed:.1f}s")
        return result

    async def _call_llm_text_async(
            self,
            system_prompt: str,
            user_prompt: str,
            module_name: str,
            task_id: Optional[str] = None,
            *,
            touch_state: Optional[Dict[str, Any]] = None,
            trace_done_msg: Optional[str] = None,
    ) -> str | _ModuleFailure:
        logger.info("[CardCreator] 开始生成纯文本模块: %s", module_name)
        started = _time.monotonic()
        result = await _chat_completion_with_retry(
            system_prompt=system_prompt, user_prompt=user_prompt, module_name=module_name,
            task_id=task_id, question=True,
        )
        if isinstance(result, str) and result.strip() and trace_done_msg:
            if touch_state is not None:
                touch_state["last_trace_at"] = _time.monotonic()
            log_trace(task_id, SYSTEM_CARD, f"已完成{trace_done_msg}，耗时 {_time.monotonic() - started:.1f}s")
        return result

    async def _generate_depth_study_async(
            self,
            card_title: str,
            task_id: Optional[str],
            *,
            prefetched_reports: Optional[List[Dict[str, Any]]] = None,
            touch_state: Optional[Dict[str, Any]] = None,
    ) -> Optional[Tuple[List[Dict[str, Any]], str, str]]:
        try:
            remaining = _remaining_llm_time()
            if remaining is not None and remaining <= 0:
                return None
            if prefetched_reports is not None:
                reports = prefetched_reports
            else:
                reports = await asyncio.to_thread(
                    get_evidence_for_zhuanti, card_title, page_size=1,
                    timeout=min(EVIDENCE_API_TIMEOUT, remaining) if remaining is not None else EVIDENCE_API_TIMEOUT,
                )
            if not reports:
                return None
            report = reports[0]
            report_markdown = report.get("md")
            if not report_markdown:
                return None
            report_url = report.get("url") or ""
            report_title = report.get("title") or ""
        except Exception as error:
            logger.warning("获取深度研究(专题)数据失败: %s", error)
            return None

        items = await self._call_llm_json_array_async(
            prompt.CARD_IN_DEPTH_STUDY_SYSTEM,
            prompt.render_prompt(
                prompt.CARD_IN_DEPTH_STUDY_USER,
                task_id=task_id,
                card_title=card_title,
                deep_research_report=report_markdown,
                example=prompt.CARD_IN_DEPTH_STUDY_EXAMPLE,
            ),
            "深度研究",
            task_id,
            touch_state=touch_state,
            trace_done_msg="「深度研究」报告提炼",
        )
        if isinstance(items, list) and items:
            return items, report_url, report_title
        return None

    async def _generate_card_pipeline_async(
            self,
            *,
            card_title: str,
            evidence: List[Tuple[str, dict]],
            task_id: Optional[str] = None,
            prefetched_zhuanti: Optional[List[Dict[str, Any]]] = None,
            reference_map: Optional[Dict[str, Any]] = None,
    ) -> Tuple[
        Dict[str, list],
        Dict[str, _ModuleFailure],
        Any,
        Any,
        Any,
        Any,
        bool,
        Optional[str],
    ]:
        """
        单循环流水线并行生成整张卡片内容：
          1. 7 大核心模块与「深度研究」同时启动，共享同一个 AsyncOpenAI 连接池；
          2. 指南推荐 / 临床关键点 / 实战要点任一模块完成后，立即异步触发其对应的衍生问题，
             不必等待最慢的核心模块结束再开第二轮；
          3. 7 大核心模块一结束即执行 evaluate_card_content 提前校验：
             若不达标，立即取消尚未完成的深度研究与衍生问题，保持原有早停语义不变。
        """
        if LLM_CARD_RESEARCH_ZH_PER_SOURCE or LLM_CARD_RESEARCH_EN_PER_SOURCE:
            focused = self._focus_research_evidence(evidence, reference_map=reference_map)
            focused_ref_json_str = json.dumps(focused, ensure_ascii=False)
            ref_json_str = focused_ref_json_str
        else:
            ref_json_str = json.dumps([item for _, item in evidence], ensure_ascii=False)
            focused_ref_json_str = ref_json_str

        logger.info("[CardCreator] 🚀 开始单循环流水线生成：7 大核心模块 + 深度研究 + 衍生问题...")
        llm_round = _LLMRound()
        token = _LLM_ROUND.set(llm_round)
        module_names = (
            "核心结论", "指南推荐", "临床关键点", "实战要点", "详细数据支持", "随访与调护", "证据边界与未解决问题",
        )
        pipeline_started = _time.monotonic()
        progress_state: Dict[str, Any] = {
            "done": 0,
            "total": len(module_names),
            "pending": set(module_names),
            "last_trace_at": pipeline_started,
        }
        secondary_tasks: Dict[str, asyncio.Task] = {}
        heartbeat_task: Optional[asyncio.Task] = None

        async def _heartbeat_loop():
            while True:
                await asyncio.sleep(3.0)
                now = _time.monotonic()
                if now - progress_state["last_trace_at"] < 15.0:
                    continue
                pending = [name for name in module_names if name in progress_state["pending"]]
                if not pending:
                    return
                progress_state["last_trace_at"] = now
                elapsed = int(now - pipeline_started)
                names_str = "、".join(f"「{name}」" for name in pending[:3])
                if len(pending) > 3:
                    names_str += f" 等 {len(pending)} 项"
                log_trace(
                    task_id,
                    SYSTEM_CARD,
                    f"正在深度撰写{names_str}（进度 {progress_state['done']}/{progress_state['total']}，已耗时 {elapsed}s）...",
                )

        try:
            if task_id:
                heartbeat_task = asyncio.create_task(_heartbeat_loop())

            # 深度研究只依赖标题，与 7 大核心模块零依赖，直接提前并发
            secondary_tasks["depth_study"] = asyncio.create_task(
                self._generate_depth_study_async(
                    card_title, task_id, prefetched_reports=prefetched_zhuanti, touch_state=progress_state,
                )
            )

            async def _run_guide():
                res = await self._call_llm_json_array_async(
                    prompt.CARD_GUIDE_SYSTEM,
                    prompt.render_prompt(prompt.CARD_GUIDE_USER, task_id=task_id, card_title=card_title,
                                         reference=ref_json_str, example=prompt.CARD_GUIDE_EXAMPLE),
                    "指南推荐",
                    task_id,
                    progress_state=progress_state,
                )
                if isinstance(res, list) and res:
                    secondary_tasks["guide_question"] = asyncio.create_task(
                        self._call_llm_text_async(
                            prompt.CARD_GUIDE_QUESTION_SYSTEM,
                            prompt.render_prompt(
                                prompt.CARD_GUIDE_QUESTION_USER,
                                task_id=task_id,
                                card_title=card_title,
                                guidelines_recommendations=json.dumps(res, ensure_ascii=False),
                            ),
                            "指南推荐问题",
                            task_id,
                            touch_state=progress_state,
                            trace_done_msg="「指南推荐」临床调研题生成",
                        )
                    )
                return res

            async def _run_clinical_point():
                res = await self._call_llm_json_array_async(
                    prompt.CARD_CLINICAL_POINT_SYSTEM,
                    prompt.render_prompt(prompt.CARD_CLINICAL_POINT_USER, task_id=task_id, card_title=card_title,
                                         reference=focused_ref_json_str, example=prompt.CARD_CLINICAL_POINT_EXAMPLE),
                    "临床关键点",
                    task_id,
                    progress_state=progress_state,
                )
                if isinstance(res, list) and res:
                    secondary_tasks["clinical_point_question"] = asyncio.create_task(
                        self._call_llm_json_array_async(
                            prompt.CARD_CLINICAL_POINT_QUESTION_SYSTEM,
                            prompt.render_prompt(
                                prompt.CARD_CLINICAL_POINT_QUESTION_USER,
                                task_id=task_id,
                                card_title=card_title,
                                clinical_keypoints=json.dumps(res, ensure_ascii=False),
                                example=prompt.CARD_CLINICAL_POINT_QUESTION_EXAMPLE,
                            ),
                            "临床关键点问题",
                            task_id,
                            question=True,
                            touch_state=progress_state,
                            trace_done_msg="「临床关键点」临床思考题生成",
                        )
                    )
                return res

            async def _run_practical_point():
                res = await self._call_llm_json_array_async(
                    prompt.CARD_PRACTICAL_POINT_SYSTEM,
                    prompt.render_prompt(prompt.CARD_PRACTICAL_POINT_USER, task_id=task_id, card_title=card_title,
                                         reference=focused_ref_json_str, example=prompt.CARD_PRACTICAL_POINT_EXAMPLE),
                    "实战要点",
                    task_id,
                    progress_state=progress_state,
                )
                if isinstance(res, list) and res:
                    secondary_tasks["practical_point_question"] = asyncio.create_task(
                        self._call_llm_json_array_async(
                            prompt.CARD_PRACTICAL_POINT_QUESTION_SYSTEM,
                            prompt.render_prompt(
                                prompt.CARD_PRACTICAL_POINT_QUESTION_USER,
                                task_id=task_id,
                                card_title=card_title,
                                practical_keypoints=json.dumps(res, ensure_ascii=False),
                                example=prompt.CARD_PRACTICAL_POINT_QUESTION_EXAMPLE,
                            ),
                            "实战要点问题",
                            task_id,
                            question=True,
                            touch_state=progress_state,
                            trace_done_msg="「实战要点」临床思考题生成",
                        )
                    )
                return res

            core_coros = [
                self._call_llm_json_array_async(
                    prompt.CARD_CORE_CONCLUSION_SYSTEM,
                    prompt.render_prompt(prompt.CARD_CORE_CONCLUSION_USER, task_id=task_id, card_title=card_title,
                                         reference=ref_json_str, example=prompt.CARD_CORE_CONCLUSION_EXAMPLE),
                    "核心结论",
                    task_id,
                    progress_state=progress_state,
                ),
                _run_guide(),
                _run_clinical_point(),
                _run_practical_point(),
                self._call_llm_json_array_async(
                    prompt.CARD_DATA_SUPPORT_SYSTEM,
                    prompt.render_prompt(prompt.CARD_DATA_SUPPORT_USER, task_id=task_id, card_title=card_title,
                                         reference=focused_ref_json_str, example=prompt.CARD_DATA_SUPPORT_EXAMPLE),
                    "详细数据支持",
                    task_id,
                    progress_state=progress_state,
                ),
                self._call_llm_json_array_async(
                    prompt.CARD_FOLLOW_UP_SYSTEM,
                    prompt.render_prompt(prompt.CARD_FOLLOW_UP_USER, task_id=task_id, card_title=card_title,
                                         reference=ref_json_str, example=prompt.CARD_FOLLOW_UP_EXAMPLE),
                    "随访与调护",
                    task_id,
                    progress_state=progress_state,
                ),
                self._call_llm_json_array_async(
                    prompt.CARD_EVIDENCE_BOUNDARY_SYSTEM,
                    prompt.render_prompt(prompt.CARD_EVIDENCE_BOUNDARY_USER, task_id=task_id, card_title=card_title,
                                         reference=ref_json_str, example=prompt.CARD_EVIDENCE_BOUNDARY_EXAMPLE),
                    "证据边界与未解决问题",
                    task_id,
                    progress_state=progress_state,
                ),
            ]

            try:
                core_results = await asyncio.gather(*core_coros, return_exceptions=True)
            finally:
                if heartbeat_task is not None and not heartbeat_task.done():
                    heartbeat_task.cancel()
                    await asyncio.gather(heartbeat_task, return_exceptions=True)

            section_keys = (
                "core_conclusion", "guide", "clinical_point", "practical_point",
                "data_support", "follow_up", "evidence_boundary",
            )
            sections: Dict[str, list] = {}
            failures: Dict[str, _ModuleFailure] = {}
            for key, name, result in zip(section_keys, module_names, core_results):
                if isinstance(result, list):
                    sections[key] = result
                elif isinstance(result, _ModuleFailure):
                    failures[key] = result
                elif isinstance(result, BaseException):
                    logger.error("[CardCreator] %s 生成异常: %s", name, result)
                    failures[key] = _ModuleFailure(f"{name}：{type(result).__name__}", True)

            logger.info("[CardCreator] ✅ 7大模块并发生成完成")
            log_trace(task_id, SYSTEM_CARD, f"核心循证模块撰写完成（成功 {len(sections)}/7）")

            # 提前内容完整性检查：若核心不达标，立即取消尚未结束的衍生任务
            preview_json = {
                "coreConclusion": sections.get("core_conclusion") or [],
                "clinicalPoint": sections.get("clinical_point") or [],
                "practicalPoint": sections.get("practical_point") or [],
            }
            early_passed, early_reason = evaluate_card_content(preview_json)
            if not early_passed:
                for t in secondary_tasks.values():
                    if not t.done():
                        t.cancel()
                if secondary_tasks:
                    await asyncio.gather(*secondary_tasks.values(), return_exceptions=True)
                return sections, failures, None, None, None, None, False, early_reason

            # 核心模块达标，回收已并行启动的深度研究与衍生问题
            still_running = [k for k, t in secondary_tasks.items() if not t.done()]
            if still_running:
                secondary_labels = {
                    "depth_study": "深度研究",
                    "guide_question": "指南调研题",
                    "clinical_point_question": "临床关键点思考题",
                    "practical_point_question": "实战要点思考题",
                }
                names = "、".join(secondary_labels.get(k, k) for k in still_running)
                logger.info("[CardCreator] 等待并行深度研究/衍生问题收尾: %s", still_running)
                log_trace(task_id, SYSTEM_CARD, f"正在收尾：{names}（剩余 {len(still_running)} 项）...")
            else:
                logger.info("[CardCreator] ✅ 深度研究与衍生问题已随核心模块同步完成（零额外等待）")

            async def _collect_secondary(name: str):
                task_obj = secondary_tasks.get(name)
                if task_obj is None:
                    return None
                try:
                    return await task_obj
                except Exception as exc:
                    logger.warning("[CardCreator] 并行次级任务 %s 异常: %s", name, exc)
                    return None

            depth_study, gq_res, cpq_res, ppq_res = await asyncio.gather(
                _collect_secondary("depth_study"),
                _collect_secondary("guide_question"),
                _collect_secondary("clinical_point_question"),
                _collect_secondary("practical_point_question"),
            )
            return sections, failures, depth_study, gq_res, cpq_res, ppq_res, True, None
        finally:
            if heartbeat_task is not None and not heartbeat_task.done():
                heartbeat_task.cancel()
                await asyncio.gather(heartbeat_task, return_exceptions=True)
            for t in secondary_tasks.values():
                if not t.done():
                    t.cancel()
            if secondary_tasks:
                await asyncio.gather(*secondary_tasks.values(), return_exceptions=True)
            _LLM_ROUND.reset(token)
            if llm_round.client is not None:
                try:
                    await llm_round.client.close()
                except Exception as error:
                    logger.warning("[CardCreator] 关闭本轮模型客户端失败: %s", error)

    def _enrich_cited_references(
            self,
            reference_list: List[str],
            reference_map: Dict[str, Any],
            deferred_paper_meta: Dict[str, Tuple[dict, str, str]],
            *,
            task_id: Optional[str] = None,
    ) -> None:
        """
        延迟按需补全文献详情：仅对正文实际引用到且尚未查过 paper-info 的文献批量查元数据，
        保持最终 GB/T 7714 引文质量完全不变，同时避免为未引用的几十篇候选浪费网络耗时。
        """
        if not reference_list or not deferred_paper_meta:
            return

        cited_deferred = [
            (url, deferred_paper_meta[url])
            for url in dict.fromkeys(reference_list)
            if url in deferred_paper_meta
        ]
        if not cited_deferred:
            return

        log_trace(task_id, SYSTEM_CARD, f"正在补全正文引用的 {len(cited_deferred)} 篇参考文献元数据...")
        started = _time.monotonic()
        paper_infos = get_paper_infos(paper_id for _, (_, _, paper_id) in cited_deferred if paper_id)
        for url, (item, ref_type, paper_id) in cited_deferred:
            meta = paper_infos.get(paper_id)
            if meta:
                reference_map[url] = self._format_reference(item, ref_type, meta)
            deferred_paper_meta.pop(url, None)

        logger.info(
            "[CardCreator] 按需补全引用文献详情完成：引用=%d（全量延迟池剩余=%d），耗时=%.2fs",
            len(cited_deferred), len(deferred_paper_meta), _time.monotonic() - started,
        )

    def _abort_incomplete_card(
            self,
            *,
            card_id: int,
            card_title: str,
            card_json: dict,
            core_conclusion_text: str,
            reference_list: List[str],
            reference_map: Dict[str, Any],
            reason: Optional[str],
            task_id: Optional[str],
            is_regenerate: bool,
    ) -> Optional[int]:
        """
        内容不达标时的收尾：把已生成的部分落库，然后停止，不再往下跑。

        行为由 config.CARD_INCOMPLETE_ACTION 控制：
          keep  —— 存成 status=2 残缺卡，不发布（默认，与改动前的最终结果一致）
          retry —— 删卡返回 None，由外层 tenacity 重试（重新生成时不删原卡）

        两种模式的共同点：**第二批 LLM 调用和后续流程一律不执行**。
        """
        reason_text = {
            "CORE_INVALID": "核心结论为空或全是无效占位文字",
            "KEY_BOTH_INVALID": "临床关键点与实战要点同时无效",
        }.get(reason, reason or "未知原因")

        logger.warning(
            f"[CardCreator] ⛔ 内容不达标，停止后续生成: card_id={card_id}, "
            f"原因={reason_text}, 处理方式={CARD_INCOMPLETE_ACTION}, 标题={card_title}"
        )
        log_trace(
            task_id, SYSTEM_CARD,
            f"「{card_title}」证据内容不达标（{reason_text}），已跳过后续生成",
        )

        if CARD_INCOMPLETE_ACTION == "retry":
            # 重新生成场景下原卡片有内容，绝不能删，交给外层按失败处理
            if not is_regenerate:
                EvidenceCardDAO.delete_evidence_card(card_id)
                logger.info(f"[CardCreator] 已删除不达标卡片，等待重试: card_id={card_id}")
            return None

        # keep：把已经生成出来的部分存下来，标记 status=2，不发布。
        # 引用这里要自己汇总一次 —— 正常流程是在函数结尾做的，早停就走不到那儿了。
        card_json["reference"] = [reference_map[u] for u in reference_list if u in reference_map]
        EvidenceCardDAO.update_evidence_card_info(
            card_id,
            json.dumps(card_json, ensure_ascii=False),
            core_conclusion_text
        )
        EvidenceCardDAO.update_evidence_card_status(card_id, 2)
        return card_id

    def generate_single_card(
            self,
            topic_id_str: str,
            card_title: str,
            user_id: Optional[int] = None,
            task_id: Optional[str] = None,
    ) -> Optional[int]:
        """单次生成主逻辑"""
        card_title = card_title.strip()
        topic_id = int(topic_id_str) if str(topic_id_str).isdigit() else 0

        # 1. 创建占位壳 / 或复用已有卡片（重新生成场景）
        #    card_id 来源：/api/process-batch 传入后由 set_regenerate_card_id 登记
        is_regenerate = False
        card_id = 0
        regenerate_card_id = prompt.get_regenerate_card_id(task_id)
        expected_title = prompt.get_regenerate_card_title(task_id)
        if regenerate_card_id and expected_title and expected_title != card_title:
            # 同一个 task_id 被别的流程（如 M1 轮询）复用时，标题会对不上，
            # 此时绝不能把内容写进登记的那张卡片，直接转为新建
            logger.warning(
                f"[CardCreator] 重新生成登记标题【{expected_title}】与当前标题【{card_title}】不一致，"
                f"放弃复用 card_id={regenerate_card_id}，转为新建卡片"
            )
            regenerate_card_id = ""

        if regenerate_card_id:
            try:
                rid = int(str(regenerate_card_id).strip())
            except (TypeError, ValueError):
                rid = 0
            if rid > 0 and EvidenceCardDAO.prepare_evidence_card_for_regenerate(rid, topic_id, card_title):
                card_id = rid
                is_regenerate = True
                logger.info(f"[CardCreator] 步骤1: 重新生成，复用卡片 card_id={card_id}")
            else:
                logger.warning(
                    f"[CardCreator] 重新生成的 card_id={regenerate_card_id} 无效或不存在，回退到新建流程"
                )

        if not is_regenerate:
            card_id = EvidenceCardDAO.insert_evidence_card_shell(topic_id, card_title)
            logger.info(f"[CardCreator] 步骤1: 建立卡片壳 card_id={card_id}")

        reference_map: Dict[str, dict] = {}
        reference_list: List[str] = []
        evidence_list: List[Tuple[str, dict]] = []
        core_conclusion_text = ""
        card_json: Dict[str, Any] = {"id": card_id}
        deadline_token = None

        try:
            # 2. 并行获取循证证据 + 深度研究专题报告（两者互相独立，并行省掉一整次 HTTP 往返）
            log_trace(task_id, SYSTEM_CARD, f"正在检索「{card_title}」相关的论文、指南与临床试验...")
            prefetched_zhuanti: Optional[List[Dict[str, Any]]] = None
            with ThreadPoolExecutor(max_workers=2) as fetch_pool:
                ev_future = fetch_pool.submit(
                    get_evidence,
                    query=card_title,
                    type_str="paper;guide;clinicalTrials;instructions",
                )
                zt_future = fetch_pool.submit(
                    get_evidence_for_zhuanti,
                    card_title,
                    page_size=1,
                )
                evidence_resp = ev_future.result()
                try:
                    prefetched_zhuanti = zt_future.result()
                except Exception as zt_err:
                    logger.warning("[CardCreator] 预拉取深度研究专题失败（忽略）: %s", zt_err)
                    prefetched_zhuanti = []

            deferred_paper_meta: Dict[str, Tuple[dict, str, str]] = {}
            evidence_retrieved = bool(evidence_resp and (evidence_resp.get("code") == 200 or evidence_resp.get("success")))
            if evidence_retrieved:
                data = evidence_resp.get("data") or {}
                categories = [
                    ("paper", "id", "paper"),
                    ("paperPdf", "dbId", "paper"),
                    ("guide", "guideId", "guide"),
                    ("clinicalTrials", "id", "clinicalTrials"),
                    ("instructions", "id", "instructions"),
                ]
                candidates = []
                for key, id_field, ref_type in categories:
                    for item in (data.get(key) or []):
                        if not item.get("url"):
                            continue
                        paper_id = ""
                        if ref_type != "instructions":
                            identifier = (
                                item.get(id_field) or item.get("guideId") or item.get("dbId") or item.get("id")
                            )
                            if identifier:
                                paper_id = str(identifier)
                            else:
                                logger.debug("[CardCreator] 未在文献 item 中找到有效 id 字段")
                        candidates.append((key, item, ref_type, paper_id))

                # 延迟按需查 paper-info：
                # 仅对「缺少标题」的候选在模型调用前查详情（用于过滤无标题证据）；
                # 已有标题的候选延迟到生成完毕后，只为正文实际引用到的文献补全 GB/T 7714 元数据。
                missing_title_ids = [
                    paper_id
                    for _, item, ref_type, paper_id in candidates
                    if paper_id and ref_type != "instructions" and not str(item.get("title") or item.get("name") or "").strip()
                ]
                paper_infos: Dict[str, Optional[Dict[str, Any]]] = {}
                if missing_title_ids:
                    started = _time.monotonic()
                    paper_infos = get_paper_infos(missing_title_ids)
                    logger.info(
                        "[CardCreator] 缺标题文献预查询完成：预查=%d/%d，耗时=%.2fs",
                        len(paper_infos), len(candidates), _time.monotonic() - started,
                    )

                dropped_no_title: List[str] = []
                for source, item, ref_type, paper_id in candidates:
                    url = item["url"]
                    meta = paper_infos.get(paper_id) if paper_id else None
                    ref = self._format_reference(item, ref_type, meta)
                    # 详情补齐后仍无标题的证据不交给模型。
                    ref_title = ref.get("title")
                    if isinstance(ref_title, (list, tuple)):
                        ref_title = "".join(str(t) for t in ref_title if t)
                    if not str(ref_title or "").strip():
                        dropped_no_title.append(f"{ref_type}:{url}")
                        continue
                    reference_map[url] = ref
                    if paper_id and ref_type != "instructions" and paper_id not in paper_infos:
                        deferred_paper_meta[url] = (item, ref_type, paper_id)
                    evidence_list.append((source, item))

                if dropped_no_title:
                    logger.warning(
                        f"[CardCreator] 丢弃无标题证据 {len(dropped_no_title)} 条（不交给模型）: "
                        f"{dropped_no_title}"
                    )

            logger.info(f"[CardCreator] 步骤2: 检索到证据条数: {len(evidence_list)}")

            if not evidence_list:
                logger.warning(f"[CardCreator] 未检索到任何证据信息")
                log_trace(task_id, SYSTEM_CARD, f"未检索到「{card_title}」的可用循证证据，跳过内容撰写")
                card_json["coreConclusion"] = []
                card_json["guide"] = []
                card_json["clinicalPoint"] = []
                card_json["practicalPoint"] = []
                card_json["dataSupport"] = []
                card_json["followUp"] = []
                card_json["evidenceBoundary"] = []
            else:
                if LLM_CARD_EVIDENCE_RERANK:
                    log_trace(task_id, SYSTEM_CARD, f"已检索到 {len(evidence_list)} 条候选证据，正在进行相关性重排与筛选...")
                evidence_list = self._rerank_evidence(card_title, evidence_list, reference_map)
                log_trace(task_id, SYSTEM_CARD, f"已完成证据筛选（共 {len(evidence_list)} 条），开始并发撰写 7 大核心模块...")
                deadline_token = _CARD_LLM_DEADLINE.set(_time.monotonic() + LLM_CARD_BUDGET_SECONDS)

                # 单循环流水线并发：7 大主模块 + 深度研究 + 按需触发的衍生问题
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
                try:
                    (
                        sections,
                        module_failures,
                        depth_study,
                        gq_res,
                        cpq_res,
                        ppq_res,
                        early_passed,
                        early_reason,
                    ) = loop.run_until_complete(
                        self._generate_card_pipeline_async(
                            card_title=card_title,
                            evidence=evidence_list,
                            task_id=task_id,
                            prefetched_zhuanti=prefetched_zhuanti,
                            reference_map=reference_map,
                        )
                    )
                finally:
                    try:
                        pending = asyncio.all_tasks(loop)
                        for task in pending:
                            task.cancel()
                        loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                        loop.run_until_complete(loop.shutdown_default_executor())
                    except Exception as e:
                        logger.warning(f"清理异步任务时出错: {e}")
                    finally:
                        loop.close()

                # 组装 7 大核心模块结果
                core_conclusion = sections.get("core_conclusion")
                if core_conclusion:
                    self._collect_urls(core_conclusion, reference_list)
                    card_json["coreConclusion"] = core_conclusion
                    core_conclusion_text = "".join(
                        x.get("content", "") for x in core_conclusion if isinstance(x, dict)
                    )
                else:
                    card_json["coreConclusion"] = []

                guide = sections.get("guide")
                if guide:
                    self._collect_urls(guide, reference_list)
                    card_json["guide"] = guide
                else:
                    card_json["guide"] = []

                clinical_point = sections.get("clinical_point")
                if clinical_point:
                    self._collect_urls(clinical_point, reference_list)
                    card_json["clinicalPoint"] = clinical_point
                else:
                    card_json["clinicalPoint"] = []

                practical_point = sections.get("practical_point")
                if practical_point:
                    self._collect_urls(practical_point, reference_list)
                    card_json["practicalPoint"] = practical_point
                else:
                    card_json["practicalPoint"] = []

                data_support = sections.get("data_support")
                if data_support:
                    self._collect_urls(data_support, reference_list)
                    card_json["dataSupport"] = data_support
                else:
                    card_json["dataSupport"] = []

                follow_up = sections.get("follow_up")
                if follow_up:
                    self._collect_urls(follow_up, reference_list)
                    card_json["followUp"] = follow_up
                else:
                    card_json["followUp"] = []

                evidence_boundary = sections.get("evidence_boundary")
                if evidence_boundary:
                    self._collect_urls(evidence_boundary, reference_list)
                    card_json["evidenceBoundary"] = evidence_boundary
                else:
                    card_json["evidenceBoundary"] = []

                if not early_passed:
                    required = ("core_conclusion",) if early_reason == "CORE_INVALID" else ("clinical_point", "practical_point")
                    failures = [module_failures[key] for key in required if key in module_failures]
                    reason = "；".join(failure.reason for failure in failures) if failures else early_reason
                    remaining = _remaining_llm_time()
                    retryable = (remaining is None or remaining > 0) and any(failure.retryable for failure in failures)
                    if failures and is_regenerate:
                        raise CardGenerationFailure(reason, retryable=retryable)

                    if CARD_INCOMPLETE_ACTION != "retry":
                        self._enrich_cited_references(reference_list, reference_map, deferred_paper_meta)
                    incomplete_card_id = self._abort_incomplete_card(
                        card_id=card_id,
                        card_title=card_title,
                        card_json=card_json,
                        core_conclusion_text=core_conclusion_text,
                        reference_list=reference_list,
                        reference_map=reference_map,
                        reason=reason,
                        task_id=task_id,
                        is_regenerate=is_regenerate,
                    )
                    if incomplete_card_id is None and not failures:
                        return None
                    raise CardGenerationFailure(
                        reason or "内容不达标", retryable=retryable, incomplete_card_id=incomplete_card_id or 0,
                    )

                # 装载指南问题
                if gq_res and isinstance(gq_res, str):
                    card_json["guideQuestion"] = {
                        "question": gq_res.strip(),
                        "support": 0, "oppose": 0, "isParticipate": 0,
                    }

                # 装载临床关键点问题
                if cpq_res and isinstance(cpq_res, list):
                    for q in cpq_res:
                        for opt in (q.get("options") or []): opt["num"] = 0
                        for item in (q.get("item") or []): item["num"] = 0
                        q["isParticipate"] = 0
                    card_json["clinicalPointQuestion"] = cpq_res

                # 装载实战要点问题
                if ppq_res and isinstance(ppq_res, list):
                    for q in ppq_res:
                        for opt in (q.get("options") or []): opt["num"] = 0
                        for item in (q.get("item") or []): item["num"] = 0
                    card_json["practicalPointQuestion"] = ppq_res

                # 装载深度研究
                if isinstance(depth_study, tuple):
                    depth_items, report_url, report_title = depth_study
                    self._collect_urls(depth_items, reference_list)
                    for item in depth_items:
                        item["url"] = report_url
                        item["pdfName"] = report_title
                    card_json["depthStudy"] = depth_items
                else:
                    card_json["depthStudy"] = []

            # 仅对正文实际引用的文献按需补全 GB/T 7714 元数据
            self._enrich_cited_references(reference_list, reference_map, deferred_paper_meta, task_id=task_id)

            # 汇总引用
            if reference_list:
                card_json["reference"] = [reference_map[u] for u in reference_list if u in reference_map]
            else:
                card_json["reference"] = []

            # 写回数据库
            EvidenceCardDAO.update_evidence_card_info(
                card_id,
                json.dumps(card_json, ensure_ascii=False),
                core_conclusion_text
            )

            # 内容审查（调用内联评估函数）
            review_passed, reason = evaluate_card_content(card_json)
            if not review_passed:
                EvidenceCardDAO.update_evidence_card_status(card_id, 2)
            elif is_regenerate:
                EvidenceCardDAO.update_evidence_card_status(card_id, 1)
            if not review_passed and evidence_retrieved and CARD_INCOMPLETE_ACTION != "retry":
                raise CardGenerationFailure(
                    "检索结果无可用于生成卡片的证据", retryable=False, incomplete_card_id=card_id,
                )

            # 新卡由最终质检节点发布。
            if topic_id and review_passed and is_regenerate:
                info_id = EvidenceCardDAO.republish_card_transaction(
                    topic_id=topic_id, card_id=card_id, card_title=card_title,
                    core_conclusion_text=core_conclusion_text, user_id=user_id,
                )
                if info_id is None:
                    from services.review_override import card_batch_from_task_id
                    EvidenceCardDAO.publish_card_transaction(
                        topic_id=topic_id,
                        card_id=card_id,
                        card_title=card_title,
                        core_conclusion_text=core_conclusion_text,
                        user_id=user_id,
                        # 方向任务的 task_id 是执行单元 ID（{卡片批次}__{code}），取出卡片批次供审核配置匹配
                        card_batch_id=card_batch_from_task_id(task_id),
                    )

            logger.info(f"[CardCreator] ✅ 卡片生成完成: card_id={card_id}, 重新生成={is_regenerate}")
            if review_passed:
                ref_count = len(card_json.get("reference") or [])
                log_trace(
                    task_id,
                    SYSTEM_CARD,
                    f"卡片「{card_title}」草稿撰写完毕（引用 {ref_count} 篇文献），准备进入质量审核",
                )
            return card_id

        except CardGenerationFailure:
            raise
        except Exception as e:
            if is_regenerate:
                # 重新生成失败：保留原卡片，不删除、不还原
                logger.exception(f"[CardCreator] 重新生成异常，保留原卡片不动: card_id={card_id}")
            else:
                logger.exception(f"[CardCreator] 生成异常，回滚删除: card_id={card_id}")
                EvidenceCardDAO.delete_evidence_card(card_id)
            return None
        finally:
            if deadline_token is not None:
                _CARD_LLM_DEADLINE.reset(deadline_token)


# 全局单例
_creator_service = EvidenceCardCreatorServiceOptimized()


# 重试包装
@retry(
    stop=stop_after_attempt(4),
    wait=wait_fixed(1),
    retry=retry_if_result(lambda res: res is None),
    reraise=False
)
def generate_card_draft(
        topic_id: int,
        card_title: str,
        task_id: Optional[str] = None,
        user_id: Optional[int] = None,
) -> Optional[int]:
    return _creator_service.generate_single_card(
        topic_id_str=str(topic_id),
        card_title=card_title,
        user_id=user_id,
        task_id=task_id,
    )


def callingCard(
        topic_id: int,
        card_title: str,
        task_id: Optional[str] = None,
        user_id: Optional[int] = None,
        *,
        raise_generation_failure: bool = False,
) -> bool:
    """对外暴露的标准接口函数"""
    log_trace(task_id, SYSTEM_CARD, f"开始生成卡片「{card_title}」...")

    try:
        card_id = generate_card_draft(
            topic_id=topic_id,
            card_title=card_title,
            task_id=task_id,
            user_id=user_id,
        )
        if not card_id:
            return False
        card = CardRepository.get_card_by_id(card_id)
        if not card:
            return False
        if card["status"] != CARD_PENDING_QUALITY:
            return card["status"] in (1, 2)

        from agents.generation_agent import GenerationAgent
        from workflow.nodes import quality_assurance_node

        info = card["info"]
        card_json = json.loads(info) if isinstance(info, str) else info
        topic = TopicRepository.get_topic_by_id(card["topic_id"]) if card["topic_id"] else None
        result = quality_assurance_node({
            "card_id": card_id,
            "current_title": card["title"],
            "matched_topic_id": card["topic_id"],
            "matched_topic_name": (topic or {}).get("title") or "通用医学专区",
            "draft_markdown": GenerationAgent()._convert_json_to_markdown(card_json, card["title"]),
            "task_id": task_id or "",
        }, user_id=user_id)
        return result["quality_scores"]["passed"]
    except CardGenerationFailure as failure:
        if raise_generation_failure:
            raise
        logger.warning("[callingCard] %s", failure)
        return bool(failure.incomplete_card_id)
    except Exception as e:
        logger.exception(f"[callingCard] 调用异常: {e}")
        return False