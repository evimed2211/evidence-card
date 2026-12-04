# -*- coding: utf-8 -*-
"""
services/pharma_optimizer/llm_json.py —— 结构化 LLM 调用助手

12 步方法论中的每一步都需要模型返回可被下一步消费的结构化 JSON。
本模块封装：
  1. 复用 evidence_card 既有的 utils.call_llm（自动路由 qwen / deepseek）；
  2. 强约束模型只输出 JSON，并做鲁棒解析（剥离 ```json 围栏、截取首尾大括号）；
  3. JSON 解析失败时自动重试一次（追加“仅输出合法 JSON”的纠偏指令）。
"""

from __future__ import annotations

import json
import os
import re
import time
from typing import Any, Optional

import openai

from loggers import logger
from utils import call_llm
from config import LLM_MODEL_DEFAULT

# 单次请求超时（秒）。整篇文章 JSON + 深度思考的输出常常超过 utils 默认的 120 秒，
# 120 秒超时后 SDK 还会静默重试 2 次，一步最坏要等 12 分钟，还可能最终失败被整步跳过。
PHARMA_LLM_TIMEOUT = float(os.getenv("PHARMA_LLM_TIMEOUT", "300"))
# 网络错误 / 限流 / 服务端 5xx 的重试等待（秒）
_TRANSIENT_RETRY_WAIT = 5


def _invoke(system_prompt: str, user_prompt: str, tag: str, **kwargs) -> str:
    """
    调一次模型并记录耗时。关闭 SDK 自动重试（max_retries=0），重试策略由调用方掌握：
      · 超时（APITimeoutError）→ 直接抛出，不重试：300 秒都没回来，再等一轮大概率还是超时
      · 网络错误 / 限流 / 5xx → 抛出，由调用方重试 1 次
    """
    t0 = time.time()
    try:
        return call_llm(
            system_prompt=system_prompt, user_prompt=user_prompt,
            timeout=PHARMA_LLM_TIMEOUT, max_retries=0, **kwargs,
        ) or ""
    finally:
        logger.info(f"[PharmaLLM] {tag} 耗时 {time.time() - t0:.1f}s")


def _is_transient(e: Exception) -> bool:
    """值得重试一次的临时性错误（超时除外）"""
    if isinstance(e, openai.APITimeoutError):
        return False
    return isinstance(e, (openai.APIConnectionError, openai.RateLimitError, openai.InternalServerError))

# 所有步骤共享的角色前缀：明确“输出即数据”，抑制寒暄与解释性废话。
BASE_ROLE = (
    "你是资深医药健康内容主编，同时具备医学审核、循证证据评估与医疗广告合规判断能力。"
    "你严格遵循下面提供的方法论与规则，对每一篇文章做独立的医学与编辑决策，"
    "绝不使用共享模板批量替换产品名或疾病名。"
)

JSON_GUARD = (
    "\n\n【输出格式硬要求】只输出一个合法的 JSON 对象，不要输出任何解释、前言、"
    "Markdown 代码围栏或多余文字。所有字符串使用中文（除非原文为专有英文名词）。"
)


def _extract_json(text: str) -> Optional[Any]:
    """从模型返回文本中鲁棒地提取 JSON。"""
    if not text:
        return None
    cleaned = text.strip()
    # 去掉 ```json ... ``` / ``` ... ``` 围栏
    fence = re.match(r"^```(?:json)?\s*(.*?)\s*```$", cleaned, re.DOTALL)
    if fence:
        cleaned = fence.group(1).strip()
    try:
        return json.loads(cleaned)
    except Exception:  # noqa: BLE001
        pass
    # 兜底：截取第一个 { 到最后一个 }
    start, end = cleaned.find("{"), cleaned.rfind("}")
    if start != -1 and end != -1 and end > start:
        snippet = cleaned[start:end + 1]
        try:
            return json.loads(snippet)
        except Exception:  # noqa: BLE001
            return None
    return None


def call_json(
    rules: str,
    task_prompt: str,
    *,
    schema_hint: str = "",
    model: str = LLM_MODEL_DEFAULT,
    temperature: float = 0.1,
    enable_search: bool = False,
    enable_thinking: bool = True,
    reasoning_effort: str = "high",
) -> dict:
    """
    以“方法论规则 + 任务指令”驱动一次结构化推理，返回解析后的 dict。

    :param rules: 该步骤注入的方法论/规则文本（来自 SkillContext.rules_for）
    :param task_prompt: 具体任务与输入数据
    :param schema_hint: 期望的 JSON 结构说明（会附加到任务提示词末尾）
    :param enable_search: 需要联网核对权威信源的步骤（证据地图、审核）应置 True
    :return: 解析后的 dict；彻底失败时返回 {"_error": ...}
    """
    system_prompt = f"{BASE_ROLE}\n\n{rules}"
    user_prompt = task_prompt
    if schema_hint:
        user_prompt += "\n\n【必须严格遵循的 JSON 结构】\n" + schema_hint
    user_prompt += JSON_GUARD

    raw = ""
    for attempt in range(2):
        try:
            raw = _invoke(
                system_prompt, user_prompt, f"call_json 第{attempt + 1}次",
                model=model,
                temperature=temperature,
                enable_search=enable_search,
                enable_thinking=enable_thinking,
                reasoning_effort=reasoning_effort,
            )
        except Exception as e:  # noqa: BLE001
            if isinstance(e, openai.APITimeoutError):
                logger.error(f"[PharmaLLM] 调用超时（>{PHARMA_LLM_TIMEOUT:.0f}s），不再重试: {e}")
                return {"_error": f"llm_timeout: {e}"}
            logger.error(f"[PharmaLLM] 调用失败(第{attempt + 1}次): {e}")
            if attempt == 1:
                return {"_error": f"llm_call_failed: {e}"}
            if _is_transient(e):
                time.sleep(_TRANSIENT_RETRY_WAIT)
            continue

        parsed = _extract_json(raw)
        if isinstance(parsed, dict):
            return parsed
        logger.warning(f"[PharmaLLM] JSON 解析失败(第{attempt + 1}次)，触发纠偏重试。")
        user_prompt = (
            task_prompt
            + "\n\n上一次返回不是合法 JSON。请重新只输出一个合法 JSON 对象。"
            + (("\n\n【JSON 结构】\n" + schema_hint) if schema_hint else "")
            + JSON_GUARD
        )

    return {"_error": "json_parse_failed", "_raw": (raw or "")[:2000]}


def call_text(
    rules: str,
    task_prompt: str,
    *,
    model: str = LLM_MODEL_DEFAULT,
    temperature: float = 0.2,
    enable_search: bool = False,
    enable_thinking: bool = True,
    reasoning_effort: str = "high",
) -> str:
    """需要纯文本（而非 JSON）返回的步骤使用。"""
    system_prompt = f"{BASE_ROLE}\n\n{rules}"
    for attempt in range(2):
        try:
            return _invoke(
                system_prompt, task_prompt, f"call_text 第{attempt + 1}次",
                model=model,
                temperature=temperature,
                enable_search=enable_search,
                enable_thinking=enable_thinking,
                reasoning_effort=reasoning_effort,
            )
        except Exception as e:  # noqa: BLE001
            logger.error(f"[PharmaLLM] 文本调用失败(第{attempt + 1}次): {e}")
            if attempt == 0 and _is_transient(e):
                time.sleep(_TRANSIENT_RETRY_WAIT)
                continue
            return ""
    return ""
