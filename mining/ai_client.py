"""
AI 接口封装。

统一管理 LLM API 调用，内置 tenacity 重试、超时控制、
prompt 版本记录。所有 job 通过此模块调用 AI，不直接使用 SDK。

底层通过 utils 中的统一接口调用 qwen 模型。
API Key、Base URL 和默认模型由项目统一配置管理。
"""

import json
import re
import time
from typing import Any, Callable
from mining import prompt_loader

import openai
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)
from loggers import logger
from utils import call_llm, call_llm_stream


PROMPT_VERSIONS = {
    "A": "prompt_A_社会热点医学关联分析"
}

# ---------------------------------------------------------------------------
# 模型配置
# ---------------------------------------------------------------------------

# 主力模型：热点挖掘、科普转化、偏好分析
MODEL_MAIN = "qwen3.6-plus"


# ---------------------------------------------------------------------------
# 重试装饰器
# ---------------------------------------------------------------------------

_RETRYABLE = (
    openai.RateLimitError,
    openai.APITimeoutError,
    openai.APIConnectionError,
    openai.InternalServerError,
)


def _retry_decorator():
    return retry(
        retry=retry_if_exception_type(_RETRYABLE),
        wait=wait_exponential(multiplier=2, min=4, max=60),
        stop=stop_after_attempt(4),
        reraise=True,
    )


# ---------------------------------------------------------------------------
# 核心调用
# ---------------------------------------------------------------------------

@_retry_decorator()
def _call(
    system: str,
    user: str,
    model: str = MODEL_MAIN,
) -> str:
    """
    底层 API 调用，返回原始文本。统一发起请求，外层用 tenacity
    处理网络错误、超时等可重试错误。
    """
    return call_llm(
        system_prompt=system,
        user_prompt=user,
    )


# 流式心跳节流：每累积这么多字符触发一次进度回调，避免每个 chunk 都回调打爆下游
STREAM_PROGRESS_CHAR_INTERVAL = 80
# 两次进度回调的最小时间间隔（秒），双重节流，防止短时间内高频写库
STREAM_PROGRESS_MIN_SECONDS = float("1.0")


def _consume_qwen_stream(
    system: str,
    user: str,
    model: str = MODEL_MAIN,
    on_progress: Callable[[str, int], None] | None = None,
) -> str:
    """
    流式底层 API 调用，边接收边通过 on_progress 回调心跳，最终返回拼接的完整文本。

    统一发起请求，并逐块拼接响应。

    Args:
        on_progress: 进度回调，签名 (accumulated_text, char_count)。
            由调用方决定如何消费（如写入 trace_logger）。回调内部异常会被吞掉，
            不影响主流程——心跳失败不能拖垮挖掘本身。

    Returns:
        模型输出的完整文本（所有 chunk 拼接）。
    """

    chunks: list[str] = []
    char_count = 0
    last_emit_count = 0
    last_emit_time = time.monotonic()

    stream = call_llm_stream(
        system_prompt=system,
        user_prompt=user,
    )
    for piece in stream:
        chunks.append(piece)
        char_count += len(piece)

        # 双重节流：累积字符数达到阈值 且 距上次回调超过最小间隔，才心跳
        if (
            on_progress
            and char_count - last_emit_count >= STREAM_PROGRESS_CHAR_INTERVAL
            and time.monotonic() - last_emit_time >= STREAM_PROGRESS_MIN_SECONDS
        ):
            try:
                on_progress("".join(chunks), char_count)
            except Exception:
                logger.exception("流式进度回调失败（已忽略，不影响主流程）")
            last_emit_count = char_count
            last_emit_time = time.monotonic()

    return "".join(chunks)


@_retry_decorator()
def _call_stream(
    system: str,
    user: str,
    model: str = MODEL_MAIN,
    on_progress: Callable[[str, int], None] | None = None,
) -> str:
    """
    流式底层调用，返回完整文本。与 _call 对应，外层同样用 tenacity 处理可重试错误。
    """
    return _consume_qwen_stream(
        system=system,
        user=user,
        model=model,
        on_progress=on_progress,
    )


def call_json(
    system: str,
    user: str,
    model: str = MODEL_MAIN,
) -> dict[str, Any] | list[Any]:
    """
    调用 AI 并解析 JSON 响应。

    模型输出可能包裹在 ```json ... ``` 代码块中，自动剥离。
    解析失败时抛出 ValueError，由调用方决定是否跳过。
    """
    raw = _call(system=system, user=user, model=model)
    text = raw.strip()

    # 剥离 markdown 代码块
    match = re.search(r"```(?:json)?\s*([\s\S]+?)\s*```", text)
    if match:
        text = match.group(1)

    try:
        return json.loads(text)
    except json.JSONDecodeError as e:
        logger.error("JSON 解析失败，原始响应：\n%s", raw)
        raise ValueError(f"AI 返回内容无法解析为 JSON: {e}") from e


def call_json_stream(
    system: str,
    user: str,
    model: str = MODEL_MAIN,
    on_progress: Callable[[str, int], None] | None = None,
) -> dict[str, Any] | list[Any]:
    """
    流式调用 AI 并解析 JSON 响应。

    与 call_json 的唯一区别：底层用流式接收，生成过程中通过 on_progress 回调心跳
    （供调用方记录进度）。最终仍拼接为完整文本再整体解析 JSON，解析逻辑与 call_json 一致。

    Args:
        on_progress: 进度回调 (accumulated_text, char_count)，用于上报生成进度。

    解析失败时抛出 ValueError，由调用方决定是否跳过。
    """
    raw = _call_stream(system=system, user=user, model=model, on_progress=on_progress)
    text = raw.strip()

    # 剥离 markdown 代码块
    match = re.search(r"```(?:json)?\s*([\s\S]+?)\s*```", text)
    if match:
        text = match.group(1)

    try:
        return json.loads(text)
    except json.JSONDecodeError as e:
        logger.error("JSON 解析失败（流式），原始响应：\n%s", raw)
        raise ValueError(f"AI 返回内容无法解析为 JSON: {e}") from e


# ---------------------------------------------------------------------------
# 各链路专用调用入口
# ---------------------------------------------------------------------------

def analyze_hotspot(
    title: str,
    description: str,
    guidance_keywords: str | None = None,
    on_progress: Callable[[str, int], None] | None = None,
) -> dict[str, Any]:
    """
    链路A：热点新闻医学关联分析（Prompt A）。
    返回 medical_topics 所需的 JSON 结构。

    Args:
        title: 新闻标题
        description: 新闻描述
        guidance_keywords: 引导关键词（可选），用于指定任务挖掘时引导AI更聚焦在特定医学主题上
        on_progress: 进度回调 (accumulated_text, char_count)（可选）。
            传入时走流式调用，在 AI 生成过程中周期性回调，用于上报进度（如写 trace_logger）；
            不传时走原非流式调用，行为完全不变。
    """
    prompt_file = PROMPT_VERSIONS["A"]
    system_prompt, user_template = prompt_loader.load_prompt(prompt_file)

    # 如果有引导关键词，在用户消息中添加引导信息
    user = user_template.format(title=title, description=description or "（无摘要）")
    if guidance_keywords:
        guidance_text = "\n\n" + "【任务引导】请特别关注与「" + guidance_keywords + "」相关的医学关联主题，挖掘更深层次、更具体的医学关联，避免泛泛而谈的主题（如单纯的“压力”、“焦虑”等）。"
        user = user + guidance_text
        logger.info(f"[调用analyze_hotspot]-[{title[:40]}]--[引导关键词:{guidance_keywords}]")
    else:
        logger.info(f"[调用analyze_hotspot]-[{title[:40]}]")

    if on_progress is not None:
        return call_json_stream(
            system=system_prompt, user=user, model=MODEL_MAIN, on_progress=on_progress
        )
    return call_json(system=system_prompt, user=user, model=MODEL_MAIN)



