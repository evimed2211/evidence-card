"""Frozen Qwen cover generation for the ECAC V2 five-article platforms."""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import random
import time
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar
from urllib.parse import urlsplit

import requests
from PIL import Image
from requests.adapters import HTTPAdapter  # noqa: F401

from ._keepalive import KeepAliveHTTPAdapter

from .planner import ARTICLE_PLATFORMS
from .qwen_rate_limit import acquire_qwen_generation_slot, penalize_qwen_generation

_LOGGER = logging.getLogger(__name__)

_QWEN_ENDPOINT = (
    "https://dashscope.aliyuncs.com/api/v1/services/aigc/"
    "multimodal-generation/generation"
)
_QWEN_MODEL = "qwen-image-3.0-pro"
_COVER_SHARED_PROMPT = "请根据给定内容生成一张面向普通大众的医学轻科普封面图。\n\n整体风格：\n- 清爽、可信、克制\n- 面向普通成年读者\n- 画面简洁，主题明确，适合手机端快速识别\n- 可以使用与主题直接相关的医学插画或生活场景\n- 颜色清爽自然，以浅米色、蓝绿色为主，可少量使用橙色强调\n- 中文文字清晰易读\n- 装饰克制，不要信息堆砌\n- 不要像医院广告或保健品海报\n\n内容要求：\n- 根据 theme 和 core_message 自行提炼适合封面的内容和视觉表达\n- 封面的主要职责是让普通读者快速理解主题并产生阅读兴趣\n- 不要求完整呈现正文知识\n- 不新增医学结论\n- 不夸大风险，不制造恐吓感\n- 不显示页码\n- 不要把生成指令本身画进图片\n- 封面中的所有文字只能从 theme 和 core_message 已表达的含义中提炼。\n- 允许缩短、改写和重组，但不得补充输入中没有的新事实、数字、操作建议、时间或频率、适用条件，以及身份、审核、出处、栏目、日期等编辑信息。\n\n输入内容："
_COVER_SHARED_PROMPT_SHA256 = (
    "111d4d714a83d12332589359294b52641a5119fdc589965cd2864ab301290b3b"
)
if (
    hashlib.sha256(_COVER_SHARED_PROMPT.encode("utf-8")).hexdigest()
    != _COVER_SHARED_PROMPT_SHA256
):
    raise ValueError("article_cover_prompt_sha256_mismatch")
_GENERATION_TIMEOUT = (30, 180)
_DOWNLOAD_TIMEOUT = (30, 180)
_IMAGE_MAX_BYTES = 40 * 1024 * 1024
_ALLOWED_HOST_SUFFIXES = (".aliyuncs.com", ".alicdn.com")
_MAX_TECHNICAL_RETRIES = 1
_RETRY_DELAY_SECONDS = 1.0
_RETRYABLE_STATUS_CODES = frozenset({500, 502, 503, 504})
_RATE_LIMIT_STATUS = 429
_MAX_RATE_LIMIT_RETRIES = 3
# 429 退避时长（秒），另加 0~5s 随机抖动；服务端给了 Retry-After 时取较大值。最坏多等约 90s
_RATE_LIMIT_DELAYS_SECONDS = (15.0, 30.0, 45.0)
_TRANSIENT_NETWORK_ERRORS = (
    requests.exceptions.Timeout,
    requests.exceptions.ConnectionError,
    requests.exceptions.ChunkedEncodingError,
)

_T = TypeVar("_T")


class _HttpStatusError(RuntimeError):
    """HTTP failure carrying its status code for technical-retry classification."""

    def __init__(
        self, message: str, status_code: int, retry_after: float | None = None
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after


def _parse_retry_after(headers) -> float | None:
    raw = headers.get("Retry-After") if headers is not None else None
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except (TypeError, ValueError):
        return None


def _with_technical_retry(operation: Callable[[], _T]) -> _T:
    """技术重试（网络异常 / 5xx）最多 1 次；429 限流单独计数，退避后最多再试 3 次。

    429 背景：DASHSCOPE_API_KEY 被多个环境共用，进程内 5 RPM 闸门挡不住别处的请求。
    - 429 不消耗技术重试次数；
    - 退避时调用 penalize_qwen_generation，让本进程其他线程一起暂停；
    - 重试仍在 operation 内部重新 acquire slot，不绕过 5 RPM 闸门。
    """

    attempts = 0
    rate_limit_attempts = 0
    while True:
        attempts += 1
        try:
            return operation()
        except _TRANSIENT_NETWORK_ERRORS:
            if attempts > _MAX_TECHNICAL_RETRIES:
                raise
            delay = _RETRY_DELAY_SECONDS
        except _HttpStatusError as error:
            if error.status_code == _RATE_LIMIT_STATUS:
                rate_limit_attempts += 1
                if rate_limit_attempts > _MAX_RATE_LIMIT_RETRIES:
                    raise
                attempts -= 1
                base = _RATE_LIMIT_DELAYS_SECONDS[rate_limit_attempts - 1]
                delay = max(base, error.retry_after or 0.0) + random.uniform(0, 5)
                penalize_qwen_generation(delay)
                _LOGGER.warning(
                    "qwen 429 限流（Key 被多处共用），第 %s/%s 次退避，%.1fs 后重试: %s",
                    rate_limit_attempts, _MAX_RATE_LIMIT_RETRIES, delay, error,
                )
            elif (
                error.status_code not in _RETRYABLE_STATUS_CODES
                or attempts > _MAX_TECHNICAL_RETRIES
            ):
                raise
            else:
                delay = _RETRY_DELAY_SECONDS
        time.sleep(delay)


_WECHAT_DELTA = (
    "这是微信公众号文章封面。\n\n"
    "- 横版，约 2.35:1\n"
    "- 适合公众号头图\n"
    "- 整体自然、舒展、有轻科普编辑感\n"
    "- 标题清楚，保持适当留白\n"
    "- 不要做成密集正文卡"
)
_TOUTIAO_DELTA = (
    "这是今日头条文章封面。\n\n"
    "- 横版，16:9\n"
    "- 适合信息流推荐场景\n"
    "- 缩略图下也能快速识别主题\n"
    "- 主体集中，文字简洁醒目\n"
    "- 不要做成密集正文卡"
)
_GENERIC_16_9_DELTA = (
    "这是文章封面。\n\n"
    "- 横版，16:9\n"
    "- 适合文章封面展示\n"
    "- 缩略图下也能快速识别主题\n"
    "- 主体集中\n"
    "- 文字简洁醒目\n"
    "- 保持适当留白\n"
    "- 不要做成密集正文卡"
)
_COVER_SPECS: dict[str, dict[str, object]] = {
    "wechat": {
        "size": "1800*766",
        "dimensions": (1800, 766),
        "delta": _WECHAT_DELTA,
    },
    "toutiao": {
        "size": "1920*1080",
        "dimensions": (1920, 1080),
        "delta": _TOUTIAO_DELTA,
    },
    "zhihu": {
        "size": "1920*1080",
        "dimensions": (1920, 1080),
        "delta": _GENERIC_16_9_DELTA,
    },
    "baijiahao": {
        "size": "1920*1080",
        "dimensions": (1920, 1080),
        "delta": _GENERIC_16_9_DELTA,
    },
    "zsxq": {
        "size": "1920*1080",
        "dimensions": (1920, 1080),
        "delta": _GENERIC_16_9_DELTA,
    },
}


def _required_api_key() -> str:
    value = os.getenv("DASHSCOPE_API_KEY") or os.getenv("QWEN_API_KEY")
    if type(value) is not str or not value.strip():
        raise ValueError("DASHSCOPE_API_KEY is required")
    return value.strip()


def _new_session() -> requests.Session:
    session = requests.Session()
    session.trust_env = False
    # TCP keepalive：Qwen 图像生成耗时常超过 40s，防止出口 NAT 回收空闲连接导致 ReadTimeout
    session.mount("https://", KeepAliveHTTPAdapter(max_retries=0))
    return session


def _build_prompt(theme: str, core_message: str, platform: str) -> str:
    capsule = f"theme:\n{theme}\n\ncore_message:\n{core_message}"
    return "\n\n".join(
        (
            _COVER_SHARED_PROMPT + "\n\n" + capsule,
            _COVER_SPECS[platform]["delta"],
        )
    )


def _build_payload(theme: str, core_message: str, platform: str) -> dict[str, object]:
    return {
        "model": _QWEN_MODEL,
        "input": {
            "messages": [
                {
                    "role": "user",
                    "content": [{"text": _build_prompt(theme, core_message, platform)}],
                }
            ]
        },
        "parameters": {
            "prompt_extend": True,
            "prompt_extend_mode": "direct",
            "enable_thinking": True,
            "n": 1,
            "size": _COVER_SPECS[platform]["size"],
            "watermark": False,
        },
    }


def _generate_image(payload: dict[str, object], api_key: str) -> object:
    request_body = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")

    def post_once() -> object:
        # Stage 5C 硬合同：每个物理 generation attempt（含 technical retry 的
        # 重试）都必须经过全局 5 RPM 闸门。acquire 位于 post_once 内部（被
        # _with_technical_retry 包裹），重试会自动重新申请 slot；且紧贴
        # session.post——预约时刻与物理发送之间只隔一次调用，把调度抖动
        # 压到最小。下载（_download_image）不经过此闸门。
        with _new_session() as session:
            acquire_qwen_generation_slot()
            response = session.post(
                _QWEN_ENDPOINT,
                data=request_body,
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                },
                timeout=_GENERATION_TIMEOUT,
                allow_redirects=False,
            )
            content = response.content
            status_code = response.status_code
            resp_headers = response.headers
            response.close()
        if status_code != 200:
            # 带上响应体前 300 字：429 的 code/message 能区分 RPM / 并发 / 额度
            detail = content[:300].decode("utf-8", "replace")
            raise _HttpStatusError(
                f"provider HTTP {status_code}: {detail}",
                status_code,
                _parse_retry_after(resp_headers),
            )
        body = json.loads(content)
        if body.get("code"):
            raise RuntimeError(f"provider HTTP {status_code}")
        return body

    return _with_technical_retry(post_once)


def _extract_image_url(body: object) -> str:
    if type(body) is not dict:
        raise ValueError("qwen response must be a JSON object")
    choices = body.get("output", {}).get("choices", [])
    urls = []
    if isinstance(choices, list) and len(choices) == 1 and isinstance(choices[0], dict):
        for item in choices[0].get("message", {}).get("content", []):
            if isinstance(item, dict) and isinstance(item.get("image"), str):
                urls.append(item["image"])
    if len(urls) != 1:
        raise ValueError("expected exactly one image")
    parsed = urlsplit(urls[0])
    if not parsed.hostname or not parsed.hostname.endswith(_ALLOWED_HOST_SUFFIXES):
        raise ValueError("unexpected image host")
    return urls[0]


def _download_image(url: str) -> bytes:
    def download_once() -> bytes:
        with _new_session() as session:
            response = session.get(
                url,
                timeout=_DOWNLOAD_TIMEOUT,
                allow_redirects=False,
            )
            content = response.content
            status_code = response.status_code
            response.close()
        if status_code != 200:
            raise _HttpStatusError(f"download HTTP {status_code}", status_code)
        return content

    return _with_technical_retry(download_once)


def _validate_image(data: bytes, dimensions: tuple[int, int]) -> None:
    if len(data) > _IMAGE_MAX_BYTES:
        raise ValueError("image exceeds 40 MiB")
    with Image.open(io.BytesIO(data)) as image:
        image.verify()
    with Image.open(io.BytesIO(data)) as image:
        image.load()
        if image.format != "PNG" or image.size != dimensions:
            raise ValueError(
                f"unexpected image properties: {image.format} {image.size}"
            )


def generate_article_cover(
    *,
    theme: str,
    core_message: str,
    platform: str,
    output_path: Path,
) -> Path:
    if type(theme) is not str or not theme.strip():
        raise ValueError("theme must be a non-empty string")
    if type(core_message) is not str or not core_message.strip():
        raise ValueError("core_message must be a non-empty string")
    if platform not in ARTICLE_PLATFORMS or platform not in _COVER_SPECS:
        raise ValueError("unsupported article platform")
    spec = _COVER_SPECS[platform]
    api_key = _required_api_key()
    payload = _build_payload(theme, core_message, platform)
    body = _generate_image(payload, api_key)
    image_url = _extract_image_url(body)
    image_data = _download_image(image_url)
    _validate_image(image_data, spec["dimensions"])
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(image_data)
    return output_path
