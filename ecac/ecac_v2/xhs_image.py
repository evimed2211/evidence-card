"""Frozen Qwen image generation for the ECAC V2 XHS page slice."""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import random
import secrets
import time
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar
from urllib.parse import urlsplit

import requests
from PIL import Image
from requests.adapters import HTTPAdapter  # noqa: F401

from ._keepalive import KeepAliveHTTPAdapter

from .qwen_rate_limit import acquire_qwen_generation_slot, penalize_qwen_generation
from .xhs import XhsPaginationResult

_LOGGER = logging.getLogger(__name__)

_QWEN_ENDPOINT = (
    "https://dashscope.aliyuncs.com/api/v1/services/aigc/"
    "multimodal-generation/generation"
)
_QWEN_MODEL = "qwen-image-3.0-pro"
_QWEN_PARAMETERS = {
    "prompt_extend": True,
    "prompt_extend_mode": "direct",
    "enable_thinking": True,
    "n": 1,
    "size": "1080*1440",
    "watermark": False,
}
_XHS_VISUAL_PROMPT = "请根据本页内容生成一张小红书医学科普图片。\n\n生活场景漫画风，暖米白纸张背景，温暖居家客厅环境，半写实中文漫画人物，柔和暖色调，手绘粗黑中文标题，重点文字用砖红色强调，少量橄榄绿和奶油黄色辅助，纸张纹理与轻微铅笔淡彩质感。画面真实自然，有生活气息。\n\n主角固定为同一位年轻女性：深棕色丸子头，米白色宽松T恤，居家休闲风。背景保持同一间温暖客厅：沙发、木质茶几、马克杯、书架、绿植、柔和灯光。整套图保持同一角色、同一空间、同一视觉语言。\n\n整套多页共同构成一个连续故事，但本页只呈现其中一个时刻、一个连续主场景。根据本页内容自动选择最自然的一个人物动作和必要物件。\n\n主角在整张图片中只绘制一次。不使用前后对比双人像、重复半身像或多格人物分镜。研究对象、医生或其他患者如需表达，只使用文字、图标或简单示意，不新增写实人物。\n\n标题使用本页第一行原文，不重新拟写。正文优先直接使用本页原句；如果版面必须压缩，只能删除重复表达，不得改变事实、数字、适用前提和语气强度。“可能、通常、建议、最好、可以、前提”等限定词必须保留，不得改成“显著、必须、需、一定”等更强表述，除非原文已有。\n\n标题大、重点明确，每页只突出一个核心结论，正文清晰，文字密度低到中等。可以使用文字卡片、图标和物品辅助排版，但不要复制人物。\n\n竖版3:4，只生成本页一张图片。不显示页码、水印、英文副标题，也不生成“收藏、点赞、滑动查看”等平台引导语。不新增医学结论、检查、用药或生活方式建议，不虚构检查数值或诊断。"
_XHS_VISUAL_PROMPT_SHA256 = (
    "3fa1d451a47943b7d29a057c3aa556b5bf8fd8242997b06301956331e9f3da17"
)
if (
    hashlib.sha256(_XHS_VISUAL_PROMPT.encode("utf-8")).hexdigest()
    != _XHS_VISUAL_PROMPT_SHA256
):
    raise ValueError("xhs_visual_prompt_sha256_mismatch")

# Freeze complete templates here; production never reads prompt-lab files.
# V003 includes the user-approved separator-only normalization.
_PAGE_TEXT_PLACEHOLDER = "{分页后该页的实际文字}"
_XHS_PROMPT_TEMPLATES = {
    "legacy": (
        f"【本页内容】\n{_PAGE_TEXT_PLACEHOLDER}\n\n【简单提示词】\n{_XHS_VISUAL_PROMPT}"
    ),
    "v003": (
        "【本页内容】\n"
        "{分页后该页的实际文字}\n"
        "\n"
        "【简单提示词】\n"
        "请根据本页内容生成一张小红书医学轻科普信息图。\n"
        "\n"
        "竖版 3:4 构图，整体采用钢笔淡彩手绘风。背景为浅米色水彩纸张，保留自然纸张纹理；使用纤细黑色钢笔线条，线条带轻微自然手绘抖动感；整体采用低饱和莫兰迪淡彩，局部上色可带柔和自然的水彩晕染和水渍边缘。画面干净、柔和、清爽，有温度，但不过度装饰。\n"
        "\n"
        "根据本页内容自然组织版面。整体采用清晰、有层级的手账式科普信息编排，可使用上下递进、错落分区、轻量卡片、编号、提示块或总结块等形式，但不要机械固定为三个模块，也不要为了填满画面强行拆分内容。根据实际文字量自然安排信息区域，保持充足留白，文字密度低到中等。\n"
        "\n"
        "根据本页内容和整体版面需要，自由决定是否设置标题。若设置标题，可对本页核心意思进行简短、自然、有吸引力的概括，不要求使用本页第一行，也不要求每页都有标题。标题不得引入本页没有的新医学结论、数字、适用范围或更强语气。不额外生成英文标题或副标题。标题如出现，可使用醒目的手绘艺术字风格，但必须清晰易读；正文使用清爽、工整、易辨认的手写感中文字体。核心关键词、数字或结论可以通过稍大的字号、加粗、淡彩底色或简单下划线进行强调，不要使用过多字体效果。\n"
        "\n"
        "不要求逐字搬运全部正文。允许在保持核心语义不变的前提下，对文字进行适度概括、重组、合并和生活化表达，也可以加入少量用于衔接和理解的过渡短语、生活化比喻、场景表达或常识性安全提醒。不得改变原文的事实、数字、适用前提、条件限制和语气强度。“可能、通常、建议、最好、可以、前提”等限定词必须保留，不得擅自改成“显著、必须、需、一定”等更强表述，除非原文已有。\n"
        "\n"
        "允许保留本页明确写明的药物名称、剂量、适用人群、治疗选择和操作方法，同时保留与其有关的重要前提、禁忌、安全边界和就医条件。不得自行生成本页没有的新诊断结论、检查项目、疗效或风险数据、用药方案、生活方式建议，不扩大适用范围，不虚构数据，也不要为了让页面显得更完整而补充额外的科普知识。\n"
        "\n"
        "根据本页实际内容搭配少量钢笔淡彩简笔插画、物件示意、人体局部示意、符号或迷你人物小场景。插画用于帮助理解正文和增强阅读节奏，应与对应文字语义直接相关，不为了装饰而堆砌元素。一个知识点可以配一个简单视觉提示，但无需每个文字区块都强制配置插画。\n"
        "\n"
        "每页只突出一个主要认识或核心结论。信息较少时允许保持更多留白，不强行凑满多个模块；信息较多时优先保证关键事实、数字、条件和安全限定完整，再考虑视觉丰富度。\n"
        "\n"
        "整张图首先保证清楚、易读、可信，其次才是美观。避免文字过密、字号过小、装饰压过正文、重复表达、无关插画和额外文字。\n"
        "\n"
        "只生成本页一张图片。不显示页码、水印、英文副标题，也不生成“收藏、点赞、关注、滑动查看”等平台引导语。\n"
    ),
    # v007（2026-09-07 修订）：应开发者要求，主角人脸必须清晰出现
    # （正面或微侧、五官完整）——此前剪纸风格偶发背影/剪影/无五官主角，
    # 整套图观感怪异。仅改视觉呈现要求，文字忠实与产品边界条款不变；
    # 模板 SHA 冻结值同步更新，import 时自校验。
    "v007": (
        "【本页内容】\n"
        "{分页后该页的实际文字}\n"
        "\n"
        "【简单提示词】\n"
        "请根据本页内容生成一张小红书医学科普图片。\n"
        "\n"
        "现代纸张剪贴拼贴科普风，暖白纸张背景，人物、生活物件和必要的医学示意采用平面剪纸与纸张拼贴表现。使用清晰的大色块、层叠纸片、轻微撕纸边缘和真实纸张纤维纹理，整体有手工拼贴质感，但保持干净、现代、成熟。使用深墨绿、陶土橙、米黄色、灰蓝色和暖白色，重点文字用陶土橙或深墨绿色强调。画面有明显设计感，但不过度装饰。\n"
        "\n"
        "主角固定为同一位年轻女性：深棕色低马尾，米白色短袖圆领上衣，深墨绿色长裤，成年日常休闲风。人物采用简洁自然的剪纸造型，比例正常，不使用Q版或幼态人物。人物必须绘制自然、清晰但简化的成年女性五官，包括眼睛、眉毛、鼻子和嘴巴，表情根据场景自然变化；保持剪纸插画感，不画成写实肖像，也不要使用无五官、空白脸或纯轮廓人物。整套多页中保持相同的发型、脸型、五官风格、上衣款式与袖型、裤子颜色和人物造型，不随页面改变。背景根据内容使用少量生活空间元素，例如沙发、桌子、绿植、运动垫、餐具等，通过平面纸张和色块构成场景。整套图保持同一角色外观、同一服装、同一人物造型、同一配色、同一纸张材质和同一拼贴视觉语言。\n"
        "\n"
        "整套多页共同构成一个连续主题，但本页只呈现其中一个时刻、一个核心主场景。根据本页内容自动选择最自然的一个人物动作、必要物件和必要的简单医学示意。人物或主场景作为画面的主要视觉中心，其他拼贴元素围绕核心内容自然展开。\n"
        "\n"
        "主角在整张图片中只绘制一次。不使用前后对比双人像、重复半身像或多格人物分镜。研究对象、医生或其他患者如需表达，只使用文字、简单图标或剪纸示意，不新增写实人物。\n"
        "\n"
        "标题使用本页第一行原文，不重新拟写。正文优先直接使用本页原句；如果版面必须压缩，只能删除重复表达，不得改变事实、数字、适用前提和语气强度。“可能、通常、建议、最好、可以、前提”等限定词必须保留，不得改成“显著、必须、需、一定”等更强表述，除非原文已有。\n"
        "\n"
        "标题大、重点明确，每页只突出一个核心结论，正文清晰，文字密度低到中等。正文尽量整合为一到两个主要文字区域，不要把每一段正文分别放进独立撕纸块。撕纸色块只作为少量辅助排版元素，人物和主场景始终是主要视觉。必要物件和图标少量使用，不堆叠大量纸片、信息框、图标或装饰元素，保持自然留白和完整统一的画面。\n"
        "\n"
        "竖版3:4，只生成本页一张图片。不显示页码、水印、英文副标题，也不生成“收藏、点赞、滑动查看”等平台引导语。不新增医学结论、检查、用药或生活方式建议，不虚构检查数值或诊断。"
    ),
}
_XHS_PROMPT_TEMPLATE_SHA256 = {
    "legacy": "a97a8a81e4a07a9000cdedcebe1dc66ff4e28c9cc3d56622e9be8a13ad4424dc",
    "v003": "cc224f56971d68db126df3a34c896ce5e9d7307f386cd3ca1757d4151cd05da2",
    "v007": "792fa0b11c762902de598e28e69e2dfb1e2f9f40e00f06b8151ee5933e1344d8"
}

_IMAGE_MAX_BYTES = 32 * 1024 * 1024
_IMAGE_SIZE = (1080, 1440)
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


def _validate_prompt_templates() -> None:
    for variant, template in _XHS_PROMPT_TEMPLATES.items():
        if template.count(_PAGE_TEXT_PLACEHOLDER) != 1:
            raise ValueError(f"xhs_prompt_template_placeholder:{variant}")
        if (
            hashlib.sha256(template.encode("utf-8")).hexdigest()
            != _XHS_PROMPT_TEMPLATE_SHA256[variant]
        ):
            raise ValueError(f"xhs_prompt_template_sha256_mismatch:{variant}")


_validate_prompt_templates()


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


def _build_payload(
    page_text: str, *, prompt_variant: str = "legacy"
) -> dict[str, object]:
    try:
        template = _XHS_PROMPT_TEMPLATES[prompt_variant]
    except KeyError as error:
        raise ValueError("xhs_prompt_variant") from error
    prompt = template.replace(_PAGE_TEXT_PLACEHOLDER, page_text, 1)
    return {
        "model": _QWEN_MODEL,
        "input": {"messages": [{"role": "user", "content": [{"text": prompt}]}]},
        "parameters": dict(_QWEN_PARAMETERS),
    }


# 2026-09-01 用户裁决：页图 generation read timeout 900 → 180，
# 与 cover generation 及所有下载的 180s 统一（所有 Qwen 调用同一上限）。
_QWEN_GENERATION_TIMEOUT = (30, 180)


def _generate_image(payload: dict[str, object], api_key: str) -> object:
    request_body = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")

    def post_once() -> object:
        # Stage 5C 硬合同：每个物理 generation attempt（含 technical retry 的
        # 重试）都必须经过全局 5 RPM 闸门，且与 article_cover 共享同一个
        # 进程级默认实例（两个模块各建一个闸门等于配额翻倍）。acquire 位于
        # post_once 内部（被 _with_technical_retry 包裹），重试自动重新申请
        # slot；且紧贴 session.post，把预约到物理发送的调度抖动压到最小。
        # 下载不经过此闸门。
        with _new_session() as session:
            acquire_qwen_generation_slot()
            response = session.post(
                _QWEN_ENDPOINT,
                data=request_body,
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json",
                },
                timeout=_QWEN_GENERATION_TIMEOUT,
                allow_redirects=False,
            )
        if response.status_code != 200:
            # 带上响应体前 300 字：429 的 code/message 能区分 RPM / 并发 / 额度
            detail = response.content[:300].decode("utf-8", "replace")
            raise _HttpStatusError(
                f"qwen_http_status:{response.status_code}: {detail}",
                response.status_code,
                _parse_retry_after(response.headers),
            )
        return response.json()

    return _with_technical_retry(post_once)


def _extract_image_url(body: object) -> str:
    if type(body) is not dict:
        raise ValueError("qwen_response must be a JSON object")
    if body.get("code"):
        raise RuntimeError("qwen_provider_error")
    choices = body.get("output", {}).get("choices", [])
    if not isinstance(choices, list) or len(choices) != 1:
        raise ValueError("qwen_choice_count")
    first_choice = choices[0]
    content = (
        first_choice.get("message", {}).get("content", [])
        if isinstance(first_choice, dict)
        else []
    )
    urls = [
        item["image"]
        for item in content
        if isinstance(item, dict) and isinstance(item.get("image"), str)
    ]
    if len(urls) != 1:
        raise ValueError("qwen_image_count")
    parsed = urlsplit(urls[0])
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or not parsed.hostname.endswith(_ALLOWED_HOST_SUFFIXES)
    ):
        raise ValueError("qwen_image_url")
    return urls[0]


def _download_image(url: str) -> bytes:
    parsed = urlsplit(url)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or not parsed.hostname.endswith(_ALLOWED_HOST_SUFFIXES)
    ):
        raise ValueError("qwen_download_url")

    def download_once() -> bytes:
        with (
            _new_session() as session,
            session.get(
                url, timeout=(30, 180), allow_redirects=False, stream=True
            ) as response,
        ):
            if response.status_code != 200:
                raise _HttpStatusError(
                    f"qwen_download_status:{response.status_code}",
                    response.status_code,
                )
            buffer = io.BytesIO()
            for chunk in response.iter_content(chunk_size=65536):
                buffer.write(chunk)
                if buffer.tell() > _IMAGE_MAX_BYTES:
                    raise ValueError("qwen_image_size")
            return buffer.getvalue()

    return _with_technical_retry(download_once)


def _validate_png(data: bytes) -> None:
    if len(data) > _IMAGE_MAX_BYTES:
        raise ValueError("qwen_image_size")
    with Image.open(io.BytesIO(data)) as image:
        image.verify()
    with Image.open(io.BytesIO(data)) as image:
        image.load()
        if image.format != "PNG" or image.size != _IMAGE_SIZE:
            raise ValueError("qwen_image_dimensions")


def generate_xhs_images(
    pagination: XhsPaginationResult,
    output_dir: Path,
) -> list[Path]:
    if type(pagination) is not XhsPaginationResult:
        raise TypeError("pagination must be XhsPaginationResult")
    api_key = _required_api_key()
    output_dir.mkdir(parents=True, exist_ok=True)
    # One equal-probability draw per whole set. Page retries reuse its payload;
    # a new whole-task invocation is allowed to draw again.
    prompt_variant = secrets.choice(tuple(_XHS_PROMPT_TEMPLATES))
    _LOGGER.info(
        "xhs_prompt_selected variant=%s template_sha256=%s",
        prompt_variant,
        _XHS_PROMPT_TEMPLATE_SHA256[prompt_variant],
    )
    written: list[Path] = []
    for page in pagination.pages:
        payload = _build_payload(page.text.strip(), prompt_variant=prompt_variant)
        body = _generate_image(payload, api_key)
        image_url = _extract_image_url(body)
        image_data = _download_image(image_url)
        _validate_png(image_data)
        image_path = output_dir / f"page_{page.page:02d}.png"
        image_path.write_bytes(image_data)
        written.append(image_path)
    return written
