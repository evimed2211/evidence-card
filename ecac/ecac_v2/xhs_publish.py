"""Frozen publish-copy generation for the ECAC V2 XHS slice."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

from ._strict_json import load_json_object
from .transport import JsonTransport
from .xhs import XhsArticleResult

_XHS_PUBLISH_PROMPT = '# 任务\n\n把一篇已经完成的小红书轻科普文章压缩成发布时放在正文区的简短文案，并生成与主题直接相关的标签。\n\n输入中的 title 和 article 已经完成选题、事实取舍和内容主线。你不负责重新选题、查资料或补充医学知识。\n\n\n# 发布正文\n\ncaption 应明显短于 article，只保留最值得读者记住的核心认识、关键解释和必要提醒。\n\n写成自然、连贯、适合小红书发布正文区阅读的短正文。\n\n不要按照原文章节逐段缩写，也不要把图卡内容重新完整复述一遍。\n\n可以保留真正重要的数字、检查、药物、治疗或行动信息。不要因为内容专业就主动删除。\n\n可以压缩、合并和通俗改写，但不要新增 article 中没有的重大事实，不要把原意写反，也不要明显加强原有结论。\n\n如果 article 包含明确且重要的紧急就医、安全行动或风险提醒，压缩时优先保留其中最关键的一条，不要因为缩短篇幅而直接删掉。\n\n避免“本文介绍了”“这篇文章告诉我们”之类的摘要腔。\n\n\n# 标签\n\n根据 title 和 article 的实际主题生成少量最相关的标签。\n\n优先选择真正能描述这篇内容的具体主题，不堆砌宽泛标签，不重复，也不要为了流量加入文章没有涉及的热点词。\n\ntags 中只返回标签文字本身，不包含 #。\n\n\n# 输出\n\n只返回一个 JSON object。\n\n只能包含：\n\ncaption：非空字符串\ntags：非空字符串数组\n\n不要返回其它字段或额外说明。'
_XHS_PUBLISH_PROMPT_SHA256 = "3f8cc1c5f27b421b7fd4dbb521241bf5716ea66ef8ea624ab3f090097d94dd46"
if (
    hashlib.sha256(_XHS_PUBLISH_PROMPT.encode("utf-8")).hexdigest()
    != _XHS_PUBLISH_PROMPT_SHA256
):
    raise ValueError("xhs_publish_prompt_sha256_mismatch")


@dataclass(frozen=True)
class XhsPublishCopyResult:
    caption: str
    tags: tuple[str, ...]


def generate_xhs_publish_copy(
    article: XhsArticleResult,
    transport: JsonTransport,
) -> XhsPublishCopyResult:
    if type(article) is not XhsArticleResult:
        raise TypeError("article must be XhsArticleResult")
    user_prompt = json.dumps(
        {"title": article.title, "article": article.article},
        ensure_ascii=False,
    )
    raw_output = transport.complete(
        system_prompt=_XHS_PUBLISH_PROMPT,
        user_prompt=user_prompt,
    )
    value = load_json_object(raw_output)
    if set(value) != {"caption", "tags"}:
        raise ValueError("publish copy fields must be exactly caption and tags")
    caption = value["caption"]
    tags = value["tags"]
    if type(caption) is not str or not caption.strip():
        raise ValueError("caption must be a non-empty string")
    if type(tags) is not list or not tags:
        raise ValueError("tags must be a non-empty list")
    normalized_tags: list[str] = []
    for tag in tags:
        if type(tag) is not str or not tag.strip():
            raise ValueError("tags items must be non-empty strings")
        normalized = tag.strip()
        if "#" in normalized:
            raise ValueError("tags must not contain #")
        if normalized in normalized_tags:
            raise ValueError("tags must not repeat after strip")
        normalized_tags.append(normalized)
    return XhsPublishCopyResult(
        caption=caption.strip(),
        tags=tuple(normalized_tags),
    )
