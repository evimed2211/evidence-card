"""Five-platform planned article Writer migrated without V1 wrappers."""

from __future__ import annotations

import json
import logging
import re
import unicodedata

from pydantic import BaseModel, ConfigDict, Field

from ._prompt_assets import (
    ARTICLE_WRITING_GUIDANCE,
    FIELD_CONSTRAINTS_GUIDANCE,
    LIGHT_POPULAR_SCIENCE_GUIDANCE,
    PLANNED_WRITER_EXECUTION_CONTRACT,
    SHARED_CONTENT_GUIDANCE,
    STRATEGY_GUIDANCE,
    WRITER_SYSTEM_PROMPTS,
)
from ._strict_json import load_json_object
from .planner import (
    ARTICLE_PLATFORMS,
    PlannerResult,
    validate_planner_source_references,
    validate_prepared_source,
)
from .source import PreparedSource
from .transport import JsonTransport


_LOGGER = logging.getLogger(__name__)
_HEADLINE_WARNING_LENGTH = 36
_SUBTITLE_WARNING_LENGTH = 24
_BODY_WARNING_LENGTH = {
    "wechat": 3000,
    "zhihu": 3800,
    "baijiahao": 2800,
    "zsxq": 2400,
    "toutiao": 2600,
}
_SOURCE_END = "\n\nArticleProviderOutput v2 结构要求："
_PLANNER_START = "\n\nFrozen PlannerResult（规划约束，不是医学事实来源）：\n"
_PLANNER_JSON_START = "BEGIN_PLANNER_RESULT_JSON\n"
_PLANNER_JSON_END = "\nEND_PLANNER_RESULT_JSON"


class _StrictWriterModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class WriterCover(_StrictWriterModel):
    headline: str
    subtitle: str
    source_block_ids: list[str] = Field(default_factory=list)


class WriterArticle(_StrictWriterModel):
    body: str
    source_block_ids: list[str] = Field(default_factory=list)


class WriterResult(_StrictWriterModel):
    cover: WriterCover
    article: WriterArticle


def _source_payload(prepared_source: PreparedSource) -> dict[str, object]:
    return {
        "title": prepared_source.title,
        "source_blocks": [
            {
                "block_id": block.block_id,
                "heading": block.heading,
                "text": block.text,
                "order": block.order,
            }
            for block in sorted(
                prepared_source.source_blocks,
                key=lambda item: (item.order, item.block_id),
            )
        ],
    }


def _output_skeleton(prepared_source: PreparedSource) -> dict[str, object]:
    first_id = min(
        prepared_source.source_blocks,
        key=lambda item: (item.order, item.block_id),
    ).block_id
    return {
        "cover": {
            "headline": "根据源材料填写",
            "subtitle": "根据源材料填写",
            "source_block_ids": [first_id],
        },
        "article": {
            "body": "开场段落。\n\n## 一、章节标题\n\n正文段落。",
            "source_block_ids": [first_id],
        },
    }


def _base_writer_prompts(
    prepared_source: PreparedSource,
    platform: str,
) -> tuple[str, str]:
    source_json = json.dumps(
        _source_payload(prepared_source),
        ensure_ascii=False,
        sort_keys=True,
        indent=2,
    )
    skeleton_json = json.dumps(
        _output_skeleton(prepared_source),
        ensure_ascii=False,
        indent=2,
    )
    article_guidance = ARTICLE_WRITING_GUIDANCE[platform]
    article_guidance_block = (
        f"\n\n{article_guidance}" if article_guidance else ""
    )
    shared_content_block = f"\n\n{SHARED_CONTENT_GUIDANCE}"
    light_science_block = f"\n\n{LIGHT_POPULAR_SCIENCE_GUIDANCE}"
    guidance = (
        f"\n\n策略补充要求：\n{STRATEGY_GUIDANCE}"
        if STRATEGY_GUIDANCE
        else ""
    )
    user_prompt = f"""请严格依据以下冻结原文生成文章内容。

原文：
{source_json}

ArticleProviderOutput v2 结构要求：
- 只输出一个完整合法的 JSON 对象，不要输出 Markdown 代码块、解释或注释。
- 顶层键必须与下方骨架中的命名角色完全一致，不得缺少或增加。
- 每个角色对象必须完整保留下方骨架中的全部键，不得缺少或增加。
- 允许为空的字段也不得省略；subtitle 没有内容时填写空字符串。
- source_block_ids 必须与业务字段处于同一层级，不得嵌套进业务字段。
- 不得把一个角色的业务字段复制到另一个角色对象中。
- 骨架中的文字只是结构示例，必须替换为忠于源材料的平台内容。
- source_block_ids 必须是字符串数组，只能填写该角色实际使用且当前 SourcePack 中存在的 ID。
- 不要输出由系统确定的结构元数据；系统会按冻结合同确定性组装标准内容。{article_guidance_block}{shared_content_block}{light_science_block}{guidance}
- 输出前检查全部键是否齐全，并确认 JSON 完整闭合。

ArticleProviderOutput v2 完整 JSON 骨架：
{skeleton_json}

{FIELD_CONSTRAINTS_GUIDANCE[platform]}
"""
    return WRITER_SYSTEM_PROMPTS[platform], user_prompt


def _writer_prompts(
    prepared_source: PreparedSource,
    platform: str,
    planner_result: PlannerResult,
) -> tuple[str, str]:
    base_system, base_user = _base_writer_prompts(prepared_source, platform)
    if base_user.count(_SOURCE_END) != 1:
        raise ValueError("base Writer prompt source boundary is invalid")
    planner_json = json.dumps(
        planner_result.model_dump(mode="json"),
        ensure_ascii=False,
        sort_keys=True,
        indent=2,
    )
    planner_block = (
        _PLANNER_START
        + _PLANNER_JSON_START
        + planner_json
        + _PLANNER_JSON_END
        + _SOURCE_END
    )
    planned_user = base_user.replace(_SOURCE_END, planner_block, 1)
    planned_system = (
        base_system
        + "\n\n"
        + PLANNED_WRITER_EXECUTION_CONTRACT.strip()
    )
    return planned_system, planned_user


def _normalize_text(value: str) -> str:
    normalized = value.replace("\r\n", "\n").replace("\r", "\n")
    return unicodedata.normalize("NFC", normalized).strip()


def _quotes_are_balanced(value: str, opening: str, closing: str) -> bool:
    depth = 0
    for character in value:
        if character == opening:
            depth += 1
        elif character == closing:
            if depth == 0:
                return False
            depth -= 1
    return depth == 0


def _validate_writer_result(
    result: WriterResult,
    *,
    platform: str,
    known_source_ids: set[str],
) -> None:
    headline_length = len(_normalize_text(result.cover.headline))
    if headline_length > _HEADLINE_WARNING_LENGTH:
        _LOGGER.warning(
            "cover.headline length warning platform=%s actual=%d limit=%d",
            platform,
            headline_length,
            _HEADLINE_WARNING_LENGTH,
        )
    subtitle_length = len(_normalize_text(result.cover.subtitle))
    if subtitle_length > _SUBTITLE_WARNING_LENGTH:
        _LOGGER.warning(
            "cover.subtitle length warning platform=%s actual=%d limit=%d",
            platform,
            subtitle_length,
            _SUBTITLE_WARNING_LENGTH,
        )
    body = _normalize_text(result.article.body)
    body_length = len(body)
    body_limit = _BODY_WARNING_LENGTH[platform]
    if body_length > body_limit:
        _LOGGER.warning(
            "article.body length warning platform=%s actual=%d limit=%d",
            platform,
            body_length,
            body_limit,
        )
    if not [block for block in re.split(r"\n[ \t]*\n+", body) if block.strip()]:
        raise ValueError("article.body has no Markdown content block")
    if not _quotes_are_balanced(body, "“", "”") or not _quotes_are_balanced(
        body, "‘", "’"
    ):
        raise ValueError("article.body contains unbalanced CJK quotes")
    for role, source_ids in (
        ("cover", result.cover.source_block_ids),
        ("article", result.article.source_block_ids),
    ):
        if not source_ids:
            _LOGGER.warning(
                "%s.source_block_ids missing warning platform=%s",
                role,
                platform,
            )
            continue
        if not set(source_ids).issubset(known_source_ids):
            raise ValueError("WriterResult references an unknown SourceBlock")


def write_article(
    prepared_source: PreparedSource,
    platform: str,
    planner_result: PlannerResult,
    transport: JsonTransport,
) -> WriterResult:
    if type(platform) is not str or platform not in ARTICLE_PLATFORMS:
        raise ValueError("unsupported article platform")
    known_source_ids = validate_prepared_source(prepared_source)
    if type(planner_result) is not PlannerResult:
        raise TypeError("planner_result must be PlannerResult")
    validate_planner_source_references(planner_result, known_source_ids)
    system_prompt, user_prompt = _writer_prompts(
        prepared_source,
        platform,
        planner_result,
    )
    raw_output = transport.complete(
        system_prompt=system_prompt,
        user_prompt=user_prompt,
    )
    result = WriterResult.model_validate(load_json_object(raw_output))
    _validate_writer_result(
        result,
        platform=platform,
        known_source_ids=known_source_ids,
    )
    return result
