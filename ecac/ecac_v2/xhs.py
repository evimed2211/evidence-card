"""XHS light-article Writer and Paginator migrated from the validated experiment."""

from __future__ import annotations

import json
import re

from pydantic import BaseModel, ConfigDict

from ._strict_json import load_json_object
from ._xhs_prompt_assets import (
    XHS_PAGINATOR_SYSTEM_PROMPT,
    XHS_WRITER_SYSTEM_PROMPT,
)
from .source import PreparedSource
from .transport import JsonTransport

_ARTICLE_MAX_COMPACT_CHARS = 1600


class _StrictXhsModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class XhsArticleResult(_StrictXhsModel):
    title: str
    article: str


class XhsPage(_StrictXhsModel):
    page: int
    text: str


class XhsPaginationResult(_StrictXhsModel):
    pages: list[XhsPage]


def _compact_chars(text: str) -> int:
    return len(re.sub(r"\s+", "", text))


def _require_nonblank(value: str, field: str) -> None:
    if not value.strip():
        raise ValueError(f"{field} must be nonempty")


def write_xhs_article(
    prepared_source: PreparedSource,
    transport: JsonTransport,
) -> XhsArticleResult:
    if type(prepared_source) is not PreparedSource:
        raise TypeError("prepared_source must be PreparedSource")
    user_prompt = json.dumps(
        {"source_article": prepared_source.content_markdown},
        ensure_ascii=False,
    )
    raw_output = transport.complete(
        system_prompt=XHS_WRITER_SYSTEM_PROMPT,
        user_prompt=user_prompt,
    )
    result = XhsArticleResult.model_validate(load_json_object(raw_output))
    _require_nonblank(result.title, "title")
    _require_nonblank(result.article, "article")
    if _compact_chars(result.article) > _ARTICLE_MAX_COMPACT_CHARS:
        raise ValueError("article exceeds its validated compact length")
    return result


def paginate_xhs_article(
    article: XhsArticleResult,
    transport: JsonTransport,
) -> XhsPaginationResult:
    if type(article) is not XhsArticleResult:
        raise TypeError("article must be XhsArticleResult")
    user_prompt = json.dumps(
        {"title": article.title, "article": article.article},
        ensure_ascii=False,
    )
    raw_output = transport.complete(
        system_prompt=XHS_PAGINATOR_SYSTEM_PROMPT,
        user_prompt=user_prompt,
    )
    result = XhsPaginationResult.model_validate(load_json_object(raw_output))
    if len(result.pages) < 2:
        raise ValueError("pages must contain at least 2 items")
    for expected, page in enumerate(result.pages, start=1):
        if page.page != expected:
            raise ValueError("pages must be numbered consecutively from 1")
        _require_nonblank(page.text, "pages[].text")
    return result
