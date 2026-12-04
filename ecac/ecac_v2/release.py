"""Offline six-platform release assembly from frozen V2 business results."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

from .planner import ARTICLE_PLATFORMS
from .source import PreparedSource
from .writer import WriterResult
from .xhs_publish import XhsPublishCopyResult

_PATH_TYPE = type(Path())


def assemble_release(
    *,
    prepared_source: PreparedSource,
    article_results: dict[str, WriterResult],
    cover_paths: dict[str, Path],
    xhs_page_paths: list[Path],
    xhs_publish_copy: XhsPublishCopyResult,
    release_base: Path,
) -> Path:
    """Write the final release/<PreparedSource.title>/ tree from frozen results."""

    if type(prepared_source) is not PreparedSource:
        raise TypeError("prepared_source must be PreparedSource")
    if type(release_base) is not _PATH_TYPE:
        raise TypeError("release_base must be Path")
    if type(xhs_publish_copy) is not XhsPublishCopyResult:
        raise TypeError("xhs_publish_copy must be XhsPublishCopyResult")

    title = prepared_source.title
    if Path(title).name != title or title in {".", ".."}:
        raise ValueError("PreparedSource.title is not usable as a directory name")

    _validate_article_inputs(article_results)
    _validate_cover_inputs(cover_paths)
    pages = _validate_xhs_pages(xhs_page_paths)
    caption, tags_text = _serialize_xhs_texts(xhs_publish_copy)

    release_root = release_base / title
    release_base.mkdir(parents=True, exist_ok=True)
    if release_root.exists():
        raise ValueError(f"release target already exists: {release_root}")
    release_root.mkdir()
    if title not in os.listdir(release_base):
        raise ValueError(
            f"filesystem cannot represent PreparedSource.title verbatim: {title!r}"
        )

    for platform in sorted(ARTICLE_PLATFORMS):
        platform_dir = release_root / platform
        platform_dir.mkdir()
        result = article_results[platform]
        _write_text_exact(
            platform_dir / "article.md",
            f"# {result.cover.headline}\n\n{result.article.body}\n",
        )
        shutil.copyfile(cover_paths[platform], platform_dir / "cover.png")

    xhs_dir = release_root / "xhs"
    xhs_dir.mkdir()
    for index, page_path in enumerate(pages, start=1):
        shutil.copyfile(page_path, xhs_dir / f"page_{index:02d}.png")
    _write_text_exact(xhs_dir / "caption.txt", caption)
    _write_text_exact(xhs_dir / "tags.txt", tags_text)

    return release_root


def _validate_article_inputs(article_results: dict[str, WriterResult]) -> None:
    if type(article_results) is not dict:
        raise TypeError("article_results must be a dict")
    if set(article_results) != set(ARTICLE_PLATFORMS):
        raise ValueError("article_results must cover exactly the five platforms")
    for platform, result in article_results.items():
        if type(result) is not WriterResult:
            raise TypeError(f"article_results[{platform}] must be WriterResult")


def _validate_cover_inputs(cover_paths: dict[str, Path]) -> None:
    if type(cover_paths) is not dict:
        raise TypeError("cover_paths must be a dict")
    if set(cover_paths) != set(ARTICLE_PLATFORMS):
        raise ValueError("cover_paths must cover exactly the five platforms")
    for platform, path in cover_paths.items():
        if type(path) is not _PATH_TYPE:
            raise TypeError(f"cover_paths[{platform}] must be Path")
        if not path.is_file():
            raise ValueError(f"cover_paths[{platform}] does not exist: {path}")


def _validate_xhs_pages(xhs_page_paths: list[Path]) -> tuple[Path, ...]:
    if type(xhs_page_paths) not in (list, tuple):
        raise TypeError("xhs_page_paths must be a list of Path")
    if not xhs_page_paths:
        raise ValueError("xhs_page_paths must not be empty")
    pages = tuple(xhs_page_paths)
    for index, path in enumerate(pages, start=1):
        if type(path) is not _PATH_TYPE:
            raise TypeError(f"xhs_page_paths[{index}] must be Path")
        if not path.is_file():
            raise ValueError(f"xhs_page_paths[{index}] does not exist: {path}")
    return pages


def _serialize_xhs_texts(
    publish_copy: XhsPublishCopyResult,
) -> tuple[str, str]:
    caption = publish_copy.caption
    tags = publish_copy.tags
    for tag in tags:
        if "\n" in tag or "\r" in tag:
            raise ValueError("tags must not contain line breaks")
    return caption, "\n".join(tags) + "\n"


def _write_text_exact(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8", newline="")
