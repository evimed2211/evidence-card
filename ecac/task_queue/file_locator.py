"""Safe exact-title Markdown path location without content reads."""

from __future__ import annotations

import ntpath
from pathlib import Path
import stat


_PATH_TYPE = type(Path())


class MarkdownFileNotFoundError(Exception):
    """The exact direct-child Markdown file is unavailable."""


class InvalidMarkdownSourceTitleError(ValueError):
    """A title cannot identify one exact direct Markdown child."""


def _isJunction(path: Path) -> bool:
    method = getattr(path, "is_junction", None)
    return bool(method()) if callable(method) else False


def _isReparsePoint(path: Path) -> bool:
    attributes = getattr(path.lstat(), "st_file_attributes", 0)
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(reparse_flag and attributes & reparse_flag)


class MarkdownFileLocator:
    """Return the one safe path for an unmodified source title."""

    def __init__(self, markdown_root: Path) -> None:
        if type(markdown_root) is not _PATH_TYPE:
            raise TypeError("markdown_root must be Path")
        try:
            if (
                markdown_root.is_symlink()
                or _isJunction(markdown_root)
                or _isReparsePoint(markdown_root)
            ):
                raise ValueError(
                    "markdown_root must not be a symlink, junction, or reparse point"
                )
            resolved_root = markdown_root.resolve(strict=True)
            if not resolved_root.is_dir():
                raise ValueError("markdown_root must be a directory")
            if _isJunction(resolved_root) or _isReparsePoint(resolved_root):
                raise ValueError(
                    "markdown_root must not be a junction or reparse point"
                )
        except (OSError, RuntimeError) as error:
            raise ValueError("markdown_root must resolve to a safe directory") from error
        self._markdown_root = resolved_root

    def _safeResolvedFile(
        self,
        candidate: Path,
        expected_parent: Path,
        expected_name: str,
    ) -> Path | None:
        """Return the real path when every safety check passes, else None."""
        if candidate.name != expected_name or candidate.parent != expected_parent:
            return None
        try:
            if (
                candidate.is_symlink()
                or _isJunction(candidate)
                or _isReparsePoint(candidate)
                or not candidate.is_file()
            ):
                return None
            resolved = candidate.resolve(strict=True)
            if (
                resolved.parent != expected_parent
                or resolved.name != expected_name
                or not resolved.is_file()
            ):
                return None
        except (OSError, RuntimeError, ValueError):
            return None
        return resolved

    def _safeCardDirectory(self, title: str) -> Path | None:
        """Return the per-card directory <root>/<title> when it is safe, else None."""
        card_directory = self._markdown_root / title
        if card_directory.parent != self._markdown_root:
            return None
        try:
            if (
                card_directory.is_symlink()
                or _isJunction(card_directory)
                or _isReparsePoint(card_directory)
                or not card_directory.is_dir()
            ):
                return None
            resolved = card_directory.resolve(strict=True)
            if (
                resolved.parent != self._markdown_root
                or resolved.name != title
                or not resolved.is_dir()
            ):
                return None
        except (OSError, RuntimeError, ValueError):
            return None
        return resolved

    def locate(self, title: str) -> Path:
        """
        Resolve the source Markdown for a title, supporting two layouts:

          1. <markdown_root>/<title>.md            旧的平铺结构
          2. <markdown_root>/<title>/<title>.md    卡片独占目录（当前生成端产出）

        布局 2 里同目录还有 <title>_知识卡片.md、<title>.docx、
        <title>.article.md、<title>.work_record.json、<title>.qa.json 等产物，
        这里只认与目录同名的那个卡片本体 md，其余一律不匹配。
        两种布局都沿用同一套安全校验：不接受 symlink / junction / reparse point，
        resolve 后的父目录与文件名必须与预期完全一致。
        """
        if type(title) is not str:
            raise InvalidMarkdownSourceTitleError("title must be str")
        drive, _ = ntpath.splitdrive(title)
        if (
            title == ""
            or title in {".", ".."}
            or drive
            or "/" in title
            or "\\" in title
            or "\x00" in title
        ):
            raise InvalidMarkdownSourceTitleError(
                "title must identify one direct Markdown file"
            )

        expected_name = f"{title}.md"

        # 布局 1：直接子文件（向后兼容既有的平铺文件与在途任务）
        flat_candidate = self._markdown_root / expected_name
        resolved = self._safeResolvedFile(
            flat_candidate, self._markdown_root, expected_name
        )
        if resolved is not None:
            return resolved

        # 布局 2：卡片独占目录
        card_directory = self._safeCardDirectory(title)
        if card_directory is not None:
            nested_candidate = card_directory / expected_name
            resolved = self._safeResolvedFile(
                nested_candidate, card_directory, expected_name
            )
            if resolved is not None:
                return resolved

        raise MarkdownFileNotFoundError(
            f"Markdown file not found: {flat_candidate} "
            f"or {self._markdown_root / title / expected_name}"
        )
