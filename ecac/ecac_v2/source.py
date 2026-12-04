"""Prepare the minimal ECAC V2 source representations from one Markdown file."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
import stat


_PATH_TYPE = type(Path())
_DOCUMENT_TITLE_PATTERN = re.compile(r"^#\s+(.+?)\s*$")
_SECTION_HEADING_PATTERN = re.compile(r"^(#{2,3})\s+(.+?)\s*$")
_REFERENCE_MARKDOWN_HEADING_PATTERN = re.compile(r"^#{1,6}\s+(.+?)\s*$")
_BOLD_HEADING_PATTERN = re.compile(r"^\s*\*\*(.+?)\*\*\s*$")
_HEADING_KEYWORDS = (
    "核心结论",
    "决策依据",
    "鉴别分析",
    "治疗",
    "处置",
    "建议",
    "医生建议",
    "专家提醒",
    "临床提示",
    "患者须知",
    "详细数据",
    "数据支持",
    "证据",
    "证据边界",
    "随访",
    "调护",
    "风险",
    "禁忌",
    "注意事项",
    "参考文献",
)
_REFERENCE_HEADINGS = ("参考文献", "参考来源", "文献依据")


@dataclass(frozen=True, slots=True)
class SourceBlock:
    """One stable, ordered block of source text."""

    block_id: str
    heading: str
    text: str
    order: int


@dataclass(frozen=True, slots=True)
class PreparedSource:
    """The shared reference-free Markdown and its ordered source blocks."""

    title: str
    content_markdown: str
    source_blocks: tuple[SourceBlock, ...]


def prepare_source(*, title: str, markdown_path: Path) -> PreparedSource:
    """Read one Markdown file once and prepare the two V2 source views."""

    if type(title) is not str:
        raise TypeError("title must be str")
    if not title.strip():
        raise ValueError("title must be nonempty")
    if type(markdown_path) is not _PATH_TYPE:
        raise TypeError("markdown_path must be Path")

    markdown_text = _read_markdown_text(markdown_path)
    content_markdown = _strip_terminal_references(markdown_text)
    source_blocks = _build_source_blocks(content_markdown)
    if not source_blocks:
        raise ValueError("Markdown must contain source content")

    return PreparedSource(
        title=title,
        content_markdown=content_markdown,
        source_blocks=source_blocks,
    )


def _read_markdown_text(markdown_path: Path) -> str:
    path_stat = markdown_path.lstat()
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    attributes = getattr(path_stat, "st_file_attributes", 0)
    junction_method = getattr(markdown_path, "is_junction", None)
    is_junction = bool(junction_method()) if callable(junction_method) else False
    if (
        markdown_path.is_symlink()
        or is_junction
        or (reparse_flag and attributes & reparse_flag)
    ):
        raise ValueError("markdown_path must be a regular file")

    resolved_path = markdown_path.resolve(strict=True)
    if not resolved_path.is_file():
        raise ValueError("markdown_path must be a regular file")
    return resolved_path.read_text(encoding="utf-8")


def _strip_terminal_references(markdown_text: str) -> str:
    lines = markdown_text.splitlines(keepends=True)
    line_starts: list[int] = []
    offset = 0
    for line in lines:
        line_starts.append(offset)
        offset += len(line)

    for index in range(len(lines) - 1, -1, -1):
        normalized = _normalize_reference_heading(lines[index])
        if normalized not in _REFERENCE_HEADINGS:
            continue
        if index == 0 or lines[index - 1].rstrip("\r\n").strip():
            continue
        return markdown_text[: line_starts[index]]
    return markdown_text


def _normalize_reference_heading(line: str) -> str | None:
    stripped = line.rstrip("\r\n").strip()
    markdown_match = _REFERENCE_MARKDOWN_HEADING_PATTERN.fullmatch(stripped)
    if markdown_match:
        return markdown_match.group(1).strip()
    bold_match = _BOLD_HEADING_PATTERN.fullmatch(stripped)
    if bold_match:
        return bold_match.group(1).strip()
    return None


def _build_source_blocks(markdown_text: str) -> tuple[SourceBlock, ...]:
    sections = _split_markdown_sections(markdown_text)
    blocks: list[SourceBlock] = []

    for heading, content in sections:
        if not content.strip():
            continue
        for text in _split_content(content):
            if not text.strip():
                continue
            order = len(blocks) + 1
            blocks.append(
                SourceBlock(
                    block_id=f"B{order:03d}",
                    heading=heading,
                    text=text.strip(),
                    order=order,
                )
            )

    return tuple(blocks)


def _split_markdown_sections(markdown_text: str) -> list[tuple[str, str]]:
    lines = markdown_text.split("\n")
    skip_line_numbers = _legacy_title_lines_to_skip(lines)
    sections: list[tuple[str, str]] = []
    current_heading = "Document Start"
    current_is_preamble = True
    current_lines: list[str] = []

    for line_number, line in enumerate(lines, start=1):
        if line_number in skip_line_numbers:
            continue
        if _DOCUMENT_TITLE_PATTERN.match(line.strip()):
            continue

        heading = _detect_section_heading(line)
        if heading is not None:
            content = "\n".join(current_lines).strip()
            if content or not current_is_preamble:
                sections.append((current_heading, content))
            current_heading = heading
            current_is_preamble = False
            current_lines = []
            continue

        current_lines.append(line)

    final_content = "\n".join(current_lines).strip()
    if final_content or not current_is_preamble:
        sections.append((current_heading, final_content))
    return sections


def _legacy_title_lines_to_skip(lines: list[str]) -> set[int]:
    for line_number, line in enumerate(lines, start=1):
        if _DOCUMENT_TITLE_PATTERN.match(line.strip()):
            return {line_number}

    if lines and lines[0].strip():
        match = _BOLD_HEADING_PATTERN.match(lines[0].strip())
        if match and len(match.group(1).strip()) > 10:
            return {1}
    return set()


def _detect_section_heading(line: str) -> str | None:
    stripped = line.strip()
    markdown_match = _SECTION_HEADING_PATTERN.match(stripped)
    if markdown_match:
        return markdown_match.group(2).strip()

    bold_match = _BOLD_HEADING_PATTERN.match(stripped)
    if not bold_match:
        return None
    title = bold_match.group(1).strip()
    if not 2 <= len(title) <= 60:
        return None
    if title.endswith(("。", "！", "？", ".", "!", "?")):
        return None
    if not any(keyword in title for keyword in _HEADING_KEYWORDS):
        return None
    return title


def _split_content(content: str) -> list[str]:
    blocks: list[str] = []
    current: list[str] = []

    for line in content.split("\n"):
        stripped = line.strip()
        if not stripped:
            if current:
                blocks.append("\n".join(current))
                current = []
            continue

        if re.match(r"^(\*|\d+\.)\s+", line) and not line.startswith(" "):
            if current:
                blocks.append("\n".join(current))
            current = [line]
        else:
            current.append(line)

    if current:
        blocks.append("\n".join(current))
    return _merge_leading_sentences(blocks)


def _merge_leading_sentences(blocks: list[str]) -> list[str]:
    merged: list[str] = []
    index = 0
    while index < len(blocks):
        current = blocks[index].strip()
        if index + 1 < len(blocks) and _is_leading_sentence(current):
            merged.append(f"{current}\n{blocks[index + 1].strip()}")
            index += 2
        else:
            merged.append(current)
            index += 1
    return merged


def _is_leading_sentence(text: str) -> bool:
    stripped = text.strip()
    if not stripped.endswith(("：", ":")):
        return False
    text_without_punctuation = re.sub(
        r'[：:，。！？；、（）()【】\[\]""《》<>]',
        "",
        stripped,
    )
    return len(text_without_punctuation) < 30
