"""
Prompt 文件加载工具。

从 prompts/ 目录读取 markdown 格式的 prompt 文件，
解析出 System Prompt 和 User Prompt 模板。
"""

import re
from functools import lru_cache
from pathlib import Path

PROMPTS_DIR = Path(__file__).parent / "prompts"


@lru_cache(maxsize=16)
def load_prompt(name: str, stage: str | None = None) -> tuple[str, str]:
    """
    加载 prompt 文件，返回 (system_prompt, user_template)。

    Args:
        name:  prompt 文件名（不含 .md 后缀），如 "prompt_A_社会热点医学关联分析_v1"
        stage: 对于多阶段 prompt（如 B1/B2），指定阶段名称

    Returns:
        (system_prompt, user_template) 两个字符串。
        user_template 中的占位符格式为 {field_name}，由调用方 .format() 填充。
    """
    path = PROMPTS_DIR / f"{name}.md"
    if not path.exists():
        raise FileNotFoundError(f"Prompt 文件不存在: {path}")

    content = path.read_text(encoding="utf-8")

    if stage:
        # 多阶段文件：找到对应阶段的 System/User 块
        stage_pattern = rf"##\s+阶段\s+{re.escape(stage)}.*?(?=##\s+阶段|\Z)"
        stage_match = re.search(stage_pattern, content, re.DOTALL)
        if not stage_match:
            raise ValueError(f"在 {name} 中未找到阶段 {stage}")
        content = stage_match.group(0)

    system = _extract_block(content, "System Prompt")
    user = _extract_block(content, "User Prompt")

    if not system or not user:
        raise ValueError(f"Prompt 文件 {name} 缺少 System Prompt 或 User Prompt 块")

    return system.strip(), user.strip()


def _extract_block(content: str, block_name: str) -> str:
    """
    提取 "{block_name}" 标题下的内容。

    标题层级兼容 ## ~ ####（不同 prompt 文件层级不统一），
    标题文字允许带后缀（如 "System Prompt（B1）"、"User Prompt 模板"、"User Prompt 阶段"）。

    区分两种块：
      - 代码块型（如 User Prompt 下紧跟 ```...```）：返回代码块内容。
        代码块内部可能含 ### 子标题或 --- 分隔，需整体提取，不被其干扰。
      - 纯文本型（如 System Prompt 下为段落）：返回到下一个标题 / --- 之前的文本，
        不越界吞掉后续 section 的代码块。
    """
    # 找到标题行：2~4 个 #，block_name 后允许任意后缀
    header_pattern = rf"^#{{2,4}}\s+{re.escape(block_name)}[^\n]*\n"
    header_match = re.search(header_pattern, content, re.MULTILINE)
    if not header_match:
        return ""

    after_header = content[header_match.end():]

    # 当前 section 的纯文本边界：下一个 ## 起标题 或 --- 分隔线
    boundary_match = re.search(r"\n#{2,4}\s|\n---\s*\n", after_header)
    boundary = boundary_match.start() if boundary_match else len(after_header)

    # 第一个代码块。仅当它在 section 边界之前开始时，才视为本块的代码块
    code_block = re.search(r"```[^\n]*\n([\s\S]+?)```", after_header)
    if code_block and code_block.start() < boundary:
        return code_block.group(1)

    # 纯文本型：截断到边界，避免吞掉后续 section
    return after_header[:boundary].strip()
