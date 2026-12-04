# -*- coding: utf-8 -*-
"""
agent_state.py —— LangGraph 全局共享状态定义

职责：
  1. 定义贯穿整个卡片生成流程的共享状态
  2. 支持增量更新（不覆盖历史）
  3. 记录执行路径和元信息（用于调试和分析）

状态字段说明：
  - 输入层：用户目标、批次配置
  - 素材层：当前卡片对应的素材文本
  - 单卡处理层：当前标题、向量、专区匹配、初稿、质检结果
  - 循环控制：重试计数、当前步骤、下一步动作
  - 输出层：已完成卡片、失败卡片、优质案例数
  - 元信息：Token 消耗、执行时间、路径、错误日志
"""

from typing import TypedDict, List, Optional, Dict, Any
from datetime import datetime


class CardGenerationState(TypedDict, total=False):
    """证据卡片生成系统的全局状态（LangGraph）"""

    # ========== 输入层 ==========
    user_goal: str                          # 用户目标（如"生成10张高血压卡片"）
    task_id: str                            # 批次ID（方向任务下为执行单元 ID：{task_id}__{code}）
    # 卡片入库的业务批次（evidence_card.batch_id）。方向任务下是对外的 task_id，
    # 多个方向的卡片落在同一批次；为空时回落到 task_id（老逻辑不变）。
    # ⚠ 必须在这里声明：LangGraph 会丢弃 State 里未声明的输入键
    card_batch_id: str
    direction: str                          # 定向选题方向名（非方向任务为空）
    batch_size: int                         # 每轮处理的文献数量
    allowed_topic_ids: Optional[List[int]]  # 允许的证据专区ID列表（None=所有）
    specified_topic_id: Optional[int]

    # ========== 素材层 ==========
    materials: str                          # 素材文本（M3 传入 MongoDB 文档片段，专区匹配实体门限使用）

    # ========== 单卡处理层 ==========
    current_title: str                      # 当前处理的标题
    current_title_vector: List[float]       # 当前标题的向量
    matched_topic_id: int                   # 匹配到的证据专区 ID
    matched_topic_name: str                 # 匹配到的证据专区名称
    draft_markdown: str                     # 生成的初稿（Markdown 格式）
    card_id: int                            # MySQL evidence_card 表的卡片 ID
    generation_retryable: bool
    incomplete_card_id: int                 # 内容不达标、已存为残缺卡（status=2）的卡片 ID，不进质检
    markdown_name: str                      # outputs/ 下的文件名 stem（M4 定位源文件的唯一键）
    quality_scores: Dict[str, Any]          # 质检结果 {"score": 85, "passed": True, "issues": [...]}
    metadata: Dict[str, Any]                # 元数据提取结果

    # ========== 循环控制 ==========
    current_step: str                       # 当前节点名称（用于调试）
    next_action: str                        # 下一步动作（路由标签）

    # ========== 输出层 ==========
    completed_cards: List[Dict[str, Any]]   # 已完成卡片列表
    failed_cards: List[Dict[str, Any]]      # 失败卡片列表

    # ========== 元信息 ==========
    total_tokens: int                       # 累计 Token 消耗
    execution_time: float                   # 执行时间（秒）
    execution_path: List[str]               # 执行路径（节点名称序列）
    errors: List[str]                       # 错误日志

    # ========== 时间戳 ==========
    start_time: str                         # 任务开始时间（ISO 格式）
    updated_at: str                         # 最后更新时间（ISO 格式）


def update_state(state: CardGenerationState, **updates) -> CardGenerationState:
    """
    安全地更新状态（不覆盖未指定的字段）

    Args:
        state: 当前状态
        **updates: 要更新的字段

    Returns:
        更新后的状态
    """
    new_state = state.copy()

    # 特殊处理：execution_path 追加而不是覆盖
    if "execution_path" in updates and isinstance(updates["execution_path"], str):
        current_path = new_state.get("execution_path", [])
        # 防御性检查：确保 current_path 是列表
        if not isinstance(current_path, list):
            current_path = []
        current_path.append(updates["execution_path"])
        updates["execution_path"] = current_path

    # 特殊处理：errors 追加而不是覆盖
    if "errors" in updates and isinstance(updates["errors"], str):
        current_errors = new_state.get("errors", [])
        # 防御性检查：确保 current_errors 是列表
        if not isinstance(current_errors, list):
            current_errors = []
        current_errors.append(updates["errors"])
        updates["errors"] = current_errors

    # 更新时间戳
    updates["updated_at"] = datetime.now().isoformat()

    # 应用更新
    new_state.update(updates)

    return new_state
