# -*- coding: utf-8 -*-
"""
nodes.py —— LangGraph 节点定义

职责：
  1. 将工具组合成有意义的业务节点
  2. 每个节点接收 state，返回 state 更新
  3. 节点内部可以调用多个工具
  4. 支持条件分支（决策节点）

节点列表：
  - card_generation_node: Stage 2-3 生成单张卡片
  - quality_assurance_node: Stage 4-5 质检
  - memory_node: Stage 6 清理同标题的失败卡片
  - finalize_node: 最终汇总
"""

# workflow/nodes.py 顶部
from typing import Dict, Any
import json
import threading
import os
import datetime
# 使用相对路径或绝对路径导入
from .agent_state import CardGenerationState, update_state

from services.dao import CardRepository, EvidenceCardDAO
from services.evidence_card_prompts import get_regenerate_card_id
from services.review_override import card_batch_from_task_id
from loggers import logger
from services.trace_logger import log_trace, SYSTEM_CARD
from workflow.graph_tools import match_topic_tool, generate_card_tool, audit_card_tool
import requests
from services.mongodb import (
    evidence_conversion_collection,
    evidence_conversion_index_collection,
)
from agents.generation_agent import build_markdown_name, build_card_output_dir, write_card_markdown


def _card_batch_id(state: CardGenerationState) -> str:
    """
    卡片的业务批次（evidence_card.batch_id）。
    方向任务下 task_id 是执行单元 ID（{task_id}__{code}），卡片要落到对外的 task_id；
    非方向任务 card_batch_id 为空，回落到 task_id，行为与改造前一致。
    """
    return state.get("card_batch_id") or state.get("task_id", "")


# 卡片元数据边车文件名：写在 outputs/{markdown_name}/ 下，与卡片 md 同目录
CARD_META_FILENAME = "card_meta.json"


def _write_card_meta(state: CardGenerationState, markdown_name: str, card_id: int, score) -> None:
    """
    把卡片的生成上下文（方向、执行单元、业务批次）写成边车文件。

    MySQL evidence_card 只存了业务批次 batch_id，看不出卡片属于哪个方向；
    Word 自动优化（run_batch_optimize.py --watch）要按方向取论述中心，就读这个文件。
    写失败只打日志，不影响卡片主流程。
    """
    try:
        card_dir = build_card_output_dir(markdown_name, create=False)
        if not os.path.isdir(card_dir):
            return
        meta = {
            "card_id": card_id,
            "title": state.get("current_title", ""),
            "task_id": state.get("task_id", ""),
            "card_batch_id": _card_batch_id(state),
            "direction": state.get("direction", "") or "",
            "score": score,
            "created_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        tmp_path = os.path.join(card_dir, CARD_META_FILENAME + ".tmp")
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(meta, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, os.path.join(card_dir, CARD_META_FILENAME))
    except Exception as e:
        logger.warning(f"[节点] 写入卡片元数据失败 card_id={card_id}: {e}")


# ============================================================
# Stage 2-3: 生成单张卡片
# ============================================================
def card_generation_node(state: CardGenerationState) -> Dict[str, Any]:
    """
    Stage 2-3: 生成单张卡片

    流程：
    1. 匹配证据专区（match_topic_tool）
    2. 调用 callingCard 生成初稿（generate_card_tool）

    Returns:
        更新后的状态（包含 draft_markdown, card_id）
    """
    logger.info(f"[节点] 开始生成单张卡片：{state.get('current_title', '')}")

    # 更新执行路径
    execution_path = state.get("execution_path", [])
    execution_path.append("card_generation")
    updates = {"execution_path": execution_path}

    # 步骤 1: 匹配专区
    result1 = match_topic_tool(state)
    updates.update(result1)
    if result1.get("matched_topic_id", 0) == 0:
        logger.warning("[节点] 专区匹配失败，跳过此卡片")
        updates["current_step"] = "generation_failed"
        updates["next_action"] = "skip_card"
        return updates

    # 步骤 2: 生成卡片
    state_with_topic = update_state(state, **result1)
    result2 = generate_card_tool(state_with_topic)
    updates.update(result2)

    if result2.get("card_id", 0) == 0:
        logger.warning("[节点] callingCard 失败，跳过此卡片")
        updates["current_step"] = "generation_failed"
        updates["next_action"] = "skip_card"
    else:
        logger.info(f"[节点] 生成完成：card_id={result2.get('card_id')}")
        updates["current_step"] = "generation_done"
        updates["next_action"] = "quality_check"

    return updates


# ============================================================
# Stage 4-5: 质检
# ============================================================
def quality_assurance_node(state: CardGenerationState, *, user_id: int | None = None) -> Dict[str, Any]:
    """
    Stage 4-5: 质检，并把分数实时落库
    """
    card_id = state.get("card_id", 0)
    logger.info("=" * 80)
    logger.info(f"[节点] quality_assurance_node 开始：card_id={card_id}")
    logger.info("=" * 80)

    # 更新执行路径
    execution_path = state.get("execution_path", [])
    execution_path.append("quality_assurance")
    updates = {"execution_path": execution_path}

    result2 = audit_card_tool(state)
    updates.update(result2)

    score = result2.get("quality_scores", {}).get("score", 0)
    passed = result2.get("quality_scores", {}).get("passed", False)

    logger.info(f"[节点] 质检完成：score={score}, passed={passed}")

    task_id = state.get("task_id", "")
    if card_id and str(card_id) == get_regenerate_card_id(task_id):
        CardRepository.update_card_score(card_id, score)
    elif card_id and passed:
        card = CardRepository.get_card_by_id(card_id)
        if not card:
            raise RuntimeError(f"质检通过的卡片无法读取: card_id={card_id}")
        if state.get("markdown_name"):
            write_card_markdown(state["markdown_name"], state["draft_markdown"])
        EvidenceCardDAO.publish_card_transaction(
            topic_id=card["topic_id"], card_id=card_id, card_title=card["title"],
            core_conclusion_text=card["core_conclusion"], user_id=user_id,
            card_batch_id=state.get("card_batch_id") or card_batch_from_task_id(task_id),
            quality_score=score,
        )
    elif card_id:
        CardRepository.mark_card_quality_failed(card_id, score)

    updates["current_step"] = "qa_done"
    updates["next_action"] = "decision"

    return updates


# ============================================================
# 决策节点（条件路由）
# ============================================================


# ============================================================
# 质检后分流（条件路由）
# ============================================================
def route_after_audit(state: CardGenerationState) -> str:
    """
    质检通过 → "save_to_memory"（进 memory 节点清理同标题的失败卡，再收尾）；
    不通过 → "skip_card"（质检结果已落库，直接收尾）。
    按规则判断，不调用大模型，也不重试。
    """
    quality = state.get("quality_scores", {}) or {}
    score = quality.get("score", 0)
    action = "save_to_memory" if quality.get("passed", False) else "skip_card"
    text = "通过" if action == "save_to_memory" else "未通过，不重试"
    logger.info(f"[质检分流] score={score}，{text}")
    task_id = state.get("task_id")
    trace_msg = (
        f"质量审核通过（{score} 分），正在发布卡片"
        if action == "save_to_memory" else
        f"质量审核未通过（{score} 分），已跳过"
    )
    log_trace(task_id, SYSTEM_CARD, trace_msg)
    return action


# ============================================================
# Stage 6: 清理失败卡片
# ============================================================
def memory_node(state: CardGenerationState) -> Dict[str, Any]:
    """
    Stage 6: 质检通过后，清理同标题、同批次之前生成失败的卡片（status=0 或 2）
    """
    logger.info("=" * 80)
    logger.info(f"[节点] memory_node 开始：card_id={state.get('card_id', 0)}")
    logger.info("=" * 80)

    # 更新执行路径
    execution_path = state.get("execution_path", [])
    execution_path.append("memory")
    updates = {"execution_path": execution_path}

    CardRepository.delete_failed_cards(
        title=state.get("current_title", ""),
        batch_id=_card_batch_id(state),
        exclude_card_id=state.get("card_id", 0)  # 修正此处参数名
    )

    updates["current_step"] = "memory_done"
    updates["next_action"] = "finalize"

    return updates


# ============================================================
# 最终汇总节点
# ============================================================

def finalize_node(state: CardGenerationState) -> Dict[str, Any]:
    """
    最终汇总节点
    """
    logger.info("=" * 80)
    logger.info(f"[节点] finalize_node：{state.get('current_title', '')}")
    logger.info("=" * 80)

    # 更新执行路径
    execution_path = state.get("execution_path", [])
    execution_path.append("finalize")
    updates = {"execution_path": execution_path}

    passed = state.get("quality_scores", {}).get("passed", False)
    # 获取质检分数
    score = state.get("quality_scores", {}).get("score", 0)
    card_id = state.get("card_id", 0)
    title = state.get("current_title", "")
    card_info = {
        "title": title,
        "card_id": card_id,
        "score": score,
        "metadata": state.get("metadata", {}),
        "topic_id": state.get("matched_topic_id", 0),
        "topic_name": state.get("matched_topic_name", "")
    }

    if passed:
        completed = state.get("completed_cards", [])
        completed.append(card_info)
        updates["completed_cards"] = completed
        logger.info(f"[节点] ✅ 卡片已完成：{card_info['title']}")

        task_id = state.get("task_id")

        # 文件名 stem 是 M4 定位源文件的唯一键，必须用生成时实际落盘的那个；
        # 不要在这里按 title 另行拼接，截断规则一旦不一致就会 source_markdown_not_found
        markdown_name = state.get("markdown_name") or build_markdown_name(title, card_id)

        # 卡片元数据边车（方向等），供 Word 自动优化按方向取论述中心
        _write_card_meta(state, markdown_name, card_id, score)

        # # ================= 步骤 7：调用卡片转换接口 =================
        logger.info(f"[生成Agent] 调用卡片转换接口...")
        if task_id:
            # 转换任务按业务批次归档（方向任务下是对外 task_id，而不是执行单元 ID），
            # 同时把执行单元 task_id 记入旁路索引，供 M4 把转换进度准确写回本条 trace
            _call_conversion_api(
                markdown_name,
                _card_batch_id(state),
                card_id,
                trace_task_id=task_id,
            )
            log_trace(
                task_id,
                SYSTEM_CARD,
                f"卡片「{card_info['title']}」已发布，并加入多平台风格转换队列",
                is_card_generated=True,
            )


    else:
        failed = state.get("failed_cards", [])
        failed.append(card_info)
        updates["failed_cards"] = failed
        logger.info(f"[节点] ❌ 卡片失败：{card_info['title']}")

        # 清理之前的废稿缓存数据（如果您还需要的话）
        # 内容不达标的残缺卡 card_id=0（不进质检），要用 incomplete_card_id 排除，
        # 否则 CARD_INCOMPLETE_ACTION=keep 刚存下的残缺卡会在这里被删掉
        CardRepository.delete_failed_cards(
            title=state.get("current_title", ""),
            batch_id=_card_batch_id(state),
            exclude_card_id=state.get("card_id", 0) or state.get("incomplete_card_id", 0)
        )

    updates["current_step"] = "finalized"
    updates["next_action"] = "next_card"

    return updates


# 存储monogdb存储，记录
def _call_conversion_api(
    markdown_name: str,
    task_id: str = None,
    card_id: int = None,
    trace_task_id: str = None,
):
    """
    往 evidence_conversion 投递一条风格转换任务，由 M4 扫描认领。

    :param markdown_name: outputs/ 下的文件名 stem（形如「标题__card_id」），
                          M4 直接用它定位 outputs/{stem}.md 并发布到 releases/{stem}
    :param task_id: 批次 ID
    :param card_id: 卡片 ID，仅写入旁路索引表，不进主表
    :param trace_task_id: 执行轨迹归属 ID（方向任务下为执行单元 ID），仅写入旁路索引表

    ⚠️ document 只能有 title / task_id / status 三个业务字段（加 _id 共四个）。
    ecac 的 _claimPending 对 pending 文档做了 $setEquals 严格白名单校验，
    多任何一个字段这条任务都认领不到——不报错，静默留在 pending。
    卡片维度的区分由 markdown_name 里的 card_id 后缀承担。
    """
    document = {
        "title": markdown_name,
        "task_id": task_id,  # 如果 task_id 为 None 则存为空字符串
        "status": "pending",
    }

    try:
        if evidence_conversion_collection is None:
            logger.error("❌ 数据库集合 evidence_conversion 未初始化")
            return None

        # markdown_name 已含 card_id，天然唯一；用 upsert 做幂等，
        # 同一张卡片重复触发 finalize 不会产生两条重复任务
        result = evidence_conversion_collection.update_one(
            {"title": markdown_name, "status": "pending"},
            {"$setOnInsert": document},
            upsert=True,
        )

        if result.upserted_id is None:
            logger.info(f"⏭️ 已存在同一 pending 转换任务，跳过投递: {markdown_name}")
            return None

        inserted_id = str(result.upserted_id)
        logger.info(f"✅ 数据成功存入 evidence_conversion 表, _id: {inserted_id}")

        # 旁路索引：card_id ↔ 转换任务，便于按卡片反查转换状态与 M4 轨迹归属（不影响主流程）
        try:
            if evidence_conversion_index_collection is not None:
                evidence_conversion_index_collection.insert_one({
                    "conversion_id": inserted_id,
                    "card_id": card_id,
                    "markdown_name": markdown_name,
                    "task_id": task_id,
                    "trace_task_id": trace_task_id or task_id,
                    "created_at": datetime.datetime.now(),
                })
        except Exception as e:
            logger.warning(f"写入 evidence_conversion_index 失败（不影响主流程）: {e}")

        return inserted_id
    except Exception as e:
        logger.error(f"❌ 插入 mongodb 数据失败: {e}")
        return None


