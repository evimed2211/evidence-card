# -*- coding: utf-8 -*-
"""
llm_router.py —— LLM 智能决策路由器

职责：
  1. 用 LLM 替代硬编码的 if-else 决策逻辑
  2. 根据质检结果、上下文智能决策下一步行动
  3. 支持降级机制（LLM 失败 → 硬编码规则）
  4. 可扩展（新增行动只需修改 Prompt）

可选行动：
  - save_to_memory: 质量合格，保存到优质案例库
  - retry_generation: 质量不够，重新生成
  - skip_card: 多次失败，放弃这个标题
  - ask_user: 不确定，询问用户意见（未来功能）
"""

from workflow.agent_state import CardGenerationState
from loggers import logger
from utils import call_llm  # 复用现有的 Qwen 调用函数
from services.trace_logger import global_trace_logger

# ============================================================
# LLM 决策 Prompt 模板
# ============================================================

DECISION_PROMPT_TEMPLATE = """你是证据卡片生成系统的决策大脑 🧠。

【你的职责】
根据当前卡片的质检结果和上下文，决定下一步最佳行动。

【可选行动】
1. save_to_memory - 质量合格，保存到优质案例库并继续下一张
2. retry_generation - 质量不够，重新生成（调整策略）
3. skip_card - 多次失败或无法修复，放弃这个标题

【决策原则】
✅ 质检通过（passed=True）→ save_to_memory
⚠️ 质检失败 + 重试次数 < {max_retries} → retry_generation
❌ 质检失败 + 重试次数 >= {max_retries} → skip_card
🚨 特殊情况（敏感词过多、严重重复）→ skip_card

【当前状态】
- 标题：{title}
- 质检分数：{score} 分（满分 100）
- 是否通过：{passed}
- 质检问题：{issues}
- 已重试次数：{retry_count} / {max_retries}
- 敏感词数量：{sensitive_words_count}
- Layer 2 重复：{is_duplicate}

【要求】
1. 只返回一个行动名称（save_to_memory 或 retry_generation 或 skip_card）
2. 不要返回任何解释或其他文字
3. 如果不确定，倾向于保守选择（skip_card）

请决策："""


# ============================================================
# LLM 决策路由器
# ============================================================

def llm_decision_router(state: CardGenerationState) -> str:
    """
    LLM 智能决策路由器

    Args:
        state: 当前全局状态

    Returns:
        下一步行动（save_to_memory | retry_generation | skip_card）
    """
    logger.info("=" * 80)
    logger.info("[LLM 路由] 🧠 正在进行智能决策...")
    task_id = state.get("task_id")
    if task_id:
        global_trace_logger.append_log(
            task_id=task_id,
            system_name="卡片生成系统",
            message=f"[LLM 路由] 🧠 正在进行智能决策..."
        )
    logger.info("=" * 80)

    try:
        quality_scores = state.get("quality_scores", {})

        # ==========================================
        # 新增：前置硬编码拦截 (短路逻辑)
        # ==========================================
        # 兼容 audit_agent 的 layer2_blocked 和之前定义的 layer2_duplicate
        is_duplicate = quality_scores.get("layer2_duplicate", False) or quality_scores.get("layer2_blocked", False)

        if is_duplicate:
            logger.warning("[LLM 路由] 🚨 检测到 Layer 2 内容重复，跳过大模型决策，直接判定为 skip_card")
            if task_id:
                global_trace_logger.append_log(
                    task_id=task_id,
                    system_name="卡片生成系统",
                    message="[LLM 路由] 检测到 Layer 2 内容重复，直接判定为 skip_card"
                )
            _log_decision(state, "skip_card", source="hard_rule_duplicate")
            return "skip_card"

        # 构造 Prompt 输入
        prompt_input = {
            "title": state.get("current_title", "")[:50],  # 限制长度
            "score": quality_scores.get("score", 0),
            "passed": "是" if quality_scores.get("passed", False) else "否",
            "issues": ", ".join(quality_scores.get("issues", [])) or "无",
            "retry_count": state.get("retry_count", 0),
            "max_retries": state.get("max_retries", 2),
            "sensitive_words_count": len(quality_scores.get("sensitive_words", [])),
            "is_duplicate": "是" if quality_scores.get("layer2_duplicate", False) else "否"
        }

        # 构造完整 Prompt
        prompt = DECISION_PROMPT_TEMPLATE.format(**prompt_input)

        logger.info(f"[LLM 路由] 输入状态：score={prompt_input['score']}, passed={prompt_input['passed']}, retry={prompt_input['retry_count']}/{prompt_input['max_retries']}")

        # 调用 LLM 决策（使用 qwen-plus，速度快成本低）
        response = call_llm(
            system_prompt="你是一个决策专家，只返回指定的行动名称，不要任何解释。",
            user_prompt=prompt,
            temperature=0  # 确定性决策
        )

        # 提取行动（清理多余文字）
        action = response.strip().lower()

        # 验证返回值是否有效
        valid_actions = ["save_to_memory", "retry_generation", "skip_card"]

        # 模糊匹配（容忍 LLM 返回带解释的文本）
        for valid_action in valid_actions:
            if valid_action in action:
                action = valid_action
                break

        if action not in valid_actions:
            logger.warning(f"[LLM 路由] ⚠️ 无效的决策：{action}，降级为硬编码规则")
            return fallback_decision(state)

        logger.info(f"[LLM 路由] ✅ 决策结果：{action}")
        if task_id:
            global_trace_logger.append_log(
                task_id=task_id,
                system_name="卡片生成系统",
                message=f"[LLM 路由] 决策结果：{action}"
            )

        # 记录决策日志（用于分析和优化）
        _log_decision(state, action, source="llm")

        return action

    except Exception as e:
        logger.error(f"[LLM 路由] ❌ 决策失败：{e}，降级为硬编码规则")
        import traceback
        traceback.print_exc()
        return fallback_decision(state)


# ============================================================
# 降级决策（硬编码规则）
# ============================================================

def fallback_decision(state: CardGenerationState) -> str:
    """
    降级决策（硬编码规则）

    当 LLM 调用失败或返回无效结果时使用

    Args:
        state: 当前全局状态

    Returns:
        下一步行动
    """
    logger.info("[LLM 路由] 使用硬编码降级规则")

    score = state.get("quality_scores", {}).get("score", 0)
    passed = state.get("quality_scores", {}).get("passed", False)
    retry_count = state.get("retry_count", 0)
    max_retries = state.get("max_retries", 2)
    is_duplicate = state.get("quality_scores", {}).get("layer2_duplicate", False)

    # 规则 1：严重重复直接跳过
    if is_duplicate:
        logger.info("[降级决策] Layer 2 重复，跳过")
        action = "skip_card"

    # 规则 2：质检通过 → 保存
    elif passed:
        logger.info(f"[降级决策] 质检通过（分数={score}），保存")
        action = "save_to_memory"

    # 规则 3：质检失败 + 还可以重试 → 重试
    elif retry_count < max_retries:
        logger.info(f"[降级决策] 质检失败，重试 ({retry_count + 1}/{max_retries})")
        action = "retry_generation"

    # 规则 4：质检失败 + 重试次数用完 → 跳过
    else:
        logger.info(f"[降级决策] 多次重试失败，跳过")
        action = "skip_card"

    # 记录降级决策日志
    _log_decision(state, action, source="fallback")

    return action


# ============================================================
# 决策日志记录（用于分析和优化）
# ============================================================

def _log_decision(state: CardGenerationState, action: str, source: str):
    """
    记录决策日志（可选功能，用于后续分析）

    Args:
        state: 当前状态
        action: 决策行动
        source: 决策来源（llm | fallback）
    """
    try:
        import json
        from datetime import datetime
        import os

        # 决策日志文件
        log_dir = ".claude/decision_logs"
        os.makedirs(log_dir, exist_ok=True)
        log_file = f"{log_dir}/decisions.jsonl"

        # 构造日志条目
        log_entry = {
            "timestamp": datetime.now().isoformat(),
            "task_id": state.get("task_id", ""),
            "card_id": state.get("card_id", 0),
            "title": state.get("current_title", "")[:50],
            "score": state.get("quality_scores", {}).get("score", 0),
            "passed": state.get("quality_scores", {}).get("passed", False),
            "retry_count": state.get("retry_count", 0),
            "action": action,
            "source": source  # llm | fallback
        }

        # 追加到日志文件
        with open(log_file, "a", encoding="utf-8") as f:
            f.write(json.dumps(log_entry, ensure_ascii=False) + "\n")

    except Exception as e:
        # 日志记录失败不影响主流程
        logger.debug(f"[LLM 路由] 决策日志记录失败（可忽略）: {e}")


# ============================================================
# 决策统计分析（可选功能）
# ============================================================


# ============================================================
# 测试入口
# ============================================================

