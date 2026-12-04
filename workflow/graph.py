# -*- coding: utf-8 -*-
"""
graph.py —— LangGraph 工作流图编排

职责：
  1. 构建证据卡片生成的状态图（State Graph）
  2. 定义节点之间的连接关系（边和条件边）
  3. 编译为可执行的 Agent

流程图结构（单卡片，M3 generate_scheduler 调用）：
  入口 → 生成(card_generation) ──失败──→ finalize → END
              │成功
              ↓
          质检(quality_assurance) → 按质检结果分流（route_after_audit，不调用大模型）
              ├─ 通过   → memory（清理同标题失败卡）→ finalize → END
              └─ 不通过 → finalize（卡片置 status=0）→ END

注：原多卡片版 build_workflow（选题 → 循环处理多张卡片）已随
evidence_card_test 文献库链路和 interactive_agent 一起下线。
"""

from langgraph.graph import StateGraph, END
from workflow.agent_state import CardGenerationState
from workflow.nodes import (
    card_generation_node,
    quality_assurance_node,
    memory_node,
    finalize_node,
    route_after_audit,
)

def build_single_card_workflow():
    """构建【单张卡片】处理的标准工作流（供 MongoDB Agent 和 批量生成 复用）"""
    workflow = StateGraph(CardGenerationState)

    # 1. 注册核心节点
    workflow.add_node("card_generation", card_generation_node)
    workflow.add_node("quality_assurance", quality_assurance_node)
    workflow.add_node("memory", memory_node)
    workflow.add_node("finalize", finalize_node)

    # 2. 编排连线
    workflow.set_entry_point("card_generation")

    # ================== 🌟 核心修复点 🌟 ==================
    # ❌ 删掉这行硬连线：
    # ✅ 替换为条件连线：根据 next_action 决定去向
    def after_generation(state: CardGenerationState) -> str:
        # 如果节点指定了跳过，或者默认跳过
        next_action = state.get("next_action", "skip_card")
        return "quality_check" if next_action == "quality_check" else "skip_card"

    workflow.add_conditional_edges(
        "card_generation",
        after_generation,
        {
            "quality_check": "quality_assurance",  # 成功生成，去质检
            "skip_card": "finalize"  # 生成失败，直接跳到汇总收尾
        }
    )
    # ======================================================

    # 3. 质检后分流：通过 → memory，不通过 → finalize（不重试）
    workflow.add_conditional_edges(
        "quality_assurance",
        route_after_audit,
        {
            "save_to_memory": "memory",
            "skip_card": "finalize"
        }
    )

    # 4. 收尾连线
    workflow.add_edge("memory", "finalize")
    workflow.add_edge("finalize", END)

    return workflow.compile()
