# -*- coding: utf-8 -*-
"""
graph_tools.py —— 工具化改造（将现有 Agent 的核心方法改造为独立工具）

职责：
  1. 将现有 6 个 Agent 的核心功能封装为独立的工具函数
  2. 每个工具接收 CardGenerationState，返回部分状态更新
  3. 工具函数无副作用，独立可测试
  4. 添加详细 Docstring 供 LLM 理解

工具列表：
  - match_topic_tool: 匹配证据专区
  - generate_card_tool: 生成卡片初稿
  - audit_card_tool: 多维质检
"""
# workflow/graph_tools.py 顶部
from typing import Dict, Any
from .agent_state import CardGenerationState # 使用相对路径
from loggers import logger

# 正确从 agents 目录导入
from agents.audit_agent import AuditAgent
from agents.generation_agent import GenerationAgent

# 正确从 services 目录导入
from services.topic_matcher import topic_matcher

from services.dao import TopicRepository
from services.trace_logger import log_trace, SYSTEM_CARD
from config import CLIENT_REGISTRY, DEFAULT_CLIENT_CONFIG, DEFAULT_TOPIC_ID, DEFAULT_TOPIC_NAME

# ============================================================
# 🌟 全局单例初始化区域（极大提升图节点流转和重试时的性能）
# ============================================================
GLOBAL_AUDIT_AGENT = AuditAgent()

GLOBAL_GEN_AGENT = GenerationAgent()

# ============================================================
# 第二组：单卡生成工具
# ============================================================

def match_topic_tool(state: CardGenerationState) -> Dict[str, Any]:
    """
    匹配证据专区（三级决策）：
      1. 若指定了 specified_topic_id (>0)，直接使用该专区并获取名称，跳过向量匹配；
      2. 若未指定，则根据标题向量进行自动语义匹配；
      3. 若未匹配到或发生异常，使用配置的默认专区兜底。
    """
    title = state.get("current_title", "")
    task_id = state.get("task_id", "")
    specified_id = state.get("specified_topic_id")

    logger.info(f"[工具] 专区分配：标题=【{title}】, 指定专区ID={specified_id}")

    try:
        # ================= 优先级 1：用户显式指定专区 ID =================
        if specified_id and int(specified_id) > 0:
            specified_id = int(specified_id)
            topic_record = TopicRepository.get_topic_by_id(specified_id)
            if topic_record and topic_record.get("title"):
                topic_name = topic_record["title"]
            elif specified_id == DEFAULT_TOPIC_ID:
                topic_name = DEFAULT_TOPIC_NAME
            else:
                topic_name = f"专区_{specified_id}"

            logger.info(f"[工具] ✅ 命中指定专区: {topic_name} (ID={specified_id})")
            log_trace(task_id, SYSTEM_CARD, f"已归类至证据专区「{topic_name}」")
            return {
                "matched_topic_id": specified_id,
                "matched_topic_name": topic_name
            }

        # ================= 优先级 2：自动向量匹配 =================
        # 用全局单例，不要每张卡片都 new 一个：新实例会重新加载全部专区、
        # 重新调 embedding，专区多了之后这是纯粹的浪费
        title_vec = state.get("current_title_vector", [])
        allowed_ids = state.get("allowed_topic_ids")

        # 实体门限要在文本里找专区的核心医学实体。这一步跑在生成之前，还没有正文，
        # 但 materials（素材文本）已经有了，用它补上标题里没写全的实体，
        # 避免「标题只写了通用词、正文才点名药物」的卡片被误杀。
        # 截断是为了控制 in 判断的开销，素材开头信息密度最高。
        card_text = (state.get("materials") or "")[:4000]

        # 不再硬编码阈值：阈值/分差/实体门限统一由 config.TOPIC_MATCH_* 控制。
        # 开启中心化后分数尺度变了（0.05~0.45），写死 0.50 会导致全部落兜底。
        topic_id, topic_name = topic_matcher.match_topic(
            title_vec=title_vec,
            card_title=title,
            card_text=card_text,
            allowed_topic_ids=allowed_ids
        )

        # ================= 优先级 3：向量未命中，默认兜底 =================
        if not topic_id:
            topic_id = DEFAULT_TOPIC_ID
            topic_name = DEFAULT_TOPIC_NAME
            logger.info(f"[工具] 专区向量未匹配到，使用默认兜底专区: {topic_name} (ID={topic_id})")
        else:
            logger.info(f"[工具] 向量匹配专区成功: {topic_name} (ID={topic_id})")

        log_trace(task_id, SYSTEM_CARD, f"已归类至证据专区「{topic_name}」")

        return {
            "matched_topic_id": topic_id,
            "matched_topic_name": topic_name
        }

    except Exception as e:
        logger.error(f"[工具] match_topic_tool 发生异常，触发安全兜底: {e}")
        return {
            "matched_topic_id": DEFAULT_TOPIC_ID,
            "matched_topic_name": DEFAULT_TOPIC_NAME,
            "errors": f"专区匹配异常，降级为默认专区: {e}"
        }

def generate_card_tool(state: CardGenerationState) -> Dict[str, Any]:
    """
    调用 callingCard 生成卡片初稿。

    Args:
        state: 全局状态，需要字段：
            - current_title: 当前标题
            - matched_topic_id: 专区ID（可选，用于 allowed_topic_ids）
            - task_id: 批次ID

    Returns:
        {
            "draft_markdown": "生成的 Markdown 初稿",
            "card_id": 123456
        }
    """

    try:
        # 注意：GenerationAgent.generate_card 需要 materials_list 参数
        # 但我们在工具化时没有传递 materials，因为 GenerationAgent 内部会处理
        # 所以这里传空列表，让 GenerationAgent 自己处理
        result = GLOBAL_GEN_AGENT.generate_card(
            title=state.get("current_title", ""),
            materials_list=[],  # 空列表，GenerationAgent 会自己处理
            task_id=state.get("task_id", ""),
            # 🌟 把 state 里的 matched_topic_id 传给底层 Agent
            topic_id=state.get("matched_topic_id", 0),
            mongo_batch_id=state.get("mongo_batch_id"),  # 🌟 传递 MongoDB 的 task_id
            # 卡片业务批次：方向任务下为对外 task_id，为空时底层回落到 task_id
            card_batch_id=state.get("card_batch_id") or None,
        )

        if result.get("success"):
            card_id = result.get("card_id", 0)
            logger.info(f"[工具] 卡片生成成功，card_id={card_id}")

            # 直接从 result 中获取 markdown，省去一次查库操作
            markdown_content = result.get("markdown", "")

            return {
                "draft_markdown": markdown_content,
                "card_id": card_id,
                "markdown_name": result.get("markdown_name", ""),
                "matched_topic_id": result.get("topic_id", 0),
                "reused": False
            }
        else:
            logger.warning(f"[工具] 卡片生成失败：{result.get('msg')}")
            return {
                "draft_markdown": "",
                "card_id": 0,  # 保持 0：card_generation_node 据此直接跳到 finalize，不进质检
                # 内容不达标的残缺卡：记下 card_id，finalize 清理废稿时要排除它
                "incomplete_card_id": result.get("card_id", 0) if result.get("incomplete") else 0,
                "generation_retryable": result.get("generation_retryable", True),
                "errors": result.get("msg", "生成失败")
            }

    except Exception as e:
        logger.error(f"[工具] generate_card_tool 失败: {e}")
        import traceback
        traceback.print_exc()  # 打印详细错误堆栈
        return {
            "draft_markdown": "",
            "card_id": 0,
            "errors": f"卡片生成失败: {e}"
        }


# ============================================================
# 第三组：质检工具
# ============================================================


def audit_card_tool(state: CardGenerationState) -> Dict[str, Any]:
    """
    多维质检：Layer 2 内容去重 + 敏感词检测 + 质量评分。

    Args:
        state: 全局状态，需要字段：
            - card_id: 卡片ID
            - current_title: 标题
            - draft_markdown: 卡片内容
            - matched_topic_name: 专区名称

    Returns:
        {
            "quality_scores": {
                "score": 85,
                "passed": True,
                "issues": ["缺少统计数据"],
                "layer2_duplicate": False,
                "sensitive_words": []
            }
        }
    """
    logger.info(f"[工具] audit_card_tool 开始：card_id={state.get('card_id', 0)}")

    try:
        audit_agent = AuditAgent()
        card_id = state.get("card_id", 0)
        title = state.get("current_title", "")
        info = state.get("draft_markdown", "")
        zone_name = state.get("matched_topic_name", "通用医学专区")
        task_id = state.get("task_id", "")

        if card_id == 0:
            logger.warning("[工具] card_id 为 0，跳过质检")
            return {"quality_scores": {"score": 0, "passed": False}}

        # 按客户/任务配置解析审核模式（compliance=红线一票否决 / commercial=仅告警）
        card_mode = CLIENT_REGISTRY.get(task_id, {}).get("mode", "compliance")
        # 调用正确的方法名：audit_card
        result = audit_agent.audit_card(
            card_id=card_id,
            title=title,
            info=info,
            zone_name=zone_name,
            task_id=task_id,
            mode=card_mode
        )

        # 转换为统一的质检结果格式
        quality_scores = {
            "score": result.get("score", 0),
            "passed": result.get("passed", False),
            "issues": result.get("issues", []),
            "layer2_duplicate": result.get("is_duplicate", False),
            "sensitive_words": result.get("sensitive_words", [])
        }

        logger.info(f"[工具] 质检完成：score={quality_scores['score']}, passed={quality_scores['passed']}")
        return {"quality_scores": quality_scores}

    except Exception as e:
        logger.error(f"[工具] audit_card_tool 失败: {e}")
        import traceback
        traceback.print_exc()
        return {
            "quality_scores": {"score": 0, "passed": False},
            "errors": f"质检失败: {e}"
        }


# ============================================================
# 工具列表（供 LangGraph 注册）
# ============================================================

# 按执行顺序分组

GENERATION_TOOLS = [
    match_topic_tool,
    generate_card_tool,
]

QUALITY_TOOLS = [
    audit_card_tool,
]

# 全部工具
ALL_TOOLS = GENERATION_TOOLS + QUALITY_TOOLS
