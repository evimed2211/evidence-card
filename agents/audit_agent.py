# -*- coding: utf-8 -*-
"""
audit_agent.py —— 审核 Agent（证据卡片生成 SOP 第四步：多维质检与审核）

职责（对应《证据卡片生成 SOP.md》第四步 & 《...升级计划 v2》第四章 Layer 2 + 综合质检）：
  1. 综合质检（三项检查）：
     - 内容连贯性检测（check_content_interruption）
     - 规则合规检测（check_local_rules）
     - 综合质量打分（score_data）
  2. 最多 2 轮送审（首次 + 重写 1 次）；
  3. 失败后更新 MySQL evidence_card.status = 0。

"""

import json
from concurrent.futures import ThreadPoolExecutor
from typing import Dict
from utils import call_llm, extract_json_from_text
from loggers import logger
from services.trace_logger import log_trace, SYSTEM_CARD
from services.dao import CardRepository
from agents.memory_agent import MemoryAgent
from config import LLM_MODEL_MULTI_FLASH

PASS_SCORE_THRESHOLD = 10


# =========================================================
# 底层质检 Prompt 工具方法 (原 audit.py 迁移而来)
# =========================================================

# """Step 1: 评分"""
def score_data(title, info):

    system_prompt = """你是一名资深的医学文献质量与 GEO（生成式引擎优化）采纳度评估专家。
        你的任务是对给定的医学文献"核心结论/卡片正文"进行质量打分和 GEO 采纳度评估。
        满分为 100 分。请务必客观严谨，并以 JSON 格式输出评估结果。"""


    user_prompt = f"""
        请根据以下评价维度和标准，对提供的医学文献标题及其核心结论进行打分。

        ### 1. 输入数据
        文献标题 (Title):{title}
        核心结论/正文 (Core Conclusion): {info}
        ---
        ### 2. 评分维度与标准 (总分 100 分)
        
        A. 核心主旨契合度 (25分) [核心指标]
           - 结论内容与标题高度呼应，直接且准确地回答标题隐含的临床问题。
           - 扣分项：答非所问（扣 15-25 分）；遗漏关键变量（扣 5-15 分）。
        
        B. 逻辑一致性与自洽 (25分) [核心指标]
           - 结论内部逻辑严密，因果关系清晰，无前后矛盾。
           - 扣分项：前后矛盾或逻辑谬误（扣 15-25 分）；拼凑感强（扣 5-10 分）。
        
        C. GEO 引用采纳度与数据密度 (30分) [新增 GEO 核心指标]
           - **数据量化密度 (15分)**：是否包含具体的统计学数据/结局数据（如 RR、HR、95%CI、具体有效率、分钟数等）。若全篇均为“显著改善”、“明显提升”等纯定性词汇，直接扣 10-15 分。
           - **结构化与切片适读性 (10分)**：段落是否有明确小标题，段落首句是否直接给出答案（方便 AI 抽取 Snippet）。
           - **文献规范引用 (5分)**：正文中是否有明确的角标引用（如），且文末是否有对应文献列表。
        
        D. 医学严谨性与客观性 (10分)
           - 表述客观克制，准确界定结论适用范围，无过度推断与绝对化夸大词汇（如“100%彻底治愈”）。
        
        E. 专业表达与精炼度 (10分)
           - 医学术语准确，无口语化和明显语病。

        ---
        ### 3. 输出要求
        请严格按照以下 JSON 格式输出，不要包含任何 Markdown 代码块标记（如 ```json 等），仅输出纯文本 JSON 字符串：
        {{
            "score": <0-100之间的整数>,
            "reasoning": "简要说明打分理由，指出优点和具体的扣分点（不超过100字）。",
            "dimensions": {{
                "alignment": <A维度得分>,
                "logic": <B维度得分>,
                "geo_citability": <C维度得分>,
                "rigor": <C维度得分>,
                "professionalism": <D维度得分>
            }},
            "suggestion": "如果有改进空间，用一句话给出修改建议；如果是满分，则留空。"
        }}
        """

    result_text = call_llm(system_prompt, user_prompt, LLM_MODEL_MULTI_FLASH)
    return extract_json_from_text(result_text)

def check_content_interruption(title, info):
    """审核: 标题与内容断裂 (宽容版)"""
    system_prompt = """你是一个注重临床实用性的医学内容审核专家。你的核心审核原则是"宽容匹配"：只要标题与内容有合理的逻辑关联，
    且不产生严重的临床误导，即视为无断裂。

    请严格按照以下【宽松标准】进行判断：

    【判定为存在断裂（has_issue=true）的情况】（仅限严重偏离，需谨慎判定）
    1. 完全矛盾：结论与标题表达的核心方向完全相反（如标题宣称某药"有效/安全"，结论却明确指出"无效/风险极高"）。
    2. 主题脱节：标题与结论讨论的疾病、药物或核心机制完全无关。

    【判定为不存在断裂（has_issue=false）的情况】（绝大多数情况应归于此类）
    1. 概念泛化包容：标题使用了宽泛的疾病/人群概念（如"糖尿病"、"老年人"），而结论针对的是具体的亚型（如"2型糖尿病合并肾病"、"75岁以上高血压老人"）。
    这是正常的标题吸引策略，不算断裂。
    2. 局部支撑：结论只回答或支撑了标题中的部分核心变量或次要变量，只要大方向一致即可。
    3. 隐性关联：标题提出一个临床疑问或方向，结论给出了前提条件、用药细节或机制延伸，只要专业人员能看出两者在同一个大语境下即可。
    4. 程度差异：标题语气较为绝对或吸睛，但结论语气较为保守或有条件限制，只要不构成完全反转，均算通过。

    请坚持"疑罪从无"的原则：如果不确定是否断裂，一律判定为不存在断裂（false）。

    必须严格返回JSON格式：{"has_issue": boolean, "reason": "说明"} (has_issue为true代表存在严重断裂或严重不一致)"""

    user_prompt = f"【文章标题】：{title}\n【核心结论】：{info}"

    res = call_llm(system_prompt, user_prompt, LLM_MODEL_MULTI_FLASH)
    return extract_json_from_text(res)

def check_local_rules(title, info, local_rules):
    """
    利用大模型一次性检查当前文本是否违背了本专区的任何一条避坑指南。
    引入中西医双体系识别，动态调整量化指标的审核尺度。
    """
    # 强制切片，最多只允许 20 条规则参与拼装
    safe_rules = local_rules[:20]
    rules_str = "\n".join([f"{i + 1}. {r}" for i, r in enumerate(safe_rules)])

    sys_prompt = """你是一个注重临床实际应用且极度宽容的医学文本质检官。
            你的核心审核原则是“抓大放小”：只有当文本【严重、实质性地】违背了避坑规则，且会导致明显的临床误导或重大事实错误时，才判定为违反。
            对于语义上的合理聚焦、常识性省略、或轻微的表述不完美，一律予以放行。"""

    user_prompt = f"""
    文章标题: {title}
    核心结论: {info}

    专属避坑规则：
    {rules_str}

    【审核红线与宽容豁免条件（请严格执行）】：
    在执行上述规则时，请务必遵循以下“疑罪从无”的宽容原则：

    1. 概念合理聚焦（针对“研究对象范围不一致”类规则）：如果标题是宽泛概念（如“心功能不全”、“糖尿病”），而结论聚焦于该疾病最核心、最常见的亚型或特定阶段（如“心力衰竭”、“2型糖尿病”），在临床语境下属于合理的细化探讨，绝对【不算】违规！
    2. 跨体系数据豁免：
       - 如果是【西医/现代医学】：虽然鼓励提供详细的量化数据，但如果结论已经给出了极其明确的临床决策方向（如“可以使用”、“禁忌”、“会增加死亡风险”），即便缺少具体的微观统计学数值，也视为临床可用，【不作】拦截。
       - 如果是【中医/中西医结合】：完全豁免微观生化/统计学指标要求。只要能表达核心病机或理法方药逻辑，即算合规。
    3. 语气与修辞宽容：只要大方向事实正确，不要因为少量的语气词、修饰词去判定违规。

    请结合上述【宽容豁免条件】，判断该结论是否发生了【致命且不可接受】的违规？
    如果不确定，或者觉得“虽然不太完美但临床上这么说也说得通”，请一律输出 "has_issue": false。

    返回JSON格式：{{"has_issue": boolean, "reason": "如果违反，说明具体违反哪条规则及表现；如果没有，请填无"}}
    """

    res = call_llm(sys_prompt, user_prompt, LLM_MODEL_MULTI_FLASH)
    return extract_json_from_text(res)


# =========================================================
# 审核 Agent
# =========================================================

class AuditAgent:
    def __init__(self, memory_agent=None):
        # 依赖注入记忆中枢，用于读取专区规则
        self._memory_agent = memory_agent

    @property
    def memory_agent(self) -> MemoryAgent:
        if self._memory_agent is None:
            self._memory_agent = MemoryAgent()
        return self._memory_agent

    def audit_card(self, card_id: int, title: str, info: str, zone_name: str = "通用医学专区", task_id: str = "", mode: str = "compliance") -> Dict:
        log_prefix = f"[审核Agent card_id={card_id} title={title[:20]}]"
        logger.info(f"{log_prefix} 开始审核...")


        # Step 2: 综合质检
        current_info = self._clean_info(info)
        audit_result = self._comprehensive_audit(title, current_info, zone_name, log_prefix, task_id, mode)

        return {
            "passed": audit_result["passed"],
            "score": audit_result["score"],
            "feedback": audit_result["feedback"],
            "layer2_blocked": False,
            "is_duplicate": False,
            "issues": audit_result.get("issues", [])
        }

    def _comprehensive_audit(self, title: str, info: str, zone_name: str, log_prefix: str, task_id: str, mode: str = "compliance") -> Dict:
        def check_zone_rules(title: str, info: str) -> Dict:
            local_rules = self.memory_agent.retrieve_local_memories(zone_name)
            return check_local_rules(title, info, local_rules) if local_rules else {}

        checks = (
            ("检查 1/3: 内容连贯性...", check_content_interruption),
            ("检查 2/3: 规则合规...", check_zone_rules),
            ("检查 3/3: 综合质量打分...", score_data),
        )
        log_trace(
            task_id, SYSTEM_CARD,
            f"正在对「{title}」进行质量审核（连贯性、合规性与循证评分）...",
        )
        with ThreadPoolExecutor(max_workers=len(checks)) as executor:
            futures = [executor.submit(check, title, info) for _, check in checks]
            for message, _ in checks:
                logger.info("%s %s", log_prefix, message)
            continuity_result, rules_result, score_result = (future.result() for future in futures)

        feedback_reasons = []
        has_fatal_issue = False
        if continuity_result.get("has_issue"):
            has_fatal_issue = True
            reason = continuity_result.get("reason")
            feedback_reasons.append(f"【标题内容断裂】: {reason}")
            logger.info(f"{log_prefix} 连贯性检测失败: {reason}")

        if rules_result.get("has_issue"):
            has_fatal_issue = True
            reason = rules_result.get("reason")
            feedback_reasons.append(f"【违背专区硬规】: {reason}")
            logger.warning(f"{log_prefix} 规则合规检测失败: {reason}")

        score = score_result.get("score", 0)
        if score < PASS_SCORE_THRESHOLD:
            feedback_reasons.append(f"【得分过低({score}分)】: {score_result.get('reasoning', '')}")
            logger.warning(f"{log_prefix} 质量打分 {score} < {PASS_SCORE_THRESHOLD}")

        # 合规红线词表检查已下线（原代码见 git 历史），字段保留为空列表以兼容调用方
        compliance_issues = []

        return {
            "passed": not has_fatal_issue and score >= PASS_SCORE_THRESHOLD,
            "score": score,
            "feedback": " | ".join(feedback_reasons),
            "compliance_issues": compliance_issues,
        }

    def _clean_info(self, info: str) -> str:
        if isinstance(info, str):
            try:
                data = json.loads(info)
                if isinstance(data, dict) and data.get("coreConclusion"):
                    return "\n".join([f"- {item.get('content', '')}" for item in data["coreConclusion"]])
            except Exception:
                pass
        return str(info).strip()
