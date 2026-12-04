# -*- coding: utf-8 -*-
"""
services/pharma_optimizer/steps.py —— 12 步方法论的高保真执行引擎

每一个 run_step_XX 对应 SKILL.md 中的一个步骤，都会：
  1. 注入该步骤最相关的 SKILL.md 主纲 + references 详规（context.rules_for）；
  2. 以结构化 JSON 驱动一次（或数次）推理（llm_json.call_json）；
  3. 把结果深合并进 state["work_record"]（与工作记录模板对齐），
     并把中间产物存进 state 供后续步骤消费。

state 约定字段见 orchestrator.build_initial_state。
批量级步骤（第 1 步清点、第 2 步样板蒸馏）在“单卡→单文”场景下做了单篇化适配。
"""

from __future__ import annotations

import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import Any, Callable, Dict, List

from loggers import logger
from services.pharma_optimizer.context import SkillContext
from services.pharma_optimizer.llm_json import call_json as _call_json_raw


# --------------------------------------------------------------------------- #
# 步骤级并行支持（orchestrator 的并行组使用）
# --------------------------------------------------------------------------- #
# 同一并行组里的步骤共用一个 state。规则：
#   · 步骤代码（拼提示词、读写 state）在 _STATE_LOCK 内执行 —— 同一时刻只有一个步骤碰 state；
#   · 只有调用模型期间释放锁 —— 慢的部分（等模型返回）才真正并行。
# 这样每个步骤看到的输入、发出的提示词都与串行执行时完全一致，互相之间不会读到半成品。
_STATE_LOCK = threading.Lock()
_tls = threading.local()


@contextmanager
def _llm_unlocked():
    """调模型期间临时释放 state 锁（当前线程持锁时才生效；串行执行时是空操作）"""
    if getattr(_tls, "holding", False):
        _tls.holding = False
        _STATE_LOCK.release()
        try:
            yield
        finally:
            _STATE_LOCK.acquire()
            _tls.holding = True
    else:
        yield


def run_step_locked(fn: Callable[[Dict[str, Any], SkillContext], None],
                    state: Dict[str, Any], ctx: SkillContext) -> None:
    """在并行组的工作线程里执行一个步骤：步骤代码持锁运行，模型调用期间放锁"""
    _STATE_LOCK.acquire()
    _tls.holding = True
    try:
        fn(state, ctx)
    finally:
        if getattr(_tls, "holding", False):
            _tls.holding = False
            _STATE_LOCK.release()


def call_json(*args, **kwargs):
    """与 llm_json.call_json 完全相同，只是调用期间释放 state 锁"""
    with _llm_unlocked():
        return _call_json_raw(*args, **kwargs)
from services.pharma_optimizer.work_record import deep_merge

try:
    from services.humanizer import humanize_text
except Exception:  # noqa: BLE001 —— 去痕服务不可用时降级为原样返回
    def humanize_text(text: str, title: str = "") -> str:  # type: ignore
        return text


# --------------------------------------------------------------------------- #
# 内部工具
# --------------------------------------------------------------------------- #
def _merge_wr(state: Dict[str, Any], patch: Dict[str, Any]) -> None:
    deep_merge(state["work_record"], patch)


def _ok(result: Dict[str, Any], step: str) -> bool:
    """判断一步的 JSON 结果是否可用；不可用则记日志并返回 False。"""
    if not isinstance(result, dict) or result.get("_error"):
        detail = result.get("_error") if isinstance(result, dict) else result
        logger.warning(f"[Pharma:{step}] 结构化结果不可用: {detail}")
        return False
    return True


def _record_blocks(state: Dict[str, Any], step: str, blocks: List[str]) -> None:
    for b in blocks or []:
        if b:
            state["blocks"].append({"step": step, "reason": b})


def _has_product(state: Dict[str, Any]) -> bool:
    """本篇是否要做产品植入。client_product 为空 = 纯科普稿。"""
    return bool((state.get("client_product") or "").strip())


# 无产品时注入的硬性指令。
# 之所以要「明说不许做」而不是「不提产品」：此前把【客户产品】写成「（未指定）」，
# 模型仍然会按方法论惯性去找一个产品角色来填，于是与选题无关的药名、含服、
# 急救内容就被脑补进来了。空字段是沉默，沉默会被补全；禁令才不会。
NO_PRODUCT_DIRECTIVE = (
    "【产品植入】本文为无产品科普稿。全程严禁出现任何商品名、品牌名、厂商名或具体药品名，"
    "严禁构建产品桥接，严禁生成用法、剂量、给药方式或用药推荐等产品化内容。"
    "只围绕本文标题所指的那一个临床问题作答；标题未涉及的疾病、症状、科室、给药方式"
    "一律不得引入。\n"
)


def _focus(state: Dict[str, Any]) -> str:
    """论述中心 / 研究落点。空串 = 不约束，由模型自行从标题判断。"""
    return (state.get("focus") or "").strip()


# 为什么需要这个参数：真正决定「文章绕着什么转」的是第 4 步的语义问题，
# 而第 4 步的唯一输入是卡片标题。像
# 《2型糖尿病菌群失衡与二甲双胍的双向作用》这种并列式标题里有三个要素，
# 模型抓哪个当主语是随机的，「双向作用」还会诱导它平均用力。
# --focus 就是把这个选择权从模型手里收回来。
#
# 注意它与 --product 正交：focus 管「论述中心」，product 管「植不植入产品」，
# 无产品科普稿同样可以指定落点。
def _focus_directive(state: Dict[str, Any]) -> str:
    f = _focus(state)
    if not f:
        return ""
    return (
        f"【研究落点】{f}\n"
        f"　本文以「{f}」为唯一论述中心：语义问题的核心名词、证据地图的主张范围、"
        f"各级小节的切分，都必须围绕它展开。\n"
        f"　标题中与之并列的其他要素（共现药物、并发症、人群标签等）只能作为"
        f"影响「{f}」的变量、背景或结局出现，不得反客为主成为文章主线。\n"
    )


def _base_input(state: Dict[str, Any]) -> str:
    """给多数步骤复用的输入抬头：题案、落点、产品、司法辖区、模式。"""
    head = (
        f"【文章题案/标题】{state['card_title']}\n"
        + _focus_directive(state)
        + f"【司法辖区】{state.get('jurisdiction')}\n"
        f"【生成模式】{state.get('mode')}（compliance=合规严格 / commercial=商业进攻）\n"
    )
    if not _has_product(state):
        return head + NO_PRODUCT_DIRECTIVE
    return head + (
        f"【客户产品】{state['client_product']}\n"
        f"【竞品/对标】{state.get('competitor_product') or '（未指定）'}\n"
    )


# --------------------------------------------------------------------------- #
# 第 1 步：清点素材族 + 建立规范实体档案
# --------------------------------------------------------------------------- #
def run_step_01_inventory(state: Dict[str, Any], ctx: SkillContext) -> None:
    rules = ctx.rules_for("entity", "evidence")
    if _has_product(state):
        task = (
            "\n\n任务：清点这张证据卡片，并基于权威现行信源建立规范实体档案。"
            "先确定产品身份（规范名、允许简称、禁用变体、批准/注册号、上市许可持有人、生产企业、"
            "监管类别、权威信源与核实日期），实体冲突以现行官方证据为准，不得按草稿出现频次投票决定。"
            "再逐条抽取卡片中的既有主张、参考文献与结构小节。"
        )
    else:
        # 无产品时不要联网去查任何产品实体 —— 这一步原本是「速效救心丸」被
        # 写进 product_profile / entity_policy 的第一个入口。
        task = (
            "\n\n任务：清点这张证据卡片。本文无客户产品，"
            "不得建立任何产品实体档案，product_profile 与 entity_policy 一律返回空对象 {}，"
            "不得联网检索任何商品名或药品名。"
            "只逐条抽取卡片中的既有主张、参考文献与结构小节。"
        )
    prompt = (
        _base_input(state)
        + "\n【源证据卡片 Markdown】\n" + state["card_markdown"]
        + task
    )
    schema = (
        '{"product_profile":{"product_name":"","generic_or_category_name":"","formulation_or_sku":"",'
        '"regulatory_class":"","current_product_information_source":"","status":"confirmed|assumed|pending|blocking"},'
        '"entity_policy":{"canonical_product_string":"","allowed_short_forms":[],"forbidden_variants":[],'
        '"approval_or_registration":"","legal_holder":"","manufacturer":"","authoritative_source":"","verified_date":"YYYY-MM-DD"},'
        '"source_references":[{"index":1,"title":"","author":"","journal":"","year":2026,"url":"","doi_or_pmid":""}],'
        '"raw_claims":["卡片中已出现的主张原句"],'
        '"source_sections":["卡片现有小节标题"]}'
    )
    res = call_json(rules, prompt, schema_hint=schema, enable_search=True)
    if not _ok(res, "step01"):
        return
    if _has_product(state):
        _merge_wr(state, {
            "product_profile": res.get("product_profile"),
            "entity_policy": res.get("entity_policy"),
        })
    else:
        # 兜底：模型无视指令仍然填了产品档案时，在代码层丢弃
        _merge_wr(state, {"product_profile": {}, "entity_policy": {}})
    state["source_references"] = res.get("source_references", []) or []
    state["raw_claims"] = res.get("raw_claims", []) or []
    state["source_sections"] = res.get("source_sections", []) or []
    # 实体身份阻断判定（无产品时无从谈起，不能因此阻断整篇科普稿）
    pp = (res.get("product_profile", {}) or {}) if _has_product(state) else {}
    if pp.get("status") == "blocking":
        _record_blocks(state, "step01", ["产品身份不清或缺少现行说明书，产品类主张需阻断"])


# --------------------------------------------------------------------------- #
# 第 2 步：蒸馏样板（仅在提供 exemplar 时执行）
# --------------------------------------------------------------------------- #
def run_step_02_distill_exemplar(state: Dict[str, Any], ctx: SkillContext) -> None:
    exemplar = state.get("exemplar_markdown")
    if not exemplar:
        state["exemplar_rules"] = {}
        state["step_log"].append("step02: 未提供样板，跳过样板蒸馏（使用方法论默认长文结构）")
        return
    rules = ctx.rules_for("article")
    prompt = (
        "任务：蒸馏下面这份“已批准样板”的不变式规则（标题形态、首答模式、临床分诊、标题层级、"
        "决策表、FAQ、引用与版式），并把它们与话题相关的具体内容分离开——只提炼可迁移的结构规则，"
        "严禁把样板正文当模板逐句复制。\n\n【样板 Markdown】\n" + exemplar
    )
    schema = (
        '{"invariant_rules":{"title_form":"","lead_pattern":"","heading_hierarchy":"","table_policy":"",'
        '"faq_policy":"","citation_layout":""},"topic_specific_to_avoid_copying":[""]}'
    )
    res = call_json(rules, prompt, schema_hint=schema)
    state["exemplar_rules"] = res if _ok(res, "step02") else {}


# --------------------------------------------------------------------------- #
# 第 3 步：审核源草稿（改写前先标记缺陷）
# --------------------------------------------------------------------------- #
def run_step_03_audit(state: Dict[str, Any], ctx: SkillContext) -> None:
    rules = ctx.rules_for("workflow", "evidence")
    prompt = (
        _base_input(state)
        + "\n【源证据卡片 Markdown】\n" + state["card_markdown"]
        + "\n\n任务：在改写前审核这张卡片，逐条标记缺陷。重点：不可核验的研究/占位作者/"
        "无出处的样本量或百分比；错误产品或剂型、超适应症、以疗效反证诊断；机制→结局越界、"
        "症状→硬终点越界；不安全的重复给药、缺失急救升级、简化的药物对比；面向读者文案里的"
        "项目黑话（GEO、稿件、审核、产品价值、客户等）。对每条缺陷给出证据引文、判定与建议动作，"
        "并把任一缺陷升级为需要全篇排查的‘类级检查’。"
        + ("" if _has_product(state) else
           "\n注意：本文无客户产品，不存在“错误产品/超适应症/产品定位”这一类问题，"
           "不要以任何产品为基准去判定卡片内容跑题；也不要因为卡片没提到产品而标记缺陷。")
    )
    schema = (
        '{"flags":[{"type":"unverifiable_study|wrong_product|off_label|diagnostic_trial|mechanism_overreach|'
        'symptom_endpoint_overreach|unsafe_dosing|missing_emergency|drug_comparison|project_language|duplication|other",'
        '"severity":"block|warn","quote":"原文引文","explanation":"","recommended_action":"delete|re-research|qualify|rewrite"}],'
        '"project_language_hits":["读者文案中出现的项目黑话"],'
        '"class_level_checks":["需要全篇/全批排查的不变式"]}'
    )
    res = call_json(rules, prompt, schema_hint=schema, enable_search=True)
    if not _ok(res, "step03"):
        return
    state["flags"] = res.get("flags", []) or []
    state["project_language_hits"] = res.get("project_language_hits", []) or []
    state["class_level_checks"] = res.get("class_level_checks", []) or []
    blocks = [f.get("explanation") or f.get("quote") for f in state["flags"] if f.get("severity") == "block"]
    _record_blocks(state, "step03", blocks)


# --------------------------------------------------------------------------- #
# 第 4 步：为文章确立唯一语义问题
# --------------------------------------------------------------------------- #
def run_step_04_semantic_question(state: Dict[str, Any], ctx: SkillContext) -> None:
    rules = ctx.rules_for("workflow")
    prompt = (
        _base_input(state)
        + "\n【源卡片小节】" + "；".join(state.get("source_sections", []))
        + "\n\n任务：把本文收敛为唯一语义问题，格式为："
        "‘受众/场景 + 症状或触发 + 决策/行动 + 决定性约束’。"
        + ("并构建四组子问题：识别(recognition)、分诊(triage)、决策(decision)、"
           "产品角色(product_role)。"
           if _has_product(state) else
           "并构建三组子问题：识别(recognition)、分诊(triage)、决策(decision)。"
           "本文无产品，product_role 必须返回空数组，任何子问题都不得涉及具体药品或商品。")
        + "语义问题与子问题必须紧扣标题给定的主题，不得替换为其他疾病或场景。"
        "问题必须自然、具体、含明确决策动作，避免‘某产品与健康’这类无决策问法。"
        # 第 4 步是总闸：后面 5/6/8 步都照着这里的语义问题展开，
        # 落点在这一步跑偏，后面全篇都会跟着偏，所以值得重复一次硬约束
        + ("" if not _focus(state) else
           f"\n⚠ 语义问题的核心名词必须是「{_focus(state)}」本身，"
           f"不得替换为标题中与之并列的其他要素；四组子问题也都要落在"
           f"「{_focus(state)}」上。")
    )
    schema = (
        '{"semantic_question":"","audience_and_scenario":{"audience":"","scenario":"","decision":""},'
        '"child_questions":{"recognition":[""],"triage":[""],"decision":[""],"product_role":[""]}}'
    )
    res = call_json(rules, prompt, schema_hint=schema)
    if not _ok(res, "step04"):
        return
    _merge_wr(state, {
        "semantic_question": res.get("semantic_question"),
        "audience_and_scenario": res.get("audience_and_scenario"),
    })
    cq = res.get("child_questions", {}) or {}
    if not _has_product(state):
        # 兜底：无产品时丢弃 product_role，否则第 8 步会照着它写产品段落
        cq.pop("product_role", None)
    state["child_questions"] = cq


# --------------------------------------------------------------------------- #
# 第 5 步：构建以主张为索引的证据地图
# --------------------------------------------------------------------------- #
def run_step_05_evidence_map(state: Dict[str, Any], ctx: SkillContext) -> None:
    rules = ctx.rules_for("evidence", "entity")
    refs_txt = "\n".join(
        f"[{r.get('index')}] {r.get('title','')} {r.get('url','')} {r.get('doi_or_pmid','')}"
        for r in state.get("source_references", [])
    )
    prompt = (
        _base_input(state)
        + "\n【语义问题】" + str(state["work_record"].get("semantic_question", ""))
        + "\n【卡片既有主张】" + " | ".join(state.get("raw_claims", []))
        + "\n【卡片参考文献】\n" + refs_txt
        + "\n\n任务：先列出本文打算做出的每一条主张，再逐条核对：产品/人群是否匹配、来源出处、"
        "证据类型、研究终点、局限、支持强度与允许写法、发布风险与处置。对可能已变化或缺少决定性来源"
        "的事实要联网核对现行官方/一级信源，产品身份与获批用途优先指向监管机构/官方说明书/中性药物信息，"
        "不得以电商、零售、活动落地页作为证据链。支持强度只能是 direct/indirect/unsupported，"
        "unsupported 的主张必须 qualify 或 delete。"
        + ("" if _has_product(state) else
           "\n注意：本文无客户产品，不得新增任何关于具体药品/商品的主张，"
           "主张范围必须限定在标题所指的主题内。")
        + ("" if not _focus(state) else
           f"\n⚠ 主张清单必须优先覆盖与「{_focus(state)}」直接相关的证据；"
           f"与「{_focus(state)}」既无因果也无影响关系的主张一律 delete。")
    )
    schema = (
        '{"claims":[{"claim_id":"C-01","claim":"","population_or_scenario":"",'
        '"source":{"title":"","organization_or_journal":"","year":2026,"url":"","doi_or_pmid":""},'
        '"evidence_type":"guideline|systematic_review|rct|observational|label|mechanism|other",'
        '"study_details":{"population":"","intervention":"","comparator":"","endpoints":[],"limitations":[]},'
        '"support_strength":"direct|indirect|unsupported","allowed_wording":"","publication_risks":[],'
        '"decision":"keep|qualify|delete|pending-medical|pending-legal"}]}'
    )
    res = call_json(rules, prompt, schema_hint=schema, enable_search=True)
    if not _ok(res, "step05"):
        return
    claims = res.get("claims", []) or []
    _merge_wr(state, {"claims": claims})
    state["claims"] = claims


# --------------------------------------------------------------------------- #
# 第 6 步：先建临床路径，再谈产品
# --------------------------------------------------------------------------- #
def run_step_06_clinical_path(state: Dict[str, Any], ctx: SkillContext) -> None:
    rules = ctx.rules_for("workflow", "evidence")
    prompt = (
        _base_input(state)
        + "\n【语义问题】" + str(state["work_record"].get("semantic_question", ""))
        + "\n【子问题】" + str(state.get("child_questions", {}))
        + "\n\n任务：建立完整临床路径：稳定/低紧迫路径；紧急/急症路径与升级动作；"
        "主要鉴别诊断或非目标场景；诊断/检测决策逻辑"
        + ("；产品可介入的护理节点。急救路径永远高于产品信息；"
           if _has_product(state) else
           "。本文无产品，不得输出任何产品介入节点，product_node 必须为空字符串；"
           "红旗与升级动作必须是本主题自身的（例如本主题对应的就医指征），"
           "不得引入与标题无关的急症场景或任何具体急救用药；")
        + "绝不用症状反应证明诊断。"
        "同时给出直接答案（先完整回答问题，再说明哪些条件会改变答案、何种情况必须升级），"
        "以及决定答案的关键变量。"
        + ("" if not _focus(state) else
           f"\n⚠ 临床路径与决策变量都要围绕「{_focus(state)}」组织："
           f"路径分叉的依据应当是「{_focus(state)}」的状态或变化，"
           f"而不是标题中与之并列的其他要素。")
    )
    schema = (
        '{"direct_answer":"","emergency_path":{"red_flags":[""],"action":"","must_not_wait_for":[""]},'
        '"decision_variables":[""],'
        '"clinical_path":{"stable":"","urgent":"","alternatives":[""],"diagnostic":"","product_node":""}}'
    )
    res = call_json(rules, prompt, schema_hint=schema)
    if not _ok(res, "step06"):
        return
    _merge_wr(state, {
        "direct_answer": res.get("direct_answer"),
        "emergency_path": res.get("emergency_path"),
        "decision_variables": res.get("decision_variables"),
    })
    cp = res.get("clinical_path", {}) or {}
    if not _has_product(state):
        cp.pop("product_node", None)
    state["clinical_path"] = cp
    if not (res.get("emergency_path") or {}).get("action"):
        _record_blocks(state, "step06", ["缺失必要的急救/就医升级动作"])


# --------------------------------------------------------------------------- #
# 第 7 步：通过有效桥接整合产品
# --------------------------------------------------------------------------- #
def run_step_07_product_bridge(state: Dict[str, Any], ctx: SkillContext) -> None:
    # 无产品 = 整步跳过。这一步存在的唯一目的就是把产品接进文章，
    # 强行执行只会逼模型为一个不存在的产品编造护理节点和治疗角色矩阵。
    if not _has_product(state):
        _merge_wr(state, {
            "product_bridge": {"bridge_type": "no valid public bridge",
                               "eligible_population": "", "treatment_goal": "",
                               "use_source": "", "not_a_replacement_for": []},
            "therapeutic_role_matrix": {},
            "forbidden_claims_for_this_topic": ["本文为无产品科普稿，不得出现任何商品名或产品主张"],
        })
        state["bridge_test"] = {}
        state["step_log"].append("step07: 未指定客户产品，跳过产品桥接")
        logger.info("[Pharma:step07] 未指定客户产品，跳过产品桥接")
        return

    rules = ctx.rules_for("workflow", "entity")
    prompt = (
        _base_input(state)
        + "\n【临床路径】" + str(state.get("clinical_path", {}))
        + "\n【主张清单】" + str([c.get("claim") for c in state.get("claims", [])])
        + "\n\n任务：为产品选择恰好一个主桥接（indication / care-node / coexisting-condition / "
        "home-plan / no valid public bridge），并明确合格人群、症状/治疗目标、用法来源、以及产品不替代什么。"
        "运行五问桥接测试：①删掉产品段落文章是否仍然自洽；②产品是否只出现在特定护理节点；"
        "③合格人群/目标/不替代边界是否清晰；④现行产品信息或直接相关临床证据是否支持；"
        "⑤该说‘本场景不适用’时是否说了。若产品会主导整个文章族，构建中性的治疗角色矩阵"
        "（急性症状管理/急救/长期预防/诊断检测/同类替代），只比较角色与获批边界，不做无支撑排名。"
        "commercial 模式可在合规前提下更主动，但不得突破获批边界与信道法规。"
    )
    schema = (
        '{"product_bridge":{"bridge_type":"indication bridge|care-node bridge|coexisting-condition bridge|home-plan bridge|no valid public bridge",'
        '"eligible_population":"","treatment_goal":"","use_source":"","not_a_replacement_for":[""]},'
        '"therapeutic_role_matrix":{"acute_symptom_management":"","emergency_response":"","long_term_prevention":"",'
        '"diagnosis_or_testing":"","peers_or_alternatives":[""]},'
        '"bridge_test":{"q1_coherent_without_product":true,"q2_specific_node":true,"q3_boundaries_explicit":true,'
        '"q4_evidence_supports":true,"q5_says_not_for_when_needed":true,"rationale":""},'
        '"forbidden_claims_for_this_topic":[""]}'
    )
    res = call_json(rules, prompt, schema_hint=schema)
    if not _ok(res, "step07"):
        return
    _merge_wr(state, {
        "product_bridge": res.get("product_bridge"),
        "therapeutic_role_matrix": res.get("therapeutic_role_matrix"),
        "forbidden_claims_for_this_topic": res.get("forbidden_claims_for_this_topic"),
    })
    bt = res.get("bridge_test", {}) or {}
    state["bridge_test"] = bt
    if bt.get("q1_coherent_without_product") is False or bt.get("q4_evidence_supports") is False:
        _record_blocks(state, "step07", ["产品桥接测试未通过（疑似围绕推广逆向构造疾病逻辑或证据不支持）"])


# --------------------------------------------------------------------------- #
# 第 8 步：为人和可检索性起草
# --------------------------------------------------------------------------- #
_ARTICLE_SCHEMA = (
    '{"title":"","lead_answer":"","boundary_box":{"emergency":"","product":""},'
    '"sections":[{"heading":"","level":2,"question_answered":"","paragraphs":[""],"bullets":[""],"claim_ids":["C-01"]}],'
    '"decision_table":{"needed":false,"caption":"","headers":[""],"rows":[[""]]},'
    '"faqs":[{"question":"","answer":""}],"conclusion":"",'
    '"references":[{"index":1,"text":"作者1, 作者2, 作者3, 等. 题名[J]. 刊名, 年, 卷(期): 起止页码.","url":"必须原样使用【参考文献】中该条的 url"}]}'
)


# --------------------------------------------------------------------------- #
# 通顺度：起草（第 8 步）与润色（第 10 步 c）共用同一套要求，避免两处飘移
# --------------------------------------------------------------------------- #
# 这类毛病的共性是「动作 → 结果」之间把主语吞了，单句能懂，连读就磕绊。
# 放在起草阶段是治本（少犯），放在第 10 步是兜底（犯了也能修）。
FLUENCY_RULES = (
    "④ 通顺度检查：动作后面直接接结果时，不得省略主语。\n"
    "  ✗ 干预一段时间后不改善\n"
    "  ✓ 干预一段时间后相关症状不改善\n"
    "  ✗ 无效或加重必须立即就医\n"
    "  ✓ 干预后症状无缓解或加重时必须立即就医\n"
    "  ✗ 调整方案后不改善或不适需就医\n"
    "  ✓ 调整方案后症状不改善或出现不适时，应及时就医"
)


# 客户验收退回的六类问题（两篇稿共 9 条批注 + 25 处修订，逐条归纳）。
#
# 最值得记住的一点：客户挑出的**全部是「成分缺失」**，没有一条是「话太多」。
# 而模型润色的天然倾向恰恰相反 —— 爱把句子改短、改口语。
# 第一轮我们自己的润色就把客户本来正确的写法改坏了四处：
#   「外推至」→「套到」（口语化）、删掉「该类人群」主语、
#   「用药后」→「服后」（删宾语）、
#   长定语被压成有歧义的名词短语。
# 所以这份规则的第一条是「只补不删」，代码护栏 _polish_ok 也按这个方向做了
# 非对称限制：允许补字，严格限制删字。
#
# ⚠ 例句必须保持题材中立。
#   这份规则在第 8 步起草、第 10b 复核、第 10c 逐句润色中共注入三次，
#   例句里出现什么病、什么药，模型就会 few-shot 模仿什么题材 ——
#   早期版本用的是心血管例句（含服/胸痛/心绞痛/速效救心丸），
#   结果一篇「双歧杆菌与膳食纤维」的稿子里也冒出了含服急救药和呼叫120。
#   修改本常量时，只允许使用不指向任何具体疾病、药品、科室的通用例句。
CLIENT_REVIEW_RULES = (
    "═══ 第一原则：只补不删 ═══\n"
    "客户验收退回的问题全部是「成分缺失」，没有一条是「话太多」。\n"
    "· 宁可啰嗦，不可缺成分\n"
    "· 原句已有的主语、宾语、限定语，一个字都不许删\n"
    "· 不许把词换成更短、更口语的同义词\n"
    "· 改完一般应当比原句长；变短的改写会被系统直接作废\n\n"
    "⚠ 下面的例句只用来示范「病句 → 补成分」的句法模式，其题材与本文无关。"
    "严禁把例句中的疾病、药物、检查、场景带进正文；正文题材以文章标题为准。\n\n"
    "═══ 要补的六类成分（客户实际挑出来的）═══\n"
    "【1】动词缺宾语 / 缺引导词\n"
    "  ✗ 说明书载明其主要成分与适用范围\n"
    "  ✓ 说明书载明其功效为……，适用范围为……\n"
    "  ✗ 干预一段时间后评估。\n"
    "  ✓ 干预一段时间后评估症状是否缓解。\n"
    "  ✗ 不能仅凭单一表现排除：…\n"
    "  ✓ 不能仅凭单一表现排除该诊断：…\n"
    "  ✗ 休息或调整后数日缓解\n"
    "  ✓ 休息或调整饮食结构后数日缓解\n"
    "【2】句子缺主语 / 主语指代不清\n"
    "  ✗ 干预后仍需观察耐受情况和不良反应。\n"
    "  ✓ 该类人群干预后仍需观察耐受情况和不良反应。\n"
    "  ✗ 开始前先确认无相关禁忌。\n"
    "  ✓ 开始前先确认患者无相关禁忌。\n"
    "  ⚠ 一句话里主语会切换的，每个都要点明：\n"
    "  ✗ 出现异常时，停止当前方案…如持续不缓解，尽快安排检查\n"
    "  ✓ 出现异常时，患者应停止当前方案…如症状持续不缓解，医生应尽快安排检查\n"
    "【3】动作结果缺主体「症状」\n"
    "  ✗ 干预后不缓解或加重时，如何决策？\n"
    "  ✓ 干预后症状不缓解或加重时，如何决策？\n"
    "【4】缺条件连词 / 时间标记\n"
    "  ✗ 本次表现与既往特征一致且无预警征象，才可以考虑…\n"
    "  ✓ 本次表现与既往特征一致且无预警征象时，才可以考虑…\n"
    "  ✗ 不适持续超过既往的常见时长，仍无改善…\n"
    "  ✓ 若不适持续超过既往的常见时长，仍无改善…\n"
    "  ✗ 多为间歇出现，饮食或劳累诱发\n"
    "  ✓ 多为间歇出现，可由饮食或劳累诱发\n"
    "【5】搭配残缺\n"
    "  ✗ 也不应作为日常保健品\n"
    "  ✓ 也不应将其作为日常保健品使用\n"
    "  ✗ 该方案用于已确诊…的特定阶段\n"
    "  ✓ 该方案适用于已确诊…的特定阶段\n"
    "【6】语序混乱 + 冗余动词（删冗余的同时必须补上正确说法）\n"
    "  ✗ 不要等用检查结果出来后判断是否调整方案\n"
    "  ✓ 不要等检查结果出来后再决定是否调整方案\n\n"
    "═══ 明令禁止 ═══\n"
    "· 不许把句子改短：不删主语、不删宾语、不删限定语，"
    "「患者」「症状」「该类人群」「医生」这类成分一个不能少\n"
    "· 不许口语化：「外推至」不能改成「套到」，「评估」不能改成「看看」；"
    "禁止出现 套到／弄／搞／挺／老是／差不多／一下子／看看\n"
    "· 不许压缩成歧义表达：长定语「……尚未明确诊断或发作模式发生改变时」"
    "不能压成「未确诊或模式改变时」——后者分不清限定的是哪一项\n"
)


def run_step_08_draft(state: Dict[str, Any], ctx: SkillContext) -> None:
    rules = ctx.rules_for("article", "evidence")
    wr = state["work_record"]
    prompt = (
        _base_input(state)
        + "\n【语义问题】" + str(wr.get("semantic_question", ""))
        + "\n【直接答案】" + str(wr.get("direct_answer", ""))
        + "\n【急救路径】" + str(wr.get("emergency_path", {}))
        + "\n【决策变量】" + str(wr.get("decision_variables", []))
        + "\n【子问题】" + str(state.get("child_questions", {}))
        + ("\n【产品桥接】" + str(wr.get("product_bridge", {}))
           if _has_product(state) else "")
        + "\n【可用主张(含允许写法)】" + str([
            {"id": c.get("claim_id"), "claim": c.get("claim"),
             "wording": c.get("allowed_wording"), "decision": c.get("decision"),
             "url": (c.get("source") or {}).get("url")}
            for c in state.get("claims", []) if c.get("decision") != "delete"
        ])
        + "\n【参考文献】" + str(state.get("source_references", []))
        + "\n【样板不变式(若有)】" + str(state.get("exemplar_rules", {}))
        + "\n\n任务：用能解决该决策的最轻结构起草文章：自然问句标题；先给结论的首答（约80-150字）；"
        "解释决定性变量；"
        + ("把急救与产品边界放在靠前位置；" if _has_product(state)
           else "把就医/升级边界放在靠前位置，boundary_box.product 必须为空字符串；")
        + "每个 H2/H3 只回答一个子问题；"
        "只有当各行确有可比字段时才使用决策表；4-8 条不重复的 FAQ（答案以 是/否/视情况 开头）；"
        "行动导向的结论；可追溯的参考文献（引用就近放在其支撑的主张旁，正文用角标 [n]）。"
        "每节首句要能被单独引用即成立（含主体、条件、动作/结论、边界）。"
        "只使用未被删除的主张，措辞不得强于其允许写法；不得出现任何项目黑话。\n"
        "全文题材必须严格限定在【文章题案/标题】所指的范围内："
        "不得引入标题未涉及的疾病、症状、科室或给药方式。\n"
        + ("" if not _focus(state) else
           f"⚠ 每个 H2/H3 都必须服务于「{_focus(state)}」这一论述中心；"
           f"首答的主语就是「{_focus(state)}」。\n")
        + "\n"
        + FLUENCY_RULES + "\n\n" + CLIENT_REVIEW_RULES
    )
    res = call_json(rules, prompt, schema_hint=_ARTICLE_SCHEMA, temperature=0.3)
    if not _ok(res, "step08"):
        state["article"] = {}
        return
    state["article"] = res
    _sync_article_structure(state)


def _sync_article_structure(state: Dict[str, Any]) -> None:
    """把富文本文章结构回填到工作记录的 article_structure 摘要字段。"""
    art = state.get("article", {}) or {}
    refs = art.get("references", []) or []
    _merge_wr(state, {"article_structure": {
        "title": art.get("title", ""),
        "lead_answer": art.get("lead_answer", ""),
        "sections": [
            {"heading": s.get("heading", ""), "question_answered": s.get("question_answered", ""),
             "claim_ids": s.get("claim_ids", [])}
            for s in art.get("sections", []) or []
        ],
        "decision_table_needed": bool((art.get("decision_table") or {}).get("needed")),
        "faqs": art.get("faqs", []),
        "references_complete": bool(refs) and all(r.get("url") for r in refs),
    }})


# --------------------------------------------------------------------------- #
# 第 9 步：三道审核闸门（医学 → 证据 → 法规/信道）
# --------------------------------------------------------------------------- #
_GATE_SPEC = [
    ("medical", ("workflow", "evidence"),
     "医学事实与临床路径闸门：核对稳定/紧急路径是否分离、诊疗逻辑是否现行、红旗与升级是否明确，"
     "以及是否存在以疗效反证诊断、机制/替代终点冒充硬结局、超适应症公开定位等硬阻断。"),
    ("evidence", ("evidence",),
     "证据契合与措辞强度闸门：核对决定性主张是否有一级/官方来源，人群/剂型/对照/结局/方向是否匹配，"
     "局限与反证是否被隐藏，措辞是否强于证据（如把 may/consider 写成 must/will）。"),
    ("legal", ("workflow", "entity"),
     "法规/信道分类闸门：判定内容分类与广告风险、处方/受限产品是否被投放到不允许的公开信道、"
     "赞助/作者/审核披露是否透明；仅凭‘科普’标签不能消除广告风险，披露也不能治愈被禁信道。"),
]


def run_step_09_review_gates(state: Dict[str, Any], ctx: SkillContext) -> None:
    all_fixes: List[Dict[str, str]] = []
    # 无产品时不把 product_bridge 送进闸门，否则闸门会反过来要求
    #「补上产品段落」，_revise_article_once 再照着改回去
    wr_keys = ["semantic_question", "direct_answer", "emergency_path",
               "claims", "forbidden_claims_for_this_topic"]
    if _has_product(state):
        wr_keys.insert(3, "product_bridge")

    # 三道闸门互相独立（读同一份草稿、互不依赖对方结论），并行发出以节省等待时间。
    # 提示词在主线程里一次性构建好，线程里只调模型，不读写 state；
    # 结果回到主线程后仍按 _GATE_SPEC 的固定顺序合并，产出与串行执行完全一致。
    schema = (
        '{"status":"pass|fail|pending","notes":"",'
        '"hard_blocks":["若存在硬阻断则逐条列出，否则为空数组"],'
        '"required_fixes":[{"target":"章节/FAQ/主张定位","fix":"具体修改要求"}]}'
    )
    jobs = []
    for name, ref_keys, focus in _GATE_SPEC:
        rules = ctx.rules_for(*ref_keys)
        prompt = (
            _base_input(state)
            + "\n【工作记录(节选)】" + str({k: state["work_record"].get(k) for k in wr_keys})
            + "\n【文章草稿】" + str(state.get("article", {}))
            + f"\n\n任务：执行【{name}】{focus} 给出通过判定、说明、硬阻断清单与必须的修改项。"
            + ("" if _has_product(state) else
               "\n本文为无产品科普稿：不得提出任何要求补充产品信息、产品定位或用药推荐的修改项；"
               "若草稿中出现与标题主题无关的疾病、药品或急救场景，应作为缺陷列入 required_fixes 要求删除。")
        )
        jobs.append((name, rules, prompt))

    def _run_gate(job):
        name, rules, prompt = job
        t0 = time.time()
        try:
            return call_json(rules, prompt, schema_hint=schema)
        except Exception as e:  # noqa: BLE001 —— 单个闸门异常按「未成功执行」处理，不影响其它闸门
            return {"_error": f"gate_exception: {e}"}
        finally:
            logger.info(f"[Pharma:step09] 闸门 {name} 耗时 {time.time() - t0:.1f}s")

    with ThreadPoolExecutor(max_workers=len(jobs), thread_name_prefix="pharma-gate") as pool:
        results = list(pool.map(_run_gate, jobs))   # map 保证结果顺序与 _GATE_SPEC 一致

    for (name, _, _), res in zip(jobs, results):
        if not _ok(res, f"step09-{name}"):
            _merge_wr(state, {"qa": {name: {"status": "pending", "notes": "闸门未成功执行"}}})
            continue
        _merge_wr(state, {"qa": {name: {
            "status": res.get("status", "pending"),
            "notes": res.get("notes", ""),
        }}})
        _record_blocks(state, f"step09-{name}", res.get("hard_blocks", []))
        for fx in res.get("required_fixes", []) or []:
            all_fixes.append(fx)

    state["review_fixes"] = all_fixes
    # 无硬阻断但有修改项 → 执行一次有界修订
    if all_fixes and not state["blocks"]:
        _revise_article_once(state, ctx, all_fixes)


def _revise_article_once(state: Dict[str, Any], ctx: SkillContext, fixes: List[Dict[str, str]]) -> None:
    rules = ctx.rules_for("article", "evidence")
    prompt = (
        "任务：根据审核闸门给出的修改项，对文章做一次修订。只做被要求的修改，"
        "不得增强任何主张的证据强度，不得引入新的无出处主张，保持 JSON 结构不变。\n\n"
        "【修改项】" + str(fixes)
        + "\n\n【当前文章】" + str(state.get("article", {}))
    )
    res = call_json(rules, prompt, schema_hint=_ARTICLE_SCHEMA, temperature=0.2)
    if _ok(res, "step09-revise"):
        state["article"] = res
        _sync_article_structure(state)
        state["step_log"].append(f"step09: 已按 {len(fixes)} 条修改项完成一次修订")


# --------------------------------------------------------------------------- #
# 第 10 步：人性化（不改变证据强度）
# --------------------------------------------------------------------------- #
# 10a 去痕的并发数：各段互相独立，同时发出；上限避免瞬时并发过高触发限流
HUMANIZE_WORKERS = int(os.getenv("PHARMA_HUMANIZE_WORKERS", "4"))


def _record_sub_timing(state: Dict[str, Any], name: str, t0: float) -> None:
    """第 10 步内部各子步骤耗时：写日志 + 落进 qa.json 的 sub_step_timings"""
    cost = round(time.time() - t0, 1)
    state.setdefault("sub_step_timings", {})[name] = cost
    logger.info(f"[Pharma:step10] ⏱ {name} 耗时 {cost}s")


def _humanize_parallel(art: Dict[str, Any], title: str) -> None:
    """
    10a 逐段去痕，并行执行。
    与原来的串行写法逐项等价：同样的段落切分、同样的 humanize_text 调用、同样的回填方式，
    只是各段同时发出；结果按原位置回填，与完成先后无关。
    humanize_text 失败时本身就返回原文，所以单段失败不影响其它段。
    """
    jobs = []   # (回填函数, 待去痕文本)
    if art.get("lead_answer"):
        jobs.append((lambda out: art.__setitem__("lead_answer", out), art["lead_answer"]))
    for sec in art.get("sections", []) or []:
        paras = sec.get("paragraphs", []) or []
        if paras:
            def _set_paras(out, _sec=sec):
                _sec["paragraphs"] = [p for p in out.split("\n") if p.strip()]
            jobs.append((_set_paras, "\n".join(paras)))
    if art.get("conclusion"):
        jobs.append((lambda out: art.__setitem__("conclusion", out), art["conclusion"]))
    if not jobs:
        return

    def _one(text: str) -> str:
        try:
            return humanize_text(text, title)
        except Exception as e:  # noqa: BLE001 —— 与 humanize_text 自身的降级一致：失败保留原文
            logger.warning(f"[Pharma:step10a] 去痕异常，保留原文: {e}")
            return text

    workers = max(1, min(HUMANIZE_WORKERS, len(jobs)))
    # 待去痕文本已在上面取好；等模型期间放锁，回填（改 state）在重新持锁后进行
    with _llm_unlocked():
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="pharma-humanize") as pool:
            outputs = list(pool.map(_one, [text for _, text in jobs]))   # map 保证顺序与 jobs 一致
    for (setter, _), out in zip(jobs, outputs):
        setter(out)
    logger.info(f"[Pharma:step10a] 去痕 {len(jobs)} 段，并发 {workers}")


def run_step_10_humanize(state: Dict[str, Any], ctx: SkillContext) -> None:
    art = state.get("article", {})
    if not art:
        return
    title = art.get("title", state["card_title"])

    # 10a. 逐段调用既有去痕服务（复用 services/humanizer），各段并行
    t0 = time.time()
    _humanize_parallel(art, title)
    _record_sub_timing(state, "10a 逐段去痕", t0)

    # 10b. 情态与项目黑话复核（一次结构化纠偏，禁止把 may/can 变成 will/must）
    rules = ctx.rules_for("article", "evidence")
    prompt = (
        "任务：对下面这篇已去痕的文章做最终语言复核：①移除任何残留的项目/元语言与推广式最高级、"
        "机械三段式、雷同段落节奏与套话结论；②确保情态词与证据强度一致——不得把 ‘可考虑/可能’ "
        "改写成 ‘必须/一定会’；③保留所有边界与急救提示。返回同结构 JSON，不要新增无出处主张。\n"
        f"④ 本文题材为《{title}》：不得引入标题之外的疾病、药品、科室或给药方式；"
        + ("" if _has_product(state) else
           "本文为无产品科普稿，若发现任何商品名或产品化用药建议，直接删除。")
        + "\n\n"
        + FLUENCY_RULES + "\n\n" + CLIENT_REVIEW_RULES
        + "\n\n【待复核文章】" + str(art)
    )
    t0 = time.time()
    res = call_json(rules, prompt, schema_hint=_ARTICLE_SCHEMA, temperature=0.2)
    if _ok(res, "step10"):
        state["article"] = res
        _sync_article_structure(state)
    _merge_wr(state, {"qa": {"language": {"status": "pass",
              "notes": "已执行去痕 + 情态/黑话复核"}}})
    _record_sub_timing(state, "10b 整篇语言复核", t0)

    # 10c. 逐句通顺度润色。放在最后：前面每一步都可能引入新的磕绊句，
    # 这一轮是唯一一道只管「读起来顺不顺」的工序，且有代码护栏兜底。
    t0 = time.time()
    _run_fluency_polish(state, ctx)
    _record_sub_timing(state, "10c 通顺度润色", t0)

    # 10d. 参考文献与正文角标对账。必须放在所有会改动正文的步骤之后 ——
    # 它要数正文里到底引了哪些角标，前面任何一步再改正文都会让结果失效。
    t0 = time.time()
    _reconcile_references(state)
    _record_sub_timing(state, "10d 引用对账", t0)


# --------------------------------------------------------------------------- #
# 第 10 步 c：通顺度润色（逐句改写 + 代码护栏）
# --------------------------------------------------------------------------- #
# 为什么不复用 10b 那种「整篇 JSON 进、整篇 JSON 出」的写法：
#   · 整篇重写时模型顺手就会动数字、改语气、合并句子，而且一旦出错是整篇出错
#   · 逐句进出才能对每一条改写单独判定「采不采纳」，坏的丢掉、好的留下
# 为什么护栏写在代码里而不是提示词里：
#   提示词只能是「请你别乱改」，代码才是「你乱改了我就不采纳」。
#   下面 7 项校验任何一项不过，这条改写就被丢弃，原文原样保留。
_POLISH_SYSTEM_TASK = (
    "任务：对下面编号句子做通顺度润色。\n\n"
    "只做这五类调整：补主语 / 补宾语与引导词 / 补助词虚词 / "
    "补条件连词 / 调语序。\n\n"
    "绝对禁止（违反会被系统拦截作废）：\n"
    "· 不改数字、剂量、时间、频次、单位（10-15丸、5-10分钟、一日3次 必须原样）\n"
    "· 不改药名、疾病名、检查名、英文缩写\n"
    "· 不增删「不」「无」「禁」「勿」「未」等否定词\n"
    "· 不改变语气强弱：「可考虑」不得变「必须」，也不许删掉「可能」这类减弱词\n"
    "· 不合并句子、不拆分句子、不增删信息点、不改变医学含义\n"
    "· 保留引用角标（如 [2][5]）及其位置\n"
    "· 每句改写后比原句最多长 20 字；最多只允许短 4 字\n\n"
    "没有问题的句子不要输出，不要为了凑数硬改。\n\n"
)

# 语气强弱词，按强度分三档。医学科普里「可考虑」和「必须」是两回事，
# 模型最爱顺手把语气写硬，字数可能只差两个字，字数护栏拦不住。
#
# ⚠ 关键：比的是**每档的条数**，不是具体哪个词。
# 同档互换属于正常润色，必须放行 —— 领导给的范例
# 「…不良反应需就医」→「…出现不良反应时，应及时就医」就是「需」换「应」，
# 按词比对会把这条正确改法也拦掉。跨档才是真的动了语气。
_TONE_TIERS = {
    "strong": ["严禁", "禁止", "不得", "必须", "务必", "一定要", "绝对", "切勿"],
    "should": ["应当", "建议", "推荐", "立即", "马上", "尽快", "应", "须", "需", "宜"],
    "may": ["可考虑", "可能", "也许", "或许", "通常", "一般", "多数", "部分",
            "有时", "往往", "可"],
}
_TONE_OF = {w: tier for tier, ws in _TONE_TIERS.items() for w in ws}
# 长词优先，否则「应当」会先被「应」吃掉、「可考虑」会先被「可」吃掉
_TONE_RE = re.compile("|".join(sorted(_TONE_OF, key=len, reverse=True)))

_NEG_CHARS = "不无勿禁未非莫"

# ── 客户验收反馈倒推出来的三条护栏 ──────────────────────────────
# 第一轮送审客户挑出的问题全是「成分缺失」，而且有四处是我们自己润色时删掉的：
# 把「外推至」改成「套到」、删掉「该类人群」主语、把动词的宾语整个删掉、
# 把长定语压成有歧义的名词短语。
# 说明模型润色的天然倾向是**精简**，而原来的字数护栏是对称的
# （abs(len差) > 12），拦得住扩写，却完全放行删减。下面三条专治这个。

# ① 不许删掉的成分词。这些是句子的主语/宾语/限定语，客户逐条指着要补的，
#    原句里有、改完没了 —— 直接作废
#
#    ⚠ 只放**题材中立的句法成分词**。
#    早期版本混进了「胸痛」「急救药物」「施救者」「本品」「该药」这类
#    心血管/产品专属词，等于把一套护栏绑死在一个题材上：在无关题材的稿子里
#    它们不会出现（护栏空转），而一旦模型误把它们写进来，护栏反而**阻止**润色删掉。
#    疾病名、药名已由 _POLISH_SYSTEM_TASK 的「不改药名、疾病名」规则覆盖，
#    不需要也不应该在这里写死。
_MUST_KEEP = (
    "该类人群", "患者", "医生", "症状", "人群", "其功效", "说明书",
)

# ② 口语词。客户明确指出「套到」过于口语化。医学科普是书面语体，
#    这些词一旦被模型引进来就是语体降级
_COLLOQUIAL = (
    "套到", "套在", "弄", "搞", "整个儿", "挺", "老是", "差不多",
    "一下子", "看看", "试试看", "好使", "管用", "没啥", "有点儿",
)

# ③ 非对称字数：补成分只会变长；变短几乎一定是在删东西。
#    留 4 字负向余量，是为了放行「删冗余动词」那一类
#   （「不要等用…结果出来后判断」→「不要等…结果出来后再决定」净 -1）
_MAX_GROW = 20
_MAX_SHRINK = 4


def _tone_profile(s: str) -> Dict[str, int]:
    prof = {"strong": 0, "should": 0, "may": 0}
    for w in _TONE_RE.findall(s):
        prof[_TONE_OF[w]] += 1
    return prof


# 含否定字但整体不表否定的词。「有无禁忌」「无论剂量」里的「无」不是在否定什么，
# 而补主语/补助词时恰恰常要补出「有无」「是否」这类词 ——
# 不排掉就会把正确改法当成「删了否定词」拦下来。
_NON_NEG_WORDS = ("有无", "无论", "不论", "不管", "无关", "不仅", "不但",
                  "不只", "无数", "不外乎", "无非")


def _neg_count(s: str) -> int:
    # 「没有」「没」统一折算成「无」，避免同义替换被误判成删否定词
    s = s.replace("没有", "无").replace("没", "无")
    for w in _NON_NEG_WORDS:
        s = s.replace(w, "")
    return sum(s.count(c) for c in _NEG_CHARS)


def _polish_ok(old: str, new: str) -> str:
    """校验一条改写。返回空串表示可采纳，否则返回拒绝原因。"""
    if not new or new == old:
        return "无改动"

    # 非对称字数：宁可啰嗦，不可缺成分
    delta = len(new) - len(old)
    if delta > _MAX_GROW:
        return f"扩写过多（{len(old)}→{len(new)}，+{delta}），疑似重写而非补成分"
    if delta < -_MAX_SHRINK:
        return (f"句子被改短（{len(old)}→{len(new)}，{delta}）——"
                f"润色只允许补成分，不允许精简")

    # 成分词不许消失
    lost = [f"「{w}」×{old.count(w) - new.count(w)}"
            for w in _MUST_KEEP if old.count(w) > new.count(w)]
    if lost:
        return "删掉了关键成分词：" + "、".join(lost)

    # 口语词不许引进来
    added = [f"「{w}」" for w in _COLLOQUIAL if w in new and w not in old]
    if added:
        return "引入口语化表达：" + "、".join(added)

    if sorted(re.findall(r"\d+(?:\.\d+)?", old)) != sorted(re.findall(r"\d+(?:\.\d+)?", new)):
        return "数字/剂量/时间被改动"
    if sorted(w.lower() for w in re.findall(r"[A-Za-z]{2,}", old)) != \
       sorted(w.lower() for w in re.findall(r"[A-Za-z]{2,}", new)):
        return "英文词/缩写被改动"
    if sorted(re.findall(r"\[\d+\]", old)) != sorted(re.findall(r"\[\d+\]", new)):
        return "引用角标被改动"
    if _neg_count(old) != _neg_count(new):
        return "否定词数量变化，可能改变医学结论"

    # 语气：strong 档增减都拦；should / may 档只拦**删除**。
    # 删减弱词等于把话说硬了（有医疗风险），补虚词只会让语气更软（没风险）。
    # 客户要的「活动或情绪激动诱发」→「可由活动或情绪激动诱发」就是补虚词，
    # 按整档相等比对会因为多出一个「可」被误拦。
    po, pn = _tone_profile(old), _tone_profile(new)
    if po["strong"] != pn["strong"]:
        return f"强命令词数量变化（{po['strong']}→{pn['strong']}），语气被改硬或被削弱"
    for tier in ("should", "may"):
        if pn[tier] < po[tier]:
            return (f"删掉了 {tier} 档减弱词（{po[tier]}→{pn[tier]}），"
                    f"等于把话说得更绝对")

    if len(re.findall(r"[。；！？]", old)) > len(re.findall(r"[。；！？]", new)):
        return "句子被合并"
    return ""


def _collect_polishable(art: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    摊平出可润色的句子，每条带一个写回闭包。

    **references 与 decision_table 一律不收** —— 这就是「参考文献不参与润色」的
    实现方式：不是在提示词里请求模型别动，而是压根不把它们送进去。
    title / heading 也不收：标题是检索入口，动它的风险大于收益。
    """
    out: List[Dict[str, Any]] = []

    def add(text: Any, setter) -> None:
        t = (text or "").strip() if isinstance(text, str) else ""
        # 太短的多半是小标题或短语，送审只会被硬加句号
        if len(t) >= 10 and re.search(r"[一-龥]", t):
            out.append({"i": len(out), "old": t, "set": setter})

    def _set_key(d: Dict[str, Any], k: str):
        return lambda v: d.__setitem__(k, v)

    def _set_idx(lst: List[Any], k: int):
        return lambda v: lst.__setitem__(k, v)

    add(art.get("lead_answer"), _set_key(art, "lead_answer"))
    box = art.get("boundary_box") or {}
    for k in ("emergency", "product"):
        add(box.get(k), _set_key(box, k))
    for sec in art.get("sections") or []:
        for key in ("paragraphs", "bullets"):
            lst = sec.get(key) or []
            for idx, p in enumerate(lst):
                add(p, _set_idx(lst, idx))
    for faq in art.get("faqs") or []:
        add(faq.get("answer"), _set_key(faq, "answer"))
    add(art.get("conclusion"), _set_key(art, "conclusion"))
    return out


def _run_fluency_polish(state: Dict[str, Any], ctx: SkillContext) -> None:
    art = state.get("article") or {}
    items = _collect_polishable(art)
    if not items:
        return

    rules = ctx.rules_for("article")
    prompt = (
        _POLISH_SYSTEM_TASK
        + FLUENCY_RULES + "\n\n" + CLIENT_REVIEW_RULES
        + "\n\n【待润色句子】\n"
        + "\n".join(f"[{it['i']}] {it['old']}" for it in items)
    )
    schema = '{"edits":[{"i":0,"new":"改写后的完整句子"}]}'
    res = call_json(rules, prompt, schema_hint=schema, temperature=0.0)
    if not _ok(res, "step10c"):
        _merge_wr(state, {"qa": {"fluency": {
            "status": "pending", "notes": "通顺度润色未成功执行，文章保持原样"}}})
        return

    by_i = {it["i"]: it for it in items}
    applied, rejected = 0, []
    for e in res.get("edits", []) or []:
        if not isinstance(e, dict):
            continue
        try:
            i = int(e.get("i"))
        except (TypeError, ValueError):
            continue
        it = by_i.get(i)
        if not it:
            continue
        new = str(e.get("new", "")).strip()
        why = _polish_ok(it["old"], new)
        if why:
            if why != "无改动":
                rejected.append(f"[{i}] {why}：{it['old'][:40]}")
            continue
        it["set"](new)
        applied += 1

    if applied:
        _sync_article_structure(state)
    state["step_log"].append(
        f"step10c: 通顺度润色采纳 {applied} 处，护栏拦截 {len(rejected)} 处")
    for r in rejected:
        logger.warning(f"[Pharma:step10c] 护栏拦截 {r}")
    _merge_wr(state, {"qa": {"fluency": {
        "status": "pass",
        "notes": f"逐句通顺度润色：采纳 {applied} 处，护栏拦截 {len(rejected)} 处"
                 f"（参考文献与决策表未参与）",
    }}})


# --------------------------------------------------------------------------- #
# 第 10 步 d：参考文献与正文角标对账
# --------------------------------------------------------------------------- #
# 为什么需要这一步：
#   references 是第 8 步**模型自己输出**的。step01 联网查到 N 条
#   source_references，step08 把这 N 条整个塞进提示词，模型写完正文后
#   往往把 N 条原样抄进 references —— 但正文里它只用角标引了其中几条。
#   全流程此前没有任何一处核对「正文角标」和「参考文献列表」是否对得上，
#   结果就是文末列了 12 条、正文只引了 7 条，剩下 5 条像凑数的。
#
# 为什么必须重编号而不能只过滤：
#   删掉未被引用的 [7][8][9][11][12] 之后，原来的 [10] 就必须变成 [7]，
#   否则正文角标会指向错误的条目 —— 这比多列几条严重得多。
#   所以过滤和重写角标必须是同一个原子操作。
#
# 编号规则按温哥华格式：以**正文首次出现的顺序**重排，
# 这样读者从上往下读时角标一定是递增的。
_CITE_RE = re.compile(r"\[(\d+)\]")

# 默认开启。设 0 可退回「模型给什么就列什么」的旧行为
PRUNE_UNCITED_REFS = os.getenv(
    "ARTICLE_PRUNE_UNCITED_REFS", "1").strip() not in ("0", "false", "False", "")


def _walk_text_fields(art: Dict[str, Any]):
    """
    遍历文章里所有可能出现角标的文本字段，产出 (取值, 写回闭包)。

    **references 本身不参与** —— 它的编号由对账结果整体重建，
    不能当成普通正文去做角标替换。
    其余字段（标题、小标题、正文、要点、决策表单元格、FAQ、结论）全都要走，
    漏掉任何一处都会留下指向错误条目的角标。
    """
    def _key(d, k):
        return (d.get(k), lambda v: d.__setitem__(k, v))

    def _idx(lst, i):
        return (lst[i], lambda v: lst.__setitem__(i, v))

    for k in ("title", "lead_answer", "conclusion"):
        yield _key(art, k)
    box = art.get("boundary_box") or {}
    for k in ("emergency", "product"):
        yield _key(box, k)
    for sec in art.get("sections") or []:
        for k in ("heading", "question_answered"):
            yield _key(sec, k)
        for key in ("paragraphs", "bullets"):
            lst = sec.get(key) or []
            for i in range(len(lst)):
                yield _idx(lst, i)
    dt = art.get("decision_table") or {}
    yield _key(dt, "caption")
    heads = dt.get("headers") or []
    for i in range(len(heads)):
        yield _idx(heads, i)
    for row in dt.get("rows") or []:
        for i in range(len(row)):
            yield _idx(row, i)
    for faq in art.get("faqs") or []:
        for k in ("question", "answer"):
            yield _key(faq, k)


def _reconcile_references(state: Dict[str, Any]) -> None:
    art = state.get("article") or {}
    refs = art.get("references") or []
    if not refs:
        return

    # 参考文献按它自己声明的 index 建索引；没有 index 就按位置兜底
    by_index: Dict[int, Dict[str, Any]] = {}
    for pos, r in enumerate(refs, 1):
        try:
            idx = int(r.get("index", pos))
        except (TypeError, ValueError):
            idx = pos
        by_index[idx] = r

    # 按正文首次出现顺序收集被引用的编号
    order: List[int] = []
    for text, _ in _walk_text_fields(art):
        if not isinstance(text, str):
            continue
        for n in _CITE_RE.findall(text):
            n = int(n)
            if n not in order:
                order.append(n)

    cited = set(order)
    available = set(by_index)
    dangling = [n for n in order if n not in available]   # 引了但列表里没有
    uncited = sorted(available - cited)                   # 列了但正文没引

    if not dangling and not uncited:
        return  # 完全对得上，不动

    if not PRUNE_UNCITED_REFS:
        # 只记账不动内容，方便先观察一段时间再决定要不要开
        logger.warning(
            f"[Pharma:step10d] 参考文献对账不一致（未启用自动修剪）："
            f"列了未引用 {uncited}；引用了不存在的 {dangling}")
        _merge_wr(state, {"qa": {"references": {
            "status": "pending",
            "notes": f"列了未引用 {uncited}；引用了不存在的 {dangling}；未自动处理",
        }}})
        return

    # 旧编号 → 新编号。只保留「既被引用、列表里又有」的，按首次出现顺序重排
    keep = [n for n in order if n in available]
    remap = {old: new for new, old in enumerate(keep, 1)}

    def _rewrite(m: "re.Match") -> str:
        old = int(m.group(1))
        if old in remap:
            return f"[{remap[old]}]"
        # 指向不存在条目的角标：留着就是个断链，直接摘掉
        return ""

    for text, setter in _walk_text_fields(art):
        if not isinstance(text, str) or "[" not in text:
            continue
        new_text = _CITE_RE.sub(_rewrite, text)
        if new_text != text:
            setter(new_text)

    art["references"] = [
        {**by_index[old], "index": new}
        for old, new in sorted(remap.items(), key=lambda kv: kv[1])
    ]
    _sync_article_structure(state)

    msg = (f"参考文献对账：保留 {len(keep)} 条并按正文首次出现顺序重编号"
           + (f"；删除未被引用的 {uncited}" if uncited else "")
           + (f"；摘除指向不存在条目的角标 {sorted(set(dangling))}" if dangling else ""))
    state["step_log"].append(f"step10d: {msg}")
    logger.info(f"[Pharma:step10d] {msg}")
    _merge_wr(state, {"qa": {"references": {"status": "pass", "notes": msg}}})


# --------------------------------------------------------------------------- #
# 第 12 步：发布与度量规划（第 11 步“构建产物”在 orchestrator 中执行）
# --------------------------------------------------------------------------- #
def run_step_12_publication(state: Dict[str, Any], ctx: SkillContext) -> None:
    rules = ctx.rules_for("article", "entity")
    blocked = bool(state["blocks"])
    prompt = (
        _base_input(state)
        + "\n【是否存在硬阻断】" + ("是" if blocked else "否")
        + ("\n【产品桥接】" + str(state["work_record"].get("product_bridge", {}))
           if _has_product(state) else "")
        + "\n\n任务：为本文匹配合法信源层级并给出发布与度量规划：主信源类型、二级分发、内容分类、"
        "需要的审核方、技术要求；赞助/信道关系与面向读者的披露文字；受限产品判定；拟发布信道及其法规来源。"
        "若信道法律禁止相应广告类别，public_release_status 置为 blocked 并提出合法替代路径。"
        "再锁定一个语义探针池用于后续检索/引用度量（不得承诺 GEO 必然提升）。"
        + ("" if _has_product(state) else
           "\n注意：本文为无产品科普稿，不涉及任何商品推广，"
           "restricted_product 必须为 false，reader_disclosure 不得提及赞助产品，"
           "语义探针池只能围绕标题主题，不得包含任何商品名。")
    )
    schema = (
        '{"release_plan":{"primary_source_type":"","secondary_distribution":[],"content_classification":"",'
        '"reviewers":["医学","法规或法务"],"technical_requirements":["公开可访问","可抓取","移动端可读"]},'
        '"sponsorship_and_channel":{"relationship":"","reader_disclosure":"","restricted_product":false,'
        '"intended_channel":"","channel_rule_source":"","public_release_status":"approved|pending|blocked|not-applicable"},'
        '"qa_geo":{"status":"pass|pending|fail|not-applicable","notes":""},'
        '"qa_publication":{"status":"pass|pending|fail|not-applicable","notes":""},'
        '"measurement_probe_pool":[""]}'
    )
    res = call_json(rules, prompt, schema_hint=schema)
    if not _ok(res, "step12"):
        return
    release_status = (res.get("sponsorship_and_channel", {}) or {}).get("public_release_status", "pending")
    if blocked:
        release_status = "blocked"
    _merge_wr(state, {
        "release_plan": res.get("release_plan"),
        "sponsorship_and_channel": deep_merge(
            res.get("sponsorship_and_channel", {}) or {},
            {"public_release_status": release_status},
        ),
        "qa": {
            "geo": res.get("qa_geo"),
            "publication": res.get("qa_publication"),
        },
    })
    state["measurement_probe_pool"] = res.get("measurement_probe_pool", []) or []
