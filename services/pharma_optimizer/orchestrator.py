# -*- coding: utf-8 -*-
"""
services/pharma_optimizer/orchestrator.py —— 单卡 → 单文 的 12 步优化总编排

把一张 Markdown 证据卡片，按 SKILL.md 的方法论逐步优化，最终产出：
  - <标题>.docx              最终 Word 文章（python-docx）
  - <标题>.article.md        与 Word 对应的 Markdown 边车
  - <标题>.work_record.json  完整文章工作记录（可被 validate_work_record.py 校验）
  - <标题>.qa.json           质检与阻断汇总

执行顺序说明：方法论第 11 步“构建产物”依赖第 12 步给出的披露与发布状态，
因此实际执行顺序为 1-10 → 12（发布规划）→ 11（渲染+质检），numbering 保持不变。
"""

from __future__ import annotations

import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional

from loggers import logger
from config import LLM_MODEL_DEFAULT

from services.pharma_optimizer.context import get_context
from services.pharma_optimizer.work_record import fresh_work_record, write_record, deep_merge
from services.pharma_optimizer import steps
from services.pharma_optimizer import qa_gate
from services.pharma_optimizer.docx_renderer import render_styled_document
from services.pharma_optimizer.references import standardize_references

# 互不依赖的步骤并行执行（1/2/3、5/6、10/12）。设为 0 可退回完全串行，便于对比或排查
PARALLEL_STEPS = os.getenv("PHARMA_PARALLEL_STEPS", "1").strip().lower() not in ("0", "false", "no")


@dataclass
class OptimizeResult:
    card_title: str
    success: bool
    docx_path: Optional[str] = None
    article_md_path: Optional[str] = None
    work_record_path: Optional[str] = None
    qa_report_path: Optional[str] = None
    release_status: str = "pending"
    blocks: List[Dict[str, str]] = field(default_factory=list)
    qa_reports: Dict[str, Any] = field(default_factory=dict)
    error: str = ""


# --------------------------------------------------------------------------- #
# 输入解析
# --------------------------------------------------------------------------- #
def _read_md(path: str) -> str:
    with open(path, "r", encoding="utf-8") as f:
        return f.read()


def _title_from_markdown(md: str, fallback: str) -> str:
    for line in md.splitlines():
        s = line.strip()
        if s.startswith("#"):
            return s.lstrip("#").strip() or fallback
    return fallback


def _safe_name(title: str) -> str:
    return re.sub(r'[\\/:*?"<>|]', "_", title)[:60].strip() or "article"


# --------------------------------------------------------------------------- #
# 产品/题材泄漏兜底扫描
# --------------------------------------------------------------------------- #
# 为什么需要这一道：前面每一步的约束都是写在提示词里的，模型不照做没有任何代价。
# 这里在渲染成 docx 之前扫一遍最终 article，把「与本文无关的产品/急救用药词」
# 记成 flag 并打日志，让问题在 qa.json 里留痕，而不是等客户在 Word 里发现。
#
# 词表只覆盖最常被模型脑补进来的心血管急救类词（历史事故就出在这一类），
# 需要时直接在这里增补即可。
_PRODUCT_LEAK_WORDS = (
    "速效救心丸", "麝香保心丸", "复方丹参滴丸", "丹参滴丸", "硝酸甘油",
    "舌下含服", "含服",
)


def _scan_product_leak(article: Dict[str, Any], client_product: str) -> List[str]:
    """返回正文里出现、但与本文产品无关的用药词。"""
    blob = json.dumps(article, ensure_ascii=False)
    if client_product:
        # 本文确实就是这个产品时，它自己出现是合法的
        blob = blob.replace(client_product, "")
    return sorted({w for w in _PRODUCT_LEAK_WORDS if w in blob})


def build_initial_state(
    *, card_title: str, card_markdown: str, client_product: str, competitor_product: str,
    mode: str, jurisdiction: str, language: str, exemplar_markdown: Optional[str],
    focus: str = "",
) -> Dict[str, Any]:
    ctx = get_context()
    wr = fresh_work_record(ctx)
    # 顶层元数据
    slug = re.sub(r"\s+", "-", _safe_name(card_title))[:30]
    prod = re.sub(r"\s+", "-", (client_product or "PRODUCT"))[:20]
    deep_merge(wr, {
        "document_id": f"{prod}-{slug}-{datetime.now().strftime('%Y%m%d%H%M%S')}",
        "version": "0.1",
        "jurisdiction": jurisdiction,
        "language": language,
        "evidence_cutoff_date": datetime.now().strftime("%Y-%m-%d"),
    })
    return {
        "card_title": card_title,
        "card_markdown": card_markdown,
        "focus": (focus or "").strip(),
        "client_product": client_product,
        "competitor_product": competitor_product,
        "mode": mode,
        "jurisdiction": jurisdiction,
        "language": language,
        "exemplar_markdown": exemplar_markdown,
        "work_record": wr,
        "article": {},
        "flags": [],
        "blocks": [],
        "step_log": [],
    }


# --------------------------------------------------------------------------- #
# 主入口
# --------------------------------------------------------------------------- #
def optimize_card_to_article(
    *,
    card_md_path: Optional[str] = None,
    card_markdown: Optional[str] = None,
    card_title: Optional[str] = None,
    focus: str = "",
    client_product: str = "",
    competitor_product: str = "",
    mode: str = "compliance",
    jurisdiction: str = "中国大陆",
    language: str = "zh-CN",
    output_dir: Optional[str] = None,
    output_name: Optional[str] = None,
    exemplar_md_path: Optional[str] = None,
    governance_policy_path: Optional[str] = None,
    approved_phrases_path: Optional[str] = None,
    keep_card_title: bool = True,
    model: str = LLM_MODEL_DEFAULT,
    task_id: str = "",
) -> OptimizeResult:
    """
    将单张证据卡片优化为可发布的 Word 文章。

    :param card_md_path: 证据卡片 md 路径（与 card_markdown 二选一）
    :param card_markdown: 证据卡片 md 文本（与 card_md_path 二选一）
    :param focus: 论述中心/研究落点，如「菌群失衡」。与 client_product 正交：
                  focus 决定「文章绕着什么转」，client_product 决定「植不植入产品」。
                  留空则由模型自行从标题判断——并列式标题下这个判断是随机的，
                  所以想锁定主线时务必显式指定。
    :param client_product: 客户产品（决定产品桥接）
    :param competitor_product: 竞品/对标
    :param mode: compliance（合规严格，默认）/ commercial（商业进攻）
    :param output_dir: 产物输出目录，默认取卡片 md 所在目录（即 outputs/<卡片目录>/），
                       没有 card_md_path 时退回 <项目根>/outputs/articles
    :param output_name: 产物文件名前缀，默认取卡片 md 的文件名 stem（形如「标题__card_id」），
                        没有 card_md_path 时退回按文章标题生成
    :param exemplar_md_path: 可选，已批准样板（触发第 2 步样板蒸馏）
    :param governance_policy_path: 可选，治理审核 policy JSON（触发第 11 步治理审核）
    :param keep_card_title: True（默认）强制用卡片原标题作为文章标题；
                            False 则采用第 8 步模型改写出的「自然问句标题」。
                            第 8 步的任务里写着「自然问句标题」，模型会把
                            《2型糖尿病菌群失衡与二甲双胍的双向作用》改写成
                            《…出现腹泻、腹胀或血糖波动，应如何判断和就医？》，
                            与卡片选题对不上，所以默认关掉这个改写。
    """
    ctx = get_context()

    # 输入
    if card_markdown is None:
        if not card_md_path:
            return OptimizeResult(card_title="", success=False, error="必须提供 card_md_path 或 card_markdown")
        card_markdown = _read_md(card_md_path)
    if not card_title:
        fallback = os.path.splitext(os.path.basename(card_md_path))[0] if card_md_path else "未命名文章"
        card_title = _title_from_markdown(card_markdown, fallback)

    exemplar_markdown = _read_md(exemplar_md_path) if exemplar_md_path and os.path.exists(exemplar_md_path) else None

    # 输出目录：默认与卡片 md 同目录，即该卡片自己的 outputs/<标题__card_id>/ 文件夹，
    # 保证一张卡片的 md、知识卡片、docx、work_record.json、qa.json 都收在一起
    if not output_dir:
        if card_md_path:
            output_dir = os.path.dirname(os.path.abspath(card_md_path))
        else:
            project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
            output_dir = os.path.join(project_root, "outputs", "articles")
    os.makedirs(output_dir, exist_ok=True)

    # 产物文件名前缀：默认沿用卡片 md 的文件名（含 __card_id 后缀），
    # 而不是文章标题——同名卡片重生成时才不会互相覆盖
    if not output_name and card_md_path:
        output_name = os.path.splitext(os.path.basename(card_md_path))[0]

    logger.info(f"🚀 [PharmaOptimizer] 开始优化：《{card_title}》 mode={mode} "
                f"product={client_product or '（无产品科普稿）'} "
                f"focus={focus or '（未指定，由模型判断）'}")
    state = build_initial_state(
        card_title=card_title, card_markdown=card_markdown, focus=focus,
        client_product=client_product, competitor_product=competitor_product,
        mode=mode, jurisdiction=jurisdiction, language=language,
        exemplar_markdown=exemplar_markdown,
    )

    # ---------------- 第 1-12 步 ---------------- #
    s1 = ("1. 清点素材/实体", steps.run_step_01_inventory)
    s2 = ("2. 蒸馏样板", steps.run_step_02_distill_exemplar)
    s3 = ("3. 审核源草稿", steps.run_step_03_audit)
    s4 = ("4. 语义问题", steps.run_step_04_semantic_question)
    s5 = ("5. 证据地图", steps.run_step_05_evidence_map)
    s6 = ("6. 临床路径", steps.run_step_06_clinical_path)
    s7 = ("7. 产品桥接", steps.run_step_07_product_bridge)
    s8 = ("8. 起草", steps.run_step_08_draft)
    s9 = ("9. 三道审核闸门", steps.run_step_09_review_gates)
    s10 = ("10. 人性化", steps.run_step_10_humanize)
    s12 = ("12. 发布规划", steps.run_step_12_publication)  # 在渲染前完成，以获得披露/发布状态

    if PARALLEL_STEPS:
        # 同组步骤互不依赖（按各步实际读写的 state 字段核对过）：
        #   1/2/3：都只读卡片原文 / 样板，互不读对方产出
        #   5/6  ：都只依赖第 4 步的语义问题；第 6 步不用第 5 步的证据地图
        #   10/12：第 12 步只读阻断项与产品桥接，不读文章正文；第 10 步不产生阻断项
        # 组内步骤的提示词与输入和串行时完全一致，只是模型调用同时发出。
        stages = [[s1, s2, s3], [s4], [s5, s6], [s7], [s8], [s9], [s10, s12]]
    else:
        stages = [[s] for s in (s1, s2, s3, s4, s5, s6, s7, s8, s9, s10, s12)]

    # 每步耗时：写日志 + 落进 qa.json，定位慢在哪一步
    step_timings: Dict[str, float] = {}
    t_all = time.time()

    def _run_step(name, fn, parallel: bool) -> None:
        logger.info(f"[PharmaOptimizer] ▶ 第 {name}")
        t0 = time.time()
        try:
            if parallel:
                steps.run_step_locked(fn, state, ctx)
            else:
                fn(state, ctx)
        except Exception as e:  # noqa: BLE001 —— 单步异常不终止全流程，记录后续继续
            logger.error(f"[PharmaOptimizer] 第 {name} 异常: {e}")
            state["step_log"].append(f"{name}: 异常 {e}")
        finally:
            step_timings[name] = round(time.time() - t0, 1)
            logger.info(f"[PharmaOptimizer] ⏱ 第 {name} 耗时 {step_timings[name]}s")

    for stage in stages:
        if len(stage) == 1:
            _run_step(*stage[0], parallel=False)
            continue
        names = " + ".join(n for n, _ in stage)
        t_stage = time.time()
        with ThreadPoolExecutor(max_workers=len(stage), thread_name_prefix="pharma-step") as pool:
            list(pool.map(lambda s: _run_step(s[0], s[1], parallel=True), stage))
        logger.info(f"[PharmaOptimizer] ⏱ 并行组【{names}】总耗时 {time.time() - t_stage:.1f}s")
    # 并行后各步耗时相加会大于总耗时，以这一项为准
    step_timings["合计(第1-12步)"] = round(time.time() - t_all, 1)
    logger.info("[PharmaOptimizer] ⏱ 各步耗时：" + "，".join(f"{k} {v}s" for k, v in step_timings.items()))
    if state.get("sub_step_timings"):
        logger.info("[PharmaOptimizer] ⏱ 第10步细分：" + "，".join(
            f"{k} {v}s" for k, v in state["sub_step_timings"].items()))

    if not state.get("article"):
        return OptimizeResult(card_title=card_title, success=False,
                              blocks=state["blocks"], error="起草失败，未产出文章结构")

    # ---------------- 标题归位：默认沿用卡片原标题 ---------------- #
    # 第 8 步起草、第 10 步润色都可能改写标题（GEO 方法论要求「自然问句标题」）。
    # 放在渲染之前统一覆盖，保证 docx / work_record / 日志三处标题一致。
    if keep_card_title:
        drafted_title = (state["article"].get("title") or "").strip()
        if drafted_title and drafted_title != card_title:
            logger.info(f"[PharmaOptimizer] 标题归位：模型改写为《{drafted_title}》，已按 keep_card_title 还原为《{card_title}》")
        state["article"]["title"] = card_title
        article_structure = state["work_record"].get("article_structure")
        if isinstance(article_structure, dict):
            article_structure["title"] = card_title

    # ---------------- 渲染前：产品/题材泄漏兜底扫描 ---------------- #
    leaks = _scan_product_leak(state["article"], client_product)
    if leaks:
        msg = f"检测到与本文无关的产品/用药词：{leaks}"
        logger.warning(f"[PharmaOptimizer] ⚠ {msg}（client_product={client_product or '空'}）")
        state["flags"].append({"type": "product_leak", "severity": "warn",
                               "quote": "", "explanation": msg,
                               "recommended_action": "delete"})
        state["step_log"].append(f"leak_scan: {msg}")

    # ---------------- 渲染前：参考文献标准化（GB/T 7714-2015） ---------------- #
    # 第 8 步的参考文献文本是模型写的，这里按 URL 对回卡片原始参考文献，
    # 换成用卡片元数据生成的标准引文；对不上的保留原文并记 flag 提示人工核对。
    try:
        ref_stats = standardize_references(state["article"], card_md_path=card_md_path,
                                           card_markdown=card_markdown)
        msg = (f"参考文献标准化：共 {ref_stats['total']} 条，已按 GB/T 7714 规范 "
               f"{ref_stats['standardized']} 条，未能对应卡片来源 {len(ref_stats['unmatched'])} 条")
        logger.info(f"[PharmaOptimizer] {msg}")
        state["step_log"].append(f"ref_standardize: {msg}")
        if ref_stats["unmatched"]:
            state["flags"].append({"type": "reference_unverified", "severity": "warn",
                                   "quote": "；".join(ref_stats["unmatched"])[:500],
                                   "explanation": "这些参考文献不在源卡片的参考文献中，未能套用标准格式，请人工核对来源",
                                   "recommended_action": "review"})
    except Exception as e:  # noqa: BLE001 —— 标准化失败不影响出稿，保留模型原文
        logger.warning(f"[PharmaOptimizer] 参考文献标准化失败，保留原文: {e}")
        state["step_log"].append(f"ref_standardize: 失败 {e}")

    # ---------------- 第 11 步：构建产物 + 质检 ---------------- #
    safe = _safe_name(output_name or card_title)
    docx_path = os.path.join(output_dir, f"{safe}.docx")
    # Markdown 边车当前未写盘（article_to_markdown 已随 docx_renderer 重构移除），
    # 所以不要在结果里返回一个并不存在的路径
    article_md_path = None
    wr_path = os.path.join(output_dir, f"{safe}.work_record.json")
    qa_path = os.path.join(output_dir, f"{safe}.qa.json")

    disclosure = (state["work_record"].get("sponsorship_and_channel", {}) or {}).get("reader_disclosure", "")

    # 渲染 Word + Markdown 边车

    # 渲染 Word + Markdown 边车
    try:
        # docx_renderer.py 的入参是 content_data 和 output_path
        render_styled_document(state["article"], docx_path)
    except Exception as e:  # noqa: BLE001
        logger.error(f"[PharmaOptimizer] Word 渲染失败: {e}")
        return OptimizeResult(card_title=card_title, success=False, blocks=state["blocks"],
                              error=f"docx 渲染失败: {e}")

    # 注意：docx_renderer.py 中并没有 article_to_markdown 函数。
    # 如果你不需要生成 Markdown 边车，建议直接注释掉下面两行；
    # 如果需要，你需要自行实现将 state["article"] 转为 Markdown 文本的逻辑。

    # 落盘工作记录
    write_record(state["work_record"], wr_path)

    # 质检闸门
    qa_reports: Dict[str, Any] = {}
    qa_reports["work_record"] = qa_gate.validate_work_record(wr_path)
    qa_reports["article_audit"] = qa_gate.audit_article(docx_path, approved_phrases=approved_phrases_path)
    qa_reports["governance"] = qa_gate.audit_governance(docx_path, governance_policy_path)

    deep_merge(state["work_record"], {"qa": {"document": {
        "status": "pass" if qa_reports["article_audit"].get("passed") else "pending",
        "notes": (qa_reports["article_audit"].get("stdout") or "")[:500],
    }}})
    # 回写补充了 qa.document 的工作记录
    write_record(state["work_record"], wr_path)

    release_status = (state["work_record"].get("sponsorship_and_channel", {}) or {}).get(
        "public_release_status", "pending")

    # 汇总 qa 报告
    qa_summary = {
        # 落点/产品记进 qa.json 而不是 work_record —— work_record 有模板校验
        # （validate_work_record.py），塞自定义字段有被判不合规的风险
        "focus": focus,
        "client_product": client_product,
        "release_status": release_status,
        "blocks": state["blocks"],
        "flags": state.get("flags", []),
        "bridge_test": state.get("bridge_test", {}),
        "step_log": state.get("step_log", []),
        "step_timings": step_timings,
        "sub_step_timings": state.get("sub_step_timings", {}),
        "gate_reports": qa_reports,
        "measurement_probe_pool": state.get("measurement_probe_pool", []),
    }
    with open(qa_path, "w", encoding="utf-8") as f:
        json.dump(qa_summary, f, ensure_ascii=False, indent=2)

    success = release_status != "blocked" and not state["blocks"]
    logger.info(f"✅ [PharmaOptimizer] 《{card_title}》完成，release_status={release_status}，"
                f"阻断数={len(state['blocks'])} → {docx_path}")

    return OptimizeResult(
        card_title=card_title,
        success=success,
        docx_path=docx_path,
        article_md_path=article_md_path,
        work_record_path=wr_path,
        qa_report_path=qa_path,
        release_status=release_status,
        blocks=state["blocks"],
        qa_reports=qa_reports,
    )
