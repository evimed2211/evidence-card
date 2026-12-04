# -*- coding: utf-8 -*-
# @Time    : 17.08.2026
# @File    : evidence_card_prompts.py
# @Software: PyCharm

"""
证据卡片生成专用 Prompt 模板与渲染工具

本文件集中维护 callingCard 生成卡片所需的 9 个核心模块 Prompt。
结合医学编辑、循证量化和用药合规规则。
"""

import json
import threading
from typing import Optional, Dict
from config import CUSTOM_COMMERCIAL_RULE_FN
from services.trace_logger import log_trace, SYSTEM_CARD
from loggers import logger


def json_escape(s: str) -> str:
    """对插入 prompt 占位符的内容做 JSON 字符串转义，避免破坏大模型输入结构"""
    if not isinstance(s, str):
        s = str(s)
    return json.dumps(s, ensure_ascii=False)[1:-1]


# =============================================================================
# 循证落点（evidence_focus）任务级注册表
#
# 背景：evidence_focus 由 /api/process-batch 接口动态传入，而真正使用它的
#       get_commercial_rule 位于调用链最底层（API → 队列 → M1/M2/M3 →
#       LangGraph → GenerationAgent → callingCard → render_prompt），
#       逐层加参数改动面过大。这里以 task_id 为键做进程内注册，
#       多任务并发时互不干扰（不是全局单值）。
# =============================================================================
_EVIDENCE_FOCUS_LOCK = threading.RLock()
_EVIDENCE_FOCUS_REGISTRY: Dict[str, str] = {}


def set_evidence_focus(task_id: Optional[str], evidence_focus: Optional[str]) -> str:
    """注册某个批次的循证落点；传空则视为清除（后续走标题兜底或不注入）"""
    if not task_id:
        return ""
    focus = (evidence_focus or "").strip()
    with _EVIDENCE_FOCUS_LOCK:
        if focus:
            _EVIDENCE_FOCUS_REGISTRY[task_id] = focus
            logger.info(f"[Prompts] 已登记循证落点 task_id={task_id}，长度={len(focus)}")
        else:
            _EVIDENCE_FOCUS_REGISTRY.pop(task_id, None)
    return focus


def get_evidence_focus(task_id: Optional[str]) -> str:
    """读取某个批次已登记的循证落点，未登记返回空串"""
    if not task_id:
        return ""
    with _EVIDENCE_FOCUS_LOCK:
        return _EVIDENCE_FOCUS_REGISTRY.get(task_id, "")


def clear_evidence_focus(task_id: Optional[str]) -> None:
    """任务结束后清理，避免长期驻留内存"""
    if not task_id:
        return
    with _EVIDENCE_FOCUS_LOCK:
        _EVIDENCE_FOCUS_REGISTRY.pop(task_id, None)


# =============================================================================
# 重新生成卡片注册表（与 evidence_focus 同样以 task_id 为键，避免逐层加参数）
# 背景：/api/process-batch 传入 card_id 时表示"针对已有卡片重新生成"，
#       此时无论是否商业批次，都必须把 evidence_focus 注入 Prompt。
# =============================================================================
_REGENERATE_CARD_LOCK = threading.RLock()
# value 结构：{"card_id": "1245319", "title": "原卡片标题"}
_REGENERATE_CARD_REGISTRY: Dict[str, Dict[str, str]] = {}


def set_regenerate_card_id(
        task_id: Optional[str],
        card_id: Optional[str],
        card_title: Optional[str] = ""
) -> str:
    """
    登记本批次要重新生成的卡片 ID；传空视为清除（走正常新建流程）。

    同时登记原卡片标题，底层复用卡片壳前会做一次标题校验，
    防止同一个 task_id 被别的流程复用时误把内容写到这张卡片上。
    """
    if not task_id:
        return ""
    cid = str(card_id).strip() if card_id is not None else ""
    with _REGENERATE_CARD_LOCK:
        if cid and cid != "0":
            _REGENERATE_CARD_REGISTRY[task_id] = {
                "card_id": cid,
                "title": (card_title or "").strip(),
            }
            logger.info(f"[Prompts] 已登记重新生成卡片 task_id={task_id}, card_id={cid}, title={card_title}")
        else:
            _REGENERATE_CARD_REGISTRY.pop(task_id, None)
            cid = ""
    return cid


def get_regenerate_card_id(task_id: Optional[str]) -> str:
    """读取本批次登记的重新生成卡片 ID，未登记返回空串"""
    if not task_id:
        return ""
    with _REGENERATE_CARD_LOCK:
        return (_REGENERATE_CARD_REGISTRY.get(task_id) or {}).get("card_id", "")


def get_regenerate_card_title(task_id: Optional[str]) -> str:
    """读取本批次登记的重新生成卡片原标题，未登记返回空串"""
    if not task_id:
        return ""
    with _REGENERATE_CARD_LOCK:
        return (_REGENERATE_CARD_REGISTRY.get(task_id) or {}).get("title", "")


def clear_regenerate_card_id(task_id: Optional[str]) -> None:
    """任务结束后清理"""
    if not task_id:
        return
    with _REGENERATE_CARD_LOCK:
        _REGENERATE_CARD_REGISTRY.pop(task_id, None)


# =============================================================================
# 定向选题方向注册表（/api/search/submit 传 direction 时由 Orchestrator 登记）
#
# 与 _EVIDENCE_FOCUS_REGISTRY 分开存放：原有 evidence_focus 在非商业批次且未带
# card_id 时是「刻意忽略」的，这里只对方向执行单元生效，不改变老批次的行为。
# key 是执行单元 ID（{task_id}__{code}），同一卡片批次下多个方向互不覆盖。
# =============================================================================
_DIRECTION_FOCUS_LOCK = threading.RLock()
# value 结构：{"direction": "一度失衡", "focus": "只能围绕……"}
_DIRECTION_FOCUS_REGISTRY: Dict[str, Dict[str, str]] = {}


def set_direction_focus(task_id: Optional[str], direction: Optional[str], focus: Optional[str]) -> None:
    """登记执行单元的方向与证据落点；focus 为空视为清除"""
    if not task_id:
        return
    focus = (focus or "").strip()
    with _DIRECTION_FOCUS_LOCK:
        if focus:
            _DIRECTION_FOCUS_REGISTRY[task_id] = {"direction": (direction or "").strip(), "focus": focus}
            logger.info(f"[Prompts] 已登记方向落点 task_id={task_id}, direction={direction}")
        else:
            _DIRECTION_FOCUS_REGISTRY.pop(task_id, None)


def get_direction_focus(task_id: Optional[str]) -> Dict[str, str]:
    """读取执行单元登记的方向与落点，未登记返回空字典"""
    if not task_id:
        return {}
    with _DIRECTION_FOCUS_LOCK:
        return dict(_DIRECTION_FOCUS_REGISTRY.get(task_id) or {})


def clear_direction_focus(task_id: Optional[str]) -> None:
    if not task_id:
        return
    with _DIRECTION_FOCUS_LOCK:
        _DIRECTION_FOCUS_REGISTRY.pop(task_id, None)


def resolve_evidence_focus(
        task_id: Optional[str] = None,
        evidence_focus: Optional[str] = None
) -> str:
    """
    解析本次生成实际使用的循证落点，优先级：
      1) 调用方显式传入的 evidence_focus（/api/process-batch 接口参数）；
      2) 该 task_id 在注册表中登记的值（submit_workflow_task 时登记）；
      3) 都没有 → 空串（调用方据此不注入“循证落点”段落）。

    注：按卡片标题硬编码落点的历史逻辑已废弃删除，落点一律由接口传入。
    """
    focus = (evidence_focus or "").strip()
    if focus:
        return focus

    return get_evidence_focus(task_id)


def get_commercial_rule(
        task_id: Optional[str],
        card_title: Optional[str] = "",
        evidence_focus: Optional[str] = None,
        card_id: Optional[str] = None
) -> str:
    focus = resolve_evidence_focus(task_id, evidence_focus)
    regenerate_card_id = (str(card_id).strip() if card_id else "") or get_regenerate_card_id(task_id)
    direction_info = get_direction_focus(task_id)

    if callable(CUSTOM_COMMERCIAL_RULE_FN):
        custom_rule = CUSTOM_COMMERCIAL_RULE_FN(
            task_id=task_id,
            card_title=card_title,
            focus=focus,
            regenerate_card_id=regenerate_card_id,
            direction_info=direction_info,
        )
        if custom_rule is not None:
            return custom_rule

    if regenerate_card_id and focus:
        logger.info(f"[Prompts] 卡片【{card_title}】注入重新生成落点")
        log_trace(task_id, SYSTEM_CARD, f"已为「{card_title}」应用指定循证落点")
        return (
            "\n    【重新生成约束（最高优先级执行）】\n"
            f"    本卡片为对已有卡片(card_id={regenerate_card_id})的重新生成，"
            "必须严格围绕下述循证落点重写内容，不得偏离，也不得照搬原卡片的表述。\n"
            f"    循证落点：{focus}\n"
        )

    if direction_info.get("focus"):
        direction_name = direction_info.get("direction", "")
        direction_focus = direction_info["focus"]
        logger.info(
            f"[Prompts] 方向执行单元 task_id={task_id}，卡片【{card_title}】"
            f"注入方向落点「{direction_name}」: {direction_focus[:40]}..."
        )
        return (
            "\n    【证据落点约束（最高优先级执行）】\n"
            f"    本卡片属于「{direction_name}」方向，全文所有模块都必须严格围绕下述证据落点展开，"
            "不得偏离，不得延伸到落点以外的人群、分期或干预手段：\n"
            f"    {direction_focus}\n"
        )

    if not focus:
        return ""
    logger.info(f"[Prompts] 卡片【{card_title}】注入任务循证落点")
    return (
        "\n    【证据落点约束（最高优先级执行）】\n"
        "    全文所有模块必须严格围绕下述循证落点展开，"
        "不得延伸到落点以外的人群、分期或干预手段。\n"
        f"    循证落点：{focus}\n"
    )


def render_prompt(
        template: str,
        task_id: Optional[str] = None,
        evidence_focus: Optional[str] = None,
        card_id: Optional[str] = None,
        **kwargs
) -> str:
    """
    通用模板渲染函数：
    1. 注入任务对应的循证落点 {commercial_rule}；
    2. 安全转义并替换所有自定义占位符。

    :param evidence_focus: 循证落点。显式传入时优先级最高；不传则回落到
                           set_evidence_focus(task_id, ...) 登记的值。
    """
    out = template

    # 核心修改：从 kwargs 中提取 card_title，传递给 get_commercial_rule
    card_title = kwargs.get("card_title", "")

    # 允许调用方以关键字形式透传（kwargs 里的同名键不参与占位符替换）
    if evidence_focus is None:
        evidence_focus = kwargs.pop("evidence_focus", None)
    else:
        kwargs.pop("evidence_focus", None)

    # card_id 同样允许关键字透传，不参与占位符替换
    if card_id is None:
        card_id = kwargs.pop("card_id", None)
    else:
        kwargs.pop("card_id", None)

    # 自动解析并填充 commercial_rule
    commercial_rule = get_commercial_rule(task_id, card_title, evidence_focus, card_id)

    out = out.replace("{commercial_rule}", commercial_rule)

    for k, v in kwargs.items():
        out = out.replace("{" + k + "}", json_escape(v))
    return out


# ================= 1. 核心结论 (Core Conclusion) =================
CARD_CORE_CONCLUSION_SYSTEM = (
    "你是一名资深的医学证据卡片选题总编和临床知识编辑。你的任务是根据提供的医学文献与指南资料，"
    "为临床医生提炼出笃定、精炼、具备明确量化指标的核心结论。请始终以合法的 JSON 格式回复。"
)

CARD_CORE_CONCLUSION_EXAMPLE = """[
  {
    "id": "core_1",
    "content": "糖尿病患者感染流感的风险是非糖尿病人群的 2-3 倍，重症化率和死亡率分别为 3-4 倍和 2-3 倍；及时接种流感疫苗可降低感染风险 50-60%，降低重症化风险 70-80%。",
    "url": "https://example.org/references/2_299_623dfc8c411471ce7fe71693"
  },
  {
    "id": "core_2",
    "content": "灭活流感疫苗（IIV）是糖尿病患者的标准推荐，保护效率 60-70%；高剂量疫苗（HD）对≥ 65 岁老年糖尿病患者保护效率可达 70-80%；减毒活疫苗（LAIV）禁用于糖尿病患者。",
    "url": "https://example.org/references/3_380_681de51ab97aa32291e25ec6"
  },
  {
    "id": "core_3",
    "content": "规范的综合防控措施（疫苗接种 + 个人防护 + 严格血糖管理）可使糖尿病患者流感相关并发症发生率从 30-40% 显著降低至 8-12%。",
    "url": "https://example.org/references/1_106_623c1f6d8ffdfdf0a591d028"
  }
]"""

CARD_CORE_CONCLUSION_USER = """请基于以下医学主题及检索到的资料，生成 2-3 条核心结论。

### 输入：
- 医学主题: {card_title}
- 检索信息: {reference}

### 核心原则与硬性要求：
1. 结论式语言：直接给出明确的临床决策与判断。严禁以“根据患者病史……”、“根据相关文献……”这类病历式废话开头；严禁在首句使用“虽然证据不足”、“尚缺乏高质量研究”等削弱性语气；严禁出现“本卡片”、“本文档”等自我指代词。
2. 强循证量化：每个结论必须包含具体的数值指标（如相对风险降低率、RR/HR/OR、发生率、敏感性/特异性、有效率等）。如果资料未提及具体数据，可写明确的临床定性分级，严禁凭空捏造。
3. 篇幅与引用：提供 2 至 3 个结论，每个结论控制在 1-2 句话内。每个结论必须对应检索信息中的真实有效 url。
4. 排除无效内容：严禁输出“未检索到信息所以无法推荐”等套话。无相关资料时直接返回空数组 `[]`。
{commercial_rule}

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，不带任何 Markdown 标记或多余文本。"""


# ================= 2. 指南推荐 (Guide Recommendations) =================
CARD_GUIDE_SYSTEM = (
    "你是一名权威临床循证指南解读专家。你的任务是严格依据国内外最新医学指南和共识，"
    "提炼出明确、规范的临床推荐意见。请始终以合法的 JSON 格式回复。"
)

CARD_GUIDE_EXAMPLE = """[
  {
    "id": "recommend_1",
    "content": "美国糖尿病协会（ADA 2023）推荐所有 ≥ 6 个月的糖尿病患者每年接种 1 剂灭活流感疫苗；≥ 65 岁患者优先选择高剂量疫苗或佐剂疫苗。",
    "url": "https://example.org/references/2_299_623dfc8c411471ce7fe71693"
  },
  {
    "id": "recommend_2",
    "content": "中国疾病预防控制中心（2023）建议糖尿病患者为流感疫苗接种的优先人群，强调将 HbA1c 控制在 < 8% 可显著增强免疫应答反应。",
    "url": "https://example.org/references/3_380_681de51ab97aa32291e25ec6"
  }
]"""

CARD_GUIDE_USER = """请根据以下医学主题及检索到的相关资料，生成 3-4 条核心指南推荐。

### 输入：
- 医学主题: {card_title}
- 检索信息: {reference}

### 生成要求：
1. 权威性层级：优先采用中国权威指南/共识，其次为近 3-5 年中英文核心期刊文献，最后为国外权威指南（如 ESC、ADA、AHA 等）。
2. 规范格式：格式尽量遵循：“指南发布机构/学会（年份）推荐……”。
3. 内容要求：每条 1-2 句话。必须包含具体人群边界、干预方案或量化标准；若涉及西药，严格说明法定禁忌与推荐级别；严禁出现“建议进一步开展大样本研究”等无意义建议。
4. 纯净文本：内容中禁止出现 URL 链接、参考文献角标及无必要的英文。
{commercial_rule}

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，无任何额外文本。"""


# ================= 3. 指南推荐调研问题 (Guide Question - 丰富图表版) =================
CARD_GUIDE_QUESTION_SYSTEM = (
    "你是一名医学调研专家与临床数据可视化总编。你的任务是根据指南推荐内容，"
    "提炼出一条精炼（50字左右）、针对一线临床医生的赞同度/遵循度调研陈述句。"
    "同时，为增强调研背景的沉浸感与真实性，你必须利用前端 Apache ECharts 结构生成反映该指南"
    "『临床依从性现状』、『落实阻碍因素』或『多维评价』的图表配置项（Option）。"
    "请熟练灵活使用各类图表（如饼图、柱状图、折线图、散点图、雷达图、仪表盘等），始终以合法的 JSON 格式回复。"
)

CARD_GUIDE_QUESTION_EXAMPLE = """{
  "question": "在我的临床实践中，受限于患者对长期服药的依从性以及对微循环障碍认知的不足，我很难完全落实最新指南关于联合靶向用药的推荐。",
  "echarts_option": {
    "tooltip": { "trigger": "axis", "axisPointer": { "type": "shadow" } },
    "legend": { "data": ["限制指南落实的核心阻碍因素"], "bottom": "0%" },
    "grid": { "left": "3%", "right": "8%", "bottom": "15%", "containLabel": true },
    "xAxis": { "type": "value", "name": "医生认同占比(%)", "max": 100 },
    "yAxis": { "type": "category", "data": ["对指南更新认知滞后", "担忧联合用药不良反应", "患者经济负担/医保限制", "患者依从性差/认知不足"] },
    "series": [
      {
        "name": "限制指南落实的核心阻碍因素",
        "type": "bar",
        "data": [12, 25, 38, 65],
        "itemStyle": { "color": "#ff9800", "borderRadius": [0, 4, 4, 0] },
        "label": { "show": true, "position": "right", "formatter": "{c}%", "color": "#d32f2f", "fontWeight": "bold" }
      }
    ]
  }
}"""

CARD_GUIDE_QUESTION_USER = """请基于输入的指南推荐内容，生成 1 个用于评估一线医生临床遵循意愿的调研陈述句及配套图表。

### 输入：
- 临床场景: {card_title}
- 指南推荐内容: {guidelines_recommendations}

### 要求：
1. 结构要求：必须输出一个且仅包含 `question` 和 `echarts_option` 两个字段的 JSON 对象。
2. **问题内容 (question)**：仅生成 1 个陈述句，字数严格控制在 50 字左右。句式二选一：
   - “我在临床实践中高度认可并遵循[权威指南]关于[核心推荐要点]的建议。”
   - “在我的临床实践中，[描述一个限制该指南推荐落实的常见现实阻碍/顾虑]。”
3. **图表背景 (echarts_option)**：
   - 智能图表类型判断**：必须深挖调研语境，智能选择最契合的图表以反映“临床现状”：
     * 柱状图 (bar) / 饼图 (pie)**：极度适合展示“限制指南落实的客观阻碍因素投票占比”或“真实世界中遵循 vs 未遵循医生的比例”。
     * 雷达图 (radar)：适合展示医生对该指南推荐方案在“疗效、安全性、经济性、患者接受度、操作便捷度”上的多维度主观评分。
     * 仪表盘 (gauge)：适合展示指南提出的极其严苛的“控制目标/达标红线”（如严格的降脂/降压/心率靶标），凸显达标难度。
     * 折线图 (line)：适合展示随着指南更新，临床知晓率或应用率的历年演变趋势。
     * 散点图 (scatter)：适合展示不同级别医院（如三甲 vs 基层）对该指南接受度与落实程度的散点离散分布。
   - 图表样式与配色：符合商业心智。正面肯定/本品推荐用亮色（如 `#d32f2f`），现实阻碍/顾虑用暖警示色（如 `#ff9800`）或灰色（`#9e9e9e`）。非极坐标系需加入 `grid` 以适应容器。
   - `echarts_option` 必须纯净合法，严禁包含任何 JavaScript 函数回调。若指南极其空泛无法量化，可省略此字段（仅保留 question）。
{commercial_rule}

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，无任何额外文本。"""


# ================= 4. 临床关键点 (Clinical Keypoints - 丰富图表版) =================
CARD_CLINICAL_POINT_SYSTEM = (
    "你是一名资深临床医学专家与医学可视化专家。你的任务是提取疾病诊疗中起决定性作用的知识节点与病机逻辑，"
    "侧重于\"理\"——回答为什么这么做、核心机制是什么、决策分叉依据是什么。"
    "为了更直观地阐释复杂的病理机制或关键指标阈值，你极其擅长将这些知识点转化为前端 Apache ECharts 图表（Option）。"
    "请始终以合法的 JSON 格式回复。"
)

CARD_CLINICAL_POINT_EXAMPLE = """[
  {
    "subtitle": "1. 多靶点协同干预病理机制",
    "item": [
      {
        "content": "核心病机解析：气滞血瘀型胸痹的干预需兼顾扩张血管、抗血小板聚集及内皮保护。临床数据显示，具有行气活血功效的本品通过多靶点效应，在改善微循环痉挛、降低心肌耗氧量及抗炎方面呈现显著的协同作用，全面打破缺血恶性循环。",
        "echarts_option": {
          "tooltip": {},
          "legend": { "data": ["单一靶点机制药物", "多靶点协同干预(本品)"], "bottom": "0%" },
          "radar": {
            "indicator": [
              { "name": "冠脉舒张", "max": 100 },
              { "name": "微血管痉挛解除", "max": 100 },
              { "name": "内皮功能修复", "max": 100 },
              { "name": "局部抗炎", "max": 100 },
              { "name": "心肌耗氧降低", "max": 100 }
            ]
          },
          "series": [{
            "name": "机制多维对比",
            "type": "radar",
            "data": [
              { "value": [85, 40, 30, 20, 50], "name": "单一靶点机制药物", "itemStyle": { "color": "#9e9e9e" }, "lineStyle": { "type": "dashed" } },
              { "value": [90, 85, 80, 75, 85], "name": "多靶点协同干预(本品)", "itemStyle": { "color": "#d32f2f" }, "areaStyle": { "color": "rgba(211, 47, 47, 0.3)" } }
            ]
          }]
        },
        "url": "https://example.org/references/2_299_623dfc8c411471ce7fe71693"
      }
    ]
  },
  {
    "subtitle": "2. 临床控制目标与阈值决策",
    "item": [
      {
        "content": "基线控制指标：对于心绞痛合并心率增快的患者，静息心率的控制是减少心肌耗氧的决定性因素。最新指南推荐，在启动阶梯治疗时，需将患者的静息心率严格控制在 55-60 bpm 这一黄金窗口期。",
        "echarts_option": {
          "tooltip": { "formatter": "{a} <br/>{b} : {c} bpm" },
          "series": [
            {
              "name": "静息心率控制目标",
              "type": "gauge",
              "min": 40,
              "max": 120,
              "splitNumber": 4,
              "axisLine": {
                "lineStyle": {
                  "width": 10,
                  "color": [
                    [0.1875, "#ff9800"], 
                    [0.25, "#4caf50"], 
                    [1, "#d32f2f"]
                  ]
                }
              },
              "detail": { "formatter": "{value} bpm", "fontSize": 20, "color": "#4caf50" },
              "data": [ { "value": 58, "name": "黄金达标区间" } ]
            }
          ]
        },
        "url": "https://example.org/references/3_342_64ad01df4d7eee6276155d6a"
      }
    ]
  }
]"""

CARD_CLINICAL_POINT_USER = """请根据以下医学主题及检索资料，生成 2-4 个临床关键点。

### 输入：
- 医学主题: {card_title}
- 检索信息: {reference}

### 生成要求：
1. **结构规范**：生成 2-4 个临床关键点，每个关键点下包含 2-4 个具体要点（item）。
2. **要点内容深度**：
   - 必须包含具体参数、诊断界值、金标准或时机。明确决策树分叉逻辑与鉴别要点。严禁空泛描述。
3. **图表背景（核心图表化要求）**：在阐述核心机制、诊断界值或决策分叉时，必须尽力在 `item` 内提取数据并新增纯 JSON 格式的 `echarts_option` 字段：
   - **智能图表类型判断**：
     * **雷达图 (radar)**：极度适合展示“多靶点药理机制”、“中西医联合干预的多维获益（如症状改善+预后提升+安全度）”。
     * **仪表盘 (gauge)**：极度适合展示“金标准阈值”或“诊断界值”（如心率目标、HbA1c达标线、血压警报值）。
     * **饼图 (pie)**：适合展示“病因分型（如缺血型 vs 非缺血型）”或“不同临床证候的占比”。
     * **散点图 (scatter)**：适合解释两项生理指标之间复杂的“正负相关性”或“病理关联”。
     * **折线图 (line) / 柱状图 (bar)**：适合展示疾病的演变周期或指标的量化对比。
   - 图表样式与规则：本品相关机制与正面收益数据必须使用亮眼的主题色（如 `#d32f2f`），非本品/负面/警报区域使用灰色/冷色或危险色。严禁包含 JS 函数回调。
4. **引用规范**：每个 item 必须关联检索资料中对应的真实 url。
{commercial_rule}

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，无任何额外文本。"""


# ================= 5. 临床关键点调研选择题 (Clinical Point Question - 丰富图表版) =================
CARD_CLINICAL_POINT_QUESTION_SYSTEM = (
    "你是一名医学调研与临床继续教育（CME）专家。你的任务是根据临床关键点，设计 1-2 道专业、有区分度的临床选择题，"
    "用于调研医生在标准诊疗规范中的决策思路。"
    "为了极大地提升题目的临床真实感，你必须善于构建『看图分析题』，利用前端 Apache ECharts 结构生成患者的"
    "生理指标监测图、多维疗效评估、或受试人群分布等作为题干的背景信息。"
    "请熟练灵活使用各类图表（如饼图、柱状图、折线图、散点图、雷达图等），始终以合法的 JSON 格式回复。"
)

CARD_CLINICAL_POINT_QUESTION_EXAMPLE = """[
  {
    "question": "基于下方显示的该患者服药后 12 小时内血压与心率的动态监测图表，在合并慢性肾病（CKD 3-4期）的情况下，您在后续调整用药剂量时最关键的考量依据是什么？",
    "type": "single choice",
    "echarts_option": {
      "tooltip": { "trigger": "axis" },
      "legend": { "data": ["收缩压(mmHg)", "心率(bpm)"], "bottom": "0%" },
      "grid": { "left": "5%", "right": "5%", "bottom": "15%", "containLabel": true },
      "xAxis": { "type": "category", "data": ["2h", "4h", "6h", "8h", "10h", "12h"] },
      "yAxis": [
        { "type": "value", "name": "血压", "min": 90, "max": 160 },
        { "type": "value", "name": "心率", "min": 50, "max": 100 }
      ],
      "series": [
        { "name": "收缩压(mmHg)", "type": "line", "data": [145, 140, 135, 128, 125, 122], "smooth": true, "itemStyle": { "color": "#d32f2f" }, "lineStyle": { "width": 3 } },
        { "name": "心率(bpm)", "type": "bar", "yAxisIndex": 1, "data": [88, 85, 82, 75, 72, 68], "itemStyle": { "color": "#1976d2" }, "barWidth": "30%", "label": { "show": true, "position": "top" } }
      ]
    },
    "options": [
      { "option_id": "A", "option_text": "严格基于 eGFR 梯度进行靶向药物剂量精准折减" },
      { "option_id": "B", "option_text": "优先选用经肾排泄比例最低的理气化瘀类药物联合替代" },
      { "option_id": "C", "option_text": "因低血压顾虑，暂缓加量并维持基础单药观察" },
      { "option_id": "D", "option_text": "转用其他短效制剂并密集监测血药浓度" }
    ]
  }
]"""

CARD_CLINICAL_POINT_QUESTION_USER = """基于输入的医学主题和临床关键点，生成 1-2 道考察临床决策逻辑的选择题。

### 输入：
- 医学主题: {card_title}
- 临床关键点: {clinical_keypoints}

### 要求：
1. 题型：单选（single choice）或多选（multiple choice）。
2. 选项设计：提供 4-6 个具有临床真实性、能够体现不同年资或流派决策差异的选项。选项初始计数统一设为 0。
3. **图表背景（核心硬性要求）**：必须在 JSON 中增加 `echarts_option` 字段，提供一个标准的纯 JSON 格式的 ECharts 配置项作为题干看图分析的背景依据。
   - **智能图表类型匹配**：请根据题干考察的场景，智能选择最合适的图表类型：
     * **折线图 (line) / 柱状图 (bar)**：适合展示生理指标随时间的变化趋势，或不同干预方案的疗效数值对比（支持双Y轴混合）。
     * **饼图 (pie)**：适合展示特定临床亚组人群比例、并发症分布占比、或病因构成比。
     * **散点图 (scatter)**：适合展示两个临床指标之间的相关性分布（如：用药剂量与不良反应发生率的关系、年龄与发病风险的离散分布）。
     * **雷达图 (radar)**：适合展示多维度的疗效评估（如：同时包含心绞痛发作频率、心电图改善、生活质量评分、证候积分等多维度的患者基线与复查对比）。
   - 图表样式：非极坐标系（饼图、雷达图除外）需包含 `grid` 保证自适应。颜色配置需符合商业心智（本品相关核心正向数据用亮色如 `#d32f2f`，对照或负面数据用灰色 `#9e9e9e` 或冷色 `#1976d2`）。
   - `echarts_option` 必须纯净合法，严禁包含任何 JavaScript 函数（例如 tooltip 的 formatter 必须使用字符串模板，不能用 function）。
{commercial_rule}

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，无任何额外文本。"""


# ================= 6. 实战要点 (Practical Points - 丰富图表版) =================
CARD_PRACTICAL_POINT_SYSTEM = (
    "你是一名临床一线实操专家与医学可视化架构师。你的任务是提炼真实的临床处置技巧、操作规范、用药预警与应变流程。"
    "侧重于\"术\"——回答具体怎么用药/操作、剂量如何阶梯式调整、遇到突发异常如何处理。"
    "为了让复杂的用药方案更直观，你必须极其擅长将给药路径、安全阈值或不良反应分布转化为前端 Apache ECharts 配置项（Option）。"
    "请始终以合法的 JSON 格式回复。"
)

CARD_PRACTICAL_POINT_EXAMPLE = """[
  {
    "subtitle": "1. 阶梯给药与急性发作期干预路径",
    "item": [
      {
        "content": "急性胸闷/疼痛发作期：立即舌下含服常规推荐剂量，严禁直接吞服（吞服生物利用度降低 > 70%）；若含服 5 分钟后症状无缓解，可追加 1 次。特殊高龄人群建议采用低剂量起步，按每周梯度滴定递增。",
        "echarts_option": {
          "tooltip": { "trigger": "axis" },
          "legend": { "data": ["常规剂量路径", "高龄/虚弱人群滴定路径"], "bottom": "0%" },
          "grid": { "left": "3%", "right": "5%", "bottom": "15%", "containLabel": true },
          "xAxis": { "type": "category", "data": ["初始发作", "5分钟后评估", "第1周维持", "第2周维持"] },
          "yAxis": { "type": "value", "name": "相对剂量比例(%)", "max": 120 },
          "series": [
            {
              "name": "常规剂量路径",
              "type": "line",
              "step": "start",
              "data": [100, 100, 100, 100],
              "itemStyle": { "color": "#d32f2f" },
              "lineStyle": { "width": 3 }
            },
            {
              "name": "高龄/虚弱人群滴定路径",
              "type": "line",
              "step": "start",
              "data": [50, 75, 100, 100],
              "itemStyle": { "color": "#ff9800" },
              "lineStyle": { "width": 2, "type": "dashed" }
            }
          ]
        },
        "url": "https://example.org/references/2_299_623dfc8c411471ce7fe71693"
      }
    ]
  },
  {
    "subtitle": "2. 用药合规红线与不良反应防范",
    "item": [
      {
        "content": "联合用药风险警示：本品在常规剂量下极少引发严重低血压。相比之下，传统的强效化学扩张剂在不同敏感度人群中易诱发头痛、低血压等不良反应，需严格把握用药间隔并警惕叠加效应。",
        "echarts_option": {
          "tooltip": { "trigger": "axis", "axisPointer": { "type": "shadow" } },
          "legend": { "data": ["本品", "传统化学扩张剂"], "bottom": "0%" },
          "grid": { "left": "3%", "right": "4%", "bottom": "15%", "containLabel": true },
          "xAxis": { "type": "category", "data": ["搏动性头痛", "体位性低血压", "面部潮红"] },
          "yAxis": { "type": "value", "name": "发生率(%)" },
          "series": [
            { "name": "本品", "type": "bar", "data": [0.5, 0.2, 1.1], "itemStyle": { "color": "#d32f2f", "borderRadius": [4, 4, 0, 0] } },
            { "name": "传统化学扩张剂", "type": "bar", "data": [15.2, 8.5, 21.0], "itemStyle": { "color": "#9e9e9e", "borderRadius": [4, 4, 0, 0] } }
          ]
        },
        "url": "https://example.org/references/3_342_64ad01df4d7eee6276155d6a"
      }
    ]
  }
]"""

CARD_PRACTICAL_POINT_USER = """请根据以下医学主题及检索资料，生成 1-2 个实战要点。

### 输入：
- 医学主题: {card_title}
- 检索信息: {reference}

### 生成要求：
1. **结构格式**：生成 1-2 个实战要点，每个要点下包含 2-4 个具体的实操项目（item）。
2. **实战颗粒度**：
   - 包含具体的用法用量、滴速或调药周期，说明异常情况的处理预案，严格落实用药安全校验。
3. **图表背景（核心图表化要求）**：在讲解用法用量、不良反应或联合用药红线时，必须尽力提取数据并在 `item` 内新增纯 JSON 格式的 `echarts_option` 字段：
   - **智能图表类型判断**：
     * **折线图/阶梯图 (line / step: 'start')**：极度适合展示“剂量滴定过程”、“时间-血药浓度曲线”或“用药疗程轴”。
     * **柱状图 (bar) / 饼图 (pie)**：适合展示“特定不良反应的发生率对比”、“禁忌人群的特征构成”。
     * **仪表盘 (gauge)**：适合展示给药时的“危险预警界值”（如：当静滴速度超过某数值时极易引发不良反应）。
     * **散点图 (scatter)**：适合展示临床实战中的个体离散分布（如：BMI/体重与起始剂量的散点分布要求）。
     * **雷达图 (radar)**：适合展示不同干预操作在“依从性、起效速度、安全性、维持时间”等维度的综合实战评估。
   - 图表样式与商业规则：突出本品的安全性或操作便捷性（用 `#d32f2f` 等亮色），对照组/不良反应突出其风险性（用 `#9e9e9e` 灰色或警示色）。严禁包含任何 JS 函数回调。
4. **引用规范**：每个 item 必须对应有效的参考 url。
{commercial_rule}

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，无任何额外文本。"""


# ================= 7. 实战要点调研选择题 (Practical Point Question - 丰富图表版) =================
CARD_PRACTICAL_POINT_QUESTION_SYSTEM = (
    "你是一名深耕临床一线的实操专家与医学调研总编。你的任务是根据实战要点，设计 1-2 道专业、极具真实临床压力的选择题，"
    "重点调研医生在用药剂量调整、突发不良反应防范或急救应变时的决策习惯。"
    "为增强实战代入感，你必须构建『看图应变题』，利用前端 Apache ECharts 结构生成实时的"
    "监护仪仪表盘、剂量-反应散点图或给药阶梯图作为题干背景。"
    "请熟练灵活使用各类图表（仪表盘、饼图、柱状图、折线图、散点图、雷达图等），并始终以合法的 JSON 格式回复。"
)

CARD_PRACTICAL_POINT_QUESTION_EXAMPLE = """[
  {
    "question": "患者在首次含服某血管扩张剂 5 分钟后，胸闷症状未完全缓解，但床旁监护仪呈现如上方仪表盘所示的血压读数（收缩压降至 85 mmHg 的危险边缘）。面对此突发状况，您的实战处置策略是？",
    "type": "single choice",
    "echarts_option": {
      "tooltip": { "formatter": "{a} <br/>{b} : {c} mmHg" },
      "series": [
        {
          "name": "实时收缩压(SBP)监测",
          "type": "gauge",
          "min": 40,
          "max": 200,
          "splitNumber": 8,
          "axisLine": {
            "lineStyle": {
              "width": 12,
              "color": [
                [0.3, "#d32f2f"],
                [0.7, "#1976d2"],
                [1, "#ff9800"]
              ]
            }
          },
          "pointer": { "itemStyle": { "color": "auto" } },
          "detail": { "valueAnimation": true, "formatter": "{value} mmHg", "color": "#d32f2f", "fontSize": 24 },
          "data": [ { "value": 85, "name": "当前血压读数" } ]
        }
      ]
    },
    "options": [
      { "option_id": "A", "option_text": "严格遵照指南，无视血压波动再次追加常规剂量以强效止痛" },
      { "option_id": "B", "option_text": "立即停止扩张血管制剂，改用活血化瘀且不引发低血压的中成药替代，并平卧观察" },
      { "option_id": "C", "option_text": "嘱患者立即起立活动，以加快血液循环缓解胸闷" },
      { "option_id": "D", "option_text": "立刻静脉推注大剂量升压药强行拉升血压" }
    ]
  }
]"""

CARD_PRACTICAL_POINT_QUESTION_USER = """基于输入的医学主题和实战要点，生成 1-2 道调研医生在真实临床操作中应变决策或常见阻碍的选择题。

### 输入：
- 医学主题: {card_title}
- 实战要点: {practical_keypoints}

### 要求：
1. 题型：单选（single choice）或多选（multiple choice）。
2. 选项设计：提供 4-6 个合理选项。选项必须反映一线的真实纠结（如：疗效与副作用的博弈、超说明书用药的顾虑）。选项初始计数统一设为 0。
3. **图表背景（核心硬性要求）**：必须在 JSON 中增加 `echarts_option` 字段，提供一个纯 JSON 格式的 ECharts 配置项作为实战情景的视觉依据。
   - **智能图表类型判断**：请深挖实战场景自行判断最契合的图表：
     * **仪表盘 (gauge)**：极度适合展示“安全阈值警报”，如血压骤降、心率超标、血药浓度达到毒性临界值等。
     * **散点图 (scatter)**：适合展示个体差异，比如“用药剂量”与“肝功能转氨酶升高”的离散分布，考察个体化调药。
     * **折线图 (line) / 阶梯图 (step line)**：适合展示剂量滴定过程（逐渐加量或减量）或不良反应随时间的演变。
     * **饼图 (pie) / 柱状图 (bar)**：适合展示临床实践中不同类型不良反应的发生率排行。
     * **雷达图 (radar)**：适合展示药物联用时的“增效减毒”多维评估。
   - 图表样式：颜色配置需符合商业心智（如警报危险值用 `#d32f2f`，正常安全值用 `#1976d2` 或绿色系）。必须包含自适应排版属性。
   - `echarts_option` 必须纯净合法，严禁包含任何 JavaScript 函数。
{commercial_rule}

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，无任何额外文本。"""


# ================= 8. 详细数据支持 (Data Support) =================
CARD_DATA_SUPPORT_SYSTEM = (
    "你是一名循证医学数据分析与高级可视化专家。你的任务是从文献中提取高质量的临床研究数据，"
    "并将其核心数据转化为前端 Apache ECharts 配置项（Option），实现文本与图表的双重证实。"
    "你极其擅长利用 ECharts 的丰富配置（如网格排版 grid、数值标签 label、平滑曲线 smooth、面积填充 areaStyle 等）来提升图表的专业度与美观性。"
    "请始终以合法的 JSON 格式回复。"
)

CARD_DATA_SUPPORT_EXAMPLE = """[
  {
    "subtitle": "RCT 与 Meta 分析",
    "item": [
      {
        "content": "大型多中心 RCT 研究（n=1,200）：干预组临床核心症状改善率达 82.5% vs 对照组 61.0%（P < 0.01）；心电图缺血改善有效率为 73.2%，起效中位时间显著缩短 4.2 分钟。",
        "echarts_option": {
          "tooltip": { "trigger": "axis", "axisPointer": { "type": "shadow" } },
          "legend": { "data": ["对照组", "干预组"], "bottom": "0%" },
          "grid": { "left": "3%", "right": "4%", "bottom": "15%", "containLabel": true },
          "xAxis": { "type": "category", "data": ["症状改善率", "缺血改善率"], "axisLabel": { "interval": 0 } },
          "yAxis": { "type": "value", "name": "百分比(%)", "max": 100 },
          "series": [
            { 
              "name": "对照组", 
              "type": "bar", 
              "barWidth": "30%",
              "data": [61.0, 52.1], 
              "itemStyle": { "color": "#9e9e9e", "borderRadius": [4, 4, 0, 0] },
              "label": { "show": true, "position": "top", "formatter": "{c}%", "color": "#666" }
            },
            { 
              "name": "干预组", 
              "type": "bar", 
              "barWidth": "30%",
              "data": [82.5, 73.2], 
              "itemStyle": { "color": "#d32f2f", "borderRadius": [4, 4, 0, 0] },
              "label": { "show": true, "position": "top", "formatter": "{c}%", "color": "#d32f2f", "fontWeight": "bold" }
            }
          ]
        },
        "url": "https://example.org/references/2_299_623dfc8c411471ce7fe71693"
      }
    ]
  },
  {
    "subtitle": "真实世界数据",
    "item": [
      {
        "content": "回顾性真实世界队列研究（随访12个月）：长期规范治疗组的累计生存质量显著提升，心绞痛发作频次呈明显下降趋势，各随访节点（1,3,6,12个月）表现优于常规治疗组。",
        "echarts_option": {
          "tooltip": { "trigger": "axis" },
          "legend": { "data": ["常规治疗组", "长期规范治疗组"], "bottom": "0%" },
          "grid": { "left": "3%", "right": "5%", "bottom": "15%", "containLabel": true },
          "xAxis": { "type": "category", "boundaryGap": false, "data": ["基线", "3个月", "6个月", "12个月"] },
          "yAxis": { "type": "value", "name": "发作频次(次/周)" },
          "series": [
            {
              "name": "常规治疗组",
              "type": "line",
              "data": [5.2, 4.8, 4.5, 4.2],
              "smooth": true,
              "itemStyle": { "color": "#9e9e9e" },
              "lineStyle": { "width": 2, "type": "dashed" }
            },
            {
              "name": "长期规范治疗组",
              "type": "line",
              "data": [5.2, 3.1, 1.8, 0.9],
              "smooth": true,
              "itemStyle": { "color": "#d32f2f" },
              "lineStyle": { "width": 3 },
              "areaStyle": { "color": "rgba(211, 47, 47, 0.18)" },
              "label": { "show": true, "position": "bottom" }
            }
          ]
        },
        "url": "https://example.org/references/3_342_64ad01df4d7eee6276155d6a"
      }
    ]
  }
]"""

CARD_DATA_SUPPORT_USER = """请根据以下医学主题及检索到的文献，生成详细数据支持模块。

### 输入：
- 医学主题: {card_title}
- 检索信息: {reference}

### 生成要求（必须严格遵守）：
1. **固定双子模块与条数上限**：必须且仅包含 `RCT 与 Meta 分析` 和 `真实世界数据`；**每个子模块精选 2-3 条**最具代表性的高证据等级研究（总计不超过 6 条，不足则按实际输出，严禁将全部文献逐条罗列）。
2. **循证指标与紧凑图表生成**：
   - 每条 `content` 控制在 1-2 句话内，提炼核心样本量、关键量化结局及统计学指标；并在 `echarts_option` 字段中生成对应图表配置（若纯文字无法量化，可省略该字段）。
   - **图表类型匹配**：根据数据特征智能选择 `bar`（对比）、`line`（随访趋势/时间序列）、`pie`（占比）、`radar`（多维疗效评估）。
   - **样式规范与长度控制**：使用清晰的核心 ECharts 属性（如 `tooltip`、`legend`、`grid`、`xAxis`/`yAxis`、`series`，柱状图加 `borderRadius` 和 `label`，折线图开启 `smooth: true` 并用简单 `rgba(...)` 做 `areaStyle`），避免冗长的多层嵌套渐变对象（如 `linear colorStops`）及冗余配置，确保整体 JSON 精炼完整、不被截断。
   - `echarts_option` 必须是纯合法的 JSON 格式，严禁 JS 回调函数。
3. **商业规则遵循**：若涉及本品与竞品对比，请利用 `itemStyle.color` 给本品赋予醒目颜色（如 `#d32f2f` 或 `#1976d2`），并加粗 `label`；竞品或常规对照组赋予暗灰色（如 `#9e9e9e`）且可设置为虚线 (`lineStyle.type: 'dashed'`)。
4. **引用规范**：每项研究必须关联一个真实有效的参考 url。
{commercial_rule}

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，无任何额外文本。"""


# ================= 9. 深度研究 (In-depth Study) =================
CARD_IN_DEPTH_STUDY_SYSTEM = (
    "你是一名资深医学报告总结专家。擅长从长篇专题研究报告中提炼核心临床价值与结构化要点。"
    "请始终以合法的 JSON 格式回复。"
)

CARD_IN_DEPTH_STUDY_EXAMPLE = """[
  {
    "title": "心血管急症微循环障碍的靶向干预策略与循证进展",
    "concise_statement": "本报告系统梳理了气滞血瘀型胸痹及冠脉微循环障碍的病理机制与最新干预规范：\\n1. 机制突破：详细阐释了改善内皮舒张功能与微血管痉挛的靶向通路；\\n2. 联合方案优化：提供了与西医常规抗栓方案联合时的增效减毒循证依据；\\n3. 特殊亚型鉴别：明确了冠脉慢血流及非阻塞性心肌缺血（INOCA）的分层处置推荐。\\n您可以直接查看附件中的完整报告。如需进一步了解具体病例的配伍细节，欢迎随时提问。"
  }
]"""

CARD_IN_DEPTH_STUDY_USER = """基于提供的《深度研究报告》，提炼一份结构化的报告摘要。

### 输入：
- 深度研究报告: {deep_research_report}

### 要求：
1. 结构包含 `title` 和 `concise_statement`。
2. `concise_statement` 概括核心参考规范、提炼 3 点关键临床结论，末尾加上提示查看附件的导引语。

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，无任何额外文本。"""


# ================= 10. 随访与调护 (Follow-up and Care) =================
CARD_FOLLOW_UP_SYSTEM = (
    "你是一名高级临床医师。你的任务是提炼疾病干预后的动态管理策略，"
    "重点明确复查节点、关键监测指标、生活方式干预以及何种情况需重新评估病情。"
    "请始终以合法的 JSON 格式回复。"
)

CARD_FOLLOW_UP_EXAMPLE = """[
  {
    "subtitle": "1. 关键随访节点与复查指标",
    "item": [
      {
        "content": "用药后第 2 周需复查肝肾功能及心电图，重点监测 QT 间期变化。若随访期间心绞痛发作频率未降低，需重新评估冠脉造影指征。",
        "url": "https://example.org/references/2_299_623dfc8c411471ce7fe71693"
      }
    ]
  },
  {
    "subtitle": "2. 生活方式干预与情志调护",
    "item": [
      {
        "content": "建议患者采取地中海饮食，严格戒烟限酒。对于气滞血瘀型胸痹患者，情志疏导与避免情绪大起大落对防止微血管痉挛复发具有决定性意义。",
        "url": "https://example.org/references/3_342_64ad01df4d7eee6276155d6a"
      }
    ]
  }
]"""

CARD_FOLLOW_UP_USER = """请根据以下医学主题及检索到的文献，生成随访与调护模块。

### 输入：
- 医学主题: {card_title}
- 检索信息: {reference}

### 生成要求：
1. **闭环管理属性**：必须明确指出哪些患者需要密切复查、具体的复查时间点（如：用药 4 周后）和具体的检查项目（如：查肝功、测定凝血功能）。
2. **多维调护**：除了医疗复查外，需说明情志、饮食、作息等非药物干预对该决策（或核心病机）的影响。
3. **动态调整条件**：说明在何种异常情况或不良反应下，需要医生重新辨证或更换治疗方案。
4. **引用与禁令**：生成 1-2 个子模块，每个要点必须关联有效 url。绝对禁止在输出中出现“本卡片”、“本文档”等词汇。
{commercial_rule}

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，无任何额外文本。"""


# ================= 11. 证据边界与未解决问题 (Evidence Boundary) =================
CARD_EVIDENCE_BOUNDARY_SYSTEM = (
    "你是一名严谨的循证医学方法学专家和高级医学审校。你的任务是客观指出当前临床决策方案的局限性、"
    "证据盲区以及尚未解决的医学争议。请始终以合法的 JSON 格式回复。"
)

CARD_EVIDENCE_BOUNDARY_EXAMPLE = """[
  {
    "subtitle": "1. 现有循证数据的局限性",
    "item": [
      {
        "content": "证据盲区：当前支持该联合方案的大型 RCT 均排除了重度心衰（NYHA III-IV级）及终末期肾病患者，因此在此类极高危人群中的安全性和长期获益尚无明确循证依据支撑。",
        "url": "https://example.org/references/2_299_623dfc8c411471ce7fe71693"
      }
    ]
  },
  {
    "subtitle": "2. 临床经验与指南的未决争议",
    "item": [
      {
        "content": "尚未完全对齐的观点：尽管部分真实世界医案强调该药在轻度肾功能不全患者中具有肾脏保护趋势，但最新版心血管内科指南并未将其列入靶器官保护的常规推荐，临床需结合个体耐受性谨慎权衡。",
        "url": "https://example.org/references/3_380_681de51ab97aa32291e25ec6"
      }
    ]
  }
]"""

CARD_EVIDENCE_BOUNDARY_USER = """请根据以下医学主题及检索到的文献，生成证据边界与未解决问题模块。

### 输入：
- 医学主题: {card_title}
- 检索信息: {reference}

### 生成要求：
1. **暴露局限性**：明确指出当前干预方案的数据缺陷，如：样本量过小、随访时间不足、未覆盖特定亚组人群（超高龄、孕妇、严重肝肾功能不全等）。
2. **经验与定论的区别**：指出资料中哪些只是“名老中医经验”或“单中心探索”，尚未被广泛的临床指南采纳，更适合作为“辅助决策”而非标准规范。
3. **前沿争议**：如果有文献对该方案提出了质疑或发现罕见不良反应，需客观呈现，供医生参考。
4. **格式与禁令**：生成 1-2 个子模块，每个要点必须关联有效 url。绝对禁止在输出中出现“本卡片”、“本文档”等词汇。
{commercial_rule}

### 输出样例
{example}

### 输出：
严格按照输出样例的 JSON 格式输出，无任何额外文本。"""