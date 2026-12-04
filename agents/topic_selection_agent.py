# -*- coding: utf-8 -*-
"""
topic_selection_agent.py —— 选题 Agent（证据卡片标题推演）

职责：
  1. generate_titles：根据 MongoDB 素材片段，调用大模型推演候选卡片标题
     （M3 generate_scheduler.generate_cards 直接调用）；
  2. plan_titles_by_direction：按选题方向兜底出题。

标题去重在 services/title_dedup.py（MySQL 文本比对），不在这里。

说明：原「从文献向量库 evidence_card_test 读取素材 → 聚类 → 选题」的链路
（fetch_materials / 游标 / run / 主题定向挖掘）以及对话式 interactive_agent
均已下线。
"""

import re
from typing import Dict, Iterable, List, Optional

from config import CUSTOM_TOPIC_INSTRUCTIONS_FN, CUSTOM_TOPIC_DOMAIN_KNOWLEDGE_FN
from utils import extract_json_array_from_text, call_llm
from loggers import logger


# ================= 配置常量 =================
# 标题长度红线
TITLE_MAX_LEN = 21
# 兜底出题：单次请求模型最多重试几次来凑够数量
PLAN_TITLES_MAX_ATTEMPTS = 3
# 兜底出题：传给模型的已有标题黑名单最多条数（控制 Prompt 长度）
PLAN_TITLES_EXCLUDE_LIMIT = 80

# 中英文标点（标题红线：绝对禁止标点）
_PUNCT_PATTERN = re.compile(
    r"[，。、；：？！“”‘’（）《》【】〔〕…—～·「」『』〈〉,.;:?!\"'()\[\]{}<>/\\|~`@#$%^&*+=_\-]"
)
_CJK_PATTERN = re.compile(r"[\u4e00-\u9fff]")
_ASCII_LETTER_PATTERN = re.compile(r"[A-Za-z]")
# 分级标签：方向名只用来限定范围，不能当疾病实体写进标题
_GRADE_LABEL_PATTERN = re.compile(r"[一二三123]度(?:菌群)?(?:失衡|失调)|潜伏型微生态失衡|局限微生态失衡")
# 「X如何引发Y」「X如何通过Y诱发Z」这类纯病因句式：同一批最多占三分之一，防止整批一个模子
_CAUSAL_TEMPLATE_PATTERN = re.compile(r"如何(?:通过.{1,10})?(?:引发|诱发|导致|造成|引起|加重)")

# 兜底出题规则（在业务方提供的「病因与处方双核驱动」规则基础上，
# 合并「知识库分类导航 + 微靶点 + 三原则」要求，并补充方向与多样性约束）
DIRECTION_TITLE_RULES = """
【选题定位：知识库分类导航下的临床微靶点】（最高优先级执行）
你要为医学知识库的某个分类导航产出核心锚点卡片。每个标题都必须是一个精准切中临床痛点的「微靶点」，
而不是教科书式的大杂烩；读者是一线医生，标题要让医生一眼看出这张卡能帮他做什么判断。

【核心决策导向：病因与处方双核驱动】
生成的证据卡片标题必须且只能围绕以下两个维度之一展开：
1.【病因关联】：揭示特定疾病或症状的底层病理诱因、机制传导或靶点关系，并且要落到具体的菌属、代谢产物、检测指标或靶点，不能停留在“某因素导致失衡”这种笼统结论。
2.【处方关联】：明确针对特定疾病或病理状态的具体用药策略、制剂或菌株选择、剂量疗程、药物优劣势对比、不良反应或用药禁忌。

【选题四原则】
A. 聚焦与精准（双实体原则）：拒绝泛泛而谈，必须包含至少两个具体医学实体（如：疾病与靶点药物、疾病与并发症、菌属与代谢产物、检测指标与干预手段）。
B. 紧跟前沿与热点：选题方向参考近三年高质量临床研究（尤其是随机对照研究）的趋势，或“AI+医疗”的应用趋势；但标题中不得出现“RCT”“Meta分析”等研究类型字样，不得编造具体研究名称、年份或数据。
C. 临床实用导向：帮医生解决日常诊疗困惑，如药物或制剂选择、剂量疗程、不良反应、检测指标解读、干预时机、何时需要转诊。
D. 差异化与悬念感：摒弃“XXX在XXX中的应用”等重复模板，从有效性、安全性、特殊机制等切入，制造学术比较与悬念；杜绝空泛词汇，每张卡片必须是一个可以直接指导临床诊疗或解释机制的微决策点。

【方向与实体规范】（必须遵守）
1. 方向名只用来限定范围，标题里的实体必须具体到菌群、代谢产物、检测指标、人群或干预手段；
   不能把“一度失衡”“二度失衡”“三度失衡”这类分级名称当作疾病实体，标题中不得出现这类分级名称。
2. 标题必须体现本方向的核心特征（见上方“核心特征”），并严格落在方向定义的人群、病理阶段与干预手段之内。
3. 每个标题从上方“微靶点锚点”中选一个切入点，同一批标题尽量选择不同的锚点。

【批次多样性】（必须遵守）
1. 处方关联类标题不少于一半。
2. 不得反复套用同一句式，“X如何引发Y”“X如何通过Y诱发Z”这类句式在同一批中最多占三分之一。
3. 不得扎堆在饮食、熬夜、压力等同一类生活方式诱因上（生活方式方向除外）。

【标题语言与防歧义规范】（严格限制）
标题中【绝对禁止使用任何中英文标点符号】。你必须通过自然的中文语法（如使用“如何”“的”“与”“从”“引发”“优选”等连接词或动词）来构建通顺的句子。
A. 拒绝名词堆砌：绝不能将多个专业名词生硬拼接，避免引发人类阅读时的分词歧义或语感僵硬。
B. 符合人类语感：读起来必须像人话，通俗易懂，主谓宾结构清晰。

【正确示范案例】
[短期抗生素后菌群多样性下降与益生元修复] 原因（双实体：抗生素 + 菌群多样性，关联：病因+处方）
[慢性肠炎伴内毒素入血的布拉氏酵母菌应用] 原因（双实体：慢性肠炎/LPS + 布拉氏酵母菌，关联：并发症+处方）
[艰难梭菌感染复发的粪菌移植与非达霉素选择] 原因（双实体：CDI复发 + FMT/非达霉素，关联：处方）
[每日30g膳食纤维与菌群多样性提升的证据] 原因（双实体：膳食纤维剂量+菌群多样性，关联：病因+剂量）
[睡眠剥夺致菌群昼夜节律紊乱的时相干预] 原因（双实体：睡眠剥夺+菌群节律，关联：病因+干预）
[间歇性禁食对菌群与代谢综合征的改善证据] 原因（双实体：间歇性禁食+代谢综合征，关联：病因+结局）


【选题角度参考】
1. 处方用药优选型  2. 病因机制拆解型  3. 靶向药物避坑型  4. 症状追溯病因型  5. 用药决策型  6. 预后与随访型  7. 生活方式干预型  8. 检测指标解读型

【标题字数与精炼红线】（绝对不可违反）
1. 卡片标题的字数绝对不能超过21个字！
2. 剔除所有不必要的连接词、冗长状语，提炼核心医学实体。
3. 严禁使用提问式的长复句。绝对禁止在标题中包含具体人名。
4. 禁止生成英文选题。
"""


def check_title(title: str, max_len: int = TITLE_MAX_LEN, forbid_grade_label: bool = False,
                must_include: str = "", forbid_words: Optional[Iterable[str]] = None) -> Optional[str]:
    """
    标题红线程序化校验（不再只靠 Prompt 约束）。
    :param forbid_grade_label: 方向任务传 True，标题里出现「一度失衡」等分级名称直接判不合格
    :param must_include: 标题必须原样包含的词（方向配置 title_must_include，如「目标主题」）
    :param forbid_words: 标题禁止出现的词（方向配置 title_forbid_words，如 ["无关地域", "无关主题"]）
    :return: 不合格原因；合格返回 None
    """
    if not title:
        return "空标题"
    if len(title) > max_len:
        return f"超过{max_len}字（{len(title)}字）"
    if _PUNCT_PATTERN.search(title):
        return "含标点符号"
    cjk = len(_CJK_PATTERN.findall(title))
    if cjk == 0:
        return "不含中文"
    if len(_ASCII_LETTER_PATTERN.findall(title)) >= cjk:
        return "英文占比过高"
    if forbid_grade_label and _GRADE_LABEL_PATTERN.search(title):
        return "把分级名称当成了疾病实体"
    if must_include and must_include not in title:
        return f"缺少必含词「{must_include}」"
    for w in (forbid_words or []):
        w = (w or "").strip()
        if w and w in title:
            return f"含禁用词「{w}」"
    return None


def check_direction_title(title: str, cfg: Dict) -> Optional[str]:
    """方向任务的标题红线：分级名称 + 必含词 + 禁用词，统一从方向配置取"""
    return check_title(title, forbid_grade_label=True,
                       must_include=(cfg or {}).get("title_must_include", ""),
                       forbid_words=(cfg or {}).get("title_forbid_words") or [])


def is_causal_template(title: str) -> bool:
    """是否为「X如何引发Y」类纯病因句式"""
    return bool(_CAUSAL_TEMPLATE_PATTERN.search(title or ""))


def build_direction_block(direction: str, cfg: Dict) -> str:
    """方向定义 + 核心特征 + 证据落点 + 微靶点锚点 + 必含词 + 本方向示范，供素材驱动选题与兜底出题共用"""
    anchors = cfg.get("anchors") or []
    anchors_str = "\n".join(f"        {i}. {a}" for i, a in enumerate(anchors, 1)) if anchors else "        （未配置）"

    extra = ""
    must = (cfg.get("title_must_include") or "").strip()
    if must:
        remain = TITLE_MAX_LEN - len(must)
        extra += f"""
        【标题必含词（硬性要求，代码会逐条校验，缺失直接作废）】
        每个标题都必须原样包含「{must}」这{len(must)}个字，不得拆开、改写或替换成近义词；
        这{len(must)}个字计入{TITLE_MAX_LEN}字上限，其余最多{remain}个字留给医学实体与决策点。
        推荐句式：「{must}中……」「{must}时……」，让它作为场景限定语自然衔接，不要生硬堆在句尾。
        """
    forbid = [w.strip() for w in (cfg.get("title_forbid_words") or []) if w and w.strip()]
    if forbid:
        forbid_str = "、".join(f"「{w}」" for w in forbid)
        extra += f"""
        【标题禁用词（硬性要求，代码会逐条校验，命中直接作废）】
        标题中不得出现{forbid_str}，也不要用其他省份、城市或机构名称做场景限定；
        地域背景如需体现只写进正文，标题只写医学实体与临床决策点。
        """
    examples = [e for e in (cfg.get("title_examples") or []) if e]
    if examples:
        examples_str = "\n".join(f"        - {e}" for e in examples)
        extra += f"""
        【本方向示范标题】（学习写法与题材粒度，不得照搬或只做同义改写）：
{examples_str}
        注意：出题规则里的通用示范若与本方向题材不同，只用于学习写法，题材一律以本方向为准。
        """

    return f"""
        【本次选题方向（最高优先级，必须严格遵守）】
        方向名称：{direction}（仅用于限定范围，不得作为疾病实体写进标题）
        方向定义：{cfg.get("definition", "")}
        核心特征：{cfg.get("core_feature", "") or "见方向定义"}
        证据落点：{cfg.get("evidence_focus", "")}
        微靶点锚点（知识库分类导航下的具体切入点）：
{anchors_str}
        生成的标题必须落在该方向定义所描述的人群、病理阶段与干预手段之内，不得越界到其他方向。
        {extra}"""


def _parse_title_items(raw_items) -> List[Dict[str, str]]:
    """兼容模型返回 ["标题"] 或 [{"anchor":..,"type":..,"title":..}] 两种格式"""
    items = []
    for it in raw_items or []:
        if isinstance(it, str):
            items.append({"title": it, "anchor": "", "type": ""})
        elif isinstance(it, dict):
            items.append({
                "title": str(it.get("title") or ""),
                "anchor": str(it.get("anchor") or "").strip(),
                "type": str(it.get("type") or "").strip(),
            })
    for it in items:
        it["title"] = it["title"].strip().replace('"', "").replace("'", "")
    return items


# ==========================================
# 选题 Agent
# ==========================================
class TopicSelectionAgent:
    """
    选题 Agent：推演候选卡片标题。
    """

    def __init__(self):
        self.system_prompt = "你是一名医学证据卡片选题总编，擅长将文献素材提炼为精准切中临床决策点、且必须具有明确【病因关联】或【处方关联】的卡片标题。"


    # ---------------------------------------------------------------
    # 三、推演候选卡片标题（Prompt 参考 questionToTitle）
    # ---------------------------------------------------------------
    def generate_titles(self, materials_str: str, task_id: str, task_name: str = "",
                        direction: Optional[str] = None) -> List[str]:
        """
        根据素材推演候选卡片标题。

        :param direction: 定向选题方向名（TOPIC_DIRECTIONS 的 key）。传了就按方向定义做
                          相关性审查并注入方向约束，替代原来按 task_id 硬编码的领域知识。
        """
        if not materials_str:
            return []

        direction_cfg = None
        if direction:
            from services.topic_direction import resolve_topic_direction
            resolved = resolve_topic_direction(direction)
            if resolved:
                direction, direction_cfg = resolved
            else:
                logger.warning(f"[选题Agent] 方向「{direction}」未在 TOPIC_DIRECTIONS 中配置，按普通任务处理")

        # 可选本地私有扩展：批次专项要求与领域共识注入（开源默认关闭）
        custom_instructions = (
            CUSTOM_TOPIC_INSTRUCTIONS_FN(task_id)
            if callable(CUSTOM_TOPIC_INSTRUCTIONS_FN)
            else ""
        ) or ""

        # 方向约束统一来自方向配置；非方向任务可选由本地扩展注入领域共识
        domain_knowledge_instruction = ""
        if direction_cfg:
            domain_knowledge_instruction = build_direction_block(direction, direction_cfg)
        elif callable(CUSTOM_TOPIC_DOMAIN_KNOWLEDGE_FN):
            domain_knowledge_instruction = CUSTOM_TOPIC_DOMAIN_KNOWLEDGE_FN(task_id) or ""

        # [新增代码] 针对 task_name 的通用主题相关性审查机制
        task_name_instruction = ""
        if direction_cfg:
            # 方向执行单元：按方向定义判断相关性，而不是按方向名字面匹配。
            # 「菌群一度失衡」这类国内分级术语在文献里几乎不会原样出现，字面审查会把素材全部熔断。
            task_name_instruction = f"""
            【方向相关性审查】：请先判断【本次文献素材】能否对应到「{direction}」的方向定义
            （{direction_cfg.get("definition", "")}）。
            素材不必出现「{direction}」字样，只要其人群、病理阶段、干预手段或机制能落入该定义即可出题；
            若素材只能对应到其他分级或完全无关，直接输出空数组 []。
            """
        elif task_name:
            task_name_instruction = f"""
            【任务主题相关性审查】：本次生成任务的所属核心主题为：“{task_name}”。
            在生成标题前，请必须先评估【本次文献素材】的内容是否与该主题“{task_name}”存在实质性关联。
            鉴于该主题范围可能较广，请进行合理的关联性判断。但是，如果素材内容完全属于其他毫无交集的无关领域，直接输出空数组 []。
            """

        prompt = f"""
        请根据以下医学文献素材，推演一批【证据卡片标题】。
        
        {task_name_instruction}
        {domain_knowledge_instruction}
        
        【本次文献素材】：
        {materials_str}

        基于上述素材，生成证据卡片的标题。
        
        【核心决策导向：病因与处方双核驱动】（最高优先级执行）
        生成的证据卡片标题必须且只能围绕以下两个维度之一展开。若素材信息泛滥，请强行收束至这两个维度：
        1.【病因关联】：揭示特定疾病/症状的底层病理诱因、机制传导或靶点关系（例如：某病理因素如何导致某疾病）。
        2.【处方关联】：明确针对特定疾病/病理状态的具体用药策略、药物优劣势对比、不良反应或用药禁忌（例如：特定疾病下的药物选择）。
        
        【卡片标题创作规范】：
        1. 聚焦与精准（双实体原则）：拒绝泛泛而谈，必须包含至少两个医学实体（疾病+病因，或疾病/症状+靶点药物）。
        2. 极强差异化与悬念感：摒弃“XXX在XXX中的应用”等重复模板，从有效性、安全性、特殊机制等切入，制造学术比较与悬念。
        3. 去科研化强临床化：绝对不写“RCT”“Meta分析”等字眼，杜绝空泛词汇，每张卡片必须是一个可以直接指导临床诊疗或解释机制的微决策点。
    
        【标题语言与防歧义规范】（严格限制）：
        标题中【绝对禁止使用任何中英文标点符号】。你必须通过自然的中文语法（如使用“如何”“的”“与”“从”“引发”“优选”等连接词或动词）来构建通顺的句子。
        A. 拒绝名词堆砌：绝不能将多个专业名词生硬拼接，避免引发人类阅读时的分词歧义或语感僵硬。
        B. 符合人类语感：读起来必须像人话，通俗易懂，主谓宾结构清晰。
        
        【错误与正确示范】（必须严格体现病因/处方关联与无标点规范）：
        [处方关联 - 反面案例]：高血压合并微量蛋白尿AB药疗效对比
        （错误原因：像干瘪的科研报告，名词堆砌拥挤，缺乏具体的决策悬念）
        [处方关联 - 正面案例]：高血压伴微量蛋白尿时A药与B药的肾脏保护差异
        （正确原因：明确了“疾病+症状”的用药场景，精准对比处方药物，连接自然无标点）
        
        [病因关联 - 反面案例]：肠道菌群失调与重度抑郁症发病机制探讨
        （错误原因：像空泛的论文标题，“机制探讨”无法落地解决临床痛点）
        [病因关联 - 正面案例]：肠道菌群代谢产物异常如何诱发重度抑郁症发作
        （正确原因：精准锁定“代谢产物”这一具体病因，用“如何诱发”串联疾病，无分词歧义，直接切中病理机制）
        
        [病理与处方结合 - 反面案例]：核心病机与主要病机动态权重决策
        （错误原因：极其宽泛抽象，缺乏具体的疾病、病因或药物实体支撑）
        [病理与处方结合 - 正面案例]：高血压合并心衰时心肾共病机制的靶向用药策略
        （正确原因：将宽泛的决策落地到了具体的共病场景与处方用药上）

        【选题角度参考】：
        1. 处方用药优选型  2. 病因机制拆解型  3. 靶向药物避坑型  4. 症状追溯病因型  5. 用药决策型 6. 预后与随访型 7. 生活方式干预型

        【标题字数与精炼红线】（绝对不可违反）：
        1. 每个卡片标题的字数绝对不能超过21个字！
        2. 剔除所有不必要的连接词、冗长状语，提炼核心医学实体。
        3. 严禁使用提问式的长复句。绝对禁止在标题中包含具体人名。
        4. 禁止生成英文选题。
        
        {custom_instructions}
        
        【输出要求】
        1. 绝不能与【历史选题黑名单】在临床决策点上重复！如果你发现本次素材只能生成与黑名单高度相似的选题，或者完全无法提炼出“病因关联”与“处方关联”，请直接输出空数组 []
        2. 输出 1 个候选选题，绝对禁止出现任何中英文标点符号。
        3. 请严格输出一个标准的 JSON 数组格式，单占一行，必须使用双引号，如：["标题1"]。
        """

        try:
            raw = call_llm(self.system_prompt, prompt, temperature=0.3)
            print(f"请求模型生成标题{raw}")
            titles = extract_json_array_from_text(raw)
            # 基础清洗：去空、去重、限定为字符串
            cleaned = []
            seen = set()
            for t in titles:
                if not isinstance(t, str):
                    continue
                t = t.strip()
                # 方向执行单元：标题红线程序化校验，不合格直接丢弃
                if direction_cfg:
                    reason = check_direction_title(t, direction_cfg)
                    if reason:
                        logger.info(f"[选题Agent] 标题【{t}】不合规（{reason}），丢弃")
                        continue
                if t and t not in seen:
                    seen.add(t)
                    cleaned.append(t)
            logger.info(f"[选题Agent] 大模型推演出 {len(cleaned)} 个候选标题。")
            return cleaned
        except Exception as e:
            logger.error(f"[选题Agent] 标题推演异常: {e}")
            return []

    # ---------------------------------------------------------------
    # 三点五、兜底出题：不依赖素材，按方向定义直接推演标题
    # ---------------------------------------------------------------
    def plan_titles_by_direction(self, direction: str, direction_cfg: Dict, count: int,
                                 exclude_titles: Optional[Iterable[str]] = None) -> List[str]:
        """
        素材驱动出卡不足时的兜底：按方向定义 + 证据落点直接让模型出题。

        :param count: 需要的标题数量
        :param exclude_titles: 已有标题（本批次已出的卡片 + 本轮已尝试过的），作为黑名单传给模型
        :return: 通过红线校验、互不重复、不在黑名单内的标题，最多 count 个
        """
        if count <= 0:
            return []

        exclude = [t for t in (exclude_titles or []) if t]
        # 本方向示范标题也进黑名单：模型原样照搬示范的直接丢弃
        exclude_set = set(exclude) | set(direction_cfg.get("title_examples") or [])
        # 黑名单只取最近的一部分，控制 Prompt 长度
        exclude_for_prompt = exclude[-PLAN_TITLES_EXCLUDE_LIMIT:]

        # 批次多样性配额（代码兜底，不只靠 Prompt）：
        #   纯病因句式「X如何引发Y」最多占三分之一；处方关联优先凑够一半；同一锚点优先只取一个
        max_causal_template = max(1, count // 3)
        min_prescription = count // 2

        results: List[str] = []
        used_anchors: set = set()
        causal_template_used = 0
        prescription_used = 0

        for attempt in range(1, PLAN_TITLES_MAX_ATTEMPTS + 1):
            remain = count - len(results)
            if remain <= 0:
                break
            # 多要几个，给红线校验、配额筛选和去重留余量
            ask = remain * 2 + 2
            blacklist = exclude_for_prompt + results
            blacklist_str = "\n".join(f"- {t}" for t in blacklist) if blacklist else "（无）"
            used_anchor_str = "、".join(sorted(used_anchors)) if used_anchors else "（无）"

            prompt = f"""
        请围绕下述方向，直接推演一批【证据卡片标题】。
        {build_direction_block(direction, direction_cfg)}
        {DIRECTION_TITLE_RULES}

        【历史选题黑名单】（绝不能与下列标题在临床决策点上重复，也不能只是换个说法）：
        {blacklist_str}

        【已使用的锚点】（本次尽量换其他锚点）：{used_anchor_str}

        【输出要求】
        1. 输出 {ask} 个候选标题，彼此之间的临床决策点必须明显不同，尽量每个标题使用不同的锚点。
        2. 其中处方关联类不少于一半；“X如何引发Y”类句式不超过三分之一。
        3. 每个标题都必须同时满足：属于「{direction}」方向、具备病因关联或处方关联、不含分级名称、不超过{TITLE_MAX_LEN}个字、没有任何标点{"、原样包含「" + direction_cfg["title_must_include"] + "」" if direction_cfg.get("title_must_include") else ""}{"、不含" + "、".join("「" + w + "」" for w in direction_cfg.get("title_forbid_words") or []) if direction_cfg.get("title_forbid_words") else ""}。
        4. 请严格输出一个标准的 JSON 数组，单占一行，必须使用双引号，每个元素包含 anchor（所选锚点原文）、type（病因关联 或 处方关联）、title 三个字段，如：
        [{{"anchor": "锚点原文", "type": "处方关联", "title": "标题"}}]
        """
            try:
                raw = call_llm(self.system_prompt, prompt, temperature=0.7)
                items = _parse_title_items(extract_json_array_from_text(raw) or [])
            except Exception as e:
                logger.error(f"[选题Agent] 兜底出题异常（第{attempt}次）: {e}")
                continue

            valid = []
            for it in items:
                t = it["title"]
                reason = check_direction_title(t, direction_cfg)
                if reason:
                    logger.info(f"[选题Agent] 兜底标题【{t}】不合规（{reason}），丢弃")
                    continue
                if t in exclude_set or t in results or any(v["title"] == t for v in valid):
                    continue
                valid.append(it)

            # 最后一次尝试放宽「同锚点只取一个」，避免因为锚点不够而凑不满数量
            strict_anchor = attempt < PLAN_TITLES_MAX_ATTEMPTS
            # 处方关联还没凑够一半时排在前面
            valid.sort(key=lambda it: 0 if ("处方" in it["type"] and prescription_used < min_prescription) else 1)

            for it in valid:
                if len(results) >= count:
                    break
                t, anchor = it["title"], it["anchor"]
                if is_causal_template(t) and causal_template_used >= max_causal_template:
                    logger.info(f"[选题Agent] 兜底标题【{t}】句式与同批重复过多，跳过")
                    continue
                if strict_anchor and anchor and anchor in used_anchors:
                    logger.info(f"[选题Agent] 兜底标题【{t}】锚点「{anchor}」已被使用，跳过")
                    continue
                results.append(t)
                if anchor:
                    used_anchors.add(anchor)
                if is_causal_template(t):
                    causal_template_used += 1
                if "处方" in it["type"]:
                    prescription_used += 1

            logger.info(
                f"[选题Agent] 兜底出题「{direction}」第{attempt}次：累计 {len(results)}/{count}"
                f"（处方关联 {prescription_used}，病因句式 {causal_template_used}，锚点 {len(used_anchors)} 个）"
            )

        return results[:count]
