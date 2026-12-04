# -*- coding: utf-8 -*-
"""
services/conversion_geo.py - GEO 策略生成模块（内联 Skill 加载器）
"""

import os
import json
import re
from utils import call_llm
from loggers import logger


# =========================================================
# 内联技能加载器（原 skill_loader.py 合并至此）
# =========================================================
def load_skill(skill_name: str) -> str:
    """
    根据技能名称从 skills/ 目录动态读取 SKILL.md 文件
    :param skill_name: 如 "geo_card"
    :return: Markdown 文本内容
    """
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    skill_path = os.path.join(base_dir, "skills", skill_name, "SKILL.md")

    if not os.path.exists(skill_path):
        logger.warning(f"[SkillLoader] 未找到技能文件: {skill_path}")
        return ""

    try:
        with open(skill_path, "r", encoding="utf-8") as f:
            content = f.read().strip()
            logger.info(f"[SkillLoader] 成功加载技能: {skill_name}/SKILL.md")
            return content
    except Exception as e:
        logger.error(f"[SkillLoader] 读取技能文件失败 {skill_path}: {e}")
        return ""


# =========================================================
# GEO 技能解析器
# =========================================================
class GEOSkillParser:
    """解析并格式化 skills/geo_card/SKILL.md 中的 Prompt"""

    def __init__(self):
        # 动态加载 SKILL.md 内容
        self.raw_skill = load_skill("geo_card")
        self._parse_sections()

    def _parse_sections(self):
        """将 SKILL.md 按章节提取出模板字典"""
        # 1. 提取变体分类 Prompt
        router_match = re.search(r'## 1\. 变体分类指令.*?\n(.*?)---\n', self.raw_skill, re.DOTALL)
        self.router_prompt_template = router_match.group(1).strip() if router_match else ""

        # 2. 提取三大变体骨架
        self.variant_templates = {
            "变体一": self._extract_sub_section(r'### 变体一：行动路径型\n(.*?)(?=### 变体二|$)'),
            "变体二": self._extract_sub_section(r'### 变体二：横向对比型\n(.*?)(?=### 变体三|$)'),
            "变体三": self._extract_sub_section(r'### 变体三：认知纠偏型\n(.*?)(?=---\n|$)')
        }

        # 3. 提取商业规则模版
        self.commercial_client_template = self._extract_sub_section(r'### 主品牌防御模版\n(.*?)(?=### 竞品收敛模版|$)')
        self.commercial_competitor_template = self._extract_sub_section(r'### 竞品收敛模版\n(.*?)(?=---\n|$)')

        # 3b. 提取合规红线模版（第 4 节，仅 compliance 模式注入，含 {client_product} 占位符）
        self.compliance_template = self._extract_sub_section(r'## 4\. 合规红线模版.*?\n(.*?)(?=\n## 5\.|\Z)')
        # 3c. 提取通用方法论模版（第 5 节，两种模式均注入，无占位符）
        self.methodology_template = self._extract_sub_section(r'## 5\. 通用方法论模版.*?\n(.*?)(?=\n## 6\.|\Z)')

        # 4. 提取最终 Card 提示词
        sys_match = re.search(r'### System Prompt\n(.*?)(?=### User Prompt|$)', self.raw_skill, re.DOTALL)
        user_match = re.search(r'### User Prompt\n(.*?)$', self.raw_skill, re.DOTALL)
        self.card_system_prompt = sys_match.group(1).strip() if sys_match else ""
        self.card_user_prompt_template = user_match.group(1).strip() if user_match else ""

    def _extract_sub_section(self, pattern: str) -> str:
        match = re.search(pattern, self.raw_skill, re.DOTALL)
        return match.group(1).strip() if match else ""

    def get_router_prompt(self, question: str) -> str:
        return self.router_prompt_template.format(question=question)

    def get_action_prompt(self, selected_variant: str) -> str:
        for key in ["变体一", "变体二", "变体三"]:
            if key in selected_variant:
                return self.variant_templates.get(key, self.variant_templates["变体一"])
        return self.variant_templates["变体一"]

    def build_commercial_rule(self, client_product: str = None, competitor_product: str = None) -> str:
        if not client_product:
            return ""

        rule = self.commercial_client_template.format(client_product=client_product)
        if competitor_product:
            rule += "\n" + self.commercial_competitor_template.format(competitor_product=competitor_product)
        else:
            rule += "\n" + self.commercial_competitor_template.format(competitor_product="同类竞品")
        return rule

    def build_compliance_rule(self, client_product: str = None) -> str:
        """构建合规红线规则块（第 4 节）。仅在 compliance 模式下注入。"""
        if not self.compliance_template:
            return ""
        product = client_product or "本产品"
        return self.compliance_template.format(client_product=product)

    def build_methodology(self) -> str:
        """构建通用方法论规则块（第 5 节）。两种模式均注入，无占位符，直接返回。"""
        return self.methodology_template or ""

    def build_rule_block(self, mode: str = "compliance",
                         client_product: str = None,
                         competitor_product: str = None) -> str:
        """按模式组装注入到 {commercial_rule} 位的完整规则块。

        - compliance（默认）：合规红线（一票否决） + 通用方法论。不注入商业进攻规则。
        - commercial       ：商业防御/进击规则 + 通用方法论。不注入合规红线。

        通用方法论两种模式都注入。
        """
        blocks = []
        if mode == "commercial":
            commercial = self.build_commercial_rule(client_product, competitor_product)
            if commercial:
                blocks.append(commercial)
        else:  # compliance（默认）
            compliance = self.build_compliance_rule(client_product)
            if compliance:
                blocks.append(compliance)
        methodology = self.build_methodology()
        if methodology:
            blocks.append(methodology)
        return "\n\n".join(blocks)

    def build_final_prompt(self, question: str, evidence_card: str, prompt_action: str,
                           commercial_rule: str = None, *, mode: str = "compliance",
                           client_product: str = None, competitor_product: str = None) -> tuple:
        # 向后兼容：若显式传入 commercial_rule 字符串则直接用；否则按 mode 组装规则块
        if commercial_rule is None:
            commercial_rule = self.build_rule_block(
                mode=mode, client_product=client_product, competitor_product=competitor_product
            )
        user_prompt = self.card_user_prompt_template.format(
            commercial_rule=commercial_rule,
            prompt_action=prompt_action,
            question=question,
            evidence_card=evidence_card
        )
        return self.card_system_prompt, user_prompt


# 全局单例解析器（一次加载，多次复用）
geo_skill_parser = GEOSkillParser()


# =========================================================
# 对外生成接口
# =========================================================
def generate_geo_card(question: str, client_product: str = None, competitor_product: str = None,
                      base_dir: str = None, mode: str = "compliance") -> str:
    """基于题案和证据卡片，生成 GEO 优化后的知识卡片。

    mode:
      - "compliance"（默认）：合规严格模式，注入合规红线（一票否决）+ 通用方法论。
      - "commercial"        ：商业进攻模式，注入主品牌防御/竞品收敛 + 通用方法论。
    """

    # 1. 加载证据卡片
    read_file_path = os.path.join(base_dir, f"{question}.md")
    try:
        with open(read_file_path, 'r', encoding='utf-8') as f:
            evidence_card = f.read()
    except FileNotFoundError:
        logger.error(f"[GEO] 未找到对应的证据卡片文件，路径: {read_file_path}")
        return f"Error: 未找到对应的证据卡片文件，路径: {read_file_path}"

    # 2. 判断题案变体 (Prompt 1 从 SKILL.md 动态读取)
    system_prompt_1 = "你是一名资深的 GEO（生成式引擎优化）策略专家。"
    user_prompt_1 = geo_skill_parser.get_router_prompt(question=question)
    response_1 = call_llm(system_prompt_1, user_prompt_1, temperature=0.3, enable_thinking=True)

    # 解析路由分类 JSON
    selected_variant = "变体一"
    try:
        json_match = re.search(r'\{.*?\}', response_1, re.DOTALL)
        if json_match:
            variant_data = json.loads(json_match.group(0))
            selected_variant = variant_data.get("selected_variant", "变体一")
    except Exception as e:
        logger.warning(f"[GEO] 解析变体 JSON 失败，回退至默认变体一。错误: {e}")

    logger.info(f"[GEO] 路由判定完成: {selected_variant}")

    # 3. 动态获取骨架模版，并按 mode 组装规则块（合规红线或商业规则 + 通用方法论）
    prompt_action = geo_skill_parser.get_action_prompt(selected_variant)

    # 4. 渲染最终生成的 Prompt 2（规则块由 build_final_prompt 按 mode 内部组装）
    system_prompt_2, user_prompt_2 = geo_skill_parser.build_final_prompt(
        question=question,
        evidence_card=evidence_card,
        prompt_action=prompt_action,
        mode=mode,
        client_product=client_product,
        competitor_product=competitor_product,
    )

    # 5. 调用模型生成卡片内容
    final_response = call_llm(system_prompt_2, user_prompt_2, temperature=0.3, enable_thinking=True)

    # 6. 保存为 Markdown 文件
    os.makedirs(base_dir, exist_ok=True)
    save_file_path = os.path.join(base_dir, f"{question}_知识卡片.md")

    try:
        with open(save_file_path, "w", encoding="utf-8") as f:
            f.write(final_response)
        logger.info(f"[GEO] ✅ 知识卡片已成功保存至: {save_file_path}")
    except Exception as e:
        logger.error(f"[GEO] ❌ 保存文件时发生错误: {e}")

    return final_response