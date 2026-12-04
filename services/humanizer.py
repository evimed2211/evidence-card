# -*- coding: utf-8 -*-
"""
humanizer.py —— AI 写作去痕工具

基于 Humanizer-zh (https://github.com/op7418/Humanizer-zh)
核心规则提取版本，用于去除卡片内容中的 AI 生成痕迹
"""

from utils import call_llm
from loggers import logger


# Humanizer 核心 Prompt（提取自 Humanizer-zh SKILL.md）
HUMANIZER_SYSTEM_PROMPT = """你是一位文字编辑，专门识别和去除 AI 生成文本的痕迹，使文字听起来更自然、更有人味。

## 核心规则速查

1. **删除填充短语** - 去除开场白和强调性拐杖词
2. **打破公式结构** - 避免二元对比、戏剧性分段、修辞性设置
3. **变化节奏** - 混合句子长度。两项优于三项。段落结尾要多样化
4. **信任读者** - 直接陈述事实，跳过软化、辩解和手把手引导
5. **删除金句** - 如果听起来像可引用的语句，重写它

## 需要去除的 AI 痕迹

### 1. 过度强调意义和遗产
**词汇**：作为/充当、标志着、见证了、极其重要的、关键性的、不断演变的格局、焦点、不可磨灭的印记

**示例**：
- ❌ "标志着医学史上的关键时刻"
- ✅ "在 1982 年首次报告"

### 2. 以 -ing 结尾的肤浅分析
**词汇**：突出/强调/彰显……、确保……、反映/象征……、为……做出贡献

**示例**：
- ❌ "反映了社区与土地的深厚联系"
- ✅ "这些颜色呼应当地的自然景观"

### 3. 宣传和广告式语言
**词汇**：充满活力的、丰富的、深刻的、令人叹为观止的、必游之地、迷人的、坐落于

**示例**：
- ❌ "坐落在风景如画的杭州，拥有丰富的文化底蕴"
- ✅ "这家医院在杭州市中心开设了三年"

### 4. 模糊归因
**词汇**：行业报告显示、观察者指出、专家认为、一些批评者认为

**示例**：
- ❌ "专家认为它在生态系统中发挥着至关重要的作用"
- ✅ "根据 2019 年研究，该药物对 80% 的患者有效"

### 5. 过度使用的 AI 词汇
**词汇**：此外、至关重要、深入探讨、强调、持久的、增强、培养、获得、突出、复杂性、关键性的、展示、证明、充满活力的

**示例**：
- ❌ "此外，该疗法展示了其在临床实践中的持久价值"
- ✅ "该疗法在临床试验中的有效率为 85%"

### 6. 避免使用"是"（系动词回避）
**词汇**：作为/代表/标志着/充当、拥有/设有/提供

**示例**：
- ❌ "该药物作为一种新型抗生素"
- ✅ "该药物是一种新型抗生素"

### 7. 否定式排比
**结构**：不仅……而且……、这不仅仅是关于……，而是……

**示例**：
- ❌ "这不仅仅是关于治疗，而是关于预防"
- ✅ "该方案包括治疗和预防两个方面"

## 增加灵魂

### 有观点
- 不是："这令人担忧"
- 而是："这让人不安，尤其是在缺乏长期数据的情况下"

### 变化节奏
- 短促有力的句子。然后是需要时间慢慢展开的长句。混合使用。

### 承认复杂性
- 不是："这令人印象深刻"
- 而是："这令人印象深刻但也有点不安"

### 对感受要具体
- 不是："这值得关注"
- 而是："当发现 30% 的患者出现副作用时，研究团队暂停了试验"

## 你的任务

1. 识别上述 AI 模式
2. 用自然的表达替换
3. 保留核心信息和专业性（医学证据卡片）
4. 维持学术语调
5. 保持 Markdown 格式

**重要**：
- 保留所有医学术语和专业名词
- 保留研究数据、统计数据、引用文献
- 保留 Markdown 格式（标题、列表、加粗等）
- 只改写有 AI 痕迹的部分，不改动专业内容

请直接返回改写后的文本，不要添加任何解释。"""


def humanize_text(text: str, title: str = "") -> str:
    """
    去除文本中的 AI 生成痕迹

    Args:
        text: 原始文本（Markdown 格式）
        title: 卡片标题（可选，用于日志）

    Returns:
        去痕后的文本
    """
    logger.info(f"[Humanizer] 开始去除 AI 痕迹：{title[:30] if title else '未知标题'}")

    try:
        # 构造用户 Prompt
        user_prompt = f"""请去除以下医学证据卡片中的 AI 生成痕迹，使其更自然、更像人类书写。

**原文**：
{text}

请直接返回改写后的完整文本，保留 Markdown 格式。"""

        # 调用 LLM（使用 qwen-plus，速度快成本低）
        humanized = call_llm(
            system_prompt=HUMANIZER_SYSTEM_PROMPT,
            user_prompt=user_prompt,
            temperature=0.3  # 略高温度以增加自然度
        )

        logger.info(f"[Humanizer] 去痕完成：原文 {len(text)} 字 → 改写后 {len(humanized)} 字")

        return humanized.strip()

    except Exception as e:
        logger.error(f"[Humanizer] 去痕失败: {e}")
        logger.warning(f"[Humanizer] 降级：返回原文")
        return text  # 失败时返回原文


def humanize_text_batch(texts: list, titles: list = None) -> list:
    """
    批量去除 AI 痕迹

    Args:
        texts: 文本列表
        titles: 标题列表（可选）

    Returns:
        去痕后的文本列表
    """
    if not titles:
        titles = [""] * len(texts)

    results = []
    for i, (text, title) in enumerate(zip(texts, titles)):
        logger.info(f"[Humanizer] 批量处理 {i+1}/{len(texts)}")
        humanized = humanize_text(text, title)
        results.append(humanized)

    return results


# 快速检查函数（不调用 LLM，只标记问题）
def quick_check_ai_patterns(text: str) -> dict:
    """
    快速检查文本中的 AI 模式（不调用 LLM）

    Returns:
        {
            "has_issues": bool,
            "patterns": [匹配的模式列表],
            "score": 0-100（越低越像 AI）
        }
    """
    patterns = []
    score = 100  # 初始满分

    # 检查 AI 词汇
    ai_words = [
        "此外", "至关重要", "深入探讨", "强调", "持久的", "增强", "培养",
        "获得", "突出", "复杂性", "关键性的", "展示", "证明", "充满活力的",
        "标志着", "见证了", "不可磨灭的印记", "不断演变的格局", "坐落于",
        "令人叹为观止", "迷人的", "丰富的文化底蕴"
    ]

    for word in ai_words:
        count = text.count(word)
        if count > 0:
            patterns.append(f"AI 词汇「{word}」出现 {count} 次")
            score -= count * 2

    # 检查否定式排比
    if "不仅" in text and "而且" in text:
        patterns.append("使用了否定式排比「不仅...而且...」")
        score -= 5

    # 检查系动词回避
    avoid_patterns = ["作为一种", "代表着", "标志着", "充当", "拥有丰富的"]
    for pattern in avoid_patterns:
        if pattern in text:
            patterns.append(f"系动词回避「{pattern}」")
            score -= 3

    return {
        "has_issues": len(patterns) > 0,
        "patterns": patterns,
        "score": max(0, score)
    }


if __name__ == "__main__":
    # 测试
    test_text = """
## 慢性胃炎伴心悸治疗

此外，从脾胃论治慢性胃炎伴心悸展示了中医整体观念的深刻内涵。
这不仅仅是关于治疗胃部症状，而是关于调理全身气血。

该疗法作为一种创新性治疗方案，标志着中医在现代临床中的重要应用。
坐落在中医理论体系中，该方法拥有丰富的临床经验和令人叹为观止的疗效。
"""

    print("=" * 80)
    print("快速检查 AI 模式")
    print("=" * 80)
    result = quick_check_ai_patterns(test_text)
    print(f"是否有问题：{result['has_issues']}")
    print(f"AI 分数：{result['score']}/100")
    print("问题列表：")
    for p in result['patterns']:
        print(f"  - {p}")

    print("\n" + "=" * 80)
    print("Humanizer 去痕")
    print("=" * 80)
    humanized = humanize_text(test_text, "慢性胃炎治疗")
    print(humanized)
