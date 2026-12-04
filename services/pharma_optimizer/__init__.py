# -*- coding: utf-8 -*-
"""
services/pharma_optimizer —— 医药 GEO 文章逐篇优化引擎

把 evidence_card 产出的 Markdown 证据卡片，按 skills/pharma_geo_optimizer 的
12 步方法论高保真优化为“有证据、合规、面向读者”的 Word 文章。

对外主入口：
    from services.pharma_optimizer import optimize_card_to_article
"""

from services.pharma_optimizer.orchestrator import (
    optimize_card_to_article,
    OptimizeResult,
)

__all__ = ["optimize_card_to_article", "OptimizeResult"]
