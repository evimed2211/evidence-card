# -*- coding: utf-8 -*-
"""
memory_agent.py —— 记忆 Agent（证据卡片生成 SOP 第五步：记忆沉淀）

职责：
  负向记忆（避坑指南）：读取规则树，按专区取出避坑规则，供质检「规则合规」检查使用。

数据存储：
  - issue_registry_tree.json：避坑规则库（负向记忆）
"""

import os
import json
from typing import Dict, List
from filelock import FileLock

ISSUE_REGISTRY_FILE = "issue_registry_tree.json"
MEMORY_LOCK_FILE = "issue_registry_tree.json.lock"


class MemoryAgent:
    # =========================================================
    # 负向记忆：规则树检索
    # =========================================================
    def retrieve_local_memories(self, zone_name: str) -> List[str]:
        """【渐进式检索】：拿取"通用"规则及"当前特定专区"的规则，限制返回数量防 Token 撑爆"""
        rule_tree = self._load_rule_tree()
        local_rules = []

        # 兼容旧的嵌套结构 ("memory_tree" -> "错误类型" -> "专区")
        if "memory_tree" in rule_tree:
            tree = rule_tree["memory_tree"]
            for error_type, zone_dict in tree.items():
                if "通用" in zone_dict:
                    local_rules.extend(zone_dict["通用"][-10:])
                if zone_name and zone_name in zone_dict:
                    local_rules.extend(zone_dict[zone_name][-10:])
        else:
            # 兼容扁平结构
            local_rules.extend(rule_tree.get("通用", [])[-10:])
            if zone_name and zone_name != "通用":
                local_rules.extend(rule_tree.get(zone_name, [])[-10:])

        unique_rules = list(set(local_rules))
        return unique_rules[-20:]

    # =========================================================
    # 内部辅助方法
    # =========================================================
    def _load_rule_tree(self) -> Dict:
        if not os.path.exists(ISSUE_REGISTRY_FILE):
            return {"fixed_issues": ["时效性问题", "标题与内容断裂"],
                    "memory_tree": {"质量打分低": {"通用": ["禁止使用营销化废话"]}, "标题与内容断裂": {"通用": []},
                                    "事实与临床逻辑错误": {"通用": []}}}
        with FileLock(MEMORY_LOCK_FILE, timeout=10):
            with open(ISSUE_REGISTRY_FILE, "r", encoding="utf-8") as f:
                return json.load(f)


