# -*- coding: utf-8 -*-
"""连接时发给模型的说明（MCP initialize 的 instructions）。工具字段定义见 tools.py。保持简短。"""

INSTRUCTIONS = """GEO 内容生成工具（geo_*）：按选题方向批量生成 GEO 内容卡片（知识卡 + 各平台文章）。

选题方向 = config.TOPIC_DIRECTIONS 的一项：定义、证据落点（evidence_focus，卡片生成的最高优先级规则）、
核心特征、微靶点锚点、检索词、时效、目标卡数、论述中心。

工作顺序：
1. geo_list_directions 看有哪些预设方向和已存的临时方向。用户说的方向能对上（名称或别名）就直接用。
2. 对不上、或用户要改落点：按 TOPIC_DIRECTIONS 的格式起草一个临时方向（字段说明见 geo_list_directions 的 field_guide），
   调 geo_preview_direction 校验。把返回的 summary 原样给用户看，有 errors 就改，有 warnings 提醒用户。
3. 用户明确说「可以/确认」后，geo_submit_task 带上 direction_config 和 confirm_token。不要替用户确认。
4. 提交后告诉用户批次号和执行单元 task_id。等结果用 geo_wait_task：服务端等到有新卡片或任务结束就返回，
   单次最多约 110 秒，返回 reason=timeout 就再调一次。不要用 sleep 或其他 shell 命令等待。
   随时看一眼进度用 geo_task_status；卡片列表用 geo_list_cards（按卡片批次），内容用 geo_get_card。

必须遵守：
- 证据落点写清边界（只能围绕…；不得延伸到…）。锚点至少 3 个、最好 7 个左右，彼此不重复。
- 用户要求只生成 N 张时，提交时同时设置 target_cards=N 和 max_cards=N；max_cards 为本次提交的出卡上限，优先于方向默认目标卡数。
- 卡片批次（card_batch_id）由用户定或经用户同意，不能含「__」。
- 生成会写入卡片库并消耗大模型额度：提交、停止、重新生成之前都要用户同意。
- 工具返回 isError 时把原因告诉用户，按提示改正，不要换个参数反复重试。"""
