# -*- coding: utf-8 -*-
"""
geo_plugin —— 「GEO 内容生成」插件的服务端部分

  directions.py       临时选题方向：按 config.TOPIC_DIRECTIONS 的格式校验、生成确认码和配置片段
  direction_store.py  临时选题方向的存储（MongoDB custom_topic_directions），供各调度进程按名称解析
  api_keys.py         插件用的 API key（文件里只存哈希）与命令行
  auth.py             可选的接口认证中间件（GEO_API_AUTH_ENABLED，默认关闭）
  mcp_protocol.py     MCP（Model Context Protocol）JSON-RPC 处理
  tools.py            给模型用的 geo_* 工具
  backend.py          工具到 run_api.py 现有接口函数的适配
  router.py           install_geo_plugin(app, run_api 模块)：挂 /mcp 和认证中间件

线上环境不需要任何改动：不配置 GEO_API_AUTH_ENABLED 时，原有接口的行为与之前完全一致；
/mcp 是新接口，始终要求插件 API key。
"""

__version__ = "0.1.1"
