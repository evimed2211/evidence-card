# GEO 内容生成插件（服务端）

让 DeepSeek Harness（含 DSH Desktop）、Claude Code 等支持 MCP 的 harness 直接使用本项目的卡片生成流水线：
在对话里定选题方向和证据落点 → 提交批量出卡 → 查进度 → 读卡片和各平台文章。

```
harness（DSH / Claude Code / …）
   │  MCP 工具 geo_*（模型只看到工具，看不到 key）
   ▼
run_api.py  ── POST /mcp（本插件，进程内调用原有接口函数）
   │          /api/*（原有接口，不变）
   ▼
M1 采集 → M2 挖掘 → M3 出题与生成 → 质检 → 风格转换（全部是原有流程）
```

插件不复制任何业务逻辑：`geo_submit_task` 调的就是 `/api/search/submit` 背后的 `submit_search_task`，查重、复用、方向拆分、兜底补卡都和原来一样。

## 改了什么

| 文件 | 改动 |
|---|---|
| `geo_plugin/`（新增） | `/mcp` 接口、11 个工具、临时方向的校验与存储、插件 API key、可选的接口认证 |
| `run_api.py` | `SubmitTaskRequest` 增加 `direction_config`、`replace_direction` 两个可选字段；提交时处理临时方向；文件末尾挂上插件 |
| `services/topic_direction.py` | `resolve_topic_direction` 在预设方向里找不到时，再找临时方向；新增 `find_custom_direction` |
| `run_batch_optimize.py` | 找方向和论述中心时也认临时方向 |
| `services/auth.py` | 通过本地 API Key 解析业务用户 ID，供任务归属和任务列表使用 |

提交任务、当前用户任务列表、取消任务及 `/mcp` 使用本地 API Key 鉴权。设置 `GEO_API_AUTH_ENABLED=true` 后，其余 `/api/*` 接口也按豁免配置执行 API Key 鉴权。

## 临时选题方向

用户在对话里提出的方向，模型按 `config.TOPIC_DIRECTIONS` 的格式整理成一项，经 `geo_preview_direction` 校验、用户确认后提交。

- 校验规则见 `geo_plugin/directions.py`：定义、证据落点必填；锚点至少 3 个；检索词至少 1 个；`target_cards` 不超过 `DIRECTION_FALLBACK_MAX_CARDS`；`article_focus` 必须是 ≤12 字的名词短语；名称、别名、code 不能和预设方向冲突；code 不能含 `__`。
- 提交时必须带预览返回的 `confirm_token`（配置内容的指纹）：没有预览、或预览后又改了配置，都会被拒绝。
- 保存在 MongoDB `custom_topic_directions` 集合（库同 `MONGO_DATABASE`）。M1、M3、兜底补卡、Word 自动优化按方向名解析时，预设方向找不到就会找到它。
- 同名、内容不同的方向要带 `replace=true` 才会替换；正有任务在用它时不能替换。
- `geo_preview_direction` 还会返回 `python_snippet`：可以直接粘进 `config.py` 的 `TOPIC_DIRECTIONS`，把临时方向变成预设方向。

也可以不通过插件、直接调接口：

```sh
curl -s -X POST http://<服务>/api/search/submit -H "Authorization: Bearer <GEO_API_KEY>" -H 'content-type: application/json' -d '{
  "task_id": "batch_demo",
  "direction_config": {"name": "医学科普示例", "config": {
    "definition": "…", "evidence_focus": "只能围绕…；不得…", "core_feature": "…",
    "anchors": ["…", "…", "…"], "search_terms": ["…"], "freshness": "oneYear", "target_cards": 5, "article_focus": "医学科普"}}
}'
```

## 部署

代码跟 `run_api.py` 一起部署，没有新增依赖。

1. **发 key**（在服务所在目录执行；`--user-id` 使用本地部署的业务用户 ID，任务归属和「我的任务」都按它）：

   ```sh
   python -m geo_plugin.api_keys create --user-id YOUR_USER_ID --label "local-development" --out ~/geo-mac.key
   python -m geo_plugin.api_keys list
   python -m geo_plugin.api_keys revoke --key-id gk_xxxxxxxx     # 吊销，立即生效，不用重启
   ```

   key 文件默认在 `secrets/geo_api_keys.txt`（已加入 `.gitignore`），只存哈希；可以用 `GEO_API_KEYS_FILE` 改位置。

2. **重启 run_api.py**。日志里出现 `[GEO插件] 已挂 /mcp（11 个工具）` 就好了。

3. **冒烟检查**：

   ```sh
   KEY=$(cat ~/geo-mac.key); BASE=http://127.0.0.1:<API_PORT>
   curl -s -X POST $BASE/mcp -H "authorization: Bearer $KEY" -H 'content-type: application/json' \
     -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"curl","version":"1"}}}'
   curl -s -X POST $BASE/mcp -H "authorization: Bearer $KEY" -H 'content-type: application/json' \
     -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"geo_list_directions","arguments":{}}}'
   ```

4. 在支持 MCP 的客户端中配置当前服务的 `/mcp` 地址与 API Key。

## 配置项（环境变量，都可以不配）

| 变量 | 默认 | 说明 |
|---|---|---|
| `GEO_MCP_ENABLED` | `true` | 是否挂 `/mcp` |
| `GEO_API_KEYS_FILE` | `secrets/geo_api_keys.txt` | 插件 API key 文件 |
| `GEO_API_AUTH_ENABLED` | `false` | 为 `/api/*` 启用本地 API Key 全局鉴权，路由自身的鉴权始终生效 |
| `GEO_API_AUTH_EXEMPT_PATHS` | `/api/card/asset` | 认证豁免的路径，逗号分隔（卡片图片由浏览器直接加载，带不了请求头） |

## 工具

| 工具 | 作用 |
|---|---|
| `geo_list_directions` | 预设方向 + 已存的临时方向（全部字段），以及字段写法说明 |
| `geo_preview_direction` | 校验一个临时方向，返回确认摘要、`python_snippet`、`confirm_token` |
| `geo_submit_task` | 提交：预设方向 / 经确认的临时方向 / 不带方向的关键词任务 |
| `geo_task_status` / `geo_my_tasks` | 单个任务进度（方向任务看 `batch_card_count`）/ 我的任务 |
| `geo_wait_task` | 等任务进展：服务端每 5 秒查一次，有新卡片或任务结束就返回，单次最多 110 秒（代替模型自己 sleep） |
| `geo_list_cards` / `geo_get_card` | 批次卡片列表 / 卡片正文、知识卡、各平台文章 |
| `geo_regenerate_card` | 按证据 ID 原地重新生成，可换证据落点 |
| `geo_stop_task` | 停止任务 |
| `geo_trace_task` | 最近的执行日志 |

## 测试

```sh
python -m unittest discover -s geo_plugin/tests -t .
```

37 项：临时方向的每条校验规则、确认码、配置片段能被 Python 解析回同一个字典、存储与替换规则、`resolve_topic_direction` 先预设后临时、
插件 API key 与命令行、认证中间件（开关、预检、豁免、401 带跨域头）、`/mcp` 按 DSH 0.2 的 MCP SDK 2.x 握手顺序（探测 → 回退 initialize）、
11 个工具的正常与出错路径（`geo_wait_task` 用假时钟测有新卡、任务结束、等满超时三种返回）。测试不连数据库：Mongo 用假集合，`run_api` 换成签名相同的假模块。
