# Evidence Card API 接口文档

## 1. 基本信息

| 项目 | 内容 |
| --- | --- |
| 本地基础地址 | `http://127.0.0.1:8000`，对应 `.env.example` 的默认监听地址 |
| 请求体格式 | POST 接口使用 JSON，请求头设置 `Content-Type: application/json` |
| 响应格式 | JSON |
| 文档整理日期 | 2026-11-10 |
| 实现依据 | 本地 `run_api.py`，以及其调用的鉴权、方向配置和日志模块 |

本文覆盖提交任务、重新生成、任务列表、关闭任务、执行轨迹、卡片列表、卡片详情七个接口。内容由源码静态核对整理，示例 ID、时间和返回内容为说明性数据，部署版本与实际响应需在联调时核对。部署在其他地址时，替换本文请求命令中的基础地址。安装与配置见 [README](README.md)。

### 1.1 接口总览

| 方法 | 路径 | 功能 | 路由级鉴权 |
| --- | --- | --- | --- |
| POST | `/api/search/submit` | 提交卡片任务 | 必需 |
| POST | `/api/process-batch` | 重新生成指定证据关联的卡片，或继续已有批次 | 由可选全局鉴权控制 |
| GET | `/api/running-tasks` | 查询当前用户的任务列表 | 必需 |
| POST | `/api/stop-task` | 发送取消任务请求 | 必需 |
| GET | `/api/trace-task/{task_id}` | 查询任务执行轨迹 | 由可选全局鉴权控制 |
| GET | `/api/list-task/{task_id}` | 查询批次内可展示的卡片 | 由可选全局鉴权控制 |
| GET | `/api/card-task/{card_id}` | 查询卡片正文、知识卡及多平台文章 | 由可选全局鉴权控制 |

路径参数必须填写，实际请求如 `/api/trace-task/task_demo_001`、`/api/card-task/10001`。

### 1.2 身份认证

提交任务、当前用户任务列表和取消任务要求有效的本地 API Key。管理员在部署目录中创建 Key，将 `YOUR_USER_ID` 替换为本地业务用户标识。

```bash
python -m geo_plugin.api_keys create \
  --user-id YOUR_USER_ID \
  --label api-client \
  --out "$HOME/evidence-card-local.key"
```

| 请求头 | 值 | 说明 |
| --- | --- | --- |
| `Authorization` | `Bearer <GEO_API_KEY>` | Key 由当前部署自行生成，任务归属和任务列表按绑定的用户 ID 处理 |

当配置 `GEO_API_AUTH_ENABLED=true` 时，全局中间件也为其他 `/api/*` 接口启用同一套 API Key 鉴权。`/mcp` 使用本地 API Key。本文请求示例中的 `<GEO_API_KEY>` 需替换为实际 Key。

路由级鉴权失败通常返回 HTTP 401。

```json
{
  "detail": "API Key 无效或缺失"
}
```

全局鉴权中间件拒绝请求时的格式如下。

```json
{
  "code": 401,
  "status": "error",
  "message": "接口已开启认证：请带 Authorization: Bearer <本地 API Key>"
}
```

### 1.3 ID 使用规则

| 标识 | 含义 | 使用位置 |
| --- | --- | --- |
| 普通任务的 `task_id` | 任务执行 ID，同时通常也是卡片批次 ID | 任务列表、关闭任务、执行轨迹、卡片列表 |
| 方向任务响应中的 `task_id` | 内部执行 ID，形如 `batch_demo__direction_code` | 关闭任务、执行轨迹、继续已有执行任务 |
| 方向任务响应中的 `card_batch_id` | 对外卡片批次 ID，如 `batch_demo` | `/api/list-task/{task_id}` |
| 卡片列表中的 `id` | `evidence_card.id`，卡片 ID | `/api/card-task/{card_id}` |
| 重新生成请求中的 `card_id` | `evidence_info.id`，证据 ID | `/api/process-batch` 请求体 |
| 重新生成响应中的 `info_id` | 输入的证据 ID | 对应 `evidence_info.id` |
| 重新生成响应中的 `card_id` | 反查得到的卡片 ID | 对应 `evidence_card.id`，可查询卡片详情 |

重新生成请求和卡片详情路径虽然都叫 `card_id`，其 ID 类型不同。卡片列表响应没有提供 `evidence_info.id`，调用方需要从已有证据业务数据获取该 ID。

### 1.4 HTTP 状态与业务状态

客户端需要同时检查 HTTP 状态码、JSON 中的 `code` 和存在时的 `status`。各接口返回字段保留当前实现差异。

- `/api/search/submit` 的关键词、方向等业务校验失败，可能返回 HTTP 200、业务 `code=400` 或 `409`。
- `/api/process-batch` 使用结果中的 `code` 设置 HTTP 状态码，例如 HTTP 400、404、500。
- `/api/trace-task/{task_id}` 和 `/api/card-task/{card_id}` 的记录不存在，返回 HTTP 200、业务 `code=404`。
- `/api/list-task/{task_id}` 的数据库查询等异常，返回 HTTP 200、业务 `code=500`。
- FastAPI 请求参数校验失败返回 HTTP 422，响应为 `code`、`status`、`message`、`detail`。
- 身份认证失败通常返回 HTTP 401，响应格式见认证说明。

## 2. 提交卡片任务

### 2.1 请求定义

**POST** `/api/search/submit`

创建或恢复卡片生成任务。系统后台执行采集、线索挖掘、卡片生成及后续处理。接口返回代表提交结果。

### 2.2 请求参数

| 字段 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `keyword` | string / null | 条件必填 | null | 普通任务必填，归一化后长度为 2～100 个字符。传方向时可省略，默认使用方向名 |
| `task_id` | string / null | 条件必填 | null | 普通任务可省略，由系统查找可复用任务或生成 ID。方向任务必填，作为卡片批次 ID，不能含 `__` |
| `topic_id` | integer / null | 否 | null | 指定证据专区 ID。新建任务省略时走自动匹配，恢复已有任务时省略则保留原值 |
| `direction` | string / null | 否 | null | 已配置方向名称或别名，包括已保存的临时方向 |
| `target_cards` | integer / null | 否 | null | 方向任务的目标卡数，最小为 0。省略则使用方向配置，0 表示关闭兜底补卡，目标数量受实际生成结果影响 |
| `max_cards` | integer / null | 否 | null | 本次提交成功出卡数量上限，严格正整数，最小为 1。省略或 null 表示本次提交不限数量 |
| `direction_config` | object / null | 否 | null | 临时方向配置，与 `direction` 互斥。支持 `{"name":"方向名","config":{...}}` 或 `{"方向名":{...}}` |
| `replace_direction` | boolean / null | 否 | false | 是否替换同名且内容不同的临时方向。正在被任务使用的方向无法替换 |
| `evidence_focus` | string / null | 否 | null | 可选循证落点，注入本批次卡片生成 Prompt，为空则不注入 |
| `search_terms` | array[string] / null | 否 | null | 可选多检索词列表（仅非方向任务生效，最多 15 个、单条最长 60 字），M1 与 M2 均按此多词检索并合并去重 |

关键词会清理不可打印字符、转换全角空格、合并连续空白并去除首尾空白。新建任务省略 `topic_id` 时先自动匹配，匹配失败后使用 `DEFAULT_TOPIC_ID`、`DEFAULT_TOPIC_NAME` 配置的默认专区。

### 2.3 普通任务请求示例

```bash
curl --request POST \
  'http://127.0.0.1:8000/api/search/submit' \
  --header 'Content-Type: application/json' \
  --header 'Authorization: Bearer <GEO_API_KEY>' \
  --data '{"keyword":"幽门螺杆菌","task_id":"task_demo_001","max_cards":3}'
```

### 2.4 创建成功响应

```json
{
  "code": 200,
  "status": "success",
  "message": "任务创建成功",
  "data": {
    "task_id": "task_demo_001",
    "keyword": "幽门螺杆菌",
    "status": "pending",
    "max_cards": 3,
    "created_time": 1794268800000
  }
}
```

`max_cards` 为本次采用的出卡上限，省略时返回 null。`created_time` 为毫秒时间戳。恢复已有任务时，这个响应字段取本次提交时间，数据库内原始创建时间可能继续保留。

### 2.5 提交结果分支

| 顶层 `status` | 业务 `code` | 含义 | 主要附加字段 |
| --- | --- | --- | --- |
| `success` | 200 | 已新建或恢复任务 | `data.task_id`、`keyword`、`status`、`created_time` |
| `duplicate` | 200 | 已有任务正在执行，本次提交被拦截 | `data.task_id`、`keyword`、`status`，部分分支含 `is_self` |
| `reused` | 200 | 未指定 ID，复用了仍有剩余素材的历史任务 | `data.reused=true`、`remain_material`、`task_id` |
| `cancelling` | 200 | 取消请求已发出，worker 仍在收尾 | `data.task_id`、`status`、`hint` |
| `error` | 400 | 关键词、方向或批次参数不合法 | `message`，临时方向校验错误还包含 `data.errors`、`data.warnings` |
| `error` | 409 | 临时方向保存冲突 | `message` |

普通关键词任务按全局正在执行的同关键词任务查重，可能命中其他用户的任务。方向任务按内部执行 ID 防止重复执行。

省略 `task_id` 时优先复用同关键词的可用历史任务，否则生成新的任务 ID。需要独立批次时请显式提供唯一 ID。

`max_cards` 接受 JSON 正整数或 null。0、负数、小数、布尔值及数字字符串均会触发 HTTP 422。新建、恢复或复用提交时按本次值重置出卡预算，省略时重置为不限数量。方向兜底目标按 `min(target_cards, max_cards)` 限制，目标卡数受生成、去重和质检结果影响。`duplicate` 与 `cancelling` 分支保留各自的返回结构。

### 2.6 方向任务

开源默认配置的 `TOPIC_DIRECTIONS` 为空。先在配置中添加方向，或按下一节使用 `direction_config` 保存临时方向，再使用该方向名称。请求体示例如下。

```json
{
  "task_id": "batch_demo",
  "direction": "<已配置方向名称>",
  "target_cards": 5,
  "max_cards": 5
}
```

成功响应的 `data` 额外包含以下字段。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `task_id` | string | 内部执行 ID，形如 `batch_demo__direction_code` |
| `card_batch_id` | string | 对外卡片批次 ID，即请求的 `task_id` |
| `direction` | string | 解析后的方向名称 |
| `target_cards` | integer | 实际采用的目标卡数 |
| `search_terms` | array[string] | 方向检索词 |
| `hint` | string | 执行 ID 和卡片批次 ID 的使用提示 |

### 2.7 临时方向配置

```json
{
  "task_id": "batch_demo",
  "direction_config": {
    "name": "胃健康科普示例",
    "config": {
      "code": "stomach_demo",
      "definition": "围绕胃健康相关的循证科普选题。",
      "evidence_focus": "只能围绕可靠医学证据展开，不得作个体诊断或疗效保证。",
      "core_feature": "每张卡聚焦一个具体问题。",
      "anchors": ["感染风险", "检测方法", "治疗随访"],
      "search_terms": ["幽门螺杆菌 指南", "幽门螺杆菌 检测", "幽门螺杆菌 随访"],
      "freshness": "oneYear",
      "target_cards": 5,
      "article_focus": "胃健康科普"
    }
  },
  "replace_direction": false
}
```

| 配置字段 | 规则 |
| --- | --- |
| `name` | 必填，最多 30 字，不能含 `__`、控制字符，不能与预设方向名称或别名冲突 |
| `code` | 可省略，由方向名生成。显式指定时为 2～40 位字母、数字、下划线，不能含 `__`，不能与预设方向 code 冲突 |
| `definition` | 必填，最多 600 字 |
| `evidence_focus` | 必填，最多 600 字 |
| `core_feature` | 可选，最多 300 字 |
| `anchors` | 3～15 个，每个最多 100 字 |
| `search_terms` | 1～15 个，每个最多 40 字 |
| `aliases` | 可选，最多 10 个，每个最多 30 字 |
| `freshness` | 默认 `oneYear`，支持 `oneDay`、`oneWeek`、`oneMonth`、`oneYear`、`noLimit` |
| `target_cards` | 默认 10，非负整数，上限由服务端 `DIRECTION_FALLBACK_MAX_CARDS` 决定 |
| `article_focus` | 可选，最多 12 字的名词短语，不能含标点或空白。省略时尝试使用符合规则的方向名 |

本 HTTP 接口在校验成功后直接保存临时方向，请求体中没有 `confirm_token` 参数。

## 3. 重新生成卡片／继续已有批次

### 3.1 请求定义

**POST** `/api/process-batch`

支持两种调用模式。

- 传入有效且非 0 的 `card_id`，按证据 ID 反查卡片，跳过采集和素材挖掘，在后台基于原标题重新生成。
- 省略 `card_id`、传入 null、空字符串或 0，按 `task_id` 重新提交已有任务，由原流水线执行。

### 3.2 请求参数

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `card_id` | integer / string / null | 重新生成时必填 | 输入值为 `evidence_info.id`，可传数字或数字字符串 |
| `task_id` | string / null | 继续批次时必填 | 已有任务执行 ID。重新生成时可省略，系统生成追踪 ID |
| `task_name` | string / null | 否 | 批次任务名称。重新生成优先使用卡片原标题，仅在原标题为空时使用该值 |
| `evidence_focus` | string / null | 否 | 本次生成的循证落点，空值不注入该段规则 |

### 3.3 重新生成请求示例

```bash
curl --request POST \
  'http://127.0.0.1:8000/api/process-batch' \
  --header 'Content-Type: application/json' \
  --header 'Authorization: Bearer <GEO_API_KEY>' \
  --data '{"card_id":155411,"evidence_focus":"仅围绕指南中的检测与随访建议展开。"}'
```

### 3.4 重新生成受理响应

```json
{
  "code": 200,
  "status": "accepted",
  "task_id": "regen_10001_20261110100000",
  "internal_task_id": "regen_10001_20261110100000",
  "info_id": "155411",
  "card_id": "10001",
  "card_title": "幽门螺杆菌检测后如何安排随访",
  "topic_id": 100,
  "info_status": 3,
  "restore_status": 2,
  "message": "重新生成任务已启动（跳过队列与采集，直接基于原标题生成）"
}
```

| 响应字段 | 说明 |
| --- | --- |
| `status=accepted` | 后台任务已启动，生成结果需后续查询 |
| `task_id` | 本次重新生成的追踪键，供查询执行轨迹使用 |
| `internal_task_id` | 系统隔离生成上下文使用的内部批次号 |
| `info_id` | 输入证据 ID，以字符串返回 |
| `card_id` | 反查得到的实际卡片 ID，以字符串返回 |
| `card_title` | 本次使用的标题 |
| `topic_id` | 原卡片的专区 ID |
| `info_status` | 受理时同步将证据状态设为 3，表示重新生成中 |
| `restore_status` | 结束后恢复的证据状态。原状态缺失或为 3 时使用 2 |

重新生成完成或失败后都会尝试恢复证据状态。同一证据正在重新生成时，再次提交返回 `status=duplicate`，部分分支附带已有任务 ID、开始时间、证据 ID 和卡片 ID。

### 3.5 继续已有批次

```json
{
  "task_id": "task_demo_001",
  "task_name": "幽门螺杆菌",
  "evidence_focus": "仅围绕可靠医学证据展开。"
}
```

```json
{
  "code": 200,
  "status": "accepted",
  "task_id": "task_demo_001",
  "message": "全链路任务已加入队列"
}
```

已有任务文档会被设为 `pending`，等待流水线领取。方向任务应传内部执行 ID。是否能继续生成需结合任务列表中的 `can_continue` 和素材进度判断。

### 3.6 错误响应

| HTTP 状态 | 业务结果 | 原因 |
| --- | --- | --- |
| 200 | `status=duplicate` | 同一证据正在重新生成，或同一追踪任务已经排队／处理中 |
| 400 | `code=400` | 未提供有效 `card_id` 且未填写 `task_id`，或证据 ID 非法，或标题缺失 |
| 404 | `code=404` | 证据没有关联卡片、卡片不存在，或已有任务文档不存在 |
| 500 | `code=500` | 启动重新生成线程失败或服务端异常 |

## 4. 任务列表

### 4.1 请求定义

**GET** `/api/running-tasks`

根据当前用户身份查询任务，返回 `running_tasks` 和 `finished_tasks` 两组。

### 4.2 查询参数

| 字段 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `limit` | integer | 否 | 20 | 历史结束任务候选查询数量，归一化到 1～100；传 0 时按 20。执行中候选不受该限制 |

### 4.3 请求示例

```bash
curl --request GET \
  'http://127.0.0.1:8000/api/running-tasks?limit=20' \
  --header 'Authorization: Bearer <GEO_API_KEY>'
```

### 4.4 成功响应

```json
{
  "code": 200,
  "status": "success",
  "count": 1,
  "running_tasks": [
    {
      "task_id": "task_demo_001",
      "task_name": "幽门螺杆菌",
      "topic_id": null,
      "start_time": "2026-11-10 10:00:00",
      "updated_at": "2026-11-10 10:05:00",
      "status": "processing",
      "status_text": "执行中",
      "progress": {
        "total": 10,
        "done": 4,
        "processing": 1,
        "pending": 3,
        "abandoned": 2,
        "percent": 40.0
      },
      "card_count": 3,
      "can_continue": true,
      "hint": "还有 3 条素材没跑，调 /api/process-batch 传这个 task_id 就能接着生成；另有 2 条素材重试 2 次仍失败，已放弃"
    }
  ],
  "finished_tasks": [
    {
      "task_id": "task_demo_000",
      "task_name": "胃健康",
      "start_time": "2026-11-09 15:00:00",
      "status": "completed"
    }
  ],
  "counts": {
    "running": 1,
    "finished": 1
  },
  "truncated": false
}
```

### 4.5 字段说明

| 字段 | 说明 |
| --- | --- |
| `count` | 本次 `running_tasks` 条数，为兼容字段 |
| `counts.running` | 本次执行中任务条数 |
| `counts.finished` | 本次已结束任务条数 |
| `truncated` | 历史结束任务候选查询是否发生截断，不能作为完整分页游标使用 |
| `running_tasks[].task_id` | 任务执行 ID，方向任务通常带 `__code` 后缀 |
| `task_name` | 任务关键词或名称 |
| `topic_id` | 指定专区 ID，可能为 null |
| `start_time` | 创建时间，格式通常为 `YYYY-MM-DD HH:mm:ss`，历史字符串可能原样返回 |
| `updated_at` | 追踪记录最后更新时间，缺失时为空字符串 |
| `status` | 解析后的生命周期状态 |
| `status_text` | 中文状态，未知映射时原样返回状态值 |
| `card_count` | 当前实现按 `batch_id=task_id` 且卡片 `status IN (1,2)` 统计的数量 |
| `can_continue` | 当前有可重试的待处理素材时为 true，并不代表需要在任务执行中重复提交 |
| `hint` | 素材进度说明 |

`finished_tasks` 每项仅包含 `task_id`、`task_name`、`start_time`、`status`。

### 4.6 素材进度字段

| 字段 | 说明 |
| --- | --- |
| `total` | 素材总数 |
| `done` | 已处理成功的素材数 |
| `processing` | 正在处理的素材数 |
| `pending` | 尚可重试的待处理素材数 |
| `abandoned` | 已耗尽重试次数、放弃处理的素材数 |
| `percent` | `done / total × 100`，保留两位小数。total 为 0 时为 0 |

按当前统计逻辑，正常四态素材满足 `done + processing + pending + abandoned = total`。素材处理成功数和最终可展示卡片数存在差异，卡片仍可能因质检、去重或产物文件缺失而不展示。

### 4.7 当前实现的分组与统计细节

- 状态取值优先级为进程内存、追踪记录、采集任务记录。可能出现 `pending`、`running`、`processing`、`crawling`、`crawled`、`mining`、`completed`、`completed_empty`、`failed`、`cancelled`、`unknown`。
- 正常终态及素材耗尽的任务进入 `finished_tasks`。异常退出未回写状态时，已结束组中仍可能出现 `running` 或 `processing`，界面应结合所在分组判断。
- `limit` 应用于数据库历史候选查询。执行中候选重新归类后可能加入结束组，最终 `finished_tasks` 长度可能大于 `limit`，执行中列表也可能受到历史候选取数范围影响。
- 方向任务的卡片按对外 `card_batch_id` 保存，但这里的 `card_count` 使用内部执行 ID 直接计数，可能为 0。此时应使用对外批次 ID 查询卡片列表。

## 5. 关闭任务

### 5.1 请求定义

**POST** `/api/stop-task`

对指定执行任务发送取消请求。排队任务可立即取消，执行中任务在 worker 后续检查点退出。

### 5.2 请求参数

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `task_id` | string | 是 | 要取消的任务执行 ID。方向任务使用返回的内部执行 ID |

### 5.3 请求示例

```bash
curl --request POST \
  'http://127.0.0.1:8000/api/stop-task' \
  --header 'Content-Type: application/json' \
  --header 'Authorization: Bearer <GEO_API_KEY>' \
  --data '{"task_id":"task_demo_001"}'
```

### 5.4 成功响应

执行中任务的响应示例。

```json
{
  "code": 200,
  "stopping": true,
  "message": "任务 task_demo_001 取消请求已发出，worker 会在下一个检查点退出；在它真正停下来之前，用同一个 task_id 重新提交会被拒绝"
}
```

`stopping=false` 表示服务端判断任务此前未在执行，取消立即生效。成功响应没有顶层 `status` 和 `data`。

### 5.5 错误与边界

- 找不到任务时，返回 HTTP 404，响应包含 `code=404` 和 `message`。
- 服务端异常返回 HTTP 500，响应包含 `code=500`、`status=error`、`message`。
- 取消期间重新调用提交接口，可能返回 `status=cancelling`，应等待 worker 收尾。
- 源码对重新生成任务启动独立后台线程，该生成函数内未见取消标志检查。因此本接口的受理响应无法保证中断重新生成线程。
- 当前路由要求有效身份，但函数内未按 `user_id` 核验任务归属，实际可操作范围应结合部署层权限控制确认。

## 6. 任务执行轨迹

### 6.1 请求定义

**GET** `/api/trace-task/{task_id}`

### 6.2 路径参数

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `task_id` | string | 是 | 任务追踪 ID。方向任务用内部执行 ID，重新生成任务用受理响应的 `task_id` |

### 6.3 请求示例

```bash
curl --request GET \
  'http://127.0.0.1:8000/api/trace-task/task_demo_001' \
  --header 'Authorization: Bearer <GEO_API_KEY>'
```

### 6.4 成功响应

```json
{
  "code": 200,
  "message": "success",
  "data": {
    "task_id": "task_demo_001",
    "task_name": "幽门螺杆菌",
    "global_status": "running",
    "events": [
      {
        "system": "线索发现系统",
        "message": "init 创建任务成功，关键词：幽门螺杆菌",
        "time": "2026-11-10 10:00:00.123"
      },
      {
        "system": "卡片生成系统",
        "message": "卡片生成完成",
        "time": "2026-11-10 10:05:00.456"
      }
    ]
  }
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `data.task_id` | string | 追踪记录 ID |
| `data.task_name` | string | 名称，缺失时为空字符串 |
| `data.global_status` | string | 读取日志文档同名字段，缺失时默认 `running` |
| `data.events` | array | 完整事件列表，缺失时为空数组，无分页参数 |
| `events[].system` | string | 记录事件的系统或模块 |
| `events[].message` | string | 事件正文 |
| `events[].time` | string | 日志写入时间，通常为 `YYYY-MM-DD HH:mm:ss.SSS` |

当前日志写入器更新的是 `status` 字段，而本接口读取 `global_status`。若文档没有单独维护 `global_status`，即使任务已经结束，本接口仍可能返回默认 `running`。任务状态应结合任务列表判断。

找不到追踪记录时返回 HTTP 200，业务响应如下。

```json
{
  "code": 404,
  "message": "Task 'task_demo_001' not found",
  "data": null
}
```

内部异常同样返回 HTTP 200，业务 `code=500`、`data=null`。

## 7. 卡片列表

### 7.1 请求定义

**GET** `/api/list-task/{task_id}`

按卡片批次查询卡片，按创建时间倒序返回，无分页参数。

### 7.2 路径参数

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `task_id` | string | 是 | 卡片批次 ID，对应 `evidence_card.batch_id`。方向任务使用 `card_batch_id` |

### 7.3 请求示例

```bash
curl --request GET \
  'http://127.0.0.1:8000/api/list-task/task_demo_001' \
  --header 'Authorization: Bearer <GEO_API_KEY>'
```

### 7.4 成功响应

```json
{
  "code": 200,
  "msg": "success",
  "data": [
    {
      "id": 10001,
      "title": "幽门螺杆菌检测后如何安排随访",
      "score": 90,
      "create_time": "2026-11-10 10:05:00"
    }
  ]
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `code` | integer | 业务结果码 |
| `msg` | string | 结果说明，该接口使用 `msg` |
| `data` | array | 可展示的卡片列表 |
| `data[].id` | integer | 卡片 ID，对应 `evidence_card.id`，用于查询详情 |
| `data[].title` | string | 卡片标题 |
| `data[].score` | integer | 卡片评分 |
| `data[].create_time` | string | `YYYY-MM-DD HH:mm:ss`，数据库时间为空时返回空字符串 |

只展示同时满足下列条件的卡片。

- 批次 ID 匹配。
- 数据库 `status` 为 1 或 2。
- `score > 0`，且标题非空。
- 对应 Markdown 文件在服务端可找到，兼容当前按卡片分目录与历史平铺目录。

批次不存在、尚未出卡或产物文件缺失均可能返回 `data=[]`。数据库命中数量可能大于接口实际返回数量。

内部异常返回 HTTP 200，响应为 `{"code":500,"msg":"查询卡片列表异常: ...","data":[]}`。

## 8. 卡片详情

### 8.1 请求定义

**GET** `/api/card-task/{card_id}`

查询卡片正文、关联知识卡、五个平台的文章与封面，以及小红书文案、标签和图片。

### 8.2 路径参数

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `card_id` | integer | 是 | 实际卡片 ID，对应列表中的 `id` 或重新生成响应中的 `card_id` |

### 8.3 请求示例

```bash
curl --request GET \
  'http://127.0.0.1:8000/api/card-task/10001' \
  --header 'Authorization: Bearer <GEO_API_KEY>'
```

### 8.4 成功响应

```json
{
  "code": 200,
  "message": "success",
  "data": {
    "card_id": "10001",
    "markdown": "# 幽门螺杆菌检测后如何安排随访\n\n卡片正文……",
    "knowledge_markdown": "# 知识卡片\n\n知识内容……",
    "wechat": "# 微信公众号文章\n\n文章正文……",
    "wechat_cover": null,
    "baijiahao": "baijiahao 风格转换文案尚未生成...",
    "baijiahao_cover": null,
    "toutiao": "toutiao 风格转换文案尚未生成...",
    "toutiao_cover": null,
    "zhihu": "zhihu 风格转换文案尚未生成...",
    "zhihu_cover": null,
    "zsxq": "zsxq 风格转换文案尚未生成...",
    "zsxq_cover": null,
    "xiaohongshu": "小红书文案尚未生成...",
    "xiaohongshu_img": [],
    "xiaohongshu_tags": []
  }
}
```

### 8.5 字段说明

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `data.card_id` | string | 实际卡片 ID，响应统一转为字符串 |
| `data.markdown` | string | 卡片 Markdown 正文 |
| `data.knowledge_markdown` | string | 关联知识卡片 Markdown 正文 |
| `data.wechat` | string | 微信公众号文章 |
| `data.baijiahao` | string | 百家号文章 |
| `data.toutiao` | string | 头条文章 |
| `data.zhihu` | string | 知乎文章 |
| `data.zsxq` | string | 知识星球文章 |
| `data.<平台>_cover` | string / null | 五个文章平台各自的封面 URL，缺失时为 null |
| `data.xiaohongshu` | string | 小红书发布文案 |
| `data.xiaohongshu_img` | array[string] | 小红书分页图片 URL，按文件名排序 |
| `data.xiaohongshu_tags` | array[string] | 小红书标签，按空白、英文逗号或中文逗号分割 |

字段缺失产物时，当前实现返回下列提示。

- 卡片 Markdown 缺失但数据库有初稿时，返回“最终排版文件尚未生成或已丢失，以下为系统生成的初稿内容”及初稿正文。
- 卡片 Markdown 和初稿均缺失时，返回“该卡片内容正在生成中...”。
- 知识卡缺失时，返回“关联的知识卡片文件尚未生成...”。
- 平台文章缺失时，返回“平台代码 风格转换文案尚未生成...”。
- 小红书文案缺失时，返回“小红书文案尚未生成...”。

因此，`code=200` 代表查到卡片并完成内容组装，正文与各平台产物仍可能处于不同生成阶段。

图片 URL 由服务端配置的公开地址或当前请求地址组装，通过 `/api/card/asset?path=...` 读取。调用方应直接使用返回 URL。

### 8.6 错误响应

卡片不存在时返回 HTTP 200。

```json
{
  "code": 404,
  "message": "未找到卡片 ID 为 10001 的记录",
  "data": null
}
```

内部异常返回 HTTP 200，业务 `code=500`、`data=null`。路径 `card_id` 无法转换为整数时返回 HTTP 422。

## 9. 调用流程

### 9.1 普通任务

1. 调用 `/api/search/submit` 提交关键词，保存响应的 `data.task_id`。
2. 查询 `/api/running-tasks`，观察任务分组和素材进度。
3. 调用 `/api/trace-task/{task_id}` 查看详细执行事件。
4. 调用 `/api/list-task/{task_id}` 获取已可展示的卡片。
5. 使用列表中的 `id` 调用 `/api/card-task/{card_id}` 读取内容。
6. 需要取消时调用 `/api/stop-task`，根据 `stopping` 判断是否还在收尾。

### 9.2 方向任务

1. 提交时指定对外批次 `task_id`，并提供 `direction` 或 `direction_config`。
2. 保存响应中的内部 `data.task_id` 和对外 `data.card_batch_id`。
3. 执行轨迹、关闭任务使用内部执行 ID。
4. 卡片列表使用对外批次 ID，同一批次多个方向的卡片会汇总在该批次下。

### 9.3 重新生成

1. 获取目标证据的 `evidence_info.id`。
2. 将其放入 `/api/process-batch` 请求的 `card_id` 字段。
3. 保存响应中的追踪 `task_id`、证据 `info_id`、实际卡片 `card_id`。
4. 用追踪 ID 查询执行轨迹，用实际卡片 ID 获取更新后的卡片详情。
5. 重新生成走独立后台线程，当前用户任务列表的数据源是采集任务表，单独创建的重新生成任务可能不出现在该列表中。

## 10. 辅助接口

### 10.1 单任务状态

**GET** `/api/task-status/{task_id}`

路径参数 `task_id` 为执行 ID。路由自身通过可选全局中间件鉴权，函数内按 ID 查询。

```bash
curl --request GET \
  'http://127.0.0.1:8000/api/task-status/task_demo_001' \
  --header 'Authorization: Bearer <GEO_API_KEY>'
```

成功响应如下。

```json
{
  "code": 200,
  "msg": "success",
  "data": {
    "task_id": "task_demo_001",
    "task_name": "幽门螺杆菌",
    "status": "processing",
    "status_text": "执行中",
    "card_count": 3
  }
}
```

| 字段 | 说明 |
| --- | --- |
| `data.task_id` | 执行 ID |
| `data.task_name` | 内存记录、日志名称或任务关键词 |
| `data.status` | 优先读取内存状态，再读取追踪状态、采集任务状态 |
| `data.status_text` | 中文状态，缺少映射时返回状态原值 |
| `data.card_count` | 按该 ID 对应的卡片批次统计 `status IN (1,2)` 的数量，查询异常时为 -1 |

当前实现返回以上五个数据字段。任务列表提供素材进度、`can_continue` 和任务分组。方向任务出卡数量需结合对外 `card_batch_id` 查询卡片列表。

任务不存在时返回 HTTP 404，业务 `code=404`、`msg`、`data=null`。查询异常返回 HTTP 500，业务 `code=500`、`msg`、`data=null`。

### 10.2 静态文件

**GET** `/api/card/asset`

查询参数 `path` 为必填字符串，表示相对服务端 `outputs/` 的文件路径。响应为实际文件内容，并设置 `Cache-Control: public, max-age=3600`。

```bash
curl --get \
  'http://127.0.0.1:8000/api/card/asset' \
  --header 'Authorization: Bearer <GEO_API_KEY>' \
  --data-urlencode 'path=conversion/releases/demo__10001/zhihu/cover.png' \
  --output cover.png
```

参数应使用实际存在的文件路径。卡片详情接口返回的封面和图片 URL 已包含对应路径，调用方可直接使用。

路径含 `.`、`..` 等非法分段时返回 HTTP 400，文件不存在时返回 HTTP 404，缺少查询参数时返回 HTTP 422。默认全局鉴权配置豁免该路径，部署方可通过 `GEO_API_AUTH_EXEMPT_PATHS` 调整。

## 11. 联调核对项

| 项目 | 当前源码行为 |
| --- | --- |
| 鉴权部署 | 使用本地生成的 API Key，并确认全局鉴权与豁免路径配置 |
| 错误处理 | 同时处理 HTTP 状态和业务 `code`，兼容 `message`、`msg`、`detail` |
| 出卡上限 | `max_cards` 仅在提交任务请求中设置，严格正整数或 null；成功与复用响应中可读取对应值 |
| 异步受理 | `success`、`accepted` 表示提交或启动结果，后续产物需继续查询 |
| 方向 ID | 执行操作使用内部 ID，卡片列表使用对外批次 ID |
| 重新生成 ID | 请求 `card_id` 是证据 ID，响应 `card_id` 是实际卡片 ID |
| 轨迹状态 | `global_status` 存在默认值与写入字段差异，不能单独作为完成判据 |
| 任务列表数量 | `limit` 限制候选查询，最终分组数量可能与其不同 |
| 方向出卡统计 | `card_count` 可能因执行 ID 与批次 ID 不一致而为 0 |
| 取消语义 | 执行中任务异步退出，重新生成线程的中断行为需单独核对 |
| 用户归属 | 任务列表按当前用户过滤，关闭任务和部分读取接口在函数内未核验资源归属 |
