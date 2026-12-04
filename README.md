# Evidence Card

基于 FastAPI 和 LangGraph 的医学证据卡片生成后端。系统接收关键词或选题方向，完成资料采集、线索挖掘、证据卡片生成与质检，并支持将卡片转换为多平台内容。

## 功能

- 按关键词提交任务，支持任务复用、执行状态查询和取消。
- 按选题方向生成卡片，支持临时方向配置、目标卡数和单次成功出卡上限。
- 基于原标题重新生成指定证据关联的卡片。
- 查询卡片 Markdown、关联知识卡、平台文章和图片。
- 通过 MCP 工具提交任务、查看进度及读取产物。
- 可选生成微信公众号、百家号、头条、知乎、知识星球和小红书内容。

## 处理流程

```mermaid
flowchart LR
    A[关键词或选题方向] --> B[M1 资料采集]
    B --> C[M2 线索挖掘与素材构建]
    C --> D[M3 选题与卡片生成]
    D --> E[质检与结果保存]
    E --> F[卡片与知识卡]
    E --> G[M4 多平台内容转换]
```

`run_api.py` 统一启动 API 与后台 worker。`crawler_scheduler.py`、`generate_scheduler.py` 提供主流程调用的能力，M4 通过 `STYLE_CONVERSION_ENABLED` 启用。

## 环境与服务要求

| 项目 | 要求 |
| --- | --- |
| Python | 项目版本文件指定 3.11.15，依赖安装兼容性待部署环境验证 |
| Git | 克隆项目，并安装 `requirements.txt` 中的 Git 源依赖 |
| MySQL | 8.0+，使用 `utf8mb4_0900_ai_ci` 排序规则，提供建表和基础数据脚本 |
| MongoDB | 任务、素材、日志及转换队列存储 |
| Redis | 任务辅助状态和缓存 |
| 模型服务 | 兼容 OpenAI 的模型调用接口和访问凭证 |
| 检索服务 | 博查搜索、医学证据检索及知识库访问权限 |
| 向量服务 | 支持当前源码协议的文本向量接口 |
| 图像生成 | 启用多平台转换时配置 DashScope／Qwen 图像服务凭证 |

### 当前运行前提

- MySQL 表结构和基础数据由 `sql/schema.sql`、`sql/support.sql`、`sql/seed.sql` 提供。用户表参考完整业务字段整理，浏览统计表使用提供的实际结构。
- `services/database.py` 在导入时创建连接池，启动前需保证 MySQL 可连接，账号具有对应数据库权限。
- 知识库通过 `KNOWLEDGE_BASE_URL` 配置 API 根地址，访问凭证使用 `EVIDENCE_CARD_KNOWLEDGE_API_KEY`。接入接口需提供当前代码使用的请求与响应协议。
- `EMBEDDING_URL` 对应接口接收 GET 参数 `user_input`。`utils.py` 将响应按逗号分割为浮点向量，维度需符合代码定义。
- 部分模块固定调用 `qwen3.6-plus`、`deepseek-v4-pro` 等模型，模型服务需支持对应名称及请求参数。
- `requirements.txt` 包含 Gitee Git 源依赖，安装环境需要能访问该仓库。数据库软件版本与完整依赖组合仍需部署验证。

## 安装

```bash
git clone https://github.com/evimed2211/evidence-card.git
cd evidence-card

python3.11 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Windows 环境使用对应的虚拟环境激活命令。浏览器采集模块需要相应浏览器和运行依赖，具体取决于启用的爬虫。

## 配置

从模板创建本地配置，已有 `.env` 时此命令保留原文件。

```bash
cp -n .env.example .env
```

根据文件中的分组注释填写配置。

| 配置组 | 主要变量 | 说明 |
| --- | --- | --- |
| API | `API_HOST`、`API_PORT`、`PUBLIC_BASE_URL` | 模板使用 `127.0.0.1:8000`，反向代理部署时填写外部可访问根地址 |
| MySQL | `DB_HOST`、`DB_USER`、`DB_PASSWORD`、`DB_DATABASE` | 使用自行准备的数据库和账号 |
| MongoDB | `MONGO_URI`、`MONGO_DATABASE`、`MONGO_COLLECTION` | 模板扫描集合为 `material_test_data`，素材库和日志库分别配置 |
| Redis | `EVIDENCE_CARD_REDIS_*` | 当前端口变量拼写为 `EVIDENCE_CARD_REDIS_POST` |
| 模型 | `DEEPSEEK_API_KEY`、`DEEPSEEK_BASE_URL`、`DEEPSEEK_MODEL_DEFAULT`、`DEEPSEEK_MODEL_FLASH` | 填写服务地址、凭证和实际支持的模型名 |
| 检索 | `BOCHA_API_KEY`、`MEDICINE_BASE_URL`、`KNOWLEDGE_BASE_URL`、`EVIDENCE_CARD_KNOWLEDGE_API_KEY` | 按采集与证据查询需求接入 |
| 向量 | `EMBEDDING_URL` | 填写完整向量接口地址 |
| 并发 | `M1_WORKERS`、`M3_WORKERS`、`BACK_SCAN_BATCH_SIZE` | 根据资源和上游服务限额调整 |
| 转换 | `STYLE_CONVERSION_ENABLED`、`DASHSCOPE_API_KEY` | 模板默认关闭多平台转换 |
| 鉴权 | `GEO_API_AUTH_ENABLED`、`GEO_API_KEYS_FILE` | 控制全局 API 鉴权和插件 Key 存储位置 |

`config.py` 的预设方向、客户映射、批次特例和固定专家审核配置已置空。方向任务可通过 `direction_config` 创建临时方向，或按业务需要填写 `TOPIC_DIRECTIONS`。

客户配置统一读取 `config.py`，默认采用 `compliance` 模式。省略任务 ID 时按通用规则复用任务或生成新 ID。默认专区通过 `DEFAULT_TOPIC_ID`、`DEFAULT_TOPIC_NAME` 配置，用户名称缺失时使用 `DEFAULT_AUTHOR_NAME`。部署时需创建对应专区记录。

`ecac/task_routing/table.json` 默认使用空路由表，所有任务采用通用内容规则。自定义路由时需提供对应规则文件，并更新路由清单。

## 数据库初始化

使用 MySQL 8.0+，先创建数据库，再依次导入三个文件。

| 文件 | 内容 |
| --- | --- |
| [sql/schema.sql](sql/schema.sql) | 卡片、证据、专区、专家及两张关联表，按外键依赖顺序创建 |
| [sql/support.sql](sql/support.sql) | 本地用户表 `sys_user` 和证据统计表 `evidence_statistics` |
| [sql/seed.sql](sql/seed.sql) | 自增生成的本地用户和 ID 为 `1` 的默认专区 |

以下命令以本机默认端口、数据库名 `evidence_card` 为例，使用有建库建表权限的账号执行，密码在终端提示时输入。

```bash
mysql --host=127.0.0.1 --port=3306 --user=root --password \
  --execute="CREATE DATABASE IF NOT EXISTS evidence_card CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;"

mysql --host=127.0.0.1 --port=3306 --user=root --password \
  --default-character-set=utf8mb4 evidence_card < sql/schema.sql

mysql --host=127.0.0.1 --port=3306 --user=root --password \
  --default-character-set=utf8mb4 evidence_card < sql/support.sql

mysql --host=127.0.0.1 --port=3306 --user=root --password \
  --default-character-set=utf8mb4 evidence_card < sql/seed.sql
```

随后在 `.env` 填写应用数据库账号及 `DB_DATABASE=evidence_card`，并为该账号授予业务表的查询、插入、更新和删除权限。初始化完成后会显示 `local_user` 的实际用户 ID，创建本地 API Key 时使用该 ID。

默认配置使用 `DEFAULT_TOPIC_ID=1`、`DEFAULT_TOPIC_NAME=默认专区`。自定义默认专区时，同步调整初始化数据和 `.env`。新专区需设置为已发布且未删除，才能进入自动匹配候选。

建表脚本通过 `IF NOT EXISTS` 支持重复执行，现有表的字段迁移需单独处理。用户表统一使用 `utf8mb4`，登录名具有唯一约束，初始化脚本通过 `local_user` 登录名复用已有用户并取得其实际 ID。用户 ID 由 MySQL 自增生成，默认头像为空。专区初始化按主键去重。专家与专区关系按实际审核流程录入。

MongoDB 使用 `.env` 中的 URI、数据库和集合名称。业务写入会按代码创建相应集合，账号需具有读写及相关索引操作权限。Redis 用于任务辅助状态与缓存，配置可用实例后启动服务。

## 启动

完成数据库结构、基础数据、外部服务和 `.env` 配置后，在项目根目录执行。

```bash
python run_api.py
```

按模板配置，可访问以下地址。

- 交互式接口文档 `http://127.0.0.1:8000/docs`。
- OpenAPI 定义 `http://127.0.0.1:8000/openapi.json`。

主入口使用单进程协调后台 worker。通过反向代理访问时，设置 `PUBLIC_BASE_URL` 以生成正确的封面和图片地址。启动会按 `AUTO_RESUME_TASKS` 配置恢复被中断任务。

### 身份认证

提交任务、当前用户任务列表和取消任务使用本地 API Key 鉴权。管理员在项目目录中生成 Key，并将其绑定到本地业务用户 ID。

将下面的 `YOUR_USER_ID` 替换为部署数据库中的业务用户标识。

```bash
python -m geo_plugin.api_keys create \
  --user-id YOUR_USER_ID \
  --label local-development \
  --out "$HOME/evidence-card-local.key"
```

客户端在请求头中携带 `Authorization: Bearer <GEO_API_KEY>`。任务归属和当前用户任务列表使用该 Key 对应的用户 ID。Key 哈希保存在 `GEO_API_KEYS_FILE` 指定位置。

```bash
python -m geo_plugin.api_keys list
python -m geo_plugin.api_keys revoke --key-id YOUR_KEY_ID
```

`GEO_API_AUTH_ENABLED=true` 时，全局中间件也对其他 `/api/*` 接口执行本地 API Key 鉴权，豁免路径由 `GEO_API_AUTH_EXEMPT_PATHS` 配置。`/mcp` 使用同一套 API Key。资源归属校验范围见接口文档。

### 提交任务

先按前述步骤准备实际用户及 API Key。在终端设置服务地址和访问凭证，再提交任务。

```bash
export EVIDENCE_API_BASE_URL="http://127.0.0.1:8000"
export EVIDENCE_API_KEY="$(cat "$HOME/evidence-card-local.key")"

curl --request POST \
  "$EVIDENCE_API_BASE_URL/api/search/submit" \
  --header "Authorization: Bearer $EVIDENCE_API_KEY" \
  --header 'Content-Type: application/json' \
  --data '{"keyword":"幽门螺杆菌","task_id":"demo_task_001","max_cards":3}'
```

提交结果中的 `data.task_id` 用于执行状态、轨迹和取消操作。方向任务另有 `card_batch_id`，卡片列表按该批次查询。

## HTTP 接口

| 方法 | 路径 | 功能 |
| --- | --- | --- |
| POST | `/api/search/submit` | 提交关键词或方向任务 |
| POST | `/api/process-batch` | 重新生成卡片或继续已有批次 |
| GET | `/api/running-tasks` | 当前用户任务列表及进度 |
| POST | `/api/stop-task` | 发送取消请求 |
| GET | `/api/trace-task/{task_id}` | 任务执行轨迹 |
| GET | `/api/list-task/{task_id}` | 批次内可展示卡片列表 |
| GET | `/api/card-task/{card_id}` | 卡片、知识卡及多平台内容 |
| GET | `/api/task-status/{task_id}` | 单任务简要状态 |
| GET | `/api/card/asset` | 返回卡片关联的静态文件 |

参数、返回示例、状态码、ID 规则及当前实现细节见 [API 接口文档](API.md)。

## MCP

`geo_plugin/` 在主服务上提供 `POST /mcp`，支持方向配置、任务提交、进度查询和产物读取等 `geo_*` 工具。

- `GEO_MCP_ENABLED=true` 时挂载 MCP 入口。
- 调用 MCP 需要 `Authorization: Bearer <GEO_API_KEY>`。
- 工具清单与协议适配逻辑分别位于 `geo_plugin/tools.py`、`geo_plugin/mcp_protocol.py`。

## 多平台转换与产物

启用 `STYLE_CONVERSION_ENABLED=true` 后，后台转换队列生成五个平台的文章，以及小红书文案和分页图片。使用该功能需配置模型服务和图像生成凭证。

| 路径 | 内容 |
| --- | --- |
| `outputs/<标题__card_id>/` | 卡片 Markdown、知识卡和相关元数据 |
| `outputs/conversion/releases/` | 卡片详情接口读取的平台文章、封面和小红书产物 |
| `STYLE_CONVERSION_RESULT_ROOT` | 转换执行过程的工作目录，模板为 `convert_result` |
| `pipeline.log` | 主日志，按文件大小轮转 |
| `secrets/geo_api_keys.txt` | 默认插件 API Key 哈希记录 |

静态文件通过 `/api/card/asset?path=...` 提供。卡片详情中的文章和图片可能分阶段生成，字段中的生成中提示需在调用端处理。

## 项目结构

```text
evidence-card/
├── agents/                       卡片生成、选题与审核
├── workflow/                     LangGraph 工作流
├── services/                     数据库、鉴权、引用、去重及外部接口
│   └── pharma_optimizer/         文章优化与 Word 渲染模块
├── spiders/                      资料采集
├── mining/                       向量化、聚类与线索挖掘
├── material/                     素材构建与状态记录
├── ecac/                         多平台内容生成与任务队列
├── geo_plugin/                   MCP 接口与插件 Key 管理
├── skills/                       内容规则、模板与审计资源
├── sql/                          MySQL 建表、辅助表与基础数据
├── run_api.py                    主 API 与流水线入口
├── trace_api.py                  独立大屏指标与报告接口服务
├── crawler_scheduler.py          采集能力与独立采集调度入口
├── mining_scheduler.py           独立定时挖掘调度入口
├── generate_scheduler.py         素材扫描与卡片生成
├── style_conversion_scheduler.py 多平台转换调度
├── config.py                     公共配置
├── utils.py                      模型、向量与文本工具
├── loggers.py                    日志配置
├── requirements.txt              Python 依赖
├── .env.example                  环境变量模板
├── README.md                     项目说明
└── API.md                        HTTP 接口文档
```

## 部署前检查

- 准备与源码匹配的 MySQL 表结构、基础数据及 MongoDB、Redis 服务。
- 填写 `.env` 中的凭证、外部服务地址和模型名称。
- 配置实际用户、默认专区及知识库接口，核对其数据库记录和访问权限。
- 完成依赖安装与完整生成流程验证，确认 Markdown 和静态资源可读取。
- 核对发布文件中的凭证与业务信息，完成所用第三方代码和素材的授权检查。

## 许可证

本项目采用 [MIT License](LICENSE)，版权署名为 `evimed2211`。第三方依赖和素材按各自许可证授权。
