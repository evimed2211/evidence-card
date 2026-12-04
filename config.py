import os
from dotenv import load_dotenv
from datetime import timezone
from datetime import timedelta

load_dotenv()
TZ_CST = timezone(timedelta(hours=8))

# ================= 数据库配置 =================
DB_CONFIG = {
    "host"     : os.getenv("DB_HOST",  "127.0.0.1"),
    "port"     : int(os.getenv("DB_PORT", 3306)),
    "user"     : os.getenv("DB_USER"),
    "password" : os.getenv("DB_PASSWORD"),
    "database" : os.getenv("DB_DATABASE"),
    "charset"  : os.getenv("DB_CHARSET"),
}

# ================= 模型 API 配置 =================
LLM_API_KEY  = os.getenv("DEEPSEEK_API_KEY",  "")
LLM_BASE_URL = os.getenv("DEEPSEEK_BASE_URL", "")

# ================= 模型配置 =================
LLM_MODEL_DEFAULT = os.getenv("DEEPSEEK_MODEL_DEFAULT")
LLM_MODEL_MULTI_FLASH = (
    os.getenv("DEEPSEEK_MODEL_FLASH")
    or os.getenv("DEEPSEEK_MODEL_MULTI_FLASH")
    or LLM_MODEL_DEFAULT
)
LLM_CARD_QUESTION_MODEL = (
    os.getenv("LLM_CARD_QUESTION_MODEL")
    or LLM_MODEL_MULTI_FLASH
    or LLM_MODEL_DEFAULT
)
# 卡片 7 大核心模块与衍生问题是否启用深度思考（默认 0 关闭提速，可在 .env 设为 1 随时开启）
LLM_CARD_CORE_THINKING = os.getenv("LLM_CARD_CORE_THINKING", "0") == "1"
LLM_CARD_QUESTION_THINKING = os.getenv("LLM_CARD_QUESTION_THINKING", "0") == "1"
LLM_CARD_RESEARCH_PER_SOURCE = max(0, int(os.getenv("LLM_CARD_RESEARCH_PER_SOURCE", "12")))
# 候选证据跨语种语义重排开关（默认 1 开启，与卡片标题计算语义相似度）
LLM_CARD_EVIDENCE_RERANK = os.getenv("LLM_CARD_EVIDENCE_RERANK", "1") == "1"
# 重排后每类研究证据（paper / paperPdf / clinicalTrials）的中、英文各自保留上限（0 表示不限）
LLM_CARD_RESEARCH_ZH_PER_SOURCE = max(
    0, int(os.getenv("LLM_CARD_RESEARCH_ZH_PER_SOURCE", str(LLM_CARD_RESEARCH_PER_SOURCE)))
)
LLM_CARD_RESEARCH_EN_PER_SOURCE = max(
    0, int(os.getenv("LLM_CARD_RESEARCH_EN_PER_SOURCE", str(LLM_CARD_RESEARCH_PER_SOURCE)))
)

# ================= JAVA外部接口配置 =================
EMBEDDING_URL = os.getenv("EMBEDDING_URL", "")
CARD_API_URL = os.getenv("CARD_API_URL",  "")
EVID_DESC_URL = os.getenv("EVID_DESC_URL", "")
RECOMMEND_API_URL = os.getenv("RECOMMEND_API_URL", "")
MEDICINE_BASE_URL = os.getenv("MEDICINE_BASE_URL", "")
KNOWLEDGE_BASE_URL = os.getenv("KNOWLEDGE_BASE_URL", "").strip().rstrip("/")

# ================= MongoDB 异步配置 =================
# 直接读取完整的 MongoDB 连接字符串
MONGO_URI        = os.getenv("MONGO_URI")
MONGO_DATABASE   = os.getenv("MONGO_DATABASE")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION")

# MongoDB 素材相关数据存储（material）
MONGODB_MATERIAL_DATA_DATABASE = os.getenv("EVIDENCE_CARD_MONGODB_MATERIAL_DATA_DATABASE")
MONGODB_MATERIAL_LOGS_DATABASE = os.getenv("EVIDENCE_CARD_MONGODB_MATERIAL_LOGS_DATABASE")

# ================= Redis 配置 =================
REDIS_HOST = os.getenv("EVIDENCE_CARD_REDIS_HOST")
REDIS_POST = int(os.getenv("EVIDENCE_CARD_REDIS_POST", 6379))
REDIS_MODE = os.getenv("EVIDENCE_CARD_REDIS_MODE")
REDIS_DB = os.getenv("EVIDENCE_CARD_REDIS_DB")
REDIS_TIMEOUT = os.getenv("EVIDENCE_CARD_REDIS_TIMEOUT")
REDIS_PASSWORD = os.getenv("EVIDENCE_CARD_REDIS_PASSWORD")
REDIS_PROTOCOL_VERSION = int(os.getenv("EVIDENCE_CARD_REDIS_PROTOCOL_VERSION", 2))

# ================= 微信 =================
WECHAT_APP_ID      = os.getenv("WECHAT_APP_ID")
WECHAT_APP_SECRET  = os.getenv("WECHAT_APP_SECRET")

# ======== Java 卡片接口 ==========
LOGIN_URL        = os.getenv("LOGIN_URL")
GENERATE_PIC_URL = os.getenv("GENERATE_PIC_URL")
UPLOAD_ZONE_URL  = os.getenv("UPLOAD_ZONE_URL")

# ======== 外部服务账号 ==========
USERNAME = os.getenv("USERNAME")
PASSWORD = os.getenv("PASSWORD")

# ======== Humanizer 配置（AI 去痕） ==========
ENABLE_HUMANIZER = False
HUMANIZER_MODEL  = os.getenv("HUMANIZER_MODEL", "qwen-plus")  # Humanizer 使用的模型


# ======== 卡片转换接口配置 ==========
CARD_CONVERSION_API_URL = os.getenv("CARD_CONVERSION_API_URL", "")  # 卡片转换接口
ASK_URL = os.getenv("ASK_URL", "").strip()  # 可选：多模型聚合分析接口地址（供 trace_api.py 使用）


# api启动配置
API_HOST = os.getenv("API_HOST")
API_PORT = os.getenv("API_PORT")

# 对外可访问的服务根地址，用于拼接返回给前端的静态资源 URL（封面图、小红书配图等）。
# 反向代理（AutoDL 自定义服务、Nginx 等）后面，request.base_url 拿到的是容器内部的
# scheme/host/port（如 http://0.0.0.0:6006），直接拼出来的链接在公网打不开。
# 例：PUBLIC_BASE_URL=https://api.example.com
# 留空则回退到 X-Forwarded-* 请求头，再回退到 request.base_url（本地直连场景够用）。
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "").strip().rstrip("/")

# 允许跨域访问的前端来源，多个用英文逗号分隔，例：
#   CORS_ALLOW_ORIGINS=https://app.example.com,http://localhost:5173
# 默认 "*" 放行全部（此时浏览器规范不允许携带 Cookie，代码会自动关掉 allow_credentials）。
# 不配置的话浏览器的 OPTIONS 预检请求会被打回 405，表现为前端跨域调不通、Postman 却正常。
CORS_ALLOW_ORIGINS = os.getenv("CORS_ALLOW_ORIGINS", "*")
M3_WORKERS = os.getenv("M3_WORKERS")
# M1 轮询 Worker 线程数（多线程并发领取并执行 M1->M2 前置阶段）
M1_WORKERS = int(os.getenv("M1_WORKERS", "2"))
TRACE_API_PORT = os.getenv("TRACE_API_PORT")
BACK_SCAN_BATCH_SIZE = os.getenv("BACK_SCAN_BATCH_SIZE")

# 默认专区需在部署数据库中创建。
DEFAULT_TOPIC_ID = int(os.getenv("DEFAULT_TOPIC_ID", "1"))
DEFAULT_TOPIC_NAME = os.getenv("DEFAULT_TOPIC_NAME", "默认专区").strip() or "默认专区"
DEFAULT_AUTHOR_NAME = os.getenv("DEFAULT_AUTHOR_NAME", "系统发布").strip() or "系统发布"

# 批次级标题豁免，默认禁用。
SKIP_TITLE_GENERATION_BATCH_IDS = set()

# 预设选题方向，使用前按业务需要配置，或通过接口提交临时方向。
TOPIC_DIRECTIONS = {}

# 文章优化批次与默认论述中心。
AUTO_ARTICLE_BATCH_IDS = set()
AUTO_ARTICLE_BATCH_PRIORITY = []
AUTO_ARTICLE_DEFAULT_FOCUS = os.getenv("AUTO_ARTICLE_DEFAULT_FOCUS", "医学科普")
AUTO_ARTICLE_DEFAULT_FOCUS_BY_BATCH = {}
AUTO_ARTICLE_MAX_ATTEMPTS = int(os.getenv("AUTO_ARTICLE_MAX_ATTEMPTS", "2"))
AUTO_ARTICLE_SCAN_SECONDS = int(os.getenv("AUTO_ARTICLE_SCAN_SECONDS", "300"))
AUTO_ARTICLE_IDLE_SECONDS = int(os.getenv("AUTO_ARTICLE_IDLE_SECONDS", "60"))
AUTO_ARTICLE_META_WAIT_MINUTES = int(os.getenv("AUTO_ARTICLE_META_WAIT_MINUTES", "15"))
AUTO_ARTICLE_CREATE_AFTER = os.getenv("AUTO_ARTICLE_CREATE_AFTER", "")

# 固定审核信息覆盖规则，默认禁用。
REVIEW_OVERRIDES = []
REVIEW_DELAY_MINUTES = (5, 10)
REVIEW_WORK_HOURS = [("09:00", "12:00"), ("13:30", "18:00")]

# 兜底出题：一次提交内最多补几轮（每轮按剩余差额出题，去重/质检淘汰后下一轮再补）
DIRECTION_FALLBACK_MAX_ROUNDS = int(os.getenv("DIRECTION_FALLBACK_MAX_ROUNDS", "2"))
# 兜底出题：单次提交补卡数量上限，防止 target_cards 配错导致无限烧模型
DIRECTION_FALLBACK_MAX_CARDS = int(os.getenv("DIRECTION_FALLBACK_MAX_CARDS", "30"))

# ======== 爬虫相关配置 ==========
# 博查API配置
BOCHA_API_URL = os.getenv("BOCHA_API_URL", "https://api.bocha.com/search")
BOCHA_API_KEY = os.getenv("BOCHA_API_KEY", "")

# ======== 素材相关配置 ==========
KNOWLEDGE_API_KEY = os.getenv("EVIDENCE_CARD_KNOWLEDGE_API_KEY")

# M3 单条素材的失败重试上限。
# 超过这个次数的素材不会再被 query_unprocessed_by_batch 取到（视为已放弃），
# 查询任务进度时也不能把它算进「还能继续挖」的余量，否则进度永远到不了 100%。
# 之前这个值写死在 MongoDBScanAgent.__init__ 里，接口侧要判断进度就得复制一份，
# 两边一旦不一致，进度就会算错，所以收口到 config。
M3_MAX_RETRIES = int(os.getenv("M3_MAX_RETRIES", "2"))

# M2 单个批次最多入库多少条文本块 —— 直接决定这一批最终能生成多少张卡片。
# 联调/测试时把它设成 1~3，一次跑几十秒就能走完全链路验证状态接口；
# 生产保持 50。放到 .env 里改，别去动 material/generate.py 里的字面量，
# 免得测试完忘了改回来带上线。
MATERIAL_MAX_DOCS = int(os.getenv("MATERIAL_MAX_DOCS", "50"))

# 每个关键词至少向文献接口要多少条（多关键词时用于兜底，避免某个词一条都取不到）。
# 实际取值不会超过 MATERIAL_MAX_DOCS，否则设成 1 时还是会白白拉 10 条回来再丢掉。
MATERIAL_MIN_PER_KEYWORD = int(os.getenv("MATERIAL_MIN_PER_KEYWORD", "10"))


# =========================================================
# 大模型调用：超时 / 重试 / 并发
# =========================================================
# 单次请求超时（秒）。开了 enable_search 的模块要先联网检索再生成，
# 比普通对话慢得多，120s 在高峰期不够用。
#
# ⚠ 不要设成 9999 这种「等于没有」的值。
# 这个超时唯一的作用就是掐断**挂死的连接** —— 上游既不返回数据也不断开
# TCP 时，只有它能把协程救回来。设大了的后果实测过：7 个模块里有 2 个连接
# 挂住，asyncio.gather 要等全部完成，整张卡片就卡在那里不动，
# 日志停在「5 个模块生成完成」再无下文。
# 真正嫌超时的话该查上游为什么慢，而不是把超时调到天上。
LLM_TIMEOUT_SECONDS = float(os.getenv("LLM_TIMEOUT_SECONDS", "180"))

# 我们自己的重试次数（含首次），失败会打日志并写 trace，不是静默重试。
# 注意 AsyncOpenAI 那边要显式设 max_retries=0：
# SDK 默认会在内部静默重试 2 次，跟这里叠起来就是 3×3=9 次、
# 最坏 9×180s 卡住一张卡片，而且日志里一行都看不到。
LLM_MAX_RETRIES = int(os.getenv("LLM_MAX_RETRIES", "3"))

# 两轮模型生成共用一个时间预算。
LLM_CARD_BUDGET_SECONDS = max(
    1.0, float(os.getenv("LLM_CARD_BUDGET_SECONDS", str(2 * LLM_TIMEOUT_SECONDS))),
)

# 重试基础退避（秒），按 base → base×2 → base×4 指数增长并加 0~1.5s 随机抖动。
# 日志里看到的「10.5s 后重试」就是第 2 次：5×2^1 + 抖动。
# 抖动是必须的：7 个模块同时超时会同时重试，不打散就是又一波并发洪峰。
# 嫌等得久可以调到 3（→ 3s / 6s / 12s），但别设 0 ——
# 上游正忙的时候立刻重试只会更容易再超时。
LLM_RETRY_BASE_DELAY = float(os.getenv("LLM_RETRY_BASE_DELAY", "5"))

# 单个事件循环内同时在飞的 LLM 请求数上限。**0 = 不限制**（默认）。
#
# 为什么默认改回不限制：
#   一张卡片的 7 个模块本来就是 asyncio.gather 一起发的，设成 3 会把它们
#   压成 3 个一批排队，而且信号量包住的是整次调用 —— 一个模块卡 180s，
#   后面 4 个就干等 180s。实测单模块耗时从几十秒涨到 251s，
#   而超时率并没有降下来：超时的根因是上游本身慢，不是我们发得太密。
#   限流该做的地方是「同时跑几张卡片」（M3_WORKERS），不是「一张卡片内部」。
#
# 什么时候才该设成非 0：上游明确按并发数计费或限流，
# 且日志里大量出现 RateLimitError（而不是 APITimeoutError）。
LLM_MAX_CONCURRENCY = int(os.getenv("LLM_MAX_CONCURRENCY", "0"))

# 发出取消请求后，等待 worker 真正停下来的宽限期（秒）。
#
# 为什么需要：/api/stop-task 只是**发信号**——把 cancel_requested 置位，
# worker 要跑到下一个 cancel_check 检查点才会退出，中间可能隔着一次
# 几分钟的大模型调用。这段时间里任务其实还在跑。
# 如果此时允许用同一个 task_id 重新提交，就会出现两个 worker 抢同一个任务、
# 状态互相覆盖。所以这段时间内 /api/search/submit 一律拒绝该任务。
#
# 兜底：超过这个时长还没等到 worker 收尾（多半是进程被 kill 了），
# 就放行并打警告，否则这个 task_id 会被永久锁死。
TASK_CANCEL_GRACE_SECONDS = int(os.getenv("TASK_CANCEL_GRACE_SECONDS", "180"))

# 卡片内容不达标（核心结论为空等）时怎么处理：
#   keep  —— 落库为 status=2 残缺卡，停止后续生成，不发布（默认，与现状一致）
#   retry —— 删卡重试，4 次都不达标才算最终失败
# 不管哪种，都会在判定出来的那一刻**立即停止**，不再跑第二批 LLM 和后续流程。
CARD_INCOMPLETE_ACTION = os.getenv("CARD_INCOMPLETE_ACTION", "keep").strip().lower()


# ================= 卡片标题去重（文本比对，不依赖向量库） =================
# 在 M3 generate_scheduler.generate_cards 中、标题确定后生成前执行；重复则跳过该素材
TITLE_DEDUP_ENABLED = os.getenv("TITLE_DEDUP_ENABLED", "true").strip().lower() in ("1", "true", "yes")
# 字符二元组 Dice 相似度阈值：1.0 = 只拦完全相同（忽略标点空格）；建议 0.85~0.9。
# 注意：只差一个关键字的标题（如「一线/二线」）约 0.83，阈值低于 0.83 会被误判为重复
TITLE_DEDUP_THRESHOLD = float(os.getenv("TITLE_DEDUP_THRESHOLD", "0.88"))
# true：只和系统批量生成的卡片比（batch_id 非空）；false：和全表 status=1 的卡片比
TITLE_DEDUP_ONLY_BATCH_CARDS = os.getenv("TITLE_DEDUP_ONLY_BATCH_CARDS", "true").strip().lower() in ("1", "true", "yes")
# 缓存增量刷新间隔（秒）
TITLE_DEDUP_REFRESH_SECONDS = float(os.getenv("TITLE_DEDUP_REFRESH_SECONDS", "60"))


# =========================================================
# 专区（topic）向量匹配配置
# =========================================================
# 【为什么要中心化】
# 中文短标题的 embedding 存在很强的「公共分量」：所有医学标题都指向同一个方向。
# 实测 18 个专区两两余弦均值 0.5368、标准差仅 0.0731 —— 毫不相干的专区之间
# 也有 0.5+ 的相似度，真正的语义差异被公共分量淹没，表现为 Top1/Top2 分差
# 中位数只有 0.0288（69% 的卡片分差 <0.05），排名基本由噪声决定。
# 把专区向量的均值减掉再归一化（mean centering），实测两两余弦均值降到
# -0.0582、标准差放大 1.77x，真实卡片的 Top1/Top2 分差放大 1.83x。
# 这是纯后处理：不换模型、不重算 embedding、磁盘缓存格式不变。
TOPIC_MATCH_CENTERING = os.getenv("TOPIC_MATCH_CENTERING", "1").strip() not in ("0", "false", "False", "")

# 【注意分数尺度完全不同，两套阈值不能混用】
#   中心化前：分数集中在 0.45~0.75，阈值 0.55~0.60
#   中心化后：分数集中在 0.05~0.45，阈值 0.28~0.32
TOPIC_MATCH_THRESHOLD = float(os.getenv("TOPIC_MATCH_THRESHOLD", "0.30" if TOPIC_MATCH_CENTERING else "0.55"))

# 【第二道门限：Top1 与 Top2 的分差】
# 只卡绝对分挡不住「0.6233 vs 0.6233」这种纯靠噪声排出来的第一名。
# 要求 Top1 必须比 Top2 领先一定幅度，否则说明模型自己也分不清，直接落兜底。
# 设 0 即关闭该门限。
TOPIC_MATCH_MIN_MARGIN = float(os.getenv("TOPIC_MATCH_MIN_MARGIN", "0.05" if TOPIC_MATCH_CENTERING else "0.0"))

# 【第三道门限：医学实体命中】
# 前两道都是分数上的相对判断，挡不住「一个共同实体都没有、余弦却 0.62」的硬误判：
#   「恢复期血浆治疗新冠疗效评估」 -> 「维持性血液透析患者的抗菌药物剂量调整」(0.6233)
# 要求：专区标题里的核心医学实体（疾病/药物/术式/检查），卡片标题+正文至少命中 N 个。
# 实体词表使用本地 JSON 文件，可通过 TOPIC_ENTITY_FILE 指定路径；
# 文件不存在时该门限自动跳过，不影响服务。设 0 关闭。
TOPIC_MATCH_MIN_ENTITY_HITS = int(os.getenv("TOPIC_MATCH_MIN_ENTITY_HITS", "1"))

# 实体判定只在向量 Top-K 候选里做，保证专区涨到 1w 个也只检查 K 次，
# 不会把匹配复杂度拉成 O(专区数)。
TOPIC_MATCH_RERANK_TOPK = int(os.getenv("TOPIC_MATCH_RERANK_TOPK", "10"))

# 【实体门限的关键开关：必须在标题里命中】
# 只看「标题+正文」会太松：
#   「减重干预如何改善多囊卵巢综合征症状与激素」这张卡，正文必然提到
#   「胰岛素抵抗 / 糖尿病风险」，于是「2型糖尿病」被命中，卡片被判给了
#   「肠道菌群失调与2型糖尿病的靶向干预」—— 可这张卡讲的根本不是糖尿病。
# 正文里顺带提一句 ≠ 这张卡的主题是它。打开本开关后：
#   · 标题里命中 = 强信号，允许落专区
#   · 只有正文命中 = 弱信号，落兜底
# 同时排序也改为「标题命中数优先，其次才比向量分」。
# 覆盖率会明显下降，但留下的准确率高得多；想提覆盖优先考虑加专区，而不是关掉它。
TOPIC_MATCH_REQUIRE_TITLE_ENTITY = os.getenv(
    "TOPIC_MATCH_REQUIRE_TITLE_ENTITY", "1").strip() not in ("0", "false", "False", "")

TOPIC_ENTITY_FILE = os.getenv("TOPIC_ENTITY_FILE", "topic_entities.json")

# 专区列表进程内缓存有效期（秒）：到期后仅重查 id+title 增量对比，标题未变不触发 embedding。
TOPIC_CACHE_TTL = max(10, int(os.getenv("TOPIC_CACHE_TTL", "180")))


# =========================================================
# 客户/任务级静态业务配置与可选扩展点
# =========================================================
DEFAULT_CLIENT_CONFIG = {
    "client_product": "",
    "competitor_product": "",
    "mode": "compliance",
}

CLIENT_REGISTRY = {}

# 是否允许主站 Redis token 鉴权（开源默认关闭，仅校验本地 API Key）
AUTH_ALLOW_REDIS_TOKEN = os.getenv("AUTH_ALLOW_REDIS_TOKEN", "false").strip().lower() in (
    "1", "true", "yes", "on",
)

# 自定义任务路由目录（留空则使用内置 ecac/task_routing/ 空路由表）
ECAC_TASK_ROUTING_DIR = os.getenv("ECAC_TASK_ROUTING_DIR", "").strip()

# 可选扩展点：由本地私有配置（config_local.py）覆盖，开源默认关闭
KEYWORD_FIXED_TASK_IDS = {}
CUSTOM_TOPIC_INSTRUCTIONS_FN = None
CUSTOM_TOPIC_DOMAIN_KNOWLEDGE_FN = None
CUSTOM_COMMERCIAL_RULE_FN = None


def _load_local_overrides() -> None:
    """可选加载本地私有业务覆盖（config_local.py 或 EVIDENCE_CARD_LOCAL_CONFIG 指定路径）。"""
    import importlib.util
    from pathlib import Path

    custom_path = os.getenv("EVIDENCE_CARD_LOCAL_CONFIG", "").strip()
    if custom_path:
        candidate = Path(custom_path)
        if not candidate.is_absolute():
            candidate = Path(__file__).resolve().parent / candidate
    else:
        candidate = Path(__file__).resolve().parent / "config_local.py"

    if not candidate.is_file():
        return

    spec = importlib.util.spec_from_file_location("config_local", str(candidate))
    if spec is None or spec.loader is None:
        return
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for name in dir(module):
        if name.isupper() and not name.startswith("_"):
            globals()[name] = getattr(module, name)


_load_local_overrides()
