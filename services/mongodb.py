"""
services/mongodb.py - MongoDB 数据库连接管理 (公共组件)
"""
import asyncio
import logging
import threading

from motor.motor_asyncio import AsyncIOMotorClient # 引入异步客户端
from pymongo import MongoClient

from config import MONGO_URI, MONGO_DATABASE
# TODO MONGODB_MATERIAL_DATA_DATABASE, MONGODB_MATERIAL_LOGS_DATABASE
#  暂时保留，在生产环境中或许需要重新散列设计
from config import MONGODB_MATERIAL_DATA_DATABASE
from config import MONGODB_MATERIAL_LOGS_DATABASE

logger = logging.getLogger(__name__)

# 声明全局变量
client = None
db = None
trace_collection = None
card_collection = None
evidence_conversion_collection = None  # 新增全局变量
evidence_conversion_index_collection = None  # 转换任务旁路索引表

try:
    # 建立连接
    client = MongoClient(MONGO_URI)

    db = client[MONGO_DATABASE]
    db_material_data = client[MONGODB_MATERIAL_DATA_DATABASE]
    db_material_log = client[MONGODB_MATERIAL_LOGS_DATABASE]

    # 集合 1: 任务追踪表
    trace_collection = db['evidence_log']

    # 集合 2: 证据卡片表
    # (注：这里你原本代码写的是 evidence_log，如果以后要改，改这里即可)
    card_collection = db['evidence_log']

    material_test_data_collection = db['material_test_data']

    craw_search_task_collection = db['craw_search_task']
    craw_articles_collection = db['craw_articles']
    medical_topics_collection = db['medical_topics']
    craw_channels_collection = db['craw_channels']
    craw_resource_collection = db['craw_resource']
    event_clusters_collection = db['event_clusters']

    # 新增: 转换记录表
    # 注意：该表 pending 文档的字段必须严格是 _id / title / task_id / status，
    # ecac 的 _claimPending 用 $setEquals 做白名单校验，多一个字段就认领不到。
    evidence_conversion_collection = db['evidence_conversion']

    # 转换任务旁路索引表：记录 card_id 与转换任务的对应关系，
    # 不参与 M4 扫描，可自由加字段
    evidence_conversion_index_collection = db['evidence_conversion_index']

    logger.info("✅ MongoDB 连接成功！")
except Exception as e:
    logger.error(f"❌ MongoDB 连接失败: {e}")


# ==========================================
# 异步连接逻辑（多 loop / 多线程安全）
#
# motor 的 AsyncIOMotorClient 内部 Future / 连接会绑定到「首次执行命令时所在的
# event loop」。本服务存在多个 loop 会触碰同一异步客户端：
#   - M2 worker 线程各自的常驻 loop（run_api.run_async_in_thread_loop）
#   - generate_material() / material.__init__ 里的 asyncio.run（每次新建并关闭 loop）
#   - trace_api 里的 asyncio.run
#   - uvicorn 主 loop / APScheduler
# 全局单例客户端绑定到最先使用它的 loop 后，其它 loop 再用便抛
# "got Future attached to a different loop"。
#
# 解决：按「当前正在运行的 loop」惰性创建独立的 AsyncIOMotorClient，并用代理对象
# 暴露 collection —— 每次命令调用时现取当前 loop 的 client，调用方无需改动。
#
# 注意 id(loop) 复用：asyncio.run 创建的 loop 用完即关闭，其 id 可能被新 loop 复用。
# 因此缓存里连同 loop 对象一起存，命中时校验「是同一个 loop 且未关闭」，否则重建，
# 并顺手清理已关闭的 loop 条目，避免字典无限增长。
# ==========================================
from motor.motor_asyncio import AsyncIOMotorClient

_motor_lock = threading.Lock()
# id(loop) -> (loop, AsyncIOMotorClient)
_motor_clients: dict = {}


def _get_loop_motor_client() -> AsyncIOMotorClient:
    """返回与当前正在运行的 event loop 绑定的 motor client（惰性创建、按 loop 隔离）。"""
    loop = asyncio.get_running_loop()
    loop_id = id(loop)
    with _motor_lock:
        cached = _motor_clients.get(loop_id)
        if cached is not None and cached[0] is loop and not loop.is_closed():
            return cached[1]

        # 清理已关闭 loop 的陈旧条目，防止 id 复用命中脏 client、并抑制字典增长
        for stale_id in [
            k for k, (lp, _) in _motor_clients.items() if lp.is_closed()
        ]:
            _motor_clients.pop(stale_id, None)

        motor_client = AsyncIOMotorClient(MONGO_URI)
        _motor_clients[loop_id] = (loop, motor_client)
        return motor_client


class _LoopCollectionProxy:
    """按当前 loop 动态解析的 motor collection 代理。

    保存 (database_name, collection_name)，每次属性访问时用「当前 loop 的 client」
    解析出真正的 collection 再转发调用。这样 `from services.mongodb import xxx` 的
    既有写法保持不变，却天然做到 per-loop 隔离。
    """

    def __init__(self, database_name: str, collection_name: str):
        self._database_name = database_name
        self._collection_name = collection_name

    def _resolve(self):
        return _get_loop_motor_client()[self._database_name][self._collection_name]

    def __getattr__(self, item):
        # find / update_many / insert_many / distinct / aggregate / find_one ... 全部转发
        return getattr(self._resolve(), item)


class _LoopDatabaseProxy:
    """按当前 loop 动态解析的 motor database 代理。

    - __getitem__ 返回「惰性」的 _LoopCollectionProxy，因此在模块 import 阶段
      （尚无 running loop 时）取集合不会触发解析，真正解析发生在命令调用时。
    - __getattr__ 转发数据库级方法（如 list_collection_names）到当前 loop 的 db。
    """

    def __init__(self, database_name: str):
        self._database_name = database_name

    def __getitem__(self, collection_name: str):
        return _LoopCollectionProxy(self._database_name, collection_name)

    def __getattr__(self, item):
        return getattr(_get_loop_motor_client()[self._database_name], item)


# 数据库级代理：供 material/db/mongo.py 按月分表使用（同样按 loop 隔离）
db_async = _LoopDatabaseProxy(MONGO_DATABASE)
db_async_material_data = _LoopDatabaseProxy(MONGODB_MATERIAL_DATA_DATABASE)
db_async_material_log = _LoopDatabaseProxy(MONGODB_MATERIAL_LOGS_DATABASE)

# 集合名与同步侧保持一致（沿用 16aa70d 的绑定：均在 MONGO_DATABASE 下）
try:
    _MEDICAL_TOPIC_COLL_NAME = medical_topics_collection.name
    _MATERIAL_DATA_COLL_NAME = material_test_data_collection.name
except Exception:
    # 同步连接失败时的兜底，保证 import 不炸；实际使用时若库不可用会在调用处报错
    _MEDICAL_TOPIC_COLL_NAME = 'medical_topics'
    _MATERIAL_DATA_COLL_NAME = 'material_test_data'

medical_topic_async_collection = _LoopCollectionProxy(MONGO_DATABASE, _MEDICAL_TOPIC_COLL_NAME)
material_data_async_collection = _LoopCollectionProxy(MONGO_DATABASE, _MATERIAL_DATA_COLL_NAME)
