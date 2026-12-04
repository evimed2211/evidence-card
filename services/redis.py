import asyncio
import threading

import redis.asyncio as aioredis  # 使用官方的异步模块

from config import (
    REDIS_HOST,
    REDIS_POST,
    REDIS_MODE,
    REDIS_DB,
    REDIS_PASSWORD,
    REDIS_TIMEOUT,  # 1. 从 config 导入你的超时变量
    REDIS_PROTOCOL_VERSION,
)

__all__ = ['client', 'get_loop_redis_client', 'connect_kwargs']

# 2. 将环境变量字符串转换为 float 类型（单位：秒）
# 注意：如果你的 EVIDENCE_CARD_REDIS_TIMEOUT=100000 代表的是毫秒，
# 请改为 parsed_timeout = float(REDIS_TIMEOUT) / 1000.0
parsed_timeout = None
if REDIS_TIMEOUT:
    try:
        parsed_timeout = float(REDIS_TIMEOUT)
    except ValueError:
        pass # 如果环境变量格式不合法，降级为默认的 None (永不超时)

# 官方异步 Redis 的连接方式
connect_kwargs = {
    "host": REDIS_HOST,
    "port": REDIS_POST,
    "password": REDIS_PASSWORD if REDIS_PASSWORD else None,
    "decode_responses": True,             # 建议加上，直接返回字符串而不是 bytes
    "socket_timeout": parsed_timeout,         # 3. 新增：读写操作超时时间
    "socket_connect_timeout": parsed_timeout,  # 3. 新增：建立连接超时时间
    "db": REDIS_DB,
    "protocol": REDIS_PROTOCOL_VERSION,   # 强制使用 RESP2 协议，跳过 HELLO 命令
}

if REDIS_MODE != 'cluster':
    connect_kwargs["db"] = REDIS_DB

# ==========================================================================
# 按 event loop 隔离的异步 Redis 客户端
# ==========================================================================
_clients = {}
_clients_lock = threading.Lock()


def get_loop_redis_client() -> aioredis.Redis:
    """返回与当前 running loop 绑定的 Redis 客户端（懒加载 + 按 loop 隔离）。"""
    loop = asyncio.get_running_loop()
    key = id(loop)
    with _clients_lock:
        entry = _clients.get(key)
        if entry is not None:
            cached_loop, cached_client = entry
            # 同一 loop 对象且未关闭才复用；否则说明 id 被复用或 loop 已关闭，需重建
            if cached_loop is loop and not loop.is_closed():
                return cached_client
        # 顺带清理已关闭的 loop（asyncio.run 临时 loop 用完即关），避免字典无限增长
        for stale in [k for k, (lp, _) in _clients.items() if lp.is_closed()]:
            _clients.pop(stale, None)
        new_client = aioredis.Redis(**connect_kwargs)
        _clients[key] = (loop, new_client)
        return new_client


class _LoopRedisProxy:
    """按当前 loop 动态解析的 Redis 代理。

    所有属性访问（set/get/incr/delete/rpush/...）都转发到「当前 loop 专属」的客户端，
    因此 `from services.redis import client` 的旧用法保持不变，却不再跨 loop 复用连接。
    """

    def __getattr__(self, item):
        return getattr(get_loop_redis_client(), item)


# 对外仍暴露名为 client 的对象，但它是按 loop 解析的代理（而非固定单例）
client = _LoopRedisProxy()