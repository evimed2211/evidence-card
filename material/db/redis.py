import json
import time

from services.redis import client

__all__ = [
    'task_lock',
    'task_stats',
    'stats_cache',
    'docs_stats_cache',
    'task_buffer',
]


class TaskLock:
    """任务锁：基于 Redis 记录当前正在处理的任务，防止同一任务被重复执行"""

    KEY_PREFIX = "evidence_card:material_task:processing:"
    DEFAULT_EXPIRE = 3600  # 锁默认过期时间（秒），防止任务异常退出时锁永久残留

    def __init__(self, redis_client):
        self._client = redis_client

    def _key(self, task_id: str) -> str:
        """生成任务锁的 Redis key"""
        return f"{self.KEY_PREFIX}{task_id}"

    async def acquire(self, task_id: str, expire_seconds: int = None) -> bool:
        """
        尝试获取任务锁

        Args:
            task_id: 任务ID
            expire_seconds: 锁的过期时间（秒），默认1小时

        Returns:
            bool: 获取成功返回 True，任务已在处理中返回 False
        """
        expire = expire_seconds if expire_seconds is not None else self.DEFAULT_EXPIRE
        # NX: 只在 key 不存在时设置；EX: 设置过期时间
        is_set = await self._client.set(self._key(task_id), "1", nx=True, ex=expire)
        return bool(is_set)

    async def release(self, task_id: str) -> bool:
        """
        释放任务锁

        Args:
            task_id: 任务ID

        Returns:
            bool: 删除成功返回 True
        """
        result = await self._client.delete(self._key(task_id))
        return bool(result)


class TaskStats:
    """任务统计：记录服务的累计与实时运行状态，供监控面板使用"""

    KEY_PREFIX = "evidence_card:material_task:stats:"
    START_TIME_PREFIX = "evidence_card:material_task:start_time:"
    START_TIME_EXPIRE = 3600  # 开始时间记录的过期时间（秒）

    def __init__(self, redis_client):
        self._client = redis_client
        self.KEY_TOTAL = f"{self.KEY_PREFIX}total"
        self.KEY_PROCESSING = f"{self.KEY_PREFIX}processing"
        self.KEY_SUCCESS = f"{self.KEY_PREFIX}success"
        self.KEY_FAILED = f"{self.KEY_PREFIX}failed"
        self.KEY_TOTAL_DURATION = f"{self.KEY_PREFIX}total_duration"

    def _start_time_key(self, task_id: str) -> str:
        """生成任务开始时间的 Redis key"""
        return f"{self.START_TIME_PREFIX}{task_id}"

    async def record_start(self, task_id: str) -> None:
        """
        记录任务开始：累计总数 +1，当前处理数 +1，并记录开始时间

        Args:
            task_id: 任务ID
        """
        await self._client.incr(self.KEY_TOTAL)
        await self._client.incr(self.KEY_PROCESSING)
        await self._client.set(
            self._start_time_key(task_id),
            str(time.time()),
            ex=self.START_TIME_EXPIRE,
        )

    async def record_end(self, task_id: str, success: bool) -> None:
        """
        记录任务结束：当前处理数 -1，成功/失败数 +1，并累加处理时长

        Args:
            task_id: 任务ID
            success: 任务是否成功
        """
        await self._client.decr(self.KEY_PROCESSING)

        if success:
            await self._client.incr(self.KEY_SUCCESS)
        else:
            await self._client.incr(self.KEY_FAILED)

        # 计算并累加任务处理时长
        start_time_key = self._start_time_key(task_id)
        start_time_str = await self._client.get(start_time_key)
        if start_time_str:
            duration = time.time() - float(start_time_str)
            await self._client.incrbyfloat(self.KEY_TOTAL_DURATION, duration)
            await self._client.delete(start_time_key)

    async def get(self) -> dict:
        """
        获取实时统计数据

        Returns:
            dict: 包含 total、processing、success、failed、avg_duration 的字典
        """
        total = int(await self._client.get(self.KEY_TOTAL) or 0)
        processing = int(await self._client.get(self.KEY_PROCESSING) or 0)
        success = int(await self._client.get(self.KEY_SUCCESS) or 0)
        failed = int(await self._client.get(self.KEY_FAILED) or 0)
        total_duration = float(await self._client.get(self.KEY_TOTAL_DURATION) or 0)

        # 计算平均处理时长
        completed = success + failed
        avg_duration = total_duration / completed if completed > 0 else 0

        # 实时计算成功率（基于已完成任务数，不含处理中）
        success_rate = success / completed if completed > 0 else 0.0

        return {
            'total': total,
            'processing': processing,
            'success': success,
            'failed': failed,
            'success_rate': round(success_rate, 4),
            'avg_duration': round(avg_duration, 2),
        }

    async def restore(self, total: int, success: int, failed: int, total_duration: float) -> None:
        """
        从持久化数据恢复全局计数器（冷启动时调用）

        注意：不恢复 processing，processing 是瞬时状态，冷启动时应重置为 0。

        Args:
            total: 累计任务总数
            success: 累计成功数
            failed: 累计失败数
            total_duration: 累计处理时长
        """
        await self._client.set(self.KEY_TOTAL, int(total))
        await self._client.set(self.KEY_SUCCESS, int(success))
        await self._client.set(self.KEY_FAILED, int(failed))
        await self._client.set(self.KEY_TOTAL_DURATION, float(total_duration))


class StatsCache:
    """统计缓存：缓存预设时间段与自定义区间的统计结果，避免频繁查询 MongoDB"""

    PRESET_PREFIX = "evidence_card:material_task:stats_cache:preset:"
    RANGE_PREFIX = "evidence_card:material_task:stats_cache:range:"
    FRESH_LOCK_KEY = "evidence_card:material_task:stats_cache:fresh_lock"

    # 预设缓存过期时间（秒）（大于定时刷新间隔，防止刷新失败时缓存穿透）
    PRESET_EXPIRE = 3600
    # 非预设缓存过期时间（秒）
    PERIOD_EXPIRE = 300
    # 自定义区间（start/end）缓存过期时间（秒）
    RANGE_EXPIRE = 3600 * 24 * 30
    # 主动刷新（fresh）的冷却时间（秒），防止用户频繁触发全量刷新
    FRESH_COOLDOWN = 60

    def __init__(self, redis_client):
        self._client = redis_client

    def _preset_key(self, period: str) -> str:
        return f"{self.PRESET_PREFIX}{period}"

    def _range_key(self, start: str, end: str) -> str:
        return f"{self.RANGE_PREFIX}{start}:{end}"

    async def try_acquire_fresh_lock(self, scope: str = 'default') -> bool:
        """
        尝试获取主动刷新冷却锁（限流）

        使用 SET NX EX 实现：冷却时间内只有第一个请求能获取成功。
        锁到期自动释放，无需手动删除，天然形成"每 FRESH_COOLDOWN 秒最多刷新一次"。

        不同 scope 的锁彼此独立：默认查询用 'default'，各 period 用其自身值
        （如 '3h'、'2w'），互不阻塞。

        Args:
            scope: 限流作用域，默认 'default'（无参数默认查询）

        Returns:
            bool: 获取成功（可执行刷新）返回 True，处于冷却期返回 False
        """
        key = f"{self.FRESH_LOCK_KEY}:{scope}"
        is_set = await self._client.set(key, "1", nx=True, ex=self.FRESH_COOLDOWN)
        return bool(is_set)

    async def set_preset(self, period: str, stats: dict, expire: int = None) -> None:
        """
        写入单个时间段的统计缓存（预设与非预设共用同一套 key）

        Args:
            period: 时间段字符串，如 '7d'、'3h'
            stats: 统计数据
            expire: 过期时间（秒）。默认 None 表示预设 TTL（PRESET_EXPIRE）；
                    非预设 period 应显式传入 PERIOD_EXPIRE，避免污染预设 TTL
        """
        ex = expire if expire is not None else self.PRESET_EXPIRE
        await self._client.set(
            self._preset_key(period),
            json.dumps(stats),
            ex=ex,
        )

    async def get_preset(self, period: str) -> dict:
        """读取单个时间段的统计缓存，未命中返回 None"""
        value = await self._client.get(self._preset_key(period))
        return json.loads(value) if value else None

    async def set_range(self, start: str, end: str, stats: dict) -> None:
        """写入自定义区间的统计缓存"""
        await self._client.set(
            self._range_key(start, end),
            json.dumps(stats),
            ex=self.RANGE_EXPIRE,
        )

    async def get_range(self, start: str, end: str) -> dict:
        """读取自定义区间的统计缓存，未命中返回 None"""
        value = await self._client.get(self._range_key(start, end))
        return json.loads(value) if value else None


class DocsStatsCache:
    """文档统计缓存：缓存文档去重计数的预设时间段与自定义区间结果，避免频繁扫描 MongoDB

    结构与 StatsCache 一致，但使用独立的 material_docs 命名空间，两者互不干扰。
    """

    PRESET_PREFIX = "evidence_card:material_docs:stats_cache:preset:"
    RANGE_PREFIX = "evidence_card:material_docs:stats_cache:range:"
    FRESH_LOCK_KEY = "evidence_card:material_docs:stats_cache:fresh_lock"

    # 预设缓存过期时间（秒）（大于定时刷新间隔，防止刷新失败时缓存穿透）
    PRESET_EXPIRE = 3600
    # 非预设缓存过期时间（秒）
    PERIOD_EXPIRE = 300
    # 自定义区间（start/end）缓存过期时间（秒）
    RANGE_EXPIRE = 3600 * 24 * 30
    # 主动刷新（fresh）的冷却时间（秒），防止用户频繁触发全量刷新
    FRESH_COOLDOWN = 60

    def __init__(self, redis_client):
        self._client = redis_client

    def _preset_key(self, period: str) -> str:
        return f"{self.PRESET_PREFIX}{period}"

    def _range_key(self, start: str, end: str) -> str:
        return f"{self.RANGE_PREFIX}{start}:{end}"

    async def try_acquire_fresh_lock(self, scope: str = 'default') -> bool:
        """
        尝试获取主动刷新冷却锁（限流）

        使用 SET NX EX 实现：冷却时间内只有第一个请求能获取成功。
        锁到期自动释放，无需手动删除，天然形成"每 FRESH_COOLDOWN 秒最多刷新一次"。

        不同 scope 的锁彼此独立：默认查询用 'default'，各 period 用其自身值
        （如 '3h'、'2w'），互不阻塞。

        Args:
            scope: 限流作用域，默认 'default'（无参数默认查询）

        Returns:
            bool: 获取成功（可执行刷新）返回 True，处于冷却期返回 False
        """
        key = f"{self.FRESH_LOCK_KEY}:{scope}"
        is_set = await self._client.set(key, "1", nx=True, ex=self.FRESH_COOLDOWN)
        return bool(is_set)

    async def set_preset(self, period: str, stats: dict, expire: int = None) -> None:
        """
        写入单个时间段的统计缓存（预设与非预设共用同一套 key）

        Args:
            period: 时间段字符串，如 '7d'、'3h'
            stats: 统计数据
            expire: 过期时间（秒）。默认 None 表示预设 TTL（PRESET_EXPIRE）；
                    非预设 period 应显式传入 PERIOD_EXPIRE，避免污染预设 TTL
        """
        ex = expire if expire is not None else self.PRESET_EXPIRE
        await self._client.set(
            self._preset_key(period),
            json.dumps(stats),
            ex=ex,
        )

    async def get_preset(self, period: str) -> dict:
        """读取单个时间段的统计缓存，未命中返回 None"""
        value = await self._client.get(self._preset_key(period))
        return json.loads(value) if value else None

    async def set_range(self, start: str, end: str, stats: dict) -> None:
        """写入自定义区间的统计缓存"""
        await self._client.set(
            self._range_key(start, end),
            json.dumps(stats),
            ex=self.RANGE_EXPIRE,
        )

    async def get_range(self, start: str, end: str) -> dict:
        """读取自定义区间的统计缓存，未命中返回 None"""
        value = await self._client.get(self._range_key(start, end))
        return json.loads(value) if value else None


class TaskBuffer:
    """任务详情缓冲：任务记录先缓冲在 Redis List，定时批量写入 MongoDB，缓解写压力"""

    KEY = "evidence_card:material_task:records_buffer"
    # 缓冲区兜底过期时间（秒），远大于定时 flush 间隔，防止 flush 失败时数据无限积压
    BUFFER_EXPIRE = 3600

    def __init__(self, redis_client):
        self._client = redis_client

    async def append(self, record: dict) -> None:
        """追加一条任务记录到缓冲区（record 中的 datetime 需已序列化为 ISO 字符串）"""
        await self._client.rpush(self.KEY, json.dumps(record))
        await self._client.expire(self.KEY, self.BUFFER_EXPIRE)

    async def drain(self) -> list:
        """
        原子取出缓冲区全部记录并清空。

        通过 RENAME 到临时 key 再读取，避免读取与清空之间新写入的记录被误删。
        缓冲区为空时返回空列表。

        Returns:
            list: 反序列化后的任务记录列表
        """
        temp_key = f"{self.KEY}:draining"
        try:
            # RENAME 在源 key 不存在时会抛异常，用于判断缓冲区是否为空
            await self._client.rename(self.KEY, temp_key)
        except Exception:
            return []

        raw_records = await self._client.lrange(temp_key, 0, -1)
        await self._client.delete(temp_key)
        return [json.loads(item) for item in raw_records]


task_lock = TaskLock(client)
task_stats = TaskStats(client)
stats_cache = StatsCache(client)
docs_stats_cache = DocsStatsCache(client)
task_buffer = TaskBuffer(client)
