"""Stage 5C：Qwen 图像 generation 的进程级全局 5 RPM 启动间隔控制。

冻结边界（Stage 5C 合同）：
- 只控制 generation 请求的启动时间；不管并发数，也不管图片下载；
- 全进程共享一个默认实例（article_cover 与 xhs_image 共用），
  避免两个模块各自限流导致实际配额翻倍；
- 间隔冻结为 13 秒（5 RPM 的理论下限是 12 秒，留 1 秒不压线），
  保证任意滚动 60 秒窗口内的 generation 启动数 <= 5；
- 时钟与睡眠可注入，离线测试用 fake timeline 驱动，零真实等待。
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable

# Provider 限额 5 RPM：60 / 5 = 12 秒为理论最小间隔，冻结 13 秒留安全余量。
QWEN_GENERATION_MIN_INTERVAL_SECONDS = 13.0


class QwenGenerationLimiter:
    """以固定最小间隔放行 generation 启动的时间闸门。

    状态只有两样：一把锁和下一个允许时刻。预约与睡眠都在锁内完成：
    后续线程在拿到锁之前既不预约也不睡眠，因此 acquire 的返回顺序
    与 slot 顺序严格一致，不存在"晚 slot 线程先返回"的抖动。
    持锁睡眠不损失吞吐——后续线程本就要等到自己的 slot 时刻。
    """

    def __init__(
        self,
        *,
        min_interval_seconds: float = QWEN_GENERATION_MIN_INTERVAL_SECONDS,
        monotonic: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        # 间隔与时钟、睡眠均可注入：生产用真实单调钟，测试用 fake 时间线。
        self._min_interval_seconds = min_interval_seconds
        self._monotonic = monotonic
        self._sleeper = sleeper
        self._lock = threading.Lock()
        # 下一个允许发起 generation 的时刻；None 表示尚未放过任何请求。
        self._next_allowed_time: float | None = None

    def acquire(self) -> float:
        """申请一个 generation slot，必要时睡眠到允许时刻再返回。

        返回准予时刻（注入 fake clock 时即测试时间线上的绝对时刻；
        发生 oversleep 时返回真实醒来时刻）。
        每个物理 generation attempt（含 technical retry 的重试）
        都必须调用一次。

        保证的不变式：预约与睡眠都在锁内串行完成，返回顺序与 slot
        顺序一致；醒来后重读时钟并以真实醒来时刻重挂下一个 slot，
        因此相邻两次 acquire 的物理返回间隔 >= 冻结间隔——即使
        sleeper 发生 oversleep（进程暂停、调度延迟）也不会压缩。
        调用方应在紧邻网络请求发送处 acquire（生产接线就在
        session.post 前一行），使物理启动间隔与返回间隔只差微秒级
        调度抖动。运行时的权威判据是 E2E ledger 的 60 秒滚动窗口
        启动数 <= 5。
        """
        with self._lock:
            now = self._monotonic()
            if self._next_allowed_time is None or now >= self._next_allowed_time:
                # 首次请求，或距离上次启动已满足冻结间隔：立即放行。
                allowed = now
            else:
                # 间隔未满足：排到当前预约链上的最早空位。
                allowed = self._next_allowed_time
            wait_seconds = allowed - now
            # 睡眠持锁执行：预约与唤醒同序；后续线程拿到锁时 now 已
            # 推进到自己的 slot 附近，等待总量与锁外睡眠方案完全相同。
            if wait_seconds > 0:
                self._sleeper(wait_seconds)
                # 醒来后重读时钟：若实际醒来晚于预约时刻（oversleep），
                # 以真实醒来时刻为准——否则下一个线程只会补足"预约差"，
                # 相邻两次的物理返回间隔可能小于冻结间隔。
                allowed = max(allowed, self._monotonic())
            # 在（可能已按真实醒来时刻重挂的）allowed 之上预约下一个 slot。
            self._next_allowed_time = allowed + self._min_interval_seconds
            return allowed

    def penalize(self, seconds: float) -> None:
        """收到 429 时调用：把本进程下一个放行时刻至少推迟到 now + seconds。

        背景：同一个 DASHSCOPE_API_KEY 被多个环境共用，本进程的 13s 节奏
        挡不住别处的请求，会收到 429。某个线程退避期间，如果闸门不知情，
        同进程其他线程仍按 13s 节奏发请求，会接连撞 429、白白耗掉重试次数。
        只会推迟、不会提前；与 acquire 共用同一把锁。
        """
        if seconds <= 0:
            return
        with self._lock:
            target = self._monotonic() + seconds
            if self._next_allowed_time is None or self._next_allowed_time < target:
                self._next_allowed_time = target


# 进程级默认闸门：article_cover、xhs_image 以及未来同进程内的多个
# pipeline 实例共享同一个 5 RPM 配额（这是 API key 级限额，不是单篇限额）。
# 注意：这是 process-local 保护；多进程部署的跨进程配额统一留给 Stage 6 重审。
_default_limiter = QwenGenerationLimiter()


def acquire_qwen_generation_slot() -> float:
    """每个 Qwen generation 物理 attempt 发起前调用（含 technical retry）。

    调用位置必须是 post_once() 顶部，即被 _with_technical_retry 包裹的
    operation 内部——这样重试的第二次物理请求会自动重新申请 slot，
    不会绕过 RPM 闸门。本函数在调用时读取模块级 _default_limiter，
    因此测试可以整体替换默认实例而不影响已导入方。
    """
    return _default_limiter.acquire()


def penalize_qwen_generation(seconds: float) -> None:
    """429 退避时调用：暂停本进程所有 Qwen generation 至少 seconds 秒。"""
    _default_limiter.penalize(seconds)
