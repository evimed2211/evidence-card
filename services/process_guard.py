# -*- coding: utf-8 -*-
"""
process_guard.py —— run_api 进程的「诊断 + 内存限流」

一、退出诊断（install_crash_diagnostics）
  每一种退出方式都留痕到 logs/run_api_exit.log：
    - 进程启动：记一行 pid 和容器内存；
    - 收到 SIGINT / SIGTERM（uvicorn 开始关闭）：记下是哪个信号；
    - 收到 SIGHUP（终端断开）：记一行并忽略，不再因为关终端被带走；
    - 段错误 / abort 等 C 层崩溃：faulthandler 把所有线程的 Python 栈写到 logs/crash_faulthandler.log；
    - lifespan 收尾完成：记一行。
  启动有记录、但没有任何「退出」记录的那一次，就是被 SIGKILL 直接杀掉的（内存超限或被人 kill -9）。

二、内存限流（memory_guard）
  第一版是「内存超过 85% 就让所有线程等内存回落」，实际跑下来会卡死，原因有两个：
    1. 口径把系统文件缓存也算进去了：缓存只有在内存真正紧张时才会被内核回收，
       而我们在 85% 就停下来了，内核根本不会去回收，数字就一直停在 87%；
    2. Python 进程用过的内存，任务结束后通常不会还给系统（RSS 不降），全部线程停下来等，也等不到回落。
  现在改成：
    - 口径只算「回收不了的内存」：匿名内存 + 共享内存 + 内核栈/页表/不可回收 slab，不含任何文件缓存
      （这才是会触发内存超限被杀的那部分）；
    - 不再「全停」，而是动态限制同时生成的卡片数：
        低于 MEMORY_PAUSE_RATIO（默认 85%）   → 不限制（M3_WORKERS 路全开）
        介于 85% 与 MEMORY_CRITICAL_RATIO（默认 93%）→ 最多 MEMORY_MIN_CONCURRENCY 张（默认 2）
        超过 93%                               → 最多 1 张
      永远至少放行 1 张，任务一定会往前走，不会卡死；限制只作用于「开始下一张卡片」，进行中的卡片不受影响；
    - 每 60 秒调用一次 glibc malloc_trim，把 Python 释放掉的堆内存真正还给系统；任务结束时也调一次；
    - 每 5 分钟打一行内存日志（不可回收内存 / 上限、含缓存的总用量、本进程与子进程 RSS、当前放行张数）。

环境变量（.env 里可配，都有默认值）：
  MEMORY_GUARD_ENABLED=1  MEMORY_PAUSE_RATIO=0.85  MEMORY_CRITICAL_RATIO=0.93  MEMORY_MIN_CONCURRENCY=2
  MEMORY_LIMIT_MB=0（0 = 自动读容器上限）  MEMORY_CHECK_SECONDS=15  MEMORY_LOG_MINUTES=5  MEMORY_TRIM_SECONDS=60
"""

import os
import signal
import threading
import time
import faulthandler
from datetime import datetime
from typing import Dict, Optional, Tuple

from loggers import logger

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG_DIR = os.path.join(_PROJECT_ROOT, "logs")
EXIT_LOG = os.path.join(LOG_DIR, "run_api_exit.log")
FAULT_LOG = os.path.join(LOG_DIR, "crash_faulthandler.log")


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, default))
    except (TypeError, ValueError):
        return default


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, default))
    except (TypeError, ValueError):
        return default


GUARD_ENABLED = os.getenv("MEMORY_GUARD_ENABLED", "1").strip().lower() not in ("0", "false", "no", "off")
PAUSE_RATIO = _env_float("MEMORY_PAUSE_RATIO", 0.85)
CRITICAL_RATIO = _env_float("MEMORY_CRITICAL_RATIO", 0.93)
MIN_CONCURRENCY = max(1, _env_int("MEMORY_MIN_CONCURRENCY", 2))
LIMIT_MB_OVERRIDE = _env_int("MEMORY_LIMIT_MB", 0)
CHECK_SECONDS = max(5, _env_int("MEMORY_CHECK_SECONDS", 15))
LOG_MINUTES = max(1, _env_int("MEMORY_LOG_MINUTES", 5))
TRIM_SECONDS = max(10, _env_int("MEMORY_TRIM_SECONDS", 60))
FULL_CONCURRENCY = max(1, _env_int("M3_WORKERS", 5))


# ============================================================
# 内存读取
# ============================================================
def _read_text(path: str) -> Optional[str]:
    try:
        with open(path, "r") as f:
            return f.read().strip()
    except OSError:
        return None


def _read_stat(path: str) -> Dict[str, int]:
    out: Dict[str, int] = {}
    text = _read_text(path) or ""
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[1].isdigit():
            out[parts[0]] = int(parts[1])
    return out


def read_cgroup_memory() -> Tuple[Optional[int], Optional[int], Optional[int]]:
    """
    返回 (不可回收内存, 含缓存总用量, 上限)，字节；读不到对应项为 None。兼容 cgroup v2 / v1。
    不可回收内存 = 匿名内存 + 共享内存 + 内核栈 + 页表 + 不可回收 slab + socket 缓冲，不含任何文件缓存。
    """
    cur = _read_text("/sys/fs/cgroup/memory.current")
    if cur and cur.isdigit():  # cgroup v2
        limit_txt = _read_text("/sys/fs/cgroup/memory.max") or "max"
        limit = int(limit_txt) if limit_txt.isdigit() else None
        st = _read_stat("/sys/fs/cgroup/memory.stat")
        if "anon" in st:
            used = (st.get("anon", 0) + st.get("shmem", 0) + st.get("kernel_stack", 0)
                    + st.get("pagetables", 0) + st.get("slab_unreclaimable", 0) + st.get("sock", 0))
        else:
            used = max(0, int(cur) - st.get("file", 0))
        return used, int(cur), limit
    usage = _read_text("/sys/fs/cgroup/memory/memory.usage_in_bytes")
    if usage and usage.isdigit():  # cgroup v1
        limit_txt = _read_text("/sys/fs/cgroup/memory/memory.limit_in_bytes") or ""
        limit = int(limit_txt) if limit_txt.isdigit() else None
        if limit and limit > (1 << 60):  # 未设上限时是一个极大值
            limit = None
        st = _read_stat("/sys/fs/cgroup/memory/memory.stat")
        used = st.get("total_rss", st.get("rss", 0)) + st.get("total_shmem", st.get("shmem", 0))
        return (used or None), int(usage), limit
    return None, None, None


def process_tree_rss() -> Tuple[int, int]:
    """(本进程 RSS, 全部子进程 RSS 之和)，字节；psutil 不可用时返回 (0, 0)"""
    try:
        import psutil
        me = psutil.Process(os.getpid())
        own = me.memory_info().rss
        kids = 0
        for c in me.children(recursive=True):
            try:
                kids += c.memory_info().rss
            except Exception:  # noqa: BLE001
                pass
        return own, kids
    except Exception:  # noqa: BLE001
        return 0, 0


def memory_snapshot() -> Dict[str, Optional[float]]:
    used, total, limit = read_cgroup_memory()
    own, kids = process_tree_rss()
    if LIMIT_MB_OVERRIDE > 0:
        limit = LIMIT_MB_OVERRIDE * 1024 * 1024
    if used is None:
        used = own + kids
    ratio = (used / limit) if (limit and used is not None) else None
    return {"used": used, "total": total, "limit": limit, "ratio": ratio, "rss_self": own, "rss_children": kids}


def _mb(v) -> str:
    return "-" if not v else f"{v / 1024 / 1024:.0f}MB"


def format_snapshot(s: Dict) -> str:
    ratio = f"{s['ratio'] * 100:.0f}%" if s.get("ratio") is not None else "-"
    return (f"不可回收内存 {_mb(s.get('used'))}/{_mb(s.get('limit'))}（{ratio}），含缓存总用量 {_mb(s.get('total'))}，"
            f"本进程 {_mb(s.get('rss_self'))}，子进程 {_mb(s.get('rss_children'))}")


def malloc_trim() -> None:
    """把 glibc 堆里已释放的内存还给系统（非 glibc 平台静默跳过）"""
    try:
        import ctypes
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:  # noqa: BLE001
        pass


# ============================================================
# 退出诊断
# ============================================================
_installed = False
_fault_file = None  # faulthandler 需要文件对象一直存活


def log_exit_event(message: str) -> None:
    """往 logs/run_api_exit.log 追加一行（同时打到普通日志）"""
    line = f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} pid={os.getpid()} {message}"
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        with open(EXIT_LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass
    logger.warning(f"[进程守护] {message}")


def _on_sighup(signum, frame):  # noqa: ARG001
    log_exit_event("收到 SIGHUP（终端断开），已忽略，服务继续运行")


def install_crash_diagnostics() -> None:
    """进程启动时调用一次（必须在主线程）。重复调用无副作用。"""
    global _installed, _fault_file
    if _installed:
        return
    # 只在主进程安装：M4 等 spawn 子进程启动时会重新 import 主模块，不能在子进程里重复注册、重复记「进程启动」
    import multiprocessing
    if multiprocessing.current_process().name != "MainProcess":
        return
    _installed = True
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        _fault_file = open(FAULT_LOG, "a", encoding="utf-8")
        faulthandler.enable(file=_fault_file, all_threads=True)
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[进程守护] faulthandler 启用失败: {e}")

    try:
        signal.signal(signal.SIGHUP, _on_sighup)
    except (ValueError, AttributeError, OSError) as e:
        logger.warning(f"[进程守护] SIGHUP 处理注册失败: {e}")

    # uvicorn 收到 SIGINT/SIGTERM 时会调 Server.handle_exit，这里包一层把信号记下来
    try:
        from uvicorn.server import Server
        _orig = Server.handle_exit
        if not getattr(_orig, "_guard_wrapped", False):
            def handle_exit(self, sig, frame):
                try:
                    name = signal.Signals(sig).name
                except Exception:  # noqa: BLE001
                    name = str(sig)
                log_exit_event(f"收到信号 {name}，服务开始关闭；{format_snapshot(memory_snapshot())}")
                return _orig(self, sig, frame)
            handle_exit._guard_wrapped = True
            Server.handle_exit = handle_exit
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[进程守护] 信号记录注册失败: {e}")

    log_exit_event(f"进程启动；{format_snapshot(memory_snapshot())}")


# ============================================================
# 内存限流
# ============================================================
class MemoryGuard:
    """
    动态限制「同时在生成的卡片数」。每个 M3 线程在开始一张卡片前调用 acquire_card_slot()，
    任务结束时调用 release_card_slot()。线程在两次 acquire 之间一直占着一个名额（即正在生成的那张卡）。
    """

    def __init__(self):
        self._cond = threading.Condition()
        self._holders: set = set()        # 占着名额的线程 id
        self._limit = FULL_CONCURRENCY    # 当前放行张数
        self._thread: Optional[threading.Thread] = None
        self._last_log = 0.0
        self._last_trim = 0.0
        self.last_snapshot: Dict = {}

    # ---------------- 后台采样 ----------------
    def start(self) -> None:
        if not GUARD_ENABLED or self._thread is not None:
            return
        self._thread = threading.Thread(target=self._loop, daemon=True, name="Memory-Guard")
        self._thread.start()
        logger.info(f"[内存守护] 已启动：不可回收内存超过 {PAUSE_RATIO:.0%} 同时最多 {MIN_CONCURRENCY} 张卡，"
                    f"超过 {CRITICAL_RATIO:.0%} 最多 1 张，否则 {FULL_CONCURRENCY} 张全开；{format_snapshot(memory_snapshot())}")

    def _calc_limit(self, ratio: Optional[float]) -> int:
        if ratio is None or ratio < PAUSE_RATIO:
            return FULL_CONCURRENCY
        if ratio < CRITICAL_RATIO:
            return min(FULL_CONCURRENCY, MIN_CONCURRENCY)
        return 1

    def _loop(self) -> None:
        while True:
            try:
                now = time.time()
                if now - self._last_trim >= TRIM_SECONDS:
                    self._last_trim = now
                    malloc_trim()
                s = memory_snapshot()
                self.last_snapshot = s
                new_limit = self._calc_limit(s.get("ratio"))
                with self._cond:
                    old_limit = self._limit
                    self._limit = new_limit
                    if new_limit > old_limit:
                        self._cond.notify_all()
                if new_limit != old_limit:
                    log = logger.warning if new_limit < old_limit else logger.info
                    log(f"[内存守护] 同时生成卡片数 {old_limit} → {new_limit}：{format_snapshot(s)}")
                if now - self._last_log >= LOG_MINUTES * 60:
                    self._last_log = now
                    logger.info(f"[内存守护] {format_snapshot(s)}，放行 {new_limit} 张，生成中 {len(self._holders)} 张")
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[内存守护] 采样异常: {e}")
            time.sleep(CHECK_SECONDS)

    # ---------------- 名额 ----------------
    def acquire_card_slot(self, who: str = "") -> None:
        """开始一张卡片前调用：先释放本线程上一张卡的名额，再按当前放行数等一个名额"""
        if not GUARD_ENABLED:
            return
        tid = threading.get_ident()
        waited = False
        with self._cond:
            self._holders.discard(tid)
            self._cond.notify_all()
            while len(self._holders) >= self._limit:
                if not waited:
                    waited = True
                    logger.info(f"[内存守护] {who} 排队：内存偏高，当前最多同时 {self._limit} 张，生成中 {len(self._holders)} 张")
                self._cond.wait(timeout=5)
            self._holders.add(tid)
        if waited:
            logger.info(f"[内存守护] {who} 拿到名额，开始生成")

    def release_card_slot(self) -> None:
        """线程的任务结束时调用，归还名额并整理一次堆内存"""
        if not GUARD_ENABLED:
            return
        with self._cond:
            if threading.get_ident() in self._holders:
                self._holders.discard(threading.get_ident())
                self._cond.notify_all()
        malloc_trim()


memory_guard = MemoryGuard()
