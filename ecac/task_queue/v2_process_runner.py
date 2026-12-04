"""Stage 6:长期 V2 execution process supervisor。

冻结方案(docs/superpowers/plans/2026-09-02-m4-stage6-v2-runtime-execution-plan.md)
规定的唯一新增运行边界:

- 一个长期 child process 串行执行所有任务;
- success / 普通 failure → 复用进程;
- execution timeout / crash / 协议错 / 取消 → SIGTERM → 2s → SIGKILL → reap → 重建;
- READY handshake(30s)失败 → execution_process_start_failed;
- Linux child 设置 PR_SET_PDEATHSIG=SIGKILL(父死亡保护,与 Pipe EOF 不等价);
- 每个 child READY 后 cold-start gate 内不下发首个 RUN(Qwen 5RPM 限流补偿);
- 强杀后的旧 Pipe 永久丢弃,不复用。

本模块不 import ecac_v2:child 内的任务工厂由调用方注入(必须是模块级可 pickle
的无参 callable,在 child 进程内构建 transports/limiter 等重对象)。
"""
from __future__ import annotations

import asyncio
import ctypes
import gc
import logging
import multiprocessing
import multiprocessing.connection
import os
import signal
import sys
import threading
import time
import traceback
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from multiprocessing.connection import Connection
from multiprocessing.process import BaseProcess
from typing import Any

_LOGGER = logging.getLogger("ecac.v2_process_runner")

# Linux 下限制子进程 glibc malloc arena 数量，避免 6 并发线程各囤一份大内存池不释放
_CHILD_MALLOC_ARENA_MAX = os.getenv("M4_CHILD_MALLOC_ARENA_MAX", "2").strip()
# M4 子进程空闲回收秒数（默认 600s = 10 分钟；设为 0 则禁用空闲回收，永久常驻）
try:
    _DEFAULT_IDLE_EXIT_SECONDS = max(0.0, float(os.getenv("M4_CHILD_IDLE_SECONDS", "600")))
except (TypeError, ValueError):
    _DEFAULT_IDLE_EXIT_SECONDS = 600.0

__all__ = [
    "ERROR_CODE_CRASHED",
    "ERROR_CODE_EXECUTION_FAILED",
    "ERROR_CODE_START_FAILED",
    "ERROR_CODE_TIMEOUT",
    "PersistentV2ProcessRunner",
    "V2ExecutionError",
    "emit_v2_progress",
]

ERROR_CODE_START_FAILED = "execution_process_start_failed"
ERROR_CODE_TIMEOUT = "execution_timeout"
ERROR_CODE_CRASHED = "execution_process_crashed"
ERROR_CODE_EXECUTION_FAILED = "pipeline_execution_failed"

_POLL_INTERVAL_SECONDS = 0.25
_TERMINATE_GRACE_SECONDS = 2.0
_JOIN_TIMEOUT_SECONDS = 5.0
_SHUTDOWN_JOIN_SECONDS = 2.0


class V2ExecutionError(Exception):
    """child 执行层错误,code 直接映射 TaskError.code(普通字符串合同)。"""

    def __init__(self, error_code: str, message: str) -> None:
        super().__init__(f"{error_code}: {message}")
        self.error_code = error_code
        self.message = message


# ---------------------------------------------------------------------------
# child 侧
# ---------------------------------------------------------------------------

def _setupParentDeathSignal() -> None:
    """Linux:PR_SET_PDEATHSIG=SIGKILL + 二次校验父 PID。

    设置失败或父进程已更换时立即退出——child 不允许在无父死亡保护下运行。
    非 Linux 平台为 no-op(Windows 开发环境跳过,生产可靠性目标只要求 Linux)。
    """
    if sys.platform != "linux":
        return
    libc = ctypes.CDLL("libc.so.6", use_errno=True)
    PR_SET_PDEATHSIG = 1
    expected_parent_pid = os.getppid()
    if libc.prctl(PR_SET_PDEATHSIG, signal.SIGKILL) != 0:
        os._exit(70)
    if os.getppid() != expected_parent_pid:
        # 父进程恰好死在设置 PDEATHSIG 之前:主动退出
        os._exit(71)


_CHILD_SEND_LOCK = threading.Lock()
_CHILD_ACTIVE_PROGRESS: tuple[Connection, Any] | None = None


def emit_v2_progress(message: str) -> None:
    """在 V2 child 执行期间向父进程回传一条轻量进度消息（线程安全、吞掉所有异常）。"""
    if not message:
        return
    with _CHILD_SEND_LOCK:
        active = _CHILD_ACTIVE_PROGRESS
        if active is None:
            return
        conn, request_id = active
        try:
            conn.send({
                "type": "progress",
                "request_id": request_id,
                "message": str(message),
            })
        except Exception:
            pass


def _reclaimChildMemory() -> None:
    """在子进程每完成一张卡后主动回收 Python 对象并归还 glibc 堆内存给操作系统。"""
    try:
        gc.collect()
    except Exception:
        pass
    if sys.platform == "linux":
        try:
            ctypes.CDLL("libc.so.6").malloc_trim(0)
        except Exception:
            pass


def _childMain(
    parent_conn: Connection,
    build_task: Callable[[], Callable[[dict[str, Any]], dict[str, Any]]],
) -> None:
    """child 主循环:READY → 串行 RUN → (PROGRESS*) → SUCCESS/FAILURE;EOF 即退出。"""
    global _CHILD_ACTIVE_PROGRESS
    _setupParentDeathSignal()
    try:
        task = build_task()
    except BaseException:  # noqa: BLE001 - 工厂失败必须转为 start_failed 消息,child 不无声死亡
        traceback.print_exc()
        parent_conn.send({
            "type": "start_failed",
            "message": "child build_task() raised",
        })
        return
    parent_conn.send({"type": "ready", "pid": os.getpid()})
    while True:
        try:
            message = parent_conn.recv()
        except (EOFError, OSError):
            return
        if not isinstance(message, dict) or message.get("type") != "run":
            return
        request_id = message.get("request_id")
        with _CHILD_SEND_LOCK:
            _CHILD_ACTIVE_PROGRESS = (parent_conn, request_id)
        try:
            result = task(message.get("payload") or {})
        except Exception as exc:  # noqa: BLE001 - 业务异常转 IPC 消息,child 不死
            traceback.print_exc()
            with _CHILD_SEND_LOCK:
                _CHILD_ACTIVE_PROGRESS = None
                parent_conn.send({
                    "type": "failure",
                    "request_id": request_id,
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                })
        else:
            with _CHILD_SEND_LOCK:
                _CHILD_ACTIVE_PROGRESS = None
                parent_conn.send({
                    "type": "success",
                    "request_id": request_id,
                    "result": result,
                })
            del result
        _reclaimChildMemory()


# ---------------------------------------------------------------------------
# parent 侧
# ---------------------------------------------------------------------------

class PersistentV2ProcessRunner:
    """长期 V2 execution process 的生命周期管理者。

    使用约定(与 worker 串行合同一致):同一时刻至多一个 run() 在执行。
    所有阻塞操作(spawn/等待/强杀/回收)都发生在专用 executor 线程,
    event loop 只做提交与结果回传。
    """

    def __init__(
        self,
        *,
        build_task: Callable[[], Callable[[dict[str, Any]], dict[str, Any]]],
        execution_timeout_seconds: float = 600.0,
        cold_start_seconds: float = 13.0,
        ready_timeout_seconds: float = 30.0,
        idle_exit_seconds: float | None = None,
    ) -> None:
        self._build_task = build_task
        self._execution_timeout_seconds = float(execution_timeout_seconds)
        self._cold_start_seconds = float(cold_start_seconds)
        self._ready_timeout_seconds = float(ready_timeout_seconds)
        self._idle_exit_seconds = (
            _DEFAULT_IDLE_EXIT_SECONDS
            if idle_exit_seconds is None
            else max(0.0, float(idle_exit_seconds))
        )
        self._mp = multiprocessing.get_context("spawn")
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="v2-runner")
        self._lifecycle_lock = threading.Lock()  # 保护 _process/_conn/状态/_idle_timer
        self._run_lock = threading.Lock()  # 串行合同:同时至多一个 RUN
        self._process: BaseProcess | None = None
        self._conn: Connection | None = None
        self._idle_timer: threading.Timer | None = None
        self._cold_start_until = 0.0
        self._closed = False

    # -- 公开 API ----------------------------------------------------------

    async def start(self) -> None:
        """启动 child 并完成 READY handshake;失败抛 V2ExecutionError。"""
        await asyncio.get_running_loop().run_in_executor(
            self._executor, self._startChild
        )

    async def run(
        self,
        request_id: str,
        payload: dict[str, Any],
        *,
        alive_check: Callable[[], None] | None = None,
        on_progress: Callable[[str], None] | None = None,
    ) -> dict[str, Any]:
        """串行执行一次任务,返回 child 的 result dict。

        普通 pipeline failure / timeout / crash / start 失败抛 V2ExecutionError;
        async 取消会强杀 child 后再传播 CancelledError。

        alive_check(冻结方案第十/十七节):执行等待循环每 0.25s 调用一次,
        通常传 LeaseHeartbeat.assertAlive;抛错视为 ownership/lease 丢失——
        立即强杀 child、重建 idle child,然后原样向上传播该异常
        (调用方据此不再写任何 Mongo 终态)。
        """
        if self._closed:
            raise RuntimeError("runner is closed")
        cancel_event = threading.Event()
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(
            self._executor,
            lambda: self._runBlocking(
                request_id, payload, cancel_event, alive_check, on_progress
            ),
        )
        try:
            return await future
        except asyncio.CancelledError:
            cancel_event.set()
            # 等待执行线程完成强杀与回收,不留孤儿 child
            while not future.done():
                try:
                    await asyncio.shield(future)
                except asyncio.CancelledError:
                    continue
                except V2ExecutionError:
                    break
            raise

    async def close(self) -> None:
        """幂等收尾:idle child 优雅退出;执行中或未及时退出则强杀。

        正常路径不抛异常;仅当 child 拒绝 SIGKILL 这种不可恢复情况才向上抛。
        """
        await asyncio.get_running_loop().run_in_executor(
            self._executor, self._shutdownLocked
        )

    # -- 内部:生命周期(在 executor 线程执行,持 _lifecycle_lock) -------

    def _cancelIdleTimerUnderLock(self) -> None:
        timer = self._idle_timer
        self._idle_timer = None
        if timer is not None:
            timer.cancel()

    def _scheduleIdleTimerUnderLock(self) -> None:
        self._cancelIdleTimerUnderLock()
        if self._closed or self._process is None or self._idle_exit_seconds <= 0:
            return
        timer = threading.Timer(self._idle_exit_seconds, self._reapIfIdle)
        timer.daemon = True
        timer.name = "v2-child-idle-reaper"
        self._idle_timer = timer
        timer.start()

    def _reapIfIdle(self) -> None:
        """空闲超时回收 child：仅在无活跃 run() 时优雅关闭 pipe 退出，避免与下发竞争。"""
        if not self._run_lock.acquire(blocking=False):
            return
        try:
            with self._lifecycle_lock:
                self._idle_timer = None
                if self._closed or self._process is None:
                    return
                process, conn = self._process, self._conn
                self._process = None
                self._conn = None
                pid = process.pid
                if conn is not None:
                    try:
                        conn.close()
                    except (OSError, ValueError):
                        pass
                try:
                    process.join(_SHUTDOWN_JOIN_SECONDS)
                except (OSError, ValueError):
                    pass
                if process.is_alive():
                    self._reapUnderLock(process, None, force=True)
                else:
                    try:
                        process.close()
                    except (OSError, ValueError, AssertionError):
                        pass
                _LOGGER.info(
                    "[M4] 子进程 pid=%s 空闲超过 %.0fs，已优雅回收以释放内存（新任务到达时自动重启）",
                    pid,
                    self._idle_exit_seconds,
                )
        finally:
            self._run_lock.release()

    def _startChild(self) -> None:
        with self._lifecycle_lock:
            self._startChildUnderLock()
            self._scheduleIdleTimerUnderLock()

    def _startChildUnderLock(self) -> None:
        if self._closed:
            raise V2ExecutionError(ERROR_CODE_START_FAILED, "runner is closed")
        self._cancelIdleTimerUnderLock()
        parent_conn, child_conn = self._mp.Pipe(duplex=True)
        process = self._mp.Process(
            target=_childMain,
            args=(child_conn, self._build_task),
            daemon=False,
        )
        # spawn 会继承父进程当前环境变量：临时注入 MALLOC_ARENA_MAX 限制子进程 glibc arena 膨胀，
        # 启动完立即恢复父进程环境，不影响宿主其他组件。
        prev_arena = os.environ.get("MALLOC_ARENA_MAX")
        injected_arena = bool(_CHILD_MALLOC_ARENA_MAX) and prev_arena is None
        if injected_arena:
            os.environ["MALLOC_ARENA_MAX"] = _CHILD_MALLOC_ARENA_MAX
        try:
            process.start()
        finally:
            if injected_arena:
                os.environ.pop("MALLOC_ARENA_MAX", None)
        child_conn.close()  # 父端只持有 parent_conn
        deadline = time.monotonic() + self._ready_timeout_seconds
        try:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise V2ExecutionError(
                        ERROR_CODE_START_FAILED, "ready handshake timeout"
                    )
                try:
                    ready = parent_conn.poll(remaining)
                except OSError:
                    # Windows:对端进程死亡时 poll 抛 BrokenPipeError
                    raise V2ExecutionError(
                        ERROR_CODE_START_FAILED,
                        f"child pipe broken before READY (pid={process.pid})",
                    ) from None
                if ready:
                    message = parent_conn.recv()
                    if isinstance(message, dict) and message.get("type") == "ready":
                        break
                    if (
                        isinstance(message, dict)
                        and message.get("type") == "start_failed"
                    ):
                        raise V2ExecutionError(
                            ERROR_CODE_START_FAILED,
                            str(message.get("message") or "child start_failed"),
                        )
                    raise V2ExecutionError(
                        ERROR_CODE_START_FAILED,
                        f"unexpected handshake message: {message!r}",
                    )
                if not process.is_alive():
                    raise V2ExecutionError(
                        ERROR_CODE_START_FAILED,
                        f"child exited before READY (exitcode={process.exitcode})",
                    )
        except BaseException:
            try:
                self._reapUnderLock(process, parent_conn, force=True)
            except V2ExecutionError:
                pass  # 清理失败不掩盖原始 start 失败
            raise
        self._process = process
        self._conn = parent_conn
        self._cold_start_until = time.monotonic() + self._cold_start_seconds

    def _reapUnderLock(
        self,
        process: BaseProcess | None,
        conn: Connection | None,
        *,
        force: bool,
    ) -> None:
        """terminate → 宽限 → kill → join;随后丢弃 Pipe(强杀后不复用)。"""
        if process is not None:
            if force or process.is_alive():
                try:
                    process.terminate()
                except (OSError, ValueError):
                    pass
                grace_deadline = time.monotonic() + _TERMINATE_GRACE_SECONDS
                while process.is_alive() and time.monotonic() < grace_deadline:
                    time.sleep(_POLL_INTERVAL_SECONDS)
                if process.is_alive():
                    try:
                        process.kill()
                    except (OSError, ValueError):
                        pass
            try:
                process.join(_JOIN_TIMEOUT_SECONDS)
            except (OSError, ValueError):
                pass
            if process.is_alive():
                raise V2ExecutionError(
                    ERROR_CODE_CRASHED,
                    f"child pid={process.pid} refused SIGKILL and join",
                )
            try:
                process.close()
            except (OSError, ValueError, AssertionError):
                pass
        if conn is not None:
            try:
                conn.close()
            except (OSError, ValueError):
                pass

    def _discardChildUnderLock(self, *, force: bool) -> None:
        """杀掉并回收当前 child(若有);pipe 永久丢弃。"""
        self._cancelIdleTimerUnderLock()
        process, conn = self._process, self._conn
        self._process = None
        self._conn = None
        self._reapUnderLock(process, conn, force=force)

    def _rebuildForUntrustedState(self) -> None:
        """不可信状态:强杀旧 child,立即启动全新 child。

        重建失败时不向上覆盖本次执行错误——保持无 child,
        下一次 run() 会重试启动。
        """
        with self._lifecycle_lock:
            self._discardChildUnderLock(force=True)
            try:
                self._startChildUnderLock()
            except V2ExecutionError:
                pass

    def _shutdownLocked(self) -> None:
        with self._lifecycle_lock:
            if self._closed:
                return
            self._closed = True
            self._cancelIdleTimerUnderLock()
            process, conn = self._process, self._conn
            self._process = None
            self._conn = None
            if process is None:
                return
            if conn is not None:
                # idle child:父端关闭 → child recv EOF → 自然退出
                try:
                    conn.close()
                except (OSError, ValueError):
                    pass
            try:
                process.join(_SHUTDOWN_JOIN_SECONDS)
            except (OSError, ValueError):
                pass
            if process.is_alive():
                # 正在执行或未及时退出:强杀,不伪造状态
                self._reapUnderLock(process, None, force=True)

    # -- 内部:一次任务执行(在 executor 线程执行) -----------------------

    def _runBlocking(
        self,
        request_id: str,
        payload: dict[str, Any],
        cancel_event: threading.Event,
        alive_check: Callable[[], None] | None = None,
        on_progress: Callable[[str], None] | None = None,
    ) -> dict[str, Any]:
        if not self._run_lock.acquire(blocking=False):
            raise RuntimeError("another run is in progress (serial contract)")
        try:
            with self._lifecycle_lock:
                self._cancelIdleTimerUnderLock()
            if alive_check is not None:
                alive_check()  # 下发前先确认 ownership 仍有效
            with self._lifecycle_lock:
                if self._process is None:
                    self._startChildUnderLock()
            # cold-start gate:新 child 创建后前 cold_start_seconds 不下发 RUN
            delay = self._cold_start_until - time.monotonic()
            while delay > 0:
                if cancel_event.is_set():
                    raise asyncio.CancelledError()
                if alive_check is not None:
                    alive_check()
                time.sleep(min(delay, _POLL_INTERVAL_SECONDS))
                delay = self._cold_start_until - time.monotonic()
            dispatch_pipe_error: OSError | None = None
            with self._lifecycle_lock:
                conn = self._conn
                process = self._process
                if conn is None or process is None:
                    raise V2ExecutionError(
                        ERROR_CODE_START_FAILED,
                        "child disappeared before dispatch",
                    )
                try:
                    conn.send({
                        "type": "run",
                        "request_id": request_id,
                        "payload": payload,
                    })
                except OSError as exc:
                    dispatch_pipe_error = exc
            if dispatch_pipe_error is not None:
                # 出锁后再处理不可信状态(避免锁内重入)。
                # rebuild 会 close 旧 Process 对象,属性须先缓存。
                failed_pid = process.pid
                self._rebuildForUntrustedState()
                raise V2ExecutionError(
                    ERROR_CODE_CRASHED,
                    f"child pipe broken at dispatch (pid={failed_pid})",
                ) from None
            # 缓存 pid/exitcode:强杀回收后 Process 对象会被 close,
            # 异常消息里不允许再访问已 close 对象的属性。
            child_pid = process.pid
            deadline = time.monotonic() + self._execution_timeout_seconds
            while True:
                if cancel_event.is_set():
                    self._rebuildForUntrustedState()
                    raise asyncio.CancelledError()
                if alive_check is not None:
                    try:
                        alive_check()
                    except BaseException:
                        # ownership / lease 丢失(冻结方案十七):
                        # 立即强杀 child、重建 idle child,原样传播调用方异常
                        self._rebuildForUntrustedState()
                        raise
                try:
                    has_message = conn.poll(0)
                except OSError:
                    # Windows:child 死亡时 poll 抛 BrokenPipeError
                    self._rebuildForUntrustedState()
                    raise V2ExecutionError(
                        ERROR_CODE_CRASHED,
                        f"child pipe broken during run (pid={child_pid})",
                    ) from None
                if has_message:
                    try:
                        message = conn.recv()
                    except (EOFError, OSError):
                        self._rebuildForUntrustedState()
                        raise V2ExecutionError(
                            ERROR_CODE_CRASHED,
                            f"child pipe closed before reply (pid={child_pid})",
                        ) from None
                    if (
                        isinstance(message, dict)
                        and message.get("type") == "progress"
                        and message.get("request_id") == request_id
                    ):
                        if on_progress is not None:
                            try:
                                on_progress(str(message.get("message") or ""))
                            except Exception:
                                pass
                        continue
                    return self._interpretMessage(request_id, message)
                if not process.is_alive():
                    exitcode = process.exitcode
                    self._rebuildForUntrustedState()
                    raise V2ExecutionError(
                        ERROR_CODE_CRASHED,
                        f"child pid={child_pid} exited during run "
                        f"(exitcode={exitcode})",
                    )
                if time.monotonic() >= deadline:
                    self._rebuildForUntrustedState()
                    raise V2ExecutionError(
                        ERROR_CODE_TIMEOUT,
                        f"execution exceeded {self._execution_timeout_seconds}s",
                    )
                time.sleep(_POLL_INTERVAL_SECONDS)
        finally:
            with self._lifecycle_lock:
                self._scheduleIdleTimerUnderLock()
            self._run_lock.release()

    def _interpretMessage(
        self,
        request_id: str,
        message: Any,
    ) -> dict[str, Any]:
        if not isinstance(message, dict) or message.get("request_id") != request_id:
            self._rebuildForUntrustedState()
            raise V2ExecutionError(
                ERROR_CODE_EXECUTION_FAILED,
                f"protocol mismatch: expected reply for {request_id!r}, "
                f"got {message!r}",
            )
        kind = message.get("type")
        if kind == "success":
            result = message.get("result")
            return result if isinstance(result, dict) else {}
        if kind == "failure":
            # 普通 pipeline failure:进程保留,复用
            raise V2ExecutionError(
                ERROR_CODE_EXECUTION_FAILED,
                f"{message.get('error_type')}: {message.get('message')}",
            )
        self._rebuildForUntrustedState()
        raise V2ExecutionError(
            ERROR_CODE_EXECUTION_FAILED,
            f"unexpected message type: {message!r}",
        )
