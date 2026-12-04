# -*- coding: utf-8 -*-
"""
instance_lock.py —— run_api 单实例保护

为什么需要：
  uvicorn 是先执行 lifespan 启动（起 worker、做启动恢复），再去绑定端口。
  旧进程还在跑时再启动一个新的，新进程会先把「处理中的素材」全部回滚、起一批 worker，
  然后才发现端口被占用退出，退出时又执行一遍全局回滚 —— 会干扰正在跑的旧进程。

做法（在 run_api.py 入口、加载任何业务代码之前调用）：
  1. 对项目根目录的 .run_api.lock 加 flock 排他锁，拿不到说明已有 run_api 在运行，直接退出；
     锁随进程存活，进程退出（包括被 kill -9）时系统自动释放，不会残留；
  2. 再试绑一下端口，被别的程序占用也直接退出，并提示怎么查是谁占的。
本模块只依赖标准库，保证入口足够轻。
"""

import os
import socket

try:
    import fcntl
except ImportError:  # Windows 开发环境没有 fcntl，跳过加锁
    fcntl = None

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOCK_PATH = os.path.join(_PROJECT_ROOT, ".run_api.lock")
_lock_fd = None


def _read_lock_pid() -> str:
    try:
        with open(LOCK_PATH, "r") as f:
            return f.read().strip() or "未知"
    except OSError:
        return "未知"


def _port_free(host: str, port: int) -> bool:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((host or "0.0.0.0", int(port)))
        return True
    except OSError:
        return False
    finally:
        s.close()


def acquire_instance_lock(port=None, host: str = "0.0.0.0"):
    """
    :return: (是否成功, 失败原因)。本进程已持有锁时直接返回 (True, "")。
    """
    global _lock_fd
    if _lock_fd is not None:
        return True, ""

    if fcntl is not None:
        fd = os.open(LOCK_PATH, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            pid = _read_lock_pid()
            return False, (f"已有 run_api 在运行（pid={pid}），本次不启动。"
                           f"需要重启请先停止旧进程：kill {pid}（等它打印「进程正常退出」后再启动）")
        os.ftruncate(fd, 0)
        os.write(fd, str(os.getpid()).encode())
        _lock_fd = fd

    if port and not _port_free(host, port):
        release_instance_lock()
        return False, (f"端口 {port} 已被其他进程占用，本次不启动。"
                       f"查看占用者：ss -lntp | grep :{port}  或  ps -ef | grep run_api | grep -v grep")
    return True, ""


def release_instance_lock() -> None:
    global _lock_fd
    if _lock_fd is None:
        return
    try:
        if fcntl is not None:
            fcntl.flock(_lock_fd, fcntl.LOCK_UN)
        os.close(_lock_fd)
    except OSError:
        pass
    _lock_fd = None
