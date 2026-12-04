"""ECAC V2 公共 TCP keepalive 工具。

背景（2026-09 实测）：服务器出口 NAT/防火墙会回收约 40s 无数据往来的 TCP 连接，
且不通知两端。非流式请求（DeepSeek 长生成、Qwen 图像生成开启 enable_thinking /
prompt_extend）在服务端处理期间连接上没有任何数据，耗时一旦超过 ~40s，
响应就永远收不到，只能等到 read timeout（requests 表现为 ReadTimeout，
openai/httpx 表现为 APITimeoutError）。
开启 TCP keepalive：连接空闲 10s 后每 10s 发一个保活包，连接不会被当成空闲回收。
"""

from __future__ import annotations

import socket

import httpx
from requests.adapters import HTTPAdapter
from urllib3.connection import HTTPConnection


def keepalive_socket_options() -> list[tuple[int, int, int]]:
    opts = [(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)]
    if hasattr(socket, "TCP_KEEPIDLE"):  # Linux
        opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 10))
    elif hasattr(socket, "TCP_KEEPALIVE"):  # macOS
        opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPALIVE, 10))
    if hasattr(socket, "TCP_KEEPINTVL"):
        opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 10))
    if hasattr(socket, "TCP_KEEPCNT"):
        opts.append((socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 6))
    return opts


class KeepAliveHTTPAdapter(HTTPAdapter):
    """requests 适配器：在 urllib3 默认 socket 选项（TCP_NODELAY）基础上追加 keepalive。"""

    def init_poolmanager(self, connections, maxsize, block=False, **pool_kwargs):
        pool_kwargs["socket_options"] = (
            list(HTTPConnection.default_socket_options) + keepalive_socket_options()
        )
        super().init_poolmanager(connections, maxsize, block=block, **pool_kwargs)


def keepalive_httpx_transport(**kwargs) -> httpx.HTTPTransport:
    """httpx 同步 transport（带 keepalive），其余参数透传，如 retries=0。"""
    return httpx.HTTPTransport(socket_options=keepalive_socket_options(), **kwargs)
