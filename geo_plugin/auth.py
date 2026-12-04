# -*- coding: utf-8 -*-
# 可选全局 API Key 鉴权（开启 AUTH_ALLOW_REDIS_TOKEN 时可同时兼容外部 token），豁免路径由环境变量指定。
import json
import os
from typing import Awaitable, Callable, Iterable, List, Optional

from geo_plugin.api_keys import ApiKeyFile, user_from_authorization


def auth_enabled() -> bool:
    return os.getenv("GEO_API_AUTH_ENABLED", "").strip().lower() in ("1", "true", "yes", "on")


def exempt_paths() -> List[str]:
    raw = os.getenv("GEO_API_AUTH_EXEMPT_PATHS")
    if raw is None:
        raw = "/api/card/asset"
    return [p.strip() for p in raw.split(",") if p.strip()]


class GeoAuthMiddleware:
    """纯 ASGI 中间件（不缓冲请求体，对流式响应无影响）。"""

    def __init__(self, app, *, keys: Optional[ApiKeyFile] = None,
                 token_resolver: Optional[Callable[[str], Awaitable[Optional[str]]]] = None,
                 protected_prefix: str = "/api/", exempt: Optional[Iterable[str]] = None):
        self.app = app
        self.keys = keys
        self.token_resolver = token_resolver
        self.protected_prefix = protected_prefix
        self.exempt = list(exempt if exempt is not None else exempt_paths())

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("method") == "OPTIONS":
            return await self.app(scope, receive, send)
        path = scope.get("path") or ""
        if not path.startswith(self.protected_prefix) or any(path == p or path.startswith(p.rstrip("/") + "/") for p in self.exempt):
            return await self.app(scope, receive, send)
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers") or []}
        if user_from_authorization(headers.get("authorization"), self.keys):
            return await self.app(scope, receive, send)
        token = headers.get("token")
        if token and self.token_resolver and await self.token_resolver(token):
            return await self.app(scope, receive, send)
        msg = (
            "接口已开启认证：请带 Authorization: Bearer <本地 API Key>，或有效的 token 请求头"
            if self.token_resolver
            else "接口已开启认证：请带 Authorization: Bearer <本地 API Key>"
        )
        body = json.dumps({"code": 401, "status": "error", "message": msg}, ensure_ascii=False).encode("utf-8")
        await send({"type": "http.response.start", "status": 401,
                    "headers": [(b"content-type", b"application/json; charset=utf-8"),
                                (b"content-length", str(len(body)).encode()),
                                (b"www-authenticate", b'Bearer realm="geo-content"')]})
        await send({"type": "http.response.body", "body": body})
