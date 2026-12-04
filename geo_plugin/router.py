# -*- coding: utf-8 -*-
"""
install_geo_plugin(app, run_api 模块)：在现有的 FastAPI 应用上挂「GEO 内容生成」插件。

  POST /mcp     MCP Streamable HTTP（无会话、直接 JSON 回复），要求 Authorization: Bearer <插件 API key>
  中间件        GEO_API_AUTH_ENABLED=true 时给 /api/* 加认证（默认不加，线上行为不变）

环境变量：
  GEO_MCP_ENABLED          是否挂 /mcp，默认 true
  GEO_API_KEYS_FILE        插件 API key 文件，默认 secrets/geo_api_keys.txt
  GEO_API_AUTH_ENABLED     给 /api/* 加认证，默认 false
  GEO_API_AUTH_EXEMPT_PATHS  认证豁免路径，逗号分隔，默认 /api/card/asset
"""
import json
import os
from typing import Any, Callable, Dict, Optional, Tuple

from fastapi import FastAPI, Request
from starlette.middleware import Middleware
from starlette.responses import JSONResponse, Response

from geo_plugin import __version__
from geo_plugin.api_keys import ApiKeyFile, user_from_authorization
from geo_plugin.auth import GeoAuthMiddleware, auth_enabled
from geo_plugin.backend import RunApiBackend
from geo_plugin.instructions import INSTRUCTIONS
from geo_plugin.mcp_protocol import METHOD_NOT_FOUND, PARSE_ERROR, McpServer
from geo_plugin.tools import TOOLS, ToolContext

MCP_SERVER = McpServer(name="geo-content", title="GEO 内容生成", version=__version__, instructions=INSTRUCTIONS, tools=TOOLS)
MAX_BODY_BYTES = 2 * 1024 * 1024


def _mcp_enabled() -> bool:
    return os.getenv("GEO_MCP_ENABLED", "true").strip().lower() not in ("0", "false", "no", "off")


def install_geo_plugin(app: FastAPI, module: Any, *, backend: Any = None, keys: Optional[ApiKeyFile] = None,
                       store_factory: Optional[Callable[[], Any]] = None,
                       presets_and_limit: Optional[Callable[[], Tuple[Dict[str, Dict[str, Any]], int]]] = None,
                       token_resolver: Optional[Callable] = None,
                       enable_auth: Optional[bool] = None,
                       enable_mcp: Optional[bool] = None) -> None:
    """后面几个参数只给测试用；正式运行只传 app 和 run_api 模块。"""
    from loggers import logger

    backend = backend or RunApiBackend(module)
    if store_factory is None:
        from geo_plugin.direction_store import get_store as store_factory  # noqa: N806
    if presets_and_limit is None:
        from geo_plugin.direction_store import presets_and_limit  # noqa: F811

    if enable_auth if enable_auth is not None else auth_enabled():
        if token_resolver is None:
            from config import AUTH_ALLOW_REDIS_TOKEN
            if AUTH_ALLOW_REDIS_TOKEN:
                from services.auth import user_id_from_token as token_resolver  # noqa: N806
        # 加在 CORS 中间件里面：401 也带上跨域头，浏览器能看到真正的错误
        app.user_middleware.append(Middleware(GeoAuthMiddleware, keys=keys, token_resolver=token_resolver))
        mode_desc = "本地 API Key 或外部 token" if token_resolver else "本地 API Key"
        logger.info(f"[GEO插件] 已开启 /api/* {mode_desc} 认证")

    if not (enable_mcp if enable_mcp is not None else _mcp_enabled()):
        logger.info("[GEO插件] GEO_MCP_ENABLED=false，未挂 /mcp")
        return

    @app.api_route("/mcp", methods=["GET", "POST", "DELETE"], include_in_schema=False)
    async def mcp_endpoint(request: Request) -> Response:
        if request.method != "POST":
            return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32000, "message": "Method not allowed: POST only"}},
                                status_code=405, headers={"allow": "POST"})
        key_user = user_from_authorization(request.headers.get("authorization"), keys)
        if not key_user:
            return JSONResponse({"jsonrpc": "2.0", "id": None,
                                 "error": {"code": -32001, "message": "Unauthorized: send Authorization: Bearer <GEO plugin API key>"}},
                                status_code=401, headers={"www-authenticate": 'Bearer realm="geo-content"'})
        raw = await request.body()
        if len(raw) > MAX_BODY_BYTES:
            return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Request too large"}}, status_code=413)
        try:
            payload = json.loads(raw.decode("utf-8") or "null")
        except (ValueError, UnicodeDecodeError):
            return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": PARSE_ERROR, "message": "Parse error"}}, status_code=400)
        ctx = ToolContext(user_id=key_user["user_id"], backend=backend, request=request,
                          store=store_factory, presets_and_limit=presets_and_limit)
        messages = payload if isinstance(payload, list) else [payload]
        replies = [reply for reply in [await MCP_SERVER.handle(message, ctx) for message in messages] if reply]
        if not replies:
            return Response(status_code=202)
        if not isinstance(payload, list):
            reply = replies[0]
            # 新版客户端的 server/discover 探测：4xx + 方法不存在 = 旧版服务器，SDK 回退到 initialize
            status = 400 if (reply.get("error") or {}).get("code") == METHOD_NOT_FOUND else 200
            return JSONResponse(reply, status_code=status)
        return JSONResponse(replies)

    logger.info(f"[GEO插件] 已挂 /mcp（{len(TOOLS)} 个工具），需要插件 API key")
