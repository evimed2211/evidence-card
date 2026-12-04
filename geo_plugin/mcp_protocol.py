# -*- coding: utf-8 -*-
"""
MCP（Model Context Protocol）的最小服务端：JSON-RPC 2.0，按 2025 版握手（initialize）。

新版客户端（DSH 0.2 用的 @modelcontextprotocol/client 2.x）会先发 2026-07-28 协议的 server/discover 探测；
这里对不认识的方法回「方法不存在」(-32601)，HTTP 层再回 400，客户端据此回退到 initialize 握手——
这是 SDK 规定的兼容路径（与证据卡片插件的做法一致）。
"""
import json
from typing import Any, Awaitable, Callable, Dict, List, Optional

SUPPORTED_PROTOCOL_VERSIONS = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"]
PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602


class ToolError(Exception):
    """工具层的失败（参数不对、任务不存在、后端报错）：作为工具结果返回给模型，让它看到原因后改正。"""

    def __init__(self, code: str, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details


class Tool:
    def __init__(self, name: str, title: str, description: str, input_schema: Dict[str, Any],
                 run: Callable[[Dict[str, Any], Any], Awaitable[Any]], read_only: bool = False):
        self.name, self.title, self.description = name, title, description
        self.input_schema, self.run, self.read_only = input_schema, run, read_only

    def listing(self) -> Dict[str, Any]:
        item = {"name": self.name, "title": self.title, "description": self.description, "inputSchema": self.input_schema}
        if self.read_only:
            item["annotations"] = {"readOnlyHint": True}
        return item


def _reply(id_: Any, result: Any) -> Dict[str, Any]:
    return {"jsonrpc": "2.0", "id": id_, "result": result}


def _fail(id_: Any, code: int, message: str) -> Dict[str, Any]:
    return {"jsonrpc": "2.0", "id": id_, "error": {"code": code, "message": message}}


def _text_result(data: Any, is_error: bool = False) -> Dict[str, Any]:
    result = {"content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False, indent=1, default=str)}]}
    if is_error:
        result["isError"] = True
    return result


class McpServer:
    def __init__(self, *, name: str, title: str, version: str, instructions: str, tools: List[Tool]):
        self.name, self.title, self.version, self.instructions = name, title, version, instructions
        self.tools = {tool.name: tool for tool in tools}

    async def handle(self, message: Any, ctx: Any) -> Optional[Dict[str, Any]]:
        """处理一条消息；通知（没有 id）返回 None。"""
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0" or not isinstance(message.get("method"), str):
            if isinstance(message, dict) and "method" not in message and ("result" in message or "error" in message):
                return None  # 客户端对我们的回复；本服务不发请求
            return _fail(message.get("id") if isinstance(message, dict) else None, INVALID_REQUEST, "Invalid JSON-RPC request")
        if "id" not in message:
            return None  # notifications/initialized 等
        id_, method, params = message["id"], message["method"], message.get("params") or {}
        if method == "initialize":
            requested = params.get("protocolVersion") if isinstance(params, dict) else None
            version = requested if requested in SUPPORTED_PROTOCOL_VERSIONS else SUPPORTED_PROTOCOL_VERSIONS[0]
            return _reply(id_, {"protocolVersion": version, "capabilities": {"tools": {"listChanged": False}},
                                "serverInfo": {"name": self.name, "title": self.title, "version": self.version},
                                "instructions": self.instructions})
        if method == "ping":
            return _reply(id_, {})
        if method == "tools/list":
            return _reply(id_, {"tools": [tool.listing() for tool in self.tools.values()]})
        if method == "tools/call":
            tool = self.tools.get(params.get("name") if isinstance(params, dict) else None)
            if not tool:
                return _fail(id_, INVALID_PARAMS, f"Unknown tool: {params.get('name') if isinstance(params, dict) else None}")
            args = params.get("arguments") or {}
            if not isinstance(args, dict):
                return _fail(id_, INVALID_PARAMS, "Tool arguments must be an object")
            try:
                return _reply(id_, _text_result(await tool.run(args, ctx)))
            except ToolError as error:
                body = {"error": {"code": error.code, "message": error.message, **({"details": error.details} if error.details else {})}}
                return _reply(id_, _text_result(body, is_error=True))
            except Exception as error:  # noqa: BLE001 任何异常都告诉模型，不让连接断掉
                return _reply(id_, _text_result({"error": {"code": "internal_error", "message": str(error)}}, is_error=True))
        return _fail(id_, METHOD_NOT_FOUND, f"Method not found: {method}")
