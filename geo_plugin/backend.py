# -*- coding: utf-8 -*-
"""
工具到 run_api.py 现有接口函数的适配：MCP 工具在进程内直接调用这些函数，
不走 HTTP、不复制业务逻辑——提交任务的查重、复用、方向拆分、停止任务的回收，全部沿用原来的代码。
"""
import json
from typing import Any, Dict, Optional

from fastapi import HTTPException
from starlette.responses import Response

from geo_plugin.mcp_protocol import ToolError


def unwrap(result: Any) -> Any:
    """接口函数有的返回 dict，有的返回 JSONResponse；统一成 dict。"""
    if isinstance(result, Response):
        try:
            data = json.loads(result.body)
        except (ValueError, TypeError):
            data = {"raw": result.body.decode("utf-8", "replace") if isinstance(result.body, bytes) else str(result.body)}
        if isinstance(data, dict):
            data.setdefault("code", result.status_code)
        return data
    return result


def failed(result: Any) -> bool:
    if not isinstance(result, dict):
        return False
    code = result.get("code")
    return result.get("status") == "error" or (isinstance(code, int) and code >= 400)


def raise_if_failed(result: Any, default_code: str = "request_failed") -> Any:
    if failed(result):
        code = result.get("code")
        raise ToolError(f"http_{code}" if isinstance(code, int) else default_code,
                        str(result.get("message") or result.get("msg") or "接口返回失败"),
                        {k: v for k, v in result.items() if k not in ("message", "msg")} or None)
    return result


class RunApiBackend:
    """module：已经导入的 run_api 模块（install_geo_plugin 传进来）。"""

    def __init__(self, module: Any):
        self.m = module

    def _call(self, fn, *args, **kwargs) -> Any:
        try:
            return unwrap(fn(*args, **kwargs))
        except HTTPException as error:
            raise ToolError(f"http_{error.status_code}", str(error.detail))

    def submit(self, user_id: str, payload: Dict[str, Any]) -> Any:
        try:
            request = self.m.SubmitTaskRequest(**payload)
        except Exception as error:  # noqa: BLE001 pydantic 校验错误
            raise ToolError("invalid", f"提交参数不合格：{error}")
        return self._call(self.m.submit_search_task, request, user_id)

    def task_status(self, task_id: str) -> Any:
        return self._call(self.m.get_task_status_api, task_id)

    def my_tasks(self, user_id: str, limit: int) -> Any:
        return self._call(self.m.get_running_tasks, limit=limit, user_id=user_id)

    def list_cards(self, card_batch_id: str) -> Any:
        return self._call(self.m.get_card_list, card_batch_id)

    def get_card(self, card_id: int, request: Any) -> Any:
        return self._call(self.m.get_card_content, card_id, request)

    def stop(self, user_id: str, task_id: str) -> Any:
        return self._call(self.m.stop_task, self.m.StopTaskRequest(task_id=task_id), user_id)

    def regenerate(self, evidence_id: str, evidence_focus: Optional[str], task_name: Optional[str]) -> Any:
        request = self.m.ProcessBatchRequest(card_id=evidence_id, evidence_focus=evidence_focus, task_name=task_name)
        return self._call(self.m.process_batch, request)

    def trace(self, task_id: str) -> Any:
        return self._call(self.m.get_task_trace, task_id)
