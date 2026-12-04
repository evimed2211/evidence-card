# -*- coding: utf-8 -*-
"""
/mcp 端到端：按 DSH 0.2（MCP SDK 2.x）的握手顺序，再把 geo_* 工具走一遍。

run_api.py 依赖 MySQL、Mongo 等，测试里换成一个假的 run_api 模块：接口函数签名和返回形状与真实的一致，
提交任务时临时方向的处理调用和真实代码同一个函数（save_direction_from_request）。
"""
import json
import os
import tempfile
import types
import unittest
from typing import Any, Dict, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from pydantic import BaseModel

from config import DIRECTION_FALLBACK_MAX_CARDS, TOPIC_DIRECTIONS
from geo_plugin.api_keys import ApiKeyFile
from geo_plugin.direction_store import DirectionStore, save_direction_from_request
from geo_plugin.router import install_geo_plugin
from geo_plugin.tests.fakes import FakeCollection
from geo_plugin.tests.test_directions import sample


def fake_run_api(store, calls):
    m = types.SimpleNamespace()

    class SubmitTaskRequest(BaseModel):
        keyword: Optional[str] = None
        task_id: Optional[str] = None
        topic_id: Optional[int] = None
        direction: Optional[str] = None
        target_cards: Optional[int] = None
        direction_config: Optional[Dict[str, Any]] = None
        replace_direction: Optional[bool] = False

    class StopTaskRequest(BaseModel):
        task_id: str

    class ProcessBatchRequest(BaseModel):
        task_id: Optional[str] = None
        task_name: Optional[str] = None
        evidence_focus: Optional[str] = None
        card_id: Optional[Any] = None

    def submit_search_task(req, user_id):
        calls.append(("submit", user_id, req.model_dump()))
        direction = req.direction
        if req.direction_config is not None:
            direction, error = save_direction_from_request(req.direction_config, user_id=user_id, replace=bool(req.replace_direction),
                                                           store=store, presets=TOPIC_DIRECTIONS, max_cards=DIRECTION_FALLBACK_MAX_CARDS)
            if error:
                return error
        if direction:
            from services.topic_direction import resolve_topic_direction
            resolved = resolve_topic_direction(direction)
            if not resolved:
                return {"code": 400, "status": "error", "message": f"未配置的方向「{direction}」"}
            name, cfg = resolved
            return {"code": 200, "status": "success", "message": "任务创建成功",
                    "data": {"task_id": f"{req.task_id}__{cfg['code']}", "card_batch_id": req.task_id, "direction": name,
                             "target_cards": req.target_cards if req.target_cards is not None else cfg["target_cards"]}}
        return {"code": 200, "status": "success", "data": {"task_id": "task_kw_1", "keyword": req.keyword}}

    def get_task_status_api(task_id):
        if task_id == "missing":
            return JSONResponse(status_code=404, content={"code": 404, "msg": f"任务不存在: {task_id}", "data": None})
        return {"code": 200, "msg": "success", "data": {"task_id": task_id, "status": "processing", "card_count": 2}}

    def get_running_tasks(limit=20, user_id=None):
        calls.append(("my_tasks", user_id, limit))
        return {"code": 200, "count": 0, "running_tasks": [], "finished_tasks": []}

    def get_card_list(task_id):
        calls.append(("list_cards", task_id))
        return {"code": 200, "msg": "success", "data": [{"id": 11, "title": "卡片", "score": 90, "create_time": "2026-10-21 10:00:00"}]}

    def get_card_content(card_id, request):
        return {"code": 200, "message": "success", "data": {
            "card_id": str(card_id), "markdown": "正" * 5000, "knowledge_markdown": "知识卡",
            "wechat": "公众号文章", "wechat_cover": f"{str(request.base_url).rstrip('/')}/api/card/asset?path=x.png"}}

    def stop_task(request, user_id):
        if request.task_id == "forbidden":
            raise HTTPException(status_code=403, detail="无权操作此任务")
        return {"code": 200, "status": "success", "message": "已停止"}

    def process_batch(request):
        calls.append(("regenerate", request.model_dump()))
        return JSONResponse(status_code=200, content={"code": 200, "status": "accepted", "message": "已提交重新生成"})

    def get_task_trace(task_id):
        return {"code": 200, "message": "success", "data": {"task_id": task_id, "events": [{"n": i} for i in range(100)]}}

    for name, value in list(locals().items()):
        if name not in ("m", "store", "calls"):
            setattr(m, name, value)
    return m


class McpEndpointTest(unittest.TestCase):
    def setUp(self):
        from geo_plugin.direction_store import set_store
        self.store = DirectionStore(FakeCollection())
        set_store(self.store)
        self.calls = []
        self.keys = ApiKeyFile(os.path.join(tempfile.mkdtemp(), "keys.txt"))
        self.key = self.keys.create("user-42", "test")["key"]
        self.cwd = os.getcwd()
        os.chdir(tempfile.mkdtemp())  # loggers 会在当前目录写 pipeline.log
        app = FastAPI()
        self.m = fake_run_api(self.store, self.calls)
        install_geo_plugin(app, self.m, keys=self.keys, store_factory=lambda: self.store,
                           presets_and_limit=lambda: (TOPIC_DIRECTIONS, DIRECTION_FALLBACK_MAX_CARDS), enable_auth=False, enable_mcp=True)
        self.client = TestClient(app)
        self.seq = 0

    def tearDown(self):
        from geo_plugin.direction_store import set_store
        set_store(None)
        os.chdir(self.cwd)

    def post(self, message, key="default"):
        headers = {"content-type": "application/json", "accept": "application/json, text/event-stream"}
        if key:
            headers["authorization"] = f"Bearer {self.key if key == 'default' else key}"
        return self.client.post("/mcp", content=json.dumps(message, ensure_ascii=False).encode(), headers=headers)

    def call(self, name, args):
        self.seq += 1
        response = self.post({"jsonrpc": "2.0", "id": self.seq, "method": "tools/call", "params": {"name": name, "arguments": args}})
        self.assertEqual(response.status_code, 200, response.text)
        result = response.json()["result"]
        return result.get("isError", False), json.loads(result["content"][0]["text"])

    # ---------------------------------------------------------------- 协议

    def test_handshake_in_mcp_sdk_2_order(self):
        probe = self.post({"jsonrpc": "2.0", "id": 0, "method": "server/discover", "params": {}})
        self.assertEqual(probe.status_code, 400)
        self.assertEqual(probe.json()["error"]["code"], -32601)
        init = self.post({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                          "params": {"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "dsh", "version": "0.2.1"}}})
        self.assertEqual(init.status_code, 200)
        self.assertEqual(init.json()["result"]["protocolVersion"], "2025-11-25")
        self.assertIn("geo_preview_direction", init.json()["result"]["instructions"])
        self.assertEqual(self.post({"jsonrpc": "2.0", "method": "notifications/initialized"}).status_code, 202)
        tools = self.post({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}).json()["result"]["tools"]
        self.assertEqual(len(tools), 11)
        for tool in tools:
            self.assertRegex(tool["name"], r"^geo_[a-z_]+$")
            self.assertEqual(tool["inputSchema"]["type"], "object")

    def test_auth_methods_and_batches(self):
        self.assertEqual(self.post({"jsonrpc": "2.0", "id": 1, "method": "ping"}, key=None).status_code, 401)
        self.assertEqual(self.post({"jsonrpc": "2.0", "id": 1, "method": "ping"}, key="gek_" + "x" * 43).status_code, 401)
        self.assertEqual(self.client.get("/mcp", headers={"authorization": f"Bearer {self.key}"}).status_code, 405)
        bad = self.client.post("/mcp", content=b"{not json", headers={"authorization": f"Bearer {self.key}"})
        self.assertEqual(bad.json()["error"]["code"], -32700)
        batch = self.post([{"jsonrpc": "2.0", "id": 7, "method": "ping"}, {"jsonrpc": "2.0", "method": "notifications/initialized"}])
        self.assertEqual([r["id"] for r in batch.json()], [7])

    # ---------------------------------------------------------------- 方向

    def test_list_directions_shows_presets_custom_and_field_guide(self):
        _, data = self.call("geo_list_directions", {})
        self.assertEqual([d["name"] for d in data["presets"]], list(TOPIC_DIRECTIONS))
        self.assertIn("evidence_focus", data["presets"][0])
        self.assertIn("evidence_focus", data["field_guide"])
        self.assertEqual(data["custom"], [])
        self.assertEqual(data["max_target_cards"], DIRECTION_FALLBACK_MAX_CARDS)

    def test_custom_direction_preview_confirm_submit(self):
        raw = sample()
        # 没预览、没确认码：拒绝
        is_error, data = self.call("geo_submit_task", {"card_batch_id": "demo_highland", **raw})
        self.assertTrue(is_error)
        self.assertEqual(data["error"]["code"], "confirmation_required")
        self.assertEqual(self.calls, [])

        is_error, preview = self.call("geo_preview_direction", raw)
        self.assertFalse(is_error)
        self.assertTrue(preview["ok"])
        self.assertIn("summary", preview)
        self.assertIn("python_snippet", preview)

        # 确认码对不上（配置改过）：拒绝
        changed = {**raw, "config": {**raw["config"], "target_cards": 6}}
        is_error, data = self.call("geo_submit_task", {"card_batch_id": "demo_highland", **changed, "confirm_token": preview["confirm_token"]})
        self.assertEqual(data["error"]["code"], "confirmation_required")

        is_error, submitted = self.call("geo_submit_task", {"card_batch_id": "demo_highland", **raw, "confirm_token": preview["confirm_token"]})
        self.assertFalse(is_error, submitted)
        task_id = submitted["data"]["task_id"]
        self.assertTrue(task_id.startswith("demo_highland__c_"))
        self.assertIn("geo_wait_task", submitted["next"])
        kind, user_id, payload = self.calls[-1]
        self.assertEqual((kind, user_id), ("submit", "user-42"))
        self.assertEqual(payload["task_id"], "demo_highland")
        self.assertEqual(payload["direction_config"]["name"], raw["name"])

        # 存下来了：下次直接按名称（或别名）用
        _, listed = self.call("geo_list_directions", {})
        self.assertEqual(listed["custom"][0]["name"], raw["name"])
        is_error, again = self.call("geo_submit_task", {"card_batch_id": "demo_highland2", "direction": "高原备药", "target_cards": 3})
        self.assertFalse(is_error, again)
        self.assertEqual(again["data"]["direction"], raw["name"])
        self.assertEqual(again["data"]["target_cards"], 3)

    def test_replacing_a_saved_direction_needs_replace_true(self):
        raw = sample()
        _, preview = self.call("geo_preview_direction", raw)
        self.call("geo_submit_task", {"card_batch_id": "b_one", **raw, "confirm_token": preview["confirm_token"]})
        changed = {**raw, "config": {**raw["config"], "target_cards": 8}}
        _, preview2 = self.call("geo_preview_direction", changed)
        self.assertEqual(preview2["replaces"]["version"], 1)
        self.assertIn("replace=true", preview2["next"])
        is_error, data = self.call("geo_submit_task", {"card_batch_id": "b_two", **changed, "confirm_token": preview2["confirm_token"]})
        self.assertTrue(is_error)
        self.assertEqual(data["error"]["code"], "http_409")
        is_error, data = self.call("geo_submit_task", {"card_batch_id": "b_two", **changed, "confirm_token": preview2["confirm_token"], "replace": True})
        self.assertFalse(is_error, data)
        self.assertEqual(self.store.get(raw["name"])["version"], 2)

    def test_invalid_direction_and_argument_checks(self):
        is_error, preview = self.call("geo_preview_direction", sample(anchors=["只有一个"]))
        self.assertFalse(is_error)
        self.assertFalse(preview["ok"])
        self.assertNotIn("confirm_token", preview)
        is_error, data = self.call("geo_submit_task", {"direction": "一度失衡"})
        self.assertEqual(data["error"]["code"], "invalid")  # 方向任务必须给批次
        is_error, data = self.call("geo_submit_task", {"direction": "一度失衡", "keyword": "x", "card_batch_id": "b"})
        self.assertEqual(data["error"]["code"], "invalid")  # 只能三选一
        is_error, data = self.call("geo_submit_task", {"direction": "一度失衡", "card_batch_id": "bad__id"})
        self.assertEqual(data["error"]["code"], "invalid")
        is_error, data = self.call("geo_submit_task", {"direction": "不存在的方向", "card_batch_id": "b_ok"})
        self.assertTrue(is_error)
        self.assertEqual(data["error"]["code"], "http_400")

    # ---------------------------------------------------------------- 其他工具

    def test_preset_direction_and_keyword_tasks(self):
        is_error, data = self.call("geo_submit_task", {"direction": "潜伏型微生态失衡", "card_batch_id": "demo_unbalance"})
        self.assertFalse(is_error)
        self.assertEqual(data["data"]["task_id"], "demo_unbalance__degree1")
        is_error, data = self.call("geo_submit_task", {"keyword": "牙龈肿痛"})
        self.assertFalse(is_error)
        self.assertEqual(self.calls[-1][2]["keyword"], "牙龈肿痛")

    def test_status_cards_card_content_trace(self):
        _, status = self.call("geo_task_status", {"task_id": "b__degree1"})
        self.assertEqual(status["data"]["card_count"], 2)
        is_error, missing = self.call("geo_task_status", {"task_id": "missing"})
        self.assertTrue(is_error)
        self.assertEqual(missing["error"]["code"], "http_404")
        self.call("geo_list_cards", {"card_batch_id": "demo_unbalance__degree1"})
        self.assertEqual(self.calls[-1], ("list_cards", "demo_unbalance"))  # 执行单元 ID 自动换成卡片批次
        _, card = self.call("geo_get_card", {"card_id": 11, "max_chars": 1000})
        self.assertIn("已截断", card["markdown"])
        self.assertNotIn("platforms", card)
        _, card = self.call("geo_get_card", {"card_id": "11", "include": ["knowledge", "platforms"]})
        self.assertEqual(card["knowledge_markdown"], "知识卡")
        self.assertTrue(card["platforms"]["wechat_cover"].startswith("http://testserver/api/card/asset"))
        _, trace = self.call("geo_trace_task", {"task_id": "t", "last": 5})
        self.assertEqual([e["n"] for e in trace["events"]], [95, 96, 97, 98, 99])
        self.assertEqual(trace["event_total"], 100)
        self.call("geo_my_tasks", {"limit": 5})
        self.assertEqual(self.calls[-1], ("my_tasks", "user-42", 5))

    def fake_progress(self, timeline):
        """timeline：每次查询返回的 (状态, 卡片 ID 列表)；查完最后一项后保持不变。时钟每次 sleep 前进 5 秒。"""
        from geo_plugin import tools
        state = {"i": -1, "t": 0.0}

        def status(task_id):
            state["i"] = min(state["i"] + 1, len(timeline) - 1)
            return {"code": 200, "data": {"task_id": task_id, "status": timeline[state["i"]][0], "status_text": timeline[state["i"]][0], "card_count": 0}}

        def cards(batch):
            self.calls.append(("list_cards", batch))
            return {"code": 200, "data": [{"id": i, "title": f"卡{i}"} for i in timeline[state["i"]][1]]}

        async def sleep(seconds):
            state["t"] += seconds

        self.m.get_task_status_api, self.m.get_card_list = status, cards
        patches = {"_now": lambda: state["t"], "_sleep": sleep}
        originals = {k: getattr(tools, k) for k in patches}
        for k, v in patches.items():
            setattr(tools, k, v)
        self.addCleanup(lambda: [setattr(tools, k, v) for k, v in originals.items()])
        return state

    def test_wait_task_returns_on_new_card_finish_or_timeout(self):
        self.fake_progress([("processing", [1]), ("processing", [1]), ("processing", [1, 2])])
        _, data = self.call("geo_wait_task", {"task_id": "b1__degree1"})
        self.assertEqual((data["reason"], data["finished"], data["waited_seconds"]), ("new_card", False, 10))
        self.assertEqual([c["id"] for c in data["new_cards"]], [2])          # 调用时已有的卡 1 不算新卡
        self.assertEqual(self.calls[-1], ("list_cards", "b1"))               # 卡片按卡片批次查
        self.assertEqual(data["batch_card_count"], 2)

        self.fake_progress([("processing", []), ("processing", [5]), ("completed", [5, 6])])
        _, data = self.call("geo_wait_task", {"task_id": "b1__degree1", "until": "finished"})
        self.assertEqual((data["reason"], data["finished"]), ("finished", True))   # until=finished：中途出卡不返回
        self.assertEqual([c["id"] for c in data["new_cards"]], [5, 6])

        self.fake_progress([("processing", []), ("processing", [7])])
        _, data = self.call("geo_wait_task", {"task_id": "b1__degree1", "known_card_ids": [7]})
        self.assertEqual(data["reason"], "timeout")                          # 已告诉过用户的卡不算新卡
        self.assertLessEqual(data["waited_seconds"], 90)
        self.assertIn("不要用 sleep", data["next"])

        self.fake_progress([("processing", [])])
        _, data = self.call("geo_wait_task", {"task_id": "b1__degree1", "max_wait_seconds": 30})
        self.assertEqual((data["reason"], data["waited_seconds"]), ("timeout", 30))   # 等满但不超过 max_wait_seconds

    def test_wait_task_argument_checks_and_status_shows_batch_cards(self):
        for args in ({}, {"task_id": "t", "max_wait_seconds": 5}, {"task_id": "t", "max_wait_seconds": 200},
                     {"task_id": "t", "until": "forever"}):
            self.assertTrue(self.call("geo_wait_task", args)[0], args)
        self.assertTrue(self.call("geo_wait_task", {"task_id": "missing"})[0])
        _, status = self.call("geo_task_status", {"task_id": "demo__degree1"})
        self.assertEqual((status["data"]["batch_card_count"], status["data"]["card_batch_id"]), (1, "shulan"))
        self.assertFalse(status["data"]["finished"])
        self.assertIn("geo_wait_task", status["data"]["next"])
        self.assertIn("card_count_note", status["data"])

    def test_regenerate_and_stop(self):
        is_error, data = self.call("geo_regenerate_card", {"evidence_id": "155411", "evidence_focus": "只讲菌株选择和疗程"})
        self.assertFalse(is_error)
        self.assertEqual(self.calls[-1][1]["card_id"], "155411")
        self.assertEqual(self.calls[-1][1]["evidence_focus"], "只讲菌株选择和疗程")
        self.assertTrue(self.call("geo_regenerate_card", {"evidence_id": "abc"})[0])
        is_error, data = self.call("geo_stop_task", {"task_id": "forbidden"})
        self.assertTrue(is_error)
        self.assertEqual(data["error"]["code"], "http_403")


if __name__ == "__main__":
    unittest.main()
