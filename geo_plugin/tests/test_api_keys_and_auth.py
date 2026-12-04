# -*- coding: utf-8 -*-
"""插件 API key 文件、命令行，以及 GEO_API_AUTH_ENABLED 打开后的接口认证中间件。"""
import io
import os
import stat
import tempfile
import time
import unittest
from contextlib import redirect_stdout

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.testclient import TestClient
from starlette.middleware import Middleware

from geo_plugin.api_keys import ApiKeyFile, main, user_from_authorization
from geo_plugin.auth import GeoAuthMiddleware


class ApiKeyFileTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.path = os.path.join(self.dir, "secrets", "keys.txt")
        self.keys = ApiKeyFile(self.path)

    def test_create_verify_and_file_holds_only_the_hash(self):
        created = self.keys.create("u123", "Mac DSH")
        self.assertRegex(created["key"], r"^gek_[A-Za-z0-9_-]{43}$")
        self.assertEqual(self.keys.verify(created["key"])["user_id"], "u123")
        content = open(self.path, encoding="utf-8").read()
        self.assertNotIn(created["key"], content)
        self.assertEqual(stat.S_IMODE(os.stat(self.path).st_mode), 0o600)
        self.assertIsNone(self.keys.verify("gek_" + "x" * 43))
        self.assertIsNone(self.keys.verify("not-a-key"))
        self.assertEqual(user_from_authorization(f"Bearer {created['key']}", self.keys)["user_id"], "u123")
        self.assertIsNone(user_from_authorization(created["key"], self.keys))

    def test_revoke_takes_effect_without_restart(self):
        created = self.keys.create("u123", "a")
        self.assertTrue(self.keys.verify(created["key"]))
        time.sleep(0.01)
        self.assertTrue(self.keys.revoke(created["key_id"]))
        os.utime(self.path, (time.time() + 5, time.time() + 5))  # 保证修改时间变了
        self.assertIsNone(self.keys.verify(created["key"]))
        self.assertFalse(self.keys.revoke("gk_missing"))

    def test_user_id_shape(self):
        with self.assertRaises(ValueError):
            self.keys.create("has space", "x")

    def test_cli_create_with_out_list_revoke(self):
        out = os.path.join(self.dir, "geo.key")
        buf = io.StringIO()
        with redirect_stdout(buf):
            self.assertEqual(main(["--file", self.path, "create", "--user-id", "u9", "--label", "测试", "--out", out]), 0)
        key = open(out).read().strip()
        self.assertNotIn(key, buf.getvalue())
        self.assertEqual(stat.S_IMODE(os.stat(out).st_mode), 0o600)
        self.assertEqual(ApiKeyFile(self.path).verify(key)["user_id"], "u9")
        with redirect_stdout(io.StringIO()) as listing:
            main(["--file", self.path, "list"])
        self.assertIn("u9", listing.getvalue())
        self.assertNotIn(key, listing.getvalue())


class AuthMiddlewareTest(unittest.TestCase):
    def setUp(self):
        self.keys = ApiKeyFile(os.path.join(tempfile.mkdtemp(), "keys.txt"))
        self.key = self.keys.create("u1", "t")["key"]

        async def resolver(token):
            return "u-token" if token == "good-token" else None

        app = FastAPI()
        app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
        app.user_middleware.append(Middleware(GeoAuthMiddleware, keys=self.keys, token_resolver=resolver))

        @app.get("/api/thing")
        def thing():
            return {"ok": True}

        @app.get("/api/card/asset")
        def asset():
            return {"asset": True}

        @app.get("/docs-like")
        def other():
            return {"open": True}

        self.client = TestClient(app)

    def test_api_requires_key_or_token(self):
        refused = self.client.get("/api/thing")
        self.assertEqual(refused.status_code, 401)
        self.assertEqual(refused.json()["code"], 401)
        self.assertEqual(self.client.get("/api/thing", headers={"authorization": f"Bearer {self.key}"}).json(), {"ok": True})
        self.assertEqual(self.client.get("/api/thing", headers={"token": "good-token"}).status_code, 200)
        self.assertEqual(self.client.get("/api/thing", headers={"token": "bad"}).status_code, 401)

    def test_preflight_assets_and_non_api_paths_pass(self):
        preflight = self.client.options("/api/thing", headers={"origin": "http://x", "access-control-request-method": "GET"})
        self.assertEqual(preflight.status_code, 200)
        self.assertEqual(self.client.get("/api/card/asset").status_code, 200)
        self.assertEqual(self.client.get("/docs-like").status_code, 200)

    def test_401_carries_cors_headers(self):
        refused = self.client.get("/api/thing", headers={"origin": "http://x"})
        self.assertEqual(refused.status_code, 401)
        self.assertEqual(refused.headers.get("access-control-allow-origin"), "*")


if __name__ == "__main__":
    unittest.main()
