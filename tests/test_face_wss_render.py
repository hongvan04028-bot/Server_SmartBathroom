"""Verify Face AI08 /pub/chat handshake, proxy auth, rate limit, Firestore durability,
safe mode, verify_render_wss.py, and full AI08 -> face_proxy -> Python Backend E2E."""
import asyncio
import base64
import copy
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer
from websockets.asyncio.client import connect as ws_connect

ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = ROOT.parent
sys.path.insert(0, str(ROOT / "server"))
sys.path.insert(0, str(ROOT / "tools"))
sys.path.insert(0, str(REPO_ROOT / "face_proxy"))

from face_bridge import Bridge, Outbox, create_app, validate_config
from test_system import FakeStore, config
import verify_render_wss
from face_proxy import FaceProxyServer, ProxyConfig


class DurableFakeStore(FakeStore):
    """FakeStore with user collection methods for testing Render ephemeral SQLite wipes."""

    def list_users(self, limit=64):
        return [
            copy.deepcopy(v)
            for k, v in self.values.items()
            if k.startswith("users/") and isinstance(v, dict)
        ][:limit]

    def create_user(self, uid, user, profile):
        self.values["users/" + uid] = copy.deepcopy(user)
        self.values["profiles/" + uid] = copy.deepcopy(profile)

    def delete_user(self, uid):
        self.values.pop("users/" + uid, None)
        self.values.pop("profiles/" + uid, None)
        self.values.pop("user_avatars/" + uid, None)


class FaceAiohttpWssTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = config()
        self.cfg["allowed_device_ips"] = ["*"]
        self.cfg["allowed_device_serials"] = ["ZXQL19027433"]
        self.cfg["allowed_face_modes"] = ["8"]
        self.cfg["gateway_key"] = "g" * 40
        self.cfg["render_test_safe_mode"] = True
        validate_config(self.cfg)
        self.store = DurableFakeStore()
        self.outbox = Outbox(Path(self.tmp.name) / "outbox.sqlite3")
        self.bridge = Bridge(self.cfg, self.outbox, self.store)
        self.app = create_app(self.bridge)
        self.client = TestClient(TestServer(self.app))
        await self.client.start_server()
        await self.bridge.hub.stop(self.app)
        self.headers = {"X-API-Key": self.cfg["api_key"]}

    async def asyncTearDown(self):
        await self.client.close()
        self.outbox.db.close()
        self.tmp.cleanup()

    async def test_health_and_healthz_public_endpoints(self):
        for ep in ("/health", "/healthz"):
            res = await self.client.get(ep)
            self.assertEqual(res.status, 200)
            body = await res.json()
            self.assertTrue(body["ok"])
            self.assertEqual(body["room_id"], "room_1")
            self.assertEqual(body["face_endpoint"], "/pub/chat")
            self.assertTrue(body["safe_mode"])

    async def test_non_ws_http_on_pub_chat_returns_426_and_logs_event(self):
        res = await self.client.get("/pub/chat")
        self.assertEqual(res.status, 426)
        diag = await (await self.client.get("/api/face/diagnostics", headers=self.headers)).json()
        self.assertTrue(any(e["kind"] == "NON_WS_HTTP" for e in diag["recent_events"]))

    async def test_pub_chat_reg_heartbeat_binary_sendlog_and_privacy_safe_diag(self):
        headers = {
            "X-Forwarded-For": "14.231.100.55, 10.0.0.1",
            "X-Forwarded-Proto": "https",
        }
        fake_jpeg = base64.b64encode(b"\xff\xd8\xff\xe0" + b"A" * 120).decode("ascii")
        async with self.client.ws_connect("/pub/chat", headers=headers) as ws:
            await ws.send_str(json.dumps({"cmd": "reg", "sn": "ZXQL19027433"}))
            reg_reply = json.loads(await ws.receive_str())
            self.assertEqual(reg_reply["ret"], "reg")
            self.assertTrue(reg_reply["result"])

            # Real WebSocket PING -> PONG heartbeat
            await ws.ping(b"ai08-hb")
            # Binary frame must be ignored without logging raw bytes
            await ws.send_bytes(b"\x00\x01\x02SECRET_BIOMETRIC_TEMPLATE")

            # senduser with JPEG avatar must NOT leak base64 into diagnostics
            await ws.send_str(json.dumps({
                "cmd": "senduser",
                "sn": "ZXQL19027433",
                "enrollid": 2,
                "name": "van",
                "backupnum": 50,
                "record": fake_jpeg,
            }))
            while True:
                msg = json.loads(await ws.receive_str())
                if msg.get("ret") == "senduser":
                    self.assertTrue(msg["result"])
                    break
                if msg.get("cmd") == "getuserlist":
                    await ws.send_str(json.dumps({"ret": "getuserlist", "result": True, "count": 0, "record": []}))

            now_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
            await ws.send_str(json.dumps({
                "cmd": "sendlog",
                "sn": "ZXQL19027433",
                "logindex": 7,
                "record": [{"enrollid": 2, "name": "Hồng", "time": now_str, "mode": 8, "event": 0}],
            }))
            while True:
                msg = json.loads(await ws.receive_str())
                if msg.get("ret") == "sendlog":
                    self.assertTrue(msg["result"])
                    self.assertEqual(msg["count"], 1)
                    self.assertEqual(msg["logindex"], 7)
                    break
                if msg.get("cmd") == "getuserlist":
                    await ws.send_str(json.dumps({"ret": "getuserlist", "result": True, "count": 0, "record": []}))

        # Reconnect once to verify reconnect_count tracking
        async with self.client.ws_connect("/pub/chat", headers=headers) as ws2:
            await ws2.send_str(json.dumps({"cmd": "reg", "sn": "ZXQL19027433"}))
            self.assertTrue(json.loads(await ws2.receive_str())["result"])

        self.assertIsNotNone(self.outbox.pending())
        await self.bridge.sync_once()
        self.assertTrue(self.store.values["session"]["authorized"])
        self.assertEqual(self.store.values["session"]["user_id"], "2")

        diag_res = await self.client.get("/api/face/diagnostics", headers=self.headers)
        self.assertEqual(diag_res.status, 200)
        diag_text = await diag_res.text()
        self.assertNotIn(fake_jpeg[:40], diag_text)
        self.assertNotIn("SECRET_BIOMETRIC_TEMPLATE", diag_text)
        self.assertNotIn(self.cfg["api_key"], diag_text)
        diag = json.loads(diag_text)
        self.assertEqual(diag["devices"]["ZXQL19027433"]["reconnect_count"], 1)
        self.assertGreaterEqual(diag["devices"]["ZXQL19027433"]["pings_rx"], 1)

    async def test_server_to_ai08_read_only_command_and_blocks_destructive(self):
        # Destructive commands are always blocked
        for bad_cmd in ("deleteuser", "cleanuser", "cleanlog", "setuserinfo", "reboot"):
            res = await self.client.post(
                "/api/face/test-command",
                json={"sn": "ZXQL19027433", "cmd": bad_cmd},
                headers=self.headers,
            )
            self.assertEqual(res.status, 403)

        # Safe read-only command getdevinfo succeeds end-to-end
        async with self.client.ws_connect("/pub/chat") as ws:
            await ws.send_str(json.dumps({"cmd": "reg", "sn": "ZXQL19027433"}))
            self.assertTrue(json.loads(await ws.receive_str())["result"])

            async def device_responder():
                while True:
                    frame = json.loads(await ws.receive_str())
                    if frame.get("cmd") == "getuserlist":
                        await ws.send_str(json.dumps({"ret": "getuserlist", "result": True, "count": 0, "record": []}))
                    elif frame.get("cmd") == "getdevinfo":
                        await ws.send_str(json.dumps({
                            "ret": "getdevinfo",
                            "result": True,
                            "sn": "ZXQL19027433",
                            "firmware": "ai810_f80v_v4.25",
                        }))
                        return

            responder_task = asyncio.create_task(device_responder())
            res = await self.client.post(
                "/api/face/test-command",
                json={"sn": "ZXQL19027433", "cmd": "getdevinfo"},
                headers=self.headers,
            )
            await responder_task
            self.assertEqual(res.status, 200)
            body = await res.json()
            self.assertTrue(body["ok"])
            self.assertEqual(body["reply"]["firmware"], "ai810_f80v_v4.25")

    async def test_safe_mode_blocks_user_delete_and_pump_activation(self):
        r1 = await self.client.delete("/api/users/2", headers=self.headers)
        self.assertEqual(r1.status, 403)
        r2 = await self.client.post("/api/users/2/delete", json={}, headers=self.headers)
        self.assertEqual(r2.status, 403)
        r3 = await self.client.post("/api/bathtub/fill", json={"target_percent": 50}, headers=self.headers)
        self.assertEqual(r3.status, 403)
        r4 = await self.client.post("/api/shower/control", json={"state": "on"}, headers=self.headers)
        self.assertEqual(r4.status, 403)
        r5 = await self.client.post("/api/command", json={"device": "pump", "state": "on"}, headers=self.headers)
        self.assertEqual(r5.status, 403)

    async def test_pub_chat_rejects_unknown_serial_even_with_wildcard_ip(self):
        async with self.client.ws_connect("/pub/chat") as ws:
            await ws.send_str(json.dumps({"cmd": "reg", "sn": "WRONG_SERIAL"}))
            reply = json.loads(await ws.receive_str())
            self.assertEqual(reply["ret"], "reg")
            self.assertFalse(reply["result"])

    async def test_proxy_key_auth_and_rate_limit_middleware(self):
        # Build isolated server with face_proxy_key + tight rate limit
        tmp2 = tempfile.TemporaryDirectory()
        try:
            cfg2 = copy.deepcopy(self.cfg)
            cfg2["face_proxy_key"] = "p" * 36
            cfg2["rate_limit_rpm"] = 3
            validate_config(cfg2)
            outbox2 = Outbox(Path(tmp2.name) / "outbox2.sqlite3")
            bridge2 = Bridge(cfg2, outbox2, DurableFakeStore())
            app2 = create_app(bridge2)
            client2 = TestClient(TestServer(app2))
            await client2.start_server()
            await bridge2.hub.stop(app2)
            try:
                # 1. Missing or wrong X-Face-Proxy-Key -> 401
                r_missing = await client2.get("/pub/chat")
                self.assertEqual(r_missing.status, 401)
                r_wrong = await client2.get("/pub/chat", headers={"X-Face-Proxy-Key": "wrong_key"})
                self.assertEqual(r_wrong.status, 401)

                # 2. Valid X-Face-Proxy-Key -> WS upgrade 101 + reg works
                async with client2.ws_connect(
                    "/pub/chat",
                    headers={"X-Face-Proxy-Key": cfg2["face_proxy_key"], "X-Proxy-Id": "pi-gateway-1"},
                ) as ws:
                    await ws.send_str(json.dumps({"cmd": "reg", "sn": "ZXQL19027433"}))
                    reply = json.loads(await ws.receive_str())
                    self.assertTrue(reply["result"])

                # 3. Rate limit middleware on /api/* returns 429 on 4th request within 60s
                h = {"X-API-Key": cfg2["api_key"]}
                for _ in range(3):
                    ok_res = await client2.get("/api/health", headers=h)
                    self.assertEqual(ok_res.status, 200)
                limited = await client2.get("/api/health", headers=h)
                self.assertEqual(limited.status, 429)
            finally:
                await client2.close()
                outbox2.db.close()
        finally:
            tmp2.cleanup()

    async def test_firestore_durable_hydration_after_simulated_render_sqlite_wipe(self):
        # 1. Save avatar, user tombstone, music catalog, and per-user playlist
        fake_jpeg = base64.b64encode(b"\xff\xd8\xff\xe0" + b"B" * 200).decode("ascii")
        self.bridge.users._save_avatar("2", fake_jpeg)
        self.bridge.music_libraries.save(
            "2",
            0,
            [{"zing_id": "ZWZ98765", "title": "Nhạc Thư Giãn", "artist": "Lo-Fi", "duration_ms": 180000}],
        )
        cat_res = await self.client.post(
            "/api/music/catalog",
            json={"revision": 0, "tracks": [{"id": 1, "title": "Mưa Chiều", "artist": "Acoustic"}]},
            headers=self.headers,
        )
        self.assertEqual(cat_res.status, 200)
        # Simulate a deleted user tombstone saved in Firestore
        self.store.update({"deleted_users": {"ids": ["99"], "updated_at": time.time()}})

        # 2. Simulate Render Free restart: completely fresh ephemeral SQLite directory
        with tempfile.TemporaryDirectory() as fresh_dir:
            fresh_cfg = copy.deepcopy(self.cfg)
            fresh_outbox = Outbox(Path(fresh_dir) / "face_outbox.sqlite3")
            fresh_bridge = Bridge(fresh_cfg, fresh_outbox, self.store)
            fresh_app = create_app(fresh_bridge)
            fresh_client = TestClient(TestServer(fresh_app))
            await fresh_client.start_server()
            await fresh_bridge.hub.stop(fresh_app)
            try:
                # Avatar survives restart via Firestore private user_avatars/2
                av = await fresh_client.get("/api/users/2/avatar", headers=self.headers)
                self.assertEqual(av.status, 200)
                av_body = await av.json()
                self.assertTrue(av_body["has_avatar"])
                self.assertTrue(av_body["data_uri"].startswith("data:image/jpeg;base64,"))

                # Music library survives restart via Firestore music_libraries/2
                lib = fresh_bridge.music_libraries.get("2")
                self.assertEqual(lib["revision"], 1)
                self.assertEqual(len(lib["tracks"]), 1)
                self.assertEqual(lib["tracks"][0]["zing_id"], "ZWZ98765")

                # Music catalog survives restart via Firestore state/music_catalog
                cat_get = await fresh_client.get("/api/music/catalog", headers=self.headers)
                self.assertEqual(cat_get.status, 200)
                cat_body = await cat_get.json()
                self.assertEqual(cat_body["revision"], 1)
                self.assertEqual(cat_body["tracks"][0]["title"], "Mưa Chiều")

                # Deleted user tombstone hydrated from Firestore state/deleted_users
                self.assertTrue(fresh_bridge.users.is_deleted("99"))
            finally:
                await fresh_client.close()
                fresh_outbox.db.close()

    async def test_full_e2e_ai08_through_face_proxy_to_python_backend(self):
        # Start Backend with mandatory X-Face-Proxy-Key auth
        tmp_e2e = tempfile.TemporaryDirectory()
        proxy_logs: list[str] = []
        proxy_key = "e" * 36
        cfg_e2e = copy.deepcopy(self.cfg)
        cfg_e2e["face_proxy_key"] = proxy_key
        validate_config(cfg_e2e)
        store_e2e = DurableFakeStore()
        outbox_e2e = Outbox(Path(tmp_e2e.name) / "e2e.sqlite3")
        bridge_e2e = Bridge(cfg_e2e, outbox_e2e, store_e2e)
        app_e2e = create_app(bridge_e2e)
        client_e2e = TestClient(TestServer(app_e2e))
        await client_e2e.start_server()
        await bridge_e2e.hub.stop(app_e2e)

        proxy = FaceProxyServer(
            ProxyConfig(
                listen_host="127.0.0.1",
                listen_port=0,
                cloud_wss_url=f"ws://127.0.0.1:{client_e2e.server.port}/pub/chat",
                proxy_key=proxy_key,
                proxy_id="e2e-laptop-proxy",
                allowed_lan_cidrs=["127.0.0.0/8"],
                allowed_device_serials=["ZXQL19027433"],
                metrics_port=0,
                allow_insecure_localhost_ws=True,
            ),
            log_fn=proxy_logs.append,
        )
        await proxy.start()
        try:
            big_jpeg = base64.b64encode(b"\xff\xd8\xff\xe0" + b"Q" * 38_000).decode("ascii")
            now_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())

            async with ws_connect(
                f"ws://127.0.0.1:{proxy.listen_port}/pub/chat",
                max_size=8 * 1024 * 1024,
            ) as ai08:
                # 1. AI08 -> Proxy -> Backend: reg
                await ai08.send(json.dumps({"cmd": "reg", "sn": "ZXQL19027433"}))
                reg_reply = json.loads(await asyncio.wait_for(ai08.recv(), timeout=5))
                self.assertEqual(reg_reply["ret"], "reg")
                self.assertTrue(reg_reply["result"])

                # 2. AI08 -> Proxy -> Backend: senduser with avatar JPEG
                await ai08.send(json.dumps({
                    "cmd": "senduser",
                    "sn": "ZXQL19027433",
                    "enrollid": 2,
                    "name": "van",
                    "backupnum": 50,
                    "record": big_jpeg[:2000],
                }))
                while True:
                    msg = json.loads(await asyncio.wait_for(ai08.recv(), timeout=5))
                    if msg.get("ret") == "senduser":
                        self.assertTrue(msg["result"])
                        break
                    if msg.get("cmd") == "getuserlist":
                        await ai08.send(json.dumps({"ret": "getuserlist", "result": True, "count": 0, "record": []}))

                # 3. AI08 -> Proxy -> Backend: 50KB+ sendlog with photo
                await ai08.send(json.dumps({
                    "cmd": "sendlog",
                    "sn": "ZXQL19027433",
                    "logindex": 12,
                    "record": [{
                        "enrollid": 2,
                        "name": "van",
                        "time": now_str,
                        "mode": 8,
                        "event": 0,
                        "image": big_jpeg,
                    }],
                }))
                while True:
                    msg = json.loads(await asyncio.wait_for(ai08.recv(), timeout=5))
                    if msg.get("ret") == "sendlog":
                        self.assertTrue(msg["result"])
                        self.assertEqual(msg["logindex"], 12)
                        break
                    if msg.get("cmd") == "getuserlist":
                        await ai08.send(json.dumps({"ret": "getuserlist", "result": True, "count": 0, "record": []}))

                # 4. Backend -> Proxy -> AI08 -> Proxy -> Backend: safe command getdevinfo
                async def ai08_cmd_responder():
                    while True:
                        f = json.loads(await asyncio.wait_for(ai08.recv(), timeout=5))
                        if f.get("cmd") == "getuserlist":
                            await ai08.send(json.dumps({"ret": "getuserlist", "result": True, "count": 0, "record": []}))
                        elif f.get("cmd") == "getdevinfo":
                            await ai08.send(json.dumps({
                                "ret": "getdevinfo",
                                "result": True,
                                "sn": "ZXQL19027433",
                                "firmware": "ai810_f80v_v4.25",
                            }))
                            return

                t_resp = asyncio.create_task(ai08_cmd_responder())
                cmd_res = await client_e2e.post(
                    "/api/face/test-command",
                    json={"sn": "ZXQL19027433", "cmd": "getdevinfo"},
                    headers={"X-API-Key": cfg_e2e["api_key"]},
                )
                await t_resp
                self.assertEqual(cmd_res.status, 200)
                cmd_body = await cmd_res.json()
                self.assertTrue(cmd_body["ok"])
                self.assertEqual(cmd_body["reply"]["firmware"], "ai810_f80v_v4.25")

            # 5. Flush outbox -> Firestore and confirm session + logs + avatar
            await bridge_e2e.sync_once()
            self.assertTrue(store_e2e.values["session"]["authorized"])
            self.assertEqual(store_e2e.values["session"]["user_id"], "2")
            self.assertTrue(any(k.startswith("face_logs/") for k in store_e2e.values))
            self.assertIn("user_avatars/2", store_e2e.values)

            # 6. Verify ZERO Base64 or proxy_key leakage in BOTH Proxy logs and Backend diagnostics
            proxy_log_text = "\n".join(proxy_logs)
            self.assertNotIn(big_jpeg[:32], proxy_log_text)
            self.assertNotIn(proxy_key, proxy_log_text)
            diag_text = await (await client_e2e.get(
                "/api/face/diagnostics",
                headers={"X-API-Key": cfg_e2e["api_key"]},
            )).text()
            self.assertNotIn(big_jpeg[:32], diag_text)
            self.assertNotIn(proxy_key, diag_text)
        finally:
            await proxy.stop()
            await client_e2e.close()
            outbox_e2e.db.close()
            tmp_e2e.cleanup()

    async def test_verify_render_wss_script_against_live_server(self):
        port = self.client.server.port
        ns = type("Args", (), {
            "url": "",
            "domain": "127.0.0.1",
            "port": port,
            "path": "/pub/chat",
            "sn": "ZXQL19027433",
            "proxy_key": "",
            "proxy_id": "unit-verify",
            "timeout": 10.0,
            "insecure_local_ws": True,
        })()
        rc = await verify_render_wss.run(ns)
        self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
