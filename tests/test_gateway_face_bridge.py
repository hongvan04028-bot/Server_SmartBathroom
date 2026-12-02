"""Stage 7.2 unit & integration tests for Lightweight AI08 Face Bridge over /ws/gateway.

Covers every durability, deduplication, auth, freshness, personalization, and
backward-compatibility requirement in Stage 7.2 without touching real Firebase.
"""
from __future__ import annotations

import asyncio
import copy
from datetime import datetime, timedelta
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest
from zoneinfo import ZoneInfo

from aiohttp.test_utils import TestClient, TestServer

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "server"))
sys.path.insert(0, str(ROOT / "tests"))

from face_bridge import Bridge, Outbox, create_app
from test_system import FakeStore, config


def _local_stamp(offset_seconds: int = -2, tz_name: str = "Asia/Ho_Chi_Minh") -> str:
    dt = datetime.now(ZoneInfo(tz_name)) + timedelta(seconds=offset_seconds)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


class GatewayFaceBridgeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = config()
        self.cfg["gateway_key"] = "g" * 40
        self.cfg["allowed_device_serials"] = ["ZXQL19027433"]
        self.cfg["allowed_device_ips"] = ["*"]
        self.cfg["allowed_face_modes"] = ["8"]
        self.cfg["face_max_age_seconds"] = 30
        self.cfg["users"] = {
            "2": {"name": "van", "enabled": True},
            "7": {"name": "Nguyễn Hồng Vân", "enabled": True},
        }
        self.store = FakeStore()
        self.outbox_path = Path(self.tmp.name) / "events.sqlite3"
        self.bridge = Bridge(self.cfg, Outbox(self.outbox_path), self.store)
        self.app = create_app(self.bridge)
        self.client = TestClient(TestServer(self.app))
        await self.client.start_server()
        self.hub = self.bridge.hub
        await self.hub.stop(self.app)
        self.gw_headers = {
            "X-Gateway-Key": self.cfg["gateway_key"],
            "X-Room-Id": self.cfg["room_id"],
        }
        self.api_headers = {"X-API-Key": self.cfg["api_key"]}

    async def asyncTearDown(self):
        await self.client.close()
        self.bridge.outbox.db.close()
        self.tmp.cleanup()

    async def _connect_app(self):
        ws = await self.client.ws_connect("/ws/app")
        await ws.send_json({"type": "auth", "key": self.cfg["api_key"]})
        self.assertEqual((await ws.receive_json())["type"], "ready")
        await ws.receive_json()  # initial snapshot
        return ws

    async def _recv_face_ack(self, ws, timeout: float = 3.0) -> dict:
        async with asyncio.timeout(timeout):
            while True:
                msg = await ws.receive_json()
                if msg.get("type") == "face_log_ack":
                    return msg

    async def test_gateway_auth_rejects_bad_key_and_wrong_room(self):
        res1 = await self.client.get("/ws/gateway", headers={"X-Gateway-Key": "wrong" * 10, "X-Room-Id": "room_1"})
        self.assertEqual(res1.status, 401)
        res2 = await self.client.get("/ws/gateway", headers={"X-Gateway-Key": self.cfg["gateway_key"], "X-Room-Id": "room_999"})
        self.assertEqual(res2.status, 403)

    async def test_valid_face_log_commits_firestore_creates_session_broadcasts_and_acks(self):
        self.store.values["profiles/2"] = {
            "enabled": True,
            "revision": 1,
            "devices": {"rgb": True, "fan": True},
            "pump": {"enabled": True, "target_percent": 75},
        }
        app_ws = await self._connect_app()
        try:
            async with self.client.ws_connect("/ws/gateway", headers=self.gw_headers) as gw:
                stamp = _local_stamp(-3)
                await gw.send_json({
                    "type": "face_log",
                    "seq": 105,
                    "sn": "ZXQL19027433",
                    "count": 1,
                    "logindex": 1250,
                    "enrollid": "2",
                    "name": "van",
                    "time": stamp,
                    "mode": "8",
                    "event": "0",
                })
                ack = await self._recv_face_ack(gw)
                self.assertTrue(ack["ok"])
                self.assertEqual(ack["seq"], 105)
                self.assertEqual(ack["count"], 1)
                self.assertEqual(ack["logindex"], 1250)
                self.assertTrue(ack.get("session_created"))
                self.assertRegex(ack["cloudtime"], r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")

                # Firestore must ALREADY have both session and face_logs committed BEFORE ACK
                self.assertIn("session", self.store.values)
                session = self.store.values["session"]
                self.assertTrue(session["authorized"])
                self.assertEqual(session["user_id"], "2")
                self.assertEqual(session["name"], "van")
                self.assertEqual(session["date"], stamp)
                self.assertTrue(session["personalization"]["enabled"])
                self.assertEqual(session["personalization"]["pump"]["target_percent"], 75)

                face_logs = [v for k, v in self.store.values.items() if k.startswith("face_logs/")]
                self.assertEqual(len(face_logs), 1)
                self.assertTrue(face_logs[0]["session_created"])

                # Connected App receives real-time snapshot update
                async with asyncio.timeout(2):
                    snap_msg = await app_ws.receive_json()
                self.assertEqual(snap_msg["type"], "snapshot")
                self.assertTrue(snap_msg["data"]["session"]["authorized"])
                self.assertEqual(snap_msg["data"]["session"]["user_id"], "2")

                # Face diagnostics records gateway_uart transport without leaking raw secrets
                diag = await (await self.client.get("/api/face/diagnostics", headers=self.api_headers)).json()
                self.assertEqual(diag["devices"]["ZXQL19027433"]["transport"], "gateway_uart")
                self.assertTrue(any(e["kind"] == "FACE_RECOGNITION" for e in diag["recent_events"]))
        finally:
            await app_ws.close()

    async def test_utf8_vietnamese_name_and_backend_name_lookup(self):
        async with self.client.ws_connect("/ws/gateway", headers=self.gw_headers) as gw:
            stamp = _local_stamp(-2)
            await gw.send_json({
                "type": "face_log",
                "seq": 11,
                "sn": "ZXQL19027433",
                "count": 1,
                "logindex": 12,
                "enrollid": "7",
                "name": "Nguyễn Hồng Vân",
                "time": stamp,
                "mode": "8",
                "event": "0",
            })
            ack = await self._recv_face_ack(gw)
            self.assertTrue(ack["ok"])
            self.assertEqual(self.store.values["session"]["name"], "Nguyễn Hồng Vân")

    async def test_disallowed_serial_and_missing_fields_rejected_without_closing_gateway(self):
        async with self.client.ws_connect("/ws/gateway", headers=self.gw_headers) as gw:
            # 1) Wrong serial
            await gw.send_json({
                "type": "face_log",
                "seq": 1,
                "sn": "FAKE_SERIAL_999",
                "enrollid": "2",
                "name": "van",
                "time": _local_stamp(-2),
                "mode": "8",
                "event": "0",
            })
            ack1 = await self._recv_face_ack(gw)
            self.assertFalse(ack1["ok"])
            self.assertEqual(ack1["reason"], "DEVICE_NOT_ALLOWED")

            # 2) Missing enrollid -> rejected cleanly, socket stays OPEN
            await gw.send_json({
                "type": "face_log",
                "seq": 2,
                "sn": "ZXQL19027433",
                "time": _local_stamp(-2),
                "mode": "8",
                "event": "0",
            })
            ack2 = await self._recv_face_ack(gw)
            self.assertFalse(ack2["ok"])
            self.assertEqual(ack2["reason"], "MISSING_ENROLLID")

            # 3) Missing time -> rejected cleanly, socket stays OPEN
            await gw.send_json({
                "type": "face_log",
                "seq": 3,
                "sn": "ZXQL19027433",
                "enrollid": "2",
                "mode": "8",
                "event": "0",
            })
            ack3 = await self._recv_face_ack(gw)
            self.assertFalse(ack3["ok"])
            self.assertEqual(ack3["reason"], "MISSING_TIME")

            # 4) Oversized payload (> 4096 B) -> rejected cleanly, socket stays OPEN
            await gw.send_json({
                "type": "face_log",
                "seq": 4,
                "sn": "ZXQL19027433",
                "enrollid": "2",
                "time": _local_stamp(-2),
                "mode": "8",
                "event": "0",
                "image": "A" * 5000,
            })
            ack4 = await self._recv_face_ack(gw)
            self.assertFalse(ack4["ok"])
            self.assertEqual(ack4["reason"], "PAYLOAD_TOO_LARGE")

            # 5) Gateway connection MUST still be open and accept valid log afterward
            await gw.send_json({
                "type": "face_log",
                "seq": 5,
                "sn": "ZXQL19027433",
                "enrollid": "2",
                "name": "van",
                "time": _local_stamp(-1),
                "mode": "8",
                "event": "0",
            })
            ack5 = await self._recv_face_ack(gw)
            self.assertTrue(ack5["ok"])
            self.assertEqual(ack5["seq"], 5)

    async def test_firestore_failure_never_issues_false_ack_and_retry_commits_cleanly(self):
        self.store.fail = True
        stamp = _local_stamp(-2)
        async with self.client.ws_connect("/ws/gateway", headers=self.gw_headers) as gw:
            await gw.send_json({
                "type": "face_log",
                "seq": 50,
                "sn": "ZXQL19027433",
                "count": 1,
                "logindex": 500,
                "enrollid": "2",
                "name": "van",
                "time": stamp,
                "mode": "8",
                "event": "0",
            })
            ack_fail = await self._recv_face_ack(gw)
            self.assertFalse(ack_fail["ok"])
            self.assertEqual(ack_fail["seq"], 50)
            self.assertEqual(ack_fail["reason"], "FIRESTORE_UNAVAILABLE")
            self.assertNotIn("session", self.store.values)
            self.assertIsNotNone(self.bridge.outbox.pending())

            # Firestore recovers; DevKit/AI08 retries same event with new UART seq
            self.store.fail = False
            await gw.send_json({
                "type": "face_log",
                "seq": 51,
                "sn": "ZXQL19027433",
                "count": 1,
                "logindex": 500,
                "enrollid": "2",
                "name": "van",
                "time": stamp,
                "mode": "8",
                "event": "0",
            })
            ack_ok = await self._recv_face_ack(gw)
            self.assertTrue(ack_ok["ok"])
            self.assertEqual(ack_ok["seq"], 51)
            self.assertTrue(ack_ok.get("session_created"))
            self.assertIn("session", self.store.values)
            self.assertIsNone(self.bridge.outbox.pending())

    async def test_duplicate_event_and_restart_ephemeral_sqlite_wipe_dedupes_via_firestore(self):
        stamp = _local_stamp(-3)
        async with self.client.ws_connect("/ws/gateway", headers=self.gw_headers) as gw:
            await gw.send_json({
                "type": "face_log",
                "seq": 70,
                "sn": "ZXQL19027433",
                "count": 1,
                "logindex": 700,
                "enrollid": "2",
                "name": "van",
                "time": stamp,
                "mode": "8",
                "event": "0",
            })
            ack1 = await self._recv_face_ack(gw)
            self.assertTrue(ack1["ok"])
            self.assertTrue(ack1.get("session_created"))
            first_sid = self.store.values["session"]["session_id"]

            # Resend same scan (e.g. lost ACK) with different UART seq & logindex
            await gw.send_json({
                "type": "face_log",
                "seq": 71,
                "sn": "ZXQL19027433",
                "count": 1,
                "logindex": 701,
                "enrollid": "2",
                "name": "van",
                "time": stamp,
                "mode": "8",
                "event": "0",
            })
            ack2 = await self._recv_face_ack(gw)
            self.assertTrue(ack2["ok"])
            self.assertTrue(ack2.get("duplicate"))
            self.assertFalse(ack2.get("session_created", False))
            self.assertEqual(self.store.values["session"]["session_id"], first_sid)

        # Simulate Render ephemeral SQLite wipe + logout before a late duplicate arrives
        self.store.values.pop("session", None)
        fresh_tmp = tempfile.TemporaryDirectory()
        try:
            fresh_bridge = Bridge(copy.deepcopy(self.cfg), Outbox(Path(fresh_tmp.name) / "fresh.sqlite3"), self.store)
            ack3 = await fresh_bridge.ingest_gateway_face_log({
                "type": "face_log",
                "seq": 1,
                "sn": "ZXQL19027433",
                "count": 1,
                "logindex": 700,
                "enrollid": "2",
                "name": "van",
                "time": stamp,
                "mode": "8",
                "event": "0",
            })
            self.assertTrue(ack3["ok"])
            self.assertTrue(ack3.get("duplicate"))
            self.assertFalse(ack3.get("session_created", False))
            # Must NEVER recreate a session from an already-committed historical face_logs entry
            self.assertNotIn("session", self.store.values)
            fresh_bridge.outbox.db.close()
        finally:
            fresh_tmp.cleanup()

    async def test_stale_historical_log_records_history_without_session_or_personalization(self):
        self.store.values["profiles/2"] = {
            "enabled": True,
            "revision": 1,
            "devices": {"rgb": True, "fan": True},
            "pump": {"enabled": True, "target_percent": 75},
        }
        old_stamp = _local_stamp(-300)  # 5 minutes old (> face_max_age_seconds=30)
        async with self.client.ws_connect("/ws/gateway", headers=self.gw_headers) as gw:
            await gw.send_json({
                "type": "face_log",
                "seq": 80,
                "sn": "ZXQL19027433",
                "count": 1,
                "logindex": 800,
                "enrollid": "2",
                "name": "van",
                "time": old_stamp,
                "mode": "8",
                "event": "0",
            })
            ack = await self._recv_face_ack(gw)
            self.assertTrue(ack["ok"])
            self.assertEqual(ack["reason"], "STALE_OR_INVALID_TIME")
            self.assertFalse(ack.get("session_created", False))
            self.assertNotIn("session", self.store.values)
            face_logs = [v for k, v in self.store.values.items() if k.startswith("face_logs/")]
            self.assertEqual(len(face_logs), 1)
            self.assertFalse(face_logs[0]["session_created"])
            self.assertEqual(face_logs[0]["date"], old_stamp)

    async def test_wrong_mode_and_unregistered_user_never_authorize(self):
        async with self.client.ws_connect("/ws/gateway", headers=self.gw_headers) as gw:
            # RFID card (mode=1) instead of Face (mode=8)
            await gw.send_json({
                "type": "face_log",
                "seq": 90,
                "sn": "ZXQL19027433",
                "enrollid": "2",
                "name": "van",
                "time": _local_stamp(-2),
                "mode": "1",
                "event": "0",
            })
            ack_mode = await self._recv_face_ack(gw)
            self.assertTrue(ack_mode["ok"])
            self.assertEqual(ack_mode["reason"], "FACE_MODE_NOT_CONFIGURED_OR_NOT_FACE")
            self.assertNotIn("session", self.store.values)

            # Unregistered user
            await gw.send_json({
                "type": "face_log",
                "seq": 91,
                "sn": "ZXQL19027433",
                "enrollid": "99",
                "name": "stranger",
                "time": _local_stamp(-2),
                "mode": "8",
                "event": "0",
            })
            ack_unreg = await self._recv_face_ack(gw)
            self.assertTrue(ack_unreg["ok"])
            self.assertEqual(ack_unreg["reason"], "UNREGISTERED_OR_FAILED")
            self.assertNotIn("session", self.store.values)

    async def test_batch_partial_firestore_failure_never_acks_whole_batch(self):
        s1 = _local_stamp(-5)
        s2 = _local_stamp(-2)
        orig_update = self.store.update
        calls = {"n": 0}

        def fail_on_second(values):
            calls["n"] += 1
            if calls["n"] == 2:
                raise OSError("Simulated Firestore failure on 2nd record")
            return orig_update(values)

        self.store.update = fail_on_second
        async with self.client.ws_connect("/ws/gateway", headers=self.gw_headers) as gw:
            batch = {
                "type": "face_log",
                "seq": 100,
                "sn": "ZXQL19027433",
                "count": 2,
                "logindex": 1000,
                "record": [
                    {"enrollid": "2", "name": "van", "time": s1, "mode": "8", "event": "0"},
                    {"enrollid": "7", "name": "Nguyễn Hồng Vân", "time": s2, "mode": "8", "event": "0"},
                ],
            }
            await gw.send_json(batch)
            ack_fail = await self._recv_face_ack(gw)
            self.assertFalse(ack_fail["ok"])
            self.assertEqual(ack_fail["reason"], "FIRESTORE_UNAVAILABLE")

            # Restore Firestore and retry entire batch: record #1 dedupes, record #2 commits
            self.store.update = orig_update
            batch["seq"] = 101
            await gw.send_json(batch)
            ack_ok = await self._recv_face_ack(gw)
            self.assertTrue(ack_ok["ok"])
            self.assertEqual(ack_ok["count"], 2)
            self.assertTrue(ack_ok.get("duplicate"))
            face_logs = [v for k, v in self.store.values.items() if k.startswith("face_logs/")]
            self.assertEqual(len(face_logs), 2)

    async def test_pub_chat_backward_compatibility_still_works(self):
        async with self.client.ws_connect("/pub/chat") as face:
            await face.send_str(json.dumps({"cmd": "reg", "sn": "ZXQL19027433"}))
            reg = json.loads(await face.receive_str())
            self.assertEqual(reg["ret"], "reg")
            self.assertTrue(reg["result"])
            await face.send_str(json.dumps({
                "cmd": "sendlog",
                "sn": "ZXQL19027433",
                "logindex": 1,
                "record": [{"enrollid": 2, "name": "van", "time": _local_stamp(-2), "mode": 8, "event": 0}],
            }))
            while True:
                msg = json.loads(await face.receive_str())
                if msg.get("ret") == "sendlog":
                    self.assertTrue(msg["result"])
                    break
                if msg.get("cmd") == "getuserlist":
                    await face.send_str(json.dumps({"ret": "getuserlist", "result": True, "count": 0, "record": []}))
        await self.bridge.sync_once()
        self.assertIn("session", self.store.values)
        self.assertEqual(self.store.values["session"]["user_id"], "2")


if __name__ == "__main__":
    unittest.main()
