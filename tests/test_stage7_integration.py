"""Stage 7.5 cross-layer integration & security verification tests.

Exercises the exact wire formats shared by:
  - ESP32-D DevKit (DevkitFaceProtocol.h -> BuildUartFaceLogJson / ParseUartFaceAckJson)
  - ESP32-S3 (smart_bathroom.cc -> /ws/gateway forwarding)
  - Render Backend (lan_hub.py + face_bridge.py + Firestore + Personalization + App WS)
Plus static security/hygiene checks on DevKit/S3/Server source files.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import json
from pathlib import Path
import sys
import tempfile
import unittest
from zoneinfo import ZoneInfo

from aiohttp.test_utils import TestClient, TestServer

ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = ROOT.parent
sys.path.insert(0, str(ROOT / "server"))
sys.path.insert(0, str(ROOT / "tests"))

from face_bridge import Bridge, Outbox, create_app
from test_system import FakeStore, config


def _vn_stamp(offset_s: int = -2) -> str:
    return (datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")) + timedelta(seconds=offset_s)).strftime("%Y-%m-%d %H:%M:%S")


class Stage7CrossLayerIntegrationTests(unittest.IsolatedAsyncioTestCase):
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
        self.bridge = Bridge(self.cfg, Outbox(Path(self.tmp.name) / "events.sqlite3"), self.store)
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

    async def test_interleaved_snapshots_control_and_face_log_never_block_or_corrupt(self):
        self.store.values["profiles/2"] = {
            "enabled": True,
            "revision": 3,
            "devices": {"rgb": True, "fan": True},
            "pump": {"enabled": True, "target_percent": 75},
        }
        app_ws = await self.client.ws_connect("/ws/app")
        await app_ws.send_json({"type": "auth", "key": self.cfg["api_key"]})
        self.assertEqual((await app_ws.receive_json())["type"], "ready")
        await app_ws.receive_json()  # initial snapshot
        try:
            async with self.client.ws_connect("/ws/gateway", headers=self.gw_headers) as gw:
                # 1) S3 sends normal sensor snapshot (SHT30 + MQ135 + relays)
                snap_payload = {
                    "type": "snapshot",
                    "manual_control_supported": True,
                    "control_id": self.hub.control_id,
                    "manual_session_valid": True,
                    "telemetry": {
                        "devkit_online": True,
                        "manual_authorized": True,
                        "sht30_ok": True,
                        "temperature": 30.5,
                        "humidity": 54.2,
                        "mq135": 980,
                        "pir": 1,
                        "fan": "off",
                        "light": "on",
                        "pump": "off",
                    },
                }
                await gw.send_json(snap_payload)

                # 2) Immediately send DevKit-formatted face_log over the SAME /ws/gateway socket
                stamp = _vn_stamp(-2)
                devkit_uart_line = (
                    f'{{"type":"face_log","seq":1,"count":1,"logindex":42,'
                    f'"sn":"ZXQL19027433","enrollid":"2","name":"van",'
                    f'"time":"{stamp}","mode":"8","event":"0"}}'
                )
                self.assertLess(len(devkit_uart_line.encode("utf-8")), 512)
                await gw.send_str(devkit_uart_line)

                # 3) Send another S3 snapshot right behind face_log (proves zero head-of-line blocking)
                snap_payload["telemetry"]["temperature"] = 30.6
                await gw.send_json(snap_payload)

                # 4) Receive face_log_ack back for S3 -> UART2 -> DevKit -> AI08
                ack = None
                async with asyncio.timeout(3):
                    while ack is None:
                        msg = await gw.receive_json()
                        if msg.get("type") == "face_log_ack":
                            ack = msg
                self.assertTrue(ack["ok"])
                self.assertEqual(ack["seq"], 1)
                self.assertEqual(ack["count"], 1)
                self.assertEqual(ack["logindex"], 42)
                self.assertTrue(ack.get("session_created"))
                # Must fit inside S3 FaceAckPacket (256 bytes)
                self.assertLess(len(json.dumps(ack, ensure_ascii=False).encode("utf-8")), 256)

                # 5) App receives committed session + SHT30 aliases intact
                async with asyncio.timeout(2):
                    app_msg = await app_ws.receive_json()
                self.assertEqual(app_msg["type"], "snapshot")
                self.assertTrue(app_msg["data"]["session"]["authorized"])
                self.assertEqual(app_msg["data"]["session"]["user_id"], "2")
                self.assertEqual(app_msg["data"]["telemetry"]["temperature_c"], 30.6)
                self.assertEqual(app_msg["data"]["telemetry"]["humidity_pct"], 54.2)

                # 6) Verify zero secrets leaked in ACK or diagnostics
                ack_raw = json.dumps(ack)
                self.assertNotIn(self.cfg["gateway_key"], ack_raw)
                self.assertNotIn(self.cfg["api_key"], ack_raw)
        finally:
            await app_ws.close()

    def test_security_hygiene_no_hardcoded_secrets_or_password_logs(self):
        devkit_dir = REPO_ROOT / "ESP32_Devkit" / "Bathroom_DevKit_UART"
        example_cfg = (devkit_dir / "devkit_face_config.example.h").read_text(encoding="utf-8")
        self.assertIn("REPLACE_WITH_WPA2_PASSWORD", example_cfg)
        self.assertNotIn("SmartBath123", example_cfg)

        gitignore = (REPO_ROOT / "ESP32_Devkit" / ".gitignore").read_text(encoding="utf-8")
        self.assertIn("devkit_face_config.h", gitignore)

        bridge_cpp = (devkit_dir / "DevkitFaceBridge.cpp").read_text(encoding="utf-8")
        # Password macro must only be passed to WiFi.softAP / static_assert, never printed to Serial
        for line in bridge_cpp.splitlines():
            if "Serial." in line:
                self.assertNotIn("SB_FACE_AP_PASSWORD", line)

        # Ensure GPIO pinout lines in HardwareConfig.h were NOT altered
        hw_cfg = (devkit_dir / "HardwareConfig.h").read_text(encoding="utf-8")
        for expected in (
            "#define SB_PIN_RGB_DATA       13",
            "#define SB_PIN_UART_RX        16",
            "#define SB_PIN_UART_TX        17",
            "#define SB_PIN_BUZZER         18",
            "#define SB_PIN_CCT_CH_A       19",
            "#define SB_PIN_I2C_SDA        21",
            "#define SB_PIN_I2C_SCL        22",
            "#define SB_PIN_RELAY_FAN      25",
            "#define SB_PIN_CCT_CH_B       26",
            "#define SB_PIN_PIR            27",
            "#define SB_PIN_RELAY_BATHTUB  32",
            "#define SB_PIN_RELAY_SHOWER   33",
            "#define SB_PIN_MQ135_AO       35",
        ):
            self.assertIn(expected, hw_cfg)


if __name__ == "__main__":
    unittest.main()
