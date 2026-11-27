import copy
import json
from pathlib import Path
import tempfile
import time
import unittest

from aiohttp.test_utils import TestClient, TestServer
from test_system import FakeStore, config
from face_bridge import Bridge, Outbox, create_app
from firestore_store import document_path


class Gateway:
    closed = False

    def __init__(self):
        self.messages = []

    async def send_json(self, message, **kwargs):
        self.messages.append(copy.deepcopy(message))

    async def close(self, **kwargs):
        self.closed = True


class HardwareFeaturesTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.cfg = config()
        self.cfg["gateway_key"] = "g" * 40
        self.store = FakeStore()
        self.bridge = Bridge(self.cfg, Outbox(Path(self.temp.name) / "test.sqlite"), self.store)
        app = create_app(self.bridge)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()
        self.hub = self.bridge.hub
        await self.hub.stop(app)
        session = dict(
            authorized=True,
            session_id="face_2",
            user_id="2",
            name="Vân",
            started_at=time.time(),
            expires_at=time.time() + 1200,
        )
        self.hub.accept_session(session)
        self.hub.gateway, self.hub.last_gateway = Gateway(), time.monotonic()
        self.hub.gateway_state = dict(
            online_music_supported=True,
            manual_control_supported=True,
            bathtub_timed_fill_supported=True,
            shower_control_supported=True,
            air_buzzer_supported=True,
            smart_cct_supported=True,
            control_id=self.hub.control_id,
            manual_session_valid=True,
            session_valid=True,
            session_id="face_2",
            telemetry=dict(
                devkit_online=True,
                manual_authorized=True,
                manual_session_id=self.hub.control_id,
                fan="off",
                fan_mode="AUTO",
                fan_reason="idle",
                light="off",
                pump="off",
                mq135=800,
                air=dict(
                    raw_adc=800,
                    pin_mv=645,
                    ao_mv=1290,
                    divider_ratio=2.0,
                    rs_ohm=28759.7,
                    r0_ohm=None,
                    calibrated=False,
                    mq135=800,
                    processed_value=800,
                    unit="adc_12bit",
                    baseline=0,
                    warning_threshold=1200,
                    danger_threshold=1800,
                    hysteresis=150,
                    scale_factor=1.0,
                    sensor_state="SENSOR_READY",
                    status="NORMAL",
                    state="normal",
                    sensor_ready=True,
                    adc_saturated=False,
                    alert=False,
                    buzzer_on=False,
                    alarm_muted=False,
                    sensor_fault=False,
                    config_source="default",
                    alert_duration_ms=0,
                ),
                bathtub=dict(
                    state="needs_calibration",
                    relay_on=False,
                    volume_confirmed=False,
                    level_valid=False,
                    estimated_ml=0,
                    estimated_real_l=0.0,
                    estimated_percent=0,
                    target_percent=0,
                    target_ml=0,
                    elapsed_ms=0,
                    remaining_ms=0,
                    max_run_ms=50000,
                    sensor_measured=False,
                ),
                shower=dict(
                    state="off",
                    enabled=False,
                    is_on=False,
                    status="off",
                    elapsed_ms=0,
                    max_run_ms=600000,
                ),
            ),
        )
        self.headers = {"X-API-Key": self.cfg["api_key"]}

    async def asyncTearDown(self):
        await self.client.close()
        self.bridge.outbox.db.close()
        self.temp.cleanup()

    def test_bathtub_4level_incremental_midstop_offline_autostop_and_reset_guard(self):
        # Mirrors BathtubPumpController.h (1000 mL == 100 L, 45.0 s full fill, offline autonomous stop)
        cap_ml = 1000.0
        full_s = 45.0
        flow = cap_ml / full_s

        class TubSim:
            def __init__(self):
                self.running = False
                self.confirmed = False
                self.cur_ml = 0.0
                self.start_ml = 0.0
                self.target_ml = 0.0
                self.started_ms = 0
                self.planned_ms = 0
                self.state = "needs_calibration"
                self.last_cmd = ""

            def confirm_empty(self):
                self.running = False
                self.confirmed = True
                self.cur_ml = 0.0
                self.state = "idle"

            def start_fill(self, pct, now_ms, cid):
                if cid == self.last_cmd:
                    return "duplicate"
                if pct not in (25, 50, 75, 100):
                    return "invalid"
                if not self.confirmed:
                    return "needs_confirmation"
                self.last_cmd = cid
                desired = cap_ml * pct / 100.0
                if self.cur_ml >= desired - 0.5:
                    self.running = False
                    self.state = "completed"
                    return "already_reached"
                self.target_ml = desired
                self.start_ml = self.cur_ml
                self.started_ms = now_ms
                self.planned_ms = round(((desired - self.cur_ml) / flow) * 1000.0)
                self.running = True
                self.state = "filling"
                return "started"

            def stop(self, now_ms):
                if self.running:
                    self.cur_ml = min(self.target_ml, self.start_ml + ((now_ms - self.started_ms) / 1000.0) * flow)
                    self.running = False
                    self.state = "stopped"

            def tick(self, now_ms, server_online=True):
                # Autonomous local timer completes and auto-stops even when server_online=False!
                if not self.running:
                    return False
                elapsed = now_ms - self.started_ms
                self.cur_ml = min(self.target_ml, self.start_ml + (elapsed / 1000.0) * flow)
                if elapsed >= self.planned_ms:
                    self.cur_ml = self.target_ml
                    self.running = False
                    self.state = "completed"
                    return True
                return False

        t = TubSim()
        # Reset/boot guard: cannot fill before confirming empty
        self.assertEqual(t.start_fill(25, 0, "c1"), "needs_confirmation")
        t.confirm_empty()
        # 1. Fill 0% -> 25% (11250 ms)
        self.assertEqual(t.start_fill(25, 1000, "c2"), "started")
        self.assertEqual(t.planned_ms, 11250)
        self.assertTrue(t.tick(12250, server_online=True))
        self.assertAlmostEqual(t.cur_ml, 250.0, places=1)
        # 2. Incremental 25% -> 75% (+500 mL = 22500 ms), server disconnects mid-fill -> STILL auto-stops!
        self.assertEqual(t.start_fill(75, 20000, "c3"), "started")
        self.assertEqual(t.planned_ms, 22500)
        self.assertFalse(t.tick(30000, server_online=False))
        self.assertTrue(t.tick(42500, server_online=False))
        self.assertFalse(t.running)
        self.assertEqual(t.state, "completed")
        self.assertAlmostEqual(t.cur_ml, 750.0, places=1)
        # 3. Duplicate command_id ignored
        self.assertEqual(t.start_fill(100, 43000, "c3"), "duplicate")
        # 4. Target lower than current (50% < 75%) never starts pump or drains
        self.assertEqual(t.start_fill(50, 44000, "c4"), "already_reached")
        self.assertAlmostEqual(t.cur_ml, 750.0, places=1)
        # 5. Mid-stop preserves pumped volume accurately
        self.assertEqual(t.start_fill(100, 50000, "c5"), "started")
        t.stop(55625)  # +5.625s = +125 mL -> 875 mL
        self.assertEqual(t.state, "stopped")
        self.assertAlmostEqual(t.cur_ml, 875.0, places=1)

    def test_smart_cct_mosfet_channel_mapping_midnight_wrap_and_next_switch(self):
        # Mirrors SmartCctController.h: Ch A GPIO19 = Warm (confirmed), Ch B GPIO26 = White (configurable)
        WARM_PIN, WHITE_PIN = 19, 26

        class CctSim:
            def __init__(self):
                self.enabled = False
                self.user_forced_on = False
                self.mode = "AUTO"
                self.manual_color = "WARM"
                self.white_min = 6 * 60
                self.warm_min = 18 * 60
                self.sim_min = -1
                self.warm_high = False
                self.white_high = False
                self.writes = []

            def scheduled(self, m):
                if m < 0:
                    return "OFF"
                if self.white_min < self.warm_min:
                    is_w = self.white_min <= m < self.warm_min
                else:
                    is_w = (m >= self.white_min) or (m < self.warm_min)
                return "WHITE" if is_w else "WARM"

            def next_switch(self, m):
                if m < 0:
                    return ""
                nxt = self.warm_min if self.scheduled(m) == "WHITE" else self.white_min
                return f"{nxt // 60:02d}:{nxt % 60:02d}"

            def effective(self):
                if not self.enabled:
                    return "OFF"
                if self.mode == "MANUAL":
                    return self.manual_color
                if self.sim_min < 0:
                    return self.manual_color if self.user_forced_on else "OFF"
                return self.scheduled(self.sim_min)

            def sync(self):
                eff = self.effective()
                want_w = eff == "WHITE"
                want_m = eff == "WARM"
                self.writes = []
                if self.white_high and not want_w:
                    self.writes.append((WHITE_PIN, False))
                    self.white_high = False
                if self.warm_high and not want_m:
                    self.writes.append((WARM_PIN, False))
                    self.warm_high = False
                if not self.white_high and want_w:
                    self.writes.append((WHITE_PIN, True))
                    self.white_high = True
                if not self.warm_high and want_m:
                    self.writes.append((WARM_PIN, True))
                    self.warm_high = True

        c = CctSim()
        # Unsynced clock stays OFF in AUTO
        self.assertEqual(c.effective(), "OFF")
        # 06:00 -> WHITE (GPIO26 HIGH), next switch 18:00
        c.enabled, c.sim_min = True, 6 * 60
        c.sync()
        self.assertEqual((c.warm_high, c.white_high), (False, True))
        self.assertEqual(c.next_switch(6 * 60), "18:00")
        # 18:00 -> WARM (GPIO26 LOW BEFORE GPIO19 HIGH), next switch 06:00
        c.sim_min = 18 * 60
        c.sync()
        self.assertEqual(c.writes, [(WHITE_PIN, False), (WARM_PIN, True)])
        self.assertEqual(c.next_switch(18 * 60), "06:00")
        # Midnight wrap schedule: WHITE 22:00 -> 06:00
        c.white_min, c.warm_min = 22 * 60, 6 * 60
        self.assertEqual(c.scheduled(23 * 60), "WHITE")
        self.assertEqual(c.scheduled(2 * 60), "WHITE")
        self.assertEqual(c.scheduled(12 * 60), "WARM")
        # OFF at boundary never turns ON
        c.enabled, c.sim_min = False, 22 * 60
        c.sync()
        self.assertEqual((c.warm_high, c.white_high), (False, False))

    def test_mq135_3tier_hysteresis_5s_confirm_mute_escalation_and_auto_fan(self):
        # Mirrors upgraded AirQualityController.h (authentic 12-bit 0..4095, warn=1200, danger=1800, hyst=150)
        warn_thr, danger_thr, hyst, confirm_ms, fault_ms = 1200, 1800, 150, 5000, 3000

        class AirSim:
            def __init__(self):
                self.sensor_state = "SENSOR_WARMUP"
                self.level = "SENSOR_WARMUP"
                self.muted = False
                self.muted_level = "NORMAL"
                self.warn_since = 0
                self.danger_since = 0
                self.down_since = 0
                self.fault_since = 0
                self.sat_since = 0
                self.recover_since = 0

            def tick(self, now, raw_adc, pin_mv=None):
                if pin_mv is None:
                    pin_mv = round(raw_adc * 3300 / 4095)
                low_fault = raw_adc <= 15 or pin_mv <= 25
                low_ok = raw_adc >= 40 and pin_mv >= 50
                sat_now = raw_adc >= 3950 or pin_mv >= 3050
                sat_ok = raw_adc < 3800 and pin_mv < 2900

                if self.sensor_state == "SENSOR_ERROR":
                    if low_ok and not sat_now:
                        self.recover_since = self.recover_since or now
                        if now - self.recover_since >= confirm_ms:
                            self.sensor_state = "SENSOR_READY" if now >= 20000 else "SENSOR_WARMUP"
                            self.level = "NORMAL" if self.sensor_state == "SENSOR_READY" else "SENSOR_WARMUP"
                            self.recover_since = 0
                    else:
                        self.recover_since = 0
                    return
                if self.sensor_state == "ADC_SATURATED":
                    if sat_ok and not low_fault:
                        self.recover_since = self.recover_since or now
                        if now - self.recover_since >= confirm_ms:
                            self.sensor_state = "SENSOR_READY" if now >= 20000 else "SENSOR_WARMUP"
                            self.level = "NORMAL" if self.sensor_state == "SENSOR_READY" else "SENSOR_WARMUP"
                            self.recover_since = 0
                    else:
                        self.recover_since = 0
                    return
                if low_fault:
                    self.sat_since = self.warn_since = self.danger_since = 0
                    self.fault_since = self.fault_since or now
                    if now - self.fault_since >= fault_ms:
                        self.sensor_state = self.level = "SENSOR_ERROR"
                        self.muted = False
                    return
                self.fault_since = 0
                if sat_now:
                    self.warn_since = self.danger_since = 0
                    self.sat_since = self.sat_since or now
                    if now - self.sat_since >= fault_ms:
                        self.sensor_state = self.level = "ADC_SATURATED"
                        self.muted = False
                    return
                self.sat_since = 0
                if self.sensor_state == "SENSOR_WARMUP":
                    if now >= 20000:
                        self.sensor_state = "SENSOR_READY"
                        self.level = "NORMAL"
                    return
                val = raw_adc
                if self.level == "NORMAL":
                    if val >= danger_thr:
                        self.danger_since = self.danger_since or now
                        if now - self.danger_since >= confirm_ms:
                            self.level = "DANGER"
                            self.muted = False
                    elif val >= warn_thr:
                        self.danger_since = 0
                        self.warn_since = self.warn_since or now
                        if now - self.warn_since >= confirm_ms:
                            self.level = "WARNING"
                            self.muted = False
                    else:
                        self.warn_since = self.danger_since = 0
                elif self.level == "WARNING":
                    if val >= danger_thr:
                        self.down_since = 0
                        self.danger_since = self.danger_since or now
                        if now - self.danger_since >= confirm_ms:
                            self.level = "DANGER"
                            if self.muted and self.muted_level == "WARNING":
                                self.muted = False
                    elif val < warn_thr - hyst:
                        self.danger_since = 0
                        self.down_since = self.down_since or now
                        if now - self.down_since >= confirm_ms:
                            self.level = "NORMAL"
                            self.muted = False
                    else:
                        self.danger_since = self.down_since = 0
                elif self.level == "DANGER":
                    if val < danger_thr - hyst:
                        self.down_since = self.down_since or now
                        if now - self.down_since >= confirm_ms:
                            self.level = "NORMAL" if val < warn_thr - hyst else "WARNING"
                            self.down_since = 0
                    else:
                        self.down_since = 0

            def mute(self):
                if self.sensor_state == "SENSOR_READY" and self.level in ("WARNING", "DANGER"):
                    self.muted = True
                    self.muted_level = self.level

            def buzzer_active(self):
                return self.sensor_state == "SENSOR_READY" and self.level in ("WARNING", "DANGER") and not self.muted

            def auto_fan(self):
                return self.sensor_state == "SENSOR_READY" and self.level in ("WARNING", "DANGER")

        a = AirSim()
        a.tick(5000, 800)
        self.assertEqual(a.sensor_state, "SENSOR_WARMUP")
        self.assertEqual(a.level, "SENSOR_WARMUP")
        a.tick(20000, 800)
        self.assertEqual(a.sensor_state, "SENSOR_READY")
        self.assertEqual(a.level, "NORMAL")
        self.assertFalse(a.buzzer_active())
        self.assertFalse(a.auto_fan())
        # Exceed 1200 for <5s -> still NORMAL; >=5s -> WARNING + Buzzer + Auto Fan
        a.tick(25000, 1300)
        a.tick(29000, 1300)
        self.assertEqual(a.level, "NORMAL")
        a.tick(30000, 1300)
        self.assertEqual(a.level, "WARNING")
        self.assertTrue(a.buzzer_active())
        self.assertTrue(a.auto_fan())
        # Mute buzzer -> buzzer OFF, status stays WARNING, fan stays ON
        a.mute()
        self.assertFalse(a.buzzer_active())
        self.assertEqual(a.level, "WARNING")
        self.assertTrue(a.auto_fan())
        # Escalate to DANGER (>=1800 for 5s) -> re-triggers buzzer even though WARNING was muted!
        a.tick(35000, 1900)
        a.tick(40000, 1900)
        self.assertEqual(a.level, "DANGER")
        self.assertTrue(a.buzzer_active())
        # Hysteresis: 1700 stays DANGER (> 1800-150=1650); 1600 for 5s -> WARNING; 1100 stays WARNING; 1000 -> NORMAL
        a.tick(45000, 1700)
        a.tick(51000, 1700)
        self.assertEqual(a.level, "DANGER")
        a.tick(55000, 1600)
        a.tick(60000, 1600)
        self.assertEqual(a.level, "WARNING")
        a.tick(65000, 1100)
        a.tick(71000, 1100)
        self.assertEqual(a.level, "WARNING")
        a.tick(75000, 1000)
        a.tick(80000, 1000)
        self.assertEqual(a.level, "NORMAL")
        self.assertFalse(a.auto_fan())
        # ADC saturation (>=3950 for 3s) -> ADC_SATURATED, buzzer OFF, fan OFF; single dip to 3900 must NOT exit!
        a.tick(85000, 4095)
        a.tick(88000, 4095)
        self.assertEqual(a.sensor_state, "ADC_SATURATED")
        self.assertEqual(a.level, "ADC_SATURATED")
        self.assertFalse(a.buzzer_active())
        self.assertFalse(a.auto_fan())
        a.tick(90000, 3900)
        self.assertEqual(a.sensor_state, "ADC_SATURATED")
        # Drops cleanly below 3800 for 5s -> recovers cleanly to SENSOR_READY / NORMAL (no fake DANGER)
        a.tick(95000, 800)
        a.tick(100000, 800)
        self.assertEqual(a.sensor_state, "SENSOR_READY")
        self.assertEqual(a.level, "NORMAL")
        # Shorted to GND (raw <= 15 for 3s) -> SENSOR_ERROR, buzzer OFF
        a.tick(105000, 5, pin_mv=10)
        a.tick(108000, 5, pin_mv=10)
        self.assertEqual(a.sensor_state, "SENSOR_ERROR")
        self.assertFalse(a.buzzer_active())

    def test_firestore_paths_for_all_collections(self):
        self.assertEqual(document_path("room1", "hardware_calibration"), "rooms/room1/state/hardware_calibration")
        self.assertEqual(document_path("room1", "smart_cct"), "rooms/room1/state/smart_cct")
        self.assertEqual(document_path("room1", "air_alerts/air_1"), "rooms/room1/air_alerts/air_1")
        self.assertEqual(document_path("room1", "pump_logs/pump_1"), "rooms/room1/pump_logs/pump_1")
        self.assertEqual(document_path("room1", "cct_logs/cct_1"), "rooms/room1/cct_logs/cct_1")

    async def test_deprecated_mist_and_shower_intensity_are_rejected(self):
        # Mist permanently removed
        mist_resp = await self.client.post(
            "/api/command",
            headers=self.headers,
            json={"device": "mist", "state": "on", "transport": "lan", "authority": "manual"},
        )
        self.assertEqual(mist_resp.status, 409)
        self.assertEqual((await mist_resp.json())["error"], "MIST_REMOVED")

        # Shower ON/OFF succeeds; requesting any intensity level is rejected
        on = await self.client.post("/api/shower/control", headers=self.headers, json={"state": "on"})
        self.assertEqual(on.status, 202, await on.text())
        cmd = self.hub.gateway.messages[-1]
        self.assertEqual(cmd["device"], "shower")
        self.assertEqual(cmd["state"], "on")
        self.hub.finish(cmd["id"], dict(cmd, status="applied", reason="SHOWER_UPDATED", timestamp=time.time()))

        for lvl in ("WEAK", "NORMAL", "STRONG"):
            rej = await self.client.post("/api/shower/control", headers=self.headers, json={"state": "on", "level": lvl})
            self.assertEqual(rej.status, 409)
            self.assertEqual((await rej.json())["error"], "SHOWER_INTENSITY_NOT_SUPPORTED")

        # Shower maxRunTime config endpoint
        cfg_ok = await self.client.post("/api/shower/config", headers=self.headers, json={"max_run_ms": 300000})
        self.assertEqual(cfg_ok.status, 200)
        self.assertEqual((await cfg_ok.json())["max_run_ms"], 300000)
        self.assertEqual(self.hub.gateway.messages[-1]["type"], "shower_config")
        self.assertEqual(self.hub.gateway.messages[-1]["max_run_ms"], 300000)

        cfg_bad = await self.client.post("/api/shower/config", headers=self.headers, json={"max_run_ms": 5000})
        self.assertEqual(cfg_bad.status, 400)

    async def test_smart_cct_lighting_schedule_and_history_logging(self):
        st_resp = await self.client.get("/api/light/state", headers=self.headers)
        self.assertEqual(st_resp.status, 200)
        initial = (await st_resp.json())["light"]
        self.assertFalse(initial["isOn"])
        self.assertEqual(initial["mode"], "AUTO")
        self.assertEqual(initial["dayStartTime"], "06:00")
        self.assertEqual(initial["nightStartTime"], "18:00")

        # Turn ON in MANUAL WARM
        warm_resp = await self.client.post(
            "/api/light/control",
            headers=self.headers,
            json={"enabled": True, "mode": "MANUAL", "manual_color": "WARM"},
        )
        self.assertEqual(warm_resp.status, 202)
        cmd = self.hub.gateway.messages[-1]
        self.assertEqual(cmd["cct_mode"], "MANUAL")
        self.assertEqual(cmd["cct_color"], "WARM")
        self.hub.finish(cmd["id"], dict(cmd, status="applied", reason="CCT_UPDATED", timestamp=time.time()))

        # Telemetry transition logs into /api/light/history
        self.hub.observe_hardware_events({
            "light": "off",
            "cct": {"enabled": False, "mode": "AUTO", "manual_color": "WARM", "effective_color": "OFF", "requested_color": "WARM", "white_start": "06:00", "warm_start": "18:00", "next_switch_time": "06:00", "time_synced": True, "local_time": "19:00", "period": "NIGHT", "ch_a_gpio19": False, "ch_b_gpio26": False, "auto_switched": False},
        })
        self.hub.observe_hardware_events({
            "light": "on",
            "cct": {"enabled": True, "mode": "AUTO", "manual_color": "WARM", "effective_color": "WARM", "requested_color": "WARM", "white_start": "06:00", "warm_start": "18:00", "next_switch_time": "06:00", "time_synced": True, "local_time": "19:00", "period": "NIGHT", "ch_a_gpio19": True, "ch_b_gpio26": False, "auto_switched": True},
        })
        hist_resp = await self.client.get("/api/light/history", headers=self.headers)
        self.assertEqual(hist_resp.status, 200)
        hist = (await hist_resp.json())["history"]
        self.assertTrue(any(item["current_color"] == "WARM" and item["auto_switched"] for item in hist))

        # Schedule validation rejects identical/invalid HH:MM
        for ws, ms in [("06:00", "06:00"), ("25:00", "18:00"), ("6:00", "18:00")]:
            bad = await self.client.post("/api/light/schedule", headers=self.headers, json={"white_start": ws, "warm_start": ms})
            self.assertEqual(bad.status, 400)

    async def test_bathtub_requires_confirm_empty_then_accepts_4_levels(self):
        bad = await self.client.post("/api/bathtub/fill", headers=self.headers, json={"target_percent": 60})
        self.assertEqual(bad.status, 400)
        unconfirmed = await self.client.post("/api/bathtub/fill", headers=self.headers, json={"target_percent": 50})
        self.assertEqual(unconfirmed.status, 409)
        self.assertEqual((await unconfirmed.json())["error"], "TUB_CONFIRMATION_REQUIRED")

        confirm = await self.client.post("/api/bathtub/confirm-empty", headers=self.headers, json={})
        self.assertEqual(confirm.status, 202)
        cmd = self.hub.gateway.messages[-1]
        self.assertEqual(cmd["pump_action"], "confirm_empty")
        self.hub.finish(cmd["id"], dict(cmd, status="applied", reason="TUB_CONFIRMED_EMPTY", timestamp=time.time()))

        self.hub.gateway_state["telemetry"]["bathtub"]["volume_confirmed"] = True
        self.hub.gateway_state["telemetry"]["bathtub"]["state"] = "idle"
        for pct in (25, 50, 75, 100):
            resp = await self.client.post("/api/bathtub/fill", headers=self.headers, json={"target_percent": pct})
            self.assertEqual(resp.status, 202, await resp.text())
            sent = self.hub.gateway.messages[-1]
            self.assertEqual(sent["target_percent"], pct)
            self.hub.finish(sent["id"], dict(sent, status="applied", reason="FILL_STARTED", timestamp=time.time()))

    async def test_air_quality_3tier_mute_fan_mode_and_history(self):
        # 1. Invalid / out-of-12-bit-scale thresholds (including old 5000/5500) are rejected!
        for bad_payload in (
            {"warning_threshold": 5000, "danger_threshold": 5500, "hysteresis": 200},
            {"warning_threshold": 2700, "danger_threshold": 2800, "hysteresis": 150},
            {"warning_threshold": 3600, "danger_threshold": 4000, "hysteresis": 150},
        ):
            bad = await self.client.post("/api/air-quality/config", headers=self.headers, json=bad_payload)
            self.assertEqual(bad.status, 400)

        # 2. Valid 12-bit 3-tier thresholds (default 1200 / 1800 / 150) persisted & forwarded
        ok = await self.client.post(
            "/api/air-quality/config",
            headers=self.headers,
            json={"warning_threshold": 1200, "danger_threshold": 1800, "hysteresis": 150, "baseline": 800},
        )
        self.assertEqual(ok.status, 200)
        data = await ok.json()
        self.assertEqual(data["warning_threshold"], 1200)
        self.assertEqual(data["danger_threshold"], 1800)
        self.assertEqual(data["unit"], "adc_12bit")
        self.assertEqual(data["scale_factor"], 1.0)
        self.assertTrue(data["delivered"])
        self.assertEqual(self.hub.gateway.messages[-1]["type"], "air_config")

        # 3. Clean-air calibration allowed when SENSOR_READY, blocked when ADC_SATURATED
        cal_ok = await self.client.post("/api/air-quality/calibrate", headers=self.headers, json={"auto_thresholds": True})
        self.assertEqual(cal_ok.status, 200)
        self.assertEqual(self.hub.gateway.messages[-1], {"type": "air_calibrate", "auto_thresholds": True})

        self.hub.gateway_state["telemetry"]["air"]["sensor_state"] = "ADC_SATURATED"
        self.hub.gateway_state["telemetry"]["air"]["adc_saturated"] = True
        cal_bad = await self.client.post("/api/air-quality/calibrate", headers=self.headers, json={})
        self.assertEqual(cal_bad.status, 400)
        self.hub.gateway_state["telemetry"]["air"]["sensor_state"] = "SENSOR_READY"
        self.hub.gateway_state["telemetry"]["air"]["adc_saturated"] = False

        # 4. Mute endpoint forwards air_mute
        mute_resp = await self.client.post("/api/air-quality/mute", headers=self.headers, json={"mute": True})
        self.assertEqual(mute_resp.status, 200)
        self.assertEqual(self.hub.gateway.messages[-1], {"type": "air_mute", "mute": True})

        # 5. Fan mode endpoint forwards fan_mode
        fan_resp = await self.client.post("/api/fan/mode", headers=self.headers, json={"mode": "AUTO"})
        self.assertEqual(fan_resp.status, 200)
        self.assertEqual(self.hub.gateway.messages[-1], {"type": "fan_mode", "mode": "AUTO"})

        # 6. WARNING -> mute -> escalate DANGER -> resolve lifecycle records muted_at, peak, and fan state
        self.hub.observe_hardware_events({
            "fan": "on",
            "air": {"raw_adc": 2300, "pin_mv": 1850, "ao_mv": 3700, "processed_value": 2300, "mq135": 2300, "sensor_state": "SENSOR_READY", "status": "WARNING", "alert": True, "buzzer_on": True, "alarm_muted": False, "sensor_fault": False, "adc_saturated": False},
        })
        self.hub.observe_hardware_events({
            "fan": "on",
            "air": {"raw_adc": 2400, "pin_mv": 1930, "ao_mv": 3860, "processed_value": 2400, "mq135": 2400, "sensor_state": "SENSOR_READY", "status": "WARNING", "alert": True, "buzzer_on": False, "alarm_muted": True, "sensor_fault": False, "adc_saturated": False},
        })
        self.hub.observe_hardware_events({
            "fan": "on",
            "air": {"raw_adc": 2950, "pin_mv": 2380, "ao_mv": 4760, "processed_value": 2950, "mq135": 2950, "sensor_state": "SENSOR_READY", "status": "DANGER", "alert": True, "buzzer_on": True, "alarm_muted": False, "sensor_fault": False, "adc_saturated": False},
        })
        self.hub.observe_hardware_events({
            "fan": "off",
            "air": {"raw_adc": 1400, "pin_mv": 1120, "ao_mv": 2240, "processed_value": 1400, "mq135": 1400, "sensor_state": "SENSOR_READY", "status": "NORMAL", "alert": False, "buzzer_on": False, "alarm_muted": False, "sensor_fault": False, "adc_saturated": False},
        })
        # 7. ADC_SATURATED must record adc_saturated diagnostic and NEVER fire air_quality_abnormal!
        self.hub.observe_hardware_events({
            "fan": "off",
            "air": {"raw_adc": 4095, "pin_mv": 3290, "ao_mv": 5000, "processed_value": 4095, "mq135": 4095, "sensor_state": "ADC_SATURATED", "status": "ADC_SATURATED", "alert": False, "buzzer_on": False, "alarm_muted": False, "sensor_fault": False, "adc_saturated": True},
        })
        hist_resp = await self.client.get("/api/air-quality/history", headers=self.headers)
        hist_data = await hist_resp.json()
        self.assertEqual(hist_data["unit"], "adc_12bit")
        self.assertEqual(len(hist_data["history"]), 2)
        sat_item = next(x for x in hist_data["history"] if x["type"] == "adc_saturated")
        self.assertEqual(sat_item["raw_adc"], 4095)
        self.assertFalse(sat_item["buzzer_active"])
        item = next(x for x in hist_data["history"] if x["type"] == "air_quality_abnormal")
        self.assertEqual(item["status"], "resolved")
        self.assertEqual(item["level"], "DANGER")
        self.assertEqual(item["peak_mq135"], 2950)
        self.assertIsNotNone(item["muted_at"])
        self.assertEqual(item["user_id"], "2")  # verified Face session active
        self.assertTrue(len(hist_data["series"]) >= 1)

    async def test_pump_history_and_offline_unknown_status(self):
        self.hub.observe_hardware_events({
            "bathtub": {"state": "filling", "relay_on": True, "volume_confirmed": True, "target_percent": 50, "estimated_percent": 25, "estimated_ml": 250, "estimated_real_l": 25.0, "elapsed_ms": 11250},
        })
        self.hub.observe_hardware_events({
            "bathtub": {"state": "completed", "relay_on": False, "volume_confirmed": True, "target_percent": 50, "estimated_percent": 50, "estimated_ml": 500, "estimated_real_l": 50.0, "elapsed_ms": 22500},
        })
        pump_hist = await self.client.get("/api/pump/history", headers=self.headers)
        items = (await pump_hist.json())["history"]
        self.assertTrue(any(x["device"] == "pump" and x["status"] == "completed" and x["estimated_ml"] == 500 for x in items))

        self.hub.gateway = None
        snap = self.hub.snapshot()
        self.assertEqual(snap["bathtub"]["status"], "unknown")
        self.assertEqual(snap["shower"]["status"], "unknown")
        self.assertEqual(snap["air_quality"]["airQualityStatus"], "UNKNOWN")
        self.assertIsNone(snap["air_quality"]["processedValue"])

    async def test_bathtub_pause_resume_cct_neutral_and_rgb_music_sync(self):
        # 1. Pause & Resume endpoints forward pause/resume pump actions
        self.hub.gateway_state["telemetry"]["bathtub"].update(
            state="filling", relay_on=True, volume_confirmed=True, level_valid=True,
            target_percent=75, estimated_percent=30, elapsed_ms=13500, remaining_ms=20250,
            paused=False, accumulated_ms=13500,
        )
        p_resp = await self.client.post("/api/bathtub/pause", headers=self.headers, json={"request_id": "a_pause_1"})
        self.assertEqual(p_resp.status, 202)
        self.assertEqual(self.hub.gateway.messages[-1]["pump_action"], "pause")
        self.hub.finish("a_pause_1", {"id": "a_pause_1", "status": "applied", "timestamp": time.time()})

        self.hub.gateway_state["telemetry"]["bathtub"].update(state="paused", relay_on=False, paused=True, accumulated_ms=13500)
        snap = self.hub.snapshot()
        self.assertTrue(snap["bathtub"]["paused"])
        self.assertEqual(snap["bathtub"]["status"], "paused")
        self.assertEqual(snap["bathtub"]["accumulatedTimeMs"], 13500)

        r_resp = await self.client.post("/api/bathtub/resume", headers=self.headers, json={"request_id": "a_resume_1"})
        self.assertEqual(r_resp.status, 202)
        self.assertEqual(self.hub.gateway.messages[-1]["pump_action"], "resume")
        self.hub.finish("a_resume_1", {"id": "a_resume_1", "status": "applied", "timestamp": time.time()})

        # 2. Smart CCT accepts NEUTRAL (WHITE + WARM)
        n_resp = await self.client.post(
            "/api/light/control", headers=self.headers,
            json={"mode": "MANUAL", "color": "NEUTRAL", "request_id": "a_cct_neutral_1"},
        )
        self.assertEqual(n_resp.status, 202)
        self.assertEqual(self.hub.gateway.messages[-1]["cct_color"], "NEUTRAL")
        self.hub.finish("a_cct_neutral_1", {"id": "a_cct_neutral_1", "status": "applied", "timestamp": time.time()})

        # 3. RGB accepts music_sync effect in manual command and user profile
        self.hub.gateway_state.update(
            rgb_separate_control_supported=True, rgb_control_version=2,
            lighting_supported=True, lighting_effects_supported=True, rgb_color_modes_supported=True,
        )
        self.hub.gateway_state["telemetry"].update(
            rgb_control_version=2, rgb_separate_control=True,
            rgb={"supported": True, "ready": True, "effects_supported": True, "state": "off", "color": "#B8E4D8", "brightness": 50},
        )
        rgb_resp = await self.client.post(
            "/api/command", headers=self.headers,
            json={
                "device": "rgb", "state": "on", "authority": "manual", "session_id": self.hub.control_id,
                "transport": "lan", "request_id": "a_rgb_ms_1",
                "lighting": {"brightness": 85, "color": "#12C8A0", "effect": "music_sync", "duration_ms": 0},
            },
        )
        self.assertEqual(rgb_resp.status, 202)
        self.assertEqual(self.hub.gateway.messages[-1]["lighting"]["effect"], "music_sync")


if __name__ == "__main__":
    unittest.main()
