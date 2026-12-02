"""Authenticated LAN transport. Face/Firestore remain the authorization authority.

App commands are persisted before send and are NEVER replayed after reconnect.
Only matching gateway results complete a command. S3 writes telemetry/voice logs;
this outbox is the sole cloud writer for LAN command results.
"""
from __future__ import annotations
import asyncio
import hmac
import json
import math
import re
import secrets
import time
from aiohttp import web, WSMsgType, WSCloseCode
from personalization import Scenes
from lighting import options as lighting_options, ready as rgb_ready, COLOR_MODES
from music import options as music_options, FIELDS as MUSIC_FIELDS
from catalog import Catalog
from s3_music_control import S3MusicControl

KEY = re.compile(r"^[A-Za-z0-9_-]{1,48}$")
DEVICES = {"fan", "light", "rgb", "pump", "shower", "music"}
BATHTUB_LEVELS = (25, 50, 75, 100)
CCT_MODES = ("AUTO", "MANUAL")
CCT_COLORS = ("WHITE", "WARM", "MIXED", "NEUTRAL")
FAN_MODES = ("AUTO", "MANUAL")
HHMM_RE = re.compile(r"^(?:[01]\d|2[0-3]):[0-5]\d$")
AIR_CONFIG_SCHEMA_VERSION = 3
DEFAULT_MQ135_BASELINE = 0
DEFAULT_MQ135_WARNING = 1200
DEFAULT_MQ135_DANGER = 1800
DEFAULT_MQ135_HYSTERESIS = 150
DEFAULT_MQ135_SCALE = 1.0
DEFAULT_MQ135_UNIT = "adc_12bit"
MQ135_MIN_WARNING_ADC = 200
MQ135_MAX_WARNING_ADC = 3700
MQ135_MAX_DANGER_ADC = 3900
MQ135_MIN_HYSTERESIS_ADC = 50
MQ135_MAX_HYSTERESIS_ADC = 1000
DEFAULT_SHOWER_MAX_RUN_MS = 600000
BATHTUB_CALIBRATION = {
    "model_capacity_ml": 1000,
    "real_capacity_l": 100,
    "scale_ratio": "1:100",
    "full_fill_seconds": 45,
    "flow_ml_per_second": round(1000.0 / 45.0, 3),
    "levels": [
        {"percent": 25, "model_ml": 250, "real_l": 25, "seconds_from_empty": 11.25},
        {"percent": 50, "model_ml": 500, "real_l": 50, "seconds_from_empty": 22.5},
        {"percent": 75, "model_ml": 750, "real_l": 75, "seconds_from_empty": 33.75},
        {"percent": 100, "model_ml": 1000, "real_l": 100, "seconds_from_empty": 45.0},
    ],
    "sensor_measured": False,
}
FINAL = {"applied", "rejected", "uncertain"}
# TCP/Pong liveness does not prove that the bridge is publishing snapshots.
GATEWAY_SNAPSHOT_TIMEOUT = 8.0
# RGB/CCT telemetry and UTF-8 music metadata share one gateway snapshot.
# Bound this independently of the smaller app command limit, on the server.
GATEWAY_MAX_MESSAGE_BYTES = 16 * 1024


class LanHub:
    def __init__(self, bridge):
        self.bridge = bridge
        self.gateway = None
        self.apps = set()
        self.session = {}
        self.verified = -1.0
        self.revoked = set()
        self.last_gateway = -1.0
        self.gateway_state = {}
        self.logs = []
        self.control_id = "m_" + secrets.token_hex(12)
        self.control_sent = -10.0
        self.control_sequence = 0
        self.control_send_count = self.control_send_failures = 0
        self.control_last_error = ""
        self.lock = asyncio.Lock()
        self._face_log_sem = asyncio.Semaphore(2)
        self._face_log_tasks: set[asyncio.Task] = set()
        self.task = None
        self.db = bridge.outbox.db
        self.db.execute("CREATE TABLE IF NOT EXISTS lan_commands (id TEXT PRIMARY KEY, request TEXT NOT NULL, result TEXT, synced INTEGER NOT NULL DEFAULT 0)")
        self.db.execute("CREATE TABLE IF NOT EXISTS system_errors (id TEXT PRIMARY KEY, payload TEXT NOT NULL, synced INTEGER NOT NULL DEFAULT 0)")
        self.db.execute("CREATE TABLE IF NOT EXISTS air_alerts (id TEXT PRIMARY KEY, payload TEXT NOT NULL, synced INTEGER NOT NULL DEFAULT 0)")
        self.db.execute("CREATE TABLE IF NOT EXISTS air_config_state (id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL)")
        self.db.execute("CREATE TABLE IF NOT EXISTS pump_logs (id TEXT PRIMARY KEY, payload TEXT NOT NULL, synced INTEGER NOT NULL DEFAULT 0)")
        self.db.execute("CREATE TABLE IF NOT EXISTS cct_logs (id TEXT PRIMARY KEY, payload TEXT NOT NULL, synced INTEGER NOT NULL DEFAULT 0)")
        # A restarted server must not resend possibly executed commands.
        rows = list(self.db.execute("SELECT id,request FROM lan_commands WHERE result IS NULL"))
        for cid, raw in rows:
            request = json.loads(raw)
            self.finish(cid, dict(request, status="uncertain", reason="SERVER_RESTARTED", timestamp=time.time()))
        self.db.commit()
        self.scenes = Scenes(self)
        self.catalog = Catalog(self)
        self.s3_music = S3MusicControl(self)
        self.gateway_diagnostics = {}
        self.last_known_telemetry = {}
        self.diag_ack_seq = 0
        self.had_gateway = False
        self.fault_active = False
        self.recovered_until = -1.0
        self.last_error_code = ""
        self.last_error_detail = ""
        self.recent_health_events = []
        self.health_event_seq = 0
        self.warning_until = -1.0
        self.last_warning_code = ""
        self.last_warning_detail = ""
        self.air_baseline = DEFAULT_MQ135_BASELINE
        self.air_warning_threshold = DEFAULT_MQ135_WARNING
        self.air_danger_threshold = DEFAULT_MQ135_DANGER
        self.air_hysteresis = DEFAULT_MQ135_HYSTERESIS
        self.air_scale_factor = DEFAULT_MQ135_SCALE
        self.air_trigger_adc = DEFAULT_MQ135_WARNING
        self.air_recovery_adc = DEFAULT_MQ135_WARNING - DEFAULT_MQ135_HYSTERESIS
        self.air_calibrated = False
        self.air_r0_ohm = None
        self.air_divider_ratio = 2.0
        self.air_config_source = "default"
        self.air_config_dirty = False
        self.air_config_pending_push = False
        self._load_persisted_air_config()
        self.air_series = []
        self.last_air_series_ts = 0.0
        self.active_air_alert = None
        self.last_air_sensor_fault = False
        self.last_air_saturated = False
        self.active_bathtub_run = None
        self.active_shower_run = None
        self.shower_max_run_ms = DEFAULT_SHOWER_MAX_RUN_MS
        self.last_device_source = {}
        self.cct_mode = "AUTO"
        self.cct_manual_color = "WARM"
        self.cct_white_start = "06:00"
        self.cct_warm_start = "18:00"
        self.cct_state_dirty = False
        self.last_cct_fingerprint = None
        self.last_cct_log_state = None

    def accept_session(self, value):
        self.session = dict(value)
        if value.get("session_id") in self.revoked:
            self.session["authorized"] = False
        self.verified = time.monotonic()
        self.scenes.observe(self.session)

    def valid(self):
        return (0 <= time.monotonic() - self.verified < 15
                and self.session.get("authorized") is True
                and self.session.get("expires_at", 0) > time.time()
                and self.session.get("session_id") not in self.revoked)

    def online(self):
        return (self.gateway is not None and not self.gateway.closed
                and 0 <= time.monotonic() - self.last_gateway < 4)

    def ready(self):
        return (self.online() and self.valid()
                and self.gateway_state.get("session_valid") is True
                and self.gateway_state.get("session_id") == self.session.get("session_id")
                and self.gateway_state.get("telemetry", {}).get("devkit_online") is True)

    def music_capable(self):
        return self.s3_music.capable()

    def manual_ready(self):
        t = self.gateway_state.get("telemetry", {})
        return (self.online() and self.gateway_state.get("manual_control_supported") is True
                and self.gateway_state.get("control_id") == self.control_id
                and self.gateway_state.get("manual_session_valid") is True
                and t.get("manual_authorized") is True and t.get("manual_session_id") == self.control_id
                and t.get("devkit_online") is True)

    async def control_heartbeat(self, force=False):
        if (not self.online() or self.gateway_state.get("manual_control_supported") is not True
                or (not force and time.monotonic() - self.control_sent < 1)):
            return
        try:
            sequence = (self.control_sequence % 0xffffffff) + 1
            payload = {"type": "control_lease", "session_id": self.control_id,
                       "lease_ms": 6000, "server_time": time.time(), "heartbeat_seq": sequence}
            if self.diag_ack_seq > 0:
                payload["diag_ack_seq"] = self.diag_ack_seq
            await asyncio.wait_for(self.gateway.send_json(payload), timeout=.5)
            self.control_sent = time.monotonic()
            self.control_sequence = sequence
            self.control_send_count += 1
            self.control_last_error = ""
        except (TimeoutError, ConnectionError, RuntimeError) as error:
            self.control_send_failures += 1
            self.control_last_error = type(error).__name__
            if self.control_send_failures == 1 or self.control_send_failures % 10 == 0:
                print(f"[LAN] Control heartbeat send failed: {self.control_last_error}; count={self.control_send_failures}", flush=True)

    def heartbeat_diagnostics(self):
        received = self.gateway_state.get("control_heartbeat_rx")
        if not isinstance(received, dict):
            received = {}
        return dict(sent=self.control_send_count, sequence=self.control_sequence,
                    last_sent_age_s=round(max(0, time.monotonic() - self.control_sent), 2) if self.control_sent >= 0 else None,
                    send_failures=self.control_send_failures, last_error=self.control_last_error,
                    received=dict(received))

    async def control_loop(self):
        # Renewal cannot wait for app broadcasts, ACK expiry or cloud work.
        # Keep the six-second permission and the gateway freshness gate intact.
        while True:
            await self.control_heartbeat()
            await asyncio.sleep(0.25)

    def _valid_air_thresholds(self, w, d, h, b):
        return (
            type(w) is int and type(d) is int and type(h) is int and type(b) is int
            and MQ135_MIN_WARNING_ADC <= w <= MQ135_MAX_WARNING_ADC
            and d <= MQ135_MAX_DANGER_ADC
            and MQ135_MIN_HYSTERESIS_ADC <= h <= MQ135_MAX_HYSTERESIS_ADC
            and d > w + h and w > h and 0 <= b < w
        )

    def _load_persisted_air_config(self):
        row = self.db.execute("SELECT payload FROM air_config_state WHERE id=1").fetchone()
        if not row:
            return
        try:
            cfg = json.loads(row[0])
        except Exception:
            return
        if not isinstance(cfg, dict) or cfg.get("schema_version") != AIR_CONFIG_SCHEMA_VERSION:
            return
        w = cfg.get("warning_threshold")
        d = cfg.get("danger_threshold")
        h = cfg.get("hysteresis")
        b = cfg.get("baseline", 0)
        if not self._valid_air_thresholds(w, d, h, b):
            return
        self.air_warning_threshold = w
        self.air_danger_threshold = d
        self.air_hysteresis = h
        self.air_baseline = b
        self.air_trigger_adc = w
        self.air_recovery_adc = w - h
        self.air_calibrated = bool(cfg.get("calibrated", False))
        r0 = cfg.get("r0_ohm")
        self.air_r0_ohm = float(r0) if isinstance(r0, (int, float)) and r0 > 0 else None
        div = cfg.get("divider_ratio")
        if isinstance(div, (int, float)) and 1.0 <= float(div) <= 5.0:
            self.air_divider_ratio = round(float(div), 2)
        self.air_config_source = str(cfg.get("config_source") or "server")
        self.air_config_pending_push = bool(cfg.get("pending_push", False))

    def _save_persisted_air_config(self):
        payload = {
            "schema_version": AIR_CONFIG_SCHEMA_VERSION,
            "unit": DEFAULT_MQ135_UNIT,
            "baseline": self.air_baseline,
            "warning_threshold": self.air_warning_threshold,
            "danger_threshold": self.air_danger_threshold,
            "hysteresis": self.air_hysteresis,
            "scale_factor": 1.0,
            "calibrated": self.air_calibrated,
            "r0_ohm": self.air_r0_ohm,
            "divider_ratio": self.air_divider_ratio,
            "config_source": self.air_config_source,
            "pending_push": self.air_config_pending_push,
            "updated_at": round(time.time(), 2),
        }
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO air_config_state(id, payload) VALUES (1, ?)",
                (json.dumps(payload, ensure_ascii=False),),
            )
        return payload

    def record_air_alert(self, alert_id, record):
        if not KEY.fullmatch(alert_id):
            return
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO air_alerts(id, payload, synced) VALUES (?, ?, 0)",
                (alert_id, json.dumps(record, ensure_ascii=False)),
            )

    def recent_air_alerts(self, limit=30):
        rows = self.db.execute(
            "SELECT payload FROM air_alerts ORDER BY rowid DESC LIMIT ?", (min(100, max(1, limit)),)
        ).fetchall()
        return [json.loads(r[0]) for r in rows]

    def record_pump_log(self, log_id, record):
        if not KEY.fullmatch(log_id):
            return
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO pump_logs(id, payload, synced) VALUES (?, ?, 0)",
                (log_id, json.dumps(record, ensure_ascii=False)),
            )

    def recent_pump_logs(self, limit=30):
        rows = self.db.execute(
            "SELECT payload FROM pump_logs ORDER BY rowid DESC LIMIT ?", (min(100, max(1, limit)),)
        ).fetchall()
        return [json.loads(r[0]) for r in rows]

    def record_cct_log(self, log_id, record):
        if not KEY.fullmatch(log_id):
            return
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO cct_logs(id, payload, synced) VALUES (?, ?, 0)",
                (log_id, json.dumps(record, ensure_ascii=False)),
            )

    def recent_cct_logs(self, limit=30):
        rows = self.db.execute(
            "SELECT payload FROM cct_logs ORDER BY rowid DESC LIMIT ?", (min(100, max(1, limit)),)
        ).fetchall()
        return [json.loads(r[0]) for r in rows]

    def verified_face_owner(self):
        # Only attribute hardware history to a user when a verified Face session is currently active.
        if self.valid():
            return {
                "session_id": self.session.get("session_id", ""),
                "user_id": self.session.get("user_id", ""),
                "user_name": self.session.get("name", ""),
            }
        return {"session_id": "", "user_id": "", "user_name": ""}

    def observe_hardware_events(self, telemetry):
        if not isinstance(telemetry, dict):
            return
        now = time.time()
        face_meta = self.verified_face_owner()
        fan_active = telemetry.get("fan") == "on"

        # 1. MQ135 Authentic 12-bit Air Quality, Sensor Health (4-state), History Series & Buzzer Alert History
        air = telemetry.get("air")
        if isinstance(air, dict):
            # Adopt confirmed thresholds from DevKit ONLY when within authentic 12-bit bounds (Single Source of Truth)
            cand_w = air.get("warning_threshold")
            if type(cand_w) is not int:
                cand_w = air.get("trigger_adc")
            cand_d = air.get("danger_threshold")
            cand_h = air.get("hysteresis")
            if type(cand_h) is not int and type(air.get("trigger_adc")) is int and type(air.get("recovery_adc")) is int:
                cand_h = air["trigger_adc"] - air["recovery_adc"]
            cand_b = air.get("baseline", 0)
            if type(cand_b) is not int:
                cand_b = 0
            if (not self.air_config_pending_push and
                    self._valid_air_thresholds(cand_w, cand_d, cand_h, cand_b)):
                cfg_changed = (
                    cand_w != self.air_warning_threshold
                    or cand_d != self.air_danger_threshold
                    or cand_h != self.air_hysteresis
                    or cand_b != self.air_baseline
                    or bool(air.get("calibrated", False)) != self.air_calibrated
                )
                self.air_warning_threshold = cand_w
                self.air_danger_threshold = cand_d
                self.air_hysteresis = cand_h
                self.air_baseline = cand_b
                self.air_trigger_adc = cand_w
                self.air_recovery_adc = max(0, cand_w - cand_h)
                self.air_calibrated = bool(air.get("calibrated", False))
                r0_val = air.get("r0_ohm")
                self.air_r0_ohm = round(float(r0_val), 1) if isinstance(r0_val, (int, float)) and r0_val > 0 else None
                div_val = air.get("divider_ratio")
                if isinstance(div_val, (int, float)) and 1.0 <= float(div_val) <= 5.0:
                    self.air_divider_ratio = round(float(div_val), 2)
                if isinstance(air.get("config_source"), str) and air["config_source"]:
                    self.air_config_source = air["config_source"]
                if cfg_changed:
                    self._save_persisted_air_config()
                    self.air_config_dirty = True

            mq_val = air.get("processed_value", air.get("mq135", telemetry.get("mq135", 0)))
            raw_adc = air.get("raw_adc")
            pin_mv = air.get("pin_mv")
            ao_mv = air.get("ao_mv")
            rs_ohm = air.get("rs_ohm")
            status_upper = str(air.get("status") or air.get("state") or "NORMAL").upper()
            if status_upper == "ALERT":
                status_upper = "WARNING"
            elif status_upper == "WARMING_UP":
                status_upper = "SENSOR_WARMUP"
            sensor_state = str(air.get("sensor_state") or (
                "ADC_SATURATED" if (air.get("adc_saturated") is True or status_upper == "ADC_SATURATED")
                else "SENSOR_ERROR" if (air.get("sensor_fault") is True or status_upper == "SENSOR_ERROR")
                else "SENSOR_WARMUP" if status_upper == "SENSOR_WARMUP"
                else "SENSOR_READY"
            )).upper()
            adc_saturated = (air.get("adc_saturated") is True) or sensor_state == "ADC_SATURATED"
            sensor_fault = (air.get("sensor_fault") is True) or sensor_state == "SENSOR_ERROR"
            sensor_warmup = sensor_state == "SENSOR_WARMUP"
            sensor_ready = (sensor_state == "SENSOR_READY") and not adc_saturated and not sensor_fault and not sensor_warmup
            # NEVER raise an air-quality alert unless sensor_state == SENSOR_READY!
            alert_on = sensor_ready and ((air.get("alert") is True) or status_upper in {"WARNING", "DANGER"})
            buzzer_on = sensor_ready and (air.get("buzzer_on") is True)
            alarm_muted = air.get("alarm_muted") is True

            # Record live chart point at most every 2s
            if isinstance(mq_val, (int, float)) and (now - self.last_air_series_ts >= 2.0 or not self.air_series):
                self.last_air_series_ts = now
                self.air_series.append({
                    "ts": round(now, 1),
                    "value": mq_val,
                    "raw_adc": raw_adc,
                    "pin_mv": pin_mv,
                    "ao_mv": ao_mv,
                    "sensor_state": sensor_state,
                    "status": status_upper,
                })
                if len(self.air_series) > 60:
                    self.air_series = self.air_series[-60:]

            if adc_saturated and not self.last_air_saturated:
                sid = f"air_sat_{int(now * 1000)}"
                self.record_air_alert(sid, {
                    "id": sid,
                    "schema_version": AIR_CONFIG_SCHEMA_VERSION,
                    "room_id": self.bridge.cfg.get("room_id", ""),
                    "type": "adc_saturated",
                    "level": "ADC_SATURATED",
                    "sensor_state": "ADC_SATURATED",
                    "status": "adc_saturated",
                    "mq135": mq_val,
                    "raw_adc": raw_adc,
                    "pin_mv": pin_mv,
                    "ao_mv": ao_mv,
                    "rs_ohm": rs_ohm,
                    "warning_threshold": self.air_warning_threshold,
                    "danger_threshold": self.air_danger_threshold,
                    "buzzer_active": False,
                    "fan_active": fan_active,
                    "alarm_muted": False,
                    "muted_at": None,
                    "started_at": now,
                    "ended_at": None,
                    "note": "ADC GPIO35 bị bão hòa gần 3.3V — kiểm tra mạch chia áp MQ135 AO, dây GND và thời gian làm nóng cảm biến.",
                    **face_meta,
                })
                print(f"[AIR SATURATED] id={sid} raw_adc={raw_adc} pin_mv={pin_mv} ao_mv={ao_mv}", flush=True)
            self.last_air_saturated = adc_saturated

            if sensor_fault and not self.last_air_sensor_fault:
                fid = f"air_fault_{int(now * 1000)}"
                self.record_air_alert(fid, {
                    "id": fid,
                    "schema_version": AIR_CONFIG_SCHEMA_VERSION,
                    "room_id": self.bridge.cfg.get("room_id", ""),
                    "type": "sensor_error",
                    "level": "SENSOR_ERROR",
                    "sensor_state": "SENSOR_ERROR",
                    "status": "sensor_error",
                    "mq135": mq_val,
                    "raw_adc": raw_adc,
                    "pin_mv": pin_mv,
                    "ao_mv": ao_mv,
                    "warning_threshold": self.air_warning_threshold,
                    "danger_threshold": self.air_danger_threshold,
                    "buzzer_active": False,
                    "fan_active": fan_active,
                    "alarm_muted": False,
                    "muted_at": None,
                    "started_at": now,
                    "ended_at": None,
                    "note": "Cảm biến MQ135 mất tín hiệu hoặc chập mass trên GPIO35.",
                    **face_meta,
                })
            self.last_air_sensor_fault = sensor_fault

            if alert_on:
                level = "DANGER" if status_upper == "DANGER" else "WARNING"
                if self.active_air_alert is None:
                    aid = f"air_{int(now * 1000)}"
                    self.active_air_alert = {
                        "id": aid,
                        "schema_version": AIR_CONFIG_SCHEMA_VERSION,
                        "room_id": self.bridge.cfg.get("room_id", ""),
                        "type": "air_quality_abnormal",
                        "level": level,
                        "sensor_state": "SENSOR_READY",
                        "status": "active",
                        "mq135": mq_val,
                        "peak_mq135": mq_val,
                        "raw_adc": raw_adc,
                        "pin_mv": pin_mv,
                        "ao_mv": ao_mv,
                        "rs_ohm": rs_ohm,
                        "unit": DEFAULT_MQ135_UNIT,
                        "warning_threshold": self.air_warning_threshold,
                        "danger_threshold": self.air_danger_threshold,
                        "trigger_adc": self.air_warning_threshold,
                        "recovery_adc": self.air_recovery_adc,
                        "buzzer_active": buzzer_on,
                        "fan_active": fan_active,
                        "alarm_muted": alarm_muted,
                        "muted_at": now if alarm_muted else None,
                        "started_at": now,
                        "ended_at": None,
                        "duration_s": 0.0,
                        "note": "Chất lượng không khí vượt ngưỡng ADC 12-bit MQ135 (chưa phải phép đo ppm/CO chuyên dụng).",
                        **face_meta,
                    }
                    self.record_air_alert(aid, self.active_air_alert)
                    print(f"[AIR ALERT] STARTED id={aid} level={level} mq135={mq_val} raw_adc={raw_adc}", flush=True)
                else:
                    changed = False
                    if isinstance(mq_val, (int, float)) and mq_val > self.active_air_alert.get("peak_mq135", 0):
                        self.active_air_alert["peak_mq135"] = mq_val
                        self.active_air_alert["mq135"] = mq_val
                        changed = True
                    if level == "DANGER" and self.active_air_alert.get("level") != "DANGER":
                        self.active_air_alert["level"] = "DANGER"
                        changed = True
                    if alarm_muted and not self.active_air_alert.get("alarm_muted"):
                        self.active_air_alert["alarm_muted"] = True
                        self.active_air_alert["muted_at"] = now
                        changed = True
                    if self.active_air_alert.get("fan_active") != fan_active or self.active_air_alert.get("buzzer_active") != buzzer_on:
                        self.active_air_alert["fan_active"] = fan_active
                        self.active_air_alert["buzzer_active"] = buzzer_on
                        changed = True
                    if changed:
                        self.active_air_alert["duration_s"] = round(max(0.0, now - self.active_air_alert["started_at"]), 1)
                        self.record_air_alert(self.active_air_alert["id"], self.active_air_alert)
            elif self.active_air_alert is not None:
                self.active_air_alert.update(
                    status="resolved",
                    buzzer_active=False,
                    fan_active=fan_active,
                    ended_at=now,
                    duration_s=round(max(0.0, now - self.active_air_alert["started_at"]), 1),
                    end_mq135=mq_val,
                    end_sensor_state=sensor_state,
                )
                self.record_air_alert(self.active_air_alert["id"], self.active_air_alert)
                print(f"[AIR ALERT] RESOLVED id={self.active_air_alert['id']} duration_s={self.active_air_alert['duration_s']}", flush=True)
                self.active_air_alert = None

        # 2. Bathtub Pump Run Logs
        tub = telemetry.get("bathtub")
        if isinstance(tub, dict):
            running = tub.get("relay_on") is True or tub.get("state") == "filling"
            if running and self.active_bathtub_run is None:
                lid = f"tub_{int(now * 1000)}"
                self.active_bathtub_run = {
                    "id": lid,
                    "room_id": self.bridge.cfg.get("room_id", ""),
                    "device": "pump",
                    "status": "filling",
                    "started_at": now,
                    "ended_at": None,
                    "target_percent": tub.get("target_percent", 0),
                    "target_ml": tub.get("target_ml", 0),
                    "achieved_percent": tub.get("estimated_percent", 0),
                    "start_estimated_ml": tub.get("estimated_ml", 0),
                    "estimated_ml": tub.get("estimated_ml", 0),
                    "estimated_real_l": tub.get("estimated_real_l", 0.0),
                    "source": self.last_device_source.get("pump", "app"),
                    "command_id": tub.get("command_id", ""),
                    "calibration": dict(BATHTUB_CALIBRATION),
                    **face_meta,
                }
                self.record_pump_log(lid, self.active_bathtub_run)
            elif running and self.active_bathtub_run is not None:
                self.active_bathtub_run["target_percent"] = tub.get("target_percent", self.active_bathtub_run["target_percent"])
                self.active_bathtub_run["target_ml"] = tub.get("target_ml", self.active_bathtub_run["target_ml"])
                self.active_bathtub_run["achieved_percent"] = tub.get("estimated_percent", self.active_bathtub_run["achieved_percent"])
                self.active_bathtub_run["estimated_ml"] = tub.get("estimated_ml", self.active_bathtub_run["estimated_ml"])
                self.active_bathtub_run["estimated_real_l"] = tub.get("estimated_real_l", self.active_bathtub_run["estimated_real_l"])
            elif not running and self.active_bathtub_run is not None:
                self.active_bathtub_run.update(
                    status=tub.get("state") or "stopped",
                    ended_at=now,
                    duration_s=round(max(0.0, now - self.active_bathtub_run["started_at"]), 2),
                    achieved_percent=tub.get("estimated_percent", self.active_bathtub_run["achieved_percent"]),
                    estimated_ml=tub.get("estimated_ml", self.active_bathtub_run["estimated_ml"]),
                    estimated_real_l=tub.get("estimated_real_l", self.active_bathtub_run["estimated_real_l"]),
                    error=tub.get("error", ""),
                )
                self.record_pump_log(self.active_bathtub_run["id"], self.active_bathtub_run)
                self.active_bathtub_run = None

        # 3. Shower Pump Run Logs (ON/OFF only; no 3-level/PWM metadata)
        sh = telemetry.get("shower")
        if isinstance(sh, dict):
            if type(sh.get("max_run_ms")) is int and sh["max_run_ms"] >= 30000:
                self.shower_max_run_ms = sh["max_run_ms"]
            sh_on = sh.get("enabled") is True or sh.get("is_on") is True or sh.get("state") == "on"
            if sh_on and self.active_shower_run is None:
                lid = f"shw_{int(now * 1000)}"
                self.active_shower_run = {
                    "id": lid,
                    "room_id": self.bridge.cfg.get("room_id", ""),
                    "device": "shower",
                    "status": "on",
                    "started_at": now,
                    "ended_at": None,
                    "source": self.last_device_source.get("shower", "app"),
                    **face_meta,
                }
                self.record_pump_log(lid, self.active_shower_run)
            elif not sh_on and self.active_shower_run is not None:
                self.active_shower_run.update(
                    status=sh.get("status") or "off",
                    ended_at=now,
                    duration_s=round(max(0.0, now - self.active_shower_run["started_at"]), 2),
                )
                self.record_pump_log(self.active_shower_run["id"], self.active_shower_run)
                self.active_shower_run = None

        # 4. Smart CCT Lighting State Sync & History Logging
        cct = telemetry.get("cct")
        if isinstance(cct, dict):
            if cct.get("mode") in CCT_MODES:
                self.cct_mode = cct["mode"]
            if cct.get("manual_color") in CCT_COLORS:
                self.cct_manual_color = cct["manual_color"]
            if isinstance(cct.get("white_start"), str) and HHMM_RE.fullmatch(cct["white_start"]):
                self.cct_white_start = cct["white_start"]
            if isinstance(cct.get("warm_start"), str) and HHMM_RE.fullmatch(cct["warm_start"]):
                self.cct_warm_start = cct["warm_start"]
            enabled = bool(cct.get("enabled"))
            eff_color = cct.get("effective_color", "OFF")
            req_color = cct.get("requested_color", self.cct_manual_color)
            auto_switched = cct.get("auto_switched") is True
            fp = (
                enabled,
                self.cct_mode,
                self.cct_manual_color,
                eff_color,
                self.cct_white_start,
                self.cct_warm_start,
                bool(cct.get("time_synced")),
            )
            if fp != self.last_cct_fingerprint:
                self.last_cct_fingerprint = fp
                self.cct_state_dirty = True
            log_sig = (enabled, eff_color, self.cct_mode)
            if (self.last_cct_log_state is not None and log_sig != self.last_cct_log_state) or auto_switched:
                cid = f"cct_{int(now * 1000)}"
                self.record_cct_log(cid, {
                    "id": cid,
                    "room_id": self.bridge.cfg.get("room_id", ""),
                    "timestamp": now,
                    "enabled": enabled,
                    "state": "on" if enabled else "off",
                    "mode": self.cct_mode,
                    "current_color": eff_color,
                    "requested_color": req_color,
                    "auto_switched": auto_switched,
                    "source": "auto_schedule" if auto_switched else self.last_device_source.get("light", "device"),
                    **face_meta,
                })
            self.last_cct_log_state = log_sig

    async def configure_air_thresholds(self, warning_threshold=None, danger_threshold=None,
                                       hysteresis=None, baseline=None, scale_factor=None,
                                       trigger_adc=None, recovery_adc=None):
        # Enforce authentic 12-bit ADC scale (200..3900; strictly below ADC saturation band)
        w = warning_threshold if warning_threshold is not None else trigger_adc
        if type(w) is not int:
            raise ValueError("Ngưỡng cảnh báo phải là số nguyên trong thang ADC 12-bit (200..3700).")
        if hysteresis is not None:
            h = hysteresis
        elif trigger_adc is not None and recovery_adc is not None:
            if type(recovery_adc) is not int:
                raise ValueError("Invalid air recovery threshold")
            h = trigger_adc - recovery_adc
        else:
            h = self.air_hysteresis
        d = danger_threshold if danger_threshold is not None else min(MQ135_MAX_DANGER_ADC, w + max(500, h + 100))
        b = baseline if baseline is not None else min(self.air_baseline, max(0, w - h))
        if not self._valid_air_thresholds(w, d, h, b):
            raise ValueError(
                f"Ngưỡng không hợp lệ cho thang ADC 12-bit: Cảnh báo {MQ135_MIN_WARNING_ADC}..{MQ135_MAX_WARNING_ADC}, "
                f"Nguy hiểm ≤ {MQ135_MAX_DANGER_ADC}, Hysteresis {MQ135_MIN_HYSTERESIS_ADC}..{MQ135_MAX_HYSTERESIS_ADC}, "
                "Nguy hiểm > Cảnh báo + Hysteresis."
            )
        self.air_warning_threshold = w
        self.air_danger_threshold = d
        self.air_hysteresis = h
        self.air_baseline = b
        self.air_scale_factor = 1.0
        self.air_trigger_adc = w
        self.air_recovery_adc = w - h
        self.air_config_source = "server"
        delivered = await self._push_air_config_to_gateway()
        self.air_config_pending_push = not delivered
        self._save_persisted_air_config()
        self.air_config_dirty = True
        return {
            "ok": True,
            "schema_version": AIR_CONFIG_SCHEMA_VERSION,
            "unit": DEFAULT_MQ135_UNIT,
            "baseline": b,
            "warning_threshold": w,
            "danger_threshold": d,
            "hysteresis": h,
            "scale_factor": 1.0,
            "trigger_adc": w,
            "recovery_adc": w - h,
            "config_source": self.air_config_source,
            "delivered": delivered,
        }

    async def _push_air_config_to_gateway(self):
        if not self.online():
            return False
        try:
            await asyncio.wait_for(
                self.gateway.send_json({
                    "type": "air_config",
                    "warning_threshold": self.air_warning_threshold,
                    "danger_threshold": self.air_danger_threshold,
                    "hysteresis": self.air_hysteresis,
                    "baseline": self.air_baseline,
                    "trigger_adc": self.air_warning_threshold,
                    "recovery_adc": self.air_recovery_adc,
                }),
                timeout=1,
            )
            return True
        except (TimeoutError, ConnectionError, RuntimeError):
            return False

    async def calibrate_air_baseline(self, auto_thresholds=True):
        if not self.online():
            raise ValueError("Thiết bị đang mất kết nối, không thể hiệu chuẩn cảm biến MQ135.")
        t = self.gateway_state.get("telemetry") or {}
        raw_air = t.get("air") if isinstance(t.get("air"), dict) else {}
        st = str(raw_air.get("sensor_state") or raw_air.get("status") or "").upper()
        if st in {"ADC_SATURATED", "SENSOR_ERROR", "SENSOR_WARMUP", "WARMING_UP"} or raw_air.get("adc_saturated") is True or raw_air.get("sensor_fault") is True:
            raise ValueError(
                f"Không thể hiệu chuẩn khi cảm biến ở trạng thái {st or 'CHƯA SẴN SÀNG'}. "
                "Hãy đợi làm nóng xong và đảm bảo ADC GPIO35 không bão hòa (< 3800)."
            )
        delivered = False
        try:
            await asyncio.wait_for(
                self.gateway.send_json({"type": "air_calibrate", "auto_thresholds": bool(auto_thresholds)}),
                timeout=1,
            )
            delivered = True
        except (TimeoutError, ConnectionError, RuntimeError):
            pass
        return {"ok": True, "delivered": delivered, "auto_thresholds": bool(auto_thresholds)}

    async def reset_air_config(self):
        self.air_baseline = DEFAULT_MQ135_BASELINE
        self.air_warning_threshold = DEFAULT_MQ135_WARNING
        self.air_danger_threshold = DEFAULT_MQ135_DANGER
        self.air_hysteresis = DEFAULT_MQ135_HYSTERESIS
        self.air_trigger_adc = DEFAULT_MQ135_WARNING
        self.air_recovery_adc = DEFAULT_MQ135_WARNING - DEFAULT_MQ135_HYSTERESIS
        self.air_calibrated = False
        self.air_r0_ohm = None
        self.air_config_source = "default"
        delivered = False
        if self.online():
            try:
                await asyncio.wait_for(self.gateway.send_json({"type": "air_reset_cfg"}), timeout=1)
                delivered = True
            except (TimeoutError, ConnectionError, RuntimeError):
                pass
        self.air_config_pending_push = not delivered
        self._save_persisted_air_config()
        self.air_config_dirty = True
        return {
            "ok": True,
            "baseline": self.air_baseline,
            "warning_threshold": self.air_warning_threshold,
            "danger_threshold": self.air_danger_threshold,
            "hysteresis": self.air_hysteresis,
            "delivered": delivered,
        }

    async def mute_air_alarm(self, mute=True):
        if type(mute) is not bool:
            raise ValueError("Invalid mute value")
        delivered = False
        if self.online():
            try:
                await asyncio.wait_for(
                    self.gateway.send_json({"type": "air_mute", "mute": mute}),
                    timeout=1,
                )
                delivered = True
            except (TimeoutError, ConnectionError, RuntimeError):
                pass
        return {"ok": True, "muted": mute, "delivered": delivered}

    async def configure_shower(self, max_run_ms):
        if type(max_run_ms) is not int or not (30000 <= max_run_ms <= 1800000):
            raise ValueError("Invalid shower maxRunTime (30000..1800000 ms)")
        self.shower_max_run_ms = max_run_ms
        delivered = False
        if self.online():
            try:
                await asyncio.wait_for(
                    self.gateway.send_json({"type": "shower_config", "max_run_ms": max_run_ms}),
                    timeout=1,
                )
                delivered = True
            except (TimeoutError, ConnectionError, RuntimeError):
                pass
        return {"ok": True, "max_run_ms": max_run_ms, "maxRunTime": max_run_ms, "delivered": delivered}

    async def set_fan_mode(self, mode):
        if not isinstance(mode, str) or mode.upper() not in FAN_MODES:
            raise ValueError("Invalid fan mode (AUTO or MANUAL)")
        mode = mode.upper()
        delivered = False
        if self.online():
            try:
                await asyncio.wait_for(
                    self.gateway.send_json({"type": "fan_mode", "mode": mode}),
                    timeout=1,
                )
                delivered = True
            except (TimeoutError, ConnectionError, RuntimeError):
                pass
        return {"ok": True, "mode": mode, "delivered": delivered}

    async def bathtub_fill(self, target_percent, *, authority="manual", source="lan", session_id=None, request_id=None):
        if type(target_percent) is not int or target_percent not in BATHTUB_LEVELS:
            raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_PUMP_TARGET"}), content_type="application/json")
        body = {"device": "pump", "state": "on", "target_percent": target_percent, "authority": authority}
        if session_id: body["session_id"] = session_id
        if request_id: body["request_id"] = request_id
        return await self.submit(body, source=source)

    async def bathtub_stop(self, *, authority="manual", source="lan", session_id=None, request_id=None):
        body = {"device": "pump", "state": "off", "authority": authority}
        if session_id: body["session_id"] = session_id
        if request_id: body["request_id"] = request_id
        return await self.submit(body, source=source)

    async def bathtub_confirm_empty(self, *, authority="manual", source="lan", session_id=None, request_id=None):
        body = {"device": "pump", "state": "off", "pump_action": "confirm_empty", "authority": authority}
        if session_id: body["session_id"] = session_id
        if request_id: body["request_id"] = request_id
        return await self.submit(body, source=source)

    async def bathtub_pause(self, *, authority="manual", source="lan", session_id=None, request_id=None):
        body = {"device": "pump", "state": "off", "pump_action": "pause", "authority": authority}
        if session_id: body["session_id"] = session_id
        if request_id: body["request_id"] = request_id
        return await self.submit(body, source=source)

    async def bathtub_resume(self, *, authority="manual", source="lan", session_id=None, request_id=None):
        body = {"device": "pump", "state": "on", "pump_action": "resume", "authority": authority}
        if session_id: body["session_id"] = session_id
        if request_id: body["request_id"] = request_id
        return await self.submit(body, source=source)

    async def shower_control(self, state, *, level=None, authority="manual", source="lan", session_id=None, request_id=None):
        if level is not None:
            raise web.HTTPConflict(
                text=json.dumps({
                    "error": "SHOWER_INTENSITY_NOT_SUPPORTED",
                    "message": "Vòi sen chỉ hỗ trợ bật hoặc tắt qua relay, không hỗ trợ điều chỉnh cường độ nước.",
                }),
                content_type="application/json",
            )
        if state not in {"on", "off"}:
            raise ValueError("Invalid shower state")
        body = {"device": "shower", "state": state, "authority": authority}
        if session_id: body["session_id"] = session_id
        if request_id: body["request_id"] = request_id
        return await self.submit(body, source=source)

    async def stop_all_pumps(self, *, authority="manual", source="lan", session_id=None):
        results = {}
        try:
            r_pump = await self.bathtub_stop(authority=authority, source=source, session_id=session_id)
            results["pump"] = r_pump
            cid = r_pump.get("command_id")
            if cid:
                for _ in range(30):
                    done = self.get_result(cid)
                    if done and done.get("status") in FINAL:
                        break
                    await asyncio.sleep(0.05)
        except web.HTTPException as exc:
            results["pump"] = {"status": "rejected", "error": exc.text}
        try:
            results["shower"] = await self.shower_control("off", authority=authority, source=source, session_id=session_id)
        except web.HTTPException as exc:
            results["shower"] = {"status": "rejected", "error": exc.text}
        return results

    def cct_view(self):
        telemetry = dict(self.gateway_state.get("telemetry") or {}) if self.online() else {}
        is_online = self.online() and telemetry.get("devkit_online") is True
        raw_cct = telemetry.get("cct") if isinstance(telemetry.get("cct"), dict) else {}
        if is_online:
            enabled = bool(raw_cct["enabled"]) if "enabled" in raw_cct else (telemetry.get("light") == "on")
        else:
            enabled = False
        mode = raw_cct.get("mode") if raw_cct.get("mode") in CCT_MODES else self.cct_mode
        manual_color = raw_cct.get("manual_color") if raw_cct.get("manual_color") in CCT_COLORS else self.cct_manual_color
        white_start = raw_cct.get("white_start") if isinstance(raw_cct.get("white_start"), str) and HHMM_RE.fullmatch(raw_cct.get("white_start", "")) else self.cct_white_start
        warm_start = raw_cct.get("warm_start") if isinstance(raw_cct.get("warm_start"), str) and HHMM_RE.fullmatch(raw_cct.get("warm_start", "")) else self.cct_warm_start
        eff_color = raw_cct.get("effective_color", "OFF" if not enabled else manual_color) if is_online else "OFF"
        req_color = raw_cct.get("requested_color", manual_color) if is_online else manual_color
        next_sw = raw_cct.get("next_switch_time", "") if is_online else ""
        updated = telemetry.get("received_at") or time.time()
        return {
            "isOn": enabled,
            "enabled": enabled,
            "state": ("on" if enabled else "off") if is_online else "unknown",
            "mode": mode,
            "currentColor": eff_color,
            "effective_color": eff_color,
            "requestedColor": req_color,
            "requested_color": req_color,
            "manual_color": manual_color,
            "dayStartTime": white_start,
            "nightStartTime": warm_start,
            "white_start": white_start,
            "warm_start": warm_start,
            "nextSwitchTime": next_sw,
            "next_switch_time": next_sw,
            "timeSynced": bool(raw_cct.get("time_synced", False)) if is_online else False,
            "time_synced": bool(raw_cct.get("time_synced", False)) if is_online else False,
            "local_time": raw_cct.get("local_time", "") if is_online else "",
            "period": raw_cct.get("period", "UNSYNCED") if is_online else "UNSYNCED",
            "ch_a_gpio19": bool(raw_cct.get("ch_a_gpio19", raw_cct.get("cw_gpio19", False))) if is_online else False,
            "ch_b_gpio26": bool(raw_cct.get("ch_b_gpio26", raw_cct.get("ww_gpio26", False))) if is_online else False,
            "white_hw_confirmed": bool(raw_cct.get("white_hw_confirmed", False)),
            "online": is_online,
            "updatedAt": updated,
            "updated_at": updated,
        }

    async def cct_control(self, *, enabled=None, state=None, mode=None, manual_color=None,
                          white_start=None, warm_start=None, authority="manual", source="lan",
                          session_id=None, request_id=None):
        telemetry = self.gateway_state.get("telemetry") or {}
        raw_cct = telemetry.get("cct") if isinstance(telemetry.get("cct"), dict) else {}
        current_on = bool(raw_cct["enabled"]) if "enabled" in raw_cct else (telemetry.get("light") == "on")
        if enabled is not None:
            if type(enabled) is not bool:
                raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_STATE"}), content_type="application/json")
            state_str = "on" if enabled else "off"
        elif state is not None:
            if state not in {"on", "off"}:
                raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_STATE"}), content_type="application/json")
            state_str = state
        else:
            state_str = "on" if current_on else "off"
        body = {"device": "light", "state": state_str, "authority": authority}
        if mode is not None:
            body["cct_mode"] = mode
        if manual_color is not None:
            body["cct_color"] = manual_color
        if white_start is not None:
            body["white_start"] = white_start
        if warm_start is not None:
            body["warm_start"] = warm_start
        if session_id:
            body["session_id"] = session_id
        if request_id:
            body["request_id"] = request_id
        return await self.submit(body, source=source)

    def record_system_error(self, error_id, record):
        if not KEY.fullmatch(error_id):
            return
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO system_errors(id, payload, synced) VALUES (?, ?, 0)",
                (error_id, json.dumps(record, ensure_ascii=False)),
            )

    def _push_health_event(self, status, message, error_code, detail, severity="ERROR"):
        self.health_event_seq += 1
        self.recent_health_events.append({
            "seq": self.health_event_seq,
            "status": status,
            "severity": severity,
            "message": message,
            "error_code": error_code,
            "detail": detail,
            "timestamp": time.time(),
            "mono": time.monotonic(),
        })
        if len(self.recent_health_events) > 10:
            self.recent_health_events = self.recent_health_events[-10:]

    def observe_diagnostics(self, data):
        diag = data.get("diagnostics")
        if not isinstance(diag, dict):
            return False
        prev_ack = self.diag_ack_seq
        code = str(diag.get("error_code") or "NONE")
        state = str(diag.get("state") or "HEALTHY")
        severity_top = str(diag.get("severity") or "ERROR")
        detail = str(diag.get("detail") or "")[:200]
        if code != "NONE" and state in {"FAULT_DETECTED", "RECOVERING", "UNRECOVERABLE_FAULT"} and severity_top != "WARNING":
            self.fault_active = True
            self.last_error_code = code
            self.last_error_detail = detail
        elif state == "RECOVERED":
            self.fault_active = False
            self.recovered_until = max(self.recovered_until, time.monotonic() + 6.0)
        events = diag.get("events")
        if isinstance(events, list):
            boot = int(data.get("telemetry", {}).get("gateway_boot") or 0) & 0xffffffff
            for ev in events[:8]:
                if not isinstance(ev, dict):
                    continue
                seq = ev.get("seq")
                if not isinstance(seq, int) or seq <= 0:
                    continue
                ev_code = str(ev.get("error_code") or "NONE")[:48]
                ev_attempts = ev.get("attempts", 1)
                ev_severity = str(
                    ev.get("severity")
                    or ("WARNING" if ev_code == "SB_UART_INVALID_UTF8" and ev_attempts < 3 else "ERROR")
                )[:16]
                ev_state = str(ev.get("state") or "FAULT_DETECTED")[:32]
                ev_detail = str(ev.get("detail") or "")[:240]
                eid = f"s3_{boot:08x}_{seq}"
                record = {
                    "error_id": eid,
                    "room_id": self.bridge.cfg.get("room_id", ""),
                    "boot_id": boot,
                    "sequence": seq,
                    "error_code": ev_code,
                    "severity": ev_severity,
                    "state": ev_state,
                    "source": str(ev.get("source") or "s3")[:32],
                    "detail": ev_detail,
                    "action": str(ev.get("action") or "")[:120],
                    "detected_ms": ev.get("detected_ms", 0),
                    "recovered_ms": ev.get("recovered_ms", 0),
                    "attempts": ev_attempts,
                    "recovered": bool(ev.get("recovered")),
                    "timestamp": time.time(),
                }
                self.record_system_error(eid, record)
                if seq > self.diag_ack_seq:
                    self.diag_ack_seq = seq
                if ev_severity == "WARNING":
                    self.warning_until = time.monotonic() + 5.0
                    self.last_warning_code = ev_code
                    self.last_warning_detail = ev_detail
                    self._push_health_event("warning", "Cảnh báo nhẹ đã tự xử lý", ev_code, ev_detail, "WARNING")
                else:
                    self.last_error_code = ev_code
                    self.last_error_detail = ev_detail
                    self._push_health_event("fault", "hệ thống đang gặp lỗi", ev_code, ev_detail, ev_severity)
                    if bool(ev.get("recovered")) or state == "RECOVERED":
                        self.recovered_until = max(self.recovered_until, time.monotonic() + 6.0)
                        self._push_health_event(
                            "recovered",
                            "đã kết nối lại",
                            ev_code,
                            "Kết nối LAN, UART và trạng thái thiết bị đã được xác minh",
                            ev_severity,
                        )
                    else:
                        self.fault_active = True
        return self.diag_ack_seq > prev_ack

    def _decorate_health(self, base, now):
        recent = [
            {k: v for k, v in item.items() if k != "mono"}
            for item in self.recent_health_events
            if now - item["mono"] < 15.0
        ]
        warning = (
            {
                "error_code": self.last_warning_code,
                "detail": self.last_warning_detail,
                "message": f"Đã bỏ qua lỗi nhẹ ({self.last_warning_code})",
            }
            if now < self.warning_until and self.last_warning_code
            else None
        )
        out = dict(base)
        out["event_seq"] = self.health_event_seq
        out["recent_events"] = recent
        out["warning"] = warning
        return out

    def system_health(self):
        now = time.monotonic()
        gw_online = self.online()
        t = self.gateway_state.get("telemetry") or {}
        devkit_ok = bool(gw_online and t.get("devkit_online") is True)
        s3_diag = self.gateway_state.get("diagnostics") if isinstance(self.gateway_state.get("diagnostics"), dict) else {}
        s3_state = str(s3_diag.get("state") or "HEALTHY")

        if not gw_online:
            if self.had_gateway or self.gateway_diagnostics.get("reason"):
                self.fault_active = True
                reason = self.gateway_diagnostics.get("reason") or "gateway_offline"
                return self._decorate_health({
                    "status": "fault",
                    "message": "hệ thống đang gặp lỗi",
                    "error_code": "SB_LAN_INVALID_FRAME" if reason == "invalid_utf8" else "SB_SERVER_UNREACHABLE",
                    "detail": f"Mất kết nối WebSocket với S3 ({reason})",
                }, now)
            return self._decorate_health({"status": "healthy", "message": None, "error_code": "NONE", "detail": ""}, now)

        if not devkit_ok:
            self.fault_active = True
            return self._decorate_health({
                "status": "fault",
                "message": "hệ thống đang gặp lỗi",
                "error_code": "SB_UART_TIMEOUT",
                "detail": "S3 trực tuyến nhưng chưa nhận được dữ liệu UART mới từ DevKit",
            }, now)

        if s3_state in {"FAULT_DETECTED", "UNRECOVERABLE_FAULT"}:
            self.fault_active = True
            return self._decorate_health({
                "status": "fault",
                "message": "hệ thống đang gặp lỗi",
                "error_code": str(s3_diag.get("error_code") or "SB_TASK_STALLED"),
                "detail": str(s3_diag.get("detail") or "S3 phát hiện lỗi hệ thống"),
            }, now)

        if not self.manual_ready() or s3_state in {"RECOVERING", "VERIFYING"}:
            if self.fault_active or s3_state in {"RECOVERING", "VERIFYING"}:
                self.fault_active = True
                return self._decorate_health({
                    "status": "recovering",
                    "message": "hệ thống đang xử lý",
                    "error_code": self.last_error_code or str(s3_diag.get("error_code") or "NONE"),
                    "detail": "Đang xác minh đồng bộ trạng thái và quyền điều khiển",
                }, now)

        if self.fault_active and self.manual_ready() and devkit_ok:
            self.fault_active = False
            self.recovered_until = now + 6.0
            self._push_health_event(
                "recovered",
                "đã kết nối lại",
                self.last_error_code or "NONE",
                "Kết nối LAN, UART và trạng thái thiết bị đã được xác minh",
                "INFO",
            )

        if s3_state == "RECOVERED" or now < self.recovered_until:
            return self._decorate_health({
                "status": "recovered",
                "message": "đã kết nối lại",
                "error_code": "NONE",
                "detail": "Kết nối LAN, UART và trạng thái thiết bị đã được xác minh",
            }, now)

        return self._decorate_health({"status": "healthy", "message": None, "error_code": "NONE", "detail": ""}, now)

    def snapshot(self):
        session = dict(self.session)
        if not self.valid():
            session["authorized"] = False
        telemetry = dict(self.gateway_state.get("telemetry") or {}) if self.online() else {}
        if telemetry:
            telemetry["music"] = self.s3_music.snapshot()
            if "temperature" in telemetry and "temperature_c" not in telemetry:
                telemetry["temperature_c"] = telemetry["temperature"]
            if "humidity" in telemetry and "humidity_pct" not in telemetry:
                telemetry["humidity_pct"] = telemetry["humidity"]
        # gateway_at is server receipt time for this *display* snapshot only.
        if telemetry:
            telemetry["gateway_at"] = time.time()
        last_known = dict(self.last_known_telemetry, stale=not self.online()) if self.last_known_telemetry else {}
        if last_known:
            if "temperature" in last_known and "temperature_c" not in last_known:
                last_known["temperature_c"] = last_known["temperature"]
            if "humidity" in last_known and "humidity_pct" not in last_known:
                last_known["humidity_pct"] = last_known["humidity"]
        is_online = self.online() and telemetry.get("devkit_online") is True
        raw_tub = telemetry.get("bathtub") if isinstance(telemetry.get("bathtub"), dict) else {}
        now_ts = telemetry.get("received_at") or time.time()
        tub_status = raw_tub.get("state", "unknown") if is_online else "unknown"
        tub_pct = raw_tub.get("estimated_percent", 0) if is_online else 0
        tub_ml = raw_tub.get("estimated_ml", 0) if is_online else 0
        tub_l = raw_tub.get("estimated_real_l", 0.0) if is_online else 0.0
        tub_valid = bool(raw_tub.get("volume_confirmed", raw_tub.get("level_valid", False))) if is_online else False
        bathtub_view = dict(
            raw_tub,
            targetPercent=raw_tub.get("target_percent", 0) if is_online else 0,
            estimatedCurrentPercent=tub_pct,
            estimatedVolumeMl=tub_ml,
            estimatedVolumeLiters=tub_l,
            elapsedTimeMs=raw_tub.get("elapsed_ms", 0) if is_online else 0,
            accumulatedTimeMs=raw_tub.get("accumulated_ms", raw_tub.get("elapsed_ms", 0)) if is_online else 0,
            remainingTimeMs=raw_tub.get("remaining_ms", 0) if is_online else 0,
            paused=bool(is_online and (raw_tub.get("paused") is True or tub_status == "paused")),
            pumpState="on" if (is_online and raw_tub.get("relay_on")) else ("off" if is_online else "unknown"),
            operationState=tub_status,
            levelValid=tub_valid,
            commandId=raw_tub.get("command_id", ""),
            updatedAt=now_ts,
            status=tub_status,
            online=is_online,
            calibration=dict(BATHTUB_CALIBRATION),
            sensor_measured=False,
        )
        raw_sh = telemetry.get("shower") if isinstance(telemetry.get("shower"), dict) else {}
        sh_on = bool(raw_sh.get("enabled", raw_sh.get("is_on", False))) if is_online else None
        sh_max = raw_sh.get("max_run_ms", self.shower_max_run_ms)
        sh_elapsed = raw_sh.get("elapsed_ms", 0) if is_online else 0
        shower_view = {
            "isOn": sh_on,
            "enabled": sh_on,
            "state": ("on" if sh_on else "off") if is_online else "unknown",
            "status": raw_sh.get("status", "off") if is_online else "unknown",
            "elapsedTimeMs": sh_elapsed,
            "elapsed_ms": sh_elapsed,
            "startedAt": self.active_shower_run["started_at"] if (is_online and self.active_shower_run) else None,
            "maxRunTime": sh_max,
            "max_run_ms": sh_max,
            "online": is_online,
            "updatedAt": now_ts,
        }
        raw_air = telemetry.get("air") if isinstance(telemetry.get("air"), dict) else {}
        air_status_upper = str(raw_air.get("status") or raw_air.get("state") or "UNKNOWN").upper() if is_online else "UNKNOWN"
        if air_status_upper == "ALERT":
            air_status_upper = "WARNING"
        elif air_status_upper == "WARMING_UP":
            air_status_upper = "SENSOR_WARMUP"
        air_sensor_state = (
            str(raw_air.get("sensor_state") or (
                "ADC_SATURATED" if (raw_air.get("adc_saturated") is True or air_status_upper == "ADC_SATURATED")
                else "SENSOR_ERROR" if (raw_air.get("sensor_fault") is True or air_status_upper == "SENSOR_ERROR")
                else "SENSOR_WARMUP" if air_status_upper == "SENSOR_WARMUP"
                else "SENSOR_READY"
            )).upper()
            if is_online else "OFFLINE"
        )
        air_sat = bool(is_online and (raw_air.get("adc_saturated") is True or air_sensor_state == "ADC_SATURATED"))
        air_fault = bool(is_online and (raw_air.get("sensor_fault") is True or air_sensor_state == "SENSOR_ERROR"))
        air_ready = bool(is_online and air_sensor_state == "SENSOR_READY" and not air_sat and not air_fault)
        if is_online and air_sat:
            air_status_upper = "ADC_SATURATED"
        elif is_online and air_fault:
            air_status_upper = "SENSOR_ERROR"
        elif is_online and air_sensor_state == "SENSOR_WARMUP":
            air_status_upper = "SENSOR_WARMUP"
        air_val = raw_air.get("processed_value", raw_air.get("mq135", telemetry.get("mq135"))) if is_online else None
        air_raw = raw_air.get("raw_adc") if is_online else None
        air_pin_mv = raw_air.get("pin_mv") if is_online else None
        air_ao_mv = raw_air.get("ao_mv") if is_online else None
        air_rs = raw_air.get("rs_ohm") if is_online else None
        air_r0 = raw_air.get("r0_ohm", self.air_r0_ohm) if is_online else self.air_r0_ohm
        air_cal = bool(raw_air.get("calibrated", self.air_calibrated))
        air_warn = raw_air.get("warning_threshold", self.air_warning_threshold) if (is_online and type(raw_air.get("warning_threshold")) is int and raw_air["warning_threshold"] <= MQ135_MAX_WARNING_ADC) else self.air_warning_threshold
        air_danger = raw_air.get("danger_threshold", self.air_danger_threshold) if (is_online and type(raw_air.get("danger_threshold")) is int and raw_air["danger_threshold"] <= MQ135_MAX_DANGER_ADC) else self.air_danger_threshold
        air_hyst = raw_air.get("hysteresis", self.air_hysteresis) if (is_online and type(raw_air.get("hysteresis")) is int and raw_air["hysteresis"] <= MQ135_MAX_HYSTERESIS_ADC) else self.air_hysteresis
        air_base = raw_air.get("baseline", self.air_baseline) if (is_online and type(raw_air.get("baseline")) is int and raw_air["baseline"] < air_warn) else self.air_baseline
        air_buzzer = bool(air_ready and raw_air.get("buzzer_on", False))
        air_muted = bool(is_online and raw_air.get("alarm_muted", False))
        air_alert = bool(air_ready and raw_air.get("alert", air_status_upper in {"WARNING", "DANGER"}))
        air_view = {
            "schemaVersion": AIR_CONFIG_SCHEMA_VERSION,
            "rawAdc": air_raw,
            "raw_adc": air_raw,
            "pinMv": air_pin_mv,
            "pin_mv": air_pin_mv,
            "aoMv": air_ao_mv,
            "ao_mv": air_ao_mv,
            "dividerRatio": raw_air.get("divider_ratio", self.air_divider_ratio),
            "rsOhm": air_rs,
            "rs_ohm": air_rs,
            "r0Ohm": air_r0,
            "r0_ohm": air_r0,
            "calibrated": air_cal,
            "configSource": raw_air.get("config_source", self.air_config_source) if is_online else self.air_config_source,
            "processedValue": air_val,
            "mq135": air_val,
            "measurementUnit": DEFAULT_MQ135_UNIT,
            "baseline": air_base,
            "warningThreshold": air_warn,
            "warning_threshold": air_warn,
            "dangerThreshold": air_danger,
            "danger_threshold": air_danger,
            "hysteresis": air_hyst,
            "scaleFactor": 1.0,
            "sensorState": air_sensor_state,
            "sensor_state": air_sensor_state,
            "airQualityStatus": air_status_upper,
            "status": air_status_upper,
            "state": air_status_upper.lower(),
            "sensorReady": air_ready,
            "sensor_ready": air_ready,
            "adcSaturated": air_sat,
            "adc_saturated": air_sat,
            "alert": air_alert,
            "buzzerState": air_buzzer,
            "buzzer_on": air_buzzer,
            "alarmMuted": air_muted,
            "alarm_muted": air_muted,
            "sensor_fault": air_fault,
            "fan_active": (telemetry.get("fan") == "on") if is_online else False,
            "trigger_adc": air_warn,
            "recovery_adc": max(0, air_warn - air_hyst),
            "alert_duration_ms": raw_air.get("alert_duration_ms", 0) if air_ready else 0,
            "alert_started_at": self.active_air_alert["started_at"] if (air_ready and self.active_air_alert) else None,
            "series": list(self.air_series) if is_online else [],
            "stale": not is_online,
            "history": self.recent_air_alerts(15),
            "online": is_online,
            "updatedAt": now_ts if is_online else None,
        }
        fan_on = (telemetry.get("fan") == "on") if is_online else None
        fan_view = {
            "isOn": fan_on,
            "state": ("on" if fan_on else "off") if is_online else "unknown",
            "mode": telemetry.get("fan_mode", "AUTO") if is_online else "AUTO",
            "reason": telemetry.get("fan_reason", "idle") if is_online else "offline",
            "online": is_online,
        }
        return {"session": session, "telemetry": telemetry, "last_known_telemetry": last_known,
                "system_health": self.system_health(),
                "bathtub": bathtub_view,
                "shower": shower_view,
                "air_quality": air_view,
                "smart_cct": self.cct_view(),
                "fan": fan_view,
                "pump_history": self.recent_pump_logs(20),
                "light_history": self.recent_cct_logs(20),
                "server_time": time.time(),
                "online_music": self.s3_music.shared_snapshot(),
                "users_revision": self.bridge.users.revision,
                "face_sync": self.bridge.face_users.status(),
                "control": {"supported": True, "session_id": self.control_id, "ready": self.manual_ready()},
                "lan": {"gateway_online": self.online(), "ready": self.ready(),
                        "last_snapshot_age_s": round(max(0, time.monotonic() - self.last_gateway), 1) if self.last_gateway >= 0 else None,
                        "last_disconnect": dict(self.gateway_diagnostics),
                        "control_heartbeat": self.heartbeat_diagnostics(),
                        "session_verified": self.valid(), "pump_fill_ready": self.scenes.capable(), "bathtub_timed_ready": bool(is_online and raw_tub), "shower_ready": bool(is_online), "smart_cct_ready": bool(is_online), "music_ready": self.music_capable(), "rgb_ready": self.rgb_capable(), "rgb_effects_ready": self.rgb_effects_capable(), "rgb_color_modes_ready": self.rgb_color_modes_capable()},
                "personalization": self.scenes.snapshot()}

    def get_result(self, cid):
        row = self.db.execute("SELECT request,result,synced FROM lan_commands WHERE id=?", (cid,)).fetchone()
        if row is None:
            return None
        result = json.loads(row[1]) if row[1] else dict(json.loads(row[0]), status="queued")
        result["cloud_synced"] = bool(row[2])
        return result

    def finish(self, cid, result):
        with self.db:
            self.db.execute("UPDATE lan_commands SET result=? WHERE id=? AND result IS NULL", (json.dumps(result, ensure_ascii=False), cid))

    async def broadcast(self, message):
        async def deliver(app):
            try:
                await asyncio.wait_for(app.send_json(message), timeout=0.5)
            except (TimeoutError, ConnectionError, RuntimeError):
                self.apps.discard(app)
                try: await asyncio.wait_for(app.close(),timeout=1)
                except (TimeoutError,ConnectionError,RuntimeError): pass
        await asyncio.gather(*(deliver(app) for app in tuple(self.apps)))

    def rgb_capable(self):
        return self.online() and rgb_ready(self.gateway_state)

    def rgb_effects_capable(self):
        return self.rgb_capable() and self.gateway_state.get("lighting_effects_supported") is True

    def rgb_color_modes_capable(self):
        rgb = self.gateway_state.get("telemetry", {}).get("rgb", {})
        return (self.rgb_effects_capable() and self.gateway_state.get("rgb_color_modes_supported") is True
                and type(rgb.get("color_modes_version")) is int and rgb.get("color_modes_version") == 1)

    async def submit(self, body, *, source="lan", profile_revision=None):
        light_extra = lighting_options(body)
        if body.get("device") == "music":
            return await self.s3_music.submit(body, source=source, profile_revision=profile_revision)
        extra = music_options(body)
        extra.update(light_extra)
        if body.get("device") == "rgb" and not self.rgb_capable():
            raise web.HTTPConflict(text=json.dumps({"error":"RGB_UPDATE_REQUIRED"}), content_type="application/json")
        if "effect" in light_extra.get("lighting", {}) and not self.rgb_effects_capable():
            raise web.HTTPConflict(text=json.dumps({"error":"RGB_EFFECTS_UPDATE_REQUIRED"}), content_type="application/json")
        if light_extra.get("lighting", {}).get("effect") in COLOR_MODES and not self.rgb_color_modes_capable():
            raise web.HTTPConflict(text=json.dumps({"error":"RGB_COLOR_MODES_UPDATE_REQUIRED"}), content_type="application/json")
        if body.get("device") == "mist":
            raise web.HTTPConflict(
                text=json.dumps({
                    "error": "MIST_REMOVED",
                    "message": "Chức năng phun sương đã được loại bỏ khỏi hệ thống.",
                }),
                content_type="application/json",
            )
        if body.get("device") not in DEVICES or (body.get("device") != "music" and body.get("state") not in {"on", "off"}):
            raise ValueError("Invalid command")
        async with self.lock:
            authority = body.get("authority", "face")
            if authority not in {"manual", "face"} or (authority == "manual" and source != "lan"):
                raise ValueError("Invalid command authority")
            manual = authority == "manual"
            if manual:
                if not self.manual_ready():
                    raise web.HTTPConflict(text=json.dumps({"error": "MANUAL_CONTROL_NOT_READY"}), content_type="application/json")
                identity = {"session_id": self.control_id, "user_id": "", "name": "Điều khiển thủ công"}
            else:
                if not self.valid():
                    raise web.HTTPForbidden(text=json.dumps({"error":"FACE_REQUIRED"}), content_type="application/json")
                if not self.ready():
                    raise web.HTTPConflict(text=json.dumps({"error":"LAN_GATEWAY_NOT_READY"}), content_type="application/json")
                identity = self.session
            if body["device"] == "music" and not self.music_capable():
                raise web.HTTPConflict(text=json.dumps({"error": "MUSIC_NOT_READY"}), content_type="application/json")
            target = body.get("target_percent")
            pump_action = body.get("pump_action")
            shower_level = body.get("shower_level")
            fan_mode = body.get("fan_mode")
            cct_mode = body.get("cct_mode")
            cct_color = body.get("cct_color")
            white_start = body.get("white_start")
            warm_start = body.get("warm_start")
            if fan_mode is not None:
                if body.get("device") != "fan" or not isinstance(fan_mode, str) or fan_mode not in FAN_MODES:
                    raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_FAN_MODE"}), content_type="application/json")
            if cct_mode is not None:
                if body.get("device") != "light" or not isinstance(cct_mode, str) or cct_mode not in CCT_MODES:
                    raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_CCT_MODE"}), content_type="application/json")
            if cct_color is not None:
                if body.get("device") != "light" or not isinstance(cct_color, str) or cct_color not in CCT_COLORS:
                    raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_CCT_COLOR"}), content_type="application/json")
            if white_start is not None or warm_start is not None:
                if body.get("device") != "light":
                    raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_CCT_SCHEDULE"}), content_type="application/json")
                eff_white = white_start if white_start is not None else self.cct_white_start
                eff_warm = warm_start if warm_start is not None else self.cct_warm_start
                if (not isinstance(eff_white, str) or not isinstance(eff_warm, str)
                        or not HHMM_RE.fullmatch(eff_white) or not HHMM_RE.fullmatch(eff_warm)
                        or eff_white == eff_warm):
                    raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_CCT_SCHEDULE"}), content_type="application/json")
                white_start, warm_start = eff_white, eff_warm
            if pump_action is not None:
                valid_pa = (
                    body.get("device") == "pump"
                    and (
                        (pump_action in {"confirm_empty", "pause"} and body.get("state") == "off")
                        or (pump_action == "resume" and body.get("state") == "on")
                    )
                )
                if not valid_pa:
                    raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_PUMP_ACTION"}), content_type="application/json")
            if shower_level is not None:
                raise web.HTTPConflict(
                    text=json.dumps({
                        "error": "SHOWER_INTENSITY_NOT_SUPPORTED",
                        "message": "Vòi sen hiện tại chỉ hỗ trợ bật hoặc tắt qua relay, không hỗ trợ điều chỉnh cường độ nước.",
                    }),
                    content_type="application/json",
                )
            if target is not None:
                if body.get("device") != "pump" or body.get("state") != "on" or type(target) is not int or not 1 <= target <= 100:
                    raise web.HTTPBadRequest(text=json.dumps({"error":"INVALID_PUMP_TARGET"}), content_type="application/json")
                tub_info = (self.gateway_state.get("telemetry") or {}).get("bathtub")
                if isinstance(tub_info, dict):
                    if target not in BATHTUB_LEVELS:
                        raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_PUMP_TARGET"}), content_type="application/json")
                    if tub_info.get("volume_confirmed") is not True:
                        raise web.HTTPConflict(text=json.dumps({"error": "TUB_CONFIRMATION_REQUIRED"}), content_type="application/json")
                elif not self.scenes.capable():
                    raise web.HTTPConflict(text=json.dumps({"error":"WATER_LEVEL_NOT_READY"}), content_type="application/json")
            supplied = body.get("request_id")
            if supplied is not None:
                if not isinstance(supplied,str) or not re.fullmatch(r"a_[A-Za-z0-9_-]{1,46}", supplied):
                    raise web.HTTPBadRequest(text=json.dumps({"error":"INVALID_REQUEST_ID"}), content_type="application/json")
                prior = self.db.execute("SELECT request FROM lan_commands WHERE id=?",(supplied,)).fetchone()
                if prior:
                    value = json.loads(prior[0])
                    if any(value[k] != body.get(k) for k in ["device","state","session_id"]) or value.get("authority", "face") != authority or value.get("target_percent") != target or value.get("pump_action") != pump_action or value.get("fan_mode") != fan_mode or value.get("cct_mode") != cct_mode or value.get("cct_color") != cct_color or value.get("white_start") != white_start or value.get("warm_start") != warm_start or any(value.get(k) != body.get(k) for k in MUSIC_FIELDS) or value.get("lighting") != light_extra.get("lighting"):
                        raise web.HTTPConflict(text=json.dumps({"error":"ID_CONFLICT"}), content_type="application/json")
                    return {"command_id":supplied,"status":"queued","transport":"lan"}
            pending = self.db.execute("SELECT id, request FROM lan_commands WHERE result IS NULL").fetchall()
            coalesced_ids = []
            if body.get("device") == "rgb":
                remaining = []
                for old_cid, raw_req in pending:
                    req = json.loads(raw_req)
                    if req.get("device") == "rgb" and req.get("session_id") == identity["session_id"]:
                        self.finish(old_cid, dict(req, status="applied", reason="COALESCED_RGB", timestamp=time.time()))
                        coalesced_ids.append(old_cid)
                    elif req.get("device") != "music":
                        remaining.append(req)
                if remaining:
                    raise web.HTTPConflict(text=json.dumps({"error":"COMMAND_PENDING"}), content_type="application/json")
            elif any(json.loads(row[1]).get("device") != "music" for row in pending):
                raise web.HTTPConflict(text=json.dumps({"error":"COMMAND_PENDING"}), content_type="application/json")
            for old_cid in coalesced_ids:
                await self.broadcast({"type":"result","result":self.get_result(old_cid)})
            expected = body.get("session_id")
            if expected and expected != identity.get("session_id"):
                raise web.HTTPConflict(text=json.dumps({"error":"SESSION_CHANGED"}), content_type="application/json")
            cid = supplied or "a_" + secrets.token_hex(12)
            cmd_source = body.get("client_source") if body.get("client_source") in {"app", "web", "voice"} else source
            self.last_device_source[body["device"]] = cmd_source
            command = {"id":cid, "device":body["device"], "state":body["state"],
                       "session_id":identity["session_id"], "user_id":identity["user_id"],
                       "name":identity["name"], "source":source, "created_at":time.time(),
                       "expires_at":time.time() + 10}
            if manual: command["authority"] = "manual"
            command.update(extra)
            if target is not None:
                command["target_percent"] = target
            if pump_action is not None:
                command["pump_action"] = pump_action
            if fan_mode is not None:
                command["fan_mode"] = fan_mode
            if cct_mode is not None:
                command["cct_mode"] = cct_mode
            if cct_color is not None:
                command["cct_color"] = cct_color
            if white_start is not None:
                command["white_start"] = white_start
            if warm_start is not None:
                command["warm_start"] = warm_start
            if profile_revision is not None:
                command["profile_revision"] = profile_revision
            if source == "lan":
                run = self.scenes.snapshot()
                if run and (run["status"] in {"waiting", "running"} or
                            (run["status"] == "filling" and body["device"] == "pump")):
                    self.scenes.cancel(self.session.get("session_id", ""), "MANUAL_OVERRIDE")
            with self.db:
                self.db.execute("INSERT INTO lan_commands(id,request) VALUES (?,?)", (cid,json.dumps(command,ensure_ascii=False)))
            try:
                fields = ["id", "device", "state", "session_id", "expires_at", "target_percent", "pump_action", "fan_mode", "cct_mode", "cct_color", "white_start", "warm_start", "authority", "track", "volume", "repeat", "mode", "playlist", "lighting"]
                await asyncio.wait_for(self.gateway.send_json({"type":"command", **{k:command[k] for k in fields if k in command}}), timeout=1)
            except (TimeoutError, ConnectionError, RuntimeError):
                result = dict(command, status="uncertain",reason="LAN_SEND_UNCONFIRMED",timestamp=time.time())
                self.finish(cid,result)
                await self.broadcast({"type":"result","result":self.get_result(cid)})
            return {"command_id":cid,"status":"queued","transport":"lan"}

    async def watch_gateway(self, request, ws, connected_at, diagnostics):
        while not ws.closed:
            await asyncio.sleep(0.5)
            if self.gateway is not ws:
                return
            last_snapshot = max(connected_at, self.last_gateway)
            age = time.monotonic() - last_snapshot
            if age < GATEWAY_SNAPSHOT_TIMEOUT:
                continue
            diagnostics["reason"] = "snapshot_timeout"
            print(f"[LAN] Gateway snapshot timeout after {age:.1f}s; closing stale connection", flush=True)
            try:
                await asyncio.wait_for(ws.close(code=1001, message=b"Gateway snapshot timeout"), timeout=2)
            except (TimeoutError, ConnectionError, RuntimeError):
                pass
            finally:
                # A peer that cannot finish the close handshake must not keep
                # the single authenticated gateway slot occupied indefinitely.
                transport = request.transport
                if transport is not None:
                    transport.close()
            return

    async def _handle_gateway_face_log(self, ws, data: dict):
        try:
            async with self._face_log_sem:
                ack = await self.bridge.ingest_gateway_face_log(data)
            if self.gateway is ws and not ws.closed:
                try:
                    await asyncio.wait_for(ws.send_json(ack), timeout=2.0)
                except (TimeoutError, ConnectionError, RuntimeError):
                    pass
        except Exception as exc:
            print(f"[LAN] gateway face_log handler error: {type(exc).__name__}", flush=True)

    async def gateway_ws(self, request):
        key = self.bridge.cfg.get("gateway_key", "")
        if len(key) < 32 or not hmac.compare_digest(request.headers.get("X-Gateway-Key", ""), key):
            return web.json_response({"error":"unauthorized"}, status=401)
        if request.headers.get("X-Room-Id") != self.bridge.cfg["room_id"]:
            return web.json_response({"error":"wrong_room"}, status=403)
        if self.gateway is not None and not self.gateway.closed:
            return web.json_response({"error":"gateway_already_connected"},status=409)
        # Snapshots + control leases are the application heartbeat. A dedicated
        # watchdog also detects a bridge whose TCP/Pong handling still runs.
        ws = web.WebSocketResponse(max_msg_size=GATEWAY_MAX_MESSAGE_BYTES)
        await ws.prepare(request)
        self.gateway = ws
        self.gateway_state = {}
        self.last_gateway = -1.0
        self.control_sent = -10.0
        print(f"[LAN] Gateway connected; max_message_bytes={GATEWAY_MAX_MESSAGE_BYTES}", flush=True)
        connected_at = time.monotonic()
        messages = snapshots = last_message_bytes = peak_message_bytes = 0
        socket_error = ""
        diagnostics = {"reason": "socket_closed", "websocket_error_code": None, "error_detail": ""}
        watchdog = asyncio.create_task(self.watch_gateway(request, ws, connected_at, diagnostics))
        try:
            async for message in ws:
                if message.type != WSMsgType.TEXT:
                    if message.type == WSMsgType.ERROR:
                        # A peer that drops TCP during the close handshake can
                        # replace the final close_code with 1006. The ERROR
                        # message retains the parser's original code/reason.
                        error = message.data if isinstance(message.data, BaseException) else ws.exception()
                        socket_error = type(error).__name__ if error is not None else "WebSocketError"
                        code = getattr(error, "code", None)
                        diagnostics["websocket_error_code"] = int(code) if code is not None else None
                        diagnostics["error_detail"] = str(error)[:240] if error is not None else ""
                        if code == WSCloseCode.MESSAGE_TOO_BIG:
                            diagnostics["reason"] = "message_too_large"
                        elif code == WSCloseCode.INVALID_TEXT:
                            diagnostics["reason"] = "invalid_utf8"
                        elif code == WSCloseCode.PROTOCOL_ERROR:
                            diagnostics["reason"] = "websocket_protocol_error"
                        elif diagnostics["reason"] == "socket_closed":
                            diagnostics["reason"] = "websocket_error"
                        break
                    continue
                messages += 1
                last_message_bytes = len(message.data.encode("utf-8"))
                peak_message_bytes = max(peak_message_bytes, last_message_bytes)
                try:
                    data = json.loads(message.data)
                    if not isinstance(data,dict): raise ValueError()
                    if data.get("type") == "snapshot":
                        if not isinstance(data.get("telemetry"),dict): raise ValueError()
                        self.gateway_state = data
                        self.last_gateway = time.monotonic()
                        self.had_gateway = True
                        self.last_known_telemetry = dict(data.get("telemetry") or {})
                        snapshots += 1
                        self.observe_hardware_events(data.get("telemetry") or {})
                        ack_updated = self.observe_diagnostics(data)
                        await self.s3_music.observe(data.get("online_music", {}))
                        lease_needed = (
                            bool(data.get("manual_control_supported"))
                            and (
                                data.get("control_id") != self.control_id
                                or not data.get("manual_session_valid")
                                or not data["telemetry"].get("manual_authorized")
                            )
                        )
                        if (snapshots == 1 and lease_needed) or ack_updated:
                            await self.control_heartbeat(force=True)
                        if self.air_config_pending_push and data["telemetry"].get("devkit_online") is True:
                            if await self._push_air_config_to_gateway():
                                self.air_config_pending_push = False
                                self._save_persisted_air_config()
                    elif data.get("type") == "result":
                        result = data.get("result", {})
                        cid = result.get("id", "")
                        if not isinstance(cid,str): raise ValueError()
                        row = self.db.execute("SELECT request,result FROM lan_commands WHERE id=?",(cid,)).fetchone()
                        if not row or row[1]: continue
                        command = json.loads(row[0])
                        if (result.get("status") not in FINAL
                                or any(result.get(k) != command[k] for k in ["id","device","state","session_id"])
                                or ("target_percent" in command and result.get("target_percent") != command["target_percent"])
                                or ("pump_action" in command and result.get("pump_action") != command["pump_action"])
                                or ("fan_mode" in command and result.get("fan_mode") != command["fan_mode"])
                                or ("cct_mode" in command and result.get("cct_mode") != command["cct_mode"])
                                or ("cct_color" in command and result.get("cct_color") != command["cct_color"])
                                or ("white_start" in command and result.get("white_start") != command["white_start"])
                                or ("warm_start" in command and result.get("warm_start") != command["warm_start"])
                                or result.get("authority", "face") != command.get("authority", "face")
                                or any(result.get(k) != command.get(k) for k in MUSIC_FIELDS)
                                or result.get("lighting") != command.get("lighting")
                                or not isinstance(result.get("timestamp"),(int,float))
                                or not math.isfinite(result["timestamp"])):
                            raise ValueError()
                        # Canonical identity comes from the committed Face session.
                        result.update(user_id=command["user_id"],name=command["name"],source=command["source"])
                        if "profile_revision" in command:
                            result["profile_revision"] = command["profile_revision"]
                        self.finish(cid,result)
                        await self.broadcast({"type":"result","result":self.get_result(cid)})
                        print(f"[LAN] {cid}: {result['status']} ({result.get('reason','')})",flush=True)
                    elif data.get("type") == "face_log":
                        seq_raw = data.get("seq", 0)
                        seq_val = seq_raw if type(seq_raw) is int and 0 <= seq_raw <= 0xFFFFFFFF else 0
                        if last_message_bytes > 4096:
                            await ws.send_json({"type": "face_log_ack", "seq": seq_val, "ok": False, "count": 0, "logindex": 0, "reason": "PAYLOAD_TOO_LARGE"})
                        elif len(self._face_log_tasks) >= 4:
                            await ws.send_json({"type": "face_log_ack", "seq": seq_val, "ok": False, "count": 0, "logindex": 0, "reason": "SERVER_BUSY"})
                        else:
                            t = asyncio.create_task(self._handle_gateway_face_log(ws, data))
                            self._face_log_tasks.add(t)
                            t.add_done_callback(self._face_log_tasks.discard)
                except (ValueError, TypeError, AttributeError):
                    diagnostics["reason"] = "invalid_gateway_message"
                    await ws.close(code=1008,message=b"Invalid gateway message")
                    break
        finally:
            watchdog.cancel()
            age = time.monotonic() - self.last_gateway if self.last_gateway >= connected_at else None
            self.gateway_diagnostics = dict(reason=diagnostics["reason"], close_code=ws.close_code, error=socket_error,
                websocket_error_code=diagnostics["websocket_error_code"], error_detail=diagnostics["error_detail"],
                max_message_bytes=GATEWAY_MAX_MESSAGE_BYTES, last_message_bytes=last_message_bytes,
                peak_message_bytes=peak_message_bytes,
                duration_s=round(time.monotonic() - connected_at, 1), messages=messages,
                snapshots=snapshots, last_snapshot_age_s=round(age, 1) if age is not None else None,
                last_memory=self.gateway_state.get('gateway_memory', {}),
                control_heartbeat=self.heartbeat_diagnostics())
            if diagnostics["reason"] in {"invalid_utf8", "snapshot_timeout", "message_too_large", "websocket_protocol_error", "invalid_gateway_message"}:
                self.fault_active = True
                err_id = f"srv_{int(time.time() * 1000)}"
                self.record_system_error(err_id, {
                    "error_id": err_id,
                    "room_id": self.bridge.cfg.get("room_id", ""),
                    "error_code": "SB_LAN_INVALID_FRAME" if diagnostics["reason"] == "invalid_utf8" else "SB_SERVER_UNREACHABLE",
                    "state": "FAULT_DETECTED",
                    "source": "server_lan_hub",
                    "detail": f"{diagnostics['reason']}: {diagnostics['error_detail']}",
                    "action": "close_and_await_gateway_reconnect",
                    "recovered": False,
                    "timestamp": time.time(),
                })
            print(f"[LAN] Gateway closed {self.gateway_diagnostics}", flush=True)
            self.s3_music.disconnected()
            if self.gateway is ws:
                self.gateway = None
                self.gateway_state = {}
            await self.expire(disconnected=True)
            print("[LAN] Gateway disconnected; pending commands are not replayed",flush=True)
            # Publish disconnect/clear the slot before awaiting cancellation:
            # aiohttp can cancel the request as soon as the peer closes TCP.
            await asyncio.gather(watchdog, return_exceptions=True)
        return ws

    async def app_ws(self, request):
        ws = web.WebSocketResponse(heartbeat=15, max_msg_size=4096)
        await ws.prepare(request)
        try:
            message = await ws.receive(timeout=5)
            data = json.loads(message.data) if message.type == WSMsgType.TEXT else {}
            if (not isinstance(data,dict) or data.get("type") != "auth"
                    or not isinstance(data.get("key"),str)
                    or not hmac.compare_digest(data["key"],self.bridge.cfg["api_key"])):
                await ws.close(code=1008,message=b"Unauthorized")
                return ws
            if len(self.apps) >= 8:
                await ws.close(code=1013,message=b"Too many clients")
                return ws
            self.apps.add(ws)
            await ws.send_json({"type":"ready"})
            await ws.send_json({"type":"snapshot","data":self.snapshot(),"logs":self.logs})
            async for message in ws:
                if message.type == WSMsgType.TEXT and message.data == '{"type":"refresh"}':
                    await ws.send_json({"type":"snapshot","data":self.snapshot(),"logs":self.logs})
        except (TimeoutError, ValueError, TypeError):
            await ws.close(code=1008,message=b"Authentication required")
        finally:
            self.apps.discard(ws)
        return ws

    async def expire(self, disconnected=False):
        rows = list(self.db.execute("SELECT id,request FROM lan_commands WHERE result IS NULL"))
        for cid, raw in rows:
            command = json.loads(raw)
            if disconnected or command["expires_at"] <= time.time():
                self.finish(cid,dict(command,status="uncertain",reason="LAN_DISCONNECTED" if disconnected else "ACK_TIMEOUT",timestamp=time.time()))
                await self.broadcast({"type":"result","result":self.get_result(cid)})

    async def revoke(self):
        sid = self.session.get("session_id", "")
        self.revoked.add(sid)
        self.session["authorized"] = False
        if self.online():
            try:
                await asyncio.wait_for(self.gateway.send_json({"type":"revoke","session_id":sid}),timeout=1)
            except (TimeoutError,ConnectionError,RuntimeError):
                pass
        await self.broadcast({"type":"snapshot","data":self.snapshot(),"logs":self.logs})

    async def verify_loop(self):
        while True:
            try:
                async with self.bridge.cloud_lock:
                    value = await asyncio.to_thread(self.bridge.store.get, "session") or {}
                    self.accept_session(value)
            except Exception as exc:
                print(f"[LAN] Session verification pending: {type(exc).__name__}", flush=True)
            await asyncio.sleep(5)

    async def sync_loop(self):
        while True:
            row = self.db.execute("SELECT id,result FROM lan_commands WHERE result IS NOT NULL AND synced=0 ORDER BY rowid LIMIT 1").fetchone()
            if row:
                cid, raw = row
                try:
                    result = json.loads(raw)
                    await asyncio.to_thread(self.bridge.store.update, {"results/"+cid:result, "command_logs/"+cid:result})
                    with self.db: self.db.execute("UPDATE lan_commands SET synced=1 WHERE id=?", (cid,))
                except Exception as exc:
                    print(f"[LAN SYNC] {cid}: pending ({type(exc).__name__})", flush=True)
            err_row = self.db.execute("SELECT id,payload FROM system_errors WHERE synced=0 ORDER BY rowid LIMIT 1").fetchone()
            if err_row:
                eid, eraw = err_row
                try:
                    epayload = json.loads(eraw)
                    await asyncio.to_thread(self.bridge.store.update, {"system_errors/"+eid: epayload})
                    with self.db: self.db.execute("UPDATE system_errors SET synced=1 WHERE id=?", (eid,))
                except Exception as exc:
                    print(f"[LAN ERROR SYNC] {eid}: pending ({type(exc).__name__})", flush=True)
            air_row = self.db.execute("SELECT id,payload FROM air_alerts WHERE synced=0 ORDER BY rowid LIMIT 1").fetchone()
            if air_row:
                aid, araw = air_row
                try:
                    apayload = json.loads(araw)
                    await asyncio.to_thread(self.bridge.store.update, {"air_alerts/"+aid: apayload})
                    with self.db: self.db.execute("UPDATE air_alerts SET synced=1 WHERE id=?", (aid,))
                except Exception as exc:
                    print(f"[LAN AIR SYNC] {aid}: pending ({type(exc).__name__})", flush=True)
            pump_row = self.db.execute("SELECT id,payload FROM pump_logs WHERE synced=0 ORDER BY rowid LIMIT 1").fetchone()
            if pump_row:
                pid, praw = pump_row
                try:
                    ppayload = json.loads(praw)
                    await asyncio.to_thread(self.bridge.store.update, {"pump_logs/"+pid: ppayload})
                    with self.db: self.db.execute("UPDATE pump_logs SET synced=1 WHERE id=?", (pid,))
                except Exception as exc:
                    print(f"[LAN PUMP SYNC] {pid}: pending ({type(exc).__name__})", flush=True)
            cct_row = self.db.execute("SELECT id,payload FROM cct_logs WHERE synced=0 ORDER BY rowid LIMIT 1").fetchone()
            if cct_row:
                lid, lraw = cct_row
                try:
                    lpayload = json.loads(lraw)
                    await asyncio.to_thread(self.bridge.store.update, {"cct_logs/"+lid: lpayload})
                    with self.db: self.db.execute("UPDATE cct_logs SET synced=1 WHERE id=?", (lid,))
                except Exception as exc:
                    print(f"[LAN CCT LOG SYNC] {lid}: pending ({type(exc).__name__})", flush=True)
            if self.cct_state_dirty:
                try:
                    await asyncio.to_thread(self.bridge.store.update, {"smart_cct": self.cct_view()})
                    self.cct_state_dirty = False
                except Exception as exc:
                    print(f"[LAN CCT SYNC] pending ({type(exc).__name__})", flush=True)
            if self.air_config_dirty:
                try:
                    cal_doc = self._save_persisted_air_config()
                    await asyncio.to_thread(self.bridge.store.update, {"hardware_calibration": cal_doc})
                    self.air_config_dirty = False
                except Exception as exc:
                    print(f"[LAN AIR CFG SYNC] pending ({type(exc).__name__})", flush=True)
            await asyncio.sleep(2)

    async def logs_loop(self):
        while True:
            try:
                values = await asyncio.to_thread(self.bridge.store.logs)
                self.logs = sorted(values.values(),key=lambda x:x.get("timestamp",0),reverse=True)[:100]
            except Exception:
                pass
            await asyncio.sleep(10)

    async def run(self):
        workers = [asyncio.create_task(f()) for f in [self.control_loop,self.verify_loop,self.sync_loop,self.logs_loop,
                                                    self.scenes.loop,self.scenes.sync_loop]]
        try:
            while True:
                await self.expire()
                await self.broadcast({"type":"snapshot", "data":self.snapshot(), "logs":self.logs})
                await asyncio.sleep(0.5)
        finally:
            for worker in workers: worker.cancel()
            await asyncio.gather(*workers,return_exceptions=True)

    async def start(self, app):
        self.task = asyncio.create_task(self.run())

    async def stop(self, app):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task,return_exceptions=True)
        async def close(ws):
            try: await asyncio.wait_for(ws.close(code=1001,message=b"Server shutdown"),timeout=1)
            except (TimeoutError,ConnectionError,RuntimeError): pass
        sockets = list(self.apps)
        if self.gateway is not None: sockets.append(self.gateway)
        await asyncio.gather(*(close(ws) for ws in sockets))
