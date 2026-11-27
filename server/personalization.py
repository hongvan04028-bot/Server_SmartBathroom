"""Face-ID profiles and one-shot, acknowledged scene execution.

Profiles live in Firestore. The immutable scene belongs to its committed Face
session; the durable local ledger prevents reapplying it after reconnect/restart.
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import math
import time

from aiohttp import web
from lighting import DEFAULT as LIGHTING_DEFAULT, settings as lighting_settings, COLOR_MODES
from music import DEFAULT as MUSIC_DEFAULT, settings as music_settings

DEVICES = ("rgb", "fan", "pump")
ACTIVE = {"waiting", "running", "filling"}


def default_profile(uid, user):
    return {
        "schema_version": 2, "user_id": uid, "name": user["name"],
        "revision": 0, "enabled": False,
        "devices": {"rgb": True, "fan": True},
        "pump": {"enabled": False, "target_percent": 75}, "music": dict(MUSIC_DEFAULT), "updated_at": 0,
    }


def validated_profile(body):
    if not isinstance(body, dict) or set(body) - {"enabled", "devices", "pump", "revision", "music", "lighting"}:
        raise ValueError("Invalid profile fields")
    if type(body.get("enabled")) is not bool or type(body.get("revision")) is not int or body["revision"] < 0:
        raise ValueError("Invalid profile revision/enabled")
    devices, pump = body.get("devices"), body.get("pump")
    # Accept both new {"rgb","fan"} and legacy Firestore profiles that still carry "light" or "mist".
    if not isinstance(devices, dict) or set(devices) not in ({"rgb", "fan"}, {"light", "fan"}, {"light", "fan", "mist"}, {"rgb", "fan", "mist"}):
        raise ValueError("Invalid profile devices")
    if any(type(v) is not bool for v in devices.values()):
        raise ValueError("Device settings must be boolean")
    if not isinstance(pump, dict) or set(pump) != {"enabled", "target_percent"}:
        raise ValueError("Invalid pump settings")
    target = pump["target_percent"]
    if type(pump["enabled"]) is not bool or type(target) is not int or not 1 <= target <= 100:
        raise ValueError("Pump target must be 1..100 percent")
    if "music" in body:
        music_settings(body["music"])
    result = copy.deepcopy(body)
    # Migrate old personalized light preference to RGB; omit deprecated mist hardware.
    result["devices"] = {"rgb": devices.get("rgb", devices.get("light", True)),
                         "fan": devices["fan"]}
    if "lighting" in body:
        result["lighting"] = lighting_settings(body["lighting"])
    return result


class Profiles:
    def __init__(self, bridge):
        self.bridge = bridge
        self.lock = asyncio.Lock()

    def user(self, uid):
        user = self.bridge.cfg["users"].get(uid, {})
        if user.get("enabled") is not True or not isinstance(user.get("name"), str) or not user["name"].strip():
            raise web.HTTPNotFound(text=json.dumps({"error": "USER_NOT_REGISTERED"}), content_type="application/json")
        return user

    async def get(self, uid):
        user = self.user(uid)
        value = await asyncio.to_thread(self.bridge.store.get, "profiles/" + uid)
        if value is None:
            return default_profile(uid, user)
        fields = validated_profile({k: value.get(k) for k in ("enabled", "devices", "pump", "revision", "music", "lighting") if k not in {"music", "lighting"} or k in value})
        return dict(default_profile(uid, user), **fields, updated_at=value.get("updated_at", 0))

    async def list(self):
        users = [str(uid) for uid, user in self.bridge.cfg["users"].items()
                 if user.get("enabled") is True and user.get("name", "").strip()]
        # Bound concurrent cloud reads, including installations with many users.
        sem = asyncio.Semaphore(4)
        async def one(uid):
            async with sem:
                return await self.get(uid)
        return await asyncio.gather(*(one(uid) for uid in users[:64]))

    async def save(self, uid, body):
        fields = validated_profile(body)
        self.user(uid)
        async with self.lock:
            old = await self.get(uid)
            if fields["revision"] != old["revision"]:
                raise web.HTTPConflict(text=json.dumps({"error": "PROFILE_CHANGED"}), content_type="application/json")
            if "music" not in fields:
                fields["music"] = old["music"]
            if "lighting" not in fields and "lighting" in old:
                fields["lighting"] = old["lighting"]
            fields["revision"] += 1
            value = dict(default_profile(uid, self.user(uid)), **fields, updated_at=time.time())
            await asyncio.to_thread(self.bridge.store.update, {"profiles/" + uid: value})
            return value


class Scenes:
    START_WINDOW = 45

    def __init__(self, hub):
        self.hub, self.db = hub, hub.db
        self.db.execute("CREATE TABLE IF NOT EXISTS personal_scenes (session_id TEXT PRIMARY KEY, status TEXT NOT NULL, payload TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 1, synced_revision INTEGER NOT NULL DEFAULT 0)")
        self.db.execute("CREATE INDEX IF NOT EXISTS scene_status ON personal_scenes(status)")
        # A sent command might have executed even if its ACK never arrived.
        for sid, raw in list(self.db.execute("SELECT session_id,payload FROM personal_scenes WHERE status IN ('waiting','running','filling')")):
            run = json.loads(raw)
            if run["status"] in ACTIVE:
                run.update(status="interrupted", reason="SERVER_RESTARTED", finished_at=time.time())
                self.write(run)
        self.db.commit()

    def read(self, sid):
        row = self.db.execute("SELECT payload FROM personal_scenes WHERE session_id=?", (sid,)).fetchone()
        return json.loads(row[0]) if row else None

    def write(self, run):
        run["updated_at"] = time.time()
        with self.db:
            self.db.execute("UPDATE personal_scenes SET status=?,payload=?,revision=revision+1 WHERE session_id=?",
                            (run["status"], json.dumps(run, ensure_ascii=False), run["session_id"]))

    def observe(self, session):
        profile, sid = session.get("personalization"), session.get("session_id", "")
        if not isinstance(profile, dict) or not profile.get("enabled") or not sid or self.read(sid):
            return
        started = session.get("started_at", 0)
        if not isinstance(started, (int, float)) or not 0 <= time.time() - started < self.START_WINDOW:
            return
        try:
            fields = validated_profile({k: profile.get(k) for k in ("enabled", "devices", "pump", "revision", "music", "lighting") if k not in {"music", "lighting"} or k in profile})
        except ValueError:
            return
        profile = dict(profile, **fields)
        actions = [{"device": name, "state": "on" if profile["devices"][name] else "off", "status": "pending"}
                   for name in DEVICES if name != "pump"]
        next(a for a in actions if a["device"] == "rgb")["lighting"] = lighting_settings(profile.get("lighting", LIGHTING_DEFAULT))
        music = profile.get("music", MUSIC_DEFAULT)
        if music.get("enabled"):
            actions.append({"device": "music", "state": "play", "status": "pending",
                            **{k: music[k] for k in ("track", "volume", "repeat", "query", "artist", "volume_percent") if k in music}})
        action = {"device": "pump", "state": "on" if profile["pump"]["enabled"] else "off", "status": "pending"}
        if profile["pump"]["enabled"]:
            action["target_percent"] = profile["pump"]["target_percent"]
        actions.append(action)
        run = {"session_id": sid, "user_id": session["user_id"], "name": session["name"],
               "profile_revision": profile["revision"], "status": "waiting", "reason": "WAITING_FOR_GATEWAY",
               "started_at": started, "updated_at": time.time(), "actions": actions}
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO personal_scenes(session_id,status,payload) VALUES (?,'waiting',?)",
                            (sid, json.dumps(run, ensure_ascii=False)))
        print(f"[PROFILE] session={sid} user={session['user_id']} queued", flush=True)

    def snapshot(self):
        sid = self.hub.session.get("session_id", "")
        return self.read(sid) if sid else None

    def cancel(self, sid, reason):
        run = self.read(sid)
        if run and run["status"] in ACTIVE:
            run.update(status="cancelled", reason=reason, finished_at=time.time())
            self.write(run)

    @staticmethod
    def command_id(sid, device):
        return "a_p_" + hashlib.sha256((sid + ":" + device).encode()).hexdigest()[:32]

    def finish(self, run, status, reason):
        run.update(status=status, reason=reason, finished_at=time.time())
        self.write(run)
        print(f"[PROFILE] session={run['session_id']} {status}: {reason}", flush=True)

    def capable(self):
        t = self.hub.gateway_state.get("telemetry") or {}
        tub = t.get("bathtub")
        if self.hub.online() and isinstance(tub, dict) and tub.get("volume_confirmed") is True:
            return True
        value = t.get("water_level_percent")
        return (self.hub.online() and self.hub.gateway_state.get("pump_target_supported") is True
                and t.get("pump_fill_supported") is True
                and t.get("water_level_valid") is True and type(value) in (int, float)
                and math.isfinite(value) and 0 <= value <= 100)

    async def tick(self):
        # Only the current, freshly verified Face session can issue a scene.
        for sid, raw in list(self.db.execute("SELECT session_id,payload FROM personal_scenes WHERE status IN ('waiting','running','filling')")):
            run = json.loads(raw)
            if run["status"] not in ACTIVE:
                continue
            if sid != self.hub.session.get("session_id") or not self.hub.valid():
                self.finish(run, "cancelled", "SESSION_ENDED_OR_UNVERIFIED")
                continue
            if run["status"] == "filling":
                t = self.hub.gateway_state.get("telemetry") or {}
                pump = run["actions"][-1]
                if not self.hub.online():
                    self.finish(run, "interrupted", "FILL_CONNECTION_LOST")
                elif t.get("pump_fill_id") == pump.get("command_id"):
                    state = t.get("pump_fill_state")
                    if state == "target_reached":
                        pump["fill_status"] = "target_reached"
                        partial = any(a["status"] != "applied" for a in run["actions"])
                        self.finish(run, "partial" if partial else "completed", "TARGET_REACHED")
                    elif state in {"sensor_error", "timeout", "stopped", "session_ended"}:
                        pump["fill_status"] = state
                        self.finish(run, "partial", "PUMP_" + state.upper())
                continue
            music_wait = any(a["device"] == "music" and a["status"] == "queued" for a in run["actions"])
            unfinished = any(a["status"] in {"pending", "queued"} for a in run["actions"])
            if time.time() - run["started_at"] >= self.START_WINDOW and not music_wait and unfinished:
                self.finish(run, "partial", "SCENE_START_TIMEOUT")
                continue
            if not self.hub.ready():
                if run["status"] == "running":
                    self.finish(run, "interrupted", "GATEWAY_LOST")
                continue
            ordered = sorted(run["actions"], key=lambda a: a["device"] == "music")
            action = next((a for a in ordered if a["status"] in {"pending", "queued"}), None)
            if action is None:
                pump = run["actions"][-1]
                if pump.get("target_percent") and pump["status"] == "applied":
                    run.update(status="filling", reason="FILL_STARTED")
                    self.write(run)
                else:
                    partial = any(a["status"] != "applied" for a in run["actions"])
                    self.finish(run, "partial" if partial else "completed", "SCENE_PARTIAL" if partial else "SCENE_APPLIED")
                continue
            cid = self.command_id(sid, action["device"])
            result = self.hub.get_result(cid)
            if result is not None:
                action.update(command_id=cid, status=result["status"], reason=result.get("reason", ""))
                if result["status"] in {"rejected", "uncertain"}:
                    if action["device"] == "music":
                        self.write(run)
                    else:
                        self.finish(run, "partial", "COMMAND_" + result["status"].upper())
                elif result["status"] == "applied":
                    self.write(run)
                continue
            if action["device"] == "rgb" and not self.hub.rgb_capable():
                action.update(status="blocked", reason="RGB_UPDATE_REQUIRED")
                self.write(run)
                continue
            if "effect" in action.get("lighting", {}) and not self.hub.rgb_effects_capable():
                action.update(status="blocked", reason="RGB_EFFECTS_UPDATE_REQUIRED")
                self.write(run)
                continue
            if action.get("lighting", {}).get("effect") in COLOR_MODES and not self.hub.rgb_color_modes_capable():
                action.update(status="blocked", reason="RGB_COLOR_MODES_UPDATE_REQUIRED")
                self.write(run)
                continue
            if action["device"] == "music" and not self.hub.music_capable():
                action.update(status="blocked", reason="S3_UPDATE_REQUIRED")
                self.write(run)
                continue
            if action.get("target_percent") and not self.capable():
                action.update(status="blocked", reason="WATER_LEVEL_NOT_READY")
                self.write(run)
                continue
            body = {k: action[k] for k in ("device", "state", "target_percent", "track", "volume", "repeat", "query", "artist", "volume_percent", "lighting") if k in action}
            body.update(session_id=sid, request_id=cid)
            try:
                await self.hub.submit(body, source="profile", profile_revision=run["profile_revision"])
            except web.HTTPConflict as exc:
                if json.loads(exc.text).get("error") == "COMMAND_PENDING":
                    continue
                reason = json.loads(exc.text).get("error", "GATEWAY_NOT_READY")
                if action["device"] == "music":
                    action.update(status="blocked", reason=reason)
                    self.write(run)
                else:
                    self.finish(run, "partial", reason)
                continue
            except web.HTTPException:
                self.finish(run, "cancelled", "SESSION_ENDED_OR_UNVERIFIED")
                continue
            latest = self.read(sid)
            if latest and latest["status"] in {"waiting", "running"}:
                latest_action = next(a for a in latest["actions"] if a["device"] == action["device"])
                latest_action.update(status="queued", command_id=cid)
                latest.update(status="running", reason="APPLYING_PROFILE")
                self.write(latest)

    async def loop(self):
        while True:
            try:
                await self.tick()
            except Exception as exc:
                print(f"[PROFILE] execution paused: {type(exc).__name__}", flush=True)
            await asyncio.sleep(0.1)

    async def sync_loop(self):
        while True:
            row = self.db.execute("SELECT session_id,payload,revision FROM personal_scenes WHERE synced_revision<revision ORDER BY rowid LIMIT 1").fetchone()
            if row:
                sid, raw, revision = row
                try:
                    await asyncio.to_thread(self.hub.bridge.store.update, {"profile_runs/" + sid: json.loads(raw)})
                    with self.db:
                        self.db.execute("UPDATE personal_scenes SET synced_revision=? WHERE session_id=?", (revision, sid))
                except Exception as exc:
                    print(f"[PROFILE SYNC] pending: {type(exc).__name__}", flush=True)
            await asyncio.sleep(2)
