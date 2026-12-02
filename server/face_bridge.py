"""Face terminal reg/sendlog -> durable SQLite outbox -> Cloud Firestore.

This server has NO connection to the XiaoZhi speech/AI backend.
Start: python face_bridge.py --config config.json
"""
from __future__ import annotations
import argparse
import asyncio
from collections import deque
import hashlib
import hmac
import ipaddress
import json
import os
import re
import secrets
import sqlite3
import ssl
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from aiohttp import WSMsgType, web
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed
from firestore_store import FirebaseStore
from lan_hub import LanHub
from personalization import Profiles
from lighting import options as lighting_options
from users import UserRegistry
from face_users import FaceUsers, FaceDirectory
from music import options as music_options
from online_music import OnlineMusic

KEY = re.compile(r"^[A-Za-z0-9_-]{1,48}$")
DEVICES = {"fan", "light", "rgb", "pump", "shower", "music"}

def iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="seconds")

def device_epoch(value: object, tz: ZoneInfo) -> float | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("/", "-").replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=tz)
        return dt.timestamp()
    except (ValueError, OverflowError):
        return None

def normalize(message: dict, record: dict, cfg: dict, received: float) -> dict:
    """Match the fields in the user's original working reg/sendlog bridge."""
    sn = str(message.get("sn", ""))[:128]
    uid = str(record.get("enrollid", record.get("id", ""))).strip()[:64]
    name = str(record.get("name") or "")[:128]
    when = str(record.get("time") or "")[:128]
    mode, event = record.get("mode"), record.get("event")
    # Do not assume event=0 when the field is missing.
    user = cfg["users"].get(uid, {})
    recognized = uid not in {"", "0", "99999999", "None"} and str(event) == "0"
    enrolled = recognized and user.get("enabled") is True and bool(user.get("name", "").strip())
    epoch = device_epoch(when, ZoneInfo(cfg["timezone"]))
    identity = [sn, uid, when, str(mode), str(event)]
    event_id = hashlib.sha256(json.dumps(identity, ensure_ascii=False).encode()).hexdigest()[:40]
    # Photos/templates are deliberately excluded from both SQLite and Firebase.
    return {
        "id": event_id, "device_sn": sn, "user_id": uid,
        "name": user.get("name", name) if enrolled else name,
        "date": when, "event_timestamp": epoch, "received_at": iso(received),
        "timestamp": received, "mode": str(mode), "event": str(event),
        "recognized": recognized, "registered": enrolled,
    }

def eligible(item: dict, cfg: dict, now: float) -> tuple[bool, str]:
    if not item["registered"]:
        return False, "UNREGISTERED_OR_FAILED"
    if item["mode"] not in {str(x) for x in cfg["allowed_face_modes"]}:
        return False, "FACE_MODE_NOT_CONFIGURED_OR_NOT_FACE"
    stamp = item["event_timestamp"]
    age = cfg["face_max_age_seconds"]
    if stamp is None or not (-10 <= now - stamp <= age) or not (0 <= now - item["timestamp"] <= age):
        return False, "STALE_OR_INVALID_TIME"
    return True, "FRESH_FACE"

class Outbox:
    def __init__(self, filename: Path):
        self.db = sqlite3.connect(filename)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, payload TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0)")
        self.db.commit()

    def add(self, item: dict) -> bool:
        with self.db:
            result = self.db.execute("INSERT OR IGNORE INTO events(id,payload) VALUES (?,?)",
                                     (item["id"], json.dumps(item, ensure_ascii=False)))
        return result.rowcount == 1

    def pending(self):
        row = self.db.execute("SELECT id,payload FROM events WHERE done=0 ORDER BY rowid LIMIT 1").fetchone()
        return (row[0], json.loads(row[1])) if row else None

    def done(self, event_id):
        with self.db:
            self.db.execute("UPDATE events SET done=1 WHERE id=?", (event_id,))

    def is_done(self, event_id) -> bool:
        row = self.db.execute("SELECT done FROM events WHERE id=?", (event_id,)).fetchone()
        return bool(row and row[0] == 1)

    def recent(self):
        return [json.loads(r[0]) for r in self.db.execute("SELECT payload FROM events ORDER BY rowid DESC LIMIT 20")]

SAFE_FACE_TEST_COMMANDS = {"getdevinfo", "getuserlist", "getusername", "gettime"}


def _redact_face_payload(value):
    """Strip any large/biometric/image/credential fields before returning or logging diagnostics."""
    if isinstance(value, dict):
        out = {}
        for k, v in value.items():
            lk = str(k).lower()
            if lk in {"image", "photo", "avatar", "record", "password", "passwd", "secret", "api_key", "gateway_key", "face_proxy_key"} and isinstance(v, str) and len(v) > 64:
                out[k] = f"<redacted:{len(v)} chars>"
            else:
                out[k] = _redact_face_payload(v)
        return out
    if isinstance(value, list):
        return [_redact_face_payload(item) for item in value[:50]]
    if isinstance(value, str) and len(value) > 256:
        return f"<redacted:{len(value)} chars>"
    return value


class _AiohttpFaceRequest:
    def __init__(self, path: str):
        self.path = path


class _AiohttpFaceSocket:
    """Adapts aiohttp.web.WebSocketResponse to the websockets interface used by Bridge.ws & FaceDirectory."""

    def __init__(self, ws: web.WebSocketResponse, client_ip: str, path: str, on_ping=None, on_binary=None):
        self._ws = ws
        self.remote_address = (client_ip, 0)
        self.request = _AiohttpFaceRequest(path)
        self._on_ping = on_ping
        self._on_binary = on_binary
        self.last_rx = time.monotonic()

    @property
    def close_code(self):
        return self._ws.close_code

    async def send(self, text: str):
        await self._ws.send_str(text)

    async def ping(self, payload: bytes = b"sb-ka"):
        if not self._ws.closed:
            await self._ws.ping(payload)

    async def close(self, code: int = 1000, reason: str = ""):
        if not self._ws.closed:
            await self._ws.close(code=code, message=reason.encode("utf-8"))

    def __aiter__(self):
        return self

    async def __anext__(self) -> str:
        while True:
            msg = await self._ws.receive()
            if msg.type == WSMsgType.TEXT:
                self.last_rx = time.monotonic()
                return msg.data
            if msg.type == WSMsgType.PING:
                self.last_rx = time.monotonic()
                if not self._ws.closed:
                    await self._ws.pong(msg.data)
                if self._on_ping:
                    self._on_ping(len(msg.data or b""))
                continue
            if msg.type == WSMsgType.PONG:
                self.last_rx = time.monotonic()
                continue
            if msg.type == WSMsgType.BINARY:
                self.last_rx = time.monotonic()
                if self._on_binary:
                    self._on_binary(len(msg.data or b""))
                continue
            if msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED, WSMsgType.ERROR):
                raise StopAsyncIteration


class Bridge:
    def __init__(self, cfg: dict, outbox: Outbox, store):
        self.cfg, self.outbox, self.store = cfg, outbox, store
        self.cloud_lock = asyncio.Lock()
        self.last_cloud_ok = 0
        self.hub = None
        self.profiles = Profiles(self)
        self.users = UserRegistry(self)
        self.face_users = FaceUsers(self)
        self._face_wait_notice = None
        self.safe_mode = bool(cfg.get("render_test_safe_mode", False))
        self.face_events = deque(maxlen=100)
        self.face_sockets: dict[str, object] = {}
        self.face_stats: dict[str, dict] = {}
        self._test_cmd_waiters: dict[tuple[str, str], asyncio.Future] = {}
        self._gateway_face_rate: deque[float] = deque(maxlen=120)

    def record_face_event(self, kind: str, **fields):
        entry = {"ts": iso(time.time()), "kind": kind}
        for k, v in fields.items():
            entry[k] = _redact_face_payload(v)
        self.face_events.append(entry)
        parts = " ".join(f"{k}={v!r}" for k, v in entry.items() if k not in {"ts", "kind"})
        print(f"[FACE-DIAG] {entry['ts']} {kind} {parts}".rstrip(), flush=True)

    def face_diagnostics_snapshot(self) -> dict:
        return {
            "safe_mode": self.safe_mode,
            "online_serials": sorted(self.face_sockets.keys()),
            "devices": self.face_stats,
            "recent_events": list(self.face_events),
        }

    async def send_safe_face_command(self, sn: str, cmd: str, params: dict | None = None, timeout: float = 8.0) -> dict:
        if cmd not in SAFE_FACE_TEST_COMMANDS:
            raise web.HTTPForbidden(
                text=json.dumps({"error": "READ_ONLY_COMMANDS_ONLY", "allowed": sorted(SAFE_FACE_TEST_COMMANDS)}),
                content_type="application/json",
            )
        sock = self.face_sockets.get(sn)
        if sock is None:
            raise web.HTTPServiceUnavailable(
                text=json.dumps({"error": "FACE_DEVICE_OFFLINE", "sn": sn}),
                content_type="application/json",
            )
        payload = {"cmd": cmd, "sn": sn}
        if cmd == "getuserlist":
            payload["stn"] = True
        if isinstance(params, dict):
            for k, v in params.items():
                if k not in {"cmd", "sn"}:
                    payload[k] = v
        loop = asyncio.get_running_loop()
        key = (sn, cmd)
        fut = loop.create_future()
        self._test_cmd_waiters[key] = fut
        try:
            self.record_face_event("SERVER_CMD_TX", sn=sn, cmd=cmd)
            try:
                await sock.send(json.dumps(payload))
            except Exception as exc:
                if self.face_sockets.get(sn) is sock:
                    self.face_sockets.pop(sn, None)
                    if sn in self.face_stats:
                        self.face_stats[sn]["online"] = False
                self.record_face_event("SERVER_CMD_SEND_FAILED", sn=sn, cmd=cmd, err=type(exc).__name__)
                raise web.HTTPServiceUnavailable(
                    text=json.dumps({"error": "FACE_DEVICE_OFFLINE", "sn": sn}),
                    content_type="application/json",
                )
            reply = await asyncio.wait_for(fut, timeout=timeout)
            self.record_face_event("SERVER_CMD_RX", sn=sn, cmd=cmd, result=reply.get("result"))
            return {"ok": True, "sn": sn, "cmd": cmd, "reply": _redact_face_payload(reply)}
        except asyncio.TimeoutError:
            self.record_face_event("SERVER_CMD_TIMEOUT", sn=sn, cmd=cmd, timeout_s=timeout)
            raise web.HTTPGatewayTimeout(
                text=json.dumps({"error": "FACE_COMMAND_TIMEOUT", "sn": sn, "cmd": cmd}),
                content_type="application/json",
            )
        finally:
            if self._test_cmd_waiters.get(key) is fut:
                self._test_cmd_waiters.pop(key, None)

    def log_face_wait(self, event_id, reason):
        # The worker polls while offline; announce a wait only when its cause changes.
        notice = (event_id, reason)
        if notice != self._face_wait_notice:
            print(f"[FIREBASE] face={event_id} pending=True reason={reason}", flush=True)
            self._face_wait_notice = notice

    def allowed(self, sn: str, ip: str) -> bool:
        if sn not in self.cfg["allowed_device_serials"]:
            return False
        allowed_ips = self.cfg.get("allowed_device_ips", [])
        if "*" in allowed_ips or self.cfg.get("allow_any_device_ip") is True:
            return True
        return ip in allowed_ips

    async def aiohttp_ws(self, request: web.Request):
        forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        ip = forwarded or (request.remote or "")
        proto = request.headers.get("X-Forwarded-Proto", request.scheme)
        proxy_key = str(self.cfg.get("face_proxy_key", "") or "").strip()
        proxy_id = request.headers.get("X-Proxy-Id", "").strip()[:64]
        if len(proxy_key) >= 24:
            supplied = request.headers.get("X-Face-Proxy-Key", "")
            if not hmac.compare_digest(supplied, proxy_key):
                self.record_face_event("PROXY_AUTH_FAILED", ip=ip, proto=proto, proxy_id=proxy_id or "missing")
                return web.json_response({"error": "PROXY_UNAUTHORIZED"}, status=401)
        upgrade = request.headers.get("Upgrade", "")
        if upgrade.lower() != "websocket":
            self.record_face_event(
                "NON_WS_HTTP",
                ip=ip,
                proto=proto,
                method=request.method,
                path=request.path,
                upgrade=upgrade,
                ua=request.headers.get("User-Agent", "")[:80],
            )
            return web.json_response(
                {"error": "WEBSOCKET_UPGRADE_REQUIRED", "path": "/pub/chat"},
                status=426,
                headers={"Upgrade": "websocket"},
            )
        ws = web.WebSocketResponse(max_msg_size=8 * 1024 * 1024, heartbeat=None, autoping=False)
        await ws.prepare(request)
        self.record_face_event(
            "HANDSHAKE_101",
            ip=ip,
            proto=proto,
            host=request.host,
            path=request.path,
            proxy_id=proxy_id or "direct",
        )
        print(f"[FACE HTTP->WS] ip={ip} proto={proto} path={request.path}", flush=True)
        path = "/pub/chat" if request.path.rstrip("/") == "/pub/chat" else request.path
        ping_counter = {"count": 0, "sn": ""}

        def on_ping(size: int):
            ping_counter["count"] += 1
            sn = ping_counter["sn"] or "unregistered"
            if sn in self.face_stats:
                self.face_stats[sn]["pings_rx"] = self.face_stats[sn].get("pings_rx", 0) + 1
                self.face_stats[sn]["last_heartbeat_at"] = iso(time.time())
            self.record_face_event("HEARTBEAT_PING_PONG", sn=sn, ip=ip, bytes=size, count=ping_counter["count"])

        def on_binary(size: int):
            self.record_face_event("BINARY_FRAME_IGNORED", sn=ping_counter["sn"] or "unregistered", ip=ip, bytes=size)

        adapted = _AiohttpFaceSocket(ws, ip, path, on_ping=on_ping, on_binary=on_binary)
        adapted._ping_counter = ping_counter

        async def _server_keepalive():
            try:
                while not ws.closed:
                    await asyncio.sleep(20.0)
                    if ws.closed:
                        return
                    if time.monotonic() - adapted.last_rx > 45.0:
                        self.record_face_event("KEEPALIVE_TIMEOUT", sn=ping_counter["sn"] or "unregistered", ip=ip)
                        await adapted.close(1001, "Keepalive timeout")
                        return
                    await adapted.ping(b"sb-ka")
            except (asyncio.CancelledError, ConnectionResetError, RuntimeError):
                return
            except Exception:
                return

        ka_task = asyncio.create_task(_server_keepalive())
        try:
            await self.ws(adapted)
        finally:
            ka_task.cancel()
            await asyncio.gather(ka_task, return_exceptions=True)
        return ws

    async def ws(self, socket):
        started = time.monotonic()
        ip = str(socket.remote_address[0]) if socket.remote_address else ""
        print(f"[FACE CONNECT] ip={ip}", flush=True)
        self.record_face_event("CONNECT", ip=ip, path=getattr(getattr(socket, "request", None), "path", ""))
        detail = "connection closed"
        try:
            await self._ws_session(socket)
        except ConnectionClosed as exc:
            detail = str(exc)
            # A dropped reader connection must not become an unhandled handler error.
            # Keep the close details visible; this doesn't make the reader reconnect.
            print(f"[FACE DISCONNECT] ip={ip} code={socket.close_code} "
                  f"after={time.monotonic() - started:.1f}s detail={detail!r}", flush=True)
        else:
            print(f"[FACE DISCONNECT] ip={ip} code={socket.close_code} "
                  f"after={time.monotonic() - started:.1f}s detail='connection closed'", flush=True)
        finally:
            self.record_face_event(
                "DISCONNECT",
                ip=ip,
                code=socket.close_code,
                duration_s=round(time.monotonic() - started, 2),
                detail=detail[:120],
            )

    async def _ws_session(self, socket):
        if socket.request.path != "/pub/chat":
            await socket.close(1008, "Use /pub/chat"); return
        ip = str(socket.remote_address[0]) if socket.remote_address else ""
        registered_sn = ""
        directory = FaceDirectory(self, socket)
        try:
            async for raw in socket:
                if not isinstance(raw, str):
                    continue
                try:
                    message = json.loads(raw)
                except json.JSONDecodeError:
                    self.record_face_event("INVALID_JSON", sn=registered_sn or "unregistered", ip=ip, bytes=len(raw))
                    continue
                if not isinstance(message, dict):
                    continue
                cmd, sn = message.get("cmd"), str(message.get("sn", ""))
                ret_name = str(message.get("ret", "")).strip()
                msg_kind = f"cmd:{cmd}" if cmd else (f"ret:{ret_name}" if ret_name else "unknown")
                self.record_face_event("RX_FRAME", sn=sn or registered_sn or "unregistered", ip=ip, msg=msg_kind, bytes=len(raw))
                local_time = datetime.now(ZoneInfo(self.cfg["timezone"])).strftime("%Y-%m-%d %H:%M:%S")
                if ret_name and registered_sn:
                    waiter = self._test_cmd_waiters.get((registered_sn, ret_name))
                    if waiter and not waiter.done():
                        waiter.set_result(message)
                if cmd == "reg":
                    allowed = self.allowed(sn, ip)
                    print(f"[FACE REGISTER] sn={sn!r} ip={ip} allowed={allowed}", flush=True)
                    registered_sn = sn if allowed else ""
                    if allowed:
                        if hasattr(socket, "_ping_counter"):
                            socket._ping_counter["sn"] = sn
                        prev_sock = self.face_sockets.get(sn)
                        self.face_sockets[sn] = socket
                        if prev_sock is not None and prev_sock is not socket:
                            asyncio.create_task(prev_sock.close(1000, "Replaced by newer connection"))
                        st = self.face_stats.setdefault(sn, {"connections": 0, "pings_rx": 0})
                        st["connections"] += 1
                        st["online"] = True
                        st["ip"] = ip
                        st["connected_at"] = iso(time.time())
                        st["reconnect_count"] = max(0, st["connections"] - 1)
                    self.record_face_event("REGISTER", sn=sn, ip=ip, allowed=allowed)
                    await socket.send(json.dumps({"ret": "reg", "result": allowed, "cloudtime": local_time}))
                    if allowed:
                        await directory.start(sn)
                    else:
                        await directory.close()
                elif cmd in {"heartbeat", "ping"}:
                    if registered_sn and registered_sn in self.face_stats:
                        self.face_stats[registered_sn]["pings_rx"] = self.face_stats[registered_sn].get("pings_rx", 0) + 1
                        self.face_stats[registered_sn]["last_heartbeat_at"] = iso(time.time())
                    self.record_face_event("JSON_HEARTBEAT", sn=sn or registered_sn, ip=ip, cmd=cmd)
                    await socket.send(json.dumps({"ret": cmd, "result": True, "cloudtime": local_time}))
                elif cmd == "senduser" or ret_name in {"getuserlist", "getusername"}:
                    sn = sn or registered_sn
                    if not registered_sn or sn != registered_sn or not self.allowed(sn, ip):
                        await socket.close(1008, "Device not registered/allowed"); return
                    if cmd == "senduser":
                        try:
                            value = self.face_users.enqueue(sn, message)
                        except ValueError:
                            await socket.send(json.dumps({"ret": "senduser", "result": False, "reason": 1}))
                            continue
                        except (sqlite3.Error, OSError):
                            await socket.close(1011, "Persistence failed; retry later"); return
                        await socket.send(json.dumps({"ret": "senduser", "result": True, "cloudtime": local_time}))
                        print(f"[FACE USER] id={value['user_id']} queued=True", flush=True)
                        self.record_face_event("USER_SYNC", sn=sn, user_id=value["user_id"], has_avatar=bool(value.get("photo_b64")))
                    else:
                        await directory.handle(message)
                elif cmd == "sendlog":
                    sn = sn or registered_sn
                    if not registered_sn or sn != registered_sn or not self.allowed(sn, ip):
                        await socket.close(1008, "Device not registered/allowed"); return
                    records = message.get("record", [])
                    if isinstance(records, dict): records = [records]
                    if not isinstance(records, list) or len(records) > 1000:
                        await socket.close(1009, "Invalid record batch"); return
                    message["sn"] = sn
                    try:
                        for record in records:
                            if not isinstance(record, dict): continue
                            item = normalize(message, record, self.cfg, time.time())
                            added = self.outbox.add(item)  # durable BEFORE ACK
                            print(f"[FACE] id={item['user_id']} name={item['name']!r} date={item['date']} "
                                  f"mode={item['mode']} registered={item['registered']} new={added}", flush=True)
                            self.record_face_event(
                                "FACE_RECOGNITION",
                                sn=sn,
                                user_id=item["user_id"],
                                name=item["name"],
                                date=item["date"],
                                mode=item["mode"],
                                registered=item["registered"],
                                new=added,
                            )
                            if not added:
                                print(f"[FACE SKIP] face={item['id']} reason=DUPLICATE_EVENT", flush=True)
                    except (sqlite3.Error, OSError):
                        await socket.close(1011, "Persistence failed; retry later"); return
                    await socket.send(json.dumps({"ret": "sendlog", "result": True, "count": len(records),
                        "logindex": message.get("logindex", 0), "cloudtime": local_time, "mark": True}))
        finally:
            if registered_sn and self.face_sockets.get(registered_sn) is socket:
                self.face_sockets.pop(registered_sn, None)
                if registered_sn in self.face_stats:
                    self.face_stats[registered_sn]["online"] = False
                    self.face_stats[registered_sn]["last_disconnected_at"] = iso(time.time())
            await directory.close()

    def _local_cloudtime(self) -> str:
        return datetime.now(ZoneInfo(self.cfg["timezone"])).strftime("%Y-%m-%d %H:%M:%S")

    async def _commit_face_event(self, event_id: str, item: dict) -> dict:
        user = self.cfg["users"].get(item["user_id"], {})
        item = dict(item, registered=item["recognized"] and user.get("enabled") is True and bool(user.get("name", "").strip()))
        if item["registered"]:
            item["name"] = user["name"]
        # Failed/unregistered records stay only in the local diagnostic audit.
        if (not item["registered"] or item["mode"] not in {str(x) for x in self.cfg["allowed_face_modes"]}
                or item["event_timestamp"] is None):
            reason = ("UNREGISTERED_OR_FAILED" if not item["registered"] else
                      "FACE_MODE_NOT_CONFIGURED_OR_NOT_FACE" if item["mode"] not in {str(x) for x in self.cfg["allowed_face_modes"]}
                      else "STALE_OR_INVALID_TIME")
            self.outbox.done(event_id)
            print(f"[FACE SKIP] face={event_id} reason={reason} storage=local", flush=True)
            return {"committed": True, "accepted": False, "duplicate": False, "session_created": False, "reason": reason}
        self.log_face_wait(event_id, "CLOUD_SYNC_PENDING")
        updates = {}
        active = False
        log = {}
        async with self.cloud_lock:
            if self.outbox.is_done(event_id):
                return {"committed": True, "accepted": True, "duplicate": True, "session_created": False, "reason": "ALREADY_COMMITTED"}
            if await asyncio.to_thread(self.store.get, "face_logs/" + event_id):
                # A previous atomic commit may have succeeded before its reply was lost.
                # Never turn that old event into a new session after logout/restart.
                self.outbox.done(event_id)
                print(f"[FIREBASE] face={event_id} ALREADY_COMMITTED session_created=False", flush=True)
                return {"committed": True, "accepted": True, "duplicate": True, "session_created": False, "reason": "ALREADY_COMMITTED"}
            current = await asyncio.to_thread(self.store.get, "session") or {}
            ok, reason = eligible(item, self.cfg, time.time())
            active = current.get("authorized") is True and current.get("expires_at", 0) > time.time()
            log = dict(item, authorization_reason=reason, session_created=False)
            if ok and not active:
                sid = event_id[:32]
                session = {"authorized": True, "session_id": sid, "user_id": item["user_id"],
                    "name": item["name"], "date": item["date"], "started_at": time.time(),
                    "expires_at": time.time() + self.cfg["session_seconds"]}
                profile = await self.profiles.get(item["user_id"])
                if profile["enabled"]:
                    # Snapshot the saved settings once; editing a profile must not
                    # change an already running user's bathroom scene.
                    if self.safe_mode:
                        safe_profile = json.loads(json.dumps(profile))
                        for pump_key in ("pump", "bathtub", "shower"):
                            if pump_key in safe_profile:
                                safe_profile[pump_key] = False if isinstance(safe_profile[pump_key], bool) else {"enabled": False, "state": "off"}
                        if isinstance(safe_profile.get("devices"), dict):
                            for pump_key in ("pump", "bathtub", "shower"):
                                if pump_key in safe_profile["devices"]:
                                    safe_profile["devices"][pump_key] = "off"
                        session["personalization"] = safe_profile
                        self.record_face_event("SAFE_MODE_PUMP_SUPPRESSED", user_id=item["user_id"], session_id=sid)
                    else:
                        session["personalization"] = profile
                # Profile lookup can take time. Recheck freshness before issuing
                # a session from a delayed recognition.
                ok, reason = eligible(item, self.cfg, time.time())
                if not ok:
                    log["authorization_reason"] = reason
                    updates["face_logs/" + event_id] = log
                    await asyncio.to_thread(self.store.update, updates)
                    self.last_cloud_ok = time.time()
                    self.outbox.done(event_id)
                    print(f"[FIREBASE] face={event_id} {reason} session_created=False", flush=True)
                    return {"committed": True, "accepted": True, "duplicate": False, "session_created": False, "reason": reason}
                updates["session"] = session
                log.update(session_created=True, session_id=sid)
            elif active:
                log["authorization_reason"] = "SESSION_ALREADY_ACTIVE"
                log["session_id"] = current.get("session_id", "")
            updates["face_logs/" + event_id] = log
            # Retrying uses the same log key; an active session is never replaced.
            await asyncio.to_thread(self.store.update, updates)
            self.last_cloud_ok = time.time()
            if self.hub and ("session" in updates or active):
                # A current session read from Firestore is also a fresh verification.
                # Keep that user's identity after server restart/repeated Face scans;
                # never create another session or reapply an existing scene here.
                self.hub.accept_session(updates.get("session", current))
            self.outbox.done(event_id)
            print(f"[FIREBASE] face={event_id} {log['authorization_reason']} session_created={log['session_created']}", flush=True)
            if "session" in updates and "personalization" not in updates["session"]:
                print(f"[PROFILE] session={updates['session']['session_id']} user={item['user_id']} skipped: PROFILE_DISABLED", flush=True)
            elif log["authorization_reason"] == "SESSION_ALREADY_ACTIVE":
                print(f"[PROFILE] session={log['session_id']} skipped: SESSION_ALREADY_ACTIVE", flush=True)
        if self.hub and ("session" in updates or active):
            # Notify apps on the committed Face event, independently of the periodic
            # gateway broadcast. A failed cloud write never reaches this point.
            await self.hub.broadcast({"type": "snapshot", "data": self.hub.snapshot(), "logs": self.hub.logs})
        return {
            "committed": True,
            "accepted": True,
            "duplicate": False,
            "session_created": bool(log.get("session_created")),
            "reason": str(log.get("authorization_reason") or "OK"),
        }

    async def ingest_gateway_face_log(self, payload: dict) -> dict:
        """Durable ingestion for lightweight AI08 face_log forwarded via /ws/gateway.

        Never issues ok=True until Cloud Firestore commit succeeds (or Firestore confirms
        the exact event was already committed previously). Images/biometrics are never accepted.
        """
        local_time = self._local_cloudtime()
        seq_raw = payload.get("seq", 0)
        seq = seq_raw if type(seq_raw) is int and 0 <= seq_raw <= 0xFFFFFFFF else 0
        logindex_raw = payload.get("logindex", 0)
        logindex = logindex_raw if type(logindex_raw) is int and -1 <= logindex_raw <= 0x7FFFFFFF else 0

        def _reply(ok: bool, reason: str, count: int = 0, duplicate: bool = False, session_created: bool = False) -> dict:
            out = {
                "type": "face_log_ack",
                "seq": seq,
                "ok": ok,
                "count": count,
                "logindex": logindex,
                "cloudtime": self._local_cloudtime(),
                "reason": reason,
            }
            if duplicate:
                out["duplicate"] = True
            if session_created:
                out["session_created"] = True
            return out

        now_m = time.monotonic()
        while self._gateway_face_rate and now_m - self._gateway_face_rate[0] >= 60.0:
            self._gateway_face_rate.popleft()
        if len(self._gateway_face_rate) >= 60:
            self.record_face_event("GATEWAY_FACE_RATE_LIMITED", seq=seq)
            return _reply(False, "RATE_LIMITED")
        self._gateway_face_rate.append(now_m)

        sn = payload.get("sn")
        if not isinstance(sn, str) or not sn.strip() or len(sn) > 128:
            self.record_face_event("GATEWAY_FACE_REJECTED", seq=seq, reason="INVALID_SERIAL")
            return _reply(False, "INVALID_SERIAL")
        sn = sn.strip()
        if sn not in self.cfg["allowed_device_serials"]:
            self.record_face_event("GATEWAY_FACE_REJECTED", sn=sn, seq=seq, reason="DEVICE_NOT_ALLOWED")
            return _reply(False, "DEVICE_NOT_ALLOWED")

        raw_records = payload.get("record")
        if raw_records is None:
            raw_records = [{
                "enrollid": payload.get("enrollid", payload.get("id")),
                "name": payload.get("name", ""),
                "time": payload.get("time", ""),
                "mode": payload.get("mode"),
                "event": payload.get("event"),
            }]
        elif isinstance(raw_records, dict):
            raw_records = [raw_records]
        if not isinstance(raw_records, list) or not (1 <= len(raw_records) <= 16):
            self.record_face_event("GATEWAY_FACE_REJECTED", sn=sn, seq=seq, reason="INVALID_RECORD_BATCH")
            return _reply(False, "INVALID_RECORD_BATCH")

        clean_records = []
        for rec in raw_records:
            if not isinstance(rec, dict):
                return _reply(False, "INVALID_RECORD")
            uid_raw = rec.get("enrollid", rec.get("id"))
            when_raw = rec.get("time")
            if type(uid_raw) not in (int, str) or not str(uid_raw).strip():
                return _reply(False, "MISSING_ENROLLID")
            if not isinstance(when_raw, str) or not when_raw.strip() or len(when_raw) > 64:
                return _reply(False, "MISSING_TIME")
            name_raw = rec.get("name", "")
            if name_raw is None:
                name_raw = ""
            if not isinstance(name_raw, str) or len(name_raw) > 128:
                return _reply(False, "INVALID_NAME")
            mode_raw = rec.get("mode")
            event_raw = rec.get("event")
            if mode_raw is not None and type(mode_raw) not in (int, str):
                return _reply(False, "INVALID_MODE")
            if event_raw is not None and type(event_raw) not in (int, str):
                return _reply(False, "INVALID_EVENT")
            clean_records.append({
                "enrollid": str(uid_raw).strip()[:64],
                "name": name_raw[:128],
                "time": when_raw.strip()[:64],
                "mode": mode_raw,
                "event": event_raw,
            })

        st = self.face_stats.setdefault(sn, {"connections": 0, "pings_rx": 0})
        st["transport"] = "gateway_uart"
        st["online"] = True
        st["last_gateway_face_at"] = iso(time.time())
        st["gateway_logs_rx"] = st.get("gateway_logs_rx", 0) + len(clean_records)

        any_dup = False
        any_session = False
        last_reason = "OK"
        for rec in clean_records:
            item = normalize({"sn": sn}, rec, self.cfg, time.time())
            try:
                added = self.outbox.add(item)
            except (sqlite3.Error, OSError):
                self.record_face_event("GATEWAY_FACE_OUTBOX_ERROR", sn=sn, seq=seq)
                return _reply(False, "OUTBOX_UNAVAILABLE")

            print(
                f"[FACE] id={item['user_id']} name={item['name']!r} date={item['date']} "
                f"mode={item['mode']} registered={item['registered']} new={added} via=gateway_uart",
                flush=True,
            )
            self.record_face_event(
                "FACE_RECOGNITION",
                sn=sn,
                user_id=item["user_id"],
                name=item["name"],
                date=item["date"],
                mode=item["mode"],
                registered=item["registered"],
                new=added,
                transport="gateway_uart",
            )
            if not added and self.outbox.is_done(item["id"]):
                print(f"[FACE SKIP] face={item['id']} reason=DUPLICATE_EVENT via=gateway_uart", flush=True)
                any_dup = True
                last_reason = "DUPLICATE_EVENT"
                continue

            if item["recognized"] and item["user_id"] not in self.cfg["users"] and hasattr(self.store, "list_users"):
                try:
                    await self.users.refresh()
                except Exception:
                    pass

            try:
                outcome = await self._commit_face_event(item["id"], item)
            except Exception as exc:
                print(f"[FIREBASE] gateway face_log commit failed: {type(exc).__name__}", flush=True)
                self.record_face_event("GATEWAY_FACE_COMMIT_FAILED", sn=sn, seq=seq, err=type(exc).__name__)
                return _reply(False, "FIRESTORE_UNAVAILABLE")

            any_dup = any_dup or bool(outcome.get("duplicate"))
            any_session = any_session or bool(outcome.get("session_created"))
            last_reason = str(outcome.get("reason") or "OK")

        return _reply(True, last_reason, count=len(clean_records), duplicate=any_dup, session_created=any_session)

    async def sync_once(self):
        user_worked = await self.face_users.sync_once()
        pending = self.outbox.pending()
        if not pending: return user_worked
        event_id, item = pending
        if item["recognized"] and self.face_users.pending_for(item["user_id"]):
            self.log_face_wait(event_id, "USER_SYNC_PENDING")
            return user_worked
        await self._commit_face_event(event_id, item)
        return True

    async def worker(self):
        while True:
            try:
                worked = await self.sync_once()
            except Exception as exc:
                # Keep the durable event pending and never issue a local authorization bypass.
                print(f"[FIREBASE] retry pending event: {type(exc).__name__}", flush=True)
                worked = False
            await asyncio.sleep(0.1 if worked else 2)

def validate_config(cfg: dict):
    if not KEY.fullmatch(cfg.get("room_id", "")): raise ValueError("Invalid room_id")
    project = cfg.get("project_id", "")
    if not re.fullmatch(r"[a-z][a-z0-9-]{4,62}[a-z0-9]", project) or project == "your-project-id":
        raise ValueError("Fill project_id with the actual Firebase Project ID (not a database URL)")
    if not re.fullmatch(r"[A-Za-z0-9_()-]{1,64}", cfg.get("firestore_database_id", "(default)")):
        raise ValueError("Invalid Firestore database ID")
    if len(cfg.get("api_key", "")) < 24 or cfg["api_key"].startswith("REPLACE"):
        raise ValueError("Generate api_key with: py -c \"import secrets; print(secrets.token_urlsafe(32))\"")
    proxy_key = str(cfg.get("face_proxy_key", "") or "").strip()
    if proxy_key and (len(proxy_key) < 24 or proxy_key.startswith("REPLACE")):
        raise ValueError("face_proxy_key must be at least 24 chars (and not a REPLACE placeholder) when set")
    if not 60 <= cfg.get("session_seconds", 0) <= 7200: raise ValueError("session_seconds must be 60..7200")
    if not 5 <= cfg.get("face_max_age_seconds", 0) <= 60: raise ValueError("face_max_age_seconds must be 5..60")
    ZoneInfo(cfg["timezone"])
    for ip in cfg["allowed_device_ips"]:
        if ip != "*":
            ipaddress.ip_address(ip)

def create_app(bridge: Bridge):
    hub = LanHub(bridge)
    bridge.hub = hub
    online_music = OnlineMusic(bridge, hub)
    from music_library import MusicLibrary
    bridge.music_libraries = MusicLibrary(hub.db, bridge.store)
    rate_limit_rpm = int(bridge.cfg.get("rate_limit_rpm", 0) or 0)
    rate_buckets: dict[tuple[str, str], deque] = {}

    def _rate_limited(client_ip: str, bucket: str, limit: int) -> bool:
        if limit <= 0:
            return False
        now_m = time.monotonic()
        q = rate_buckets.setdefault((client_ip, bucket), deque())
        while q and now_m - q[0] >= 60.0:
            q.popleft()
        if len(q) >= limit:
            return True
        q.append(now_m)
        return False

    @web.middleware
    async def auth(request, handler):
        if rate_limit_rpm > 0:
            client_ip = request.headers.get("X-Forwarded-For", "").split(",")[0].strip() or (request.remote or "")
            if request.path.startswith("/api/"):
                if _rate_limited(client_ip, "api", rate_limit_rpm):
                    return web.json_response({"error": "rate_limited"}, status=429)
            elif request.path.rstrip("/") == "/pub/chat":
                if _rate_limited(client_ip, "pub_chat", max(30, rate_limit_rpm // 4)):
                    return web.json_response({"error": "rate_limited"}, status=429)
        if request.path.startswith("/api/"):
            token = request.headers.get("X-API-Key", "")
            if not hmac.compare_digest(token, bridge.cfg["api_key"]):
                return web.json_response({"error": "unauthorized"}, status=401)
        try:
            response = await handler(request)
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            response = web.json_response({"error": "invalid_request"}, status=400)
        response.headers["Cache-Control"] = "no-store"
        return response
    app = web.Application(middlewares=[auth], client_max_size=32768)
    async def health(request):
        return web.json_response({"ok": True, "room_id": bridge.cfg["room_id"],
            "firebase_last_success": bridge.last_cloud_ok, "pending": bool(bridge.outbox.pending()),
            "face_modes_configured": bool(bridge.cfg["allowed_face_modes"]),
            "lan_available": len(bridge.cfg.get("gateway_key", "")) >= 32,
            "gateway_online": hub.online(), "protocol_version": 2,
            "personalization_available": True, "user_management_available": True, "manual_control_available": True,
            "bathtub_4level_available": True, "shower_available": True, "air_buzzer_available": True,
            "online_music_available": True, "online_music_api_version": 2, "catalog_available": True, "face_user_sync_available": True})
    async def diagnostics(request): return web.json_response(bridge.outbox.recent())
    async def state(request):
        if request.query.get("transport") == "lan":
            return web.json_response(hub.snapshot())
        if hasattr(bridge.store, "ui_state"):
            data = await asyncio.to_thread(bridge.store.ui_state)
            session, telemetry = data["session"], data["telemetry"]
        else:
            async with bridge.cloud_lock:
                session = await asyncio.to_thread(bridge.store.get, "session") or {}
                telemetry = await asyncio.to_thread(bridge.store.get, "telemetry") or {}
        if isinstance(telemetry, dict):
            telemetry = dict(telemetry)
            if "temperature" in telemetry and "temperature_c" not in telemetry:
                telemetry["temperature_c"] = telemetry["temperature"]
            if "humidity" in telemetry and "humidity_pct" not in telemetry:
                telemetry["humidity_pct"] = telemetry["humidity"]
        snap = hub.snapshot()
        return web.json_response({"session": session, "telemetry": telemetry, "server_time": time.time(),
                                  "bathtub": snap["bathtub"], "shower": snap["shower"],
                                  "air_quality": snap["air_quality"], "smart_cct": snap["smart_cct"],
                                  "fan": snap["fan"], "pump_history": snap["pump_history"],
                                  "light_history": snap["light_history"],
                                  "users_revision": bridge.users.revision,
                                  "face_sync": bridge.face_users.status(),
                                  "online_music": hub.s3_music.shared_snapshot(), "lan": snap["lan"], "control": snap["control"], "personalization": hub.scenes.snapshot()})
    async def profiles(request):
        try:
            values = await bridge.profiles.list()
            return web.json_response({"profiles": values, "pump_fill_ready": hub.scenes.capable()})
        except web.HTTPException:
            raise
        except Exception as exc:
            print(f"[PROFILE] read failed: {type(exc).__name__}", flush=True)
            return web.json_response({"error": "PROFILE_STORE_UNAVAILABLE"}, status=503)
    async def save_profile(request):
        uid = request.match_info["user_id"]
        if not KEY.fullmatch(uid):
            raise ValueError("Invalid user ID")
        body = await request.json()
        try:
            value = await bridge.profiles.save(uid, body)
            return web.json_response({"profile": value})
        except (ValueError, web.HTTPException):
            raise
        except Exception as exc:
            print(f"[PROFILE] save failed: {type(exc).__name__}", flush=True)
            return web.json_response({"error": "PROFILE_STORE_UNAVAILABLE"}, status=503)
    async def users(request):
        stale = False
        try:
            await bridge.users.refresh()
        except Exception as exc:
            stale = True
            print(f"[USERS] list refresh pending: {type(exc).__name__}", flush=True)
        return web.json_response({"users": bridge.users.list(), "cached": stale, "limit": bridge.users.LIMIT,
                                  "revision": bridge.users.revision, "face_sync": bridge.face_users.status()})
    async def edit_user(request):
        uid = request.match_info["user_id"]
        if not KEY.fullmatch(uid):
            raise ValueError("Invalid user ID")
        try:
            value = await bridge.users.edit(uid, await request.json())
            return web.json_response({"user": value})
        except (ValueError, web.HTTPException):
            raise
        except Exception as exc:
            print(f"[USERS] edit failed: {type(exc).__name__}", flush=True)
            return web.json_response({"error": "USER_STORE_UNAVAILABLE"}, status=503)
    async def delete_user(request):
        if bridge.safe_mode:
            return web.json_response({"error": "BLOCKED_IN_TEST_SAFE_MODE"}, status=403)
        uid = request.match_info["user_id"]
        if not KEY.fullmatch(uid):
            raise ValueError("Invalid user ID")
        try:
            result = await bridge.users.delete(uid)
            return web.json_response(result)
        except (ValueError, web.HTTPException):
            raise
        except Exception as exc:
            print(f"[USERS] delete failed: {type(exc).__name__}", flush=True)
            return web.json_response({"error": "USER_STORE_UNAVAILABLE"}, status=503)
    async def user_avatar(request):
        uid = request.match_info["user_id"]
        if not KEY.fullmatch(uid):
            raise ValueError("Invalid user ID")
        uri = bridge.users.avatar_data_uri(uid)
        if not uri:
            return web.json_response({"user_id": uid, "has_avatar": False, "data_uri": ""})
        return web.json_response({"user_id": uid, "has_avatar": True, "data_uri": uri})
    async def create_user(request):
        body = await request.json()
        try:
            value, created = await bridge.users.create(body)
            return web.json_response({"user": value, "created": created}, status=201 if created else 200)
        except (ValueError, web.HTTPException):
            raise
        except Exception as exc:
            print(f"[USERS] create failed: {type(exc).__name__}", flush=True)
            return web.json_response({"error": "USER_STORE_UNAVAILABLE"}, status=503)
    async def catalog(request):
        return web.json_response(hub.catalog.get())
    async def save_catalog(request):
        return web.json_response(hub.catalog.save(await request.json()))
    async def logs(request):
        if request.query.get("transport") == "lan":
            return web.json_response(hub.logs)
        data = await asyncio.to_thread(bridge.store.logs)
        return web.json_response(sorted(data.values(), key=lambda x: x.get("timestamp", 0), reverse=True))
    async def command(request):
        body = await request.json()
        if not isinstance(body, dict): raise ValueError("Expected JSON object")
        if body.get("device") == "mist":
            return web.json_response({"error": "MIST_REMOVED", "message": "Chức năng phun sương đã được loại bỏ khỏi hệ thống."}, status=409)
        if body.get("device") not in DEVICES or (body.get("device") != "music" and body.get("state") not in {"on", "off"}):
            raise ValueError("Invalid peripheral/state")
        if bridge.safe_mode and body.get("device") in {"pump", "shower"} and body.get("state") == "on":
            return web.json_response({"error": "BLOCKED_IN_TEST_SAFE_MODE"}, status=403)
        music_options(body)
        lighting_options(body)
        if (body.get("device") == "rgb" or "lighting" in body) and body.get("transport") != "lan":
            return web.json_response({"error":"RGB_REQUIRES_LAN"}, status=409)
        if body.get("authority") == "manual" and body.get("transport") != "lan":
            return web.json_response({"error": "MANUAL_REQUIRES_LAN"}, status=409)
        if body.get("device") == "music" and body.get("transport") != "lan":
            return web.json_response({"error": "MUSIC_REQUIRES_LAN"}, status=409)
        if body.get("transport") == "lan":
            return web.json_response(await hub.submit(body),status=202)
        async with bridge.cloud_lock:
            session = await asyncio.to_thread(bridge.store.get, "session") or {}
            if not session.get("authorized") or session.get("expires_at", 0) <= time.time():
                return web.json_response({"error": "FACE_REQUIRED"}, status=403)
            old = await asyncio.to_thread(bridge.store.get, "command") or {}
            if old.get("expires_at", 0) > time.time():
                previous = await asyncio.to_thread(bridge.store.get, "results/" + old.get("id", "missing"))
                if not previous: return web.json_response({"error": "COMMAND_PENDING"}, status=409)
            cid = "w_" + secrets.token_hex(12)
            data = {"id": cid, "device": body["device"], "state": body["state"],
                "session_id": session["session_id"], "created_at": time.time(), "expires_at": time.time() + 30}
            await asyncio.to_thread(bridge.store.update, {"command": data})
        return web.json_response({"command_id": cid, "status": "queued"}, status=202)
    async def result(request):
        cid = request.match_info["id"]
        if not KEY.fullmatch(cid): raise ValueError("Invalid id")
        local = hub.get_result(cid)
        if local is not None: return web.json_response(local)
        data = await asyncio.to_thread(bridge.store.get, "results/" + cid)
        return web.json_response(data or {"id": cid, "status": "pending_or_unknown"})
    async def close_session(request):
        async with bridge.cloud_lock:
            session = await asyncio.to_thread(bridge.store.get, "session") or {}
            session.update(authorized=False, expires_at=time.time(), ended_at=time.time())
            await asyncio.to_thread(bridge.store.update, {"session": session})
            hub.accept_session(session)
        # Keep Firestore authoritative: a failed logout write must not strand
        # a valid cloud session behind an uncommitted local revocation.
        await hub.revoke()
        return web.json_response({"ok": True})
    async def bathtub_fill(request):
        if bridge.safe_mode:
            return web.json_response({"error": "BLOCKED_IN_TEST_SAFE_MODE"}, status=403)
        body = await request.json()
        return web.json_response(await hub.bathtub_fill(
            body.get("target_percent"),
            authority=body.get("authority", "manual"),
            session_id=body.get("session_id"),
            request_id=body.get("request_id"),
        ), status=202)
    async def bathtub_stop(request):
        body = await request.json() if request.can_read_body else {}
        return web.json_response(await hub.bathtub_stop(
            authority=body.get("authority", "manual"),
            session_id=body.get("session_id"),
            request_id=body.get("request_id"),
        ), status=202)
    async def bathtub_confirm_empty(request):
        body = await request.json() if request.can_read_body else {}
        return web.json_response(await hub.bathtub_confirm_empty(
            authority=body.get("authority", "manual"),
            session_id=body.get("session_id"),
            request_id=body.get("request_id"),
        ), status=202)
    async def bathtub_pause(request):
        body = await request.json() if request.can_read_body else {}
        return web.json_response(await hub.bathtub_pause(
            authority=body.get("authority", "manual"),
            session_id=body.get("session_id"),
            request_id=body.get("request_id"),
        ), status=202)
    async def bathtub_resume(request):
        if bridge.safe_mode:
            return web.json_response({"error": "BLOCKED_IN_TEST_SAFE_MODE"}, status=403)
        body = await request.json() if request.can_read_body else {}
        return web.json_response(await hub.bathtub_resume(
            authority=body.get("authority", "manual"),
            session_id=body.get("session_id"),
            request_id=body.get("request_id"),
        ), status=202)
    async def shower_control(request):
        body = await request.json()
        if bridge.safe_mode and str(body.get("state", "")).lower() == "on":
            return web.json_response({"error": "BLOCKED_IN_TEST_SAFE_MODE"}, status=403)
        return web.json_response(await hub.shower_control(
            body.get("state"),
            level=body.get("level"),
            authority=body.get("authority", "manual"),
            session_id=body.get("session_id"),
            request_id=body.get("request_id"),
        ), status=202)
    async def shower_config(request):
        body = await request.json()
        max_ms = body.get("max_run_ms") if "max_run_ms" in body else body.get("maxRunTime")
        return web.json_response(await hub.configure_shower(max_ms))
    async def fan_mode(request):
        body = await request.json()
        return web.json_response(await hub.set_fan_mode(body.get("mode")))
    async def stop_all_pumps(request):
        body = await request.json() if request.can_read_body else {}
        return web.json_response(await hub.stop_all_pumps(
            authority=body.get("authority", "manual"),
            session_id=body.get("session_id"),
        ), status=202)
    async def pump_history(request):
        return web.json_response({"history": hub.recent_pump_logs(30)})
    async def light_history(request):
        return web.json_response({"history": hub.recent_cct_logs(30)})
    async def air_history(request):
        snap_air = hub.snapshot()["air_quality"]
        return web.json_response({
            "history": hub.recent_air_alerts(30),
            "series": list(hub.air_series) if snap_air["online"] else [],
            "schema_version": snap_air["schemaVersion"],
            "unit": snap_air["measurementUnit"],
            "sensor_state": snap_air["sensorState"],
            "calibrated": snap_air["calibrated"],
            "r0_ohm": snap_air["r0Ohm"],
            "config_source": snap_air["configSource"],
            "baseline": hub.air_baseline,
            "warning_threshold": hub.air_warning_threshold,
            "danger_threshold": hub.air_danger_threshold,
            "hysteresis": hub.air_hysteresis,
            "scale_factor": 1.0,
            "trigger_adc": hub.air_trigger_adc,
            "recovery_adc": hub.air_recovery_adc,
        })
    async def air_config(request):
        body = await request.json()
        return web.json_response(await hub.configure_air_thresholds(
            warning_threshold=body.get("warning_threshold", body.get("warningThreshold")),
            danger_threshold=body.get("danger_threshold", body.get("dangerThreshold")),
            hysteresis=body.get("hysteresis"),
            baseline=body.get("baseline"),
            trigger_adc=body.get("trigger_adc"),
            recovery_adc=body.get("recovery_adc"),
        ))
    async def air_calibrate(request):
        body = await request.json() if request.can_read_body else {}
        return web.json_response(await hub.calibrate_air_baseline(
            auto_thresholds=body.get("auto_thresholds", True),
        ))
    async def air_reset(request):
        return web.json_response(await hub.reset_air_config())
    async def air_mute(request):
        body = await request.json() if request.can_read_body else {}
        return web.json_response(await hub.mute_air_alarm(body.get("mute", True)))
    async def light_state(request):
        return web.json_response({"light": hub.cct_view()})
    async def light_control(request):
        body = await request.json()
        return web.json_response(await hub.cct_control(
            enabled=body.get("enabled"),
            state=body.get("state"),
            mode=body.get("mode") if "mode" in body else body.get("cct_mode"),
            manual_color=body.get("manual_color", body.get("cct_color", body.get("color"))),
            white_start=body.get("white_start"),
            warm_start=body.get("warm_start"),
            authority=body.get("authority", "manual"),
            session_id=body.get("session_id"),
            request_id=body.get("request_id"),
        ), status=202)
    async def light_schedule(request):
        body = await request.json()
        if "white_start" not in body and "warm_start" not in body:
            raise web.HTTPBadRequest(text=json.dumps({"error": "INVALID_CCT_SCHEDULE"}), content_type="application/json")
        return web.json_response(await hub.cct_control(
            white_start=body.get("white_start"),
            warm_start=body.get("warm_start"),
            authority=body.get("authority", "manual"),
            session_id=body.get("session_id"),
            request_id=body.get("request_id"),
        ), status=202)
    async def index(request):
        return web.FileResponse(Path(__file__).resolve().parents[1] / "web" / "index.html")
    async def healthz(request):
        return web.json_response({
            "ok": True,
            "mode": "render" if os.environ.get("PORT", "").strip() else "lan",
            "room_id": bridge.cfg["room_id"],
            "face_endpoint": "/pub/chat",
            "safe_mode": bridge.safe_mode,
            "face_devices_online": sorted(bridge.face_sockets.keys()),
            "gateway_online": hub.online(),
            "firebase_last_success": bridge.last_cloud_ok,
        })
    async def face_diagnostics(request):
        return web.json_response(bridge.face_diagnostics_snapshot())
    async def face_test_command(request):
        body = await request.json()
        if not isinstance(body, dict):
            raise ValueError("Expected JSON object")
        sn = str(body.get("sn", "")).strip()
        if not sn:
            online = sorted(bridge.face_sockets.keys())
            sn = online[0] if online else ""
        cmd = str(body.get("cmd", "")).strip()
        params = body.get("params") if isinstance(body.get("params"), dict) else None
        timeout = float(body.get("timeout", 8.0))
        timeout = max(1.0, min(15.0, timeout))
        return web.json_response(await bridge.send_safe_face_command(sn, cmd, params=params, timeout=timeout))
    app.router.add_get("/health", healthz)
    app.router.add_get("/healthz", healthz)
    app.router.add_get("/pub/chat", bridge.aiohttp_ws)
    app.router.add_get("/pub/chat/", bridge.aiohttp_ws)
    app.router.add_get("/ws/app", hub.app_ws)
    app.router.add_get("/ws/gateway", hub.gateway_ws)
    app.router.add_get("/api/face/diagnostics", face_diagnostics)
    app.router.add_post("/api/face/test-command", face_test_command)
    app.on_startup.append(bridge.users.start)
    if len(bridge.cfg.get("gateway_key", "")) >= 32:
        app.on_startup.append(hub.start)
    app.on_shutdown.append(hub.stop)
    app.on_startup.append(online_music.start)
    app.on_cleanup.append(online_music.close)
    app.router.add_get("/", index)
    app.router.add_get("/api/health", health)
    app.router.add_get("/api/diagnostics", diagnostics)
    app.router.add_get("/api/state", state)
    app.router.add_get("/api/logs", logs)
    app.router.add_post("/api/bathtub/fill", bathtub_fill)
    app.router.add_post("/api/bathtub/stop", bathtub_stop)
    app.router.add_post("/api/bathtub/pause", bathtub_pause)
    app.router.add_post("/api/bathtub/resume", bathtub_resume)
    app.router.add_post("/api/bathtub/confirm-empty", bathtub_confirm_empty)
    app.router.add_post("/api/shower/control", shower_control)
    app.router.add_post("/api/shower/config", shower_config)
    app.router.add_post("/api/fan/mode", fan_mode)
    app.router.add_post("/api/pumps/stop-all", stop_all_pumps)
    app.router.add_get("/api/pump/history", pump_history)
    app.router.add_get("/api/air-quality/history", air_history)
    app.router.add_post("/api/air-quality/config", air_config)
    app.router.add_post("/api/air-quality/calibrate", air_calibrate)
    app.router.add_post("/api/air-quality/reset", air_reset)
    app.router.add_post("/api/air-quality/mute", air_mute)
    app.router.add_get("/api/light/state", light_state)
    app.router.add_get("/api/light/history", light_history)
    app.router.add_post("/api/light/control", light_control)
    app.router.add_post("/api/light/schedule", light_schedule)
    app.router.add_get("/api/profiles", profiles)
    app.router.add_get("/api/music/catalog", catalog)
    app.router.add_post("/api/music/catalog", save_catalog)
    app.router.add_get("/api/users", users)
    app.router.add_post("/api/users", create_user)
    app.router.add_post("/api/users/{user_id}", edit_user)
    app.router.add_delete("/api/users/{user_id}", delete_user)
    app.router.add_post("/api/users/{user_id}/delete", delete_user)
    app.router.add_get("/api/users/{user_id}/avatar", user_avatar)
    app.router.add_post("/api/profiles/{user_id}", save_profile)
    app.router.add_post("/api/command", command)
    app.router.add_get("/api/results/{id}", result)
    app.router.add_post("/api/session/end", close_session)
    app.router.add_get("/music/health", online_music.health)
    app.router.add_post("/music/resolve", online_music.resolve)
    app.router.add_get("/music/stream/{track}.sbop", online_music.stream)
    app.router.add_get("/music/cover/{track}.rgb", online_music.cover)
    app.router.add_get("/api/online-music/artwork/{track}", online_music.mobile_cover)
    app.router.add_get("/api/online-music/search", online_music.search)
    app.router.add_get("/api/online-music/library", online_music.library)
    app.router.add_post("/api/online-music/library", online_music.library)
    app.router.add_get("/api/online-music/state", online_music.state)
    app.router.add_post("/api/online-music/command", online_music.command)
    return app

def load_config(config_path: Path) -> dict:
    env_cfg = os.environ.get("SB_CONFIG_JSON", "").strip()
    if config_path.is_file():
        cfg = json.loads(config_path.read_text(encoding="utf-8-sig"))
    elif env_cfg:
        cfg = json.loads(env_cfg)
    else:
        raise FileNotFoundError(f"Config not found at {config_path} and SB_CONFIG_JSON is not set")

    if os.environ.get("SB_API_KEY", "").strip():
        cfg["api_key"] = os.environ["SB_API_KEY"].strip()
    if os.environ.get("SB_GATEWAY_KEY", "").strip():
        cfg["gateway_key"] = os.environ["SB_GATEWAY_KEY"].strip()
    if os.environ.get("SB_FACE_PROXY_KEY", "").strip():
        cfg["face_proxy_key"] = os.environ["SB_FACE_PROXY_KEY"].strip()
    if os.environ.get("SB_RATE_LIMIT_RPM", "").strip():
        cfg["rate_limit_rpm"] = int(os.environ["SB_RATE_LIMIT_RPM"].strip())
    if os.environ.get("SB_ALLOWED_DEVICE_SERIALS", "").strip():
        cfg["allowed_device_serials"] = [
            s.strip() for s in os.environ["SB_ALLOWED_DEVICE_SERIALS"].split(",") if s.strip()
        ]
    if os.environ.get("SB_ALLOWED_DEVICE_IPS", "").strip():
        cfg["allowed_device_ips"] = [
            s.strip() for s in os.environ["SB_ALLOWED_DEVICE_IPS"].split(",") if s.strip()
        ]
    safe_env = os.environ.get("SB_RENDER_TEST_SAFE_MODE", "").strip().lower()
    if safe_env in {"1", "true", "yes", "on"}:
        cfg["render_test_safe_mode"] = True
    elif safe_env in {"0", "false", "no", "off"}:
        cfg["render_test_safe_mode"] = False
    return cfg


async def main(config_path: Path, tls_cert: Path | None = None, tls_key: Path | None = None):
    cfg = load_config(config_path)
    validate_config(cfg)
    directory = config_path.resolve().parent
    data_dir = Path(os.environ.get("SB_DATA_DIR", str(directory)))
    data_dir.mkdir(parents=True, exist_ok=True)
    bridge = Bridge(cfg, Outbox(data_dir / "face_outbox.sqlite3"), FirebaseStore(cfg, directory))

    env_port = os.environ.get("PORT", "").strip()
    if env_port:
        http_host = "0.0.0.0"
        http_port = int(env_port)
        start_separate_ws = False
    else:
        http_host = cfg.get("http_host", "0.0.0.0")
        http_port = int(cfg.get("http_port", 8088))
        ws_port = int(cfg.get("ws_port", 0) or 0)
        start_separate_ws = bool(ws_port and ws_port != http_port)

    cert_file = tls_cert or (Path(cfg["tls_cert"]) if cfg.get("tls_cert") else None)
    key_file = tls_key or (Path(cfg["tls_key"]) if cfg.get("tls_key") else None)
    ssl_ctx = None
    if cert_file and key_file:
        ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ssl_ctx.load_cert_chain(str(cert_file), str(key_file))

    scheme_http = "https" if ssl_ctx else "http"
    scheme_ws = "wss" if ssl_ctx else "ws"
    runner = web.AppRunner(create_app(bridge), access_log=None)
    await runner.setup()
    await web.TCPSite(runner, http_host, http_port, ssl_context=ssl_ctx).start()
    print(
        f"[WEB] {scheme_http}://{http_host}:{http_port} | Face WS {scheme_ws}://{http_host}:{http_port}/pub/chat",
        flush=True,
    )
    if start_separate_ws:
        ws_host = cfg.get("ws_host", "0.0.0.0")
        ws_port = int(cfg["ws_port"])
        print(
            f"[FACE READY] {scheme_ws}://{ws_host}:{ws_port}/pub/chat (also mounted on :{http_port}/pub/chat) log=classic-2026-11-10",
            flush=True,
        )
    else:
        print(
            f"[FACE READY] single-port mode {scheme_ws}://{http_host}:{http_port}/pub/chat log=classic-2026-11-10",
            flush=True,
        )
    if not all(cfg[k] for k in ["allowed_device_serials", "allowed_device_ips", "allowed_face_modes"]):
        print("[SETUP] Configure serial/IP/face mode allowlists before authorization can work.", flush=True)
    task = asyncio.create_task(bridge.worker())
    try:
        if start_separate_ws:
            async with serve(
                bridge.ws,
                cfg.get("ws_host", "0.0.0.0"),
                int(cfg["ws_port"]),
                max_size=8 * 1024 * 1024,
                ping_interval=20,
                ssl=ssl_ctx,
            ):
                await asyncio.Future()
        else:
            await asyncio.Future()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await runner.cleanup()
        await asyncio.to_thread(bridge.store.close)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, default=Path(__file__).with_name("config.json"))
    parser.add_argument("--tls-cert", type=Path, default=None, help="Optional PEM certificate for direct HTTPS/WSS")
    parser.add_argument("--tls-key", type=Path, default=None, help="Optional PEM private key for direct HTTPS/WSS")
    args = parser.parse_args()
    try:
        asyncio.run(main(args.config, tls_cert=args.tls_cert, tls_key=args.tls_key))
    except KeyboardInterrupt:
        pass
