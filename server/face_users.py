"""AiFace senduser and read-only directory reconciliation. Never retain biometrics."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import time

from aiohttp import web
from users import KEY


def _extract_safe_photo_b64(record):
    """Extract optional JPEG/PNG display avatar from Face Device senduser.
    Never retains raw biometric feature templates (non-image blobs are discarded).
    """
    candidates = []
    if record.get("backupnum") == 50 and isinstance(record.get("record"), str):
        candidates.append(record["record"])
    for key in ("image", "photo", "avatar"):
        if isinstance(record.get(key), str):
            candidates.append(record[key])
    for raw in candidates:
        text = raw.strip()
        if text.startswith("data:image/"):
            comma = text.find(",")
            if comma > 0:
                text = text[comma + 1:]
        if not text or len(text) > 360000:
            continue
        try:
            blob = base64.b64decode(text, validate=True)
        except Exception:
            continue
        if len(blob) < 64 or len(blob) > 262144:
            continue
        # Only accept real JPEG (FF D8 FF) or PNG (89 50 4E 47) image headers.
        if blob.startswith(b"\xff\xd8\xff") or blob.startswith(b"\x89PNG\r\n\x1a\n"):
            return base64.b64encode(blob).decode("ascii")
    return ""


def identity(sn, record, origin_event="senduser"):
    raw = record.get("enrollid", record.get("id"))
    if type(raw) not in (int, str):
        raise ValueError("Invalid Face ID")
    uid = str(raw).strip()
    if (not KEY.fullmatch(uid) or uid in {"0", "99999999", "None"}
            or (uid.isdigit() and str(int(uid)) != uid)):
        raise ValueError("Invalid Face ID")
    name = record.get("name", "")
    if not isinstance(name, str) or len(name) > 80 or any(ord(c) < 32 for c in name):
        raise ValueError("Invalid Face name")
    out = {"device_sn": sn, "user_id": uid, "name": name.strip(), "origin_event": origin_event}
    photo_b64 = _extract_safe_photo_b64(record)
    if photo_b64:
        out["photo_b64"] = photo_b64
    return out


class FaceUsers:
    def __init__(self, bridge):
        self.bridge, self.db = bridge, bridge.outbox.db
        self.room = bridge.cfg["room_id"]
        self.devices = {}
        self.db.execute("CREATE TABLE IF NOT EXISTS face_user_inbox (room TEXT NOT NULL, id TEXT NOT NULL, user_id TEXT NOT NULL, payload TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0, retry_at REAL NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT '', PRIMARY KEY(room,id))")
        self.db.commit()

    def enqueue(self, sn, record, origin_event="senduser"):
        value = identity(sn, record, origin_event=origin_event)
        raw = json.dumps(value, ensure_ascii=False, sort_keys=True)
        key = hashlib.sha256(raw.encode()).hexdigest()
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO face_user_inbox(room,id,user_id,payload) VALUES (?,?,?,?)",
                            (self.room, key, value["user_id"], raw))
        return value

    def pending_for(self, uid):
        return bool(self.db.execute("SELECT 1 FROM face_user_inbox WHERE room=? AND user_id=? AND done=0 LIMIT 1",
                                    (self.room, uid)).fetchone())

    def status(self):
        pending = self.db.execute("SELECT count(*) FROM face_user_inbox WHERE room=? AND done=0", (self.room,)).fetchone()[0]
        blocked = self.db.execute("SELECT count(*) FROM face_user_inbox WHERE room=? AND done=2", (self.room,)).fetchone()[0]
        return {"enabled": True, "pending": pending, "blocked": blocked,
                "online": sum(bool(v) for v in self.devices.values())}

    async def sync_once(self):
        row = self.db.execute("SELECT id,payload FROM face_user_inbox WHERE room=? AND done=0 AND retry_at<=? ORDER BY rowid LIMIT 1",
                              (self.room, time.time())).fetchone()
        if not row:
            return False
        key, raw = row
        value = json.loads(raw)
        before = self.bridge.users.revision
        try:
            created = await self.bridge.users.import_face(value)
        except Exception as exc:
            blocked = isinstance(exc, web.HTTPException) and exc.status in {400, 404, 409}
            code = json.loads(exc.text).get("error", "FACE_SYNC_BLOCKED") if blocked else type(exc).__name__
            with self.db:
                self.db.execute("UPDATE face_user_inbox SET done=?,retry_at=?,error=? WHERE room=? AND id=?",
                                (2 if blocked else 0, time.time() + 5, code, self.room, key))
            print(f"[FACE USER SYNC] id={value['user_id']} pending={not blocked} reason={code}", flush=True)
            return False
        with self.db:
            self.db.execute("UPDATE face_user_inbox SET done=1,error='' WHERE room=? AND id=?", (self.room, key))
        if created:
            print(f"[FACE USER SYNC] id={value['user_id']} profile_created=True", flush=True)
        if self.bridge.hub and before != self.bridge.users.revision:
            await self.bridge.hub.broadcast({"type": "snapshot", "data": self.bridge.hub.snapshot(), "logs": self.bridge.hub.logs})
        return True


class FaceDirectory:
    """One metadata query in flight per socket; unlabelled names cannot cross IDs."""
    INTERVAL = 60
    TIMEOUT = 10

    def __init__(self, bridge, socket):
        self.bridge, self.socket = bridge, socket
        self.sn, self.task, self.state = "", None, ""
        self.next_poll, self.deadline = 0, 0
        self.names, self.seen = [], set()
        self.pages, self.records = 0, 0
        self.current_uid = None
        self.name_tainted = False
        self.page_signatures = set()

    async def start(self, sn):
        await self.close()
        self.sn = sn
        self.bridge.face_users.devices[sn] = self
        self.task = asyncio.create_task(self.run())

    async def close(self):
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
            self.task = None
        if self.bridge.face_users.devices.get(self.sn) is self:
            self.bridge.face_users.devices.pop(self.sn, None)

    async def send(self, cmd, **fields):
        await self.socket.send(json.dumps(dict(cmd=cmd, sn=self.sn, **fields)))
        self.deadline = time.monotonic() + self.TIMEOUT

    async def run(self):
        try:
            while True:
                now = time.monotonic()
                if self.state and now > self.deadline:
                    # Some firmwares omit enrollid in getusername replies. A
                    # timed-out lookup poisons this socket's name correlation.
                    if self.state == "name":
                        self.name_tainted = True
                    self.state, self.current_uid = "", None
                    self.next_poll = now + self.INTERVAL
                    print(f"[FACE DIRECTORY] sn={self.sn!r} metadata query timed out; senduser still active", flush=True)
                if not self.state and now >= self.next_poll:
                    self.state, self.pages, self.records = "list", 0, 0
                    self.names, self.seen = [], set()
                    self.page_signatures = set()
                    await self.send("getuserlist", stn=True)
                await asyncio.sleep(1)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"[FACE DIRECTORY] metadata polling stopped: {type(exc).__name__}", flush=True)

    async def next_name(self):
        if self.names and not self.name_tainted:
            self.current_uid = self.names.pop(0)
            self.state = "name"
            uid = int(self.current_uid) if self.current_uid.isdigit() else self.current_uid
            await self.send("getusername", enrollid=uid)
        else:
            self.state, self.current_uid = "", None
            self.next_poll = time.monotonic() + self.INTERVAL

    async def handle(self, message):
        ret = str(message.get("ret", "")).strip()
        if ret == "getuserlist" and self.state == "list":
            records = message.get("record", [])
            if message.get("result") is not True or not isinstance(records, list) or len(records) > 1000:
                self.names = []
                await self.next_name()
                return
            self.pages += 1
            signature = json.dumps([[r.get("enrollid", r.get("id")), r.get("backupnum")] for r in records if isinstance(r, dict)], sort_keys=True)
            repeated = signature in self.page_signatures
            self.page_signatures.add(signature)
            for record in records:
                if not isinstance(record, dict):
                    continue
                try:
                    value = identity(self.sn, record, origin_event="directory")
                except ValueError:
                    continue
                uid = value["user_id"]
                if self.bridge.users.is_deleted(uid):
                    self.seen.add(uid)
                    continue
                if value["name"]:
                    self.bridge.face_users.enqueue(self.sn, record, origin_event="directory")
                elif uid not in self.seen and (uid not in self.bridge.cfg["users"] or self.bridge.users.members.get(uid, {}).get("face_name_missing")):
                    self.names.append(uid)
                self.seen.add(uid)
            self.records += len(records)
            count = message.get("count", 0)
            if records and type(count) is int and count > self.records and not repeated and self.pages < 32 and len(self.seen) < 256:
                await self.send("getuserlist", stn=False)
            else:
                await self.next_name()
        elif ret == "getusername" and self.state == "name":
            supplied = message.get("enrollid", message.get("id"))
            if supplied is not None and str(supplied) != self.current_uid:
                return
            name = message.get("record", message.get("name", ""))
            if message.get("result") is True and isinstance(name, str) and name.strip() and not self.bridge.users.is_deleted(self.current_uid):
                try:
                    self.bridge.face_users.enqueue(self.sn, {"enrollid": self.current_uid, "name": name}, origin_event="directory")
                except ValueError:
                    pass
            await self.next_name()
