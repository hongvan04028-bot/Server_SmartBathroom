"""Members linked to Face IDs, including durable device-originated imports.

Firestore is authoritative; SQLite only restores acknowledged members quickly
after a restart. Creating a member never enrolls biometrics or issues commands.
"""
from __future__ import annotations

import asyncio
import base64
import copy
from datetime import date
import hashlib
import json
import re
import time

from aiohttp import web
from personalization import default_profile

KEY = re.compile(r"^[A-Za-z0-9_-]{1,48}$")
FIELDS = {"user_id", "name", "relationship", "date_of_birth", "phone", "notes", "request_id"}


def error(status, code):
    return {404: web.HTTPNotFound, 409: web.HTTPConflict, 400: web.HTTPBadRequest,
        503: web.HTTPServiceUnavailable}[status](text=json.dumps({"error": code}), content_type="application/json")


def validated_user(body):
    if not isinstance(body, dict) or set(body) - FIELDS:
        raise error(400, "INVALID_USER")
    value = {}
    for key, limit in [("user_id", 48), ("name", 80), ("relationship", 10),
                       ("date_of_birth", 10), ("phone", 24), ("notes", 500), ("request_id", 48)]:
        raw = body.get(key, "family" if key == "relationship" else "")
        if not isinstance(raw, str) or len(raw) > limit or any(ord(c) < 32 and c != "\n" for c in raw):
            raise error(400, "INVALID_USER")
        value[key] = raw.strip()
    if (not KEY.fullmatch(value["user_id"]) or value["user_id"] in {"0", "99999999", "None"}
            or (value["user_id"].isdigit() and str(int(value["user_id"])) != value["user_id"])
            or not KEY.fullmatch(value["request_id"]) or not value["name"]
            or "\n" in value["name"] or value["relationship"] not in {"self", "family"}):
        raise error(400, "INVALID_USER")
    if value["date_of_birth"]:
        try:
            born = date.fromisoformat(value["date_of_birth"])
            if born > date.today() or born.year < 1900:
                raise ValueError("Invalid birthday")
        except ValueError:
            raise error(400, "INVALID_BIRTHDAY")
    if value["phone"] and not re.fullmatch(r"[+0-9 ()-]{5,24}", value["phone"]):
        raise error(400, "INVALID_PHONE")
    return value


def apply_user_edit(old, uid, fields, revision):
    if not old or old.get("user_id") != uid:
        raise error(404, "USER_NOT_FOUND")
    fingerprint = hashlib.sha256(json.dumps(fields, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    if old.get("edit_request_id") == fields["request_id"] and old.get("edit_fingerprint") == fingerprint:
        return old
    if old.get("metadata_revision", 0) != revision:
        raise error(409, "USER_CHANGED")
    return dict(old, **{k: v for k, v in fields.items() if k != "request_id"},
                metadata_revision=revision + 1, updated_at=time.time(), face_name_missing=False,
                edit_request_id=fields["request_id"], edit_fingerprint=fingerprint)


class UserRegistry:
    LIMIT = 64

    def __init__(self, bridge):
        self.bridge, self.db = bridge, bridge.outbox.db
        self.room = bridge.cfg["room_id"]
        self.lock = asyncio.Lock()
        self.configured = set(bridge.cfg["users"])
        self.members = {}
        self.loaded_at = 0
        self.revision = 0
        self.db.execute("CREATE TABLE IF NOT EXISTS family_users (room TEXT NOT NULL, user_id TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(room,user_id))")
        self.db.execute("CREATE TABLE IF NOT EXISTS deleted_users (room TEXT NOT NULL, user_id TEXT NOT NULL, deleted_at REAL NOT NULL, PRIMARY KEY(room,user_id))")
        self.db.execute("CREATE TABLE IF NOT EXISTS user_avatars (room TEXT NOT NULL, user_id TEXT NOT NULL, mime TEXT NOT NULL, data BLOB NOT NULL, updated_at REAL NOT NULL, PRIMARY KEY(room,user_id))")
        self.db.commit()
        self.deleted_ids = {
            r[0] for r in self.db.execute("SELECT user_id FROM deleted_users WHERE room=?", (self.room,))
        }
        for uid, raw in self.db.execute("SELECT user_id,payload FROM family_users WHERE room=?", (self.room,)):
            try:
                value = json.loads(raw)
                validated_user({k: value[k] for k in FIELDS})
                if uid == value["user_id"] and uid not in self.deleted_ids and type(value.get("enabled")) is bool:
                    self._activate(value)
            except (ValueError, KeyError, web.HTTPException):
                continue

    def is_deleted(self, uid):
        return str(uid) in self.deleted_ids

    def _clear_deleted(self, uid):
        uid = str(uid)
        if uid in self.deleted_ids:
            self.deleted_ids.discard(uid)
            with self.db:
                self.db.execute("DELETE FROM deleted_users WHERE room=? AND user_id=?", (self.room, uid))

    def _save_avatar(self, uid, photo_b64):
        if not photo_b64 or not isinstance(photo_b64, str):
            return False
        try:
            blob = base64.b64decode(photo_b64, validate=True)
        except Exception:
            return False
        if len(blob) < 64 or len(blob) > 262144:
            return False
        mime = "image/png" if blob.startswith(b"\x89PNG\r\n\x1a\n") else "image/jpeg" if blob.startswith(b"\xff\xd8\xff") else ""
        if not mime:
            return False
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO user_avatars(room,user_id,mime,data,updated_at) VALUES (?,?,?,?,?)",
                (self.room, str(uid), mime, blob, time.time()),
            )
        # Mirror private avatar to Firestore so Render ephemeral disk restarts never lose avatars.
        try:
            if hasattr(self.bridge.store, "update"):
                self.bridge.store.update({
                    f"user_avatars/{uid}": {
                        "user_id": str(uid),
                        "mime": mime,
                        "data_b64": base64.b64encode(blob).decode("ascii"),
                        "updated_at": time.time(),
                    }
                })
        except Exception as exc:
            print(f"[AVATAR] cloud mirror deferred for user={uid}: {type(exc).__name__}", flush=True)
        return True

    def has_avatar(self, uid):
        return bool(self.db.execute(
            "SELECT 1 FROM user_avatars WHERE room=? AND user_id=? LIMIT 1",
            (self.room, str(uid)),
        ).fetchone())

    def avatar_data_uri(self, uid):
        row = self.db.execute(
            "SELECT mime, data FROM user_avatars WHERE room=? AND user_id=?",
            (self.room, str(uid)),
        ).fetchone()
        if row:
            return f"data:{row[0]};base64," + base64.b64encode(row[1]).decode("ascii")
        # Hydrate private avatar from Firestore if local ephemeral SQLite was reset (e.g. Render restart).
        try:
            doc = self.bridge.store.get(f"user_avatars/{uid}") if hasattr(self.bridge.store, "get") else None
            if isinstance(doc, dict) and isinstance(doc.get("data_b64"), str) and doc.get("mime") in {"image/jpeg", "image/png"}:
                blob = base64.b64decode(doc["data_b64"], validate=True)
                if 64 <= len(blob) <= 262144:
                    with self.db:
                        self.db.execute(
                            "INSERT OR REPLACE INTO user_avatars(room,user_id,mime,data,updated_at) VALUES (?,?,?,?,?)",
                            (self.room, str(uid), doc["mime"], blob, time.time()),
                        )
                    return f"data:{doc['mime']};base64,{doc['data_b64']}"
        except Exception:
            pass
        return None

    def _activate(self, value):
        uid = value["user_id"]
        if uid in self.configured:
            return
        if self.members.get(uid) != value:
            self.revision += 1
        self.members[uid] = copy.deepcopy(value)
        self.bridge.cfg["users"][uid] = {"name": value["name"], "enabled": value.get("enabled") is True}

    def _cache(self, value):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO family_users(room,user_id,payload) VALUES (?,?,?)",
                            (self.room, value["user_id"], json.dumps(value, ensure_ascii=False)))
        self._activate(value)

    async def refresh(self):
        async with self.lock:
            if self.loaded_at and time.monotonic() - self.loaded_at < 30:
                return
            # Production adapters implement bounded cloud listing. Small legacy
            # test stores have no member collection and retain config users.
            if not hasattr(self.bridge.store, "list_users"):
                self.loaded_at = time.monotonic()
                return
            values = await asyncio.to_thread(self.bridge.store.list_users, self.LIMIT)
            for value in values:
                try:
                    validated_user({k: value[k] for k in FIELDS})
                except (KeyError, ValueError, web.HTTPException):
                    continue
                if type(value.get("enabled")) is bool:
                    self._cache(value)
            self.loaded_at = time.monotonic()
            # Hydrate deleted tombstones from Firestore after ephemeral restart (e.g. Render).
            try:
                tomb = await asyncio.to_thread(self.bridge.store.get, "deleted_users")
                if isinstance(tomb, dict) and isinstance(tomb.get("ids"), list):
                    for dead_id in tomb["ids"]:
                        s_id = str(dead_id).strip()
                        if KEY.fullmatch(s_id) and s_id not in self.configured and s_id not in self.members:
                            self.deleted_ids.add(s_id)
            except Exception:
                pass

    async def start(self, app):
        try:
            await self.refresh()
        except Exception as exc:
            print(f"[USERS] cloud refresh pending: {type(exc).__name__}; cached members retained", flush=True)

    def list(self):
        values = []
        for uid, user in self.bridge.cfg["users"].items():
            if not isinstance(user, dict) or not isinstance(user.get("name"), str):
                continue
            value = {"user_id": str(uid), "name": user["name"], "enabled": user.get("enabled") is True,
                     "relationship": "family", "date_of_birth": "", "phone": "", "notes": "",
                     "created_at": 0, "source": "config"}
            if uid in self.members:
                value.update({k: v for k, v in self.members[uid].items()
                              if k not in {"request_id", "fingerprint", "edit_request_id", "edit_fingerprint"}})
                value["source"] = "face_device" if self.members[uid].get("origin") == "face_device" else "app"
            value.setdefault("metadata_revision", 0)
            value["has_avatar"] = self.has_avatar(uid)
            values.append(value)
        return sorted(values, key=lambda x: (x["name"].casefold(), x["user_id"]))

    async def create(self, body):
        fields = validated_user(body)
        uid = fields["user_id"]
        fingerprint = hashlib.sha256(json.dumps(fields, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        async with self.lock:
            # Configuration is the existing installation's authority. Never
            # overwrite a pre-existing identity by creating another profile.
            if uid in self.configured or (uid in self.bridge.cfg["users"] and uid not in self.members):
                raise error(409, "USER_ID_EXISTS")
            old = await asyncio.to_thread(self.bridge.store.get, "users/" + uid)
            if old:
                if old.get("request_id") == fields["request_id"] and old.get("fingerprint") == fingerprint:
                    self._clear_deleted(uid)
                    self._cache(old)
                    return next(x for x in self.list() if x["user_id"] == uid), False
                raise error(409, "USER_ID_EXISTS")
            if len(self.bridge.cfg["users"]) >= self.LIMIT:
                raise error(409, "USER_LIMIT_REACHED")
            value = dict(fields, enabled=True, created_at=time.time(), fingerprint=fingerprint)
            profile = default_profile(uid, value)
            try:
                await asyncio.to_thread(self.bridge.store.create_user, uid, value, profile)
            except Exception as exc:
                if type(exc).__name__ == "AlreadyExists":
                    raise error(409, "USER_ID_EXISTS")
                raise
            self._clear_deleted(uid)
            self._cache(value)
            return next(x for x in self.list() if x["user_id"] == uid), True

    async def import_face(self, identity):
        uid, name = identity["user_id"], identity["name"]
        origin_event = identity.get("origin_event", "senduser")
        photo_b64 = identity.get("photo_b64", "")
        async with self.lock:
            if uid in self.configured:
                if photo_b64:
                    self._save_avatar(uid, photo_b64)
                return False
            # Prevent periodic FaceDirectory polling from recreating a user explicitly deleted in App.
            # Only a fresh real-time senduser enrollment clears the tombstone.
            if self.is_deleted(uid):
                if origin_event != "senduser":
                    return False
                self._clear_deleted(uid)
            old = await asyncio.to_thread(self.bridge.store.get, "users/" + uid)
            if old:
                if name and old.get("face_name_missing") and old.get("metadata_revision", 0) == 0:
                    def complete(value):
                        if value.get("face_name_missing") and value.get("metadata_revision", 0) == 0:
                            return dict(value, name=name, face_name_missing=False)
                        return value
                    old = await asyncio.to_thread(self.bridge.store.mutate_user, uid, complete)
                validated_user({k: old[k] for k in FIELDS})
                if photo_b64:
                    self._save_avatar(uid, photo_b64)
                self._cache(old)
                return False
            if len(self.bridge.cfg["users"]) >= self.LIMIT:
                raise error(409, "USER_LIMIT_REACHED")
            fields = validated_user(dict(user_id=uid, name=name or "Người dùng " + uid,
                                         request_id="face_" + hashlib.sha256(uid.encode()).hexdigest()[:32]))
            value = dict(fields, enabled=True, created_at=time.time(), metadata_revision=0,
                         origin="face_device", face_device_sn=identity["device_sn"], face_name_missing=not bool(name))
            try:
                await asyncio.to_thread(self.bridge.store.create_user, uid, value, default_profile(uid, value))
            except Exception as exc:
                if type(exc).__name__ == "AlreadyExists":
                    if await asyncio.to_thread(self.bridge.store.get, "users/" + uid):
                        raise OSError("FACE_CREATE_RACE_RETRY") from exc
                    raise error(409, "FACE_PROFILE_EXISTS") from exc
                raise
            if photo_b64:
                self._save_avatar(uid, photo_b64)
            self._cache(value)
            return True

    async def edit(self, uid, body):
        if not isinstance(body, dict) or type(body.get("metadata_revision")) is not int or body["metadata_revision"] < 0:
            raise error(400, "INVALID_USER")
        revision = body["metadata_revision"]
        fields = validated_user({k: v for k, v in body.items() if k != "metadata_revision"})
        if fields["user_id"] != uid:
            raise error(400, "INVALID_USER")
        async with self.lock:
            if uid in self.configured:
                raise error(409, "USER_CONFIG_MANAGED")
            value = await asyncio.to_thread(self.bridge.store.mutate_user, uid,
                                            lambda old: apply_user_edit(old, uid, fields, revision))
            self._cache(value)
            return next(x for x in self.list() if x["user_id"] == uid)

    async def delete(self, uid):
        uid = str(uid).strip()
        if not KEY.fullmatch(uid):
            raise error(400, "INVALID_USER")
        async with self.lock:
            if uid in self.configured:
                raise error(409, "USER_CONFIG_MANAGED")
            if uid not in self.members and uid not in self.bridge.cfg["users"]:
                raise error(404, "USER_NOT_FOUND")
            if hasattr(self.bridge.store, "delete_user"):
                await asyncio.to_thread(self.bridge.store.delete_user, uid)
            self.members.pop(uid, None)
            self.bridge.cfg["users"].pop(uid, None)
            self.deleted_ids.add(uid)
            with self.db:
                self.db.execute("DELETE FROM family_users WHERE room=? AND user_id=?", (self.room, uid))
                self.db.execute("DELETE FROM user_avatars WHERE room=? AND user_id=?", (self.room, uid))
                self.db.execute("INSERT OR REPLACE INTO deleted_users(room,user_id,deleted_at) VALUES (?,?,?)",
                                (self.room, uid, time.time()))
            try:
                if hasattr(self.bridge.store, "update"):
                    await asyncio.to_thread(
                        self.bridge.store.update,
                        {"deleted_users": {"ids": sorted(self.deleted_ids), "updated_at": time.time()}},
                    )
            except Exception:
                pass
            libs = getattr(self.bridge, "music_libraries", None)
            if libs is not None:
                libs.delete(uid)
            self.revision += 1
            if self.bridge.hub is not None:
                await self.bridge.hub.broadcast({
                    "type": "snapshot",
                    "data": self.bridge.hub.snapshot(),
                    "logs": self.bridge.hub.logs,
                })
            return {
                "deleted": True,
                "user_id": uid,
                "face_device_deleted": False,
                "notice": "Đã xóa hồ sơ, thiết lập và thư viện nhạc trong ứng dụng. Nếu khuôn mặt vẫn còn trên thiết bị nhận diện, hãy xóa trực tiếp trên thiết bị.",
            }
