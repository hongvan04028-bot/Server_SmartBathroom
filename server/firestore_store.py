"""Cloud Firestore adapter. UI listeners avoid re-reading 100 logs every UI poll."""
from __future__ import annotations
import copy
import json
import os
import re
import threading
from pathlib import Path

KEY = re.compile(r"^[A-Za-z0-9_-]{1,48}$")

def document_path(room: str, path: str) -> str:
    if not KEY.fullmatch(room): raise ValueError("Invalid room")
    parts = path.split("/")
    if len(parts) == 1 and path in {"session", "telemetry", "command", "hardware_calibration", "smart_cct", "music_catalog", "deleted_users"}:
        return f"rooms/{room}/state/{path}"
    if len(parts) == 2 and parts[0] in {"face_logs", "results", "command_logs", "profiles", "profile_runs", "users", "user_avatars", "music_libraries", "system_errors", "air_alerts", "pump_logs", "cct_logs"} and KEY.fullmatch(parts[1]):
        return f"rooms/{room}/{path}"
    raise ValueError("Invalid Firestore document path")

class FirebaseStore:
    def __init__(self, cfg: dict, directory: Path, client=None):
        self.room = cfg["room_id"]
        if client is None:
            import firebase_admin
            from firebase_admin import credentials, firestore
            env_sa = os.environ.get("SB_FIREBASE_SERVICE_ACCOUNT_JSON", "").strip()
            if env_sa:
                cred = credentials.Certificate(json.loads(env_sa))
            else:
                sa_raw = str(cfg["service_account"])
                sa_path = Path(sa_raw)
                credential_path = sa_path if sa_path.is_absolute() else (directory / sa_path).resolve()
                cred = credentials.Certificate(str(credential_path))
            app = firebase_admin.initialize_app(cred,
                    {"projectId": cfg["project_id"]}, name="smart-bathroom")
            client = firestore.client(app=app, database_id=cfg.get("firestore_database_id", "(default)"))
        self.client = client
        self.lock = threading.Lock()
        self.watch_setup_lock = threading.Lock()
        self.watchers = []
        self.cache = {"session": {}, "telemetry": {}, "logs": {}}
        self.ready = {key: threading.Event() for key in self.cache}

    def ref(self, path: str):
        return self.client.document(document_path(self.room, path))

    def get(self, path: str):
        # Authorization decisions always fetch current data, not the display cache.
        snapshot = self.ref(path).get(timeout=5, retry=None)
        return snapshot.to_dict() if snapshot.exists else None

    def update(self, values: dict):
        # Batch commits session + face log atomically, preserving the existing outbox contract.
        batch = self.client.batch()
        for path, value in values.items(): batch.set(self.ref(path), value)
        return batch.commit(timeout=5, retry=None)

    def list_users(self, limit=64):
        snapshots = self.client.collection(f"rooms/{self.room}/users").limit(min(64, max(1, limit))).stream(timeout=5, retry=None)
        values = []
        for snapshot in snapshots:
            value = snapshot.to_dict() if snapshot.exists else None
            if isinstance(value, dict) and value.get("user_id") == snapshot.id:
                values.append(value)
        return values

    def create_user(self, uid, user, profile):
        # Both documents must be new. Existing user/profile data is never
        # replaced when two phones try to claim the same Face ID.
        batch = self.client.batch()
        batch.create(self.ref("users/" + uid), user)
        batch.create(self.ref("profiles/" + uid), profile)
        return batch.commit(timeout=5, retry=None)

    def delete_user(self, uid):
        batch = self.client.batch()
        batch.delete(self.ref("users/" + uid))
        batch.delete(self.ref("profiles/" + uid))
        batch.delete(self.ref("user_avatars/" + uid))
        return batch.commit(timeout=5, retry=None)

    def mutate_user(self, uid, change):
        from google.cloud.firestore import transactional
        ref = self.ref("users/" + uid)
        @transactional
        def commit(transaction):
            snapshot = ref.get(transaction=transaction, timeout=5, retry=None)
            old = snapshot.to_dict() if snapshot.exists else None
            value = change(old)
            if value != old:
                transaction.set(ref, value)
            return value
        return commit(self.client.transaction(max_attempts=3))

    def capture(self, key, snapshots, changes, read_time):
        if key == "logs":
            value = {snap.id: snap.to_dict() for snap in snapshots if snap.exists}
        else:
            value = snapshots[0].to_dict() if snapshots and snapshots[0].exists else {}
        with self.lock: self.cache[key] = value
        self.ready[key].set()

    def start_watches(self):
        with self.watch_setup_lock:
            if self.watchers: return
            created = []
            try:
                for key in ["session", "telemetry"]:
                    created.append(self.ref(key).on_snapshot(
                        lambda snapshots, changes, stamp, key=key: self.capture(key, snapshots, changes, stamp)))
                query = self.client.collection(f"rooms/{self.room}/face_logs").order_by(
                    "timestamp", direction="DESCENDING").limit(100)
                created.append(query.on_snapshot(lambda snapshots, changes, stamp:
                                                 self.capture("logs", snapshots, changes, stamp)))
                self.watchers = created
            except Exception:
                for watcher in created: watcher.unsubscribe()
                raise

    def ui_state(self):
        self.start_watches()
        for key in ["session", "telemetry"]:
            if not self.ready[key].wait(5): raise TimeoutError("Firestore display listener not ready")
        with self.lock: return copy.deepcopy({key: self.cache[key] for key in ["session", "telemetry"]})

    def logs(self):
        self.start_watches()
        if not self.ready["logs"].wait(5): raise TimeoutError("Firestore log listener not ready")
        with self.lock: return copy.deepcopy(self.cache["logs"])

    def close(self):
        with self.watch_setup_lock:
            for watcher in self.watchers: watcher.unsubscribe()
            self.watchers = []
