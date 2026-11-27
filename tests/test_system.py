import asyncio
import copy
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from aiohttp.test_utils import TestClient, TestServer
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "server"))
from face_bridge import Bridge, Outbox, create_app, eligible, normalize

class FakeStore:
    def __init__(self): self.values = {}; self.fail = False; self.commit_then_fail = False
    def get(self, path): return copy.deepcopy(self.values.get(path))
    def update(self, values):
        if self.fail: raise OSError("offline")
        self.values.update(copy.deepcopy(values))
        if self.commit_then_fail:
            self.commit_then_fail = False
            raise OSError("response lost after commit")
    def logs(self): return {k[10:]: v for k,v in self.values.items() if k.startswith("face_logs/")}

def config():
    return dict(room_id="room_1", project_id="test-project", firestore_database_id="(default)", api_key="test_"+"a"*30,
        timezone="Asia/Ho_Chi_Minh", users={"2":{"name":"Hồng", "enabled":True},
        "3":{"name":"Lan", "enabled":True}}, allowed_face_modes=["FAKE_FACE"],
        allowed_device_serials=["TEST_SN"], allowed_device_ips=["127.0.0.1"],
        face_max_age_seconds=30, session_seconds=1200)

def event(cfg=None, user="2", age=0, **fields):
    cfg = cfg or config()
    now = time.time()
    record = dict(enrollid=user, name="device name", time=time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime(now-age)),
                  event=0, mode="FAKE_FACE")
    record.update(fields)
    return normalize({"sn":"TEST_SN"}, record, cfg, now)

class PolicyTests(unittest.TestCase):
    def test_fresh_face(self): self.assertTrue(eligible(event(), config(), time.time())[0])
    def test_unknown_user(self): self.assertFalse(event(user="999")["registered"])
    def test_missing_event_not_success(self): self.assertFalse(event(event=None)["recognized"])
    def test_non_face_mode(self): self.assertFalse(eligible(event(mode="CARD"), config(), time.time())[0])
    def test_unconfigured_face_mode(self):
        cfg=config();cfg["allowed_face_modes"]=[]
        self.assertFalse(eligible(event(),cfg,time.time())[0])
    def test_old_log(self): self.assertFalse(eligible(event(age=3600),config(),time.time())[0])
    def test_future_log(self): self.assertFalse(eligible(event(age=-600),config(),time.time())[0])
    def test_missing_timestamp(self): self.assertFalse(eligible(event(time=""),config(),time.time())[0])
    def test_registered_name_is_canonical(self): self.assertEqual(event()["name"],"Hồng")
    def test_images_not_stored(self): self.assertNotIn("image",event(image="base64-biometric"))

class SystemTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.outbox=Outbox(Path(self.tmp.name)/"outbox.sqlite3")
        self.store=FakeStore();self.cfg=config();self.bridge=Bridge(self.cfg,self.outbox,self.store)
        self.client=TestClient(TestServer(create_app(self.bridge)));await self.client.start_server()
    async def asyncTearDown(self):
        await self.client.close();self.outbox.db.close();self.tmp.cleanup()
    async def test_atomic_session_and_log(self):
        item=event();self.outbox.add(item);await self.bridge.sync_once()
        self.assertTrue(self.store.values["session"]["authorized"])
        self.assertEqual(self.store.values["session"]["user_id"],"2")
        self.assertIn("face_logs/"+item["id"],self.store.values)
        self.assertIsNone(self.outbox.pending())
    async def test_dedup(self):
        item=event();self.assertTrue(self.outbox.add(item));self.assertFalse(self.outbox.add(item))
        await self.bridge.sync_once();self.assertEqual(len(self.store.logs()),1)
    async def test_other_person_does_not_replace_session(self):
        self.outbox.add(event());await self.bridge.sync_once();old=copy.deepcopy(self.store.values["session"])
        self.outbox.add(event(user="3"));await self.bridge.sync_once()
        self.assertEqual(old,self.store.values["session"])
    async def test_failed_upload_never_unlocks(self):
        self.store.fail=True;self.outbox.add(event())
        with self.assertRaises(OSError): await self.bridge.sync_once()
        self.assertNotIn("session",self.store.values);self.assertIsNotNone(self.outbox.pending())
    async def test_stale_outbox_does_not_unlock_after_reconnect(self):
        item=event(age=3600);self.outbox.add(item);await self.bridge.sync_once()
        self.assertNotIn("session",self.store.values);self.assertIn("face_logs/"+item["id"],self.store.values)
    async def test_non_face_kept_in_local_audit_only(self):
        self.outbox.add(event(mode="CARD"));await self.bridge.sync_once()
        self.assertFalse(self.store.values);self.assertIsNone(self.outbox.pending())
    async def test_missing_time_kept_in_local_audit_only(self):
        self.outbox.add(event(time=""));await self.bridge.sync_once()
        self.assertFalse(self.store.values);self.assertIsNone(self.outbox.pending())
    async def test_commit_reply_lost_never_reopens_closed_session(self):
        item=event();self.outbox.add(item);self.store.commit_then_fail=True
        with self.assertRaises(OSError):await self.bridge.sync_once()
        self.store.values["session"]["authorized"]=False
        await self.bridge.sync_once();self.assertFalse(self.store.values["session"]["authorized"])
    async def test_api_requires_key(self):
        response=await self.client.get("/api/state");self.assertEqual(response.status,401)
    async def test_command_without_face_rejected(self):
        response=await self.client.post("/api/command",json={"device":"fan","state":"on"},headers={"X-API-Key":self.cfg["api_key"]})
        self.assertEqual(response.status,403);self.assertNotIn("command",self.store.values)
    async def test_invalid_state_rejected(self):
        response=await self.client.post("/api/command",json={"device":"fan","state":"yes"},headers={"X-API-Key":self.cfg["api_key"]})
        self.assertEqual(response.status,400)
    async def test_command_queue_does_not_claim_applied(self):
        self.outbox.add(event());await self.bridge.sync_once()
        response=await self.client.post("/api/command",json={"device":"fan","state":"on"},headers={"X-API-Key":self.cfg["api_key"]})
        self.assertEqual(response.status,202);body=await response.json();self.assertEqual(body["status"],"queued")
        self.assertNotIn("results/"+body["command_id"],self.store.values)
        response=await self.client.post("/api/command",json={"device":"light","state":"on"},headers={"X-API-Key":self.cfg["api_key"]})
        self.assertEqual(response.status,409)
    async def test_close_session(self):
        self.outbox.add(event());await self.bridge.sync_once()
        response=await self.client.post("/api/session/end",json={},headers={"X-API-Key":self.cfg["api_key"]})
        self.assertEqual(response.status,200);self.assertFalse(self.store.values["session"]["authorized"])
    async def test_ws_ack_after_durable_insert(self):
        async with serve(self.bridge.ws,"127.0.0.1",0) as server:
            port=server.sockets[0].getsockname()[1]
            async with connect(f"ws://127.0.0.1:{port}/pub/chat") as ws:
                await ws.send(json.dumps({"cmd":"reg","sn":"TEST_SN"}))
                self.assertTrue(json.loads(await ws.recv())["result"])
                record=dict(enrollid=2,name="Hồng",time=time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime()),mode="FAKE_FACE",event=0)
                message={"cmd":"sendlog","sn":"TEST_SN","logindex":123,"record":[record]}
                await ws.send(json.dumps(message))
                while True:
                    ack=json.loads(await ws.recv())
                    if ack.get("ret")=="sendlog": break
                    if ack.get("cmd")=="getuserlist":
                        await ws.send(json.dumps({"ret":"getuserlist","result":True,"count":0,"record":[]}))
                self.assertEqual(ack["count"],1);self.assertEqual(ack["logindex"],123)
                self.assertIsNotNone(self.outbox.pending());self.assertNotIn("session",self.store.values)
                await ws.send(json.dumps(message));await ws.recv()
                count=self.outbox.db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
                self.assertEqual(count,1)
    async def test_untrusted_device_denied(self):
        self.assertFalse(self.bridge.allowed("TEST_SN","192.0.2.1"))
        self.assertFalse(self.bridge.allowed("UNKNOWN","127.0.0.1"))
    async def test_dashboard_served(self):
        response=await self.client.get("/");self.assertEqual(response.status,200)
        self.assertIn("Smart Bathroom",await response.text())

if __name__=="__main__":unittest.main()
