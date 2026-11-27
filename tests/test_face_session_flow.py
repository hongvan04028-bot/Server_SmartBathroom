"""Real Face WS -> durable record -> cloud commit -> authenticated app snapshots."""
import asyncio
import copy
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import tempfile
import time
import unittest

from aiohttp.test_utils import TestClient, TestServer
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from test_system import FakeStore, config
from face_bridge import Bridge, Outbox, create_app


class FaceSessionFlowTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = config()
        self.cfg['gateway_key'] = 'g' * 40
        self.cfg['users']['2']['name'] = 'van'
        self.cfg['allowed_face_modes'] = ['8']
        self.store = FakeStore()
        self.bridge = Bridge(self.cfg, Outbox(Path(self.tmp.name) / 'events.sqlite3'), self.store)
        self.app = create_app(self.bridge)
        self.client = TestClient(TestServer(self.app))
        await self.client.start_server()
        self.hub = self.bridge.hub
        # Require delivery from the committed Face event, without the 0.5 s poll.
        await self.hub.stop(self.app)
        self.headers = {'X-API-Key': self.cfg['api_key']}
        self.apps = []
        for _ in range(2):
            ws = await self.client.ws_connect('/ws/app')
            await ws.send_json({'type': 'auth', 'key': self.cfg['api_key']})
            self.assertEqual((await ws.receive_json())['type'], 'ready')
            await ws.receive_json()
            self.apps.append(ws)
        self.sequence = 0

    async def asyncTearDown(self):
        for ws in self.apps:
            await ws.close()
        await self.client.close()
        self.bridge.outbox.db.close()
        self.tmp.cleanup()

    async def scan(self):
        self.sequence += 1
        stamp = (datetime.now(timezone.utc) - timedelta(seconds=10-self.sequence)).isoformat(timespec='seconds')
        record = dict(enrollid=2, name='van', time=stamp, mode=8, event=0)
        async with serve(self.bridge.ws, '127.0.0.1', 0) as server:
            port = server.sockets[0].getsockname()[1]
            async with connect(f'ws://127.0.0.1:{port}/pub/chat') as face:
                await face.send(json.dumps({'cmd': 'reg', 'sn': 'TEST_SN'}))
                self.assertTrue(json.loads(await face.recv())['result'])
                await face.send(json.dumps(dict(cmd='sendlog', sn='TEST_SN', record=[record], logindex=self.sequence)))
                while True:
                    reply = json.loads(await face.recv())
                    if reply.get('ret') == 'sendlog':
                        self.assertTrue(reply['result'])
                        break
                    if reply.get('cmd') == 'getuserlist':
                        await face.send(json.dumps(dict(ret='getuserlist', result=True, count=0, record=[])))
        return record

    async def app_snapshot(self, ws):
        async with asyncio.timeout(2):
            while True:
                message = await ws.receive_json()
                if message.get('type') == 'snapshot':
                    return message['data']

    async def test_scan_prints_identity_and_both_apps_receive_committed_session(self):
        output = io.StringIO()
        with redirect_stdout(output):
            record = await self.scan()
            # Receiving a device message is not yet an authorization.
            self.assertNotIn('session', self.store.values)
            await self.bridge.sync_once()
        text = output.getvalue()
        self.assertIn(f"[FACE] id=2 name='van' date={record['time']} mode=8 registered=True new=True", text)
        self.assertIn('FRESH_FACE session_created=True', text)
        for ws in self.apps:
            snapshot = await self.app_snapshot(ws)
            self.assertTrue(snapshot['session']['authorized'])
            self.assertEqual(snapshot['session']['user_id'], '2')
            self.assertEqual(snapshot['session']['name'], 'van')
            self.assertEqual(snapshot['session']['date'], record['time'])
            self.assertGreater(snapshot['session']['expires_at'], snapshot['server_time'])
        state = await (await self.client.get('/api/state?transport=lan', headers=self.headers)).json()
        self.assertEqual(state['session']['session_id'], self.store.values['session']['session_id'])
        diagnostics = await (await self.client.get('/api/diagnostics', headers=self.headers)).json()
        self.assertEqual((diagnostics[0]['user_id'], diagnostics[0]['name'], diagnostics[0]['date']), ('2', 'van', record['time']))

    async def test_existing_cloud_session_is_verified_and_shown_without_new_session(self):
        from test_system import event
        old = dict(authorized=True, session_id='existing_face_2', user_id='2', name='van',
                   date='existing session', expires_at=time.time()+1200)
        self.store.values['session'] = copy.deepcopy(old)
        # Reproduce a server startup with its in-memory session not yet verified.
        self.hub.session = {}
        self.hub.verified = -1
        self.bridge.outbox.add(event(cfg=self.cfg, mode=8))
        output = io.StringIO()
        with redirect_stdout(output):
            await self.bridge.sync_once()
        self.assertIn('SESSION_ALREADY_ACTIVE session_created=False', output.getvalue())
        self.assertEqual(old, self.store.values['session'])
        for ws in self.apps:
            state = await self.app_snapshot(ws)
            self.assertTrue(state['session']['authorized'])
            self.assertEqual(state['session']['session_id'], old['session_id'])
        self.assertEqual(self.hub.db.execute('SELECT COUNT(*) FROM personal_scenes').fetchone()[0], 0)

    async def test_failed_cloud_commit_does_not_publish_an_authorized_session(self):
        await self.scan()
        self.store.fail = True
        with self.assertRaises(OSError):
            await self.bridge.sync_once()
        self.assertFalse(self.hub.snapshot()['session']['authorized'])
        self.assertNotIn('session', self.store.values)
        self.assertIsNotNone(self.bridge.outbox.pending())
        for ws in self.apps:
            await ws.send_str('{"type":"refresh"}')
            self.assertFalse((await self.app_snapshot(ws))['session']['authorized'])

    async def test_end_session_then_new_face_scan_updates_both_apps(self):
        await self.scan()
        await self.bridge.sync_once()
        old = self.store.values['session']['session_id']
        for ws in self.apps:
            self.assertTrue((await self.app_snapshot(ws))['session']['authorized'])
        response = await self.client.post('/api/session/end', json={}, headers=self.headers)
        self.assertEqual(response.status, 200)
        for ws in self.apps:
            self.assertFalse((await self.app_snapshot(ws))['session']['authorized'])
        await self.scan()
        await self.bridge.sync_once()
        for ws in self.apps:
            state = await self.app_snapshot(ws)
            self.assertTrue(state['session']['authorized'])
            self.assertNotEqual(state['session']['session_id'], old)


if __name__ == '__main__':
    unittest.main()
