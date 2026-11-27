"""Console diagnostics must describe real work without changing Face sessions."""
import copy
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import time
import unittest

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

from test_system import FakeStore, config, event
from face_bridge import Bridge, Outbox, create_app


class FaceConsoleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = config()
        self.store = FakeStore()
        self.bridge = Bridge(self.cfg, Outbox(Path(self.tmp.name) / 'events.sqlite3'), self.store)
        create_app(self.bridge)

    async def asyncTearDown(self):
        self.bridge.outbox.db.close()
        self.tmp.cleanup()

    async def test_real_face_socket_keeps_classic_logs_and_deduplicates_scene(self):
        profile = await self.bridge.profiles.get('2')
        profile['enabled'] = True
        self.store.values['profiles/2'] = profile
        output = io.StringIO()
        with redirect_stdout(output):
            async with serve(self.bridge.ws, '127.0.0.1', 0) as server:
                port = server.sockets[0].getsockname()[1]
                async with connect(f'ws://127.0.0.1:{port}/pub/chat') as ws:
                    await ws.send(json.dumps({'cmd': 'reg', 'sn': 'TEST_SN'}))
                    self.assertTrue(json.loads(await ws.recv())['result'])
                    record = dict(enrollid=2, name='device name', mode='FAKE_FACE', event=0,
                                  time=time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
                                  image='PRIVATE_BIOMETRIC_TEST_VALUE')
                    message = dict(cmd='sendlog', sn='TEST_SN', record=[record], logindex=1)
                    for _ in range(2):
                        await ws.send(json.dumps(message))
                        while True:
                            reply = json.loads(await ws.recv())
                            if reply.get('ret') == 'sendlog':
                                self.assertTrue(reply['result'])
                                break
                            if reply.get('cmd') == 'getuserlist':
                                await ws.send(json.dumps(dict(ret='getuserlist', result=True, count=0, record=[])))
                    await self.bridge.sync_once()
            # The server context waits for the handler and its disconnect log.
        text = output.getvalue()
        for tag in ['[FACE CONNECT]', '[FACE REGISTER]', '[FACE]', '[PROFILE]', '[FIREBASE]', '[FACE DISCONNECT]']:
            self.assertIn(tag, text)
        self.assertIn('allowed=True', text)
        self.assertIn('new=False', text)
        self.assertIn('reason=DUPLICATE_EVENT', text)
        self.assertEqual(text.count('FRESH_FACE session_created=True'), 1)
        self.assertEqual(text.count('user=2 queued'), 1)
        self.assertEqual(len(self.store.logs()), 1)
        self.assertEqual(self.bridge.outbox.db.execute('SELECT COUNT(*) FROM personal_scenes').fetchone()[0], 1)
        self.assertNotIn(self.cfg['api_key'], text)
        self.assertNotIn('PRIVATE_BIOMETRIC_TEST_VALUE', text)

    async def test_cloud_failure_reports_pending_once_and_never_claims_success(self):
        item = event()
        self.bridge.outbox.add(item)
        self.store.fail = True
        output = io.StringIO()
        with redirect_stdout(output):
            for _ in range(2):
                with self.assertRaises(OSError):
                    await self.bridge.sync_once()
        text = output.getvalue()
        self.assertEqual(text.count('pending=True reason=CLOUD_SYNC_PENDING'), 1)
        self.assertNotIn('session_created=True', text)
        self.assertNotIn('queued', text)
        self.assertIsNotNone(self.bridge.outbox.pending())
        self.assertNotIn('session', self.store.values)

    async def test_active_session_explains_skip_without_reapplying_profile(self):
        self.bridge.outbox.add(event())
        await self.bridge.sync_once()
        current = copy.deepcopy(self.store.values['session'])
        self.bridge.outbox.add(event(age=2))
        output = io.StringIO()
        with redirect_stdout(output):
            await self.bridge.sync_once()
        text = output.getvalue()
        self.assertIn('SESSION_ALREADY_ACTIVE session_created=False', text)
        self.assertIn('[PROFILE]', text)
        self.assertIn('skipped: SESSION_ALREADY_ACTIVE', text)
        self.assertNotIn(' queued', text)
        self.assertEqual(current, self.store.values['session'])

    async def test_invalid_face_record_explains_local_audit_without_cloud_success(self):
        self.bridge.outbox.add(event(mode='CARD'))
        output = io.StringIO()
        with redirect_stdout(output):
            await self.bridge.sync_once()
        text = output.getvalue()
        self.assertIn('reason=FACE_MODE_NOT_CONFIGURED_OR_NOT_FACE storage=local', text)
        self.assertNotIn('[FIREBASE]', text)
        self.assertFalse(self.store.values)
        self.assertIsNone(self.bridge.outbox.pending())

    async def test_lost_commit_reply_reports_saved_event_without_new_session(self):
        self.bridge.outbox.add(event())
        self.store.commit_then_fail = True
        with self.assertRaises(OSError):
            await self.bridge.sync_once()
        self.store.values['session']['authorized'] = False
        output = io.StringIO()
        with redirect_stdout(output):
            await self.bridge.sync_once()
        self.assertIn('ALREADY_COMMITTED session_created=False', output.getvalue())
        self.assertNotIn('session_created=True', output.getvalue())
        self.assertFalse(self.store.values['session']['authorized'])
        self.assertIsNone(self.bridge.outbox.pending())


if __name__ == '__main__':
    unittest.main()
