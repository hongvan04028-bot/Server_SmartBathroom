"""Renewal remains independent of app/ACK delivery, over a real local socket."""
import asyncio
import json
from pathlib import Path
import sys
import time
import unittest
from unittest.mock import patch

import test_gateway_recovery as recovery


class ControlHeartbeatTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = recovery.GatewayRecoveryTests.asyncSetUp
    asyncTearDown = recovery.GatewayRecoveryTests.asyncTearDown
    connect = recovery.GatewayRecoveryTests.connect
    frame = recovery.GatewayRecoveryTests.frame

    async def exercise_blocked_delivery(self, method, packets):
        ws = await self.connect()
        entered = asyncio.Event()
        unblock = asyncio.Event()

        async def blocked(*args, **kwargs):
            entered.set()
            await unblock.wait()

        async def publish():
            while True:
                await ws.send_json(self.frame())
                await asyncio.sleep(.05)

        publisher = asyncio.create_task(publish())
        for _ in range(50):
            if self.hub.manual_ready():
                break
            await asyncio.sleep(.01)
        renewals = []
        with patch.object(self.hub, method, blocked):
            runner = asyncio.create_task(self.hub.run())
            try:
                await asyncio.wait_for(entered.wait(), 1)
                for _ in range(packets):
                    packet = await ws.receive_json(timeout=1.7)
                    self.assertEqual(packet['type'], 'control_lease')
                    self.assertEqual(packet['lease_ms'], 6000)
                    self.assertEqual(packet['session_id'], self.hub.control_id)
                    renewals.append(packet['heartbeat_seq'])
                self.assertEqual(renewals, sorted(set(renewals)))
                self.assertTrue(self.hub.manual_ready())
                self.assertFalse(self.hub.valid())  # A Face session is not needed for manual control.
                self.assertFalse(unblock.is_set())
                self.assertEqual(self.hub.control_send_count, packets)
            finally:
                runner.cancel()
                publisher.cancel()
                await asyncio.gather(runner, publisher, return_exceptions=True)
        await ws.close()

    async def test_app_broadcast_blocked_beyond_8_seconds_does_not_stop_renewal(self):
        await self.exercise_blocked_delivery('broadcast', 10)

    async def test_waiting_for_expired_command_delivery_does_not_stop_renewal(self):
        await self.exercise_blocked_delivery('expire', 3)

    async def test_failed_send_is_recorded_and_next_attempt_can_succeed(self):
        class Gateway:
            closed = False
            fail = True
            def __init__(self): self.messages = []
            async def send_json(self, value):
                if self.fail: raise TimeoutError()
                self.messages.append(value)
        socket = Gateway()
        self.hub.gateway = socket
        self.hub.gateway_state = self.frame()
        self.hub.last_gateway = time.monotonic()
        await self.hub.control_heartbeat()
        self.assertEqual(self.hub.control_send_failures, 1)
        self.assertEqual(self.hub.control_last_error, 'TimeoutError')
        self.assertEqual(self.hub.control_send_count, 0)
        socket.fail = False
        await self.hub.control_heartbeat()
        self.assertEqual(self.hub.control_send_count, 1)
        self.assertEqual(self.hub.control_sequence, 1)
        self.assertEqual(self.hub.control_last_error, '')
        self.assertEqual(socket.messages[0]['heartbeat_seq'], 1)
        self.hub.gateway = None

    async def test_stale_gateway_cannot_receive_permission_even_with_valid_face(self):
        class Gateway:
            closed = False
            def __init__(self): self.messages = []
            async def send_json(self, value): self.messages.append(value)
        socket = Gateway()
        self.hub.gateway = socket
        self.hub.gateway_state = self.frame()
        self.hub.last_gateway = time.monotonic() - 4.1
        self.hub.accept_session(dict(authorized=True, session_id='face_new', user_id='2',
                                     expires_at=time.time() + 1200))
        self.assertTrue(self.hub.valid())
        await self.hub.control_heartbeat()
        self.assertEqual(socket.messages, [])
        self.hub.gateway = None

    async def test_received_diagnostic_is_optional_and_not_an_authorization_source(self):
        self.hub.gateway_state['control_heartbeat_rx'] = 'invalid'
        self.assertEqual(self.hub.heartbeat_diagnostics()['received'], {})
        self.hub.gateway_state['control_heartbeat_rx'] = dict(sequence=17, age_ms=300, queue_dropped=0)
        diagnostic = self.hub.heartbeat_diagnostics()
        self.assertEqual(diagnostic['received']['sequence'], 17)
        self.assertFalse(self.hub.manual_ready())

    async def test_connection_cli_reads_compact_state_without_exposing_api_key(self):
        root = Path(self.temp.name)
        server = root / 'backend/server'
        server.mkdir(parents=True)
        cfg = dict(self.cfg, http_port=self.client.server.port)
        (server / 'config.json').write_text(json.dumps(cfg))
        script = Path(__file__).resolve().parents[2] / 'tools/test_online_music.py'
        process = await asyncio.create_subprocess_exec(sys.executable, str(script), '--project', str(root),
            '--connection', stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await process.communicate()
        self.assertEqual(process.returncode, 0, (out + err).decode())
        self.assertNotIn(cfg['api_key'], out.decode())
        value = json.loads(out.decode().split('\n', 1)[1])
        self.assertEqual(set(value), {'face_session', 'control', 'lan', 'online_music', 'devkit'})
        self.assertIn('control_heartbeat', value['lan'])
        self.assertFalse(value['control']['ready'])
