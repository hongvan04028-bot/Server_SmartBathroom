"""Real local WebSocket tests for silent bridges and reconnect, without cloud I/O."""
import asyncio
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from aiohttp import WSMsgType, WSServerHandshakeError
from aiohttp.test_utils import TestClient, TestServer
from face_bridge import Bridge, Outbox, create_app
from test_system import FakeStore, config


class GatewayRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.cfg = config()
        self.cfg['gateway_key'] = 'g' * 40
        self.bridge = Bridge(self.cfg, Outbox(Path(self.temp.name) / 'state.sqlite'), FakeStore())
        app = create_app(self.bridge)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()
        self.hub = self.bridge.hub
        await self.hub.stop(app)
        self.timeout = patch('lan_hub.GATEWAY_SNAPSHOT_TIMEOUT', 0.3)
        self.timeout.start()
        self.headers = {'X-Gateway-Key': self.cfg['gateway_key'], 'X-Room-Id': self.cfg['room_id']}

    async def asyncTearDown(self):
        await self.client.close()
        self.timeout.stop()
        self.bridge.outbox.db.close()
        self.temp.cleanup()

    async def connect(self):
        return await self.client.ws_connect('/ws/gateway', headers=self.headers)

    async def wait_cleanup(self):
        for _ in range(100):
            if self.hub.gateway is None:
                return
            await asyncio.sleep(.01)
        self.fail('Gateway slot was not released')

    def frame(self):
        return dict(type='snapshot', manual_control_supported=True, control_id=self.hub.control_id,
                    manual_session_valid=True, session_valid=False,
                    telemetry=dict(devkit_online=True, manual_authorized=True,
                                   manual_session_id=self.hub.control_id))

    async def test_connection_without_first_snapshot_is_closed_and_slot_reopens(self):
        ws = await self.connect()
        self.assertFalse(self.hub.online())
        msg = await ws.receive(timeout=2)
        self.assertEqual(msg.type, WSMsgType.CLOSE)
        self.assertEqual(msg.data, 1001)
        await self.wait_cleanup()
        self.assertEqual(self.hub.gateway_diagnostics['reason'], 'snapshot_timeout')
        self.assertEqual(self.hub.gateway_diagnostics['snapshots'], 0)
        replacement = await self.connect()
        await replacement.send_json(self.frame())
        for _ in range(50):
            if self.hub.manual_ready():
                break
            await asyncio.sleep(.01)
        self.assertTrue(self.hub.manual_ready())
        await replacement.close()

    async def test_snapshots_keep_connection_alive_and_stopping_them_closes_it(self):
        ws = await self.connect()
        # Longer than the shortened watchdog lifetime, with regular snapshots.
        for _ in range(8):
            await ws.send_json(self.frame())
            await asyncio.sleep(.1)
        self.assertTrue(self.hub.online())
        self.assertTrue(self.hub.manual_ready())
        msg = await ws.receive(timeout=2)
        self.assertEqual(msg.type, WSMsgType.CLOSE)
        await self.wait_cleanup()
        self.assertEqual(self.hub.gateway_diagnostics['snapshots'], 8)
        self.assertEqual(self.hub.gateway_diagnostics['reason'], 'snapshot_timeout')
        state = self.hub.snapshot()
        self.assertFalse(state['control']['ready'])
        self.assertEqual(state['lan']['last_disconnect']['reason'], 'snapshot_timeout')

    async def test_non_snapshot_messages_do_not_keep_a_dead_bridge_alive(self):
        ws = await self.connect()
        await ws.send_json({'type': 'keepalive'})
        await ws.send_json({'type': 'result', 'result': {'id': 'unknown'}})
        msg = await ws.receive(timeout=2)
        self.assertEqual(msg.type, WSMsgType.CLOSE)
        await self.wait_cleanup()
        self.assertEqual(self.hub.gateway_diagnostics['messages'], 2)
        self.assertEqual(self.hub.gateway_diagnostics['snapshots'], 0)

    async def test_reconnect_never_resends_an_unconfirmed_actuator_command(self):
        ws = await self.connect()
        await ws.send_json(self.frame())
        for _ in range(50):
            if self.hub.manual_ready():
                break
            await asyncio.sleep(.01)
        result = await self.hub.submit(dict(device='fan', state='on', authority='manual'))
        command = await ws.receive_json(timeout=1)
        self.assertEqual(command['type'], 'command')
        self.assertEqual((await ws.receive(timeout=2)).type, WSMsgType.CLOSE)
        await self.wait_cleanup()
        self.assertEqual(self.hub.get_result(result['command_id'])['reason'], 'LAN_DISCONNECTED')
        replacement = await self.connect()
        await replacement.send_json(self.frame())
        with self.assertRaises(asyncio.TimeoutError):
            await replacement.receive(timeout=.1)
        self.assertEqual(self.hub.get_result(result['command_id'])['status'], 'uncertain')
        await replacement.close()

    async def test_healthy_gateway_cannot_be_replaced_by_a_second_connection(self):
        ws = await self.connect()
        with self.assertRaises(WSServerHandshakeError) as rejected:
            await self.connect()
        self.assertEqual(rejected.exception.status, 409)
        await ws.close()
        await self.wait_cleanup()
        self.assertEqual(self.hub.gateway_diagnostics['reason'], 'socket_closed')

    async def test_invalid_frame_is_rejected_instead_of_extending_liveness(self):
        ws = await self.connect()
        await ws.send_json({'type': 'snapshot', 'telemetry': 'bad'})
        msg = await ws.receive(timeout=1)
        self.assertEqual(msg.type, WSMsgType.CLOSE)
        self.assertEqual(msg.data, 1008)
        await self.wait_cleanup()

    async def test_diagnostics_health_transitions_and_error_persistence(self):
        ws = await self.connect()
        initial_frame = dict(
            type='snapshot',
            manual_control_supported=True,
            control_id='',
            manual_session_valid=False,
            session_valid=False,
            telemetry=dict(devkit_online=True, manual_authorized=False, gateway_boot=0x12345678),
            diagnostics=dict(
                state='RECOVERING',
                error_code='SB_LAN_INVALID_FRAME',
                detail='utf8 err at byte 42',
                latest_seq=1,
                events=[dict(
                    seq=1,
                    error_code='SB_LAN_INVALID_FRAME',
                    state='RECOVERING',
                    source='lan_socket',
                    detail='utf8 err at byte 42',
                    action='drop_frame_and_reconnect',
                    detected_ms=1000,
                    recovered_ms=0,
                    attempts=1,
                    recovered=False,
                )],
            ),
        )
        await ws.send_json(initial_frame)
        lease = await ws.receive_json(timeout=1)
        self.assertEqual(lease['type'], 'control_lease')
        self.assertEqual(lease['session_id'], self.hub.control_id)
        self.assertEqual(lease['diag_ack_seq'], 1)

        snap_recovering = self.hub.snapshot()
        self.assertEqual(snap_recovering['system_health']['status'], 'recovering')
        self.assertEqual(snap_recovering['system_health']['message'], 'hệ thống đang xử lý')

        await ws.close()
        await self.wait_cleanup()
        snap_offline = self.hub.snapshot()
        self.assertEqual(snap_offline['system_health']['status'], 'fault')
        self.assertEqual(snap_offline['system_health']['message'], 'hệ thống đang gặp lỗi')
        self.assertEqual(snap_offline['telemetry'], {})
        self.assertTrue(snap_offline['last_known_telemetry'].get('stale'))

        ws2 = await self.connect()
        await ws2.send_json(self.frame())
        for _ in range(50):
            if self.hub.manual_ready():
                break
            await asyncio.sleep(.01)
        snap_recovered = self.hub.snapshot()
        self.assertEqual(snap_recovered['system_health']['status'], 'recovered')
        self.assertEqual(snap_recovered['system_health']['message'], 'đã kết nối lại')

        row = self.hub.db.execute(
            "SELECT payload FROM system_errors WHERE id=?", ('s3_12345678_1',)
        ).fetchone()
        self.assertIsNotNone(row)
        await ws2.close()

    async def test_isolated_uart_utf8_warning_does_not_trigger_system_fault(self):
        ws = await self.connect()
        frame = self.frame()
        frame['telemetry']['gateway_boot'] = 0xAABBCCDD
        frame['diagnostics'] = dict(
            state='HEALTHY',
            error_code='NONE',
            severity='INFO',
            latest_seq=1,
            events=[dict(
                seq=1,
                error_code='SB_UART_INVALID_UTF8',
                severity='WARNING',
                state='HEALTHY',
                source='bath_uart',
                detail='UART frame invalid UTF-8 at offset=400 len=456 count_30s=1',
                action='drop_isolated_corrupt_uart_line',
                detected_ms=2000,
                recovered_ms=2000,
                attempts=1,
                recovered=True,
            )],
        )
        await ws.send_json(frame)
        lease = await ws.receive_json(timeout=1)
        self.assertEqual(lease['diag_ack_seq'], 1)
        snap = self.hub.snapshot()
        self.assertEqual(snap['system_health']['status'], 'healthy')
        self.assertIsNotNone(snap['system_health']['warning'])
        self.assertEqual(snap['system_health']['warning']['error_code'], 'SB_UART_INVALID_UTF8')
        await ws.close()

    async def test_consecutive_rgb_commands_coalesce_without_409_conflict(self):
        ws = await self.connect()
        frame = self.frame()
        frame['lighting_control_supported'] = True
        frame['lighting_effects_supported'] = True
        frame['rgb_separate_control_supported'] = True
        frame['rgb_color_modes_supported'] = True
        frame['rgb_control_version'] = 2
        frame['telemetry']['rgb_control_version'] = 2
        frame['telemetry']['rgb_separate_control'] = True
        frame['telemetry']['rgb'] = dict(
            supported=True, ready=True, color_modes_version=1,
            state='on', color='#B8E4D8', brightness=50, effect='solid', duration_ms=0
        )
        await ws.send_json(frame)
        for _ in range(50):
            if self.hub.manual_ready() and self.hub.rgb_capable():
                break
            await asyncio.sleep(.01)
        r1 = await self.hub.submit(dict(
            device='rgb', state='on', authority='manual',
            lighting=dict(color='#A9CFF0', brightness=82, effect='solid', duration_ms=0)
        ))
        cmd1 = await ws.receive_json(timeout=1)
        self.assertEqual(cmd1['type'], 'command')
        r2 = await self.hub.submit(dict(
            device='rgb', state='on', authority='manual',
            lighting=dict(color='#FFD1A8', brightness=90, effect='solid', duration_ms=0)
        ))
        cmd2 = await ws.receive_json(timeout=1)
        self.assertEqual(cmd2['type'], 'command')
        self.assertEqual(cmd2['lighting']['color'], '#FFD1A8')
        self.assertEqual(self.hub.get_result(r1['command_id'])['status'], 'applied')
        self.assertEqual(self.hub.get_result(r1['command_id'])['reason'], 'COALESCED_RGB')
        self.assertEqual(self.hub.get_result(r2['command_id'])['status'], 'queued')
        await ws.close()



