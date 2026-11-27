"""Exercise actual gateway WebSocket parsing, including pre-JSON rejection."""
import asyncio
import base64
import json
import os
import struct
import unittest
from unittest.mock import patch

from aiohttp import WSMsgType
import test_gateway_recovery as recovery


class GatewayFrameTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = recovery.GatewayRecoveryTests.asyncSetUp
    asyncTearDown = recovery.GatewayRecoveryTests.asyncTearDown
    connect = recovery.GatewayRecoveryTests.connect
    wait_cleanup = recovery.GatewayRecoveryTests.wait_cleanup
    frame = recovery.GatewayRecoveryTests.frame

    def large_snapshot(self):
        # A valid JSON snapshot with realistic nested telemetry plus future
        # metadata headroom. This is a synthetic limit regression, not a
        # measurement of the user's S3 snapshot.
        value = self.frame()
        value.update(rgb_separate_control_supported=True, rgb_control_version=2)
        value['telemetry'].update(
            rgb=dict(ready=True, enabled=True, color='#A8E6CF', brightness=60,
                     effect='fade_in', duration_ms=8000),
            cct=dict(on=True, remaining_ms=300000), temperature=30.7, humidity=69)
        value['diagnostic_extension'] = 'Đèn cá nhân hóa / nhạc trực tuyến; ' * 120
        raw = json.dumps(value, ensure_ascii=False, separators=(',', ':'))
        self.assertGreater(len(raw.encode()), 4096)
        self.assertLess(len(raw.encode()), 16384)
        return raw

    async def test_valid_large_snapshot_keeps_connection_and_renews_control(self):
        ws = await self.connect()
        raw = self.large_snapshot()
        for _ in range(8):
            await ws.send_str(raw)
            await asyncio.sleep(.1)
        self.assertTrue(self.hub.manual_ready())
        self.assertTrue(self.hub.online())
        await self.hub.control_heartbeat()
        lease = await ws.receive_json(timeout=1)
        self.assertEqual(lease['type'], 'control_lease')
        self.assertEqual(lease['lease_ms'], 6000)
        self.assertEqual(lease['session_id'], self.hub.control_id)
        await ws.close()
        await self.wait_cleanup()
        diag = self.hub.gateway_diagnostics
        self.assertEqual(diag['snapshots'], 8)
        self.assertEqual(diag['peak_message_bytes'], len(raw.encode()))
        self.assertEqual(diag['error_detail'], '')

    async def test_old_4k_limit_reproduces_error_before_first_json(self):
        with patch('lan_hub.GATEWAY_MAX_MESSAGE_BYTES', 4096):
            ws = await self.connect()
            await ws.send_str(self.large_snapshot())
            close = await ws.receive(timeout=2)
            self.assertEqual(close.type, WSMsgType.CLOSE)
            self.assertEqual(close.data, 1009)
            await self.wait_cleanup()
        diag = self.hub.gateway_diagnostics
        self.assertEqual(diag['messages'], 0)
        self.assertEqual(diag['snapshots'], 0)
        self.assertEqual(diag['websocket_error_code'], 1009)
        self.assertEqual(diag['reason'], 'message_too_large')
        self.assertIn('exceeds limit', diag['error_detail'])

    async def raw_error(self, payload, first_byte=0x81):
        # Use a real TCP handshake so malformed frames do not rely on private
        # aiohttp client internals. Drop TCP after reading the server close,
        # reproducing devices that never echo a close control frame.
        server = self.client.server
        reader, writer = await asyncio.open_connection(server.host, server.port)
        key = base64.b64encode(os.urandom(16)).decode()
        headers = [f'GET /ws/gateway HTTP/1.1', f'Host: {server.host}:{server.port}',
                   'Upgrade: websocket', 'Connection: Upgrade',
                   f'Sec-WebSocket-Key: {key}', 'Sec-WebSocket-Version: 13']
        headers += [f'{k}: {v}' for k, v in self.headers.items()]
        writer.write(('\r\n'.join(headers) + '\r\n\r\n').encode())
        await writer.drain()
        try:
            response = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), 1)
            self.assertTrue(response.startswith(b'HTTP/1.1 101 '), response)
            mask = os.urandom(4)
            size = len(payload)
            header = (bytes([first_byte, 0x80 | size]) if size < 126 else
                      bytes([first_byte, 0xfe]) + struct.pack('!H', size))
            writer.write(header + mask + bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))
            await writer.drain()
            frame = await asyncio.wait_for(reader.readexactly(2), 1)
            self.assertEqual(frame[0] & 0x0f, 8)
            length = frame[1] & 0x7f
            data = await asyncio.wait_for(reader.readexactly(length), 1)
            close_code = struct.unpack('!H', data[:2])[0]
        finally:
            writer.close()
            await writer.wait_closed()
        await self.wait_cleanup()
        return close_code

    async def test_over_16k_retains_original_error_when_peer_drops_tcp(self):
        close_code = await self.raw_error(b'{' + b'x' * 17000 + b'}')
        self.assertEqual(close_code, 1009)
        diag = self.hub.gateway_diagnostics
        self.assertEqual(diag['close_code'], 1006)
        self.assertEqual(diag['websocket_error_code'], 1009)
        self.assertEqual(diag['reason'], 'message_too_large')
        self.assertEqual(diag['messages'], 0)
        self.assertEqual(diag['max_message_bytes'], 16384)
        self.assertIn('exceeds limit', diag['error_detail'])

    async def test_invalid_utf8_is_rejected_with_original_code(self):
        self.assertEqual(await self.raw_error(b'\xff'), 1007)
        diag = self.hub.gateway_diagnostics
        self.assertEqual(diag['websocket_error_code'], 1007)
        self.assertEqual(diag['reason'], 'invalid_utf8')
        self.assertEqual(diag['messages'], 0)
        self.assertIn('UTF-8', diag['error_detail'])

    async def test_invalid_reserved_bit_is_rejected_with_original_code(self):
        self.assertEqual(await self.raw_error(b'{}', first_byte=0xc1), 1002)
        diag = self.hub.gateway_diagnostics
        self.assertEqual(diag['websocket_error_code'], 1002)
        self.assertEqual(diag['reason'], 'websocket_protocol_error')
        self.assertEqual(diag['messages'], 0)
        self.assertIn('reserved bits', diag['error_detail'])

    async def test_malformed_json_is_still_rejected_after_frame_parsing(self):
        ws = await self.connect()
        await ws.send_str('{invalid')
        self.assertEqual((await ws.receive(timeout=2)).data, 1008)
        await self.wait_cleanup()
        diag = self.hub.gateway_diagnostics
        self.assertEqual(diag['reason'], 'invalid_gateway_message')
        self.assertEqual(diag['messages'], 1)
        self.assertIsNone(diag['websocket_error_code'])


if __name__ == '__main__':
    unittest.main()
