import asyncio
from contextlib import asynccontextmanager
import io
import json
from pathlib import Path
import shutil
import struct
import subprocess
import tempfile
import time
from unittest import mock
import unittest

from aiohttp.test_utils import TestClient, TestServer
from test_system import FakeStore, config
from face_bridge import Bridge, Outbox, create_app
import online_music as music

TRACK = 'zing_' + 'a' * 20
URL = 'https://test.zmdcdn.me/song.mp3'


class Gateway:
    def __init__(self):
        self.closed, self.messages = False, []
    async def send_json(self, value, **kwargs):
        self.messages.append(value)
    async def close(self, **kwargs):
        self.closed = True


class Provider:
    def __init__(self):
        self.tracks = {TRACK: {'id': TRACK, 'zing_id': 'ABCDEFGH', 'title': 'Hoa Nở Không Màu',
            'artist': 'Hoài Lâm', 'album': 'Test', 'duration_seconds': 1, 'url': URL}}
    async def resolve(self, query, artist='', **kwargs):
        return dict(self.tracks[TRACK])
    async def streaming(self, ident):
        return URL
    async def artwork(self, track, size):
        return bytes([0xf8, 0]) * (size * size)


class OnlineMusicTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        try:
            cls.ffmpeg = music.ffmpeg_executable()
        except music.DemoError:
            raise unittest.SkipTest('Real FFmpeg is required for the transcoder tests.')
        result = subprocess.run([cls.ffmpeg, '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
            '-i', 'sine=frequency=440:sample_rate=44100:duration=0.6', '-ac', '2', '-f', 'mp3', 'pipe:1'],
            check=True, capture_output=True)
        cls.mp3 = result.stdout

    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.cfg = config()
        self.cfg['gateway_key'] = 'gateway_' + 'x' * 40
        self.store = FakeStore()
        self.store.values['session'] = {'authorized': True, 'session_id': 'face_test', 'user_id': '2',
                                       'expires_at': time.time() + 1200}
        self.bridge = Bridge(self.cfg, Outbox(self.root / 'events.sqlite3'), self.store)
        app = create_app(self.bridge)
        # Retrieve the actual installed handler owner; exercise the production app/auth middleware.
        self.music = next(r.handler.__self__ for r in app.router.routes()
                          if r.method == 'POST' and r.resource.canonical == '/music/resolve')
        self.music.cache_dir = self.root / 'cache'
        self.client = TestClient(TestServer(app))
        await self.client.start_server()
        # Own session/lease snapshots explicitly in this endpoint fixture.
        # The background Firestore verifier is exercised by the existing system tests.
        await self.bridge.hub.stop(app)
        self.music.provider = Provider()
        self.hub = self.bridge.hub
        self.gateway = Gateway()
        self.hub.gateway = self.gateway
        self.hub.last_gateway = time.monotonic()
        self.hub.accept_session({'authorized': True, 'session_id': 'face_test', 'user_id': '2',
                                 'expires_at': time.time() + 1200})
        self.hub.gateway_state = {'manual_control_supported': True, 'online_music_supported': True,
            'control_id': self.hub.control_id, 'manual_session_valid': True,
            'telemetry': {'manual_authorized': True, 'manual_session_id': self.hub.control_id,
                          'devkit_online': True}, 'online_music': {'phase': 'stopped', 'supported': True, 'configured': True, 'control_protocol': 2, 'volume': 40}}
        self.headers = {'X-Gateway-Key': self.cfg['gateway_key'], 'X-Room-Id': self.cfg['room_id']}
        self.api_headers = {'X-API-Key': self.cfg['api_key']}
        async def download(url, destination):
            self.assertEqual(url, URL)
            Path(destination).write_bytes(self.mp3)
        self.download = mock.patch.object(self.music, 'download', side_effect=download)
        self.download.start()
        self.ffmpeg_patch = mock.patch.object(music, 'ffmpeg_executable', return_value=self.ffmpeg)
        self.ffmpeg_patch.start()

    async def asyncTearDown(self):
        self.download.stop()
        self.ffmpeg_patch.stop()
        await self.client.close()
        self.bridge.outbox.db.close()
        self.tmp.cleanup()

    async def resolve(self, mode='face'):
        response = await self.client.post('/music/resolve', headers=self.headers,
                    json={'query': 'Hoa Nở Không Màu', 'artist': 'Hoài Lâm', 'authority': mode})
        self.assertEqual(response.status, 200, await response.text())
        return await response.json()

    async def test_gateway_auth_and_room_are_required(self):
        response = await self.client.post('/music/resolve', json={'query': 'test'})
        self.assertEqual(response.status, 401)
        response = await self.client.get('/music/health', headers={**self.headers, 'X-Room-Id': 'other'})
        self.assertEqual(response.status, 401)

    async def test_face_is_required_for_voice_resolution(self):
        self.hub.session['authorized'] = False
        self.store.values['session']['authorized'] = False
        response = await self.client.post('/music/resolve', headers=self.headers, json={'query': 'test'})
        self.assertEqual(response.status, 403)
        self.assertEqual((await response.json())['error'], 'FACE_REQUIRED')

    async def test_real_transcode_and_packet_stream(self):
        value = await self.resolve()
        self.assertEqual(value['title'], 'Hoa Nở Không Màu')
        response = await self.client.get(value['stream_path'], headers={**self.headers,
                                               'X-Playback-Token': value['playback_token']})
        self.assertEqual(response.status, 200)
        raw = await response.read()
        self.assertEqual(raw[:12], music.STREAM_HEADER)
        self.assertEqual(raw[-2:], b'\0\0')
        pos, count = 12, 0
        while pos < len(raw) - 2:
            size = struct.unpack_from('!H', raw, pos)[0]
            self.assertGreater(size, 0)
            self.assertLessEqual(size, 2048)
            self.assertEqual(music.opus_duration(raw[pos + 2:pos + 2 + size]), 60)
            pos += 2 + size
            count += 1
        self.assertEqual(pos, len(raw) - 2)
        self.assertEqual(value['duration_ms'], count * 60)

    async def test_resume_skips_complete_frames_and_keeps_header(self):
        value = await self.resolve()
        headers = {**self.headers, 'X-Playback-Token': value['playback_token']}
        full = await (await self.client.get(value['stream_path'], headers=headers)).read()
        resumed = await (await self.client.get(value['stream_path'] + '?start_ms=125', headers=headers)).read()
        first = struct.unpack_from('!H', full, 12)[0]
        second_pos = 12 + 2 + first
        second = struct.unpack_from('!H', full, second_pos)[0]
        self.assertEqual(resumed, music.STREAM_HEADER + full[second_pos + 2 + second:])

    async def test_ticket_is_bound_to_the_committed_face_session(self):
        value = await self.resolve()
        self.hub.session['session_id'] = 'another_user_session'
        self.store.values['session']['session_id'] = 'another_user_session'
        response = await self.client.get(value['stream_path'], headers={**self.headers,
                                               'X-Playback-Token': value['playback_token']})
        self.assertEqual(response.status, 403)

    async def test_captured_session_must_match_before_search(self):
        with mock.patch.object(self.music.provider, 'resolve', new_callable=mock.AsyncMock) as resolve:
            response = await self.client.post('/music/resolve', headers=self.headers,
                json={'query': 'test', 'authority': 'face', 'session_id': 'an_old_face_session'})
            self.assertEqual(response.status, 403)
            self.assertEqual((await response.json())['error'], 'SESSION_CHANGED')
            resolve.assert_not_awaited()

    async def test_expired_ticket_and_missing_ticket_rejected(self):
        value = await self.resolve()
        response = await self.client.get(value['stream_path'], headers=self.headers)
        self.assertEqual(response.status, 403)
        self.music.tickets[value['playback_token']].expires = time.monotonic() - 1
        response = await self.client.get(value['stream_path'], headers={**self.headers,
                                               'X-Playback-Token': value['playback_token']})
        self.assertEqual(response.status, 403)

    async def test_manual_control_does_not_require_face_but_does_require_lease(self):
        self.hub.session['authorized'] = False
        response = await self.client.post('/api/online-music/command', headers=self.api_headers,
            json={'action': 'play', 'query': 'Hoa Nở Không Màu'})
        self.assertEqual(response.status, 202)
        self.assertEqual(self.gateway.messages[-1]['authority'], 'manual')
        self.assertEqual(self.gateway.messages[-1]['type'], 'online_music')
        self.hub.gateway_state['manual_session_valid'] = False
        response = await self.client.post('/api/online-music/command', headers=self.api_headers,
                                         json={'action': 'stop'})
        self.assertEqual(response.status, 403)

    async def test_command_api_key_and_updated_firmware_are_required(self):
        response = await self.client.post('/api/online-music/command', json={'action': 'stop'})
        self.assertEqual(response.status, 401)
        self.hub.gateway_state['online_music_supported'] = False
        response = await self.client.post('/api/online-music/command', headers=self.api_headers,
                                         json={'action': 'play', 'query': 'test'})
        self.assertEqual(response.status, 409)

    async def test_invalid_volume_and_action_rejected(self):
        for body in [{'action': 'volume', 'volume': 101}, {'action': 'volume', 'volume': True},
                     {'action': 'reset'}, {'action': 'play', 'query': ''}]:
            response = await self.client.post('/api/online-music/command', headers=self.api_headers, json=body)
            self.assertEqual(response.status, 400)

    async def test_cache_reuse_does_not_download_twice(self):
        await self.resolve()
        await self.resolve()
        self.assertEqual(self.music.download.call_count, 1)

    async def test_cdns_are_checked_before_fetching(self):
        self.download.stop()
        for url in ['http://127.0.0.1/secrets', 'https://zmdcdn.me.attacker.invalid/song.mp3',
                    'file:///etc/passwd']:
            with self.assertRaises(music.DemoError):
                await self.music.download(url, self.root / 'should_not_exist')
        self.assertFalse((self.root / 'should_not_exist').exists())
        self.download.start()

    async def test_real_cache_validation_rejects_truncation(self):
        await self.resolve()
        path = self.music.cache[TRACK][0]
        raw = path.read_bytes()
        path.write_bytes(raw[:-1])
        with self.assertRaises(ValueError):
            list(music.opus_packets(path))

    async def test_cover_dimensions_and_permissions(self):
        value = await self.resolve()
        response = await self.client.get(value['cover_path'], headers={**self.headers,
                                               'X-Playback-Token': value['playback_token']})
        self.assertEqual(len(await response.read()), 96 * 96 * 2)
        response = await self.client.get(value['cover_path'], headers=self.headers)
        self.assertEqual(response.status, 403)

    async def test_transcoder_missing_does_not_break_main_server(self):
        with mock.patch.object(music, 'ffmpeg_executable', side_effect=music.DemoError('MISSING', 'missing', 503)):
            response = await self.client.get('/music/health', headers=self.headers)
            self.assertFalse((await response.json())['transcoder_available'])
        response = await self.client.get('/api/health', headers=self.api_headers)
        self.assertEqual(response.status, 200)

    async def test_state_has_actual_gateway_status(self):
        self.hub.gateway_state['online_music'] = {'phase': 'paused', 'position_ms': 6000}
        response = await self.client.get('/api/online-music/state', headers=self.api_headers)
        self.assertEqual((await response.json())['online_music']['position_ms'], 6000)

    async def test_manual_stream_resume_survives_transient_telemetry_blip_when_control_id_unchanged(self):
        value = await self.resolve(mode='manual')
        headers = {**self.headers, 'X-Playback-Token': value['playback_token']}
        # Simulate a momentary WebSocket/UART telemetry blip while control_id is still valid.
        self.hub.gateway_state['manual_session_valid'] = False
        response = await self.client.get(value['stream_path'] + '?start_ms=120', headers=headers)
        self.assertEqual(response.status, 200)
        raw = await response.read()
        self.assertEqual(raw[:12], music.STREAM_HEADER)
        self.assertEqual(raw[-2:], b'\0\0')


if __name__ == '__main__':
    unittest.main(verbosity=2)
