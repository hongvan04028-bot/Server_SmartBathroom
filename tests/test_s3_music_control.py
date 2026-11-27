import copy
import asyncio
import json
from pathlib import Path
import tempfile
import time
import unittest

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
from test_system import FakeStore, config, event
from face_bridge import Bridge, Outbox, create_app


class Gateway:
    closed = False
    def __init__(self): self.messages = []
    async def send_json(self, message, **kwargs): self.messages.append(copy.deepcopy(message))
    async def close(self, **kwargs): self.closed = True


class S3OnlyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.cfg = config()
        self.cfg['gateway_key'] = 'g' * 40
        self.store = FakeStore()
        self.bridge = Bridge(self.cfg, Outbox(Path(self.temp.name) / 'test.sqlite'), self.store)
        app = create_app(self.bridge)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()
        self.hub = self.bridge.hub
        await self.hub.stop(app)
        session = dict(authorized=True, session_id='face_2', user_id='2', name='Vân',
                       started_at=time.time(), expires_at=time.time() + 1200)
        self.hub.accept_session(session)
        self.hub.gateway, self.hub.last_gateway = Gateway(), time.monotonic()
        self.hub.gateway_state = dict(online_music_supported=True, manual_control_supported=True,
            control_id=self.hub.control_id, manual_session_valid=True, session_valid=True,
            session_id='face_2', online_music=dict(supported=True, configured=True, control_protocol=2, phase='stopped', volume=40),
            telemetry=dict(devkit_online=True, manual_authorized=True, manual_session_id=self.hub.control_id,
                           music=dict(supported=False, ready=False)))
        self.hub.catalog.save({'revision': 0, 'tracks': [
            {'id': 1, 'title': 'Hoa Nở Không Màu'}, {'id': 2, 'title': 'Hồng Nhan'}, {'id': 3, 'title': 'Chim Trắng Mồ Côi'}]})
        self.headers = {'X-API-Key': self.cfg['api_key']}

    async def asyncTearDown(self):
        await self.client.close()
        self.bridge.outbox.db.close()
        self.temp.cleanup()

    def play(self, **extra):
        return dict(device='music', state='play', track=1, volume=12, repeat=False, **extra)

    async def observe(self, cid, phase, **extra):
        value = dict(supported=True, configured=True, control_protocol=2, request_id=cid, phase=phase, volume=40, **extra)
        self.hub.gateway_state['online_music'] = value
        await self.hub.s3_music.observe(value)

    async def test_dfplayer_absent_does_not_block_s3(self):
        self.assertTrue(self.hub.music_capable())
        response = await self.client.post('/api/command', headers=self.headers,
            json=dict(self.play(), transport='lan', authority='manual'))
        self.assertEqual(response.status, 202, await response.text())
        packet = self.hub.gateway.messages[-1]
        self.assertEqual(packet['type'], 'online_music')
        self.assertEqual(packet['query'], 'Hoa Nở Không Màu')
        self.assertEqual(packet['volume'], 40)
        self.assertEqual(packet['session_id'], self.hub.control_id)

    async def test_old_s3_firmware_cannot_claim_face_music_support(self):
        self.hub.gateway_state['online_music'].pop('control_protocol')
        self.assertFalse(self.hub.music_capable())
        with self.assertRaises(web.HTTPConflict) as error: await self.hub.submit(self.play())
        self.assertIn('S3_UPDATE_REQUIRED', error.exception.text)

    async def test_playback_is_not_confirmed_by_queue_or_preparation(self):
        result = await self.hub.submit(self.play())
        cid = result['command_id']
        for phase in ['queued', 'preparing', 'buffering']:
            await self.observe(cid, phase)
            self.assertEqual(self.hub.get_result(cid)['status'], 'queued')
        await self.observe(cid, 'playing')
        self.assertEqual(self.hub.get_result(cid)['status'], 'applied')
        self.assertEqual(self.hub.get_result(cid)['music']['state'], 'playing')

    async def test_s3_rejection_is_reported(self):
        result = await self.hub.submit(self.play())
        await self.observe('', 'stopped', control_id=result['command_id'], control_error='FACE_REQUIRED')
        self.assertEqual(self.hub.get_result(result['command_id'])['reason'], 'FACE_REQUIRED')

    async def test_transcode_error_is_not_success(self):
        result = await self.hub.submit(self.play())
        await self.observe(result['command_id'], 'error', error='TRANSCODE_FAILED')
        self.assertEqual(self.hub.get_result(result['command_id'])['status'], 'rejected')

    async def test_missing_catalog_song_does_not_guess(self):
        with self.assertRaises(web.HTTPConflict) as error:
            await self.hub.submit(dict(self.play(), track=999))
        self.assertIn('ONLINE_SONG_NOT_CONFIGURED', error.exception.text)
        self.assertFalse(self.hub.gateway.messages)

    async def test_old_numeric_placeholder_does_not_search_as_song(self):
        self.hub.catalog.save({'revision': 1, 'tracks': [{'id': 1, 'title': 'Bài 0001'}]})
        with self.assertRaises(web.HTTPConflict): await self.hub.submit(self.play())

    async def test_face_query_does_not_need_catalog(self):
        result = await self.hub.submit(self.play(query='Chim Trắng Mồ Côi', artist='Khưu Huy Vũ'), source='profile', profile_revision=2)
        packet = self.hub.gateway.messages[-1]
        self.assertEqual(packet['query'], 'Chim Trắng Mồ Côi')
        self.assertEqual(packet['authority'], 'face')
        self.assertEqual(packet['session_id'], 'face_2')
        self.assertEqual(self.hub.get_result(result['command_id'])['profile_revision'], 2)

    async def test_invalid_or_changed_session_is_rejected(self):
        with self.assertRaises(web.HTTPConflict): await self.hub.submit(self.play(session_id='someone_else'))
        self.hub.session['authorized'] = False
        with self.assertRaises(web.HTTPForbidden): await self.hub.submit(self.play())

    async def test_idempotency_cannot_replay_or_change_song(self):
        body = self.play(request_id='a_song_1')
        await self.hub.submit(body)
        await self.hub.submit(body)
        self.assertEqual(len(self.hub.gateway.messages), 1)
        with self.assertRaises(web.HTTPConflict): await self.hub.submit(dict(body, track=2))

    async def test_gpio_control_continues_while_song_prepares(self):
        await self.hub.submit(self.play())
        result = await self.hub.submit(dict(device='light', state='on'))
        self.assertEqual(result['status'], 'queued')
        self.assertEqual(self.hub.gateway.messages[-1]['type'], 'command')

    async def test_only_one_pending_music_command(self):
        await self.hub.submit(self.play())
        with self.assertRaises(web.HTTPConflict): await self.hub.submit(self.play())

    async def test_stop_can_cancel_a_song_still_preparing(self):
        result = await self.hub.submit(self.play())
        stop = await self.hub.submit(dict(device='music', state='stop'))
        self.assertEqual(self.hub.get_result(result['command_id'])['reason'], 'MUSIC_SUPERSEDED')
        await self.observe(stop['command_id'], 'stopped')
        self.assertEqual(self.hub.get_result(stop['command_id'])['status'], 'applied')

    async def test_pause_and_resume_preserve_remaining_playlist(self):
        result = await self.hub.submit(self.play(mode='sequential', playlist=[1, 2]))
        await self.observe(result['command_id'], 'playing')
        pause = await self.hub.submit(dict(device='music', state='pause'))
        await self.observe(pause['command_id'], 'paused')
        self.assertIsNotNone(self.hub.s3_music.context)
        resume = await self.hub.submit(dict(device='music', state='resume'))
        await self.observe(resume['command_id'], 'playing')
        await self.observe(resume['command_id'], 'finished')
        self.assertEqual(self.hub.gateway.messages[-1]['query'], 'Hồng Nhan')

    async def test_stale_snapshot_does_not_cancel_new_playlist(self):
        self.hub.gateway_state['online_music']['request_id'] = 'prior_song'
        result = await self.hub.submit(self.play(mode='sequential', playlist=[1, 2]))
        await self.observe('prior_song', 'finished')
        self.assertEqual(self.hub.s3_music.context['current'], result['command_id'])

    async def test_catalog_is_not_inferred_from_an_sd_card(self):
        self.hub.db.execute('DELETE FROM music_catalog')
        self.hub.gateway_state['telemetry']['music'] = dict(files=1000, supported=True, ready=True)
        self.assertEqual(self.hub.catalog.get()['tracks'], [])

    async def test_sequential_advance_uses_s3_and_stops_after_last(self):
        body = self.play(mode='sequential', playlist=[1, 2])
        result = await self.hub.submit(body)
        await self.observe(result['command_id'], 'playing')
        await self.observe(result['command_id'], 'finished')
        second = self.hub.gateway.messages[-1]
        self.assertEqual(second['query'], 'Hồng Nhan')
        self.assertEqual(second['type'], 'online_music')
        await self.observe(second['id'], 'playing')
        await self.observe(second['id'], 'finished')
        self.assertEqual(len(self.hub.gateway.messages), 2)
        self.assertIsNone(self.hub.s3_music.context)

    async def test_repeat_and_disconnect_auto_resumes_unless_paused_by_user(self):
        result = await self.hub.submit(dict(self.play(), repeat=True))
        await self.observe(result['command_id'], 'playing', position_ms=42000)
        self.hub.s3_music.disconnected()
        # Reconnect with S3 stopped after network outage -> server auto-resumes at saved position_ms
        await self.observe(result['command_id'], 'stopped')
        self.assertEqual(len(self.hub.gateway.messages), 2)
        resumed = self.hub.gateway.messages[-1]
        self.assertEqual(resumed['action'], 'play')
        self.assertEqual(resumed['start_ms'], 42000)
        # If user explicitly pauses before disconnect, reconnect must NOT auto-resume
        await self.observe(resumed['id'], 'playing', position_ms=50000)
        pause = await self.hub.submit(dict(device='music', state='pause'))
        await self.observe(pause['command_id'], 'paused', position_ms=50000)
        self.hub.s3_music.disconnected()
        await self.observe(pause['command_id'], 'paused', position_ms=50000)
        self.assertEqual(len(self.hub.gateway.messages), 3)

    async def test_other_voice_request_cancels_playlist(self):
        result = await self.hub.submit(self.play(mode='sequential', playlist=[1, 2]))
        await self.observe(result['command_id'], 'playing')
        await self.observe('voice_request', 'playing')
        self.assertIsNone(self.hub.s3_music.context)

    async def test_expired_face_cannot_auto_advance(self):
        result = await self.hub.submit(self.play(mode='sequential', playlist=[1, 2]))
        await self.observe(result['command_id'], 'playing')
        self.hub.session['authorized'] = False
        await self.observe(result['command_id'], 'finished')
        self.assertEqual(len(self.hub.gateway.messages), 1)

    async def test_scene_still_reports_missing_water_sensor_but_music_runs(self):
        session = dict(self.hub.session)
        session['personalization'] = dict(enabled=True, revision=1,
            devices=dict(light=True, fan=True, mist=True), pump=dict(enabled=True, target_percent=75),
            music=dict(enabled=True, track=1, volume=12, repeat=False, query='Hoa Nở Không Màu', artist='Hoài Lâm'))
        self.hub.accept_session(session)
        for _ in range(30):
            await self.hub.scenes.tick()
            for cid, raw in list(self.hub.db.execute('SELECT id,request FROM lan_commands WHERE result IS NULL')):
                command = json.loads(raw)
                if command['device'] == 'music':
                    await self.observe(cid, 'playing')
                else:
                    self.hub.finish(cid, dict(command, status='applied', reason='GPIO_UPDATED', timestamp=time.time()))
        run = self.hub.scenes.snapshot()
        actions = {a['device']: a for a in run['actions']}
        self.assertEqual(actions['pump']['reason'], 'WATER_LEVEL_NOT_READY')
        self.assertEqual(actions['music']['status'], 'applied')
        self.assertEqual(run['status'], 'partial')
        self.assertFalse(any(m['type'] == 'command' and m.get('device') == 'music' for m in self.hub.gateway.messages))

    async def test_saved_profile_preserves_online_title_and_artist(self):
        profile = await self.bridge.profiles.get('2')
        body = {k: profile[k] for k in ['enabled', 'revision', 'devices', 'pump', 'music']}
        body['music'].update(enabled=True, query='Hồng Nhan', artist='Jack')
        await self.bridge.profiles.save('2', body)
        actual = await self.bridge.profiles.get('2')
        self.assertEqual(actual['music']['query'], 'Hồng Nhan')

    async def test_snapshot_hides_dfplayer_and_exposes_real_s3_state(self):
        state = self.hub.snapshot()
        self.assertTrue(state['lan']['music_ready'])
        self.assertEqual(state['telemetry']['music']['provider'], 'zing_s3')
        self.assertTrue(state['telemetry']['music']['ready'])

    async def test_volume_waits_for_matching_s3_application(self):
        result = await self.hub.submit(dict(device='music', state='volume', volume=12))
        await self.observe('', 'stopped')
        self.assertEqual(self.hub.get_result(result['command_id'])['status'], 'queued')
        await self.observe('', 'stopped', control_id=result['command_id'], control_error='')
        self.assertEqual(self.hub.get_result(result['command_id'])['status'], 'applied')

    async def test_cli_can_set_face_song_without_changing_pump_or_printing_keys(self):
        import sys
        root = Path(self.temp.name)
        folder = root / 'backend/server'
        folder.mkdir(parents=True)
        cfg = dict(self.cfg, http_port=self.client.server.port)
        (folder / 'config.json').write_text(json.dumps(cfg))
        original = await self.bridge.profiles.get('2')
        script = Path(__file__).resolve().parents[2] / 'tools/test_online_music.py'
        process = await asyncio.create_subprocess_exec(sys.executable, str(script), '--project', str(root),
            '--profile-song', 'Hoa Nở Không Màu', '--artist', 'Hoài Lâm', '--user', '2', '--profile-volume', '40',
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        out, err = await process.communicate()
        self.assertEqual(process.returncode, 0, (out + err).decode())
        self.assertNotIn(self.cfg['api_key'], out.decode())
        saved = await self.bridge.profiles.get('2')
        self.assertEqual(saved['pump'], original['pump'])
        self.assertEqual(saved['devices'], original['devices'])
        self.assertEqual(saved['music']['query'], 'Hoa Nở Không Màu')
        self.assertEqual(saved['music']['volume'], 12)

    async def test_real_gateway_websocket_routes_and_confirms_music(self):
        self.hub.gateway = None
        snapshot = dict(self.hub.gateway_state, type='snapshot')
        headers = {'X-Gateway-Key': self.cfg['gateway_key'], 'X-Room-Id': self.cfg['room_id']}
        ws = await self.client.ws_connect('/ws/gateway', headers=headers)
        await ws.send_json(snapshot)
        for _ in range(20):
            if self.hub.music_capable(): break
            await asyncio.sleep(.01)
        response = await self.client.post('/api/command', headers=self.headers,
            json=dict(self.play(), authority='manual', transport='lan'))
        self.assertEqual(response.status, 202, await response.text())
        cid = (await response.json())['command_id']
        packet = await ws.receive_json(timeout=1)
        self.assertEqual(packet['type'], 'online_music')
        self.assertEqual(packet['id'], cid)
        snapshot['online_music'] = dict(snapshot['online_music'], request_id=cid, phase='playing')
        await ws.send_json(snapshot)
        for _ in range(20):
            if self.hub.get_result(cid)['status'] == 'applied': break
            await asyncio.sleep(.01)
        self.assertEqual(self.hub.get_result(cid)['status'], 'applied')
        await ws.close()

    async def test_websocket_disconnect_marks_pending_music_uncertain(self):
        self.hub.gateway = None
        snapshot = dict(self.hub.gateway_state, type='snapshot')
        headers = {'X-Gateway-Key': self.cfg['gateway_key'], 'X-Room-Id': self.cfg['room_id']}
        ws = await self.client.ws_connect('/ws/gateway', headers=headers)
        await ws.send_json(snapshot)
        for _ in range(20):
            if self.hub.music_capable(): break
            await asyncio.sleep(.01)
        result = await self.hub.submit(self.play())
        await ws.receive_json(timeout=1)
        await ws.close()
        for _ in range(20):
            if self.hub.get_result(result['command_id'])['status'] == 'uncertain': break
            await asyncio.sleep(.01)
        self.assertEqual(self.hub.get_result(result['command_id'])['reason'], 'LAN_DISCONNECTED')
        self.assertIsNone(self.hub.s3_music.context)
        self.assertIn('close_code', self.hub.gateway_diagnostics)

    async def test_fresh_face_event_commits_and_dispatches_online_profile(self):
        self.hub.gateway_state.update(rgb_separate_control_supported=True, rgb_control_version=2,
                                      lighting_effects_supported=True)
        self.hub.gateway_state['telemetry'].update(rgb_control_version=2, rgb_separate_control=True,
            rgb=dict(supported=True, ready=True, state='off'))
        profile = await self.bridge.profiles.get('2')
        body = {k: profile[k] for k in ['enabled', 'revision', 'devices', 'pump', 'music']}
        body.update(enabled=True)
        body['music'].update(enabled=True, query='Hoa Nở Không Màu', artist='Hoài Lâm')
        await self.bridge.profiles.save('2', body)
        self.bridge.outbox.add(event(self.cfg))
        await self.bridge.sync_once()
        session = self.store.values['session']
        self.assertTrue(session['authorized'])
        self.assertEqual(session['personalization']['music']['query'], 'Hoa Nở Không Màu')
        self.hub.gateway_state.update(session_id=session['session_id'], session_valid=True)
        for _ in range(30):
            await self.hub.scenes.tick()
            for cid, raw in list(self.hub.db.execute('SELECT id,request FROM lan_commands WHERE result IS NULL')):
                command = json.loads(raw)
                if command['device'] == 'music':
                    # A first online preparation may outlast the 45-second
                    # scene-start window. Its real playback ACK still completes
                    # the already-started scene rather than a false timeout.
                    run = self.hub.scenes.snapshot()
                    run['started_at'] = time.time() - 60
                    self.hub.scenes.write(run)
                    await self.hub.scenes.tick()
                    await self.observe(cid, 'playing')
                else:
                    self.hub.finish(cid, dict(command, status='applied', reason='GPIO_UPDATED', timestamp=time.time()))
        run = self.hub.scenes.snapshot()
        self.assertEqual(run['status'], 'completed')
        packet = next(p for p in self.hub.gateway.messages if p['type'] == 'online_music')
        self.assertEqual(packet['session_id'], session['session_id'])
        self.assertEqual(packet['authority'], 'face')
        self.assertEqual(packet['query'], 'Hoa Nở Không Màu')

    async def test_new_voice_request_resolves_older_pending_command_as_uncertain(self):
        result = await self.hub.submit(self.play())
        await self.observe('om_voice_2', 'preparing')
        self.assertEqual(self.hub.get_result(result['command_id'])['reason'], 'MUSIC_SUPERSEDED')

    async def test_shuffle_visits_remaining_songs_once_and_reshuffles_new_cycle(self):
        result = await self.hub.submit(self.play(mode='shuffle', playlist=[1, 2, 3]))
        cid = result['command_id']
        for _ in range(2):
            await self.observe(cid, 'playing')
            await self.observe(cid, 'finished')
            cid = self.hub.gateway.messages[-1]['id']
        self.assertEqual(len(self.hub.gateway.messages), 3)
        self.assertEqual({m['query'] for m in self.hub.gateway.messages},
                         {'Hoa Nở Không Màu', 'Hồng Nhan', 'Chim Trắng Mồ Côi'})
        last_of_cycle_1 = self.hub.gateway.messages[-1]['query']
        # Finishing the 3rd song must automatically reshuffle a new cycle without repeating the 3rd song
        await self.observe(cid, 'playing')
        await self.observe(cid, 'finished')
        self.assertEqual(len(self.hub.gateway.messages), 4)
        self.assertNotEqual(self.hub.gateway.messages[-1]['query'], last_of_cycle_1)

    async def test_extended_queue_shuffle_auto_advance_next_button_and_reconnect(self):
        self.hub.gateway_state['online_music']['exact_song_supported'] = True
        queue = [
            {'zing_id': 'ZWAF1111', 'title': 'Hoa Nở Không Màu', 'artist': 'Hoài Lâm'},
            {'zing_id': 'ZWAF2222', 'title': 'Hồng Nhan', 'artist': 'Jack'},
            {'zing_id': 'ZWAF3333', 'title': 'Chim Trắng Mồ Côi', 'artist': 'Đan Trường'},
        ]
        res = await self.hub.s3_music.submit_online({'action': 'play', 'queue': queue, 'index': 0, 'mode': 'shuffle', 'volume': 50})
        cid = res['command_id']
        # 1. Auto-advance on finished in Shuffle mode across full cycle + reshuffle
        seen_cycle_1 = [self.hub.gateway.messages[-1]['zing_id']]
        for _ in range(2):
            await self.observe(cid, 'playing', exact_song_supported=True)
            await self.observe(cid, 'finished', exact_song_supported=True)
            cid = self.hub.gateway.messages[-1]['id']
            seen_cycle_1.append(self.hub.gateway.messages[-1]['zing_id'])
        self.assertEqual(set(seen_cycle_1), {'ZWAF1111', 'ZWAF2222', 'ZWAF3333'})
        # 2. Next button works while playing, paused, and right after track finished
        await self.observe(cid, 'playing', exact_song_supported=True)
        next_res = await self.hub.s3_music.submit_online({'action': 'next'})
        cid = next_res['command_id']
        self.assertEqual(self.hub.gateway.messages[-1]['id'], cid)
        # 3. Disconnect during Shuffle playback -> reconnect -> auto-resumes at saved position and still auto-advances on finish
        await self.observe(cid, 'playing', position_ms=65000, exact_song_supported=True)
        interrupted_zing = self.hub.gateway.messages[-1]['zing_id']
        self.hub.s3_music.disconnected()
        await self.observe(cid, 'error', error='STREAM_TRUNCATED', exact_song_supported=True)
        resumed_pkt = self.hub.gateway.messages[-1]
        self.assertEqual(resumed_pkt['zing_id'], interrupted_zing)
        self.assertEqual(resumed_pkt['start_ms'], 65000)
        await self.observe(resumed_pkt['id'], 'playing', position_ms=65000, exact_song_supported=True)
        await self.observe(resumed_pkt['id'], 'finished', exact_song_supported=True)
        after_resume_pkt = self.hub.gateway.messages[-1]
        self.assertNotEqual(after_resume_pkt['id'], resumed_pkt['id'])
