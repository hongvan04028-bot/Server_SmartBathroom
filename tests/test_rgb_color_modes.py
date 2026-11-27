"""Full RGB colors and new modes through profiles, capability gates and commands."""
import copy
import time
import unittest
import test_rgb_lighting as fixture
from lighting import settings


class ColorValidationTests(unittest.TestCase):
    def test_every_channel_level_and_new_effect_boundaries(self):
        for shift in (0, 8, 16):
            for n in range(256):
                value = {'color': f'#{((0x4B8CD3 & ~(255 << shift)) | (n << shift)):06x}', 'brightness': 100}
                self.assertEqual(settings(value)['color'], value['color'].upper())
        for effect in ('rainbow', 'cycle'):
            for duration in (2000, 10000, 30000):
                value = dict(color='#0000ff', brightness=40, effect=effect, duration_ms=duration)
                self.assertEqual(settings(value), dict(value, color='#0000FF'))
            for duration in (0, 1999, 30001, True, 5000.5):
                with self.assertRaises(ValueError): settings(dict(value, duration_ms=duration))


class ColorModeFlowTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixture.RgbFlowTests.asyncSetUp
    asyncTearDown = fixture.RgbFlowTests.asyncTearDown
    enable_effects = fixture.RgbFlowTests.enable_effects
    enable_rgb = fixture.RgbFlowTests.enable_rgb
    body = fixture.RgbFlowTests.body

    def enable_color_modes(self):
        self.enable_effects()
        self.hub.gateway_state['rgb_color_modes_supported'] = True
        self.hub.gateway_state['telemetry']['rgb']['color_modes_version'] = 1

    async def test_mixed_firmware_blocks_new_modes_but_keeps_standard_rgb(self):
        self.enable_effects()
        for bridge, version in ((False, None), (True, None), (False, 1), (True, True), (True, '1')):
            self.hub.gateway_state['rgb_color_modes_supported'] = bridge
            self.hub.gateway_state['telemetry']['rgb']['color_modes_version'] = version
            self.assertFalse(self.hub.snapshot()['lan']['rgb_color_modes_ready'])
            for effect in ('rainbow', 'cycle'):
                response = await self.client.post('/api/command', headers=self.headers,
                    json=dict(self.body(), lighting=dict(fixture.RGB, effect=effect, duration_ms=10000)))
                self.assertEqual(response.status, 409)
                self.assertEqual((await response.json())['error'], 'RGB_COLOR_MODES_UPDATE_REQUIRED')
        self.assertFalse(self.hub.gateway.messages)
        response = await self.client.post('/api/command', headers=self.headers, json=self.body())
        self.assertEqual(response.status, 202)

    async def test_new_mode_is_forwarded_exactly_and_not_dropped_on_retry(self):
        self.enable_color_modes()
        selected = dict(color='#1234EF', brightness=45, effect='rainbow', duration_ms=12000)
        body = dict(self.body(request_id='a_rainbow', session_id=self.hub.control_id), lighting=selected)
        for _ in range(2):
            response = await self.client.post('/api/command', headers=self.headers, json=body)
            self.assertEqual(response.status, 202, await response.text())
        self.assertTrue(self.hub.snapshot()['lan']['rgb_color_modes_ready'])
        self.assertEqual(len(self.hub.gateway.messages), 1)
        self.assertEqual(self.hub.gateway.messages[0]['lighting'], selected)
        self.assertEqual(self.hub.gateway.messages[0]['device'], 'rgb')
        response = await self.client.post('/api/command', headers=self.headers,
            json=dict(body, lighting=dict(selected, effect='cycle')))
        self.assertEqual(response.status, 409)
        self.assertEqual((await response.json())['error'], 'ID_CONFLICT')

    async def test_profile_saves_new_mode_and_face_applies_it_once(self):
        self.enable_color_modes()
        effect = dict(color='#FF00FF', brightness=30, effect='cycle', duration_ms=15000)
        body = dict(enabled=True, revision=0, devices=dict(rgb=True, fan=True, mist=False),
                    pump=dict(enabled=False, target_percent=75), lighting=effect)
        profile = await self.bridge.profiles.save('2', body)
        self.assertEqual((await self.bridge.profiles.get('2'))['lighting'], effect)
        self.hub.accept_session(dict(self.hub.session, personalization=profile))
        await self.hub.scenes.tick()
        packet = copy.deepcopy(self.hub.gateway.messages[-1])
        self.assertEqual(packet['device'], 'rgb')
        self.assertEqual(packet['lighting'], effect)
        self.hub.finish(packet['id'], dict(packet, status='applied', timestamp=time.time()))
        for _ in range(6):
            self.hub.accept_session(dict(self.hub.session))
            await self.hub.scenes.tick()
        self.assertEqual(sum(p.get('device') == 'rgb' for p in self.hub.gateway.messages), 1)
        self.assertFalse(any(p.get('device') == 'light' for p in self.hub.gateway.messages))
