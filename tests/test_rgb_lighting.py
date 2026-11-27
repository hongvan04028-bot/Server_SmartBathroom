"""Optional RGB settings across profiles, command transport and real WS results."""
import asyncio
import copy
import time
import unittest

from test_system import config  # Also establishes the server module path for discovery.
import test_s3_music_control as fixtures
from lighting import settings, options
from personalization import default_profile, validated_profile


RGB = dict(color="#ABCDEF", brightness=40)


class LightingValidationTests(unittest.TestCase):
    def test_effect_range_validation_and_legacy_payload_remains_legacy(self):
        self.assertEqual(settings(RGB), RGB)
        for effect, duration in [("solid", 0), ("fade_in", 1000), ("fade_in", 30000), ("breathe", 2000), ("breathe", 30000)]:
            value = dict(RGB, effect=effect, duration_ms=duration)
            self.assertEqual(settings(value), value)
        for value in [dict(RGB, effect="fade_in"), dict(RGB, duration_ms=8000),
                      dict(RGB, effect="solid", duration_ms=1), dict(RGB, effect="fade_in", duration_ms=999),
                      dict(RGB, effect="breathe", duration_ms=1999), dict(RGB, effect="breathe", duration_ms=30001),
                      dict(RGB, effect="fade_in", duration_ms=True), dict(RGB, effect=[], duration_ms=8000),
                      dict(RGB, effect="unknown", duration_ms=8000)]:
            with self.subTest(value=value), self.assertRaises(ValueError): settings(value)

    def test_canonical_color_and_boundaries(self):
        for level in [0, 1, 100]:
            self.assertEqual(settings(dict(color="#abCdef", brightness=level)), dict(RGB, brightness=level))

    def test_bad_values_and_foreign_device_never_become_color_commands(self):
        for value in [None, [], {}, dict(RGB, brightness=True), dict(RGB, brightness=1.5),
                      dict(RGB, brightness=-1), dict(RGB, brightness=101), dict(RGB, color="red"),
                      dict(RGB, color="#GG0000"), dict(RGB, extra=1)]:
            with self.subTest(value=value), self.assertRaises(ValueError): settings(value)
        with self.assertRaises(ValueError): options(dict(device="fan", state="on", lighting=RGB))
        self.assertEqual(options(dict(device="light", state="on")), {})


class RgbFlowTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.S3OnlyTests.asyncSetUp
    asyncTearDown = fixtures.S3OnlyTests.asyncTearDown

    def enable_rgb(self):
        self.hub.gateway_state.update(rgb_separate_control_supported=True, rgb_control_version=2)
        self.hub.gateway_state["telemetry"].update(rgb_control_version=2, rgb_separate_control=True, rgb=dict(RGB, supported=True, ready=True, state="off", effect="solid", duration_ms=0))

    def body(self, **extra):
        return dict(device="rgb", state="on", authority="manual", transport="lan",
                    lighting=dict(RGB), **extra)

    def enable_effects(self):
        self.enable_rgb()
        self.hub.gateway_state["lighting_effects_supported"] = True

    async def test_old_coupled_flags_never_enable_independent_rgb_or_change_cct(self):
        self.hub.gateway_state.update(lighting_control_supported=True, lighting_effects_supported=True)
        self.hub.gateway_state["telemetry"].update(rgb_ready=True, rgb_effects_supported=True, light="on")
        self.assertFalse(self.hub.rgb_capable())
        for with_options in (False, True):
            body = self.body()
            if not with_options:
                body.pop("lighting")
            response = await self.client.post("/api/command", headers=self.headers, json=body)
            self.assertEqual(response.status, 409)
        self.assertFalse(self.hub.gateway.messages)
        response = await self.client.post("/api/command", headers=self.headers,
            json=dict(device="light", state="off", authority="manual", transport="lan"))
        self.assertEqual(response.status, 202)
        self.assertEqual(self.hub.gateway.messages[-1]["device"], "light")
        self.assertNotIn("lighting", self.hub.gateway.messages[-1])

    async def test_legacy_profile_migrates_without_a_cloud_write_or_cct_action(self):
        old = default_profile("2", self.cfg["users"]["2"])
        old.update(schema_version=1, enabled=True, revision=7, lighting=dict(RGB, effect="breathe", duration_ms=6000))
        old["devices"] = dict(light=False, fan=True, mist=False)
        self.store.values["profiles/2"] = copy.deepcopy(old)
        current = await self.bridge.profiles.get("2")
        self.assertEqual(current["schema_version"], 2)
        self.assertEqual(current["revision"], 7)
        self.assertEqual(current["devices"], dict(rgb=False, fan=True))
        self.assertEqual(current["lighting"], old["lighting"])
        self.assertEqual(self.store.values["profiles/2"], old)
        self.hub.accept_session(dict(self.hub.session, personalization=old))
        actions = self.hub.scenes.snapshot()["actions"]
        self.assertFalse(any(a["device"] == "light" for a in actions))
        rgb = next(a for a in actions if a["device"] == "rgb")
        self.assertEqual(rgb["state"], "off")
        self.assertEqual(rgb["lighting"], old["lighting"])
        with self.assertRaises(ValueError):
            validated_profile({k: dict(old, devices=dict(light=True, rgb=False, fan=True, mist=False))[k]
                               for k in ["enabled", "devices", "pump", "revision"]})

    async def test_no_options_rgb_toggle_uses_independent_device_and_stale_hardware_is_blocked(self):
        self.enable_effects()
        self.hub.gateway_state["telemetry"].update(light="off")
        body = self.body()
        body.pop("lighting")
        response = await self.client.post("/api/command", headers=self.headers, json=body)
        self.assertEqual(response.status, 202)
        self.assertEqual(self.hub.gateway.messages[-1]["device"], "rgb")
        self.assertNotIn("lighting", self.hub.gateway.messages[-1])
        self.assertEqual(self.hub.snapshot()["telemetry"]["light"], "off")
        self.hub.gateway_state["telemetry"]["devkit_online"] = False
        self.assertFalse(self.hub.rgb_capable())
        self.assertFalse(self.hub.rgb_effects_capable())
        

    async def test_effects_require_both_new_firmwares_without_blocking_basic_rgb(self):
        self.enable_rgb()
        effect = dict(RGB, effect="fade_in", duration_ms=8000)
        for bridge_new, devkit_new in [(False, False), (True, False), (False, True)]:
            self.hub.gateway_state["lighting_effects_supported"] = bridge_new
            self.hub.gateway_state["telemetry"]["rgb"]["ready"] = devkit_new
            self.assertFalse(self.hub.snapshot()["lan"]["rgb_effects_ready"])
            response = await self.client.post("/api/command", headers=self.headers,
                json=dict(self.body(), lighting=effect))
            self.assertEqual(response.status, 409)
            self.assertEqual((await response.json())["error"], "RGB_EFFECTS_UPDATE_REQUIRED" if devkit_new else "RGB_UPDATE_REQUIRED")
        self.assertFalse(self.hub.gateway.messages)
        self.hub.gateway_state["telemetry"]["rgb"]["ready"] = True
        response = await self.client.post("/api/command", headers=self.headers, json=self.body())
        self.assertEqual(response.status, 202)

    async def test_saved_face_effect_reaches_device_once_and_is_not_restarted_by_refresh(self):
        self.enable_effects()
        effect = dict(RGB, effect="fade_in", duration_ms=8000)
        body = dict(enabled=True, revision=0, devices=dict(light=True, fan=True, mist=False),
                    pump=dict(enabled=False, target_percent=75), lighting=effect)
        profile = await self.bridge.profiles.save("2", body)
        self.assertEqual((await self.bridge.profiles.get("2"))["lighting"], effect)
        self.hub.accept_session(dict(self.hub.session, personalization=profile))
        await self.hub.scenes.tick()
        packet = copy.deepcopy(self.hub.gateway.messages[-1])
        self.assertEqual(packet["lighting"], effect)
        self.assertTrue(self.hub.snapshot()["lan"]["rgb_effects_ready"])
        for _ in range(6):
            self.hub.accept_session(dict(self.hub.session))
            await self.hub.scenes.tick()
        self.assertEqual(sum(p.get("device") == "rgb" for p in self.hub.gateway.messages), 1)
        result = dict(packet, status="applied", timestamp=time.time())
        self.hub.finish(packet["id"], result)
        for _ in range(3): await self.hub.scenes.tick()
        self.assertEqual(sum(p.get("device") == "rgb" for p in self.hub.gateway.messages), 1)

    async def test_unsupported_effect_blocks_only_light_at_face_entry(self):
        self.enable_rgb()
        profile = default_profile("2", self.cfg["users"]["2"])
        profile.update(enabled=True, revision=1, lighting=dict(RGB, effect="breathe", duration_ms=6000))
        self.hub.accept_session(dict(self.hub.session, personalization=profile))
        await self.hub.scenes.tick()
        light = next(a for a in self.hub.scenes.read("face_2")["actions"] if a["device"] == "rgb")
        self.assertEqual(light["reason"], "RGB_EFFECTS_UPDATE_REQUIRED")
        await self.hub.scenes.tick()
        self.assertEqual(self.hub.gateway.messages[-1]["device"], "fan")

    async def test_legacy_profile_has_no_implicit_rgb_and_old_editor_preserves_saved_color(self):
        profile = await self.bridge.profiles.get("2")
        self.assertNotIn("lighting", profile)
        body = {k: profile[k] for k in ["enabled", "revision", "devices", "pump"]}
        saved = await self.bridge.profiles.save("2", dict(body, lighting=RGB))
        legacy = dict(body, revision=saved["revision"])
        saved = await self.bridge.profiles.save("2", legacy)
        self.assertEqual(saved["lighting"], RGB)
        self.assertNotIn("lighting", await self.bridge.profiles.get("3"))
        self.assertEqual((await self.bridge.profiles.get("2"))["lighting"], RGB)

    async def test_invalid_profile_color_is_rejected_before_store_write(self):
        body = default_profile("2", self.cfg["users"]["2"])
        body = {k: body[k] for k in ["enabled", "revision", "devices", "pump"]}
        before = copy.deepcopy(self.store.values)
        with self.assertRaises(ValueError):
            await self.bridge.profiles.save("2", dict(body, lighting=dict(RGB, brightness=True)))
        self.assertEqual(self.store.values, before)

    async def test_rgb_requires_both_updated_boards_but_existing_light_switch_still_works(self):
        for state in [dict(lighting_control_supported=False), dict(lighting_control_supported=True)]:
            self.hub.gateway_state.update(state)
            self.hub.gateway_state["telemetry"]["rgb_ready"] = False
            response = await self.client.post("/api/command", headers=self.headers, json=self.body())
            self.assertEqual(response.status, 409)
            self.assertEqual((await response.json())["error"], "RGB_UPDATE_REQUIRED")
        self.assertFalse(self.hub.gateway.messages)
        old = self.body(); old.pop("lighting"); old["device"] = "light"
        response = await self.client.post("/api/command", headers=self.headers, json=old)
        self.assertEqual(response.status, 202)

    async def test_manual_color_is_forwarded_canonically_and_retry_cannot_change_it(self):
        self.enable_rgb()
        body = self.body(request_id="a_rgb_test", session_id=self.hub.control_id)
        body["lighting"]["color"] = "#abcdef"
        for _ in range(2):
            response = await self.client.post("/api/command", headers=self.headers, json=body)
            self.assertEqual(response.status, 202, await response.text())
        self.assertEqual(len(self.hub.gateway.messages), 1)
        packet = self.hub.gateway.messages[0]
        self.assertEqual(packet["lighting"], RGB)
        self.assertEqual(packet["authority"], "manual")
        self.assertTrue(self.hub.snapshot()["lan"]["rgb_ready"])
        response = await self.client.post("/api/command", headers=self.headers,
            json=dict(body, lighting=dict(RGB, brightness=41)))
        self.assertEqual(response.status, 409)
        self.assertEqual((await response.json())["error"], "ID_CONFLICT")

    async def test_cloud_does_not_silently_drop_rgb_options(self):
        self.enable_rgb()
        response = await self.client.post("/api/command", headers=self.headers,
            json=dict(self.body(), transport="cloud"))
        self.assertEqual(response.status, 409)
        self.assertEqual((await response.json())["error"], "RGB_REQUIRES_LAN")
        self.assertFalse(self.hub.gateway.messages)

    async def test_face_scene_carries_color_and_unavailable_rgb_only_blocks_its_light_action(self):
        profile = default_profile("2", self.cfg["users"]["2"])
        profile.update(enabled=True, revision=1, lighting=dict(RGB))
        self.hub.accept_session(dict(self.hub.session, personalization=profile))
        await self.hub.scenes.tick()
        run = self.hub.scenes.read("face_2")
        light = next(a for a in run["actions"] if a["device"] == "rgb")
        self.assertEqual(light["status"], "blocked")
        self.assertEqual(light["reason"], "RGB_UPDATE_REQUIRED")
        await self.hub.scenes.tick()
        self.assertNotEqual(self.hub.gateway.messages[-1]["device"], "rgb")
        self.assertEqual(self.hub.gateway.messages[-1]["session_id"], "face_2")

    async def test_updated_face_scene_forwards_its_profile_color(self):
        self.enable_rgb()
        profile = default_profile("2", self.cfg["users"]["2"])
        profile.update(enabled=True, revision=1, lighting=dict(RGB))
        self.hub.accept_session(dict(self.hub.session, personalization=profile))
        await self.hub.scenes.tick()
        packet = self.hub.gateway.messages[-1]
        self.assertEqual(packet["lighting"], RGB)
        self.assertEqual(packet["session_id"], "face_2")
        self.assertNotEqual(packet.get("authority"), "manual")

    async def test_real_gateway_result_requires_same_color_and_session(self):
        self.enable_rgb()
        frame = copy.deepcopy(dict(self.hub.gateway_state, type="snapshot"))
        frame["telemetry"].update(rgb_ready=True)
        self.hub.gateway = None
        self.hub.last_gateway = -1
        headers = {"X-Gateway-Key": self.cfg["gateway_key"], "X-Room-Id": self.cfg["room_id"]}
        async with self.client.ws_connect("/ws/gateway", headers=headers) as ws:
            await ws.send_json(frame)
            for _ in range(100):
                if self.hub.rgb_capable(): break
                await asyncio.sleep(.005)
            response = await self.client.post("/api/command", headers=self.headers, json=self.body())
            self.assertEqual(response.status, 202)
            packet = await ws.receive_json(timeout=1)
            self.assertEqual(packet["lighting"], RGB)
            result = dict(packet, status="applied", timestamp=time.time(), reason="GPIO_UPDATED")
            result.pop("type")
            await ws.send_json(dict(type="result", result=result))
            for _ in range(100):
                if self.hub.get_result(result["id"])["status"] == "applied": break
                await asyncio.sleep(.005)
            self.assertEqual(self.hub.get_result(result["id"])["lighting"], RGB)
            self.assertEqual(self.hub.get_result(result["id"])["status"], "applied")
            response = await self.client.post("/api/command", headers=self.headers,
                json=dict(self.body(), lighting=dict(RGB, brightness=41)))
            self.assertEqual(response.status, 202)
            packet = await ws.receive_json(timeout=1)
            bad = dict(packet, status="applied", timestamp=time.time())
            bad.pop("type"); bad.pop("lighting")
            await ws.send_json(dict(type="result", result=bad))
            await ws.receive(timeout=1)
            for _ in range(100):
                if self.hub.gateway is None: break
                await asyncio.sleep(.005)
            self.assertEqual(self.hub.get_result(bad["id"])["status"], "uncertain")
