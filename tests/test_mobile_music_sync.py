import asyncio,base64,copy,io,tempfile,time,unittest
from pathlib import Path
from aiohttp.test_utils import TestClient,TestServer
from PIL import Image
from test_system import FakeStore,config
from test_online_music import Gateway,Provider,TRACK
from face_bridge import Bridge,Outbox,create_app

class MobileMusicSyncTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory();self.cfg=config();self.cfg['gateway_key']='g'*40
        self.store=FakeStore();self.store.values['session']=dict(authorized=True,session_id='face_2',user_id='2',name='Vân',expires_at=time.time()+1200)
        self.bridge=Bridge(self.cfg,Outbox(Path(self.temp.name)/'test.sqlite'),self.store)
        self.app=create_app(self.bridge);self.client=TestClient(TestServer(self.app));await self.client.start_server()
        self.hub=self.bridge.hub;await self.hub.stop(self.app)
        self.music=next(r.handler.__self__ for r in self.app.router.routes() if r.method=='POST' and r.resource.canonical=='/music/resolve');self.music.provider=Provider()
        self.hub.accept_session(self.store.values['session']);self.hub.gateway=Gateway();self.hub.last_gateway=time.monotonic()
        self.frame=dict(type='snapshot',online_music_supported=True,manual_control_supported=True,control_id=self.hub.control_id,manual_session_valid=True,session_valid=True,session_id='face_2',online_music=dict(supported=True,configured=True,control_protocol=2,phase='stopped',volume=40),telemetry=dict(devkit_online=True,manual_authorized=True,manual_session_id=self.hub.control_id,music=dict(supported=False,ready=False)))
        self.hub.gateway_state=copy.deepcopy(self.frame)
        self.hub.catalog.save({'revision':0,'tracks':[{'id':1,'title':'Hoa Nở Không Màu','artist':'Hoài Lâm'},{'id':2,'title':'Hồng Nhan','artist':'Jack'}]})
        self.headers={'X-API-Key':self.cfg['api_key']}
    async def asyncTearDown(self):
        await self.client.close();self.bridge.outbox.db.close();self.temp.cleanup()
    async def command(self,body,expected=202):
        r=await self.client.post('/api/online-music/command',headers=self.headers,json=body);self.assertEqual(r.status,expected,await r.text());return await r.json()
    async def snapshot(self,cid,phase,**values):
        raw=dict(self.frame['online_music'],request_id=cid,phase=phase,**values);self.hub.gateway_state['online_music']=raw;self.hub.last_gateway=time.monotonic();await self.hub.s3_music.observe(raw);return raw
    async def test_exact_percent_41(self):
        r=await self.command({'action':'volume','volume':41});self.assertEqual(self.hub.gateway.messages[-1]['volume'],41)
        await self.snapshot('','stopped',volume=41,control_id=r['request_id'],control_error='');v=self.hub.get_result(r['request_id']);self.assertEqual(v['status'],'applied');self.assertEqual(v['online_music']['volume'],41)
    async def test_stop_during_preparation(self):
        r=await self.command({'action':'play','query':'Hoa Nở Không Màu'});await self.snapshot(r['request_id'],'preparing')
        self.assertEqual(self.hub.get_result(r['request_id'])['status'],'queued');stop=await self.command({'action':'stop'})
        self.assertEqual(self.hub.get_result(r['request_id'])['reason'],'MUSIC_SUPERSEDED');await self.snapshot(stop['request_id'],'stopped');self.assertEqual(self.hub.get_result(stop['request_id'])['status'],'applied')
    async def test_idempotent_next(self):
        r=await self.command({'action':'play','track':1,'volume':41,'mode':'sequential','playlist':[1,2]});await self.snapshot(r['request_id'],'playing',volume=41)
        req={'action':'next','request_id':'a_next_once'};a=await self.command(req);b=await self.command(req);self.assertEqual(a,b);self.assertEqual(len(self.hub.gateway.messages),2);self.assertEqual(self.hub.gateway.messages[-1]['query'],'Hồng Nhan')
    async def test_same_id_different_percent_is_conflict(self):
        await self.command({'action':'volume','volume':40,'request_id':'a_v'});await self.command({'action':'volume','volume':41,'request_id':'a_v'},409);self.assertEqual(len(self.hub.gateway.messages),1)
    async def test_invalid_requests_do_not_dispatch(self):
        for body in [{'action':[]},{'action':'play','query':True},{'action':'volume','volume':True},{'action':'volume','volume':101},{'action':'mode','mode':[]},{'action':'pause','query':'unexpected'},{'action':'play','query':'Hoa','playlist':[1]},{'action':'stop','request_id':[]},{'action':'repeat','repeat':1}]:await self.command(body,400)
        self.assertFalse(self.hub.gateway.messages)
    async def test_artwork_auth_and_rgb565(self):
        self.assertEqual((await self.client.get('/api/online-music/artwork/'+TRACK)).status,401)
        r=await self.client.get('/api/online-music/artwork/'+TRACK,headers=self.headers);self.assertEqual(r.status,200);v=await r.json();self.assertNotIn(self.cfg['gateway_key'],str(v));self.assertEqual(v['track_id'],TRACK)
        with Image.open(io.BytesIO(base64.b64decode(v['data_uri'].split(',',1)[1]))) as im:self.assertEqual(im.size,(192,192));self.assertEqual(im.getpixel((0,0)),(255,0,0))
    async def test_unknown_cover_is_not_playback_error(self):
        r=await self.client.get('/api/online-music/artwork/unknown',headers=self.headers);self.assertEqual(r.status,404);self.assertEqual(self.hub.gateway_state['online_music']['phase'],'stopped')
    async def test_http_and_music_state_follow_voice(self):
        await self.snapshot('om_voice','playing',title='Chim Trắng Mồ Côi',artist='Khưu Huy Vũ',position_ms=1000,duration_ms=200000,volume=43,authority='face')
        a=await(await self.client.get('/api/state?transport=lan',headers=self.headers)).json();b=await(await self.client.get('/api/online-music/state',headers=self.headers)).json();self.assertEqual(a['online_music'],b['online_music']);self.assertEqual(a['online_music']['volume'],43)
    async def test_face_profile_saves_and_sends_exact_percent(self):
        p=await self.bridge.profiles.get('2');body={k:p[k] for k in ['enabled','devices','pump','music','revision']};body['music'].update(enabled=True,query='Hoa Nở Không Màu',artist='Hoài Lâm',volume=12,volume_percent=41);await self.bridge.profiles.save('2',body)
        p=await self.bridge.profiles.get('2');self.assertEqual(p['music']['volume_percent'],41);m=p['music'];await self.hub.submit(dict(device='music',state='play',**{k:m[k] for k in ['track','query','artist','volume','volume_percent','repeat']}),source='profile');self.assertEqual(self.hub.gateway.messages[-1]['volume'],41)
    async def test_old_apk_volume_edit_preserved(self):
        from music import settings
        self.assertEqual(settings(dict(enabled=True,track=1,volume=15,volume_percent=41,repeat=False))['volume_percent'],50)
    async def test_face_half_steps_match_android_rounding(self):
        for percent in [5,15,25,35,45,55,65,75,85,95]:
            p=await self.bridge.profiles.get('2');body={k:p[k] for k in ['enabled','devices','pump','music','revision']};body['music'].update(enabled=True,query='Hoa',volume=(percent*30+50)//100,volume_percent=percent);await self.bridge.profiles.save('2',body);p=await self.bridge.profiles.get('2');self.assertEqual(p['music']['volume_percent'],percent)
    async def test_voice_volume_retained_on_next(self):
        r=await self.command({'action':'play','track':1,'volume':41,'mode':'sequential','playlist':[1,2]});await self.snapshot(r['request_id'],'playing',volume=73,track_id=TRACK);await self.snapshot(r['request_id'],'finished',volume=73,track_id=TRACK);self.assertEqual(self.hub.gateway.messages[-1]['volume'],73);self.assertEqual(self.hub.gateway.messages[-1]['query'],'Hồng Nhan')
    async def test_full_playlist_survives_automatic_advance(self):
        r=await self.command({'action':'play','track':1,'volume':41,'mode':'sequential','playlist':[1,2]});await self.snapshot(r['request_id'],'playing',track_id=TRACK);await self.snapshot(r['request_id'],'finished',track_id=TRACK);packet=self.hub.gateway.messages[-1];await self.snapshot(packet['id'],'playing',track_id='zing_'+'b'*20);v=self.hub.s3_music.shared_snapshot();self.assertEqual(v['playlist'],[1,2]);self.assertEqual(v['selected_catalog_id'],2);await self.command({'action':'prev'});self.assertEqual(self.hub.gateway.messages[-1]['query'],'Hoa Nở Không Màu')
    async def test_free_query_repeat_does_not_highlight_unrelated_favorite(self):
        r=await self.command({'action':'play','query':'Chim Trắng Mồ Côi','repeat':True});await self.snapshot(r['request_id'],'playing',track_id=TRACK);self.assertEqual(self.hub.s3_music.shared_snapshot()['selected_catalog_id'],0);await self.snapshot(r['request_id'],'finished',track_id=TRACK);r=self.hub.gateway.messages[-1];await self.snapshot(r['id'],'playing',track_id=TRACK);self.assertEqual(self.hub.s3_music.shared_snapshot()['selected_catalog_id'],0)
    async def test_app_repeat_can_adopt_voice_song(self):
        await self.snapshot('om_voice','playing',title='Hoa Nở Không Màu',artist='Hoài Lâm',volume=43,track_id=TRACK,authority='face',action='play');r=await self.command({'action':'repeat','repeat':True});await self.snapshot('om_voice','playing',title='Hoa Nở Không Màu',artist='Hoài Lâm',volume=43,track_id=TRACK,authority='face',action='play',control_id=r['request_id'],control_error='');self.assertEqual(self.hub.get_result(r['request_id'])['status'],'applied');await self.snapshot('om_voice','finished',title='Hoa Nở Không Màu',artist='Hoài Lâm',volume=43,track_id=TRACK,authority='face',action='play');self.assertEqual(self.hub.gateway.messages[-1]['volume'],43)
    async def test_voice_pause_resume_keeps_playlist(self):
        r=await self.command({'action':'play','track':1,'volume':41,'mode':'sequential','playlist':[1,2]});await self.snapshot(r['request_id'],'playing',track_id=TRACK,action='play');await self.snapshot('om_pause','paused',track_id=TRACK,action='pause');await self.snapshot('om_resume','playing',track_id=TRACK,action='resume');await self.snapshot('om_resume','finished',track_id=TRACK,action='resume');self.assertEqual(self.hub.gateway.messages[-1]['query'],'Hồng Nhan')
    async def test_catalog_preserves_artist_and_can_clear(self):
        self.hub.catalog.save({'revision':1,'tracks':[{'id':1,'title':'Hoa Nở Không Màu'}]});self.assertEqual(self.hub.catalog.get()['tracks'][0]['artist'],'Hoài Lâm');self.hub.catalog.save({'revision':2,'tracks':[]});self.assertEqual(self.hub.catalog.get()['tracks'],[])
    async def test_numeric_song_title_is_not_sd_number(self):
        await self.command({'action':'play','query':'3107','artist':'Duongg'});self.assertEqual(self.hub.gateway.messages[-1]['query'],'3107');c=self.hub.catalog.get();self.hub.catalog.save({'revision':c['revision'],'tracks':[*c['tracks'],{'id':3,'title':'3107','artist':'Duongg'}]});await self.command({'action':'play','track':3});self.assertEqual(self.hub.gateway.messages[-1]['artist'],'Duongg')
    async def take_snapshot(self,ws,predicate):
        async with asyncio.timeout(4):
            while True:
                v=await ws.receive_json()
                if v.get('type')=='snapshot' and predicate(v['data']):return v['data']
    async def test_two_apps_follow_actual_s3_app_voice_and_disconnect(self):
        self.hub.gateway=None;await self.hub.start(self.app)
        gw=await self.client.ws_connect('/ws/gateway',headers={'X-Gateway-Key':self.cfg['gateway_key'],'X-Room-Id':self.cfg['room_id']});await gw.send_json(self.frame)
        for _ in range(100):
            if self.hub.music_capable():break
            await asyncio.sleep(.01)
        apps=[await self.client.ws_connect('/ws/app') for _ in range(2)]
        for ws in apps:await ws.send_json({'type':'auth','key':self.cfg['api_key']});await self.take_snapshot(ws,lambda s:s['online_music']['gateway_online'])
        r=await self.command({'action':'play','query':'Hoa Nở Không Màu','volume':41})
        frame=copy.deepcopy(self.frame);frame['online_music'].update(request_id=r['request_id'],phase='playing',title='Hoa Nở Không Màu',artist='Hoài Lâm',volume=41,track_id=TRACK,action='play');await gw.send_json(frame)
        for ws in apps:self.assertEqual((await self.take_snapshot(ws,lambda s:s['online_music'].get('phase')=='playing'))['online_music']['volume'],41)
        frame['online_music'].update(request_id='om_voice',title='Hồng Nhan',artist='Jack',volume=63,authority='face');await gw.send_json(frame)
        for ws in apps:self.assertEqual((await self.take_snapshot(ws,lambda s:s['online_music'].get('title')=='Hồng Nhan'))['online_music']['volume'],63)
        await gw.close()
        for ws in apps:self.assertEqual((await self.take_snapshot(ws,lambda s:not s['online_music']['gateway_online']))['online_music']['phase'],'offline');await ws.close()
