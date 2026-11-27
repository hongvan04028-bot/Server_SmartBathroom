import asyncio,copy,json,sqlite3,tempfile,time,unittest
from pathlib import Path
from unittest.mock import AsyncMock
import test_mobile_music_sync as sync
from online_music_vendor.zing_provider import ZingProvider
from music_library import MusicLibrary

ROWS=[dict(zing_id='ABCDEFGH',title='Tuyết Yêu Thương',artist='TINO',duration_ms=240000),dict(zing_id='ZYXWVUTS',title='Tuyết Yêu Thương - Remix',artist='Mochiii, ACV',duration_ms=200000)]
class PlayerFeatures(unittest.IsolatedAsyncioTestCase):
    command=sync.MobileMusicSyncTests.command
    snapshot=sync.MobileMusicSyncTests.snapshot
    async def asyncSetUp(self):
        await sync.MobileMusicSyncTests.asyncSetUp(self)
        self.frame['online_music'].update(seek_supported=True,sleep_timer_supported=True,exact_song_supported=True,duration_ms=240000)
        self.hub.gateway_state=copy.deepcopy(self.frame)
    async def asyncTearDown(self):await sync.MobileMusicSyncTests.asyncTearDown(self)
    async def play_queue(self,**options):
        result=await self.command(dict(action='play',queue=ROWS,index=0,mode='sequential',volume=41,**options))
        await self.snapshot(result['request_id'],'playing',title=ROWS[0]['title'],zing_id=ROWS[0]['zing_id'],track_id=sync.TRACK,volume=41)
        return result
    async def test_exact_id_queue_and_actual_ack(self):
        r=await self.command(dict(action='play',queue=ROWS,index=1,mode='sequential'))
        packet=self.hub.gateway.messages[-1]
        self.assertEqual(packet['zing_id'],'ZYXWVUTS');self.assertEqual(packet['query'],ROWS[1]['title'])
        self.assertEqual(self.hub.get_result(r['request_id'])['status'],'queued')
        await self.snapshot(r['request_id'],'playing',track_id=sync.TRACK,zing_id='ZYXWVUTS')
        self.assertEqual(self.hub.get_result(r['request_id'])['status'],'applied')
        self.assertEqual(self.hub.s3_music.shared_snapshot()['queue_index'],1)
    async def test_sequential_next_prev_and_automatic_next(self):
        r=await self.play_queue();await self.snapshot(r['request_id'],'finished',track_id=sync.TRACK)
        self.assertEqual(self.hub.gateway.messages[-1]['zing_id'],'ZYXWVUTS')
        nxt=self.hub.gateway.messages[-1]['id'];await self.snapshot(nxt,'playing',track_id='zing_'+'b'*20)
        back=await self.command({'action':'prev'});self.assertEqual(self.hub.gateway.messages[-1]['zing_id'],'ABCDEFGH')
    async def test_shuffle_and_repeat_one(self):
        r=await self.play_queue();mode=await self.command({'action':'mode','mode':'shuffle'})
        await self.snapshot(r['request_id'],'playing',track_id=sync.TRACK,control_id=mode['request_id'])
        self.assertEqual(self.hub.s3_music.mode,'shuffle')
        rep=await self.command({'action':'mode','mode':'repeat_one'})
        await self.snapshot(r['request_id'],'playing',track_id=sync.TRACK,control_id=rep['request_id'])
        await self.snapshot(r['request_id'],'finished',track_id=sync.TRACK)
        self.assertEqual(self.hub.gateway.messages[-1]['zing_id'],'ABCDEFGH')
    async def test_seek_waits_for_actual_playback_and_pause_is_preserved(self):
        r=await self.play_queue();seek=await self.command({'action':'seek','position_ms':70000})
        self.assertEqual(self.hub.gateway.messages[-1]['position_ms'],70000)
        await self.snapshot(seek['request_id'],'buffering',control_id=seek['request_id'],track_id=sync.TRACK,position_ms=70000)
        self.assertEqual(self.hub.get_result(seek['request_id'])['status'],'queued')
        await self.snapshot(seek['request_id'],'paused',control_id=seek['request_id'],track_id=sync.TRACK,position_ms=69960)
        self.assertEqual(self.hub.get_result(seek['request_id'])['status'],'applied')
        self.assertEqual(self.hub.s3_music.context['current'],seek['request_id'])
    async def test_timer_is_separate_from_song_and_cancel(self):
        r=await self.play_queue();timer=await self.command({'action':'timer','minutes':20})
        self.assertEqual(self.hub.gateway.messages[-1]['timer_ms'],1200000)
        await self.snapshot(r['request_id'],'playing',control_id=timer['request_id'],sleep_timer_active=True,sleep_remaining_ms=1199000,track_id=sync.TRACK)
        self.assertEqual(self.hub.get_result(timer['request_id'])['status'],'applied')
        self.assertEqual(self.hub.s3_music.context['current'],r['request_id'])
        cancel=await self.command({'action':'timer','minutes':0});self.assertEqual(self.hub.gateway.messages[-1]['timer_ms'],0)
    async def test_idempotent_transport_and_validation(self):
        await self.play_queue()
        body={'action':'seek','position_ms':60000,'request_id':'a_seeking'}
        count=len(self.hub.gateway.messages);a,b=await asyncio.gather(self.command(body),self.command(body))
        self.assertEqual(a['request_id'],b['request_id']);self.assertEqual(len(self.hub.gateway.messages),count+1)
        for body in [{'action':'seek','position_ms':-1},{'action':'seek','position_ms':True},{'action':'seek','position_ms':999999},{'action':'timer','minutes':181},{'action':'timer','minutes':1.1},{'action':'play','queue':ROWS,'index':-1},{'action':'play','queue':[ROWS[0],ROWS[0]],'index':0}]:await self.command(body,400)
    async def test_old_s3_requires_update_for_new_controls(self):
        self.hub.gateway_state['online_music'].pop('seek_supported');await self.command({'action':'seek','position_ms':0},409)
    async def test_library_separate_guest_and_user_revision_and_no_playback(self):
        before=len(self.hub.gateway.messages)
        for owner,tracks in [('guest',[ROWS[0]]),('2',[ROWS[1]])]:
            r=await self.client.post('/api/online-music/library',headers=self.headers,json=dict(owner=owner,revision=0,tracks=tracks));self.assertEqual(r.status,200,await r.text())
        for owner,ident in [('guest','ABCDEFGH'),('2','ZYXWVUTS')]:
            r=await self.client.get('/api/online-music/library?owner='+owner,headers=self.headers);value=await r.json();self.assertEqual(value['tracks'][0]['zing_id'],ident)
        r=await self.client.post('/api/online-music/library',headers=self.headers,json=dict(owner='2',revision=0,tracks=[]));self.assertEqual(r.status,409)
        self.assertEqual(len(self.hub.gateway.messages),before)
    async def test_search_returns_multiple_without_starting_audio(self):
        self.music.provider.search_page=AsyncMock(return_value={"songs":ROWS,"page":1,"has_more":False,"next_page":None,"pagination_available":True})
        r=await self.client.get('/api/online-music/search?q=Tuyết',headers=self.headers)
        self.assertEqual(r.status,200);self.assertEqual((await r.json())['songs'],ROWS)
        self.assertFalse(self.hub.gateway.messages)
        r=await self.client.get('/api/online-music/search?q=Tuyết');self.assertEqual(r.status,401)

class ProviderSelection(unittest.IsolatedAsyncioTestCase):
    async def test_search_does_not_fetch_stream_and_selection_is_exact(self):
        provider=ZingProvider(None);songs=[dict(encodeId=r['zing_id'],title=r['title'],artistsNames=r['artist'],duration=200) for r in ROWS]
        provider.api=AsyncMock(return_value={'songs':songs});provider.streaming=AsyncMock(return_value='https://test.zmdcdn.me/one.mp3')
        rows=await provider.search_many('Tuyết Yêu Thương');self.assertEqual(len(rows),2);provider.streaming.assert_not_awaited()
        track=await provider.resolve_id('ZYXWVUTS');self.assertEqual(track['artist'],'Mochiii, ACV');provider.streaming.assert_awaited_once_with('ZYXWVUTS')
    async def test_saved_exact_id_survives_provider_restart(self):
        p=ZingProvider(None);p.api=AsyncMock(return_value=dict(encodeId='ABCDEFGH',title='Tuyết Yêu Thương',artistsNames='TINO',duration=200));p.streaming=AsyncMock(return_value='https://test.zmdcdn.me/a.mp3')
        self.assertEqual((await p.resolve_id('ABCDEFGH'))['artist'],'TINO');p.api.assert_awaited_once_with('/api/v2/song/get/info',{'id':'ABCDEFGH'})

class PersistentLibrary(unittest.TestCase):
    def test_sqlite_restart_and_invalid_song(self):
        with tempfile.TemporaryDirectory() as temp:
            p=Path(temp)/'music.sqlite';db=sqlite3.connect(p);lib=MusicLibrary(db);lib.save('2',0,ROWS);db.close();db=sqlite3.connect(p)
            self.assertEqual(len(MusicLibrary(db).get('2')['tracks']),2)
            for owner,tracks in [('../bad',ROWS),('guest',[dict(ROWS[0],zing_id='bad')]),('guest',[ROWS[0],ROWS[0]])]:
                with self.assertRaises(ValueError):MusicLibrary(db).save(owner,0,tracks)
            db.close()
