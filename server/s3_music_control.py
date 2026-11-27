"""Route existing app/profile music commands to the S3, never to DevKit/DFPlayer.

The catalog IDs and 0..30 app volume remain compatible with installed APKs.
Only a matching S3 snapshot confirms execution; queuing a song is not playback.
"""
from __future__ import annotations

import asyncio
import copy
import json
import random
import re
import secrets
import time

from aiohttp import web
from music import FIELDS, legacy_volume, options


def conflict(code):
    return web.HTTPConflict(text=json.dumps({'error': code}), content_type='application/json')


class S3MusicControl:
    def __init__(self, hub):
        self.hub = hub
        self.context = None
        self.last_queue_context = None
        self.lock = asyncio.Lock()
        self.selected = 0
        self.mode = 'sequential'
        self.repeat = False
        self.playlist = []

    def _library_tracks(self):
        try:
            from music_library import MusicLibrary
            store = MusicLibrary(self.hub.db)
            uid = str(self.hub.session.get('user_id') or 'guest')
            owners = [uid] if uid == 'guest' else [uid, 'guest']
            for owner in owners:
                try:
                    tracks = store.get(owner).get('tracks') or []
                    if tracks:
                        return [
                            dict(
                                zing_id=t['zing_id'],
                                title=t['title'],
                                artist=t.get('artist', ''),
                                duration_ms=t.get('duration_ms', 0),
                                thumbnail=t.get('thumbnail', ''),
                            )
                            for t in tracks
                            if isinstance(t, dict) and t.get('zing_id') and t.get('title')
                        ]
                except ValueError:
                    continue
        except Exception:
            pass
        return []

    def _expand_single_queue(self, queue, current_index=0):
        if len(queue) > 1:
            return queue, current_index
        lib = self._library_tracks()
        if not lib:
            return queue, current_index
        if not queue:
            return lib[:64], 0
        current = queue[0]
        cur_id = current.get('zing_id', '')
        for idx, item in enumerate(lib):
            if cur_id and item.get('zing_id') == cur_id:
                return lib[:64], idx
        combined = [current] + [t for t in lib if t.get('zing_id') != cur_id]
        return combined[:64], 0

    def capable(self):
        value = self.hub.gateway_state.get('online_music', {})
        return (self.hub.online() and self.hub.gateway_state.get('online_music_supported') is True
                and value.get('supported') is True and value.get('configured') is True
                and value.get('control_protocol') == 2)

    def snapshot(self):
        value = self.hub.gateway_state.get('online_music', {})
        phase = value.get('phase', 'unknown')
        return dict(value, supported=True, ready=self.capable(), provider='zing_s3',
                    state='stopped' if phase == 'finished' else phase, track=self.selected, mode=self.mode, repeat=self.repeat,
                    volume=legacy_volume(value.get('volume', 0)),
                    volume_percent=value.get('volume', 0),
                    pending=phase in {'queued', 'preparing', 'buffering'},
                    playlist_size=len(self.playlist),
                    files=len(self.hub.catalog.get()['tracks']))

    def song(self, body):
        query = body.get('query', '').strip()
        explicit = bool(query)
        artist = body.get('artist', '').strip()
        if not query:
            row = next((r for r in self.hub.catalog.get()['tracks'] if r['id'] == body.get('track')), None)
            query = row['title'] if row else ''
            if row and not artist:
                artist = row.get('artist', '')
        if not query or (not explicit and not artist and re.fullmatch(r'(?:Bài\s*)?\d{1,4}(?:\.mp3)?', query, re.I)):
            raise conflict('ONLINE_SONG_NOT_CONFIGURED')
        return query, artist

    def identity(self, authority):
        if authority == 'manual':
            if not self.hub.manual_ready():
                raise conflict('MANUAL_CONTROL_NOT_READY')
            return {'session_id': self.hub.control_id, 'user_id': '', 'name': 'Điều khiển thủ công'}
        if authority != 'face':
            raise ValueError('Invalid authority')
        if not self.hub.valid():
            raise web.HTTPForbidden(text=json.dumps({'error': 'FACE_REQUIRED'}), content_type='application/json')
        if not self.hub.ready():
            raise conflict('LAN_GATEWAY_NOT_READY')
        return self.hub.session

    def shared_snapshot(self):
        online = self.hub.online()
        raw = dict(self.hub.gateway_state.get('online_music', {})) if online else {}
        req_id = raw.get('request_id', '')
        ctx = self.context
        belongs = False
        if ctx is not None:
            known = ctx.get('known_ids', set())
            belongs = (
                not req_id
                or req_id == ctx.get('current')
                or req_id == ctx.get('previous')
                or req_id in known
            )
        elif self.last_queue_context is not None:
            known = self.last_queue_context.get('known_ids', set())
            if not req_id or req_id in known or raw.get('phase') in {'finished', 'stopped', 'error', 'paused', 'recovering'}:
                ctx = self.last_queue_context
                belongs = True
        phase = raw.get('phase', 'unknown') if online else 'offline'
        return dict(raw, api_version=2, gateway_online=online, ready=self.capable(),
                    phase=phase,
                    mode=self.mode if belongs else 'sequential', repeat=self.repeat if belongs else False,
                    playlist=list(self.playlist) if belongs else [],
                    selected_catalog_id=ctx.get('catalog_id', self.selected) if (belongs and ctx) else 0,
                    catalog_revision=self.hub.catalog.get()['revision'],
                    queue=list(ctx.get('queue', [])) if (belongs and ctx) else [],
                    queue_index=ctx.get('queue_index', 0) if (belongs and ctx) else 0)

    def adopt_current(self, identity, authority):
        if self.context:
            return
        raw = self.hub.gateway_state.get('online_music', {})
        if not raw.get('request_id') or not raw.get('track_id') or not raw.get('title'):
            return
        if raw.get('authority') == 'face' and self.hub.ready():
            authority, identity = 'face', self.hub.session
        row = next((r for r in self.hub.catalog.get()['tracks'] if r['title'].casefold() == raw['title'].casefold()), None)
        self.selected = row['id'] if row else 1
        percent = raw.get('volume', 40)
        self.context = dict(current=raw['request_id'], query=raw['title'], artist=raw.get('artist', ''),
            track_id=raw['track_id'], catalog_id=row['id'] if row else 0, remaining=[], seen=True, previous='',
            command=dict(device='music', state='play', authority=authority, session_id=identity['session_id'],
                         source='profile' if authority == 'face' else 'lan', volume=legacy_volume(percent), volume_percent=percent))

    def queue_remaining(self, count, index, mode):
        if count <= 0:
            return []
        rows = list(range(index + 1, count))
        if mode == 'shuffle':
            if count == 1:
                return [0]
            rows = [i for i in range(count) if i != index]
            random.SystemRandom().shuffle(rows)
        return rows

    def refill_shuffle_cycle(self, count, last_index):
        if count <= 0:
            return []
        if count == 1:
            return [0]
        rows = list(range(count))
        rng = random.SystemRandom()
        rng.shuffle(rows)
        if rows[0] == last_index:
            swap_idx = 1 if count == 2 else rng.randint(1, count - 1)
            rows[0], rows[swap_idx] = rows[swap_idx], rows[0]
        return rows

    def refill_playlist_shuffle(self, ids, last_track):
        clean = list(ids)
        if not clean:
            return []
        if len(clean) == 1:
            return [clean[0]]
        rng = random.SystemRandom()
        rng.shuffle(clean)
        if clean[0] == last_track:
            swap_idx = 1 if len(clean) == 2 else rng.randint(1, len(clean) - 1)
            clean[0], clean[swap_idx] = clean[swap_idx], clean[0]
        return clean

    async def extended(self, body, *, internal_authority=None, internal_session_id=None, start_ms=0):
        action=body['action']
        fields={'play':{'queue','index','mode','repeat','query','artist','zing_id','volume','duration_ms','thumbnail','start_ms'},
                'next':set(),'prev':set(),'mode':{'mode'},'seek':{'position_ms'},'timer':{'minutes'}}
        if action not in fields or set(body)-fields[action]-{'action','request_id'}:raise ValueError('Invalid player options')
        auth_mode = internal_authority or 'manual'
        identity = self.identity(auth_mode)
        if internal_session_id and identity['session_id'] != internal_session_id:
            raise conflict('SESSION_CHANGED')
        if not self.capable():raise conflict('S3_UPDATE_REQUIRED')
        payload={k:v for k,v in body.items() if k!='request_id'}
        cid=body.get('request_id')
        if cid is not None:
            if not isinstance(cid,str) or not re.fullmatch(r'a_[A-Za-z0-9_-]{1,46}',cid):raise ValueError('Invalid request ID')
            prior=self.hub.get_result(cid)
            if prior:
                if prior.get('native_request')!=payload or prior.get('session_id')!=identity['session_id']:raise conflict('ID_CONFLICT')
                return dict(command_id=cid,status=prior['status'],transport='lan')
        raw=self.hub.gateway_state.get('online_music',{})
        if action in {'seek','timer'}:
            if raw.get('seek_supported' if action=='seek' else 'sleep_timer_supported') is not True:raise conflict('S3_UPDATE_REQUIRED')
            value=body.get('position_ms' if action=='seek' else 'minutes')
            maximum=max(0,raw.get('duration_ms',0)-60) if action=='seek' else 180
            if type(value) is not int or not 0<=value<=maximum:raise ValueError('Invalid player position/timer')
            if action=='seek' and (raw.get('phase') not in {'playing','paused','recovering'} or not raw.get('track_id')):raise conflict('MUSIC_NOT_SEEKABLE')
            async with self.lock:
                identity=self.identity('manual')
                if cid is not None:
                    prior=self.hub.get_result(cid)
                    if prior:
                        if prior.get('native_request')!=payload or prior.get('session_id')!=identity['session_id']:raise conflict('ID_CONFLICT')
                        return dict(command_id=cid,status=prior['status'],transport='lan')
                cid=cid or 'a_om_'+secrets.token_hex(10)
                # A seek replaces pending transport work; a timer never restarts a song.
                for row in self.hub.db.execute('SELECT id,request FROM lan_commands WHERE result IS NULL').fetchall():
                    old=json.loads(row[1])
                    if old.get('device')=='music' and old.get('state')==action:
                        self.hub.finish(row[0],dict(old,status='uncertain',reason='MUSIC_SUPERSEDED',timestamp=time.time()))
                command=dict(id=cid,device='music',state=action,authority='manual',session_id=identity['session_id'],
                    source='lan',user_id='',name=identity['name'],music_api=2,native_request=payload,
                    created_at=time.time(),expires_at=time.time()+15,previous_player_request=raw.get('request_id',''))
                packet=dict(type='online_music',id=cid,authority='manual',session_id=identity['session_id'],action=action)
                packet.update(position_ms=value) if action=='seek' else packet.update(timer_ms=value*60000)
                with self.hub.db:self.hub.db.execute('INSERT INTO lan_commands(id,request) VALUES (?,?)',(cid,json.dumps(command,ensure_ascii=False)))
                try:await asyncio.wait_for(self.hub.gateway.send_json(packet),timeout=1)
                except (TimeoutError,ConnectionError,RuntimeError):
                    self.hub.finish(cid,dict(command,status='uncertain',reason='LAN_SEND_UNCONFIRMED',timestamp=time.time()))
                    return dict(command_id=cid,status='uncertain',transport='lan')
                if action=='seek' and self.context:
                    self.context.setdefault('known_ids', set()).add(cid)
                    self.context['previous'] = self.context.get('current', '')
                    self.context['current'] = cid
                    self.context['last_position_ms'] = value
                return dict(command_id=cid,status='queued',transport='lan')
        if raw.get('exact_song_supported') is not True:raise conflict('S3_UPDATE_REQUIRED')
        if not self.context and self.last_queue_context and action in {'next', 'prev', 'mode'}:
            self.context = copy.deepcopy(self.last_queue_context)
        context=self.context or {}
        mode=body.get('mode',self.mode if (context.get('queue') or self.mode in {'shuffle','repeat_one'}) else 'sequential')
        if not isinstance(mode,str) or mode not in {'sequential','shuffle','repeat_one'}:raise ValueError('Invalid play mode')
        if action=='mode':
            if not context.get('queue'):
                lib_tracks = self._library_tracks()
                if lib_tracks and self.context:
                    self.context['queue'] = lib_tracks
                    self.context['queue_index'] = 0
                    context = self.context
                else:
                    raise conflict('ONLINE_PLAYLIST_EMPTY')
            if mode == 'shuffle' and len(context.get('queue', [])) <= 1:
                expanded_q, expanded_idx = self._expand_single_queue(context.get('queue', []), context.get('queue_index', 0))
                if self.context:
                    self.context['queue'] = expanded_q
                    self.context['queue_index'] = expanded_idx
                    context = self.context
            old=dict(device='music',state='repeat',authority=auth_mode,session_id=identity['session_id'],repeat=mode=='repeat_one')
            if cid:old['request_id']=cid
            result=await self.submit(old,native_request=payload)
            self.mode=mode
            if self.context:
                self.context['queue_remaining']=self.queue_remaining(len(self.context['queue']),self.context.get('queue_index',0),mode)
                self.last_queue_context = copy.deepcopy(self.context)
            return result
        if action=='play':
            rows=body.get('queue',[{'zing_id':body.get('zing_id'),'title':body.get('query',''),'artist':body.get('artist',''),'duration_ms':body.get('duration_ms',0),'thumbnail':body.get('thumbnail','')}])
            if not isinstance(rows,list) or not 1<=len(rows)<=64:raise ValueError('Invalid queue')
            queue=[];seen=set()
            for row in rows:
                if not isinstance(row,dict) or set(row)-{'zing_id','title','artist','duration_ms','thumbnail','id','query'}:raise ValueError('Invalid queue song')
                ident=row.get('zing_id');title=row.get('title') or row.get('query');artist=row.get('artist','')
                if not isinstance(ident,str) or not re.fullmatch(r'[A-Za-z0-9]{6,32}',ident) or ident in seen:raise ValueError('Invalid queue ID')
                if not isinstance(title,str) or not 1<=len(title.strip())<=190 or not isinstance(artist,str) or len(artist)>100 or any(ord(c)<32 for c in title+artist):raise ValueError('Invalid queue metadata')
                entry_item = dict(zing_id=ident,title=title.strip(),artist=artist.strip())
                if type(row.get('duration_ms')) is int and 0 <= row.get('duration_ms') <= 43200000:
                    entry_item['duration_ms'] = row['duration_ms']
                if isinstance(row.get('thumbnail'), str) and len(row.get('thumbnail')) <= 512:
                    entry_item['thumbnail'] = row['thumbnail']
                seen.add(ident);queue.append(entry_item)
            index=body.get('index',0)
            if type(index) is not int or not 0<=index<len(queue):raise ValueError('Invalid queue index')
            if mode == 'shuffle' and len(queue) <= 1 and 'queue' not in body:
                queue, index = self._expand_single_queue(queue, index)
            remaining=self.queue_remaining(len(queue),index,mode);history=[]
        else:
            queue=list(context.get('queue',[]));current=context.get('queue_index',0)
            if len(queue) <= 1:
                queue, current = self._expand_single_queue(queue, current)
            if not queue:raise conflict('ONLINE_PLAYLIST_EMPTY')
            remaining=list(context.get('queue_remaining',[]));history=list(context.get('history',[]))
            if action=='prev':
                if history:
                    index = history.pop()
                elif current > 0:
                    index = current - 1
                else:
                    index = len(queue) - 1
                remaining=[current]+[i for i in remaining if i!=current and i!=index]
            else:
                if not remaining:
                    if mode == 'shuffle':
                        remaining = self.refill_shuffle_cycle(len(queue), current)
                    elif len(queue) == 1:
                        remaining = [0]
                    else:
                        remaining = list(range(current + 1, len(queue))) + list(range(0, current + 1))
                if not remaining:raise conflict('ONLINE_PLAYLIST_END')
                index=remaining.pop(0);history.append(current)
                if len(history) > 64:
                    history = history[-64:]
            if not 0<=index<len(queue):raise conflict('ONLINE_PLAYLIST_END')
        volume=body.get('volume',raw.get('volume',40))
        if type(volume) is not int or not 0<=volume<=100:raise ValueError('Invalid volume')
        if 'repeat' in body and (type(body['repeat']) is not bool or body['repeat']!=(mode=='repeat_one')):raise ValueError('Invalid repeat')
        req_start_ms = body.get('start_ms', start_ms)
        if type(req_start_ms) is not int or req_start_ms < 0:
            req_start_ms = 0
        entry=queue[index]
        old=dict(device='music',state='play',authority=auth_mode,session_id=identity['session_id'],track=1,
                 volume=legacy_volume(volume),repeat=mode=='repeat_one',query=entry['title'],artist=entry['artist'])
        if cid:old['request_id']=cid
        result=await self.submit(old,native_request=payload,volume_percent=volume,exact_zing_id=entry['zing_id'],start_ms=req_start_ms)
        if self.context:
            self.context.update(queue=queue,queue_index=index,queue_remaining=remaining,history=history,catalog_id=0,
                                zing_id=entry['zing_id'],title=entry['title'],artist=entry['artist'])
            self.mode=mode;self.repeat=mode=='repeat_one';self.playlist=[]
            self.last_queue_context = copy.deepcopy(self.context)
        return result

    async def submit_online(self, body):
        has_queue_ctx = bool(
            (self.context and self.context.get('queue'))
            or (self.last_queue_context and self.last_queue_context.get('queue'))
        )
        if isinstance(body,dict) and (body.get('action') in {'seek','timer'} or
            (body.get('action')=='play' and ('zing_id' in body or 'queue' in body)) or
            (body.get('action') in {'next','prev','mode'} and has_queue_ctx)):
            return await self.extended(body)
        allowed = {'play': {'query','artist','volume','track','playlist','mode','repeat'},
                   'volume': {'volume'}, 'mode': {'mode','playlist'}, 'repeat': {'repeat'},
                   'pause': set(), 'resume': set(), 'stop': set(), 'next': set(), 'prev': set()}
        if not isinstance(body, dict) or not isinstance(body.get('action'), str) or body['action'] not in allowed:
            raise ValueError('Invalid online music action')
        action = body['action']
        if set(body) - (allowed[action] | {'action','request_id'}):
            raise ValueError('Invalid online music options')
        for key, limit in [('query',190),('artist',100)]:
            if key in body and (not isinstance(body[key], str) or len(body[key]) > limit or any(ord(c)<32 for c in body[key])):
                raise ValueError('Invalid song metadata')
        percent = body.get('volume', self.hub.gateway_state.get('online_music', {}).get('volume',40))
        if type(percent) is not int or not 0 <= percent <= 100 or (action == 'volume' and 'volume' not in body):
            raise ValueError('Online volume must be 0..100')
        if 'repeat' in body and type(body['repeat']) is not bool:
            raise ValueError('Invalid repeat')
        if 'mode' in body and (not isinstance(body['mode'],str) or body['mode'] not in {'sequential','shuffle','repeat_one'}):
            raise ValueError('Invalid mode')
        identity = self.identity('manual')
        payload = {k:v for k,v in body.items() if k != 'request_id'}
        cid = body.get('request_id')
        if cid is not None:
            if not isinstance(cid,str) or not re.fullmatch(r'a_[A-Za-z0-9_-]{1,46}',cid):
                raise ValueError('Invalid request ID')
            prior = self.hub.get_result(cid)
            if prior:
                if prior.get('native_request') != payload or prior.get('session_id') != identity['session_id']:
                    raise conflict('ID_CONFLICT')
                return dict(command_id=cid,status=prior['status'],transport='lan')
        old = dict(device='music',state=action,authority='manual',session_id=identity['session_id'])
        if cid is not None:
            old['request_id'] = cid
        if action in {'next','prev'}:
            active = self.context and self.hub.gateway_state.get('online_music',{}).get('request_id') == self.context['current'] and self.context.get('catalog_id',self.selected)
            ids = list(self.playlist) if active else [r['id'] for r in self.hub.catalog.get()['tracks']]
            if not ids:
                raise conflict('ONLINE_PLAYLIST_EMPTY')
            index = ids.index(self.selected) if active and self.selected in ids else (-1 if action == 'next' else len(ids))
            target = index + (1 if action == 'next' else -1)
            if not 0 <= target < len(ids):
                raise conflict('ONLINE_PLAYLIST_END')
            old.update(state='play',track=ids[target],volume=legacy_volume(percent),repeat=self.repeat,mode=self.mode,playlist=ids)
        elif action == 'play':
            if 'playlist' in body and 'track' not in body:
                raise ValueError('Playlist requires a catalog track')
            track = body.get('track',1)
            if type(track) is not int or not 1 <= track <= 9999:
                raise ValueError('Invalid catalog ID')
            if not body.get('query','').strip() and 'track' not in body:
                raise ValueError('Song name required')
            old.update(track=track,volume=legacy_volume(percent),repeat=body.get('repeat',body.get('mode')=='repeat_one'))
            for key in ['query','artist','playlist','mode']:
                if key in body: old[key] = body[key]
        elif action == 'volume': old['volume'] = legacy_volume(percent)
        elif action == 'mode': old.update(mode=body.get('mode'),playlist=body.get('playlist'))
        elif action == 'repeat':
            if 'repeat' not in body: raise ValueError('Repeat required')
            old['repeat'] = body['repeat']
        return await self.submit(old,native_request=payload,volume_percent=percent if old['state'] in {'play','volume'} else None)

    async def submit(self, body, *, source='lan', profile_revision=None, continuation=False,
                     native_request=None, volume_percent=None, exact_zing_id=None, start_ms=0):
        if volume_percent is None: volume_percent = body.get('volume_percent')
        if volume_percent is not None and (type(volume_percent) is not int or not 0<=volume_percent<=100):
            raise ValueError('Online volume must be 0..100')
        extra = options(body)
        if body.get('device') != 'music':
            raise ValueError('Expected music command')
        authority = body.get('authority', 'face')
        if authority == 'manual' and source != 'lan':
            raise ValueError('Manual authority requires LAN')
        async with self.lock:
            identity = self.identity(authority)
            if body.get('session_id') and body['session_id'] != identity['session_id']:
                raise conflict('SESSION_CHANGED')
            if not self.capable():
                raise conflict('S3_UPDATE_REQUIRED')
            cid = body.get('request_id')
            if cid is not None:
                if not isinstance(cid, str) or not re.fullmatch(r'a_[A-Za-z0-9_-]{1,46}', cid):
                    raise ValueError('Invalid request ID')
                prior = self.hub.get_result(cid)
                if prior is not None:
                    if (any(prior.get(k) != body.get(k) for k in ['device', 'state', *FIELDS])
                            or prior.get('session_id') != identity['session_id']
                            or prior.get('authority', 'face') != authority
                            or prior.get('native_request') != native_request
                            or prior.get('volume_percent') != volume_percent):
                        raise conflict('ID_CONFLICT')
                    return {'command_id': cid, 'status': prior['status'], 'transport': 'lan'}
            pending = self.hub.db.execute('SELECT request FROM lan_commands WHERE result IS NULL').fetchall()
            pending_music = [json.loads(row[0]) for row in pending if json.loads(row[0]).get('device') == 'music']
            if pending_music:
                if body['state'] in {'stop', 'pause'} or (native_request is not None and body['state']=='play'):
                    for old in pending_music:
                        self.hub.finish(old['id'], dict(old, status='uncertain', reason='MUSIC_SUPERSEDED', timestamp=time.time()))
                        await self.hub.broadcast({'type': 'result', 'result': self.hub.get_result(old['id'])})
                elif body['state'] != 'volume' or any(c['state'] not in {'play', 'resume'} for c in pending_music):
                    raise conflict('COMMAND_PENDING')
            action = body['state']
            query, artist = self.song(body) if action == 'play' else ('', '')
            if action == 'play':
                for track in body.get('playlist', []):
                    if track != body['track']:
                        self.song({'track': track})
            if action == 'mode':
                if body['mode'] != 'repeat_one':
                    for track in body['playlist']:
                        self.song({'track': track})
            cid = cid or 'a_om_' + secrets.token_hex(10)
            command = dict(id=cid, device='music', state=action, session_id=identity['session_id'],
                           user_id=identity['user_id'], name=identity['name'], source=source,
                           created_at=time.time(), expires_at=time.time() + (180 if action in {'play', 'resume'} else 10),
                           authority=authority, **extra)
            command['previous_player_request'] = self.hub.gateway_state.get('online_music', {}).get('request_id', '')
            if native_request is not None: command.update(music_api=2,native_request=native_request)
            if volume_percent is not None: command['volume_percent'] = volume_percent
            if profile_revision is not None:
                command['profile_revision'] = profile_revision
            if source == 'lan' and not continuation:
                run = self.hub.scenes.snapshot()
                if run and run['status'] in {'waiting', 'running'}:
                    self.hub.scenes.cancel(self.hub.session.get('session_id', ''), 'MANUAL_OVERRIDE')
            packet = dict(type='online_music', id=cid, authority=authority,
                          session_id=identity['session_id'], action=action)
            if action == 'play':
                packet.update(query=query, artist=artist, volume=volume_percent if volume_percent is not None else round(body['volume'] * 100 / 30))
                if exact_zing_id:packet['zing_id']=exact_zing_id
                if type(start_ms) is int and start_ms > 0:
                    packet['start_ms'] = start_ms
            elif action == 'volume':
                packet['volume'] = volume_percent if volume_percent is not None else round(body['volume'] * 100 / 30)
            elif action in {'mode', 'repeat'}:
                # Playback sequencing belongs to this controller. The S3 confirms
                # a no-op control so an absent gateway cannot produce success.
                packet['action'] = 'status'
            with self.hub.db:
                self.hub.db.execute('INSERT INTO lan_commands(id,request) VALUES (?,?)',
                                    (cid, json.dumps(command, ensure_ascii=False)))
            try:
                await asyncio.wait_for(self.hub.gateway.send_json(packet), timeout=1)
            except (TimeoutError, ConnectionError, RuntimeError):
                self.hub.finish(cid, dict(command, status='uncertain', reason='LAN_SEND_UNCONFIRMED', timestamp=time.time()))
                await self.hub.broadcast({'type':'result','result':self.hub.get_result(cid)})
                return {'command_id': cid, 'status': 'uncertain', 'transport': 'lan'}
            if action == 'play':
                prior_known = set(self.context.get('known_ids', set())) if self.context else set()
                if self.context and self.context.get('current'):
                    prior_known.add(self.context['current'])
                gw_req = self.hub.gateway_state.get('online_music', {}).get('request_id', '')
                if gw_req:
                    prior_known.add(gw_req)
                prior_known.add(cid)
                self.selected = body['track']
                self.mode = body.get('mode', 'repeat_one' if body['repeat'] else 'sequential')
                self.repeat = body['repeat']
                ids = list(body.get('playlist', [body['track']]))
                self.playlist = ids
                remaining = ids[ids.index(body['track']) + 1:] if body['track'] in ids else []
                if self.mode == 'shuffle':
                    if len(ids) == 1:
                        remaining = [ids[0]]
                    else:
                        remaining = [n for n in ids if n != body['track']]
                        random.SystemRandom().shuffle(remaining)
                self.context = dict(
                    command=command,
                    current=cid,
                    remaining=remaining,
                    query=query,
                    artist=artist,
                    zing_id=exact_zing_id or '',
                    known_ids=prior_known,
                    ever_played=False,
                    paused_by_user=False,
                    stopped_by_user=False,
                    was_interrupted_by_network=False,
                    last_position_ms=start_ms if type(start_ms) is int and start_ms > 0 else 0,
                )
                row = next((r for r in self.hub.catalog.get()['tracks'] if r['id']==body['track']),None)
                self.context['catalog_id'] = body['track'] if (not body.get('query') or (row and row['title'].casefold()==query.casefold())) else 0
                if native_request is not None and native_request.get('action')=='play' and 'track' not in native_request:
                    self.context['catalog_id'] = 0
                self.context['previous'] = gw_req
                self.context['seen'] = False
            elif action == 'stop':
                self.context = None
                self.last_queue_context = None
            elif action == 'mode':
                self.adopt_current(identity,authority)
                self.mode, self.repeat = body['mode'], body['mode'] == 'repeat_one'
                self.playlist = list(body['playlist'])
                if self.context:
                    self.context['command']['playlist'] = list(body['playlist'])
                    ids = list(body['playlist'])
                    selected = self.context.get('catalog_id',self.selected)
                    self.context['remaining'] = ids[ids.index(selected)+1:] if selected in ids else ids
                    if self.mode == 'shuffle':
                        if len(ids) == 1:
                            self.context['remaining'] = [ids[0]]
                        else:
                            self.context['remaining'] = [n for n in ids if n != selected]
                            random.SystemRandom().shuffle(self.context['remaining'])
            elif action == 'repeat':
                self.adopt_current(identity,authority)
                self.repeat = body['repeat']
                self.mode = 'repeat_one' if self.repeat else 'sequential'
            elif action == 'volume' and self.context:
                self.context['command']['volume'] = body['volume']
                if volume_percent is not None: self.context['command']['volume_percent'] = volume_percent
                else: self.context['command'].pop('volume_percent',None)
            elif action in {'pause', 'resume'} and self.context:
                self.context.setdefault('known_ids', set()).add(cid)
                if self.context.get('current'):
                    self.context['known_ids'].add(self.context['current'])
                self.context['previous'] = self.context.get('current', '')
                self.context['current'] = cid
                self.context['paused_by_user'] = (action == 'pause')
                if action == 'pause':
                    self.context['was_interrupted_by_network'] = False
            print(f'[S3 MUSIC] {cid}: {action} queued; authority={authority}', flush=True)
            return {'command_id': cid, 'status': 'queued', 'transport': 'lan'}

    async def observe(self, value):
        feedback, error = value.get('control_id'), value.get('control_error', '')
        rows = list(self.hub.db.execute('SELECT id,request FROM lan_commands WHERE result IS NULL'))
        for cid, raw in rows:
            command = json.loads(raw)
            if command.get('device') != 'music':
                continue
            phase = value.get('phase')
            matches = value.get('request_id') == cid
            done = False
            reason = ''
            if feedback == cid and error:
                done, reason = True, error
            elif (command['state'] in {'play', 'resume'} and value.get('request_id')
                  and value['request_id'] not in {cid, command.get('previous_player_request', '')}):
                result = dict(command, status='uncertain', reason='MUSIC_SUPERSEDED', timestamp=time.time())
                self.hub.finish(cid, result)
                await self.hub.broadcast({'type': 'result', 'result': self.hub.get_result(cid)})
                continue
            elif matches and phase == 'error':
                done, reason = True, value.get('error') or 'ONLINE_MUSIC_ERROR'
            elif command['state'] in {'play', 'resume'}:
                done = matches and phase in {'playing', 'finished'}
            elif command['state'] == 'seek':
                done = matches and phase in {'playing','paused','finished'} and (feedback == cid or value.get('seek_control_id') == cid)
            elif command['state'] == 'timer':
                done = feedback == cid or value.get('timer_control_id') == cid
            elif command['state'] == 'volume':
                done = (feedback == cid or value.get('volume_control_id') == cid) and value.get('volume') == command.get('volume_percent',round(command['volume'] * 100 / 30))
            elif command['state'] in {'mode', 'repeat'}:
                done = feedback == cid or value.get('status_control_id') == cid
            else:
                done = matches and phase == ('paused' if command['state'] == 'pause' else 'stopped')
            if done:
                result = dict(command, status='rejected' if reason else 'applied',
                              reason=reason or 'S3_ONLINE_MUSIC_' + command['state'].upper(),
                              music=self.snapshot(), online_music=self.shared_snapshot(), timestamp=time.time())
                telemetry = self.hub.gateway_state.get('telemetry', {})
                if all(type(telemetry.get(k)) in (int, float) for k in ('gateway_boot', 'gateway_rx_ms')):
                    result.update(gateway_boot=telemetry['gateway_boot'], gateway_ack_ms=telemetry['gateway_rx_ms'])
                self.hub.finish(cid, result)
                await self.hub.broadcast({'type': 'result', 'result': self.hub.get_result(cid)})
                print(f"[S3 MUSIC] {cid}: {result['status']} ({result['reason']})", flush=True)
        context = self.context
        if not context:
            return
        current = value.get('request_id')
        phase = value.get('phase')
        known = context.setdefault('known_ids', set())
        if context.get('current'):
            known.add(context['current'])
        if (current and current != context['current'] and value.get('action') in {'pause','resume','seek'}
                and value.get('track_id') and value['track_id']==context.get('track_id')):
            known.add(current)
            context['current'] = current
        if current == context['current']:
            context['seen'] = True
            if value.get('track_id'): context['track_id'] = value['track_id']
            if type(value.get('position_ms')) in (int, float) and value.get('position_ms', 0) >= 0:
                context['last_position_ms'] = int(value['position_ms'])
            if phase in {'playing', 'paused', 'buffering', 'finished'}:
                context['ever_played'] = True
            if phase == 'playing':
                context['was_interrupted_by_network'] = False
                context['resuming_in_progress'] = False
            if phase in {'playing','paused','finished'} and type(value.get('volume')) is int:
                context['command']['volume_percent'] = value['volume']
                context['command']['volume'] = legacy_volume(value['volume'])
        if current and current != context['current']:
            if (not context.get('seen') and current == context.get('previous')) or current in known:
                return
            # A new external voice/direct command owns the player now.
            self.context = None
            self.last_queue_context = None
            return

        # Auto-resume after network/WebSocket reconnect when playback was interrupted by network (and not paused by user)
        if (context.get('was_interrupted_by_network') and not context.get('paused_by_user')
                and not context.get('stopped_by_user') and not context.get('resuming_in_progress')
                and phase in {'stopped', 'error'}):
            try:
                auth = context.get('command', {}).get('authority', 'manual')
                sid = context.get('command', {}).get('session_id', '')
                resume_ms = int(context.get('last_position_ms') or 0)
                context['resuming_in_progress'] = True
                if context.get('queue'):
                    q = list(context['queue'])
                    idx = context.get('queue_index', 0)
                    rem = list(context.get('queue_remaining', []))
                    hist = list(context.get('history', []))
                    vol = value.get('volume', context.get('command', {}).get('volume_percent', 40))
                    await self.extended(
                        dict(action='play', queue=q, index=idx, mode=self.mode, volume=vol, start_ms=resume_ms),
                        internal_authority=auth,
                        internal_session_id=sid if auth == 'face' else None,
                        start_ms=resume_ms,
                    )
                    if self.context:
                        self.context.update(queue_remaining=rem, history=hist, was_interrupted_by_network=False, resuming_in_progress=False)
                        self.last_queue_context = copy.deepcopy(self.context)
                else:
                    cmd = context['command']
                    identity = self.identity(auth)
                    if auth == 'face' and identity['session_id'] != sid:
                        self.context = None
                        return
                    body = dict(
                        device='music',
                        state='play',
                        session_id=identity['session_id'],
                        authority=auth,
                        track=self.selected or 1,
                        volume=cmd.get('volume', 8),
                        repeat=self.repeat,
                        query=context.get('query', ''),
                        artist=context.get('artist', ''),
                    )
                    rem = list(context.get('remaining', []))
                    mode = self.mode
                    playlist, selected = list(self.playlist), context.get('catalog_id', self.selected)
                    await self.submit(
                        body,
                        source=cmd.get('source', 'lan'),
                        continuation=True,
                        volume_percent=cmd.get('volume_percent'),
                        exact_zing_id=context.get('zing_id') or None,
                        start_ms=resume_ms,
                    )
                    self.mode = mode
                    self.playlist = playlist
                    if self.context:
                        self.context['remaining'] = rem
                        self.context['catalog_id'] = selected
                        self.context['was_interrupted_by_network'] = False
                        self.context['resuming_in_progress'] = False
                return
            except (web.HTTPException, ValueError):
                context['resuming_in_progress'] = False
                return

        if phase != 'finished' or current != context['current']:
            return
        if context.get('advancing_from') == current:
            return
        if context.get('queue'):
            try:
                queue = list(context['queue'])
                index = context.get('queue_index', 0)
                remaining = list(context.get('queue_remaining', []))
                history = list(context.get('history', []))
                if not self.repeat:
                    if len(queue) <= 1 and self.mode == 'shuffle':
                        queue, index = self._expand_single_queue(queue, index)
                        context['queue'] = queue
                        context['queue_index'] = index
                    if not remaining:
                        if self.mode == 'shuffle':
                            remaining = self.refill_shuffle_cycle(len(queue), index)
                        else:
                            self.last_queue_context = copy.deepcopy(context)
                            self.context = None
                            return
                    next_index = remaining.pop(0)
                    history.append(index)
                    if len(history) > 64:
                        history = history[-64:]
                    index = next_index
                context['advancing_from'] = current
                auth = context.get('command', {}).get('authority', 'manual')
                sid = context.get('command', {}).get('session_id', '')
                body = dict(
                    action='play',
                    queue=queue,
                    index=index,
                    mode=self.mode,
                    volume=value.get('volume', context.get('command', {}).get('volume_percent', 40)),
                )
                await self.extended(
                    body,
                    internal_authority=auth,
                    internal_session_id=sid if auth == 'face' else None,
                )
                if self.context:
                    self.context.update(queue=queue, queue_index=index, queue_remaining=remaining, history=history, advancing_from=None)
                    self.last_queue_context = copy.deepcopy(self.context)
            except web.HTTPConflict as exc:
                context['advancing_from'] = None
                if 'MANUAL_CONTROL_NOT_READY' not in exc.text and 'COMMAND_PENDING' not in exc.text:
                    self.last_queue_context = copy.deepcopy(context)
                    self.context = None
            except (web.HTTPException, ValueError):
                self.last_queue_context = copy.deepcopy(context)
                self.context = None
            return
        command = context['command']
        try:
            identity = self.identity(command.get('authority', 'face'))
            if identity['session_id'] != command['session_id']:
                self.context = None
                return
            if self.repeat:
                number = self.selected
            elif context['remaining']:
                number = context['remaining'].pop(0)
            elif self.mode == 'shuffle' and self.playlist:
                refilled = self.refill_playlist_shuffle(self.playlist, self.selected)
                if not refilled:
                    self.context = None
                    return
                number = refilled.pop(0)
                context['remaining'] = refilled
            else:
                self.context = None
                return
            context['advancing_from'] = current
            body = dict(device='music', state='play', session_id=identity['session_id'],
                        authority=command.get('authority', 'face'), track=number,
                        volume=command.get('volume', 8), repeat=self.repeat)
            if self.repeat:
                body.update(query=context['query'], artist=context['artist'])
            remaining = list(context['remaining'])
            mode = self.mode
            playlist, selected = list(self.playlist), context.get('catalog_id',self.selected)
            await self.submit(body, source=command['source'], continuation=True,volume_percent=command.get('volume_percent'))
            self.mode = mode
            self.playlist = playlist
            if self.context:
                self.context['remaining'] = remaining
                self.context['advancing_from'] = None
                if self.repeat: self.context['catalog_id'] = selected
        except (web.HTTPException, ValueError):
            self.context = None

    def disconnected(self):
        if not self.context:
            return
        if not self.context.get('ever_played'):
            self.context = None
            return
        if not self.context.get('paused_by_user') and not self.context.get('stopped_by_user'):
            self.context['was_interrupted_by_network'] = True
            self.context['resuming_in_progress'] = False
        if self.context.get('queue'):
            self.last_queue_context = copy.deepcopy(self.context)
