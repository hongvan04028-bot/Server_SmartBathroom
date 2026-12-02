"""S3 online music: the tested Zing adapter, local Opus cache, authenticated LAN.

The S3 keeps XiaoZhi's existing Opus decoder/I2S owner. No second speech server,
Arduino core, or external FFmpeg installation is required on Windows.
"""
from __future__ import annotations

import asyncio
import base64
import io
from collections import OrderedDict
from dataclasses import dataclass
import functools
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import struct
import tempfile
import time
import unicodedata

import aiohttp
from aiohttp import web

from online_music_vendor.music_core import DemoError
from online_music_vendor.zing_provider import ZingProvider, safe_cdn_url

RATE, FRAME_MS, MAX_PACKET = 24000, 60, 2048
STREAM_HEADER = struct.pack('!4sBBIH', b'SBOP', 1, 1, RATE, FRAME_MS)
MAX_SOURCE_BYTES = 32 * 1024 * 1024
MAX_CACHE_BYTES = 128 * 1024 * 1024
ID = re.compile(r'zing_[a-f0-9]{20}')


def ffmpeg_executable():
    try:
        import imageio_ffmpeg
        path = imageio_ffmpeg.get_ffmpeg_exe()
        if Path(path).is_file():
            return path
    except (ImportError, RuntimeError, OSError):
        pass
    path = shutil.which('ffmpeg')
    if not path:
        raise DemoError('MUSIC_DEPENDENCY_MISSING',
                        'Cài backend/requirements-online-music.txt rồi chạy lại server.', 503)
    return path


def opus_duration(packet):
    if not packet:
        raise ValueError('Empty Opus packet')
    toc = packet[0]
    config, code = toc >> 3, toc & 3
    micros = ([10000, 20000, 40000, 60000][config & 3] if config < 12 else
              (20000 if config & 1 else 10000) if config < 16 else
              [2500, 5000, 10000, 20000][config & 3])
    count = 1 if code == 0 else 2 if code in (1, 2) else (packet[1] & 63 if len(packet) > 1 else 0)
    if not count or micros * count > 120000 or micros * count % 1000:
        raise ValueError('Invalid Opus duration')
    return micros * count // 1000


def opus_packets(path):
    """Read complete, mono 24 kHz Opus packets from one FFmpeg-produced Ogg file."""
    head = tags = ended = False
    packet = bytearray()
    sequence = 0
    serial = None
    with Path(path).open('rb') as stream:
        while True:
            header = stream.read(27)
            if not header:
                break
            if len(header) != 27 or header[:5] != b'OggS\x00' or ended:
                raise ValueError('Invalid Ogg page')
            page_serial, page_sequence = struct.unpack_from('<II', header, 14)
            if serial is None:
                serial = page_serial
            if page_serial != serial or page_sequence != sequence:
                raise ValueError('Invalid Ogg sequence')
            sequence += 1
            if bool(header[5] & 1) != bool(packet):
                raise ValueError('Invalid Ogg continuation')
            segments = stream.read(header[26])
            if len(segments) != header[26]:
                raise ValueError('Truncated Ogg segments')
            for length in segments:
                data = stream.read(length)
                if len(data) != length:
                    raise ValueError('Truncated Ogg packet')
                packet.extend(data)
                if len(packet) > MAX_PACKET:
                    raise ValueError('Opus packet too large')
                if length == 255:
                    continue
                raw = bytes(packet)
                packet.clear()
                if not head:
                    if (len(raw) < 19 or raw[:8] != b'OpusHead' or raw[9] != 1
                            or struct.unpack_from('<I', raw, 12)[0] != RATE or raw[18] != 0):
                        raise ValueError('Unsupported Opus header')
                    head = True
                elif not tags:
                    if not raw.startswith(b'OpusTags'):
                        raise ValueError('Missing OpusTags')
                    tags = True
                else:
                    if opus_duration(raw) != FRAME_MS:
                        raise ValueError('Unsupported Opus frame duration')
                    yield raw
            ended = bool(header[5] & 4)
    if not head or not tags or not ended or packet:
        raise ValueError('Incomplete Ogg stream')


def validate_cache(path):
    count = sum(1 for _ in opus_packets(path))
    if not count:
        raise ValueError('No audio packets')
    return count * FRAME_MS


def music_errors(handler):
    @functools.wraps(handler)
    async def wrapped(self, request):
        try:
            return await handler(self, request)
        except DemoError as exc:
            return web.json_response({'ok': False, 'error': exc.code, 'message': exc.message}, status=exc.status)
        except (aiohttp.ClientError, asyncio.TimeoutError):
            return web.json_response({'ok': False, 'error': 'MUSIC_NETWORK_ERROR'}, status=502)
    return wrapped


@dataclass
class Ticket:
    track: str
    authority: str
    session: str
    expires: float


class OnlineMusic:
    def __init__(self, bridge, hub, cache_dir=None):
        self.bridge, self.hub = bridge, hub
        self.cache_dir = Path(cache_dir or Path(__file__).with_name('.online_music_cache'))
        self.session = None
        self.provider = None
        self.cache = OrderedDict()
        self.tickets = OrderedDict()
        self.prepare_lock = asyncio.Lock()
        self.prepare_generation = 0
        self._preparing_id = None
        self._abort_check = None
        self.mobile_covers = OrderedDict()

    @staticmethod
    def _client_disconnected(request):
        return request is not None and (request.transport is None or request.transport.is_closing())

    async def start(self, app):
        self.session = aiohttp.ClientSession(cookie_jar=aiohttp.CookieJar(),
            timeout=aiohttp.ClientTimeout(total=90, connect=10, sock_read=20))
        self.provider = ZingProvider(self.session, {'api_version': '1.6.34'})

    async def close(self, app):
        if self.session is not None:
            await self.session.close()

    def gateway_auth(self, request):
        key = self.bridge.cfg.get('gateway_key', '')
        if (len(key) < 32 or not hmac.compare_digest(request.headers.get('X-Gateway-Key', ''), key)
                or request.headers.get('X-Room-Id') != self.bridge.cfg['room_id']):
            raise DemoError('UNAUTHORIZED_GATEWAY', 'Gateway chưa được xác thực.', 401)

    def authority(self, mode):
        if mode == 'face' and self.hub.valid():
            return self.hub.session['session_id']
        if mode == 'manual' and self.hub.manual_ready():
            return self.hub.control_id
        raise DemoError('FACE_REQUIRED' if mode == 'face' else 'MANUAL_CONTROL_NOT_READY',
                        'Cần phiên Face hợp lệ.' if mode == 'face' else 'S3/DevKit chưa sẵn sàng.', 403)

    def ticket(self, request, track, streaming=False):
        self.gateway_auth(request)
        token = request.headers.get('X-Playback-Token', '')
        value = self.tickets.get(token)
        if not value or value.track != track or value.expires < time.monotonic():
            raise DemoError('PLAYBACK_EXPIRED', 'Yêu cầu phát đã hết hạn.', 403)
        if streaming and value.authority == 'manual':
            if not self.hub.control_id or self.hub.control_id != value.session:
                raise DemoError('SESSION_CHANGED', 'Phiên sử dụng đã thay đổi.', 403)
            return value
        if self.authority(value.authority) != value.session:
            raise DemoError('SESSION_CHANGED', 'Phiên sử dụng đã thay đổi.', 403)
        return value

    @music_errors
    async def health(self, request):
        self.gateway_auth(request)
        try:
            ffmpeg_executable()
            available = True
        except DemoError:
            available = False
        return web.json_response({'ok': True, 'online_music': True, 'transcoder_available': available,
                                  'transport': 'SBOP/1', 'sample_rate': RATE, 'frame_ms': FRAME_MS})

    async def download(self, url, destination):
        for _ in range(5):
            if self._abort_check and self._abort_check():
                raise DemoError('PREPARATION_CANCELLED', 'Yêu cầu chuẩn bị nhạc đã bị hủy.', 499)
            if not safe_cdn_url(url):
                raise DemoError('ZING_INVALID_STREAM_URL', 'URL không thuộc CDN được hỗ trợ.', 502)
            async with self.session.get(url, allow_redirects=False,
                    headers={'Accept-Encoding': 'identity', 'User-Agent': 'AI-Music-S3-Demo/2.2'}) as response:
                if response.status in {301, 302, 303, 307, 308}:
                    from urllib.parse import urljoin
                    url = urljoin(url, response.headers.get('Location', ''))
                    continue
                if response.status != 200:
                    raise DemoError('SOURCE_HTTP_ERROR', f'Nguồn nhạc trả HTTP {response.status}.', 502)
                content_type = response.headers.get('Content-Type', '').split(';', 1)[0].lower()
                if content_type not in {'audio/mpeg', 'audio/mp3', 'application/octet-stream', 'binary/octet-stream'}:
                    raise DemoError('NOT_MP3', 'Nguồn nhạc không trả MP3.', 502)
                count = 0
                with Path(destination).open('wb') as stream:
                    async for chunk in response.content.iter_chunked(16384):
                        if self._abort_check and self._abort_check():
                            raise DemoError('PREPARATION_CANCELLED', 'Yêu cầu chuẩn bị nhạc đã bị hủy.', 499)
                        count += len(chunk)
                        if count > MAX_SOURCE_BYTES:
                            raise DemoError('TRACK_TOO_LARGE', 'Bài vượt giới hạn 32 MiB của bộ thử.', 413)
                        stream.write(chunk)
                if count == 0:
                    raise DemoError('EMPTY_TRACK', 'Nguồn nhạc rỗng.', 502)
                return
        raise DemoError('SOURCE_REDIRECT_ERROR', 'Nguồn nhạc chuyển hướng quá nhiều.', 502)

    async def prepare(self, track, request=None):
        ident = track['id']
        if not isinstance(ident, str) or not ID.fullmatch(ident):
            raise DemoError('INVALID_TRACK', 'ID bài không hợp lệ.')
        cached = self.cache.get(ident)
        if cached and cached[0].is_file():
            self.cache.move_to_end(ident)
            return cached
        if self._preparing_id is not None and self._preparing_id != ident:
            self.prepare_generation += 1
        async with self.prepare_lock:
            if self._client_disconnected(request):
                raise DemoError('PREPARATION_CANCELLED', 'Yêu cầu chuẩn bị nhạc đã bị hủy.', 499)
            cached = self.cache.get(ident)
            if cached and cached[0].is_file():
                self.cache.move_to_end(ident)
                return cached
            self.prepare_generation += 1
            gen = self.prepare_generation
            self._preparing_id = ident
            def should_abort():
                return self.prepare_generation != gen or self._client_disconnected(request)
            self._abort_check = should_abort
            try:
                executable = ffmpeg_executable()
                self.cache_dir.mkdir(parents=True, exist_ok=True)
                destination = self.cache_dir / (ident + '.ogg')
                # Cache is reproducible audio data; stale files from previous runs are bounded too.
                existing = sorted(self.cache_dir.glob('zing_*.ogg'), key=lambda p: p.stat().st_mtime)
                total = sum(p.stat().st_size for p in existing)
                while existing and total > MAX_CACHE_BYTES - 16 * 1024 * 1024:
                    old = existing.pop(0)
                    if old == destination:
                        continue
                    total -= old.stat().st_size
                    old.unlink(missing_ok=True)
                with tempfile.TemporaryDirectory(prefix='prepare_', dir=self.cache_dir) as temp:
                    source, output = Path(temp) / 'source.mp3', Path(temp) / 'output.ogg'
                    print(f'[ONLINE MUSIC] downloading {ident}', flush=True)
                    url = await self.provider.streaming(track['zing_id'])
                    if should_abort():
                        raise DemoError('PREPARATION_CANCELLED', 'Yêu cầu chuẩn bị nhạc đã bị hủy.', 499)
                    await self.download(url, source)
                    if should_abort():
                        raise DemoError('PREPARATION_CANCELLED', 'Yêu cầu chuẩn bị nhạc đã bị hủy.', 499)
                    print(f'[ONLINE MUSIC] transcoding {ident}', flush=True)
                    command = [executable, '-hide_banner', '-loglevel', 'error', '-nostdin', '-y',
                        '-protocol_whitelist', 'file,pipe', '-f', 'mp3', '-i', str(source),
                        '-map', '0:a:0', '-vn', '-t', '1801', '-ac', '1', '-ar', str(RATE),
                        '-c:a', 'libopus', '-b:a', '64000', '-vbr', 'off', '-frame_duration', str(FRAME_MS),
                        '-application', 'audio', '-map_metadata', '-1', '-f', 'ogg', str(output)]
                    process = await asyncio.create_subprocess_exec(*command, stdout=asyncio.subprocess.DEVNULL,
                                                                   stderr=asyncio.subprocess.DEVNULL)
                    try:
                        deadline = time.monotonic() + 75
                        while process.returncode is None:
                            if should_abort():
                                print(f'[ONLINE MUSIC] aborting transcode {ident}', flush=True)
                                raise DemoError('PREPARATION_CANCELLED', 'Yêu cầu chuẩn bị nhạc đã bị hủy.', 499)
                            remaining = deadline - time.monotonic()
                            if remaining <= 0:
                                raise TimeoutError()
                            try:
                                await asyncio.wait_for(asyncio.shield(process.wait()), min(0.2, remaining))
                            except TimeoutError:
                                continue
                        code = process.returncode
                    except BaseException:
                        if process.returncode is None:
                            process.kill()
                        await process.wait()
                        raise
                    if code != 0 or not output.is_file():
                        raise DemoError('TRANSCODE_FAILED', 'Không chuyển được nguồn nhạc sang Opus.', 502)
                    try:
                        duration = await asyncio.to_thread(validate_cache, output)
                    except ValueError:
                        raise DemoError('INVALID_OPUS_STREAM', 'Luồng Opus không tương thích S3.', 502) from None
                    if duration > 1800060:
                        raise DemoError('TRACK_TOO_LONG', 'Bản tích hợp hỗ trợ bài tối đa 30 phút.', 413)
                    if should_abort():
                        raise DemoError('PREPARATION_CANCELLED', 'Yêu cầu chuẩn bị nhạc đã bị hủy.', 499)
                    os.replace(output, destination)
                self.cache[ident] = (destination, duration)
                self.cache.move_to_end(ident)
                while len(self.cache) > 24:
                    _, (old, _) = self.cache.popitem(last=False)
                    old.unlink(missing_ok=True)
                print(f'[ONLINE MUSIC] prepared {ident}; duration_ms={duration}', flush=True)
                return destination, duration
            finally:
                self._preparing_id = None
                self._abort_check = None

    @music_errors
    async def resolve(self, request):
        try:
            async with asyncio.timeout(90):
                return await self.resolve_song(request)
        except TimeoutError:
            print('[ONLINE MUSIC] preparation timed out (90 s)', flush=True)
            raise DemoError('MUSIC_PREPARATION_TIMEOUT', 'Chuẩn bị bài quá 90 giây; kiểm tra mạng laptop rồi thử lại.', 504) from None

    async def resolve_song(self, request):
        self.gateway_auth(request)
        body = await request.json()
        if not isinstance(body, dict) or set(body) - {'query', 'artist', 'authority', 'session_id', 'zing_id'}:
            raise DemoError('INVALID_REQUEST', 'Cần query, artist và authority.')
        query, artist, mode = body.get('query'), body.get('artist', ''), body.get('authority', 'face')
        if (not isinstance(query, str) or not 1 <= len(query.strip()) <= 190
                or not isinstance(artist, str) or len(artist) > 100 or mode not in {'face', 'manual'}):
            raise DemoError('INVALID_REQUEST', 'Tên bài hoặc quyền điều khiển không hợp lệ.')
        if mode == 'manual' and body.get('session_id') and body.get('session_id') == self.hub.control_id and self.hub.online():
            sid = self.hub.control_id
        else:
            sid = self.authority(mode)
        if body.get('session_id', sid) != sid:
            raise DemoError('SESSION_CHANGED', 'Phiên đã đổi trước khi tìm bài.', 403)
        track = await asyncio.wait_for(self.provider.resolve_id(body['zing_id']) if body.get('zing_id') else self.provider.resolve(query.strip(), artist.strip(), parse_artist=not artist), 35)
        if track.get('duration_seconds', 0) > 1800:
            raise DemoError('TRACK_TOO_LONG', 'Bản tích hợp hỗ trợ bài tối đa 30 phút.', 413)
        _, duration = await self.prepare(track, request)
        if mode == 'manual' and sid == self.hub.control_id and self.hub.online():
            pass
        elif self.authority(mode) != sid:
            raise DemoError('SESSION_CHANGED', 'Phiên đã thay đổi trong lúc chuẩn bị nhạc.', 403)
        token = secrets.token_urlsafe(24)
        self.tickets[token] = Ticket(track['id'], mode, sid, time.monotonic() + 1800)
        while len(self.tickets) > 48:
            self.tickets.popitem(last=False)
        return web.json_response({'ok': True, 'id': track['id'], 'title': unicodedata.normalize('NFC', track['title']),
            'artist': unicodedata.normalize('NFC', track['artist']), 'zing_id': track.get('zing_id',''), 'album': track['album'], 'duration_ms': duration,
            'stream_path': '/music/stream/' + track['id'] + '.sbop',
            'cover_path': '/music/cover/' + track['id'] + '.rgb', 'playback_token': token,
            'sample_rate': RATE, 'frame_ms': FRAME_MS, 'session_id': sid})

    @music_errors
    async def stream(self, request):
        ident = request.match_info['track']
        try:
            start = int(request.query.get('start_ms', '0'))
        except ValueError:
            raise DemoError('INVALID_POSITION', 'Vị trí phát không hợp lệ.') from None
        self.ticket(request, ident, streaming=True)
        cached = self.cache.get(ident)
        if not cached or not cached[0].is_file() or not 0 <= start < cached[1]:
            raise DemoError('TRACK_NOT_READY', 'Bài chưa có trong bộ nhớ đệm hoặc vị trí đã hết bài.', 404)
        response = web.StreamResponse(headers={'Content-Type': 'application/x-smartbathroom-opus',
                                               'Cache-Control': 'no-store'})
        try:
            await response.prepare(request)
            await response.write(STREAM_HEADER)
            buffer = bytearray()
            for index, packet in enumerate(opus_packets(cached[0])):
                if index < start // FRAME_MS:
                    continue
                buffer.extend(struct.pack('!H', len(packet)))
                buffer.extend(packet)
                if len(buffer) >= 4096:
                    self.ticket(request, ident, streaming=True)
                    await response.write(buffer)
                    buffer.clear()
            buffer.extend(b'\x00\x00')  # Explicit successful EOF; truncated TCP is an error.
            self.ticket(request, ident, streaming=True)
            await response.write(buffer)
            await response.write_eof()
        except (OSError, aiohttp.ClientError, asyncio.TimeoutError, ValueError, DemoError) as error:
            response.force_close()
            if request.transport is not None:
                request.transport.close()
            detail = error.code if isinstance(error, DemoError) else type(error).__name__
            print(f'[ONLINE MUSIC] stream closed track={ident}; error={type(error).__name__}; reason={detail}', flush=True)
        return response

    @music_errors
    async def cover(self, request):
        ident = request.match_info['track']
        self.ticket(request, ident)
        track = self.provider.tracks.get(ident)
        raw = await self.provider.artwork(track, 96) if track else None
        if raw is None:
            raise web.HTTPNotFound()
        return web.Response(body=raw, content_type='application/octet-stream')

    async def state(self, request):
        return web.json_response({'gateway_online': self.hub.online(),
                                  'online_music': self.hub.s3_music.shared_snapshot(),
                                  'gateway_memory': self.hub.gateway_state.get('gateway_memory', {}) if self.hub.online() else {},
                                  'last_gateway_disconnect': self.hub.gateway_diagnostics,
                                  'personalization': self.hub.scenes.snapshot()})

    @music_errors
    async def mobile_cover(self, request):
        ident = request.match_info['track']
        if not ID.fullmatch(ident): raise web.HTTPNotFound()
        track = self.provider.tracks.get(ident)
        if not track: raise web.HTTPNotFound()
        if ident not in self.mobile_covers:
            raw = await self.provider.artwork(track, 192)
            if raw is None or len(raw) != 192*192*2: raise web.HTTPNotFound()
            from PIL import Image
            def convert():
                pixels = bytearray()
                for i in range(0,len(raw),2):
                    n=(raw[i]<<8)|raw[i+1];r=(n>>11)&31;g=(n>>5)&63;b=n&31
                    pixels.extend(((r<<3)|(r>>2),(g<<2)|(g>>4),(b<<3)|(b>>2)))
                out=io.BytesIO();Image.frombytes('RGB',(192,192),bytes(pixels)).save(out,format='PNG')
                return 'data:image/png;base64,'+base64.b64encode(out.getvalue()).decode('ascii')
            self.mobile_covers[ident]=await asyncio.to_thread(convert)
            while len(self.mobile_covers)>24:self.mobile_covers.popitem(last=False)
        return web.json_response({'track_id':ident,'data_uri':self.mobile_covers[ident]},
            headers={'Cache-Control':'private, max-age=300','Vary':'X-API-Key'})

    @music_errors
    async def command(self, request):
        self.authority('manual')
        result = await self.hub.s3_music.submit_online(await request.clone(client_max_size=131072).json())
        return web.json_response({'ok':True,'request_id':result['command_id'],**result},status=202)

    @music_errors
    async def search(self, request):
        query = request.query.get('q','').strip()
        if not 1<=len(query)<=190 or any(ord(c)<32 for c in query):
            raise DemoError('INVALID_REQUEST','Nhập tên bài hoặc ca sĩ.')
        values = []
        for key, default, maximum in [('page', '1', 100), ('count', '20', 50)]:
            raw = request.query.get(key, default)
            if not re.fullmatch(r'[1-9][0-9]{0,2}', raw) or int(raw) > maximum:
                raise DemoError('INVALID_REQUEST', 'Trang hoặc số bài tìm kiếm không hợp lệ.')
            values.append(int(raw))
        result = await asyncio.wait_for(self.provider.search_page(query, *values), 25)
        return web.json_response({'query':query, **result},headers={'Cache-Control':'no-store'})

    @music_errors
    async def library(self, request):
        from music_library import MusicLibrary
        store = getattr(self.bridge, 'music_libraries', None) or MusicLibrary(self.hub.db, self.bridge.store)
        if request.method=='GET':
            owner=request.query.get('owner','guest')
            if owner!='guest' and not any(str(row['user_id'])==owner for row in self.bridge.users.list()):
                raise DemoError('USER_NOT_FOUND','Không tìm thấy thành viên.',404)
            return web.json_response(store.get(owner),headers={'Cache-Control':'no-store'})
        body = await request.clone(client_max_size=131072).json()
        if not isinstance(body,dict) or set(body)!={'owner','revision','tracks'}:
            raise DemoError('INVALID_REQUEST','Danh sách không hợp lệ.')
        if body['owner']!='guest' and not any(str(row['user_id'])==body['owner'] for row in self.bridge.users.list()):
            raise DemoError('USER_NOT_FOUND','Không tìm thấy thành viên.',404)
        result = store.save(body['owner'],body['revision'],body['tracks'])
        await self.hub.broadcast({'type':'music_library_changed','owner':result['owner'],'revision':result['revision']})
        return web.json_response(result)
