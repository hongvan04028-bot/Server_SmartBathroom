"""Zing web API adapter, following whoant/ZingMp3API and zingmp3-api-full 1.0.14.

Only URLs returned by the normal streaming API are used. Region, subscription
and permission errors are preserved; this module does not supply login tokens.
"""
from __future__ import annotations
import asyncio
from collections import OrderedDict
import hashlib
import hmac
import io
import re
import time
from urllib.parse import urlsplit

import aiohttp
from .music_core import DemoError, fold
from .player_artwork import rgb565_bytes

API_ORIGIN = "https://zingmp3.vn"
# Public web-client values published in the upstream libraries, not user credentials.
PUBLIC_API_KEY = "88265e23d4284f25963e6eedac8fbfa3"
PUBLIC_SIGNING_KEY = b"2aa2d1c561e809b267f3638c4a307aab"
DEFAULT_API_VERSION = "1.6.34"


def signed_params(path, params, *, version=DEFAULT_API_VERSION, now=None):
    stamp = str(int(time.time() if now is None else now))
    signed = {"ctime": stamp, "version": version}
    if "id" in params: signed["id"] = params["id"]
    # The paged song search signs count/page/type as well as ctime/version.
    # Keep the existing signing rules for streaming, info and multi-search.
    if path == "/api/v2/search":
        signed.update({key: params[key] for key in ("count", "page", "type")})
    canonical = "".join(key + "=" + str(signed[key]) for key in sorted(signed))
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    signature = hmac.new(PUBLIC_SIGNING_KEY, (path + digest).encode(), hashlib.sha512).hexdigest()
    return {**params, "ctime": stamp, "version": version, "apiKey": PUBLIC_API_KEY, "sig": signature}


def safe_cdn_url(value):
    if not isinstance(value, str): return False
    try:
        u = urlsplit(value); port = u.port
    except ValueError: return False
    host = (u.hostname or "").lower()
    return (u.scheme in {"http", "https"} and not u.username and not u.password
            and not u.fragment and port in {None, 80, 443}
            and any(host == domain or host.endswith("." + domain)
                    for domain in ["zmdcdn.me", "zadn.vn", "zingmp3.vn"]))


def check_api_payload(value):
    if not isinstance(value, dict) or type(value.get("err")) is not int:
        raise DemoError("ZING_BAD_RESPONSE", "Zing trả dữ liệu không hợp lệ.", 502)
    code = value["err"]
    if code:
        msg = str(value.get("msg", ""))[:220]
        normalized = fold(msg)
        if code == -1110 or "quoc gia" in normalized or "country" in normalized:
            raise DemoError("ZING_REGION_RESTRICTED", "Zing giới hạn quốc gia cho bài này: " + msg, 451)
        if code in {-403, -201} or "permission" in normalized:
            raise DemoError("ZING_ACCESS_DENIED", f"Zing không cấp quyền API ({code}): " + msg, 502)
        if "vip" in normalized or "premium" in normalized or "subscription" in normalized:
            raise DemoError("ZING_SUBSCRIPTION_REQUIRED", "Zing yêu cầu quyền nghe cho bài này: " + msg, 403)
        raise DemoError("ZING_API_ERROR", f"Zing trả lỗi {code}: " + msg, 502)
    return value.get("data")


async def read_limited(stream, limit=2_000_000):
    data = bytearray()
    async for chunk in stream.iter_chunked(16384):
        data.extend(chunk)
        if len(data) > limit: raise ValueError("Response too large")
    return bytes(data)


def extract_song_query(text, *, split_artist=False):
    # parse_command has already checked the whole utterance before we get here.
    pattern = r"^(?:(?:hãy|hay)\s+)?(?:phát|phat|mở|mo|bật|bat|nghe|cho tôi nghe|cho toi nghe|cho mình nghe|cho minh nghe)\s+(.+)$"
    match = re.fullmatch(pattern, text.strip().strip(".!;:"), flags=re.I)
    if not match: raise DemoError("UNKNOWN_COMMAND", "Thử nói: phát Hoa Nở Không Màu.")
    query = re.sub(r"^(?:bài hát|bai hat|bài|bai|nhạc|nhac)\s+", "", match[1], flags=re.I).strip()
    if not 1 <= len(query) <= 190: raise DemoError("INVALID_TEXT", "Tên bài cần 1–190 ký tự.")
    # Keep the whole query by default: 'của' can be part of a song title.
    if split_artist:
        separators = list(re.finditer(r"\s+(?:của|cua)\s+", query, flags=re.I))
        if separators:
            last = separators[-1]; return query[:last.start()], query[last.end():]
    return query, ""


def name_key(value):
    # M-TP / MTP and 3107-3 / 3107 3 should compare the same. Version words
    # such as remix/live remain in the key, so those versions stay distinct.
    return "".join(c for c in fold(str(value)) if c.isalnum())


def query_interpretations(title, artist="", *, parse_artist=False):
    options = [(title, artist)]
    if parse_artist and not artist:
        for match in reversed(list(re.finditer(r"\s+(?:của|cua)\s+", title, flags=re.I))):
            head, tail = title[:match.start()].strip(), title[match.end():].strip()
            tail = re.sub(r"^(?:ca sĩ|ca si|nhóm|nhom)\s+", "", tail, flags=re.I)
            if head and tail: options.append((head, tail))
    return options


def select_song(songs, options):
    for title, artist in options:
        title_key, artist_key = name_key(title), name_key(artist)
        for song in songs:
            if (name_key(song.get("title", "")) == title_key
                    and (not artist_key or artist_key in name_key(song.get("artistsNames", "")))):
                return song
    return None


class ZingProvider:
    def __init__(self, session, settings=None):
        self.session = session; self.settings = settings or {}
        self.version = self.settings.get("api_version", DEFAULT_API_VERSION)
        self.tracks = OrderedDict(); self.urls = {}; self.art = OrderedDict()
        self.cookie_ready = False; self.cookie_lock = asyncio.Lock()
        self.state = "unchecked"; self.last_error = None

    def status(self): return {"enabled": True, "api_state": self.state, "last_error": self.last_error}

    async def api(self, path, params):
        try:
            if not self.cookie_ready:
                async with self.cookie_lock:
                    if not self.cookie_ready:
                        async with self.session.get(API_ORIGIN + "/", timeout=aiohttp.ClientTimeout(total=12),
                                                    headers={"User-Agent":"AI-Music-S3-Demo/2.2"}) as r:
                            await r.content.read(65536)
                            if r.status != 200: raise DemoError("ZING_HTTP_ERROR", f"Trang Zing trả HTTP {r.status}.", 502)
                        self.cookie_ready = True
            async with self.session.get(API_ORIGIN + path, params=signed_params(path, params, version=self.version),
                                        headers={"Referer": API_ORIGIN + "/", "User-Agent":"AI-Music-S3-Demo/2.2"}, timeout=aiohttp.ClientTimeout(total=10)) as response:
                if response.status != 200: raise DemoError("ZING_HTTP_ERROR", f"API Zing trả HTTP {response.status}.", 502)
                try: raw = await read_limited(response.content)
                except ValueError: raise DemoError("ZING_BAD_RESPONSE", "Phản hồi Zing quá lớn.", 502) from None
                import json
                try: data = check_api_payload(json.loads(raw))
                except (ValueError, UnicodeDecodeError) as exc:
                    if isinstance(exc, DemoError): raise
                    raise DemoError("ZING_BAD_RESPONSE", "Zing không trả JSON hợp lệ.", 502) from None
            self.state = "api_reachable"; self.last_error = None
            return data
        except DemoError as exc:
            self.state = "error"; self.last_error = exc.code; raise
        except (aiohttp.ClientError, asyncio.TimeoutError):
            self.state = "error"; self.last_error = "ZING_NETWORK_ERROR"
            raise DemoError("ZING_NETWORK_ERROR", "Laptop chưa kết nối được API Zing; kiểm tra Internet.", 502) from None

    async def resolve(self, title, artist="", *, parse_artist=False):
        options = query_interpretations(title, artist, parse_artist=parse_artist)
        query = title + (" " + artist if artist else "")
        async def search(value):
            print("[ZING SEARCH]", repr(value), flush=True)
            data = await self.api("/api/v2/search/multi", {"q": value})
            rows = data.get("songs", []) if isinstance(data, dict) else []
            return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []
        songs = await search(query)
        song = select_song(songs, options)
        # Search can rank differently when the natural-language 'của' cue is
        # removed. Retry only the unambiguous rightmost artist interpretation.
        if song is None and len(options) > 1:
            head, tail = options[1]
            alternate = head + " " + tail
            if fold(alternate) != fold(query):
                more = await search(alternate)
                song = select_song(more, options)
                songs = more or songs
        if song is None:
            suggestions = "; ".join(str(s.get("title", ""))[:80] + " — " + str(s.get("artistsNames", ""))[:70] for s in songs[:3])
            self.state = "error"; self.last_error = "ZING_TRACK_NOT_FOUND"
            print("[ZING CANDIDATES]", suggestions or "Không có kết quả", flush=True)
            message = "Chưa khớp đúng tên bài/ca sĩ."
            if suggestions: message += " Zing gợi ý: " + suggestions
            else: message += " Thử tên bài kèm tên ca sĩ."
            raise DemoError("ZING_TRACK_NOT_FOUND", message, 404)
        print("[ZING MATCH]", song.get("title"), "—", song.get("artistsNames"), "streamingStatus=" + str(song.get("streamingStatus", "unknown")), flush=True)
        ident = song.get("encodeId")
        if not isinstance(ident, str) or not re.fullmatch(r"[A-Za-z0-9]{6,32}", ident):
            raise DemoError("ZING_BAD_RESPONSE", "ID bài Zing không hợp lệ.", 502)
        try: url = await self.streaming(ident)
        except DemoError as exc:
            self.state = "error"; self.last_error = exc.code; raise
        key = "zing_" + hashlib.sha256(ident.encode()).hexdigest()[:20]
        album = song.get("album") if isinstance(song.get("album"), dict) else {}
        try: duration = max(0, min(43200, int(song.get("duration") or 0)))
        except (TypeError, ValueError): duration = 0
        track = {"id": key, "zing_id": ident, "source": "zing", "title": str(song["title"])[:120],
                 "artist": str(song.get("artistsNames") or "Nghệ sĩ chưa rõ")[:100],
                 "album": str(album.get("title", "Zing MP3"))[:100],
                 "duration_seconds": duration, "url": url,
                 "thumbnail": song.get("thumbnailM") or song.get("thumbnail") or ""}
        self.tracks[key] = track; self.tracks.move_to_end(key)
        while len(self.tracks) > 48:
            _, removed = self.tracks.popitem(last=False); self.urls.pop(removed["zing_id"], None)
        print("[ZING]", track["title"], "—", track["artist"], "=>", key, flush=True)
        return track

    async def search_many(self, query, limit=20):
        """Return metadata only; searching never requests playback or downloads audio."""
        data = await self.api("/api/v2/search/multi", {"q": query})
        songs = data.get("songs", []) if isinstance(data, dict) else []
        return self._search_results(songs, limit)

    async def search_page(self, query, page=1, count=20):
        """Fetch one real upstream song page; never request a stream while browsing."""
        if type(page) is not int or not 1 <= page <= 100 or type(count) is not int or not 1 <= count <= 50:
            raise DemoError("INVALID_REQUEST", "Trang tìm kiếm không hợp lệ.")
        try:
            data = await self.api("/api/v2/search", {"q": query, "type": "song", "page": page, "count": count})
            songs = data.get("items", data.get("songs")) if isinstance(data, dict) else None
            if not isinstance(songs, list):
                raise DemoError("ZING_BAD_RESPONSE", "Zing chưa trả danh sách bài hát theo trang.", 502)
        except DemoError as exc:
            recoverable = {"ZING_BAD_RESPONSE", "ZING_API_ERROR", "ZING_HTTP_ERROR", "ZING_ACCESS_DENIED"}
            if exc.code not in recoverable:
                raise
            if page != 1:
                raise DemoError("SEARCH_PAGINATION_UNAVAILABLE", "Zing chưa tải được trang tiếp theo. Thử lại hoặc đổi từ khóa.", 502) from None
            rows = await self.search_many(query, count)
            return {"songs": rows, "page": 1, "page_size": count, "total": None,
                    "has_more": False, "next_page": None, "pagination_available": False,
                    "notice": "Zing tạm chỉ trả danh sách gợi ý; chưa tải được kết quả đầy đủ. Hãy thử lại."}
        # Bound processing even if upstream ignores count. Pagination follows
        # raw item counts, not the number left after removing malformed entries.
        raw = songs[:count]
        rows = self._search_results(raw, count)
        total = data.get("total")
        if type(total) is not int or not 0 <= total <= 1_000_000 or total < (page - 1) * count + len(raw):
            total = None
        hint = data.get("hasMore")
        if type(hint) is bool or type(hint) is int and hint in (0, 1):
            more = bool(hint)
        elif total is not None:
            more = page * count < total
        else:
            more = len(raw) == count
        more = bool(raw) and more
        capped = page == 100 and more
        more = more and not capped
        print("[ZING SEARCH PAGE]", repr(query), "page=" + str(page), "items=" + str(len(rows)), "has_more=" + str(more), flush=True)
        return {"songs": rows, "page": page, "page_size": count, "total": total,
                "has_more": more, "next_page": page + 1 if more else None, "pagination_available": True,
                "notice": "Thêm tên ca sĩ hoặc phiên bản để tìm chính xác hơn." if capped else ""}

    def _search_results(self, songs, limit):
        result, seen = [], set()
        for row in songs if isinstance(songs, list) else []:
            if not isinstance(row, dict): continue
            ident = row.get("encodeId")
            if not isinstance(ident, str) or not re.fullmatch(r"[A-Za-z0-9]{6,32}", ident) or ident in seen: continue
            title = str(row.get("title") or "").strip()
            if not title: continue
            seen.add(ident)
            album = row.get("album") if isinstance(row.get("album"), dict) else {}
            try: duration = max(0, min(43200, int(row.get("duration") or 0)))
            except (ValueError, TypeError): duration = 0
            thumb = row.get("thumbnailM") or row.get("thumbnail") or ""
            track = {"id":"zing_"+hashlib.sha256(ident.encode()).hexdigest()[:20], "zing_id":ident,
                     "source":"zing", "title":title[:120], "artist":str(row.get("artistsNames") or "Nghệ sĩ chưa rõ")[:100],
                     "album":str(album.get("title") or "Zing MP3")[:100], "duration_seconds":duration,
                     "thumbnail":thumb if safe_cdn_url(thumb) else "", "url":""}
            self.tracks[track["id"]] = track
            while len(self.tracks)>128: self.tracks.popitem(last=False)
            result.append({k:track[k] for k in ("id","zing_id","title","artist","thumbnail")}|{"duration_ms":duration*1000})
            if len(result)>=limit: break
        return result

    async def resolve_id(self, ident):
        if not isinstance(ident, str) or not re.fullmatch(r"[A-Za-z0-9]{6,32}",ident):
            raise DemoError("INVALID_TRACK", "ID bài Zing không hợp lệ.")
        key = "zing_"+hashlib.sha256(ident.encode()).hexdigest()[:20]
        track = self.tracks.get(key)
        if track is None:
            row = await self.api("/api/v2/song/get/info", {"id":ident})
            if not isinstance(row,dict) or row.get("encodeId")!=ident or not row.get("title"):
                raise DemoError("ZING_TRACK_NOT_FOUND", "Không tìm thấy đúng phiên bản bài hát.",404)
            album = row.get("album") if isinstance(row.get("album"),dict) else {}
            try: duration = max(0,min(43200,int(row.get("duration") or 0)))
            except (ValueError,TypeError): duration = 0
            track = {"id":key,"zing_id":ident,"source":"zing","title":str(row["title"])[:120],
                     "artist":str(row.get("artistsNames") or "Nghệ sĩ chưa rõ")[:100],
                     "album":str(album.get("title") or "Zing MP3")[:100],"duration_seconds":duration,
                     "thumbnail":row.get("thumbnailM") or row.get("thumbnail") or ""}
        track = dict(track, url=await self.streaming(ident))
        self.tracks[key] = track; self.tracks.move_to_end(key)
        while len(self.tracks)>128: self.tracks.popitem(last=False)
        return track

    async def streaming(self, ident):
        cached = self.urls.get(ident)
        if cached and cached[0] > time.monotonic(): return cached[1]
        data = await self.api("/api/v2/song/get/streaming", {"id": ident})
        url = data.get("128") if isinstance(data, dict) else None
        if isinstance(url, str) and url.startswith("//"): url = "https:" + url
        if not safe_cdn_url(url):
            if isinstance(url, str) and url.casefold() in {"vip", "premium"}:
                raise DemoError("ZING_SUBSCRIPTION_REQUIRED", "Zing yêu cầu quyền nghe cho bài này.", 403)
            raise DemoError("ZING_NO_PLAYABLE_STREAM", "Zing chưa cấp URL MP3 128 kbps có thể phát cho bài này.", 403)
        self.urls[ident] = (time.monotonic() + 120, url)
        self.state = "stream_available"; self.last_error = None
        return url

    async def artwork(self, track, size):
        if not 64 <= size <= 192: raise DemoError("INVALID_COVER_SIZE", "Kích thước ảnh bìa cần 64–192 pixel.")
        url = track.get("thumbnail", ""); key = (track["id"], url, size)
        if key in self.art: self.art.move_to_end(key); return self.art[key]
        if not safe_cdn_url(url): return None
        try:
            # Follow only CDN-owned redirects. An artwork failure must not stop music.
            for _ in range(4):
                async with self.session.get(url, allow_redirects=False, timeout=aiohttp.ClientTimeout(total=5)) as r:
                    if r.status in {301,302,303,307,308}:
                        from urllib.parse import urljoin
                        url = urljoin(url, r.headers.get("Location", ""))
                        if not safe_cdn_url(url): return None
                        continue
                    if r.status != 200 or not r.headers.get("Content-Type", "").startswith("image/"): return None
                    raw = await read_limited(r.content)
                def convert():
                    from PIL import Image, ImageOps
                    with Image.open(io.BytesIO(raw)) as image:
                        return rgb565_bytes(ImageOps.fit(ImageOps.exif_transpose(image).convert("RGB"), (size,size)))
                value = await asyncio.to_thread(convert)
                self.art[key] = value
                while len(self.art) > 24: self.art.popitem(last=False)
                return value
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError, ImportError): return None
        return None
