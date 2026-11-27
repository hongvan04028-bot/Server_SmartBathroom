"""Small, explicit music commands. The neural AI is speech recognition in server.py."""
from __future__ import annotations

import array
import io
import json
import math
from pathlib import Path
import re
import sys
import unicodedata
from urllib.parse import urlsplit
import wave


class DemoError(ValueError):
    def __init__(self, code: str, message: str, status: int = 400):
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


def fold(text: str) -> str:
    text = unicodedata.normalize("NFD", text.casefold().replace("đ", "d"))
    text = "".join(c for c in text if unicodedata.category(c) != "Mn")
    return re.sub(r"\s+", " ", text).strip(" \t\r\n.,!;:")


def load_catalog(path: Path) -> list[dict]:
    values = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(values, list) or not 1 <= len(values) <= 64:
        raise ValueError("catalog.json cần 1–64 bài.")
    ids, aliases, result = set(), set(), []
    for row in values:
        required = {"id", "title", "url", "aliases"}
        optional = {"artist", "album", "duration_seconds", "cover_file"}
        if not isinstance(row, dict) or not required <= set(row) or set(row) - required - optional:
            raise ValueError("Mỗi bài cần id, title, url, aliases; có thể thêm artist, album, duration_seconds, cover_file.")
        if not isinstance(row["id"], str) or not re.fullmatch(r"[a-z0-9_]{1,32}", row["id"]) or row["id"] in ids:
            raise ValueError("ID bài không hợp lệ hoặc bị trùng.")
        if not isinstance(row["title"], str) or not 1 <= len(row["title"]) <= 120:
            raise ValueError("Tên bài cần 1–120 ký tự.")
        for key in ["artist", "album"]:
            if key in row and (not isinstance(row[key], str) or not 1 <= len(row[key]) <= 100):
                raise ValueError(key + " cần 1–100 ký tự.")
        if "duration_seconds" in row and (type(row["duration_seconds"]) is not int or not 1 <= row["duration_seconds"] <= 43200):
            raise ValueError("duration_seconds phải là số nguyên trong 1–43200.")
        if "cover_file" in row and (not isinstance(row["cover_file"], str) or not re.fullmatch(r"[A-Za-z0-9_-]+\.(?:png|jpg|jpeg)", row["cover_file"], flags=re.I)):
            raise ValueError("cover_file chỉ là tên PNG/JPG trong thư mục artwork, không phải đường dẫn.")
        if not isinstance(row["url"], str):
            raise ValueError("URL phải là chuỗi.")
        url = urlsplit(row["url"])
        if url.scheme not in {"http", "https"} or not url.hostname or url.username or url.password or url.fragment:
            raise ValueError("URL nhạc phải là HTTP/HTTPS, không có thông tin đăng nhập.")
        if not isinstance(row["aliases"], list) or not row["aliases"]:
            raise ValueError("Cần ít nhất một tên gọi trong aliases.")
        names = []
        for name in row["aliases"]:
            if not isinstance(name, str) or not 1 <= len(name) <= 100:
                raise ValueError("Tên gọi không hợp lệ.")
            key = fold(name)
            if not key or key in aliases:
                raise ValueError("Tên gọi bị trùng: " + name)
            aliases.add(key)
            names.append(key)
        ids.add(row["id"])
        result.append(dict(row, normalized_aliases=names))
    return result


def parse_command(text: str, catalog: list[dict]) -> dict:
    if not isinstance(text, str) or not text.strip() or len(text) > 200:
        raise DemoError("INVALID_TEXT", "Lệnh cần 1–200 ký tự.")
    value = fold(text)
    if value in {"bai tiep theo", "bai ke tiep", "chuyen bai", "chuyen bai tiep theo", "phat bai tiep theo", "mo bai tiep theo", "qua bai", "next"}:
        return {"action": "next"}
    if value in {"bai truoc", "bai truoc do", "quay lai bai truoc", "chuyen bai truoc", "phat bai truoc", "mo bai truoc", "previous", "prev"}:
        return {"action": "previous"}
    if value in {"dung nhac", "tat nhac", "dung phat", "dung phat nhac"}:
        return {"action": "stop"}
    if value in {"tam dung", "tam dung nhac", "ngung tam thoi"}:
        return {"action": "pause"}
    if value in {"tiep tuc", "tiep tuc nhac", "tiep tuc phat nhac", "phat tiep", "phat tiep nhac"}:
        return {"action": "resume"}
    if value in {"tang am luong", "to hon", "tang tieng"}:
        return {"action": "volume_delta", "delta": 2}
    if value in {"giam am luong", "nho hon", "giam tieng"}:
        return {"action": "volume_delta", "delta": -2}
    match = re.fullmatch(r"(?:dat |chinh )?am luong (.+)", value)
    if match:
        words = {"khong": 0, "mot": 1, "hai": 2, "ba": 3, "bon": 4, "nam": 5,
                 "sau": 6, "bay": 7, "tam": 8, "chin": 9, "muoi": 10,
                 "muoi mot": 11, "muoi hai": 12, "muoi ba": 13, "muoi bon": 14,
                 "muoi lam": 15, "muoi sau": 16, "muoi bay": 17, "muoi tam": 18,
                 "muoi chin": 19, "hai muoi": 20, "hai muoi mot": 21}
        volume = int(match[1]) if re.fullmatch(r"\d{1,2}", match[1]) else words.get(match[1], -1)
        if not 0 <= volume <= 21:
            raise DemoError("INVALID_VOLUME", "Âm lượng của bản thử là 0–21.")
        return {"action": "volume", "volume": volume}
    # Whole-command matching avoids interpreting questions/negations as actions.
    match = re.fullmatch(r"(?:hay )?(?:phat|mo|bat|nghe|cho toi nghe|cho minh nghe) (.+)", value)
    if not match:
        raise DemoError("UNKNOWN_COMMAND", "Thử nói: phát bài một; tạm dừng; tiếp tục; dừng nhạc; tăng âm lượng.")
    query = match[1]
    if query == "nhac":
        track = catalog[0]
    else:
        track = next((row for row in catalog if query in row["normalized_aliases"]), None)
    if track is None:
        raise DemoError("TRACK_NOT_IN_CATALOG", "Chưa có bài này trong catalog. Bản đầu có bài một, bài hai, bài ba.", 404)
    return {"action": "play", "track_id": track["id"], "title": track["title"],
            "stream_path": "/stream/" + track["id"] + ".mp3"}


def inspect_wav(data: bytes, max_seconds: float = 8, min_rms: float = 25) -> dict:
    try:
        with wave.open(io.BytesIO(data), "rb") as wav:
            if (wav.getnchannels(), wav.getsampwidth(), wav.getframerate(), wav.getcomptype()) != (1, 2, 16000, "NONE"):
                raise DemoError("INVALID_WAV", "Cần WAV PCM16, mono, 16000 Hz.")
            frames = wav.getnframes()
            duration = frames / 16000
            if not 0.35 <= duration <= max_seconds + 0.05:
                raise DemoError("INVALID_DURATION", "Giữ BOOT và nói trong 0,35–8 giây.")
            raw = wav.readframes(frames)
            if len(raw) != frames * 2:
                raise DemoError("TRUNCATED_WAV", "Dữ liệu WAV bị thiếu.")
    except DemoError:
        raise
    except (wave.Error, EOFError, ValueError) as exc:
        raise DemoError("INVALID_WAV", "Không đọc được WAV từ mic.") from exc
    samples = array.array("h")
    samples.frombytes(raw)
    if sys.byteorder != "little":
        samples.byteswap()
    rms = math.sqrt(sum(int(n) * int(n) for n in samples) / len(samples))
    if rms < min_rms:
        raise DemoError("AUDIO_TOO_QUIET", "Mic quá nhỏ hoặc chưa có tín hiệu. Xem RMS/peak trên Serial; kiểm tra INMP441.")
    return {"duration": round(duration, 3), "rms": round(rms, 1), "peak": max(abs(n) for n in samples)}
