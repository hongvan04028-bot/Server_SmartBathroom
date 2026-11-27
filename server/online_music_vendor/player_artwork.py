"""Catalog metadata and RGB565 album artwork for the small ST7789 player."""
from __future__ import annotations
from collections import OrderedDict
from pathlib import Path
import math
import threading

from .music_core import DemoError

EXAMPLE_URLS = {f"https://www.soundhelix.com/examples/mp3/SoundHelix-Song-{i}.mp3" for i in [1, 2, 3]}
PALETTES = [((238, 145, 140), (126, 91, 191)), ((98, 198, 194), (47, 88, 153)), ((196, 164, 235), (97, 83, 155))]


def metadata(track: dict) -> dict:
    sample = track["url"] in EXAMPLE_URLS
    return {"id": track["id"], "title": track["title"],
            "artist": track.get("artist", "T. Schürger" if sample else "Nghệ sĩ chưa rõ"),
            "album": track.get("album", "SoundHelix Examples" if sample else "Nhạc online"),
            "duration_seconds": track.get("duration_seconds", 0),
            "stream_path": "/stream/" + track["id"] + ".mp3",
            "cover_path": "/api/player/cover/" + track["id"] + ".rgb"}


def generated_cover(index: int, size: int, label="ONLINE MUSIC"):
    from PIL import Image, ImageDraw, ImageFont
    top, bottom = PALETTES[index % len(PALETTES)]
    image = Image.new("RGB", (size, size)); draw = ImageDraw.Draw(image)
    for y in range(size):
        ratio = y / max(1, size - 1)
        color = tuple(round(a + (b - a) * ratio) for a, b in zip(top, bottom))
        draw.line((0, y, size, y), fill=color)
    # Deliberately illustrative cover, rather than claiming real album artwork.
    cx, cy, radius = int(size * 0.66), int(size * 0.47), int(size * 0.48)
    for scale in [1.0, 0.77, 0.54]:
        r = round(radius * scale)
        draw.ellipse((cx-r, cy-r, cx+r, cy+r), outline=(245, 227, 242), width=max(1, size // 90))
    for i in range(13):
        x = int(size * 0.12 + i * size * 0.055)
        height = int(size * (0.08 + 0.25 * abs(math.sin(i * 0.68 + index))))
        draw.rounded_rectangle((x, int(size*0.66)-height, x+max(2,size//50), int(size*0.66)), radius=1, fill=(251,243,238))
    font = ImageFont.load_default(size=max(8, size // 12))
    draw.text((int(size*0.1), int(size*0.78)), label, font=font, fill=(255,255,255))
    return image


def rgb565_bytes(image) -> bytes:
    output = bytearray(image.width * image.height * 2)
    for i, (r, g, b) in enumerate(image.convert("RGB").getdata()):
        pixel = ((r >> 3) << 11) | ((g >> 2) << 5) | (b >> 3)
        output[2*i], output[2*i+1] = pixel >> 8, pixel & 255
    return bytes(output)


class ArtworkRenderer:
    def __init__(self, root: Path):
        self.root = Path(root); self.cache = OrderedDict(); self.lock = threading.Lock()

    def render(self, track: dict, index: int, size: int) -> bytes:
        if not 64 <= size <= 192:
            raise DemoError("INVALID_COVER_SIZE", "Kích thước ảnh bìa cần 64–192 pixel.")
        try:
            from PIL import Image, ImageOps
        except ImportError:
            raise DemoError("ARTWORK_DEPENDENCY_MISSING", "Cài requirements-ui.txt để bật ảnh bìa.", 503) from None
        folder = self.root / "artwork"
        if track.get("cover_file"):
            choices = [folder / track["cover_file"]]
        else:
            choices = [folder / (track["id"] + ext) for ext in [".png", ".jpg", ".jpeg"]]
        source = next((p for p in choices if p.is_file() and p.resolve().parent == folder.resolve()), None)
        stamp = source.stat().st_mtime_ns if source else 0
        key = (track["id"], size, str(source), stamp)
        with self.lock:
            if key in self.cache:
                self.cache.move_to_end(key); return self.cache[key]
        label = "SOUNDHELIX" if track["url"] in EXAMPLE_URLS else "ONLINE MUSIC"
        try:
            if source:
                with Image.open(source) as image:
                    image = ImageOps.exif_transpose(image)
                    image = ImageOps.fit(image.convert("RGB"), (size, size))
                    data = rgb565_bytes(image)
            else: data = rgb565_bytes(generated_cover(index, size, label))
        except (OSError, ValueError, Image.DecompressionBombError):
            # A missing/corrupt custom image should not prevent playing music.
            data = rgb565_bytes(generated_cover(index, size, label))
        with self.lock:
            self.cache[key] = data
            while len(self.cache) > 24: self.cache.popitem(last=False)
        return data
