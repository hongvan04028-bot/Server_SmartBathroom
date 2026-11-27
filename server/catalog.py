"""Owner-managed online song names; IDs remain compatible with existing apps."""
import json
from aiohttp import web

LIMIT = 64


def validated(value):
    if not isinstance(value, list) or not 0 <= len(value) <= LIMIT:
        raise ValueError("Catalog must contain 0..64 tracks")
    ids, out = set(), []
    for row in value:
        if not isinstance(row, dict) or not {"id","title"} <= set(row) or set(row) - {"id", "title", "artist"}:
            raise ValueError("Invalid catalog row")
        number, title = row["id"], row["title"]
        if type(number) is not int or not 1 <= number <= 9999 or number in ids:
            raise ValueError("Invalid or duplicate song number")
        if not isinstance(title, str) or not 1 <= len(title.strip()) <= 190 or any(ord(c) < 32 for c in title):
            raise ValueError("Invalid song title")
        artist = row.get('artist','')
        if not isinstance(artist,str) or len(artist)>100 or any(ord(c)<32 for c in artist):
            raise ValueError('Invalid artist')
        ids.add(number); item = {"id": number, "title": title.strip()}
        if 'artist' in row: item['artist'] = artist.strip()
        out.append(item)
    return out


class Catalog:
    def __init__(self, hub):
        self.hub, self.db = hub, hub.db
        self.db.execute("CREATE TABLE IF NOT EXISTS music_catalog (id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL, tracks TEXT NOT NULL)")
        self.db.commit()

    def get(self):
        row = self.db.execute("SELECT revision,tracks FROM music_catalog WHERE id=1").fetchone()
        if row:
            return {"revision": row[0], "tracks": json.loads(row[1]), "inferred": False, "limit": LIMIT, "provider": "zing_s3"}
        store = getattr(getattr(self.hub, "bridge", None), "store", None)
        if store is not None and hasattr(store, "get"):
            try:
                doc = store.get("music_catalog")
                if isinstance(doc, dict) and isinstance(doc.get("tracks"), list) and type(doc.get("revision")) is int:
                    with self.db:
                        self.db.execute(
                            "INSERT OR REPLACE INTO music_catalog VALUES(1,?,?)",
                            (doc["revision"], json.dumps(doc["tracks"], ensure_ascii=False)),
                        )
                    return {"revision": doc["revision"], "tracks": doc["tracks"], "inferred": False, "limit": LIMIT, "provider": "zing_s3"}
            except Exception:
                pass
        return {"revision": 0, "tracks": [], "inferred": False, "limit": LIMIT, "provider": "zing_s3"}

    def save(self, body):
        if not isinstance(body, dict) or set(body) != {"revision", "tracks"} or type(body["revision"]) is not int or body["revision"] < 0:
            raise ValueError("Invalid catalog")
        rows = validated(body["tracks"])
        current = self.get()
        if current["revision"] != body["revision"]:
            raise web.HTTPConflict(text=json.dumps({"error": "CATALOG_CHANGED"}), content_type="application/json")
        for row in rows:
            old = next((r for r in current['tracks'] if r['id']==row['id'] and r['title']==row['title']),None)
            if 'artist' not in row and old and 'artist' in old: row['artist'] = old['artist']
        revision = current["revision"] + 1
        with self.db:
            self.db.execute("INSERT INTO music_catalog VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET revision=excluded.revision,tracks=excluded.tracks",
                            (revision, json.dumps(rows, ensure_ascii=False)))
        store = getattr(getattr(self.hub, "bridge", None), "store", None)
        if store is not None and hasattr(store, "update"):
            try:
                store.update({"music_catalog": {"revision": revision, "tracks": rows}})
            except Exception:
                pass
        return {"revision": revision, "tracks": rows, "inferred": False, "limit": LIMIT, "provider": "zing_s3"}
