"""Per-Face-ID My Music in the existing local database, with revision conflict checks."""
import json
import re
import unicodedata
from online_music_vendor.zing_provider import safe_cdn_url
from aiohttp import web

class MusicLibrary:
    def __init__(self, db, store=None):
        self.db = db
        self.store = store
        db.execute('CREATE TABLE IF NOT EXISTS music_libraries(owner TEXT PRIMARY KEY,revision INTEGER NOT NULL,tracks TEXT NOT NULL)')

    @staticmethod
    def owner(value):
        if not isinstance(value,str) or not re.fullmatch(r'guest|[1-9][0-9]{0,15}',value):
            raise ValueError('Invalid library owner')
        return value

    def get(self, owner):
        owner=self.owner(owner)
        row=self.db.execute('SELECT revision,tracks FROM music_libraries WHERE owner=?',(owner,)).fetchone()
        if row:
            return {'owner':owner,'revision':row[0],'tracks':json.loads(row[1])}
        if self.store is not None and hasattr(self.store, 'get'):
            try:
                doc = self.store.get(f'music_libraries/{owner}')
                if isinstance(doc, dict) and isinstance(doc.get('tracks'), list) and type(doc.get('revision')) is int:
                    with self.db:
                        self.db.execute(
                            'INSERT OR REPLACE INTO music_libraries(owner,revision,tracks) VALUES (?,?,?)',
                            (owner, doc['revision'], json.dumps(doc['tracks'], ensure_ascii=False)),
                        )
                    return {'owner': owner, 'revision': doc['revision'], 'tracks': doc['tracks']}
            except Exception:
                pass
        return {'owner':owner,'revision':0,'tracks':[]}

    def save(self, owner, revision, tracks):
        owner=self.owner(owner)
        if type(revision) is not int or revision<0 or not isinstance(tracks,list) or len(tracks)>64:
            raise ValueError('Invalid library')
        clean=[];seen=set()
        for track in tracks:
            if not isinstance(track,dict) or set(track)-{'zing_id','title','artist','thumbnail','duration_ms'}:
                raise ValueError('Invalid library song')
            ident=track.get('zing_id')
            if not isinstance(ident,str) or not re.fullmatch(r'[A-Za-z0-9]{6,32}',ident) or ident in seen:
                raise ValueError('Invalid or duplicate library song')
            seen.add(ident)
            item={'zing_id':ident}
            for field,limit in [('title',190),('artist',100)]:
                value=track.get(field,'')
                if not isinstance(value,str) or len(value)>limit or any(ord(c)<32 for c in value) or (field=='title' and not value.strip()):
                    raise ValueError('Invalid library metadata')
                item[field]=unicodedata.normalize('NFC',value.strip())
            # Covers are resolved by ID again; no arbitrary user-supplied URLs are stored.
            duration=track.get('duration_ms',0)
            if type(duration) is not int or not 0<=duration<=43200000:raise ValueError('Invalid duration')
            item['duration_ms']=duration
            thumbnail=track.get('thumbnail','')
            if isinstance(thumbnail,str) and len(thumbnail)<=512 and safe_cdn_url(thumbnail):item['thumbnail']=thumbnail
            clean.append(item)
        with self.db:
            old=self.get(owner)
            if old['revision']!=revision:
                raise web.HTTPConflict(text=json.dumps({'error':'LIBRARY_CHANGED'}),content_type='application/json')
            self.db.execute('INSERT INTO music_libraries(owner,revision,tracks) VALUES (?,?,?) ON CONFLICT(owner) DO UPDATE SET revision=excluded.revision,tracks=excluded.tracks',
                            (owner,revision+1,json.dumps(clean,ensure_ascii=False)))
        result = self.get(owner)
        if self.store is not None and hasattr(self.store, 'update'):
            try:
                self.store.update({f'music_libraries/{owner}': result})
            except Exception:
                pass
        return result

    def delete(self, owner):
        try:
            owner = self.owner(owner)
        except ValueError:
            return
        with self.db:
            self.db.execute('DELETE FROM music_libraries WHERE owner=?', (owner,))
        if self.store is not None and hasattr(self.store, 'update'):
            try:
                self.store.update({f'music_libraries/{owner}': {'owner': owner, 'revision': 0, 'tracks': []}})
            except Exception:
                pass
