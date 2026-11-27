"""Read SD filenames only; import display metadata without changing audio files."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
import re
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


def scan(root):
    root=Path(root)
    folder=next((p for p in root.iterdir() if p.is_dir() and p.name.casefold()=='mp3'),None)
    if folder is None:raise ValueError('Khong tim thay thu muc mp3 o goc the.')
    tracks={}
    for path in folder.iterdir():
        if not path.is_file():continue
        found=re.fullmatch(r'(\d{4})(?:[ _-]+(.+))?\.mp3',path.name,flags=re.IGNORECASE)
        if not found:continue
        number=int(found[1]);title=(found[2] or f'Bài {number:04d}').strip()
        if not 1<=number<=9999 or number in tracks:raise ValueError('So bai khong hop le hoac trung: '+path.name)
        if not 1<=len(title)<=80 or any(ord(c)<32 for c in title):raise ValueError('Ten bai khong hop le: '+path.name)
        tracks[number]={'id':number,'title':title}
    if not 1<=len(tracks)<=64:raise ValueError('Can 1..64 file MP3, ten bat dau bang 4 chu so, vi du 0001.mp3.')
    return [tracks[n] for n in sorted(tracks)]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sd-root',type=Path,required=True)
    parser.add_argument('--server-project',type=Path,required=True)
    parser.add_argument('--server-url')
    parser.add_argument('--dry-run',action='store_true')
    args=parser.parse_args()
    tracks=scan(args.sd_root)
    if args.dry_run:print(json.dumps(tracks,ensure_ascii=False,indent=2));return
    config=json.loads((args.server_project/'server/config.json').read_text(encoding='utf-8-sig'))
    base=args.server_url or f'http://127.0.0.1:{config.get("http_port",8088)}'
    parsed=urlsplit(base)
    if parsed.scheme not in {'http','https'} or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment or parsed.path not in {'','/'}:
        raise ValueError('Dia chi server khong hop le.')
    endpoint=base.rstrip('/')+'/api/music/catalog'
    headers={'X-API-Key':config['api_key'],'Content-Type':'application/json'}
    with urlopen(Request(endpoint,headers=headers),timeout=8) as response:current=json.load(response)
    body=json.dumps({'revision':current['revision'],'tracks':tracks},ensure_ascii=False).encode()
    with urlopen(Request(endpoint,data=body,headers=headers,method='POST'),timeout=8) as response:result=json.load(response)
    print(f'Da luu {len(result["tracks"])} bai. Mo app, vao Nhac va nhan Tai lai.')
    print('File nhac tren the duoc giu nguyen. Khong can quet Face.')


if __name__=='__main__':
    try:main()
    except HTTPError as exc:raise SystemExit(f'Server HTTP {exc.code}. Kiem tra server/API key; neu 409, chay lai de doc revision moi.')
    except (OSError,ValueError,KeyError,URLError) as exc:raise SystemExit(str(exc))
