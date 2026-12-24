"""Report both HK windows together and remove repeat metadata/image roots as a sensitivity check."""
import sys,json
from pathlib import Path
from metrics import group,C,q

def combine(ds):
    both=[];fresh=[];metas=set();imgs=set()
    for d in ds:
        rows=list(map(json.loads,(Path(d)/'events.jsonl').open()))
        assert rows[-1]['kind']=='end'
        users={(x['token'],x['arm']):x for x in rows if x['kind']=='user'}
        for x in rows:
            if x['kind']!='chain' or not x['meta']:continue
            a,b=[users[x['token'],k] for k in ('control','warm')]
            both.append((a,b))
            img=a.get('image') or b.get('image')
            if x['meta'] not in metas and img and img not in imgs:fresh.append((a,b))
            metas.add(x['meta'])
            if img:imgs.add(img)
    group('combined',both)
    group('fresh both roots observed',fresh)
    for t in (500,1000,3000,10000):
        print(t,C(tuple(r['ok'] and r['logo_end']<=t for r in pair) for pair in both))
    for side in (0,1):
        print(side,'image GET',q(pair[side]['logo_end']-pair[side]['logo_start'] for pair in both if pair[side]['ok']))
if __name__=='__main__':combine(sys.argv[1:])
