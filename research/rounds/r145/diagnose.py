"""Read-only R143/R145 diagnostics. Print aggregate metrics only."""
from pathlib import Path
import json
from collections import Counter
from statistics import median
import sqlite3
import sys


def lines(path):
    with path.open() as f:
        for line in f:
            if line.endswith('\n'):
                yield json.loads(line)


def timeline(rows):
    head = None
    ads, keys = {}, {}
    for r in rows:
        if r['kind'] == 'head':
            head = r['t']
        elif r['kind'] == 'ad' and head is not None:
            ads[r['key']] = head, r['t']
        elif r['kind'] == 'page' and r['ad'] in ads:
            for h in r['mh']:
                keys.setdefault(h, (*ads[r['ad']],r['t']))
    return keys


def summarize(d, db):
    ticks = timeline(lines(d/'ads.jsonl'))
    users,events = {}, []
    for x in lines(d/'events.jsonl'):
        if x['kind']=='user':
            users[x['token'],x['arm']] = x
        elif x['kind']=='chain':
            events.append(x)
    seen=set()
    c=Counter()
    lead=[]
    for e in events:
        mint=e['token']
        if mint in seen:
            continue
        seen.add(mint)
        a,b=[users.get((mint,k),{}) for k in ('base','pool')]
        conflict=all(x.get('ok') for x in [a,b]) and any(a[k]!=b[k] for k in ['metadata_sha','logo_sha'])
        fast=bool(b.get('ok') and b['logo_end']<200 and not conflict)
        c.update(n=1,fast=int(fast),conflict=int(conflict))
        if e['uri_kind']!='root':
            c['external_fast']+=int(fast)
            continue
        c.update(root=1,root_fast=int(fast))
        t=e['t0']
        if e['mh'] in ticks:
            h,ad,p=ticks[e['mh']]
            c.update(found=1,head=int(h<t),ad=int(ad<t),page=int(p<t),
                     lead500=int(p<t-.5),walk=int(h<t<=p),walk_slow=int(h<t<=p and not fast),
                     page_slow=int(p<t and not fast))
        both=all(b.get(k+'_flight')=='local_root' for k in ('metadata','logo'))
        c.update(local=int(both),local_fast=int(both and fast))
        timing=db.execute("""SELECT s.first_ms,t.ready_ms FROM token_sources s
                  JOIN tokens t USING(token_key)
                  WHERE s.token_key=? AND s.first_source='pumpdev' AND t.token=? AND t.meta_cid=?""",
                  ('solana:'+mint.lower(),mint,e['meta'])).fetchone()
        if timing:
            first,ready=timing
            gap=t*1000-first
            lead.append(gap)
            if gap>=150:
                c['lead150']+=1
                c['lead150fast']+=int(fast)
            if gap<100:
                c['leadlt100']+=1
                c['leadlt100fast']+=int(fast)
            c.update(feed=1,first_early=int(gap>0),first_early_fast=int(gap>0 and fast),
                     ready=int(bool(ready is not None and ready<gap)),ready_fast=int(bool(ready is not None and ready<gap and fast)))
    saved=json.loads((d/'result.json').read_text())
    assert c['n']==saved['groups']['all']['ad']['n']
    assert c['fast']==saved['groups']['all']['ad']['under200']
    return dict(window=d.name, mode=next(iter(saved['modes'])), lead_ms=round(median(lead),1) if lead else None, **c)


if __name__=='__main__':
    db=sqlite3.connect('file:/var/lib/ipfs-preheat70/state.sqlite?mode=ro', uri=True)
    try:
        for n in range(1,int(sys.argv[1])+1):
            path=Path('/opt/lab137') / f'cycle-{n:05}'
            print(json.dumps(summarize(path, db)))
    finally:
        db.close()

