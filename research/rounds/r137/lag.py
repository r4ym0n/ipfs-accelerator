"""Estimate observation lag for the Pinata PreviousID walk, without assuming upload times."""
from pathlib import Path
import json
import sqlite3
from collections import Counter, defaultdict
from statistics import median
from score import read
from trial import digest


def analyze(root, db):
    delta = defaultdict(list)
    c = Counter()
    for d in sorted(root.glob('w[0-9][0-9]')):
        ads = list(read(d/'ads.jsonl'))
        if not ads or ads[-1]['kind']!='end':
            continue
        observation = {}
        keys = {}
        head = None
        for r in ads:
            if r['kind']=='head':
                head = r['t']
            elif r['kind']=='ad' and head:
                observation[r['key']] = (head, r['t'],r['depth'])
            elif r['kind']=='page':
                for h in r['mh']:
                    keys.setdefault(h, (*observation[r['ad']], r['t']))
        lower = (ads[0]['t']+30)*1000
        upper = (ads[-1]['t']-30)*1000
        rows = db.execute("""SELECT t.meta_cid,s.first_ms FROM tokens t JOIN token_sources s USING(token_key)
                    WHERE s.first_source='pumpdev' AND s.first_ms>=? AND s.first_ms<?""",(lower,upper))
        for cid,ms in rows:
            c['events'] += 1
            h = digest(cid)
            if h not in keys:
                continue
            head,ad,depth,page = keys[h]
            t = ms/1000
            c.update(observed=1, earlier_head=int(head<t), earlier_ad=int(ad<t),
                     earlier_page=int(page<t), walk_loss=int(head<t<=page),
                     within_1s_late_head=int(0<=head-t<1), backfilled=int(depth>0))
            delta['page_minus_head'].append(page-head)
            delta['page_minus_feed'].append(page-t)
            delta['head_minus_feed'].append(head-t)
            if page>=t:
                delta['late_page_minus_feed'].append(page-t)
    return dict(counts=c, median_seconds={k:round(median(v),3) for k,v in delta.items()})


if __name__=='__main__':
    db=sqlite3.connect('file:/var/lib/ipfs-preheat70/state.sqlite?mode=ro',uri=True)
    try:
        print(json.dumps(analyze(Path('/opt/lab133'),db)))
    finally:
        db.close()

