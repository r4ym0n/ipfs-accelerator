"""One draw per page, before network queues. No content requests. Frozen R137 policy."""
import json
from pathlib import Path
import sqlite3
from collections import Counter
from trial import digest
from score import read


def probability(i,n):
    target = 0 if n < 20 else n-1
    return 1/n, .6/n + .4*(i==target)


def evaluate(d, db):
    rows = list(read(d/'ads.jsonl'))
    if not rows or rows[-1]['kind']!='end' or rows[-1].get('stopped'):
        return
    groups = {}
    for r in rows:
        if r['kind']!='page' or not r['mh']:
            continue
        for i,h in enumerate(r['mh']):
            groups.setdefault(h, (r['t'],i,len(r['mh'])))
    out = Counter(pages=sum(r['kind']=='page' and bool(r['mh']) for r in rows))
    start,end = rows[0]['t']+30, rows[-1]['t']-30
    query = """SELECT t.meta_cid,s.first_ms FROM tokens t JOIN token_sources s USING(token_key)
               WHERE s.first_source='pumpdev' AND s.first_ms>=? AND s.first_ms<?"""
    for cid,ms in db.execute(query,(start*1000,end*1000)):
        out['events'] += 1
        h = digest(cid)
        if h not in groups:
            continue
        ts,i,n = groups[h]
        if ts >= ms/1000:
            continue
        a,b = probability(i,n)
        out.update(early=1,uniform=a,weighted=b,edge=int(i==(0 if n<20 else n-1)))
        if ts+1 < ms/1000:
            out.update(uniform_1s=a,weighted_1s=b)
    return out


def main(root, db):
    train = Counter()
    by_window = {}
    for d in sorted(root.glob('w[0-9][0-9]')):
        out = evaluate(d, db)
        if out is None:
            continue
        by_window[d.name] = out
        if d.name<'w08':
            train.update(out)
    return dict(train=train, heldout=by_window.get('w08'), windows=by_window)


if __name__=='__main__':
    db=sqlite3.connect('file:/var/lib/ipfs-preheat70/state.sqlite?mode=ro',uri=True)
    try:
        print(json.dumps(main(Path('/opt/lab133'),db)))
    finally:
        db.close()

