"""Upper-bound diagnostic: grant zero latency to visible metadata or logo keys."""
from collections import Counter
import json
from pathlib import Path
import sys
from score import read
from trial import digest


def analyze(d):
    first = {}
    for page in read(d/'ads.jsonl'):
        if page['kind'] == 'page':
            for h in page['mh']:
                first.setdefault(h, page['t'])
    users = {}
    events = []
    c = Counter()
    for r in read(d/'events.jsonl'):
        if r['kind']=='chain':
            events.append(r)
        if r['kind']=='user':
            users[r['token'],r['arm']] = r
    for e in events:
        t = e['t0']
        a,b = (users.get((e['token'],k), {}) for k in ('base','pool'))
        h = digest(a.get('image') or b.get('image'))
        early_meta = first.get(e['mh'],float('inf')) < t
        early_logo = bool(h) and first.get(h,float('inf')) < t
        fast = bool(a.get('ok')) and a['logo_end'] < 200
        unknown = bool(e['mh']) and not h
        c.update(events=1, fast=int(fast), early_meta=int(early_meta),
                 early_logo=int(early_logo), either=int(early_meta or early_logo),
                 unresolved_ipfs_image=int(unknown),
                 optimistic=int(fast or early_meta or early_logo or unknown))
    return dict(c)


if __name__ == '__main__':
    print(json.dumps(analyze(Path(sys.argv[1]))))

