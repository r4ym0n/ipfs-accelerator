"""Read-only R141/R142 replay. Input is completed R137 cycle directories."""
from collections import Counter, defaultdict
from pathlib import Path
import json
import statistics
import sys


def records(path):
    with path.open() as src:
        for line in src:
            yield json.loads(line)


def observe(rows, c, times):
    head = None
    ads, keys = {}, {}
    for r in rows:
        kind = r['kind']
        c[kind] += 1
        if kind == 'head':
            head = r['t']
        elif kind == 'ad':
            ads[r['key']] = (head, r['t'])
            c['backfill'] += int(r['depth'] > 0)
            c['ctx_entry'] += int(r['ctx_entry'])
            c['protocol_8012'] += int(r['protocol']=='8012')
            c['removed'] += int(r['remove'])
        elif kind == 'page':
            h, ad = ads[r['ad']]
            page = r['t']
            times['head_page'].append(page-h)
            hashes = r['mh']
            for i,k in enumerate(hashes):
                keys.setdefault(k, (h, ad, page, len(hashes), i, r['key']))
    return keys


def run(paths):
    seen = set()
    groups = defaultdict(Counter)
    timing = defaultdict(list)
    upstream = Counter()
    for path in paths:
        if not (path/'result.json').exists():
            raise ValueError('unfinished cycle')
        keys = observe(records(path/'ads.jsonl'), upstream, timing)
        rows = list(records(path/'events.jsonl'))
        node = next(r for r in rows if r['kind']=='node')
        mode, policy = node['mode'], node['policy']
        users = {(r['token'],r['arm']):r for r in rows if r['kind']=='user'}
        probes = {r['mh']:r for r in rows if r['kind']=='probe'}
        sampled = defaultdict(list)
        for k,p in probes.items():
            if k in keys and abs(keys[k][2] - (p['t'] - p['age'])) < .002:
                sampled[keys[k][-1]].append(p['t'])
        observed = set()
        for r in rows:
            if r['kind']!='chain' or (mode,r['token']) in seen:
                continue
            seen.add((mode,r['token']))
            h,t = r['mh'],r['t0']
            c = Counter(events=1,ipfs=int(bool(h)))
            base = users.get((r['token'],'base'),{})
            fast = base.get('ok') and base['logo_end'] < 200
            c['fast'] += int(bool(fast))
            if h in keys:
                head,ad,page,n,i,key = keys[h]
                timing['page_event'].append(page-t)
                timing['head_event'].append(head-t)
                c.update(found=1,head_first=int(head<t),ad_first=int(ad<t))
                if page < t:
                    p = probes.get(h,{})
                    sel = p.get('t',t)<t
                    ready = p.get('done',t)<t
                    c['unique_early'] += int(h not in observed)
                    c['unique_selected'] += int(sel and h not in observed)
                    observed.add(h)
                    if sel and not ready:
                        c['partial_'+str(p.get('classification'))] += 1
                    c.update(early=1,slow=int(not fast),selected=int(sel),
                             ready=int(ready),slow_ready=int(ready and not fast),
                             uniform=1/n,weighted=.6/n+.4*(i==(0 if n<20 else n-1)))
                    if not sel:
                        if sampled[key] and min(sampled[key]) < t:
                            c['other_key'] += 1
                        else:
                            c['no_timely_page_probe'] += 1
                        c['miss_over_1s'] += int(t-page>1)
            for group in ('all',mode,mode+'-'+policy,path.name):
                groups[group].update(c)
    return dict(groups=groups,upstream=upstream,
                median_seconds={k:round(statistics.median(v),3) for k,v in timing.items()})


if __name__=='__main__':
    print(json.dumps(run([Path(x) for x in sys.argv[1:]])))

