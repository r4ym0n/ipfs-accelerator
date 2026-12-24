"""Replay the HK third-arm traces. Keep canceled answers distinct from misses."""
import json
import math
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median

PREFIX = {'Qmdv6y': 'Pinata', '12D3KooWN6': 'WN6',
          '12D3KooWPu': 'PudrX', '12D3KooWGt': 'Filebase'}


def read(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def replay(d, totals):
    events = read(d/'events.jsonl')
    meta = {r['meta'] for r in events if r['kind']=='user'}
    image = {r.get('image') for r in events if r['kind']=='user'}
    rows = read(d/'third/demand/peer.jsonl')
    puts = {r['put'] for r in rows if 'put' in r}
    probes = {r['cid'] for r in rows if r.get('probe')}
    group, inbound = defaultdict(dict), defaultdict(list)
    for r in rows:
        if 'in' in r:
            inbound[r['in'],r['peer'],r['slot'],r['conn']].append(r['at'])
        if 'result' in r and r['cid'] not in probes:
            p, = [name for prefix,name in PREFIX.items() if r['peer'].startswith(prefix)]
            assert p not in group[r['cid']]
            group[r['cid']][p] = r
    stats = defaultdict(Counter)
    for cid, asks in group.items():
        assert len(asks)==3
        stage = 'meta' if cid in meta else 'image' if cid in image else 'other'
        blocks = [p for p,r in asks.items() if r['result']=='block']
        for p,r in asks.items():
            x = stats[p]
            x['attempt'] += 1
            x[r['result']] += 1
            if r.get('sent'):
                x['sent'] += 1
                arrivals = inbound[cid,r['peer'],r['slot'],r['conn']]
                if len(arrivals)==1 and arrivals[0]>=r['at']:
                    x['matched_in'] += 1
                    if r['result']=='context canceled' and arrivals[0]>r['at']+r['us']:
                        x['late_in'] += 1
            if cid in puts and blocks==[p]:
                x['only_block_put'] += 1
                x[stage] += 1
                if all(v['result']=='dont_have' for q,v in asks.items() if q!=p):
                    x['both_others_negative'] += 1
    for p,x in stats.items():
        totals[p].update(x)
    arms = {a:{r['token']:r for r in events if r['kind']=='user' and r['arm']==a}
            for a in ('base','third')}
    ids = {r['token'] for r in events if r['kind']=='chain' and r['meta']}
    assert ids==arms['base'].keys()==arms['third'].keys()
    pairs = Counter()
    diff = []
    for i in ids:
        a,b = [arms[k][i] for k in ('base','third')]
        if a['ok'] and b['ok']:
            assert all(a[f]==b[f] for f in ('metadata_sha','logo_sha','image'))
            diff.append(b['logo_end']-a['logo_end'])
        pairs['new_complete'] += b['ok'] and not a['ok']
        pairs['lost_complete'] += a['ok'] and not b['ok']
        fast_a,fast_b = [z['ok'] and z['logo_end']<200 for z in (a,b)]
        pairs['new_fast'] += fast_b and not fast_a
        pairs['lost_fast'] += fast_a and not fast_b
    return dict(mints=len(ids), paired=len(diff), median_delta_ms=round(median(diff),2),
                **pairs, stats=stats)


def timing(windows,arm):
    rows = [r for d in windows for r in read(d/'events.jsonl')
            if r['kind']=='user' and r['arm']==arm]
    vals = sorted(r['logo_end'] for r in rows if r['ok'])
    return dict(n=len(rows), counts=[sum(x<t for x in vals) for t in (200,500,1000,3000,10000)],
                success_ms=[vals[math.ceil(q*len(vals))-1] for q in (.50,.95)])


out = {}
for name in ('r97','r105'):
    totals = defaultdict(Counter)
    windows = sorted(Path('runs',name).glob('*-*'),reverse=True)
    assert len(windows)==2 and windows[0].name.startswith('std')
    out[name] = {d.name:replay(d,totals) for d in windows}
    out[name]['total'] = totals
    out[name]['timing'] = {a:timing(windows,a) for a in ('base','third')}
print(json.dumps(out,indent=2))
