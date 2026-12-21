import json,sys,statistics as st
from collections import defaultdict, Counter
from pathlib import Path
groups=defaultdict(list)
for name in sys.argv[1:]:
    data=list(map(json.loads,(Path(name)/'events.jsonl').open()))
    assert data[-1]['kind']=='end'
    u={(r['token'],r['arm']):r for r in data if r['kind']=='user'}
    for r in data:
        if r['kind']!='chain' or not r['meta']:continue
        a,b=[u[r['token'],k] for k in ('control','warm')]
        mode=b.get('metadata_flight')
        groups['all'].append((a,b))
        groups[mode].append((a,b))
        if mode=='join_warm':
            groups['age<100' if b['metadata_age']<100 else 'age>=100'].append((a,b))
for mode,p in groups.items():
    both=[(x,y) for x,y in p if x['ok'] and y['ok']]
    def delta(f):
        return round(st.median(f(y)-f(x) for x,y in both),1) if both else None
    print(mode,len(p),'500ms/1s/10s',[[sum(t[i]['ok'] and t[i]['logo_end']<=ms for t in p) for i in (0,1)] for ms in [500,1000,10000]],'both',len(both),'median diff metadata,logo GET,total',delta(lambda r:r['metadata_end']),delta(lambda r:r['logo_end']-r['logo_start']),delta(lambda r:r['logo_end']))
