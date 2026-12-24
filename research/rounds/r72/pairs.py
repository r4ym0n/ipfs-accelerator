"""Predefined usable contrasts. Keep outage windows separate."""
import statistics as st,json,math
from pathlib import Path
from collections import Counter
def get(name):
    d=list(map(json.loads,Path('runs/hk'+name+'/events.jsonl').open()))
    assert d[-1]['kind']=='end'
    u={(r['token'],r['arm']):r for r in d if r['kind']=='user'}
    return [{k:u[r['token'],k] for k in (['control','warm'] if name.startswith('70') else ['native','control','connect','warm'])} for r in d if r['kind']=='chain' and r['meta']]
def report(names,left,right):
    rows=[r for n in names for r in get(n)]
    print(names,left,right)
    for first in (False,True):
        seen=set()
        def keep(r):
            key=r[left]['meta']
            if first and key in seen:return False
            seen.add(key)
            return True
        pairs=[(r[left],r[right]) for r in rows if keep(r)]
        def q(xs):return [round(st.median(xs),2),round(sorted(xs)[math.ceil(.95*len(xs))-1],2)] if xs else []
        both=[(a,b) for a,b in pairs if a['ok'] and b['ok']]
        print('first' if first else 'all',len(pairs),'both',len(both),'conflicts',sum(any(a[k]!=b[k] for k in ('metadata_sha','image','logo_sha')) for a,b in both))
        for i in range(2):
            xs=[r[i]['logo_end'] for r in pairs if r[i]['ok']]
            print(i,[sum(x<=t for x in xs) for t in [500,1000,3000,10000]],q(xs),Counter(r[i].get('error') for r in pairs if not r[i]['ok']))
        for f in (lambda r:r['metadata_end'],lambda r:r['logo_end']-r['logo_start'],lambda r:r['logo_end']):
            ds=[f(b)-f(a) for a,b in both]
            print('delta',q(ds),'faster',sum(x<0 for x in ds))
        for t in [500,10000]:
            print(t,Counter(tuple(r['ok'] and r['logo_end']<=t for r in pair) for pair in pairs))
for a,b in [('native','control'),('control','connect')]:
    report(['72-b','72-c'],a,b)
report(['72-a','72-c'],'control','warm')
report(['70-1','70-2','72-a','72-c'],'control','warm')
