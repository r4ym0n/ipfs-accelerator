"""R183 paired event analysis, including unsupported and missing results."""
import collections,json,math,statistics,sys
from pathlib import Path
root=Path(sys.argv[1])
events={}
removed=set()
results={}
counts=collections.Counter()
for r in map(json.loads,open(root/'events.jsonl')):
    k=r['kind']
    counts[k]+=1
    if k=='event':events[r['key']]=r
    if k=='removed':removed.add(r['key'])
    if k=='result':results[r['key']]=r
print('log',counts)
rows=[results.get(k,{'reason':'missing'}) for k in events if k not in removed]
def val(x):
    return x['ms'] if x.get('stage')=='done' and x['ms']<=5000 else math.inf
def rank(v,p):
    return sorted(v)[math.ceil(len(v)*p)-1] if v else None
def summary(rows):
    paired=[]
    cross=collections.Counter()
    conflicts=collections.Counter()
    for arm in 'AB':
        xs=[r.get(arm,{}) for r in rows]
        times=[val(x) for x in xs]
        ok=[t for t in times if math.isfinite(t)]
        print(arm,len(xs),[sum(t<=s for t in times) for s in (500,1000,3000,5000)],
            'full',[rank(times,p) for p in (.5,.95,.99)],'success',[rank(ok,p) for p in (.5,.95)],
            'fail',dict(collections.Counter((x.get('stage',r.get('reason')),x.get('error'),x.get(x.get('stage'),{}).get('status')) for x,r in zip(xs,rows) if not math.isfinite(val(x)))))
        for stage in ('meta','image'):
            print(stage,dict(collections.Counter(x[stage].get('winner') for x in xs if x.get(stage,{}).get('sha'))))
    for r in rows:
        a,b=r.get('A',{}),r.get('B',{})
        for stage in ('meta','image'):
            s,t=[z.get(stage,{}).get('sha') for z in (a,b)]
            if s and t and s!=t:conflicts[stage]+=1
        category=''.join(k for k,x in zip('AB',(a,b)) if val(x)<math.inf) or '-'
        cross[category]+=1
        if category=='AB':paired.append(val(b)-val(a))
    print('pairs',dict(cross),statistics.median(paired) if paired else None,'conflicts',dict(conflicts))
summary(rows)
for f in root.glob('*/engine.log'):
    print('hedges',dict(collections.Counter(x['result'] for x in map(json.loads,open(f)) if x.get('msg')=='gateway_fallback')))
refs=set()
first=[]
for r in rows:
    ref=r.get('B',{}).get('ref') or r.get('A',{}).get('ref')
    if ref and ref not in refs:
        refs.add(ref)
        first.append(r)
print('first observed image refs',len(first))
summary(first)
