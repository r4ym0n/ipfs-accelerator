from pathlib import Path
import json,sys
read=lambda p:list(map(json.loads,Path(p).read_text().splitlines()))
b,d=map(read,sys.argv[1:])
start=next(x['at'] for x in b if x.get('host')=='prod-v2.nats.realtime.pump.fun')
t0=max(start,next(x['start'] for x in d if x['kind']=='subscription' and 'start' in x))
t1=min(b[-1]['at'],next(x['end'] for x in d if x['kind']=='subscription' and 'end' in x))
assert t1>t0
a={x['token']:x for x in d if x['kind']=='chain' and t0<=x['t0']<=t1}
seen={}
for x in b:
    if x['kind']=='observed_mint' and t0<=x['t0']<=t1:
        seen.setdefault(x['token'],x['t0'])
print('overlap',round(t1-t0,2),'chain',len(a),'eligible',sum(bool(r['meta']) for r in a.values()),'addresses',len(seen))
print('same mint ms after chain, has meta',[(round((seen[k]-a[k]['t0'])*1000),bool(a[k]['meta'])) for k in sorted(a.keys()&seen.keys())])
print('hints',sum(x['kind']=='hint' and bool(x['image']) for x in b),'stream roots frames',sum(x['kind']=='stream' for x in b))
print(b[-1]['counts'])
