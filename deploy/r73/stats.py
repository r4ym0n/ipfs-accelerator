import json,statistics as st,math,sys
from pathlib import Path
def q(xs):
    return [len(xs),round(st.median(xs),2),round(sorted(xs)[math.ceil(len(xs)*.95)-1],2)] if xs else []
d=Path(sys.argv[1])
pairs=list(map(json.loads,(d/'pairs.jsonl').open()))
both=[r for r in pairs if r['seq']['ok'] and r['direct']['ok']]
print('pairs',len(pairs),'unique',len({r['direct']['image'] for r in pairs}),'both',len(both),'conflicts',sum(r['direct']['logo_sha']!=r['ref'] or r['seq']['logo_sha']!=r['ref'] or r['seq']['image']!=r['direct']['image'] for r in both))
for k in ('seq','direct'):
    xs=[r[k]['logo_end'] for r in pairs if r[k]['ok']]
    print(k,q(xs),[sum(x<=t for x in xs) for t in [200,300,500,1000,3000,10000]])
ds=[r['seq']['logo_end']-r['direct']['logo_end'] for r in both]
print('saved',q(ds),[sum(x>t for x in ds) for t in (0,100,200)])
data=list(map(json.loads,(d/'events.jsonl').open()))
u={(r['token'],r['arm']):r for r in data if r['kind']=='user'}
seen=set();first=[]
for r in data:
    if r['kind']=='chain' and r['meta']:
        a,b=[u[r['token'],k] for k in ['control','warm']]
        if a.get('image') not in seen:
            seen.add(a.get('image'))
            first.append((a,b))
for i in [0,1]:
    xs=[r[i]['logo_end'] for r in first if r[i]['ok']]
    print('first image',i,len(first),q(xs),[sum(x<=t for x in xs) for t in (100,200,500,1000,3000,10000)])
