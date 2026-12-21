from pathlib import Path
import json,sys,statistics as st
data={}
for x in map(json.loads,open(sys.argv[1])):
    if 'window' not in x:continue
    k=x['round'],x['i']
    data.setdefault(k,{})[x['window']]=x
assert len(data)==10 and all(len(p)==2 for p in data.values())
for arm in (False,True):
    a=[p[arm] for p in data.values()]
    t=sorted(x['ms'] for x in a if x['ok'])
    print('window',arm,'success',[sum(v<=s for v in t) for s in (500,1000,3000,5000)],'median',st.median(t) if t else None,'p95',max(t,default=None))
paired=[];tails=[]
for k,p in sorted(data.items()):
    a,b=p[False],p[True]
    print(k,*[(x['ms'],x['ok'],len(x['blocks'] or []),(x['blocks'] or [None])[0]) for x in (a,b)])
    if a['ok'] and b['ok']:
        paired.append(b['ms']-a['ms'])
        tails.append(b['ms']-b['blocks'][0]-a['ms']+a['blocks'][0])
print('pairs',len(paired),'wins',sum(d<0 for d in paired),'median',st.median(paired) if paired else None,'post-root median',st.median(tails) if tails else None)
