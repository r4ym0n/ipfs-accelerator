"""Count exact and unique abbreviated address candidates separately."""
import json,sys,hashlib,re,math
from pathlib import Path
from collections import Counter
def stats(xs):
    xs=sorted(xs)
    return (len(xs),sum(v<0 for v in xs),*[round(xs[math.ceil(q*len(xs))-1],1) for q in (.5,.95) if xs])
def compare(d,b):
    rows=list(map(json.loads,(d/'rows.jsonl').open()))
    ev=list(map(json.loads,(b/'events.jsonl').open()))
    lo=max(next(x['at'] for x in rows if x.get('begin')),next(x['start'] for x in ev if x['kind']=='subscription' and 'start'in x))
    hi=min(next(x['at'] for x in rows if x.get('end')),next(x['end'] for x in ev if x['kind']=='subscription' and 'end'in x))
    allm={x['token']:x['t0'] for x in ev if x['kind']=='chain'}
    m={k:v for k,v in allm.items() if lo<=v<=hi}
    u={x['token']:x for x in ev if x['kind']=='user' and x['token'] in m and x['ok']}
    pic={};first={};loaded={};short={};exact={};amb=0
    for x in rows:
        if 'pic'in x:pic.setdefault(x['pic'],x['at'])
        if 'row' not in x:continue
        h=x['row']
        if x['loaded']:loaded.setdefault(h,x['at'])
        if h in first:continue
        first[h]=x['at']
        cand=set()
        for s in x['short']:
            a,z=re.split('[.…]+',s)
            cand.update(k for k in allm if k.startswith(a) and k.endswith(z))
        if len(cand)==1:
            k=cand.pop()
            if k in m:short.setdefault(k,h)
        if len(cand)>1:amb+=1
        for k in m:
            if hashlib.sha256(k.encode()).hexdigest()[:32] in x['full']:exact.setdefault(k,h)
    if "--strict" in sys.argv:exact={k:h for k,h in exact.items() if lo<=pic.get(h,-1)<=hi and lo<=first[h]<=hi}
    bodies={};source=Counter()
    for x in rows:
        if 'body' in x:bodies.setdefault(x['body'],x)
    for k,h in exact.items():
        digest=hashlib.sha256(k.encode()).hexdigest()[:32]
        for label in ['address','links','text']:
            if any(x.get('row',x.get('pic'))==h and digest in x.get(label,[]) for x in rows):source[label]+=1
    print('grouped paths',len(set(exact.values())),'sources',source)
    paired=[(k,bodies[h]) for k,h in exact.items() if h in bodies and k in u]
    print('paired types',Counter(x['mime'] for k,x in paired),'same hash',sum(x['sha']==u[k]['logo_sha'] for k,x in paired))
    both=[(k,max(first[exact[k]],x['at'])) for k,x in paired]
    print('usable vs reader complete',stats([(t-m[k])*1000-u[k]['total'] for k,t in both]))
    print('usable vs reader start',stats([(t-m[k])*1000-u[k]['logo_start'] for k,t in both]))
    print('prewindow',sum(pic.get(h,hi)<lo for h in exact.values()))
    print('browser body vs reader complete',stats([(x['at']-m[k])*1000-u[k]['total'] for k,x in paired]))
    print('dom vs reader complete',stats([(first[h]-m[k])*1000-u[k]['total'] for k,h in exact.items() if k in u]))
    print('window',round(hi-lo,2),'chain',len(m),'distinct_paths',len(first),'loaded',len(loaded),'cid',sum(x.get('cid',0) for x in rows),'requested',len(first.keys()&pic.keys()),'amb',amb)
    totals=[x['total'] for x in u.values()]
    print('user',*[sum(t<=n for t in totals) for n in (500,1000,3000,10000)],stats(totals))
    for name,g in [('exact',exact),('short',short)]:
        print(name,len(g),'5s followup',sum(m[k]<=hi-5 for k in g),sum(v<=hi-5 for v in m.values()))
        for label,ts in [('request',pic),('dom',first),('loaded',loaded)]:
            print(label,'vs chain',stats([(ts[h]-m[k])*1000 for k,h in g.items() if h in ts]),'vs reader logo start',stats([(ts[h]-m[k])*1000-u[k]['logo_start'] for k,h in g.items() if h in ts and k in u]))
if __name__=='__main__':compare(*map(Path,sys.argv[1:3]))
