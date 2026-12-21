from research_metrics import *
a=read(folder(64))
assert a[-1]['kind']=='end'
print('events',C(x['kind'] for x in a))
u={r['token']:r for r in a if r['kind']=='user'}
assert len(u)==sum(x['kind']=='chain' for x in a)
times=[r['logo_end'] for r in u.values() if r['ok']]
print('eligible',sum(bool(x['meta']) for x in u.values()),'loaded',deadlines(times),q(times))
for source in ['PumpDev','PumpPortal']:
    w=[x for x in a if x.get('source')==source and x['kind']=='ws']
    print(source,len(w),'images',sum(bool(x['images']) for x in w),'common',len({x['token'] for x in w}&u.keys()))
seen=set()
first=set()
for x in a:
    if x['kind']=='chain' and x['meta'] not in seen:
        seen.add(x['meta']);first.add(x['token'])
for mode in ('derived','cached','either'):
    match={}
    for r in a:
        if r['kind'] not in (('derived','cached') if mode=='either' else (mode,)):continue
        k=r['token']
        if k in u and r['meta']==u[k]['meta'] and u[k].get('image'):
            match.setdefault(k,r)
    print(mode,'match',len(match),'conflict',sum(u[k]['image']!=r['image'] for k,r in match.items()))
    for sub in ['all','first']:
        v=[(r,u[k]) for k,r in match.items() if u[k]['image']==r['image'] and (sub=='all' or k in first)]
        dt=[(r['at']-x['t0'])*1000 for r,x in v]
        diff=[(r['at']-x['t0'])*1000-x['logo_start'] for r,x in v]
        print(sub,'vs chain',q(dt),sum(t<0 for t in dt),'vs image',q(diff),sum(t<0 for t in diff),'over100',sum(t<-100 for t in diff))
