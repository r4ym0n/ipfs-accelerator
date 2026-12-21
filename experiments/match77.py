import sys,json,math,statistics as st
from collections import Counter
def read(p):return list(map(json.loads,open(p)))
b,d=map(read,sys.argv[1:])
assert d[-1]['kind']=='end' and b[-1]['kind']=='summary'
lo=max(next(x['start'] for x in d if 'start' in x),next(x['at'] for x in b if x['kind']=='first'))
hi=min(next(x['end'] for x in d if 'end' in x),b[-1]['at'])
chain={x['token']:x for x in d if x['kind']=='chain' and lo<=x['t0']<=hi}
u={x['token']:x for x in d if x.get('arm')=='control' and x['token'] in chain and x['ok']}
hints={};loose={};mints=set()
for x in b:
    if x['kind']=='hint':hints.setdefault(x['token'],x)
    if x['kind']=='fields':
        mints.update(x['m'])
        for m in x['m']:
            if m in u and u[m]['image'] in x['c']:loose.setdefault(m,x['t0'])
print('frames',b[-1]['counts'],'unique mints hints',len(hints),'window s',round(hi-lo,1))
print('chain',len(chain),'roots',sum(bool(x['meta']) for x in chain.values()),'success',len(u),'mint seen',len(set(chain)&mints),'hint overlap',len(chain.keys()&hints.keys()))
def details(name,rows):
    print(name,len(rows))
    for k in ('t0','metadata_end','logo_end'):
        delta=sorted((t-u[m]['t0'])*1000-(0 if k=='t0' else u[m][k]) for m,t in rows.items())
        if delta:print(k,'earlier',sum(x<0 for x in delta),'delta min p50 p95',*[round(v,2) for v in (min(delta),st.median(delta),delta[math.ceil(.95*len(delta))-1])])
    print('late-trimmed denominator',sum(x['t0']<=hi-5 for x in u.values()),'hits',sum(u[m]['t0']<=hi-5 for m in rows))
ok={m:x['t0'] for m,x in hints.items() if m in u and x['image']==u[m]['image']}
print('wrong',len(hints.keys()&u.keys())-len(ok))
details('strict first',ok)
details('oracle same frame',loose)
# Offline chronological join: only mints already observed on chain, no future image reference.
seen={};pending={}
for r in b:
    if r['kind']!='fields':continue
    for m in r['m']:
        if m in u:seen.setdefault(m,r['t0'])
    active=[m for m in r['m'] if m in chain and 0<=r['t0']-chain[m]['t0']<=3]
    if len(active)==len(r['c'])==1:
        pending.setdefault(active[0],(r['t0'],r['c'][0]))
details('mint appearance alone',seen)
filtered={m:t for m,(t,c) in pending.items() if m in u and c==u[m]['image']}
print('chain-assisted wrong',len(pending.keys()&u.keys())-len(filtered))
details('one chain mint in prior 3s',filtered)
