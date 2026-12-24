"""Check P0 roles and compare the same user events, including all timeouts."""
import collections,json,sys
from ws_metrics import analyse,dist
paths=sys.argv[1:]
users=[]
for path in paths:
    rows=list(map(json.loads,open(path)))
    assert any(x.get('p0') and x['kind']=='benchmark' for x in rows)
    users += [x for x in rows if x['kind']=='user' and x['meta']]
analyse(paths)
for stage in ('metadata','logo'):
    a=[r for r in users if r['arm']=='merged' and stage+'_start' in r]
    print(stage,'states',collections.Counter(r.get(stage+'_flight') for r in a))
    for state in ('join_early','join_warm','join_demand','start','local_root'):
        b=[r for r in a if r.get(stage+'_flight')==state]
        if b:print(stage,state,'attempts',len(b),'age',dist(x[stage+'_age'] for x in b),
            'written>0',sum(x[stage+'_written']>0 for x in b),
            'GET ms',dist(x[stage+'_end']-x[stage+'_start'] for x in b if stage+'_end' in x))
def cost(x):return x['logo_end'] if x['ok'] else 10000
by_arm={k:{(r['token'],r['t0']):cost(r) for r in users if r['arm']==k} for k in ('base','merged','cold')}
for k in ('base','cold'):
    a,b=by_arm[k],by_arm['merged']
    assert a.keys()==b.keys()
    print('P0 vs',k,'win/tie/loss',sum(b[i]<a[i] for i in b),sum(b[i]==a[i] for i in b),
        sum(b[i]>a[i] for i in b),'paired saved ms with failures=10s',dist(a[i]-b[i] for i in b))
