from collections import Counter
from statistics import median
import math,json,sys
def q(v):
    x=sorted(v)
    return [len(x),round(median(x),2),round(x[math.ceil(.95*len(x))-1],2)] if x else []
def analyze(pairs):
    print('n',len(pairs))
    for a in ['join','race','demand']:
        arms=[p[a] for p in pairs]
        t=[r['logo_end'] for r in arms if r['ok']]
        print(a,[sum(v<=t0 for v in t) for t0 in [500,1000,3000,10000]],q(t),'meta',q([r['metadata_end'] for r in arms if 'metadata_end' in r]),Counter(r.get('error') for r in arms if not r['ok']))
    for a,b in [('join','race'),('demand','join'),('demand','race')]:
        both=[(p[a],p[b]) for p in pairs if p[a]['ok'] and p[b]['ok']]
        dif=[y['logo_end']-x['logo_end'] for x,y in both]
        print(a,b,'total',q(dif),'meta',q([y['metadata_end']-x['metadata_end'] for x,y in both]),'wins',sum(t<0 for t in dif),'500ms',Counter(tuple(p[i]['ok'] and p[i]['logo_end']<=500 for i in [a,b]) for p in pairs))
for f in sys.argv[1:]:
    d=list(map(json.loads,open(f)))
    print(f,d[0],Counter(x['kind'] for x in d))
    assert d[-1]['kind']=='end'
    ev={r['token']:r for r in d if r['kind']=='chain' and r['eligible']}
    p={k:{} for k in ev}
    for x in d:
        if x['kind']=='user':
            assert x['arm'] not in p[x['token']]
            p[x['token']][x['arm']]=x
    assert all(set(v)=={'join','race','demand'} for v in p.values())
    print('conflicts',[(k,sum(len({r[k] for r in v.values() if k in r})>1 for v in p.values())) for k in ('meta','metadata_sha','image','logo_sha')])
    print('dispatch',q(x['metadata_start'] for x in d if x['kind']=='user'))
    print('decisions',Counter(r['why'] for r in d if r['kind']=='decision'))
    for b in [False,True]:
        ff=[r for r in d if r['kind']=='fetch' and r['backup']==b]
        print('backup',b,'count',len(ff),'ok',sum('blocks' in r for r in ff),'started ms',q((r['start']-ev[r['token']]['t0'])*1000 for r in ff),'duration',q((r['at']-r['start'])*1000 for r in ff))
    print('all')
    analyze(list(p.values()))
    print('both pending at user ingress')
    analyze([v for v in p.values() if all(v[i].get('metadata_flight')=='join_warm' for i in ('join','race'))])
    backup={r['token']:r for r in d if r['kind']=='fetch' and r['backup']}
    print('only launched (selection bias)')
    analyze([p[k] for k in backup])
    orig={r['token']:r for r in d if r['kind']=='fetch' and not r['backup'] and r['side']==ev[r['token']]['side']}
    print('backup ack first',sum('blocks' in b and ('blocks' not in orig[k] or b['at']<orig[k]['at']) for k,b in backup.items()))
