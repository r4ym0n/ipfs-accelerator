import json,sys,collections
from ws_metrics import dist
for p in sys.argv[1:]:
    a=list(map(json.loads,open(p)))
    assert a[-1]['kind']=='end' and any(r.get('hint') for r in a if r['kind']=='benchmark')
    hints=[x for x in a if x['kind']=='hint']
    print('hints',len(hints),sum(x['accepted'] for x in hints),'dispatch_ms',dist(x['delay_ms'] for x in hints))
    requested={x['token'] for x in a if x['kind']=='request' and x['meta']}
    print('eligible',len(requested),'hinted',len(requested&{x['token'] for x in hints if x['accepted']}))
    for k in ('base','merged'):
        u=[x for x in a if x['kind']=='user' and x['arm']==k and x['token'] in requested]
        assert len(u)==len(requested)
        first={}
        for x in sorted(u,key=lambda x:x['t0']):first.setdefault(x['meta'],x)
        print(k,'distinct roots',len(first),'first successful',dist(x['logo_end'] for x in first.values() if x['ok']))
        for role in ('metadata','logo'):
            print(k,role,collections.Counter(x.get(role+'_flight') for x in u),
                  'age',dist(x[role+'_age'] for x in u if (x.get(role+'_flight') or '').startswith('join')))
    print('snapshot images',sum(bool(r.get('image')) for r in a if r['kind']=='snapshot'))
    byarm={k:{x['token']:x for x in a if x['kind']=='user' and x['arm']==k and x['token'] in requested} for k in ('base','merged')}
    pairs=[(byarm['base'][t],byarm['merged'][t]) for t in requested]
    valid=[(x,y) for x,y in pairs if x['ok'] and y['ok']]
    for stage in ('metadata','logo'):
        def elapsed(r):
            return r[stage+'_end']-r[stage+'_start']
        print(stage,'paired ms saved',dist(elapsed(x)-elapsed(y) for x,y in valid),'wins',sum(elapsed(x)>elapsed(y) for x,y in valid))
