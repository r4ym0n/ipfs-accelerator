import collections,json,sys
from ws_metrics import dist
for p in sys.argv[1:]:
    a=list(map(json.loads,open(p)))
    assert a[-1]['kind']=='end'
    events={x['token']:x for x in a if x['kind']=='request'}
    print(p,len(events),collections.Counter(x['uri_kind'] for x in events.values()),
          collections.Counter(x.get('host') for x in events.values() if x['uri_kind']=='http'))
    print('stream errors',collections.Counter((x['source'],x.get('error')) for x in a if x['kind']=='feed_error'))
    eligible={k for k,x in events.items() if x['supported']}
    matches=[1000*(events[x['token']]['t0']-x['t0']) for x in a if x['kind']=='signal' and x['token'] in eligible and x['uri_hash']==events[x['token']]['uri_hash']]
    print('eligible',len(eligible),'matched',dist(matches),'ahead',sum(t>0 for t in matches))
    results={}
    for k in ('merged','demand'):
        results[k]={r['token']:r for r in a if r['kind']==k}
        assert set(results[k])==eligible
        rows=list(results[k].values())
        print(k,collections.Counter(x.get('error','ok') for x in rows),'ipfs images',sum(bool(x.get('ipfs')) for x in rows),
              'join meta/img',*[sum(bool(x.get(f+'_join')) for x in rows) for f in ('meta','image')],
              'meta',dist(x['meta_ms'] for x in rows if 'meta_ms' in x),
              'total',dist(x['total'] for x in rows if x['ok']),
              'deadlines',[sum(x['ok'] and x['total']<=t for x in rows) for t in (500,1000,3000,10000)])
    for k in ('meta_sha','sha'):
        pairs=[(results['merged'][t][k],results['demand'][t][k]) for t in eligible if all(k in v[t] for v in results.values())]
        print(k,len(pairs),'conflicts',sum(x!=y for x,y in pairs))
