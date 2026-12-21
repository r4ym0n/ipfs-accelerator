"""Only count complete runs. Preserve all token pairs in deadline denominators."""
import collections, json, sys, math, statistics

def summary(paths):
    pairs=[]
    for path in paths:
        with open(path) as f:
            rows=list(map(json.loads,f))
        assert rows[-1]['kind']=='end', 'incomplete'
        tokens=[r['token'] for r in rows if r['kind']=='event']
        items=[r for r in rows if r['kind']=='item']
        by={(r['token'],r['arm']):r for r in items}
        assert len(tokens)==len(set(tokens))==rows[-1]['n']
        assert len(by)==len(items)==len(tokens)*2
        pairs.extend((by[t,'base'],by[t,'merged']) for t in tokens)
    print('pairs',len(pairs))
    for i in range(2):
        successes=[p[i] for p in pairs if p[i]['ok']]
        ts=sorted(r['ready_ms'] for r in successes)
        print(['base','merged'][i],'verified',len(ts),'P50/P95',
              (statistics.median(ts),ts[math.ceil(.95*len(ts))-1]) if ts else None,
              'deadlines',[sum(t<=cut for t in ts) for cut in (500,1000,3000,10000)])
        print('meta/image',*[dict(collections.Counter(r[k] for r in successes)) for k in ('meta_via','via')])
    both=[(a,b) for a,b in pairs if a['ok'] and b['ok']]
    print('both',len(both),'same',sum(all(a[k]==b[k] for k in ('meta','cid','meta_digest','cid_digest')) for a,b in both),
          'merged faster',sum(a['ready_ms']>b['ready_ms'] for a,b in both),
          'only base',sum(a['ok'] and not b['ok'] for a,b in pairs),
          'only merged',sum(b['ok'] and not a['ok'] for a,b in pairs))
if __name__=='__main__':
    summary(sys.argv[1:])
