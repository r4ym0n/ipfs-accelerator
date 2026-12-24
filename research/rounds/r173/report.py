"""Build a denominator-preserving local run report. Never remove failed attempts."""
import json,math,sys,collections,statistics

def metrics(data):
    good=sorted(x for x in data if x is not None)
    def q(a,p):
        if not a:return None
        x=a[math.ceil(p*len(a))-1]
        return x if math.isfinite(x) else 'inf'
    return dict(ok=len(good),cdf=[sum(x<=k for x in good) for k in [200,500,1000,3000,10000]],
                full=[q(good+[math.inf]*(len(data)-len(good)),p) for p in [.5,.95,.99]],
                success=[q(good,p) for p in [.5,.95,.99]])

def report(path):
    with open(path) as f:data=[json.loads(line) for line in f if line.endswith('\n')]
    drop={x['key'] for x in data if x['kind']=='removed'}
    events=[x for x in data if x['kind']=='event' and x['key'] not in drop]
    outcomes={x['key']:x for x in data if x['kind']=='result'}
    count=collections.Counter(x['kind'] for x in data)
    output=dict(count=count,last=data[-1]['ts'],start=data[0]['ts'])
    for site in ('four','flap'):
        rows=[outcomes.get(x['key'],{}) for x in events if x['site']==site]
        def image(x):return x.get('image',{})
        refs={}
        for x in rows:
            if 'ref' in x:refs.setdefault(x['ref'],x)
        output[site]=dict(n=len(rows),distinct=len(refs),
            paths=metrics([x.get('path_ms') for x in rows]),
            decoded=metrics([image(x).get('decoded') for x in rows]),
            first=metrics([image(x).get('decoded') for x in refs.values()]),
            available=metrics([x.get('available') for x in rows]),
            first_available=metrics([x.get('available') for x in refs.values()]),
            source=collections.Counter(image(x).get('host') or '-' for x in rows),
            state=collections.Counter(image(x).get('state') or '-' for x in rows),
            miss=collections.Counter(x.get('error') or x.get('reason') or ('conflict' if x.get('conflict') else 'pending') for x in rows if 'available' not in x),
            conflicts=sum(bool(x.get('conflict')) for x in rows),
            fallback=sum(bool(x.get('fallback')) for x in rows),
            id_status=collections.Counter(str(x['id'].get('status') or x['id'].get('error')) for x in rows if 'id' in x),
            confirmed_delays=collections.Counter(x['checks'][-1][0] for x in rows if x.get('confirm_ms')))
    return output
if __name__=='__main__':print(json.dumps(report(sys.argv[1]),ensure_ascii=False))
