import json,sys,math,statistics,collections
INF=math.inf
def pct(v,p=.5):
    return sorted(v)[math.ceil(len(v)*p)-1] if v else None

def summary(rows):
    def measure(x):
        m=x.get('metadata_ms',INF)
        f,s=x.get('full',{}),x.get('small',{})
        a,b=f.get('done',INF),s.get('done',INF)
        if x.get('mae',INF)>15:b=INF
        e=f.get('preview',INF) if x.get('early_mae',INF)<=5 else INF
        repeat=x.get('repeat',{})
        hot=repeat.get('done',INF) if b<INF and repeat.get('sha')==s.get('sha') else INF
        return dict(meta=m,full=a,small=b,early=e,race=min(a,b,e),hot=hot)
    results=[measure(x) for x in rows]
    for k in ('meta','full','small','early','race','hot'):
        v=[r[k] for r in results]
        ok=[n for n in v if n<INF]
        print(k,len(ok),'/',len(v),'cdf',*[sum(n<=limit for n in v) for limit in (200,500,1000,3000,10000)],'P50/95/99',*[pct(v,p) for p in (.5,.95,.99)],'ok',pct(ok),pct(ok,.95))
    pairs=[r['full']-r['race'] for r in results if r['full']<INF]
    print('improved',sum(d>0 for d in pairs),'median',statistics.median(pairs) if pairs else '-')
    print('meta winner',collections.Counter(next((m['host'] for m in r.get('sources',[]) if 'done' in m),'-') for r in rows))
    for k in ['small','full']:
        print(k,collections.Counter((x.get(k,{}).get('status'),x.get(k,{}).get('error')) for x in rows))
    print('MAE',[x.get('mae') for x in rows])
    print('types',collections.Counter((x.get('full',{}).get('fmt'),x.get('full',{}).get('verified')) for x in rows))
if __name__=='__main__':
    for path in sys.argv[1:]:
        data=[json.loads(l) for l in open(path)]
        by={x['token']:x for x in data if 'token' in x}
        print(path,len(by),'unique images',len({x['image'] for x in by.values() if 'image' in x}))
        all_rows=[by.get(x['event'],{}) for x in data if 'event' in x]
        summary(all_rows)
        first={}
        for x in all_rows:
            if x.get('image'):
                first.setdefault(x['image'],x)
        print('First image, resolved only',len(first))
        summary(list(first.values()))
