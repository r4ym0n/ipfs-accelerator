import json, sys, statistics as st, math
from collections import Counter
arms=['native','control','connect','warm']
def summary(xs):
    return [round(st.median(xs),2),round(sorted(xs)[math.ceil(.95*len(xs))-1],2)] if xs else []
def hit(r,t):
    return r['ok'] and r['logo_end']<=t
def compare(rows,label):
    print(label,len(rows))
    for a in arms:
        u=[x[a] for x in rows]
        print(a,[sum(hit(r,t) for r in u) for t in (500,1000,3000,10000)],
              summary([r['logo_end'] for r in u if r['ok']]),'meta',summary([r['metadata_end'] for r in u if 'metadata_end' in r]),
              'errors',Counter(r.get('error') for r in u if not r['ok']))
        if label=='all':
            print('dispatch',summary([r['metadata_start'] for r in u]),'flight',Counter(r.get('metadata_flight') for r in u),'logo',Counter(r.get('logo_flight') for r in u))
    for a,b in [('native','control'),('native','warm'),('control','connect'),('control','warm'),('connect','warm')]:
        pairs=[(r[a],r[b]) for r in rows]
        both=[(x,y) for x,y in pairs if x['ok'] and y['ok']]
        d=[y['logo_end']-x['logo_end'] for x,y in both]
        def wins(t):
            return [sum(hit(x,t) and not hit(y,t) for x,y in pairs),sum(hit(y,t) and not hit(x,t) for x,y in pairs)]
        print(a,b,'both',len(d),'faster',sum(v<0 for v in d),summary(d),'only500',wins(500),'only10s',wins(10000))
    if label=='all':
        for mode in ['local_root','join_warm','join_early','started', 'start']:
            p=[(r['control'],r['warm']) for r in rows if r['warm'].get('metadata_flight')==mode]
            if p:print(mode,len(p),'500',*[sum(hit(pair[i],500) for pair in p) for i in range(2)],'age',summary([y['metadata_age'] for x,y in p]),'metaDelta',summary([y['metadata_end']-x['metadata_end'] for x,y in p if 'metadata_end' in x and 'metadata_end' in y]))
rows=[]
for file in sys.argv[1:]:
    data=list(map(json.loads,open(file)))
    print(file,Counter(r['kind'] for r in data),data[0]['at'],data[-1]['at'],[data[0][a] for a in arms])
    assert data[-1]['kind']=='end'
    events={r['token']:{} for r in data if r['kind']=='chain' and r['meta']}
    for r in data:
        if r['kind']=='user':
            p=events[r['token']]
            assert r['arm'] not in p
            p[r['arm']]=r
    assert all(set(x)==set(arms) for x in events.values())
    rows.extend(events.values())
    if len(sys.argv)>2:compare(list(events.values()),file)
print('conflicts',[(k,sum(len({v[k] for v in r.values() if k in v})>1 for r in rows)) for k in ['meta','metadata_sha','image','logo_sha']])
compare(rows,'all')
seen=set()
def unique(x):
    ref=x['control']['meta']
    if ref in seen:return False
    seen.add(ref)
    return True
first=list(filter(unique,rows))
compare(first,'first meta')
compare([r for r in first if r['warm'].get('metadata_hot')=='false'],'first and cold warm meta')

