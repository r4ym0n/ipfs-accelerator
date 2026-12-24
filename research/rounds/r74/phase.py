import json,sys,sqlite3,statistics as st,math
from pathlib import Path
from collections import Counter
db=sqlite3.connect('file:/var/lib/ipfs-preheat70/state.sqlite?mode=ro',uri=True)
def median(xs):return round(st.median(xs),1) if xs else None
def analyze(paths):
    groups={'first':[],'prior':[],'all':[]}
    for path in paths:
        d=list(map(json.loads,Path(path).read_text().splitlines()))
        assert d[-1]['kind']=='end'
        users={(r['token'],r['arm']):r for r in d if r['kind']=='user'}
        for r in d:
            if r['kind']!='chain' or not r['meta']:continue
            u,v=[users[r['token'],k] for k in ('control','warm')]
            groups['all'].append((u,v,None))
            x=db.execute("""select s.first_ms,t.ready_ms,t.cid from tokens t join token_sources s using(token_key)
            where t.token_key=? and t.token=? and t.meta_cid=? and s.first_source='pumpdev' and t.status='ok'""",('solana:'+r['token'].lower(),r['token'],r['meta'])).fetchone()
            if not x or x[1] is None or not x[2]:continue
            a,b,c=x
            if any(w.get('image') and w['image']!=c for w in (u,v)):raise ValueError('CID')
            prior=db.execute("""select count(*) from tokens t join token_sources s using(token_key) where cid=? and status='ok' and s.first_ms+t.ready_ms<?""",(c,a)).fetchone()[0]
            groups['prior' if prior else 'first'].append((u,v,a+b-r['t0']*1000))
    for k,p in groups.items():
        both=[(u,v,t) for u,v,t in p if u['ok'] and v['ok']]
        assert all(u['metadata_sha']==v['metadata_sha'] and u['logo_sha']==v['logo_sha'] for u,v,t in both)
        print(k,len(p),'both',len(both),'conflicts 0')
        for i in (0,1):
            ts=[r[i]['logo_end'] for r in p if r[i]['ok']]
            print(i,[sum(x<=m for x in ts) for m in (500,1000,3000,10000)],median(ts),round(sorted(ts)[math.ceil(.95*len(ts))-1]) if ts else None)
        for key,f in [('meta',lambda x:x['metadata_end']),('logo_wait',lambda x:x['logo_first']-x['logo_start']),('logo_body',lambda x:x['logo_end']-x['logo_first']),('total',lambda x:x['logo_end'])]:
            print(key,*[median([f(r[i]) for r in both]) for i in (0,1)],median([f(v)-f(u) for u,v,t in both]))
        if k=='first':
            print('done vs finish',median([t-v['logo_end'] for u,v,t in both]),'after',sum(t>v['logo_end'] for u,v,t in both))
            print('late warm',sum(v['logo_end']>500 for u,v,t in both),'already meta late',sum(v['metadata_end']>500 for u,v,t in both),'meta flights',Counter(v['metadata_flight'] for u,v,t in both))
            print('warm crossed 500',Counter(v['metadata_flight'] for u,v,t in both if u['logo_end']<=500<v['logo_end']))
            print('wins',sum(v['logo_end']<u['logo_end'] for u,v,t in both))
print('latest')
analyze(sys.argv[-1:])
print('pooled')
analyze(sys.argv[1:])

