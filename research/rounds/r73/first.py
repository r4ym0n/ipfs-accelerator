from pathlib import Path
import json,sqlite3,statistics as st,sys
db=sqlite3.connect('file:/var/lib/ipfs-preheat70/state.sqlite?mode=ro',uri=True)
groups={'first':[],'prior':[]}
for path in sys.argv[1:]:
    d=list(map(json.loads,Path(path).read_text().splitlines()))
    users={(r['token'],r['arm']):r for r in d if r['kind']=='user'}
    for r in d:
        if r['kind']!='chain' or not r['meta']:continue
        x=db.execute("""select s.first_ms,t.ready_ms,t.cid from tokens t join token_sources s using(token_key)
        where t.token_key=? and t.token=? and t.meta_cid=? and s.first_source='pumpdev' and t.status='ok'""",('solana:'+r['token'].lower(),r['token'],r['meta'])).fetchone()
        if not x or x[1] is None or not x[2]:continue
        a,b,c=x
        prior=db.execute("""select count(*) from tokens t join token_sources s using(token_key) where cid=? and status='ok' and s.first_ms+t.ready_ms<?""",(c,a)).fetchone()[0]
        u,v=[users[r['token'],k] for k in ('control','warm')]
        groups['prior' if prior else 'first'].append((r['t0']*1000-a,b,u,v))
for k,rs in groups.items():
    if not rs:continue
    print(k,len(rs),'median lead,cost',*[round(st.median(r[i] for r in rs)) for i in (0,1)],'ready',sum(b<=a for a,b,u,v in rs))
    for i in [2,3]:
        xs=[r[i]['logo_end'] for r in rs if r[i]['ok']]
        print(i,len(xs),round(st.median(xs)),[sum(x<=ms for x in xs) for ms in (100,500,1000,10000)])
