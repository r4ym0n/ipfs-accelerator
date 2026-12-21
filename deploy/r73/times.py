import json,sqlite3,sys,statistics as st,math
from pathlib import Path
db=sqlite3.connect('file:/var/lib/ipfs-preheat70/state.sqlite?mode=ro',uri=True)
def q(xs):
    xs=sorted(xs)
    return [len(xs),*[round(xs[math.ceil(p*len(xs))-1]) for p in [.1,.5,.9]]] if xs else []
def report(files):
    lead=[];ready=[];cost=[];ok=[];ref=[];before_meta=[];before_logo=[];n=0;bad=0;total=0
    for path in files:
        d=list(map(json.loads,Path(path).read_text().splitlines()))
        assert d[-1]['kind']=='end'
        users={(r['token'],r['arm']):r for r in d if r['kind']=='user'}
        for r in d:
            if r['kind']!='chain':continue
            total+=1
            if not r['meta']:continue
            n+=1
            t=r['t0']*1000
            x=db.execute("""select s.first_ms,t.ready_ms,t.status,t.cid from tokens t join token_sources s using(token_key)
            where t.token_key=? and t.token=? and t.meta_cid=? and s.first_source='pumpdev'""",('solana:'+r['token'].lower(),r['token'],r['meta'])).fetchone()
            u=users[r['token'],'control']
            v=users[r['token'],'warm']
            ref.append((u,v))
            if not x:continue
            a,b,status,c=x
            lead.append(t-a)
            if status=='ok' and b is not None and c:
                if u.get('image') and c!=u['image']:bad+=1;continue
                cost.append(b)
                ready.append(a+b-t)
                if 'metadata_end' in u:before_meta.append(a+b-t<=u['metadata_end'])
                if u['ok']:before_logo.append(a+b-t<=u['logo_end'])
            ok.append((t-a,v.get('metadata_flight'),v.get('logo_flight')))
    print('chain, eligible',total,n,'lead ms n p10 p50 p90',q(lead),'early by 0/100/200/350/500', [sum(x>ms for x in lead) for ms in (0,100,200,350,500)])
    print('finish minus T0',q(ready),'cost',q(cost),'ready by 0/100/200/500', [sum(x<=ms for x in ready) for ms in (0,100,200,500)],'mismatch',bad)
    print('finish before control meta/logo',[(sum(x),len(x)) for x in [before_meta,before_logo]])
    print('control,warm',[[sum(x[i]['ok'] and x[i]['logo_end']<=m for x in ref) for i in [0,1]] for m in (500,1000,3000,10000)])
    print('matched hot meta,logo',sum(v=='local_root' for _,v,w in ok),sum(w=='local_root' for _,v,w in ok))
for path in sys.argv[1:]:
    print(Path(path).parent.name)
    report([path])
print('combined')
report(sys.argv[1:])

