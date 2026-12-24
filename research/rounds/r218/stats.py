import json,statistics,glob,collections
def rows(path):
 return [json.loads(l) for l in open(path) if l.startswith(('{','['))]
def show():
 http=rows('http.log')
 print('http',len(http),collections.Counter(str(r[1]) for r in http),sum(r[2] for r in http),statistics.median([r[3] for r in http if r[2]] or [0]))
 ids=open('ids').read().split()
 print("lookup",len({p for p,h,s,a in rows('lookup.log') if a}))
 for file in sorted(glob.glob('v2/*.log')):
    lines=rows(file)
    jobs=[r for r in lines if r.get('msg')=='bitswap_writeback']
    if not jobs:continue
    ok=[r for r in jobs if r['verified']]
    t=[r['fetch_ms'] for r in ok]
    print(file,len(jobs),len(ok),sum(x<1000 for x in t),sum(x<=5000 for x in t),statistics.median(t or [0]),[ids.index(r['cid'])+1 for r in (ok if len(ok)<10 else jobs) if r['verified']==(len(ok)<10)][:8],collections.Counter(r['peer'][:12] for r in ok),sum(r.get('msg')=='accelerator_peer_connected' for r in lines))
show()
